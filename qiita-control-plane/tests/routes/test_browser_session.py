"""The browser session against the test database: the sign-in handoff's browser
branch, the session cookie on pages and on `/api/v1`, the idle limit, sign-out,
the terms prompt, and the role-change revocation.

Tokens are minted with `testing.sessions.mint_browser_session`, as the handoff
mints them; the handoff tests sign JWTs with the repo's JWKS harness.
"""

import asyncio
import json
import time
from datetime import timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_PRINCIPAL_SYSTEM_ROLE,
    URL_AUTH_HANDOFF,
    URL_AUTH_LOGIN,
    URL_AUTH_TOKEN_REVOKE_CURRENT,
    URL_AUTH_WHOAMI,
    URL_REFERENCE_PREFIX,
    URL_USER_ME,
)
from qiita_common.auth_constants import (
    AuthEventType,
    SystemRole,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_LOGOUT,
    PAGE_SETTINGS,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STAY_SIGNED_IN,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_TERMS_ACCEPT,
    PAGE_TICKET_DISMISS,
)

from qiita_control_plane.auth.browser_session import (
    CSRF_HEADER,
    REFRESH_HEADER,
    SESSION_COOKIE_NAME,
)
from qiita_control_plane.auth.handoff import (
    LOGIN_COOKIE_NAME,
    LOGIN_NONCE_KEY,
    LOGIN_REPLACES_KEY,
    LOGIN_RETURN_TO_KEY,
    sign_login_cookie,
    verify_login_cookie,
)
from qiita_control_plane.auth.token import (
    BROWSER_SESSION_IDLE_LIMIT,
    BROWSER_SESSION_LIFETIME,
    mint_api_token,
    new_csrf_value,
    verify_api_token,
)
from qiita_control_plane.pages.locations import sign_in_location, terms_prompt_location
from qiita_control_plane.pages.names import (
    CSRF_FORM_FIELD,
    FIELD_COLOR_SCHEME,
    FIELD_DENSITY,
    FIELD_LANGUAGE,
    FIELD_RETURN_TO,
    FIELD_SHOW_CLI_COMMANDS,
    PREFERENCES_COOKIE_NAME,
)
from qiita_control_plane.pages.preferences import (
    Preferences,
    preferences_cookie_value,
)
from qiita_control_plane.pages.rendering import SESSION_PAGE_CACHE_CONTROL
from qiita_control_plane.pages.security import REFERRER_POLICY, REFERRER_POLICY_NO_REFERRER
from qiita_control_plane.pages.session import SESSION_COOKIE_MAX_AGE_SECONDS
from qiita_control_plane.testing.db_seeds import current_terms_version
from qiita_control_plane.testing.db_teardown import teardown_principals
from qiita_control_plane.testing.html_checks import shown_settings, sign_in_continues_to
from qiita_control_plane.testing.sessions import mint_browser_session

pytestmark = pytest.mark.db

_LOGIN_SECRET = b"\x22" * 32
_NONCE = "session-test-nonce"


@pytest.fixture
async def client(postgres_pool, jwks_harness):
    """The production app over https (the `__Host-` cookies are `Secure`), with the
    test pool, a verifier for the JWKS harness's LoginRocket-shaped JWTs, and a
    record of the principals each test creates for teardown."""
    from qiita_control_plane.auth.oidc import JwtVerifier
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    saved = {name: getattr(app.state, name, None) for name in ("pool", "oidc_verifier", "settings")}
    app.state.pool = postgres_pool
    app.state.oidc_verifier = JwtVerifier(
        jwks_url=jwks_harness.jwks_url, issuer=jwks_harness.issuer, audience=None, leeway_seconds=30
    )
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        login_cookie_secret_key=_LOGIN_SECRET,
        data_plane_url="unused",
        authrocket_loginrocket_url="https://test-realm.example/lr",
        qiita_endpoint_url="https://test-qiita.example",
        auth_handoff_freshness_seconds=60,
        contact_email="qiita-help@example.org",
    )
    created: list[int] = []
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as ac:
        ac.created = created  # type: ignore[attr-defined]
        yield ac
    await teardown_principals(postgres_pool, created)
    for name, value in saved.items():
        setattr(app.state, name, value)


async def _session(client, pool, **kwargs):
    session = await mint_browser_session(pool, **kwargs)
    client.created.append(session.principal_idx)
    return session


def _cookies(response) -> dict[str, str]:
    return {h.split("=", 1)[0]: h for h in response.headers.get_list("set-cookie")}


def _attributes(set_cookie: str) -> dict[str, str]:
    out = {}
    for part in set_cookie.split(";")[1:]:
        key, _, value = part.strip().partition("=")
        out[key.lower()] = value
    return out


# ---------------------------------------------------------------------------
# The handoff's browser branch
# ---------------------------------------------------------------------------


def _login_cookie(*, age_ms: int = 0, cli: bool = False, next_path: str | None = None) -> str:
    payload = {
        "timestamp_ms": int(time.time() * 1000) - age_ms,
        LOGIN_NONCE_KEY: _NONCE,
        "cli": cli,
    }
    if cli:
        payload["port"] = 14777
    if next_path is not None:
        payload[LOGIN_RETURN_TO_KEY] = next_path
    return sign_login_cookie(payload, _LOGIN_SECRET)


async def _handoff(
    client,
    jwks_harness,
    cookie: str,
    *,
    subject: str,
    nonce: str | None = _NONCE,
    preferences: str | None = None,
    session_token: str | None = None,
):
    token = jwks_harness.sign(
        {
            "iss": jwks_harness.issuer,
            "sub": subject,
            "email": f"{subject}@example.com",
            "iat": int(time.time()),
            "exp": int(time.time()) + 3600,
        }
    )
    params = {"token": token}
    if nonce is not None:
        params[LOGIN_NONCE_KEY] = nonce
    cookies = {LOGIN_COOKIE_NAME: cookie}
    if preferences is not None:
        cookies[PREFERENCES_COOKIE_NAME] = preferences
    if session_token is not None:
        cookies[SESSION_COOKIE_NAME] = session_token
    return await client.get(
        URL_AUTH_HANDOFF,
        params=params,
        cookies=cookies,
        follow_redirects=False,
    )


async def _principal_of_subject(client, pool, issuer: str, subject: str) -> int | None:
    pidx = await pool.fetchval(
        "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
        issuer,
        subject,
    )
    if pidx is not None:
        client.created.append(pidx)
    return pidx


async def _accept_terms_for(pool, pidx: int) -> None:
    await pool.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)"
        " ON CONFLICT DO NOTHING",
        pidx,
        current_terms_version(),
    )


@pytest.mark.parametrize("accepted", [True, False])
async def test_browser_sign_in_sets_the_session_cookie_and_goes_to_the_return_page(
    client, postgres_pool, jwks_harness, accepted
):
    """With the terms accepted the handoff goes to the return page; without, to the
    prompt carrying it. Either way the session cookie is set with the `__Host-`
    attributes, SameSite=Strict and the 8-hour Max-Age, and the login cookie is
    cleared."""
    subject = f"browser-signin-{int(accepted)}-{time.time_ns()}"
    if accepted:
        # The first handoff provisions the user; accept for them, then sign in again.
        await _handoff(client, jwks_harness, _login_cookie(), subject=subject)
        pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
        await _accept_terms_for(postgres_pool, pidx)
    response = await _handoff(
        client, jwks_harness, _login_cookie(next_path="/study?after=QS3"), subject=subject
    )
    pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    expected = "/study?after=QS3" if accepted else terms_prompt_location("/study?after=QS3")
    assert sign_in_continues_to(response) == expected
    assert response.headers["cache-control"] == SESSION_PAGE_CACHE_CONTROL
    assert "content-security-policy" in response.headers
    cookies = _cookies(response)
    attributes = _attributes(cookies[SESSION_COOKIE_NAME])
    assert {"httponly", "secure"} <= set(attributes)
    assert attributes["path"] == "/"
    assert attributes["samesite"].lower() == "strict"
    assert attributes["max-age"] == str(SESSION_COOKIE_MAX_AGE_SECONDS)
    assert "domain" not in attributes
    assert _attributes(cookies[LOGIN_COOKIE_NAME])["max-age"] == "0"
    plaintext = cookies[SESSION_COOKIE_NAME].split(";")[0].split("=", 1)[1]
    row = await postgres_pool.fetchrow(
        "SELECT origin, csrf_value, expires_at - created_at AS lifetime FROM qiita.api_token"
        " WHERE token_hash = sha256(convert_to($1, 'UTF8'))",
        plaintext,
    )
    assert row["origin"] == TokenOrigin.BROWSER
    assert row["csrf_value"]
    assert abs(row["lifetime"] - BROWSER_SESSION_LIFETIME) < timedelta(minutes=1)


async def _profile(pool, pidx: int) -> dict:
    row = await pool.fetchrow(
        "SELECT ui_language, ui_color_scheme, ui_density FROM qiita.user WHERE principal_idx = $1",
        pidx,
    )
    return dict(row)


async def _clear_profile(pool, pidx: int) -> None:
    await pool.execute(
        "UPDATE qiita.user SET ui_language = '', ui_color_scheme = '', ui_density = ''"
        " WHERE principal_idx = $1",
        pidx,
    )


_EMPTY_PROFILE = {"ui_language": "", "ui_color_scheme": "", "ui_density": ""}
_COOKIE_PREFERENCES = "lang:es-MX|scheme:dark|density:compact"
_MERGED_PROFILE = {"ui_language": "es-MX", "ui_color_scheme": "dark", "ui_density": "compact"}


async def _stamp(pool, pidx: int):
    return await pool.fetchval(
        "SELECT ui_preferences_settled_at FROM qiita.user WHERE principal_idx = $1", pidx
    )


@pytest.mark.parametrize("with_csrf", [False, True])
async def test_the_sign_in_page_is_never_stored_and_sends_no_referrer(
    client, postgres_pool, jwks_harness, with_csrf
):
    """`private, no-store` and `Referrer-Policy: no-referrer`, also when the
    preferences cookie holds a CSRF value (which makes an anonymous page plain
    `no-store`)."""
    subject = f"browser-signin-cache-{int(with_csrf)}-{time.time_ns()}"
    preferences = (
        preferences_cookie_value(Preferences(csrf_value=new_csrf_value())) if with_csrf else None
    )
    response = await _handoff(
        client, jwks_harness, _login_cookie(), subject=subject, preferences=preferences
    )
    await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    sign_in_continues_to(response)
    assert response.headers.get_list("cache-control") == [SESSION_PAGE_CACHE_CONTROL]
    assert response.headers.get_list(REFERRER_POLICY) == [REFERRER_POLICY_NO_REFERRER]


async def test_the_sign_in_page_ignores_an_earlier_session_in_the_browser(
    client, postgres_pool, jwks_harness
):
    """A sign-in from a browser that still holds another user's live session: the
    page is anonymous and has no sign-in or sign-out control. The earlier session
    is not verified (its last use stays where it was) and its user is not named."""
    earlier = await _session(client, postgres_pool, prefix="browser-earlier")
    await postgres_pool.execute(
        "UPDATE qiita.api_token SET last_used_at = now() - interval '10 minutes'"
        " WHERE token_idx = $1",
        earlier.token_idx,
    )
    last_use = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", earlier.token_idx
    )
    email = await postgres_pool.fetchval(
        "SELECT email FROM qiita.user WHERE principal_idx = $1", earlier.principal_idx
    )
    subject = f"browser-signin-over-{time.time_ns()}"
    response = await _handoff(
        client, jwks_harness, _login_cookie(), subject=subject, session_token=earlier.token
    )
    await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    sign_in_continues_to(response)
    assert _session_token(response) != earlier.token
    body = response.text
    assert 'class="session-controls"' not in body
    assert PAGE_LOGOUT not in body
    assert URL_AUTH_LOGIN not in body
    assert 'id="idle-warning"' not in body and "session.js" not in body
    assert email not in body
    assert (
        await postgres_pool.fetchval(
            "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", earlier.token_idx
        )
        == last_use
    )


def _session_token(response) -> str:
    return _cookies(response)[SESSION_COOKIE_NAME].split(";")[0].split("=", 1)[1]


async def test_a_cli_accepted_users_first_browser_page_fills_the_profile_once(
    client, postgres_pool, jwks_harness
):
    """A user provisioned and accepted through `qiita login` signs into a browser:
    the handoff writes nothing to the profile, their first page fills its empty
    settings from the preferences cookie and stamps the merge, and a later page with
    the same cookie leaves the profile alone."""
    subject = f"cli-then-browser-{time.time_ns()}"
    cli = await _handoff(client, jwks_harness, _login_cookie(cli=True), subject=subject)
    assert cli.status_code == 302
    pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    await _accept_terms_for(postgres_pool, pidx)
    handoff = await _handoff(
        client, jwks_harness, _login_cookie(), subject=subject, preferences=_COOKIE_PREFERENCES
    )
    assert sign_in_continues_to(handoff) == PAGE_HOME
    assert await _profile(postgres_pool, pidx) == _EMPTY_PROFILE
    assert await _stamp(postgres_pool, pidx) is None
    client.cookies.set(SESSION_COOKIE_NAME, _session_token(handoff))
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    first = await client.get(PAGE_HOME)
    assert first.status_code == 200
    assert '<html lang="es-MX"' in first.text
    assert await _profile(postgres_pool, pidx) == _MERGED_PROFILE
    stamp = await _stamp(postgres_pool, pidx)
    assert stamp is not None
    await _clear_profile(postgres_pool, pidx)
    second = await client.get(PAGE_HOME)
    assert second.status_code == 200
    assert await _profile(postgres_pool, pidx) == _EMPTY_PROFILE
    assert await _stamp(postgres_pool, pidx) == stamp


async def test_a_browser_sign_in_before_acceptance_writes_nothing_to_the_profile(
    client, postgres_pool, jwks_harness
):
    """Neither the handoff nor a page before acceptance fills the profile (the
    profile API needs the acceptance)."""
    subject = f"browser-unaccepted-{time.time_ns()}"
    response = await _handoff(
        client, jwks_harness, _login_cookie(), subject=subject, preferences=_COOKIE_PREFERENCES
    )
    pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    assert sign_in_continues_to(response) == PAGE_TERMS_ACCEPT
    client.cookies.set(SESSION_COOKIE_NAME, _session_token(response))
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert await _profile(postgres_pool, pidx) == _EMPTY_PROFILE
    assert await _stamp(postgres_pool, pidx) is None


async def test_terms_unavailable_at_sign_in_then_available_merges_at_the_first_accepted_page(
    client, postgres_pool, jwks_harness
):
    """While the terms file cannot be used no one counts as accepted, so nothing is
    merged; once it can, the user's first page fills the profile."""
    from qiita_control_plane.main import app
    from qiita_control_plane.terms import TermsUnavailable, TermsUnavailableCause

    subject = f"terms-unavailable-{time.time_ns()}"
    await _handoff(client, jwks_harness, _login_cookie(cli=True), subject=subject)
    pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    await _accept_terms_for(postgres_pool, pidx)
    prior = getattr(app.state, "terms", None)
    app.state.terms = TermsUnavailable(TermsUnavailableCause.MISSING, "no such file", "/x/t.md")
    try:
        handoff = await _handoff(
            client, jwks_harness, _login_cookie(), subject=subject, preferences=_COOKIE_PREFERENCES
        )
        assert sign_in_continues_to(handoff) == PAGE_TERMS_ACCEPT
        client.cookies.set(SESSION_COOKIE_NAME, _session_token(handoff))
        client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
        await client.get(PAGE_HOME)
        assert await _stamp(postgres_pool, pidx) is None
    finally:
        app.state.terms = prior
    page = await client.get(PAGE_HOME)
    assert "<h1>Tu trabajo de un vistazo</h1>" in page.text
    assert await _profile(postgres_pool, pidx) == _MERGED_PROFILE
    assert await _stamp(postgres_pool, pidx) is not None


async def test_a_first_page_without_a_preferences_cookie_stamps_the_merge(client, postgres_pool):
    """With no cookie there is nothing to copy, and the merge is still recorded, so
    a cookie set later never fills the profile."""
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert await _stamp(postgres_pool, session.principal_idx) is not None
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert await _profile(postgres_pool, session.principal_idx) == _EMPTY_PROFILE


async def test_a_page_for_a_user_already_merged_sends_no_merge(client, postgres_pool, monkeypatch):
    """The page reads the stamp from the profile and asks for the merge only while it
    is unset: one `fill_empty` call at the first page, none at the second."""
    from qiita_control_plane.pages import session as session_module

    real = session_module.call_api
    patches: list[object] = []

    async def call(request, method, url, **kwargs):
        if method == "PATCH":
            patches.append(kwargs.get("json"))
        return await real(request, method, url, **kwargs)

    monkeypatch.setattr(session_module, "call_api", call)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    await client.get(PAGE_HOME)
    await client.get(PAGE_HOME)
    assert patches == [{"fill_empty": True, **_MERGED_PROFILE}]


def _record_patches(monkeypatch) -> list[object]:
    """The `PATCH /user/me` bodies the pages send, passed through to the API."""
    from qiita_control_plane.pages import session as session_module

    real = session_module.call_api
    patches: list[object] = []

    async def call(request, method, url, **kwargs):
        if method == "PATCH":
            patches.append(kwargs.get("json"))
        return await real(request, method, url, **kwargs)

    monkeypatch.setattr(session_module, "call_api", call)
    return patches


async def test_a_csrf_refused_post_and_a_404_page_fill_nothing(client, postgres_pool, monkeypatch):
    """Only a page route fills the profile: a post the CSRF check refuses, and the
    404 page for a path no route answers, both read the session and send no
    `fill_empty`. The page after them does."""
    patches = _record_patches(monkeypatch)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    refused = await client.post(
        PAGE_SETTINGS, data={CSRF_FORM_FIELD: "x" * 43, FIELD_DENSITY: "compact"}
    )
    assert refused.status_code == 403
    missing = await client.get("/no-such-page")
    assert missing.status_code == 404
    assert patches == []
    assert await _stamp(postgres_pool, session.principal_idx) is None
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert patches == [{"fill_empty": True, **_MERGED_PROFILE}]


async def test_stay_signed_in_fills_nothing(client, postgres_pool, monkeypatch):
    """ "Stay signed in" (a POST page route, which a tab's idle script also posts)
    sends no `fill_empty`. The GET of a page after it does. (A HEAD of a page is
    refused by the router before any page route runs; the pure-unit tests cover a
    route that answers HEAD.)"""
    patches = _record_patches(monkeypatch)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    # As the idle script posts it: the CSRF value in the header too.
    stay = await client.post(
        PAGE_STAY_SIGNED_IN,
        data={CSRF_FORM_FIELD: session.csrf_value},
        headers={CSRF_HEADER: session.csrf_value},
    )
    assert stay.status_code == 204, stay.text
    assert patches == []
    assert await _stamp(postgres_pool, session.principal_idx) is None
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert patches == [{"fill_empty": True, **_MERGED_PROFILE}]


async def test_a_failed_profile_read_renders_in_the_cookies_language(
    client, postgres_pool, monkeypatch
):
    """An accepted session whose `GET /user/me` fails has no profile to say the fill
    ran, so the page reads the preferences cookie (before `Accept-Language`) and
    sends no fill."""
    from qiita_control_plane.pages import session as session_module
    from qiita_control_plane.pages.api_client import ApiAnswer

    real = session_module.call_api
    calls: list[str] = []

    async def call(request, method, url, **kwargs):
        if url == URL_AUTH_WHOAMI:
            return await real(request, method, url, **kwargs)
        calls.append(method)
        return ApiAnswer(500, {"detail": "boom"})

    monkeypatch.setattr(session_module, "call_api", call)
    session = await _session(client, postgres_pool)
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_preferences_settled_at = now() WHERE principal_idx = $1",
        session.principal_idx,
    )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    page = await client.get(PAGE_HOME, headers={"accept-language": "en"})
    assert page.status_code == 200
    assert '<html lang="es-MX"' in page.text
    assert calls == ["GET"]


@pytest.mark.parametrize(
    ("stamped", "expected"),
    [(True, "en-US"), (False, "es-MX")],
    ids=["fill ran: browser", "fill not run: cookie"],
)
async def test_match_my_browser_follows_the_browser_once_the_fill_ran(
    client, postgres_pool, monkeypatch, stamped, expected
):
    """A signed-in user whose profile language is '' ("Match my browser") gets the
    browser's language once the once-only fill has run (stamped, whether or not it
    filled anything), whatever an older cookie says; before the fill has run (here
    it fails) the cookie still applies."""
    from qiita_control_plane.pages import session as session_module
    from qiita_control_plane.pages.api_client import ApiAnswer

    real = session_module.call_api

    async def call(request, method, url, **kwargs):
        if method == "PATCH":
            return ApiAnswer(500, {"detail": "boom"})
        return await real(request, method, url, **kwargs)

    monkeypatch.setattr(session_module, "call_api", call)
    session = await _session(client, postgres_pool)
    if stamped:
        await postgres_pool.execute(
            "UPDATE qiita.user SET ui_preferences_settled_at = now() WHERE principal_idx = $1",
            session.principal_idx,
        )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    page = await client.get(PAGE_HOME, headers={"accept-language": "en"})
    assert page.status_code == 200
    assert f'<html lang="{expected}"' in page.text


@pytest.mark.parametrize("failure", ["raises", "answers 500"])
async def test_a_failed_merge_is_logged_and_the_page_renders(
    client, postgres_pool, monkeypatch, caplog, failure
):
    """The merge's call raising or answering an error leaves the page rendering with
    the profile it read, and the stamp unset, so the next page tries again."""
    from qiita_control_plane.pages import session as session_module
    from qiita_control_plane.pages.api_client import ApiAnswer

    real = session_module.call_api

    async def call(request, method, url, **kwargs):
        if method != "PATCH":
            return await real(request, method, url, **kwargs)
        if failure == "raises":
            raise RuntimeError("boom")
        return ApiAnswer(500, {"detail": "boom"})

    monkeypatch.setattr(session_module, "call_api", call)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    with caplog.at_level("WARNING", logger=session_module.__name__):
        page = await client.get(PAGE_HOME)
    # The page follows the cookie's language while the profile has none.
    assert page.status_code == 200
    assert "<h1>Tu trabajo de un vistazo</h1>" in page.text
    assert "preferences merge into the profile" in caplog.text
    assert await _stamp(postgres_pool, session.principal_idx) is None
    assert await _profile(postgres_pool, session.principal_idx) == _EMPTY_PROFILE


@pytest.mark.parametrize(
    "unsafe", ["//evil.example/", "/\\evil.example", "/%2F%2Fevil.example", "/%5Cevil.example"]
)
async def test_a_return_page_that_leaves_the_site_is_dropped_at_sign_in_and_at_the_handoff(
    client, postgres_pool, jwks_harness, unsafe
):
    login = await client.get(URL_AUTH_LOGIN, params={"next": unsafe}, follow_redirects=False)
    payload = verify_login_cookie(
        login.cookies[LOGIN_COOKIE_NAME], _LOGIN_SECRET, max_age_seconds=60
    )
    assert LOGIN_RETURN_TO_KEY not in payload
    # A cookie signed with one anyway (a leaked key) still lands on the home page.
    subject = f"unsafe-next-{time.time_ns()}"
    await _handoff(client, jwks_harness, _login_cookie(), subject=subject)
    pidx = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    await _accept_terms_for(postgres_pool, pidx)
    response = await _handoff(
        client, jwks_harness, _login_cookie(next_path=unsafe), subject=subject
    )
    assert sign_in_continues_to(response) == PAGE_HOME


async def _revoke_reason(pool, token_idx: int) -> str | None:
    detail = await pool.fetchval(
        "SELECT detail FROM qiita.auth_event WHERE event_type = $1"
        " AND (detail->>'token_idx')::bigint = $2",
        AuthEventType.TOKEN_REVOKE,
        token_idx,
    )
    if detail is None:
        return None
    return (json.loads(detail) if isinstance(detail, str) else detail)["reason"]


async def test_a_browser_sign_in_started_with_a_live_session_revokes_it_with_the_mint(
    client, postgres_pool, jwks_harness
):
    """Signing in again in a browser that holds a live session of the same user
    (the session cookie was left off a page opened from another site, say)
    revokes the old session's token, so it does not stay live until it expires."""
    subject = f"replace-session-{time.time_ns()}"
    first = await _handoff(client, jwks_harness, _login_cookie(), subject=subject)
    await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    old_token = _session_token(first)
    old = await verify_api_token(postgres_pool, old_token, record_use=False)
    assert old is not None
    client.cookies.clear()
    client.cookies.set(SESSION_COOKIE_NAME, old_token)
    login = await client.get(URL_AUTH_LOGIN, follow_redirects=False)
    login_cookie = login.cookies[LOGIN_COOKIE_NAME]
    payload = verify_login_cookie(login_cookie, _LOGIN_SECRET, max_age_seconds=60)
    assert payload[LOGIN_REPLACES_KEY] == old.token_idx
    # The handoff arrives from AuthRocket's site, without the SameSite=Strict cookie.
    client.cookies.clear()
    second = await _handoff(
        client, jwks_harness, login_cookie, subject=subject, nonce=payload[LOGIN_NONCE_KEY]
    )
    assert await verify_api_token(postgres_pool, old_token, record_use=False) is None
    assert await verify_api_token(postgres_pool, _session_token(second), record_use=False)
    assert await _revoke_reason(postgres_pool, old.token_idx) == TokenRevokeReason.SESSION_REPLACED


async def test_a_sign_in_without_a_live_session_carries_nothing_to_replace(client, postgres_pool):
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    login = await client.get(URL_AUTH_LOGIN, follow_redirects=False)
    payload = verify_login_cookie(
        login.cookies[LOGIN_COOKIE_NAME], _LOGIN_SECRET, max_age_seconds=60
    )
    assert LOGIN_REPLACES_KEY not in payload


async def test_a_sign_in_as_another_user_revokes_the_replaced_session(
    client, postgres_pool, jwks_harness
):
    """Another user signing in on a browser that holds a live session revokes that
    session too: the event is on the session's holder, with the user signing in as
    the actor."""
    other = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, other.token)
    login = await client.get(URL_AUTH_LOGIN, follow_redirects=False)
    login_cookie = login.cookies[LOGIN_COOKIE_NAME]
    payload = verify_login_cookie(login_cookie, _LOGIN_SECRET, max_age_seconds=60)
    assert payload[LOGIN_REPLACES_KEY] == other.token_idx
    client.cookies.clear()
    subject = f"replace-other-{time.time_ns()}"
    response = await _handoff(
        client, jwks_harness, login_cookie, subject=subject, nonce=payload[LOGIN_NONCE_KEY]
    )
    signer = await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    assert signer is not None and signer != other.principal_idx
    assert await verify_api_token(postgres_pool, _session_token(response), record_use=False)
    assert await verify_api_token(postgres_pool, other.token, record_use=False) is None
    event = await postgres_pool.fetchrow(
        "SELECT principal_idx, actor_principal_idx, detail FROM qiita.auth_event"
        " WHERE event_type = $1 AND (detail->>'token_idx')::bigint = $2",
        AuthEventType.TOKEN_REVOKE,
        other.token_idx,
    )
    detail = json.loads(event["detail"]) if isinstance(event["detail"], str) else event["detail"]
    assert (event["principal_idx"], event["actor_principal_idx"], detail["reason"]) == (
        other.principal_idx,
        signer,
        TokenRevokeReason.SESSION_REPLACED,
    )


async def test_a_sign_in_replacing_a_session_that_ended_meanwhile_leaves_its_revocation(
    client, postgres_pool, jwks_harness
):
    """The session the sign-in replaces is signed out (in another tab, say) between
    `/auth/login` and the handoff: its revocation stands as written, and the
    handoff writes no second event."""
    other = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, other.token)
    login = await client.get(URL_AUTH_LOGIN, follow_redirects=False)
    login_cookie = login.cookies[LOGIN_COOKIE_NAME]
    payload = verify_login_cookie(login_cookie, _LOGIN_SECRET, max_age_seconds=60)
    assert payload[LOGIN_REPLACES_KEY] == other.token_idx
    await _end_session(client, other)
    revoked_at_query = "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1"
    revoked_at = await postgres_pool.fetchval(revoked_at_query, other.token_idx)
    assert revoked_at is not None
    client.cookies.clear()
    subject = f"replace-ended-{time.time_ns()}"
    response = await _handoff(
        client, jwks_harness, login_cookie, subject=subject, nonce=payload[LOGIN_NONCE_KEY]
    )
    await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    assert await verify_api_token(postgres_pool, _session_token(response), record_use=False)
    assert await postgres_pool.fetchval(revoked_at_query, other.token_idx) == revoked_at
    reasons = await postgres_pool.fetch(
        "SELECT detail->>'reason' AS reason FROM qiita.auth_event"
        " WHERE event_type = $1 AND (detail->>'token_idx')::bigint = $2",
        AuthEventType.TOKEN_REVOKE,
        other.token_idx,
    )
    assert [r["reason"] for r in reasons] == [TokenRevokeReason.SELF_REVOKE_CURRENT]


async def test_a_sign_in_naming_a_cli_token_to_replace_leaves_it_alone(
    client, postgres_pool, jwks_harness
):
    """Only a browser token is revoked as a replaced session; a `token_idx` of
    another origin in the login cookie is left as it is."""
    holder = await _session(client, postgres_pool)
    cli_token, cli_token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=holder.principal_idx,
        label="cli",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    payload = {
        "timestamp_ms": int(time.time() * 1000),
        LOGIN_NONCE_KEY: _NONCE,
        "cli": False,
        LOGIN_REPLACES_KEY: cli_token_idx,
    }
    subject = f"replace-cli-{time.time_ns()}"
    response = await _handoff(
        client, jwks_harness, sign_login_cookie(payload, _LOGIN_SECRET), subject=subject
    )
    await _principal_of_subject(client, postgres_pool, jwks_harness.issuer, subject)
    assert SESSION_COOKIE_NAME in _cookies(response)
    assert await verify_api_token(postgres_pool, cli_token, record_use=False)


async def test_sign_in_carries_a_page_path_in_the_login_cookie(client):
    login = await client.get(URL_AUTH_LOGIN, params={"next": "/ticket/7"}, follow_redirects=False)
    payload = verify_login_cookie(
        login.cookies[LOGIN_COOKIE_NAME], _LOGIN_SECRET, max_age_seconds=60
    )
    assert payload[LOGIN_RETURN_TO_KEY] == "/ticket/7"


async def test_a_stale_browser_sign_in_offers_sign_in_again_back_to_its_page(client, jwks_harness):
    response = await _handoff(
        client,
        jwks_harness,
        _login_cookie(age_ms=5 * 60 * 1000, next_path="/study"),
        subject=f"stale-{time.time_ns()}",
    )
    assert response.status_code == 401
    assert response.headers["content-type"].startswith("text/html")
    assert "<h1>The sign-in took too long</h1>" in response.text
    assert "within 60 seconds" in response.text
    assert f'href="{sign_in_location("/study")}"' in response.text
    assert "content-security-policy" in response.headers


async def test_a_sign_in_problem_with_a_live_session_follows_the_sessions_language(
    client, postgres_pool, jwks_harness
):
    """A sign-in that fails in a browser that still has a session (a stamped user who
    chose "Match my browser") renders in the browser's language, as the session's
    pages do, not in an older preferences cookie's. The page shows without
    JavaScript, although the session's pages need it."""
    session = await _session(client, postgres_pool)
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_language = '', ui_preferences_settled_at = now()"
        " WHERE principal_idx = $1",
        session.principal_idx,
    )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.headers["accept-language"] = "en"
    response = await _handoff(
        client,
        jwks_harness,
        _login_cookie(age_ms=5 * 60 * 1000),
        subject=f"stale-with-session-{time.time_ns()}",
        preferences="lang:es-MX",
    )
    assert response.status_code == 401
    assert '<html lang="en-US"' in response.text
    assert "<h1>The sign-in took too long</h1>" in response.text
    assert "data-requires-js" not in response.text


@pytest.mark.parametrize("case", ["forged", "future_dated", "missing_n", "mismatched_n"])
async def test_a_browser_sign_in_that_cannot_be_trusted_offers_sign_in_without_a_page(
    client, jwks_harness, case
):
    cookie = _login_cookie(next_path="/study")
    nonce: str | None = _NONCE
    if case == "forged":
        cookie = cookie.split(".")[0] + ".AAAA"
    elif case == "future_dated":
        cookie = _login_cookie(age_ms=-60_000, next_path="/study")
    elif case == "missing_n":
        nonce = None
    else:
        nonce = "another-n"
    response = await _handoff(
        client, jwks_harness, cookie, subject=f"untrusted-{time.time_ns()}", nonce=nonce
    )
    assert response.status_code == 401
    assert "<h1>The sign-in could not be completed</h1>" in response.text
    assert f'href="{URL_AUTH_LOGIN}"' in response.text
    assert "next=" not in response.text


@pytest.mark.parametrize("with_csrf", [False, True])
@pytest.mark.parametrize("case", ["stale", "forged", "future_dated", "missing_n", "mismatched_n"])
async def test_a_sign_in_problem_page_is_never_stored_and_sends_no_referrer(
    client, jwks_harness, case, with_csrf
):
    """The problem pages answer at the handoff's address, which carries the JWT, as
    the continue page does: `private, no-store` and `Referrer-Policy: no-referrer`,
    each exactly once, also when the preferences cookie holds a CSRF value."""
    cookie = _login_cookie(next_path="/study")
    nonce: str | None = _NONCE
    if case == "stale":
        cookie = _login_cookie(age_ms=5 * 60 * 1000, next_path="/study")
    elif case == "forged":
        cookie = cookie.split(".")[0] + ".AAAA"
    elif case == "future_dated":
        cookie = _login_cookie(age_ms=-60_000, next_path="/study")
    elif case == "missing_n":
        nonce = None
    else:
        nonce = "another-n"
    preferences = (
        preferences_cookie_value(Preferences(csrf_value=new_csrf_value())) if with_csrf else None
    )
    response = await _handoff(
        client,
        jwks_harness,
        cookie,
        subject=f"problem-headers-{time.time_ns()}",
        nonce=nonce,
        preferences=preferences,
    )
    assert response.status_code == 401
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers.get_list("cache-control") == [SESSION_PAGE_CACHE_CONTROL]
    assert response.headers.get_list(REFERRER_POLICY) == [REFERRER_POLICY_NO_REFERRER]


async def test_a_stale_cli_sign_in_keeps_the_static_401(client, jwks_harness):
    response = await _handoff(
        client, jwks_harness, _login_cookie(age_ms=5 * 60 * 1000, cli=True), subject="stale-cli"
    )
    assert response.status_code == 401
    assert response.json() == {"detail": "login session invalid or expired"}


# ---------------------------------------------------------------------------
# The session cookie on /api/v1
# ---------------------------------------------------------------------------


async def _whoami_kind(client, *, cookie: str | None, headers: dict[str, str] | None = None):
    client.cookies.clear()
    if cookie is not None:
        client.cookies.set(SESSION_COOKIE_NAME, cookie)
    response = await client.get(URL_AUTH_WHOAMI, headers=headers or {})
    return response.status_code, response.json().get("kind")


async def test_the_api_counts_the_cookie_only_with_the_matching_csrf_header(client, postgres_pool):
    session = await _session(client, postgres_pool)
    assert await _whoami_kind(client, cookie=session.token) == (200, "anonymous")
    wrong = {CSRF_HEADER: "x" * 43}
    assert await _whoami_kind(client, cookie=session.token, headers=wrong) == (200, "anonymous")
    right = {CSRF_HEADER: session.csrf_value}
    assert await _whoami_kind(client, cookie=session.token, headers=right) == (200, "human")


async def test_a_cookie_only_call_to_a_route_that_needs_a_principal_is_refused(
    client, postgres_pool
):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    refused = await client.post(URL_AUTH_TOKEN_REVOKE_CURRENT)
    public = await client.get(URL_REFERENCE_PREFIX)
    assert refused.status_code == 401
    assert public.status_code == 200


async def test_an_authorization_header_never_falls_back_to_the_cookie(client, postgres_pool):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    response = await client.get(
        URL_AUTH_WHOAMI,
        headers={"Authorization": "Bearer qk_" + "x" * 43, CSRF_HEADER: session.csrf_value},
    )
    assert response.status_code == 401


async def test_a_cli_token_in_the_session_cookie_is_no_session(client, postgres_pool):
    session = await _session(client, postgres_pool)
    cli_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=session.principal_idx,
        label="cli",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    assert await _whoami_kind(
        client, cookie=cli_token, headers={CSRF_HEADER: session.csrf_value}
    ) == (200, "anonymous")
    client.cookies.clear()
    client.cookies.set(SESSION_COOKIE_NAME, cli_token)
    page = await client.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS, follow_redirects=False)
    assert page.status_code == 303
    assert page.headers["location"].startswith(URL_AUTH_LOGIN)


# ---------------------------------------------------------------------------
# The idle limit
# ---------------------------------------------------------------------------


async def _age(pool, token_idx: int, *, created: timedelta, last_used: timedelta | None) -> None:
    await pool.execute(
        "UPDATE qiita.api_token SET created_at = now() - $2::interval,"
        " last_used_at = CASE WHEN $3::interval IS NULL THEN NULL ELSE now() - $3::interval END"
        " WHERE token_idx = $1",
        token_idx,
        created,
        last_used,
    )


async def _drain_use_writes() -> None:
    from qiita_control_plane.auth import token as token_module

    if token_module._background_tasks:
        await asyncio.gather(*token_module._background_tasks)


@pytest.mark.parametrize(
    ("created", "last_used", "alive"),
    [
        (timedelta(hours=1), timedelta(minutes=29), True),
        (timedelta(hours=1), timedelta(minutes=31), False),
        (timedelta(minutes=29), None, True),
        (timedelta(minutes=31), None, False),
    ],
)
async def test_a_browser_token_idle_past_the_limit_is_refused(
    client, postgres_pool, created, last_used, alive
):
    session = await _session(client, postgres_pool)
    await _age(postgres_pool, session.token_idx, created=created, last_used=last_used)
    verified = await verify_api_token(postgres_pool, session.token, record_use=False)
    assert (verified is not None) is alive


async def test_the_idle_limit_does_not_apply_to_a_cli_token(client, postgres_pool):
    session = await _session(client, postgres_pool)
    token, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=session.principal_idx,
        label="cli",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    await _age(postgres_pool, token_idx, created=timedelta(days=2), last_used=timedelta(days=1))
    assert await verify_api_token(postgres_pool, token, record_use=False) is not None


async def test_a_refresh_request_records_no_use_and_an_ordinary_one_does(client, postgres_pool):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    await client.get(PAGE_HOME, headers={REFRESH_HEADER: "1"})
    await _drain_use_writes()
    after_refresh = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    await client.get(PAGE_HOME)
    await _drain_use_writes()
    after_visit = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    assert after_refresh is None
    assert after_visit is not None


async def test_an_api_call_with_a_wrong_csrf_header_records_no_use(client, postgres_pool):
    """On `/api/v1` the cookie's use is recorded only once the header matches."""
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    wrong = await client.get(URL_AUTH_WHOAMI, headers={CSRF_HEADER: "x" * 43})
    await _drain_use_writes()
    after_wrong = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    right = await client.get(URL_AUTH_WHOAMI, headers={CSRF_HEADER: session.csrf_value})
    await _drain_use_writes()
    after_right = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    assert (wrong.json()["kind"], right.json()["kind"]) == ("anonymous", "human")
    assert after_wrong is None
    assert after_right is not None


async def test_an_api_refresh_with_the_cookie_records_no_use_and_an_ordinary_call_does(
    client, postgres_pool
):
    """The idle warning's session check (`static/pages/session.js`) calls whoami with
    the cookie, the CSRF header and the refresh header; that call leaves the session
    to go idle, the same call without the refresh header counts as use."""
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    refresh = await client.get(
        URL_AUTH_WHOAMI, headers={CSRF_HEADER: session.csrf_value, REFRESH_HEADER: "1"}
    )
    await _drain_use_writes()
    after_refresh = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    ordinary = await client.get(URL_AUTH_WHOAMI, headers={CSRF_HEADER: session.csrf_value})
    await _drain_use_writes()
    after_ordinary = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    assert (refresh.json()["kind"], ordinary.json()["kind"]) == ("human", "human")
    assert after_refresh is None
    assert after_ordinary is not None


async def test_refreshing_past_the_idle_limit_ends_the_session(client, postgres_pool):
    """A page left refreshing does not keep the session: refreshes up to the limit
    pass and record nothing, and the first one past it finds no session."""
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    almost = BROWSER_SESSION_IDLE_LIMIT - timedelta(seconds=2)
    await _age(postgres_pool, session.token_idx, created=almost, last_used=None)
    before = await client.get(PAGE_HOME, headers={REFRESH_HEADER: "1"})
    await _drain_use_writes()
    await asyncio.sleep(3)
    after = await client.get(PAGE_HOME, headers={REFRESH_HEADER: "1"})
    assert "<h1>Your work at a glance</h1>" in before.text
    assert "<h1>Your work at a glance</h1>" not in after.text
    assert f'action="{PAGE_LOGOUT}"' not in after.text


# ---------------------------------------------------------------------------
# Sign-out and revoke-current
# ---------------------------------------------------------------------------


async def test_revoke_current_revokes_the_calling_token_with_its_own_reason(client, postgres_pool):
    session = await _session(client, postgres_pool, accept_terms=False)
    token, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=session.principal_idx,
        label="cli",
        scopes=["self:token"],
        origin=TokenOrigin.CLI,
    )
    response = await client.post(
        URL_AUTH_TOKEN_REVOKE_CURRENT, headers={"Authorization": f"Bearer {token}"}
    )
    assert response.status_code == 204
    again = await client.get(URL_AUTH_WHOAMI, headers={"Authorization": f"Bearer {token}"})
    assert again.status_code == 401
    detail = await postgres_pool.fetchval(
        "SELECT detail FROM qiita.auth_event WHERE event_type = $1 AND principal_idx = $2",
        AuthEventType.TOKEN_REVOKE,
        session.principal_idx,
    )
    detail = json.loads(detail) if isinstance(detail, str) else detail
    assert detail == {"token_idx": token_idx, "reason": TokenRevokeReason.SELF_REVOKE_CURRENT}
    other = await verify_api_token(postgres_pool, session.token, record_use=False)
    assert other is not None


async def test_revoke_current_needs_a_principal(client):
    response = await client.post(URL_AUTH_TOKEN_REVOKE_CURRENT)
    assert response.status_code == 401


async def test_logout_revokes_the_session_and_clears_both_cookies(client, postgres_pool):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    response = await client.post(
        PAGE_LOGOUT, data={CSRF_FORM_FIELD: session.csrf_value}, follow_redirects=False
    )
    assert (response.status_code, response.headers["location"]) == (303, PAGE_HOME)
    assert response.headers["clear-site-data"] == '"cache", "storage"'
    revoked = await postgres_pool.fetchval(
        "SELECT revoked_at IS NOT NULL FROM qiita.api_token WHERE token_idx = $1",
        session.token_idx,
    )
    assert revoked
    for name in (SESSION_COOKIE_NAME, PREFERENCES_COOKIE_NAME):
        cleared = _cookies(response)[name]
        assert cleared.split(";")[0] in (f"{name}=", f'{name}=""')
        attributes = _attributes(cleared)
        assert attributes["max-age"] == "0" and attributes["path"] == "/"
        assert "secure" in attributes and "domain" not in attributes
    # The revoked token is no session even if a browser kept the cookie.
    after = await client.get(PAGE_HOME)
    assert f'action="{PAGE_LOGOUT}"' not in after.text


async def test_logout_without_the_csrf_value_is_refused_and_keeps_the_session(
    client, postgres_pool
):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    response = await client.post(PAGE_LOGOUT, data={"x": "1"})
    assert response.status_code == 403
    assert await verify_api_token(postgres_pool, session.token, record_use=False) is not None


async def _end_session(client, session) -> None:
    """Revoke the session's token and leave the browser's cookies as they are, as an
    admin does, or "Sign out of all browsers" in another browser."""
    response = await client.post(
        URL_AUTH_TOKEN_REVOKE_CURRENT, headers={"Authorization": f"Bearer {session.token}"}
    )
    assert response.status_code == 204


def _assert_session_cookie_cleared(response) -> None:
    cleared = _cookies(response)[SESSION_COOKIE_NAME]
    assert cleared.split(";")[0] in (f"{SESSION_COOKIE_NAME}=", f'{SESSION_COOKIE_NAME}=""')
    attributes = _attributes(cleared)
    assert attributes["max-age"] == "0" and "secure" in attributes


async def test_logout_after_the_session_ended_signs_the_browser_out(client, postgres_pool):
    """A page loaded before its session ended posts sign-out with the ended
    session's value: the browser is signed out, not shown the 403 page."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:es-MX|csrf:{new_csrf_value()}")
    response = await client.post(
        PAGE_LOGOUT, data={CSRF_FORM_FIELD: session.csrf_value}, follow_redirects=False
    )
    assert (response.status_code, response.headers["location"]) == (303, PAGE_HOME)
    assert response.headers["clear-site-data"] == '"cache", "storage"'
    _assert_session_cookie_cleared(response)
    assert PREFERENCES_COOKIE_NAME in _cookies(response)


async def test_logout_without_the_session_cookie_and_a_wrong_value_is_refused(client):
    """A post that does not carry the session cookie, as every post another site
    starts does not (SameSite=Strict), keeps the 403 page and clears nothing."""
    client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:es-MX|csrf:{new_csrf_value()}")
    response = await client.post(
        PAGE_LOGOUT, data={CSRF_FORM_FIELD: new_csrf_value()}, follow_redirects=False
    )
    assert response.status_code == 403
    assert "set-cookie" not in response.headers


def _assert_moves_on_to(response, location: str) -> None:
    """The page that a form posted after its session ended gets
    (`pages.csrf._sign_in_again`): 200, not stored, and on at once to `location` by a
    meta refresh and a link, with no redirect."""
    assert response.status_code == 200
    assert "location" not in response.headers
    assert response.headers["cache-control"] == "no-store"
    assert f'<meta http-equiv="refresh" content="0; url={location}">' in response.text
    assert f'<a class="btn btn-primary" href="{location}">' in response.text


async def test_a_form_posted_after_its_session_ended_goes_to_sign_in(client, postgres_pool):
    """A dismiss form from a page loaded before the session ended: nothing is
    dismissed, the dead session cookie is dropped, and the browser goes on to sign
    in, coming back to the form's return page."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    dismiss = PAGE_TICKET_DISMISS.format(n=1)
    response = await client.post(
        dismiss,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_RETURN_TO: PAGE_HOME},
        follow_redirects=False,
    )
    _assert_moves_on_to(response, sign_in_location(PAGE_HOME))
    assert "<h1>You were signed out</h1>" in response.text
    assert "Sign in again</a>" in response.text
    _assert_session_cookie_cleared(response)
    from_referer = await client.post(
        dismiss,
        data={CSRF_FORM_FIELD: session.csrf_value},
        headers={"Referer": "https://test/ticket/1?state=failed"},
        follow_redirects=False,
    )
    _assert_moves_on_to(from_referer, sign_in_location("/ticket/1?state=failed"))
    elsewhere = await client.post(
        dismiss,
        data={CSRF_FORM_FIELD: session.csrf_value},
        headers={"Referer": "https://evil.example/ticket/1"},
        follow_redirects=False,
    )
    _assert_moves_on_to(elsewhere, sign_in_location(None))


async def test_a_form_from_a_page_answered_to_a_post_does_not_return_to_the_posts_path(
    client, postgres_pool
):
    """A form on a page rendered in answer to a refused post (an access change,
    rendered at the post's path), posted after its session ended: its `Referer` is the
    post's path, which a GET answers with 405, so the sign-in goes to its default. A
    form on the study page itself returns there."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    access = PAGE_STUDY_ACCESS.format(handle="QS1")
    study = PAGE_STUDY.format(handle="QS1")
    for referer, expected in ((access, None), (study, study)):
        client.cookies.set(SESSION_COOKIE_NAME, session.token)
        response = await client.post(
            access,
            data={CSRF_FORM_FIELD: session.csrf_value},
            headers={"Referer": f"https://test{referer}"},
            follow_redirects=False,
        )
        _assert_moves_on_to(response, sign_in_location(expected))
    assert (await client.get(access)).status_code == 405


async def test_a_form_posted_after_its_session_ended_returns_without_an_earlier_notice(
    client, postgres_pool
):
    """The `Referer` of a page opened with the notice of an earlier post (Settings'
    `?saved=true`, a ticket's `?notice=rerun`): the sign-in returns to the page
    without it, since this post saved nothing; the page's other query parameters
    stay."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    for referer, expected in (
        (f"{PAGE_SETTINGS}?saved=true", PAGE_SETTINGS),
        ("/ticket/1?state=failed&notice=rerun", "/ticket/1?state=failed"),
        (PAGE_SETTINGS, PAGE_SETTINGS),
    ):
        client.cookies.set(SESSION_COOKIE_NAME, session.token)
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: session.csrf_value, FIELD_LANGUAGE: "en-US"},
            headers={"Referer": f"https://test{referer}"},
            follow_redirects=False,
        )
        _assert_moves_on_to(response, sign_in_location(expected))


async def test_a_form_with_a_live_sessions_wrong_value_is_still_refused(client, postgres_pool):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    response = await client.post(
        PAGE_TICKET_DISMISS.format(n=1),
        data={CSRF_FORM_FIELD: new_csrf_value(), FIELD_RETURN_TO: PAGE_HOME},
        follow_redirects=False,
    )
    assert response.status_code == 403


async def test_a_settings_post_after_its_session_ended_goes_to_sign_in(client, postgres_pool):
    """A Settings form from a page loaded before the session ended, in a browser
    that also has a preferences cookie: the browser goes on to sign in and comes back
    to Settings, rather than getting the anonymous form again."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:es-MX|csrf:{new_csrf_value()}")
    response = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_LANGUAGE: "en-US"},
        headers={"Referer": f"https://test{PAGE_SETTINGS}"},
        follow_redirects=False,
    )
    _assert_moves_on_to(response, sign_in_location(PAGE_SETTINGS))
    _assert_session_cookie_cleared(response)


async def test_stay_signed_in_from_the_script_after_the_session_ended_answers_401(
    client, postgres_pool
):
    """The idle warning's background post, sent with the ended session's cookie and
    its value in the header, gets 401, not the 403 page."""
    session = await _session(client, postgres_pool)
    await _end_session(client, session)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:es-MX|csrf:{new_csrf_value()}")
    response = await client.post(
        PAGE_STAY_SIGNED_IN,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_RETURN_TO: PAGE_HOME},
        headers={CSRF_HEADER: session.csrf_value},
        follow_redirects=False,
    )
    assert response.status_code == 401
    assert response.headers["cache-control"] == "no-store"
    # The API reads the same cookie and header as no session (`/api/v1` is not a
    # page path, so the pages' check does not answer it).
    assert await _whoami_kind(
        client, cookie=session.token, headers={CSRF_HEADER: session.csrf_value}
    ) == (200, "anonymous")


async def test_a_header_post_with_a_live_sessions_wrong_value_or_no_session_is_refused(
    client, postgres_pool
):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    live = await client.post(PAGE_STAY_SIGNED_IN, headers={CSRF_HEADER: new_csrf_value()})
    assert live.status_code == 403
    client.cookies.clear()
    client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:es-MX|csrf:{new_csrf_value()}")
    no_session = await client.post(PAGE_STAY_SIGNED_IN, headers={CSRF_HEADER: session.csrf_value})
    assert no_session.status_code == 403


async def test_sign_out_of_all_browsers_revokes_only_browser_tokens(client, postgres_pool):
    session = await _session(client, postgres_pool)
    other = await mint_browser_session(postgres_pool, principal_idx=session.principal_idx)
    cli_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=session.principal_idx,
        label="cli",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    response = await client.post(
        PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
        data={CSRF_FORM_FIELD: session.csrf_value},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert await verify_api_token(postgres_pool, session.token, record_use=False) is None
    assert await verify_api_token(postgres_pool, other.token, record_use=False) is None
    assert await verify_api_token(postgres_pool, cli_token, record_use=False) is not None


# ---------------------------------------------------------------------------
# The terms prompt and page gating
# ---------------------------------------------------------------------------


async def test_before_acceptance_signed_in_pages_send_the_user_to_the_prompt(client, postgres_pool):
    session = await _session(client, postgres_pool, accept_terms=False)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    gated = await client.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS, follow_redirects=False)
    landing = await client.get(PAGE_HOME)
    assert gated.headers["location"] == terms_prompt_location(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)
    assert f'href="{terms_prompt_location(PAGE_HOME)}"' in landing.text
    assert "<h1>Your work at a glance</h1>" not in landing.text


def _accept_form(session) -> dict[str, str]:
    """The prompt's form accepting the current terms, going on to Settings."""
    return {
        CSRF_FORM_FIELD: session.csrf_value,
        "version": current_terms_version(),
        "next": "/settings",
        "confirm_abs": "yes",
    }


async def test_accepting_through_the_prompt_records_it_and_the_next_page_merges(
    client, postgres_pool
):
    session = await _session(client, postgres_pool, accept_terms=False)
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_color_scheme = 'light' WHERE principal_idx = $1",
        session.principal_idx,
    )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:bogus")
    prompt = await client.get(f"{PAGE_TERMS_ACCEPT}?next=/settings")
    assert prompt.status_code == 200
    assert f'name="version" value="{current_terms_version()}"' in prompt.text
    response = await client.post(
        PAGE_TERMS_ACCEPT, data=_accept_form(session), follow_redirects=False
    )
    assert (response.status_code, response.headers["location"]) == (303, "/settings")
    accepted = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.terms_acceptance WHERE principal_idx = $1",
        session.principal_idx,
    )
    assert accepted == 1
    assert await _stamp(postgres_pool, session.principal_idx) is None
    home = await client.get(PAGE_HOME)
    # Only the empty language is filled: the scheme is set, the density's cookie
    # value is outside the allowed set.
    assert await _profile(postgres_pool, session.principal_idx) == {
        "ui_language": "es-MX",
        "ui_color_scheme": "light",
        "ui_density": "",
    }
    assert '<html lang="es-MX"' in home.text
    assert "<h1>Tu trabajo de un vistazo</h1>" in home.text


async def test_re_accepting_after_a_terms_change_does_not_merge(client, postgres_pool):
    """The user's Settings were merged at an earlier acceptance and they later chose
    "Match my browser" (profile `''`); after accepting a new terms version, a stale
    cookie from before sign-in does not overwrite that choice."""
    session = await _session(client, postgres_pool, accept_terms=False)
    await postgres_pool.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)",
        session.principal_idx,
        "an-earlier-version",
    )
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_preferences_settled_at = now() - interval '1 day'"
        " WHERE principal_idx = $1",
        session.principal_idx,
    )
    stamp = await _stamp(postgres_pool, session.principal_idx)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark")
    response = await client.post(
        PAGE_TERMS_ACCEPT, data=_accept_form(session), follow_redirects=False
    )
    assert (response.status_code, response.headers["location"]) == (303, "/settings")
    assert (await client.get(PAGE_HOME)).status_code == 200
    accepted = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.terms_acceptance WHERE principal_idx = $1",
        session.principal_idx,
    )
    assert accepted == 2
    assert await _profile(postgres_pool, session.principal_idx) == _EMPTY_PROFILE
    assert await _stamp(postgres_pool, session.principal_idx) == stamp


async def test_posting_the_prompt_again_after_the_merge_does_not_merge_again(client, postgres_pool):
    """A second post of the prompt from the session that accepted (another tab, a
    resubmitted form) records nothing new and leaves a profile choice made since."""
    session = await _session(client, postgres_pool, accept_terms=False)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    first = await client.post(PAGE_TERMS_ACCEPT, data=_accept_form(session), follow_redirects=False)
    assert first.status_code == 303
    await client.get(PAGE_HOME)
    assert await _profile(postgres_pool, session.principal_idx) == _MERGED_PROFILE
    await _clear_profile(postgres_pool, session.principal_idx)
    again = await client.post(PAGE_TERMS_ACCEPT, data=_accept_form(session), follow_redirects=False)
    assert (again.status_code, again.headers["location"]) == (303, "/settings")
    await client.get(PAGE_HOME)
    assert await _profile(postgres_pool, session.principal_idx) == _EMPTY_PROFILE


async def test_a_match_my_browser_choice_after_the_merge_survives_a_later_cookie(
    client, postgres_pool
):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    await client.get(PAGE_HOME)
    assert await _profile(postgres_pool, session.principal_idx) == _MERGED_PROFILE
    saved = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_LANGUAGE: ""},
        follow_redirects=False,
    )
    assert saved.status_code == 303
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    assert (await client.get(PAGE_HOME)).status_code == 200
    assert (await _profile(postgres_pool, session.principal_idx))["ui_language"] == ""


async def test_a_signed_in_settings_save_writes_the_profile(client, postgres_pool):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    response = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_DENSITY: "compact", FIELD_LANGUAGE: ""},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert PREFERENCES_COOKIE_NAME not in _cookies(response)
    profile = await postgres_pool.fetchrow(
        "SELECT ui_language, ui_density FROM qiita.user WHERE principal_idx = $1",
        session.principal_idx,
    )
    assert dict(profile) == {"ui_language": "", "ui_density": "compact"}


async def test_a_settings_save_before_the_fill_keeps_the_users_choice(client, postgres_pool):
    """An accepted user whose fill has not run saves "Match my browser" with an
    older preferences cookie: the save sends the fill first, so '' is stored and the
    stamp set, and the page the redirect opens fills nothing over it."""
    session = await _session(client, postgres_pool)
    assert await _stamp(postgres_pool, session.principal_idx) is None
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    saved = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_LANGUAGE: ""},
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    stamp = await _stamp(postgres_pool, session.principal_idx)
    assert stamp is not None
    assert (await client.get(saved.headers["location"])).status_code == 200
    assert (await _profile(postgres_pool, session.principal_idx))["ui_language"] == ""
    assert await _stamp(postgres_pool, session.principal_idx) == stamp


async def test_a_settings_save_after_the_fill_sends_no_fill(client, postgres_pool, monkeypatch):
    patches = _record_patches(monkeypatch)
    session = await _session(client, postgres_pool)
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_preferences_settled_at = now() WHERE principal_idx = $1",
        session.principal_idx,
    )
    stamp = await _stamp(postgres_pool, session.principal_idx)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    saved = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, FIELD_LANGUAGE: ""},
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    assert (await client.get(saved.headers["location"])).status_code == 200
    assert patches == []
    assert (await _profile(postgres_pool, session.principal_idx))["ui_language"] == ""
    assert await _stamp(postgres_pool, session.principal_idx) == stamp


def _page_profile_calls(monkeypatch, *, failed_fills=0, raise_first_read=False):
    """The `PATCH /user/me` bodies sent through `pages.session` (the fill; the
    Settings save's own `PATCH` goes through `pages.settings` and is not recorded),
    with their statuses, passed through to the API, except that each of the first
    `failed_fills` `fill_empty` calls answers 503, and the first profile read
    through `pages.session` raises when `raise_first_read` (the terms read,
    `GET /auth/whoami`, passes through)."""
    from qiita_control_plane.pages import session as session_module
    from qiita_control_plane.pages.api_client import ApiAnswer

    real = session_module.call_api
    patches: list[tuple[object, int]] = []
    pending = {"fills": failed_fills, "read": raise_first_read}

    async def call(request, method, url, **kwargs):
        body = kwargs.get("json")
        if (method, url) == ("GET", URL_USER_ME) and pending["read"]:
            pending["read"] = False
            raise ValueError("1 validation error for UserResponse")
        if method == "PATCH" and body and body.get("fill_empty") and pending["fills"]:
            pending["fills"] -= 1
            patches.append((body, 503))
            return ApiAnswer(503, {"detail": "unavailable"})
        answer = await real(request, method, url, **kwargs)
        if method == "PATCH":
            patches.append((body, answer.status_code))
        return answer

    monkeypatch.setattr(session_module, "call_api", call)
    return patches


_MATCH_MY_BROWSER_FORM = {FIELD_LANGUAGE: "", FIELD_COLOR_SCHEME: "", FIELD_DENSITY: ""}


async def _save_match_my_browser_then_follow(client, session) -> None:
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
    saved = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, **_MATCH_MY_BROWSER_FORM},
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    assert (await client.get(saved.headers["location"])).status_code == 200


async def test_a_failed_fill_before_a_save_does_not_fill_over_it_on_the_redirect(
    client, postgres_pool, monkeypatch
):
    """The fill before the save answers 503 and the save writes '': the save's
    write sets the stamp, so the page the redirect opens sends no fill and '' stays."""
    patches = _page_profile_calls(monkeypatch, failed_fills=1)
    session = await _session(client, postgres_pool)
    await _save_match_my_browser_then_follow(client, session)
    assert patches == [({"fill_empty": True, "ui_language": "es-MX"}, 503)]
    assert await _profile(postgres_pool, session.principal_idx) == _EMPTY_PROFILE
    assert await _stamp(postgres_pool, session.principal_idx) is not None


async def _cli_toggle(pool, pidx: int) -> bool:
    return await pool.fetchval(
        "SELECT ui_show_cli_commands FROM qiita.user WHERE principal_idx = $1", pidx
    )


@pytest.mark.parametrize(
    "form",
    [
        {**_MATCH_MY_BROWSER_FORM, FIELD_SHOW_CLI_COMMANDS: ["false", "false"]},
        {FIELD_LANGUAGE: "es-MX", FIELD_RETURN_TO: PAGE_HOME},
    ],
    ids=["settings-form", "language-switch"],
)
async def test_a_save_whose_profile_read_fails_leaves_the_profile_as_stored(
    client, postgres_pool, monkeypatch, form
):
    """A user set en-US and the CLI toggle (stamped). The POST's profile read
    raises: the Settings form and the header's language switch answer 503 with the
    Settings page saying so, and the stored profile, toggle and stamp are
    unchanged."""
    patches = _page_profile_calls(monkeypatch, raise_first_read=True)
    session = await _session(client, postgres_pool)
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_language = 'en-US', ui_show_cli_commands = true,"
        " ui_preferences_settled_at = now() WHERE principal_idx = $1",
        session.principal_idx,
    )
    stamp = await _stamp(postgres_pool, session.principal_idx)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    saved = await client.post(
        PAGE_SETTINGS,
        data={CSRF_FORM_FIELD: session.csrf_value, **form},
        follow_redirects=False,
    )
    assert saved.status_code == 503, saved.text
    assert "No se pudo leer tu perfil" in saved.text
    assert patches == []
    assert await _profile(postgres_pool, session.principal_idx) == {
        **_EMPTY_PROFILE,
        "ui_language": "en-US",
    }
    assert await _cli_toggle(postgres_pool, session.principal_idx)
    assert await _stamp(postgres_pool, session.principal_idx) == stamp


async def test_settings_whose_profile_read_fails_shows_no_form(client, postgres_pool, monkeypatch):
    _page_profile_calls(monkeypatch, raise_first_read=True)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    page = await client.get(PAGE_SETTINGS)
    assert page.status_code == 200, page.text
    assert "No se pudo leer tu perfil" in page.text
    assert shown_settings(page.text) == {}


async def test_a_language_switch_while_the_fill_fails_stores_the_cookies_other_settings(
    client, postgres_pool, monkeypatch
):
    """The fill before the header's language switch answers 503: the profile
    stores the switched language with the cookie's color scheme and density, and
    the save sets the stamp."""
    patches = _page_profile_calls(monkeypatch, failed_fills=1)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    saved = await client.post(
        PAGE_SETTINGS,
        data={
            CSRF_FORM_FIELD: session.csrf_value,
            FIELD_LANGUAGE: "en-US",
            FIELD_RETURN_TO: PAGE_HOME,
        },
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    assert patches == [({"fill_empty": True, **_MERGED_PROFILE}, 503)]
    assert await _profile(postgres_pool, session.principal_idx) == {
        **_MERGED_PROFILE,
        "ui_language": "en-US",
    }
    assert await _stamp(postgres_pool, session.principal_idx) is not None


async def test_a_save_after_a_409_whose_re_read_fails_keeps_the_users_setting(
    client, postgres_pool, monkeypatch
):
    """Between the POST's profile read (unstamped, nothing set) and its fill, the
    user sets the color scheme (written here as `PATCH /user/me` would, stamp
    included): the real route answers the fill 409, and the profile re-read after
    it answers 503. The header's language switch then writes only the language."""
    from qiita_control_plane.pages import session as session_module
    from qiita_control_plane.pages.api_client import ApiAnswer

    session = await _session(client, postgres_pool)
    real = session_module.call_api
    fills: list[int] = []
    pending = {"reread_fails": False}

    async def call(request, method, url, **kwargs):
        body = kwargs.get("json")
        if method == "PATCH" and body and body.get("fill_empty"):
            await postgres_pool.execute(
                "UPDATE qiita.user SET ui_color_scheme = 'light',"
                " ui_preferences_settled_at = now() WHERE principal_idx = $1",
                session.principal_idx,
            )
            answer = await real(request, method, url, **kwargs)
            fills.append(answer.status_code)
            pending["reread_fails"] = True
            return answer
        if method == "GET" and pending["reread_fails"]:
            pending["reread_fails"] = False
            return ApiAnswer(503, {"detail": "unavailable"})
        return await real(request, method, url, **kwargs)

    monkeypatch.setattr(session_module, "call_api", call)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    saved = await client.post(
        PAGE_SETTINGS,
        data={
            CSRF_FORM_FIELD: session.csrf_value,
            FIELD_LANGUAGE: "en-US",
            FIELD_RETURN_TO: PAGE_HOME,
        },
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    assert fills == [409]
    assert not pending["reread_fails"]
    assert await _profile(postgres_pool, session.principal_idx) == {
        **_EMPTY_PROFILE,
        "ui_language": "en-US",
        "ui_color_scheme": "light",
    }


async def test_a_save_of_one_setting_while_the_fill_fails_keeps_the_cookies_others(
    client, postgres_pool, monkeypatch
):
    """The fill on `GET /settings` and the one before the save both answer 503.
    The form preselects the cookie's settings, the user changes only the CLI toggle
    and saves the form as shown: the profile stores the cookie's settings with the
    toggle, and the save sets the stamp."""
    patches = _page_profile_calls(monkeypatch, failed_fills=2)
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    client.cookies.set(PREFERENCES_COOKIE_NAME, _COOKIE_PREFERENCES)
    page = await client.get(PAGE_SETTINGS)
    assert page.status_code == 200, page.text
    shown = shown_settings(page.text)
    assert shown == {
        FIELD_LANGUAGE: "es-MX",
        FIELD_COLOR_SCHEME: "dark",
        FIELD_DENSITY: "compact",
    }
    saved = await client.post(
        PAGE_SETTINGS,
        data={
            CSRF_FORM_FIELD: session.csrf_value,
            **shown,
            FIELD_SHOW_CLI_COMMANDS: ["false", "true"],
        },
        follow_redirects=False,
    )
    assert saved.status_code == 303, saved.text
    fill = {"fill_empty": True, **_MERGED_PROFILE}
    assert patches == [(fill, 503), (fill, 503)]
    assert await _profile(postgres_pool, session.principal_idx) == _MERGED_PROFILE
    assert await _cli_toggle(postgres_pool, session.principal_idx)
    assert await _stamp(postgres_pool, session.principal_idx) is not None


# ---------------------------------------------------------------------------
# A change of system role
# ---------------------------------------------------------------------------


async def test_a_role_change_ends_the_browser_session(client, postgres_pool, human_admin_session):
    session = await _session(client, postgres_pool)
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    before = await client.get(PAGE_HOME)
    client.cookies.clear()
    changed = await client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=session.principal_idx),
        json={"system_role": SystemRole.WET_LAB_ADMIN, "reason": "test"},
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    )
    client.cookies.set(SESSION_COOKIE_NAME, session.token)
    after = await client.get(PAGE_HOME)
    api = await _whoami_kind(
        client, cookie=session.token, headers={CSRF_HEADER: session.csrf_value}
    )
    assert changed.status_code == 204, changed.text
    assert "<h1>Your work at a glance</h1>" in before.text
    assert "<h1>Your work at a glance</h1>" not in after.text
    assert api == (200, "anonymous")

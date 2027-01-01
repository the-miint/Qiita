"""Pages rendered for a browser session, without a database: the session's viewer
is stubbed (`as_viewer`) and the pages' in-process API calls are recorded
(`api_stub`). The DB-tier tests in `tests/routes/test_browser_session.py` drive
the same paths with real tokens."""

import inspect
import logging
import re
import time
from http.cookies import SimpleCookie

import pytest
from fastapi.routing import RouteContext
from qiita_common.api_paths import (
    URL_AUTH_HANDOFF,
    URL_AUTH_LOGIN,
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_TOKEN_REVOKE_CURRENT,
    URL_AUTH_WHOAMI,
    URL_TERMS,
    URL_TERMS_ACCEPTANCE,
    URL_USER_ME,
)
from qiita_common.auth_constants import API_PREFIX, LAST_USED_AT_COALESCE_INTERVAL
from qiita_common.models import TermsAcceptanceState
from qiita_common.models.user import UiDensity, UiLanguage
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_HOME,
    PAGE_LOGOUT,
    PAGE_REFERENCE,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STAY_SIGNED_IN,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_LIST,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
    PAGE_TERMS,
    PAGE_TERMS_ACCEPT,
    PAGE_TICKET,
    PAGE_TICKET_DISMISS,
    PAGE_TICKET_RERUN,
)
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Mount

from qiita_control_plane.auth.browser_session import (
    CSRF_HEADER,
    REFRESH_HEADER,
    SESSION_COOKIE_NAME,
)
from qiita_control_plane.auth.token import BROWSER_SESSION_IDLE_LIMIT, new_csrf_value
from qiita_control_plane.pages import session as session_module
from qiita_control_plane.pages.access import PageAccess
from qiita_control_plane.pages.api_client import ApiAnswer, UnreadableAnswer
from qiita_control_plane.pages.csrf import (
    _REFUSED_FORM_ANSWER,
    SAFE_METHODS,
    CsrfMiddleware,
    _matching_route,
    csrf_checked,
)
from qiita_control_plane.pages.install import PAGE_ROUTERS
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
    parse_preferences_cookie,
    preferences_cookie_value,
)
from qiita_control_plane.pages.rendering import (
    IDLE_WARNING_LEAD,
    SCHEME_MATCH_DEVICE,
    SESSION_PAGE_CACHE_CONTROL,
    STATIC_DIR,
)
from qiita_control_plane.pages.return_path import return_path_to, safe_return_path
from qiita_control_plane.pages.routing import PageRoute, page_fragment, sends_profile_fill
from qiita_control_plane.pages.session import (
    SETTLED_STAMP_FIELD,
    PageViewer,
    merge_preferences_into_profile,
    profile_fill,
)
from qiita_control_plane.pages.settings import SAVED_LOCATION, render_form_again
from qiita_control_plane.pages.sign_in import SignInProblem, render_sign_in_problem
from qiita_control_plane.pages.sign_out import CLEAR_SITE_DATA, ended_sign_out
from qiita_control_plane.route_walk import walk_routes
from qiita_control_plane.testing.html_checks import shown_settings

from .conftest import SESSION_CSRF, SESSION_TOKEN, client_for, return_fields, stub_session

_FORM = {"content-type": "application/x-www-form-urlencoded"}

_TERMS = {
    "version": "2027-01-01",
    "terms_url": "https://qiita.example/terms",
    "terms": "First paragraph.\n\nSecond <b>paragraph</b>.",
    "abs_statement": "The ABS statement.",
    "data_user_notice": "The notice for data users.",
}


def _set_cookies(response) -> dict[str, str]:
    """Each Set-Cookie header of the response, by cookie name."""
    cookies = {}
    for header in response.headers.get_list("set-cookie"):
        cookies[header.split("=", 1)[0]] = header
    return cookies


# ---------------------------------------------------------------------------
# Return-to
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value",
    [
        "//evil.example/x",
        "/\\evil.example",
        "/%2F%2Fevil.example",
        "/%2f%2fevil.example",
        "/%5Cevil.example",
        "/%252F%252Fevil.example",
        "https://evil.example/",
        "evil.example",
        f"{API_PREFIX}/auth/whoami",
        # Paths outside the pages, percent-encoded.
        "/%61pi/v1/auth/whoami",
        "/%2561pi/v1/auth/whoami",
        "/%64ocs",
        "/%73tatic/pages/app.css",
        "",
        None,
    ],
)
def test_a_return_path_that_leaves_the_pages_is_refused(value):
    assert safe_return_path(value) is None


def test_a_page_path_with_a_query_is_a_return_path():
    assert safe_return_path("/study?after=QS12") == "/study?after=QS12"


@pytest.mark.parametrize("value", ["/%73tudy", "/study/QS%31", "/study?q=%61pi%2Fv1"])
def test_a_percent_encoded_page_path_is_a_return_path(value):
    assert safe_return_path(value) == value


@pytest.mark.parametrize(
    ("path", "query", "expected"),
    [
        (PAGE_SETTINGS, "saved=true", PAGE_SETTINGS),
        (PAGE_SETTINGS, "profile=saved", PAGE_SETTINGS),
        ("/study/QS1", "notice=access_granted", "/study/QS1"),
        ("/ticket/1", "state=failed&notice=rerun", "/ticket/1?state=failed"),
        (PAGE_HOME, "dismissed=3&x=a%20b", "/?x=a%20b"),
        (PAGE_SETTINGS, "%73aved=true", PAGE_SETTINGS),
        # A query with no notice parameter is kept as it was.
        ("/study", "q=a+b&after=QS12", "/study?q=a+b&after=QS12"),
        ("/study", "", "/study"),
        (f"{API_PREFIX}/auth/whoami", "notice=rerun", None),
    ],
)
def test_a_return_path_to_a_page_leaves_out_the_notice_of_a_post(path, query, expected):
    assert return_path_to(path, query) == expected


def test_sign_in_and_terms_locations_carry_the_return_path():
    assert sign_in_location("/study?after=QS12") == f"{URL_AUTH_LOGIN}?next=/study%3Fafter%3DQS12"
    assert sign_in_location(None) == URL_AUTH_LOGIN
    assert terms_prompt_location("/ticket") == f"{PAGE_TERMS_ACCEPT}?next=/ticket"


_LOGIN_SECRET = b"\x22" * 32
_HANDOFF_JWT = "eyJSECRETJWT.payload.sig"


@pytest.fixture
def handoff_app(main_app, monkeypatch):
    """The production app with the settings the handoff's cookie checks read, and
    placeholders for the pool and verifier its dependencies fetch. The refusals
    answer before the JWT is read or the database is reached."""
    from .conftest import page_settings

    monkeypatch.setattr(main_app.state, "pool", object(), raising=False)
    monkeypatch.setattr(main_app.state, "oidc_verifier", object(), raising=False)

    main_app.state.settings = page_settings(
        login_cookie_secret_key=_LOGIN_SECRET,
        authrocket_loginrocket_url="https://test-realm.example/lr",
        qiita_endpoint_url="https://test-qiita.example",
        auth_handoff_freshness_seconds=60,
    )
    return main_app


def _stale_login_cookie() -> str:
    from qiita_control_plane.auth.handoff import (
        LOGIN_NONCE_KEY,
        LOGIN_RETURN_TO_KEY,
        sign_login_cookie,
    )

    payload = {
        "timestamp_ms": int(time.time() * 1000) - 5 * 60 * 1000,
        LOGIN_NONCE_KEY: "n",
        "cli": False,
        LOGIN_RETURN_TO_KEY: "/study",
    }
    return sign_login_cookie(payload, _LOGIN_SECRET)


@pytest.mark.parametrize("case", ["stale", "forged"])
@pytest.mark.parametrize("with_prefs_csrf", [False, True])
async def test_the_sign_in_problem_pages_never_carry_the_handoff_query(
    handoff_app, case, with_prefs_csrf
):
    """The handoff's refusal pages render under the API path, whose query holds the
    sign-in's JWT. A visitor with a CSRF value in the preferences cookie gets the
    language switch form; its return field is the home page, not that URL."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME, LOGIN_NONCE_KEY

    login_cookie = _stale_login_cookie()
    if case == "forged":
        login_cookie = login_cookie.split(".")[0] + ".AAAA"
    async with client_for(handoff_app) as client:
        if with_prefs_csrf:
            client.cookies.set(
                PREFERENCES_COOKIE_NAME,
                preferences_cookie_value(Preferences(csrf_value=new_csrf_value())),
            )
        client.cookies.set(LOGIN_COOKIE_NAME, login_cookie)
        response = await client.get(
            URL_AUTH_HANDOFF, params={LOGIN_NONCE_KEY: "n", "token": _HANDOFF_JWT}
        )
    assert response.status_code == 401
    assert "<h1>The sign-in" in response.text
    assert _HANDOFF_JWT not in response.text
    assert "auth/handoff?" not in response.text
    has_switch = f'name="{FIELD_RETURN_TO}" value="{PAGE_HOME}"' in response.text
    assert has_switch is with_prefs_csrf


def test_a_page_path_with_dot_segments_is_not_a_return_path():
    for value in (
        "/foo/../api/v1/auth/whoami",
        "/%2e%2e/api/v1/auth/whoami",
        "/%2E%2E/api/v1/auth/whoami",
        "/.//evil.example",
        "/x/..//evil.example",
        "/study/.",
        "/study/%2e?x=1",
        "/%252e%252e/api",
    ):
        assert safe_return_path(value) is None, value
    # A dot inside a segment is not a dot segment.
    assert safe_return_path("/study/QS1.json") == "/study/QS1.json"
    assert safe_return_path("/study?q=..") == "/study?q=.."


# ---------------------------------------------------------------------------
# Access and gating
# ---------------------------------------------------------------------------


def _page_routes(app) -> list[RouteContext]:
    return [route for route in walk_routes(app) if isinstance(route.original_route, PageRoute)]


def test_only_the_listed_pages_serve_viewers_without_an_accepted_session(main_app):
    """A page route is SIGNED_IN unless its router says otherwise; this pins which
    say otherwise, so widening one is a visible change."""
    loose = {
        (method, route.path): route.original_route.access
        for route in _page_routes(main_app)
        for method in route.methods - {"HEAD"}
        if route.original_route.access is not PageAccess.SIGNED_IN
    }
    assert loose == {
        ("GET", PAGE_HOME): PageAccess.PUBLIC,
        ("GET", PAGE_STUDY_LIST): PageAccess.PUBLIC,
        ("GET", PAGE_STUDY): PageAccess.PUBLIC,
        ("GET", PAGE_REFERENCE): PageAccess.PUBLIC,
        ("GET", PAGE_ABOUT): PageAccess.PUBLIC,
        ("GET", PAGE_SETTINGS): PageAccess.PUBLIC,
        ("POST", PAGE_SETTINGS): PageAccess.PUBLIC,
        ("GET", PAGE_TERMS): PageAccess.PUBLIC,
        ("POST", PAGE_LOGOUT): PageAccess.PUBLIC,
        ("POST", PAGE_STAY_SIGNED_IN): PageAccess.PUBLIC,
        ("GET", PAGE_TERMS_ACCEPT): PageAccess.SESSION,
        ("POST", PAGE_TERMS_ACCEPT): PageAccess.SESSION,
    }


# Each page route answering a method other than GET, with the page its form is sent
# from: the route calls `rendering.set_form_page` with that page, so the pages it
# renders return there (`rendering.page_return_path`).
_FORM_PAGE_OF_POST = {
    ("POST", PAGE_TICKET_RERUN): PAGE_TICKET,
    ("POST", PAGE_TICKET_DISMISS): PAGE_TICKET,
    ("POST", PAGE_STUDY_ACCESS): PAGE_STUDY,
    ("POST", PAGE_STUDY_TRADITIONAL_KNOWLEDGE): PAGE_STUDY,
    ("POST", PAGE_SETTINGS): PAGE_SETTINGS,
    ("POST", PAGE_SETTINGS_PROFILE): PAGE_SETTINGS,
    ("POST", PAGE_TERMS_ACCEPT): PAGE_TERMS_ACCEPT,
}
# Page routes answering a method other than GET that render no page of their own:
# they answer a redirect, and on an error the page route's 500 page, whose forms go
# to the home page.
_REDIRECT_ONLY_POSTS = {
    ("POST", PAGE_LOGOUT),
    ("POST", PAGE_STAY_SIGNED_IN),
    ("POST", PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS),
}


def test_every_page_route_answering_a_post_names_its_form_page_or_renders_none(main_app):
    """A page rendered in answer to a POST returns to the page `set_form_page` named,
    else to the home page. A new non-GET page route goes in one of the two sets
    above, so that choice is made for it."""
    assert not _FORM_PAGE_OF_POST.keys() & _REDIRECT_ONLY_POSTS
    routes = {
        (method, route.path): route
        for route in _page_routes(main_app)
        for method in route.methods - {"GET", "HEAD"}
    }
    assert routes.keys() == _FORM_PAGE_OF_POST.keys() | _REDIRECT_ONLY_POSTS
    gets = {route.path for route in _page_routes(main_app) if "GET" in route.methods}
    for key, form_page in _FORM_PAGE_OF_POST.items():
        assert form_page in gets, key
        source = inspect.getsource(inspect.unwrap(routes[key].endpoint))
        assert "set_form_page(request, " in source, key
    for key in _REDIRECT_ONLY_POSTS:
        source = inspect.getsource(inspect.unwrap(routes[key].endpoint))
        assert "set_form_page(" not in source, key


async def test_a_signed_in_page_sends_a_visitor_without_a_session_to_sign_in(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)
    assert response.status_code == 303
    assert response.headers["location"] == sign_in_location(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)


async def test_a_signed_in_page_sends_a_user_who_has_not_accepted_to_the_prompt(
    main_app, as_viewer
):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)
    assert response.status_code == 303
    assert response.headers["location"] == terms_prompt_location(
        PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS
    )


async def test_the_prompt_sends_a_visitor_without_a_session_to_sign_in(main_app):
    async with client_for(main_app) as client:
        response = await client.get(f"{PAGE_TERMS_ACCEPT}?next=/study")
    assert response.status_code == 303
    assert response.headers["location"] == sign_in_location(f"{PAGE_TERMS_ACCEPT}?next=/study")


# ---------------------------------------------------------------------------
# The central CSRF check
# ---------------------------------------------------------------------------


def _filled(path: str) -> str:
    return re.sub(r"\{[^}]+\}", "QS1", path)


def _unsafe_routes(app) -> list[tuple[str, str]]:
    return [
        (method, route.path)
        for route in walk_routes(app)
        if not isinstance(route.original_route, Mount)
        for method in route.methods - SAFE_METHODS
    ]


def test_every_unsafe_route_is_behind_a_csrf_rule(main_app):
    """A non-GET route on a page path is checked by the pages' middleware, which the
    app installs; one under the API takes the session cookie only with the CSRF
    header (the resolver). A non-GET route anywhere else would be behind neither.
    The next test sends each checked route a request the middleware refuses."""
    assert CsrfMiddleware in [middleware.cls for middleware in main_app.user_middleware]
    unsafe = _unsafe_routes(main_app)
    assert unsafe
    for method, path in unsafe:
        assert csrf_checked(method, path) or path.startswith(f"{API_PREFIX}/"), (method, path)


async def test_every_unsafe_page_route_refuses_a_post_without_the_csrf_value(main_app):
    """Each non-GET route on a page path, page router or not, posted to without the
    preferences cookie's value (no cookie and no field; the cookie and no field; the
    cookie and a wrong field) answers 403 before its handler runs: the 403 page, or,
    for the anonymous Settings form with the cookie, the form again."""
    routes = [
        (method, path) for method, path in _unsafe_routes(main_app) if csrf_checked(method, path)
    ]
    assert {
        (method, route.path)
        for route in _page_routes(main_app)
        for method in route.methods - SAFE_METHODS
    } <= set(routes)
    prefs = preferences_cookie_value(Preferences(csrf_value=new_csrf_value()))
    async with client_for(main_app) as client:
        for method, path in routes:
            for cookie, field in ((None, None), (prefs, None), (prefs, "x" * 43)):
                client.cookies.clear()
                if cookie:
                    client.cookies.set(PREFERENCES_COOKIE_NAME, cookie)
                data = {CSRF_FORM_FIELD: field} if field else {"other": "1"}
                response = await client.request(method, _filled(path), data=data, headers=_FORM)
                assert response.status_code == 403, (method, path, cookie, field)
                if (method, path, cookie is None) == ("POST", PAGE_SETTINGS, False):
                    # The anonymous Settings form again (`settings.render_form_again`).
                    assert "Nothing was saved" in response.text
                else:
                    assert "<h1>This form cannot be accepted</h1>" in response.text


def test_the_check_finds_each_page_route_and_the_answer_its_endpoint_declares(main_app):
    """The check finds the route a request goes to before routing
    (`csrf._matching_route`): for each page route's methods and path, that route,
    whose endpoint carries the answer `refused_form_answer` declares on it."""

    def matching(method, path):
        scope = {"type": "http", "method": method, "path": path, "app": main_app}
        return _matching_route(scope | {"root_path": "", "query_string": b"", "headers": []})

    for router in PAGE_ROUTERS:
        for route in walk_routes(router):
            for method in route.methods:
                found = matching(method, _filled(route.path))
                assert found is not None, (method, route.path)
                assert found.endpoint is route.endpoint, (method, route.path)
    answers = {
        path: getattr(matching("POST", path).endpoint, _REFUSED_FORM_ANSWER, None)
        for path in (PAGE_SETTINGS, PAGE_LOGOUT)
    }
    assert answers == {PAGE_SETTINGS: render_form_again, PAGE_LOGOUT: ended_sign_out}


@pytest.mark.parametrize("accepted", [False, True])
async def test_a_session_form_must_carry_the_sessions_value_not_the_cookies(
    main_app, as_viewer, api_stub, accepted
):
    """A session's Settings post carrying the preferences cookie's value is the 403
    page, not the anonymous form again (`settings.render_form_again` serves only a
    viewer without a session)."""
    as_viewer(stub_session(accepted=accepted))
    prefs_csrf = new_csrf_value()
    async with client_for(main_app) as client:
        client.cookies.set(
            PREFERENCES_COOKIE_NAME, preferences_cookie_value(Preferences(csrf_value=prefs_csrf))
        )
        refused = await client.post(
            PAGE_SETTINGS, data={CSRF_FORM_FIELD: prefs_csrf, FIELD_DENSITY: "compact"}
        )
        by_field = await client.post(
            PAGE_SETTINGS, data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_DENSITY: "compact"}
        )
        by_header = await client.post(
            PAGE_SETTINGS, data={FIELD_DENSITY: "compact"}, headers={CSRF_HEADER: SESSION_CSRF}
        )
    assert refused.status_code == 403
    assert "<h1>This form cannot be accepted</h1>" in refused.text
    assert "Nothing was saved" not in refused.text
    assert by_field.status_code == 303
    assert by_header.status_code == 303


@pytest.mark.parametrize("header_value", ["x" * 43, "", "c" * 42])
async def test_a_wrong_csrf_header_is_refused_even_with_the_right_field(
    main_app, as_viewer, api_stub, header_value
):
    """A present header decides alone: a wrong or empty one is the 403 page, though
    the form field carries the session's value, and the handler does not run."""
    as_viewer(stub_session(accepted=True))
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_DENSITY: "compact"},
            headers={CSRF_HEADER: header_value},
        )
    assert response.status_code == 403
    assert "<h1>This form cannot be accepted</h1>" in response.text
    assert api_stub.calls == []


async def test_a_wrong_method_on_a_page_still_answers_405(main_app):
    """No route answers the method, so no handler runs and there is nothing to check."""
    async with client_for(main_app) as client:
        response = await client.put(PAGE_SETTINGS, data={"x": "1"})
    assert response.status_code == 405


# ---------------------------------------------------------------------------
# What a session's page carries
# ---------------------------------------------------------------------------


async def test_a_session_page_carries_the_sign_out_form_and_the_idle_limit(main_app, as_viewer):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    body = response.text
    assert response.status_code == 200
    assert response.headers["cache-control"] == SESSION_PAGE_CACHE_CONTROL
    assert response.headers["vary"] == "Cookie"
    assert "set-cookie" not in response.headers
    assert f'action="{PAGE_LOGOUT}"' in body
    assert f'name="{CSRF_FORM_FIELD}" value="{SESSION_CSRF}"' in body
    assert SESSION_TOKEN not in body
    idle = int(BROWSER_SESSION_IDLE_LIMIT.total_seconds())
    slack = int(LAST_USED_AT_COALESCE_INTERVAL.total_seconds())
    lead = int(IDLE_WARNING_LEAD.total_seconds())
    assert (
        f'data-idle-limit-seconds="{idle}" data-idle-slack-seconds="{slack}"'
        f' data-idle-warning-lead-seconds="{lead}" data-csrf-header="{CSRF_HEADER}"'
        f' data-refresh-header="{REFRESH_HEADER}" data-whoami-url="{URL_AUTH_WHOAMI}"'
    ) in body
    assert 'id="idle-warning"' in body and f'action="{PAGE_STAY_SIGNED_IN}"' in body


async def test_the_idle_warning_prints_the_idle_limit_as_every_page_does(
    main_app, as_viewer, monkeypatch
):
    """The warning's text reads the idle limit in whole minutes (`rendering.whole_units`),
    the value the landing page and About print."""
    from datetime import timedelta

    from qiita_control_plane.pages import rendering

    monkeypatch.setattr(rendering, "BROWSER_SESSION_IDLE_LIMIT", timedelta(minutes=12))
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    warning = response.text.split('id="idle-warning-text">')[1].split("</p>")[0]
    assert warning.startswith("After 12 minutes without activity you are signed out.")


def test_the_idle_warning_comes_at_least_20_seconds_before_the_server_refuses():
    """WCAG 2.2.1 Extend asks for at least 20 seconds. The script warns `lead` before
    (render - slack + limit), the earliest the server can refuse."""
    assert IDLE_WARNING_LEAD.total_seconds() >= 20
    assert IDLE_WARNING_LEAD < BROWSER_SESSION_IDLE_LIMIT - LAST_USED_AT_COALESCE_INTERVAL


def test_the_idle_script_takes_its_limits_from_the_page():
    script = (STATIC_DIR / "pages" / "session.js").read_text()
    for name in (
        "data-idle-limit-seconds",
        "data-idle-slack-seconds",
        "data-idle-warning-lead",
        "data-refresh-header",
        "data-whoami-url",
    ):
        assert name in script
    assert "1800" not in script and "30 *" not in script


async def test_a_signed_in_view_needs_javascript_and_an_anonymous_view_does_not(
    main_app, as_viewer, api_stub
):
    noscript = (STATIC_DIR / "pages" / "noscript.css").read_text()
    assert "body[data-requires-js] main > :not(.noscript-message) { display: none; }" in noscript
    as_viewer(stub_session(accepted=True))
    async with client_for(main_app) as client:
        signed_in = await client.get(PAGE_HOME)
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        before_acceptance = await client.get(PAGE_HOME)
    assert "<body data-requires-js>" in signed_in.text
    assert '<div class="noscript-message">' in signed_in.text
    assert "<body>" in before_acceptance.text


# ---------------------------------------------------------------------------
# `/`: landing, Home, or landing with the prompt
# ---------------------------------------------------------------------------


async def test_home_for_a_signed_in_user(main_app, as_viewer, api_stub):
    as_viewer(stub_session(accepted=True))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_HOME)
    assert "<h1>Your work at a glance</h1>" in response.text
    assert "service-status" not in response.text


async def test_the_landing_with_a_link_to_the_prompt_before_acceptance(main_app, as_viewer):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_HOME)
    assert "service-status" in response.text
    assert f'href="{terms_prompt_location(PAGE_HOME)}"' in response.text
    assert ">Sign in<" not in response.text


# ---------------------------------------------------------------------------
# Sign-out, sign-out of all browsers, "Stay signed in"
# ---------------------------------------------------------------------------


def _assert_signed_out(response) -> None:
    assert response.status_code == 303
    assert response.headers["location"] == PAGE_HOME
    assert response.headers["clear-site-data"] == CLEAR_SITE_DATA
    cookies = _set_cookies(response)
    for name, samesite in ((SESSION_COOKIE_NAME, "strict"), (PREFERENCES_COOKIE_NAME, "lax")):
        parsed = SimpleCookie()
        parsed.load(cookies[name])
        morsel = parsed[name]
        assert morsel.value == ""
        assert morsel["max-age"] == "0"
        assert morsel["secure"] is True
        assert morsel["httponly"] is True
        assert morsel["path"] == "/"
        assert morsel["domain"] == ""
        assert morsel["samesite"].lower() == samesite


async def test_sign_out_revokes_the_sessions_token_and_clears_both_cookies(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(accepted=False))
    api_stub.answers[("POST", URL_AUTH_TOKEN_REVOKE_CURRENT)] = ApiAnswer(204, None)
    async with client_for(main_app) as client:
        response = await client.post(PAGE_LOGOUT, data={CSRF_FORM_FIELD: SESSION_CSRF})
    _assert_signed_out(response)
    assert api_stub.calls == [
        {
            "method": "POST",
            "url": URL_AUTH_TOKEN_REVOKE_CURRENT,
            "token": SESSION_TOKEN,
            "params": None,
            "json": None,
        }
    ]


@pytest.fixture
def profile_read_raises(main_app, monkeypatch, api_stub):
    """A live accepted session from the cookie, whose in-process `GET /user/me`
    raises (a stored row the response model rejects, say); every other in-process
    call goes to `api_stub`."""
    from qiita_common.auth_constants import TokenOrigin

    from qiita_control_plane.auth.token import VerifiedToken
    from qiita_control_plane.pages import session as session_module

    async def verify(pool, plaintext, *, record_use):
        return VerifiedToken(
            principal_idx=2,
            token_idx=1,
            scopes=frozenset(),
            origin=TokenOrigin.BROWSER,
            csrf_value=SESSION_CSRF,
        )

    async def accepted(*_args, **_kwargs):
        return TermsAcceptanceState.ACCEPTED

    async def call(request, method, url, **kwargs):
        if (method, url) == ("GET", URL_USER_ME):
            raise ValueError("1 validation error for UserResponse")
        return await api_stub(request, method, url, **kwargs)

    monkeypatch.setattr(main_app.state, "pool", object(), raising=False)
    monkeypatch.setattr(session_module, "verify_session_token", verify)
    monkeypatch.setattr(session_module, "read_terms_state", accepted)
    monkeypatch.setattr(session_module, "call_api", call)
    return api_stub


async def test_a_profile_read_that_raises_leaves_a_session_that_can_sign_out(
    main_app, profile_read_raises, caplog
):
    profile_read_raises.answers[("POST", URL_AUTH_TOKEN_REVOKE_CURRENT)] = ApiAnswer(204, None)
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        page = await client.get(PAGE_SETTINGS)
        response = await client.post(PAGE_LOGOUT, data={CSRF_FORM_FIELD: SESSION_CSRF})
    assert page.status_code == 200
    assert f'action="{PAGE_LOGOUT}"' in page.text
    assert "profile read for a page raised" in caplog.text
    _assert_signed_out(response)
    assert [call["url"] for call in profile_read_raises.calls] == [URL_AUTH_TOKEN_REVOKE_CURRENT]


async def test_sign_out_without_a_session_still_clears_the_cookies(main_app, api_stub):
    csrf = new_csrf_value()
    async with client_for(main_app) as client:
        client.cookies.set(
            PREFERENCES_COOKIE_NAME, preferences_cookie_value(Preferences(csrf_value=csrf))
        )
        response = await client.post(PAGE_LOGOUT, data={CSRF_FORM_FIELD: csrf})
    _assert_signed_out(response)
    assert api_stub.calls == []


async def test_a_failed_revocation_keeps_the_cookies_and_answers_500(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    api_stub.answers[("POST", URL_AUTH_TOKEN_REVOKE_CURRENT)] = ApiAnswer(503, {"detail": "x"})
    async with client_for(main_app) as client:
        response = await client.post(PAGE_LOGOUT, data={CSRF_FORM_FIELD: SESSION_CSRF})
    assert response.status_code == 500
    assert SESSION_COOKIE_NAME not in _set_cookies(response)


async def test_sign_out_of_all_browsers_confirms_then_revokes_every_browser_token(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session())
    async with client_for(main_app) as client:
        page = await client.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)
        response = await client.post(
            PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS, data={CSRF_FORM_FIELD: SESSION_CSRF}
        )
    assert page.status_code == 200
    assert f'action="{PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS}"' in page.text
    _assert_signed_out(response)
    revoke = [c for c in api_stub.calls if c["url"] == URL_AUTH_TOKEN_REVOKE_ALL]
    assert revoke == [
        {
            "method": "POST",
            "url": URL_AUTH_TOKEN_REVOKE_ALL,
            "token": SESSION_TOKEN,
            "params": {"origin": "browser"},
            "json": None,
        }
    ]


@pytest.mark.parametrize("accepted", [True, False])
async def test_stay_signed_in_calls_whoami_with_the_sessions_token(
    main_app, as_viewer, api_stub, accepted
):
    as_viewer(stub_session(accepted=accepted))
    api_stub.answers[("GET", URL_AUTH_WHOAMI)] = ApiAnswer(200, {"kind": "human"})
    async with client_for(main_app) as client:
        by_script = await client.post(
            PAGE_STAY_SIGNED_IN, data={"x": "1"}, headers={CSRF_HEADER: SESSION_CSRF}
        )
        by_form = await client.post(
            PAGE_STAY_SIGNED_IN,
            data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_RETURN_TO: "/settings"},
        )
    assert by_script.status_code == 204
    assert (by_form.status_code, by_form.headers["location"]) == (303, "/settings")
    whoami = [c for c in api_stub.calls if c["url"] == URL_AUTH_WHOAMI]
    assert [c["token"] for c in whoami] == [SESSION_TOKEN, SESSION_TOKEN]
    assert all(c["method"] == "GET" for c in api_stub.calls)


async def test_stay_signed_in_without_a_session_answers_401_to_the_script(main_app, api_stub):
    csrf = new_csrf_value()
    async with client_for(main_app) as client:
        client.cookies.set(
            PREFERENCES_COOKIE_NAME, preferences_cookie_value(Preferences(csrf_value=csrf))
        )
        response = await client.post(PAGE_STAY_SIGNED_IN, headers={CSRF_HEADER: csrf})
    assert response.status_code == 401
    assert api_stub.calls == []


# ---------------------------------------------------------------------------
# The terms page and prompt
# ---------------------------------------------------------------------------


async def test_the_terms_page_shows_the_terms_abs_statement_notice_and_version(main_app, api_stub):
    api_stub.answers[("GET", URL_TERMS)] = ApiAnswer(200, _TERMS)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_TERMS)
    body = response.text
    assert response.status_code == 200
    assert "Version 2027-01-01" in body
    assert "<p>First paragraph.</p>" in body
    assert "Second &lt;b&gt;paragraph&lt;/b&gt;." in body
    assert "The ABS statement." in body and "The notice for data users." in body
    assert [c["token"] for c in api_stub.calls] == [None]


async def test_the_terms_pages_say_when_the_terms_are_unavailable(main_app, as_viewer, api_stub):
    reason = "the terms of use are unavailable on this deployment; write to help@example.org"
    api_stub.answers[("GET", URL_TERMS)] = ApiAnswer(503, {"detail": reason})
    async with client_for(main_app) as client:
        page = await client.get(PAGE_TERMS)
    as_viewer(stub_session(accepted=False, terms=TermsAcceptanceState.TERMS_UNAVAILABLE))
    async with client_for(main_app) as client:
        prompt = await client.get(PAGE_TERMS_ACCEPT)
    for response in (page, prompt):
        assert response.status_code == 503
        assert "The terms of use are unavailable" in response.text
        assert reason in response.text


async def test_the_prompt_shows_the_version_and_keeps_next(main_app, as_viewer, api_stub):
    as_viewer(stub_session(accepted=False))
    api_stub.answers[("GET", URL_TERMS)] = ApiAnswer(200, _TERMS)
    async with client_for(main_app) as client:
        response = await client.get(f"{PAGE_TERMS_ACCEPT}?next=/study%3Fafter%3DQS3")
        unsafe = await client.get(f"{PAGE_TERMS_ACCEPT}?next=//evil.example")
    assert 'name="version" value="2027-01-01"' in response.text
    assert 'name="next" value="/study?after=QS3"' in response.text
    assert 'name="next" value=""' in unsafe.text


async def test_the_prompt_sends_an_accepted_user_on(main_app, as_viewer):
    as_viewer(stub_session(accepted=True))
    async with client_for(main_app) as client:
        response = await client.get(f"{PAGE_TERMS_ACCEPT}?next=/settings")
    assert (response.status_code, response.headers["location"]) == (303, "/settings")


@pytest.mark.parametrize("accepted", [False, True], ids=["first-acceptance", "already-accepted"])
async def test_accepting_records_the_shown_version_and_goes_on(
    main_app, as_viewer, api_stub, accepted
):
    """The prompt's post records the acceptance and nothing else, also for a session
    that has already accepted (a second tab, a resubmitted form): the preferences
    cookie fills the profile at a page view (`pages.session`), not here."""
    as_viewer(stub_session(accepted=accepted))
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark")
        response = await client.post(
            PAGE_TERMS_ACCEPT,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                "version": "2027-01-01",
                "next": "/settings",
                "confirm_abs": "yes",
            },
        )
    assert (response.status_code, response.headers["location"]) == (303, "/settings")
    assert api_stub.calls == [
        {
            "method": "POST",
            "url": URL_TERMS_ACCEPTANCE,
            "token": SESSION_TOKEN,
            "params": None,
            "json": {"version": "2027-01-01"},
        }
    ]


@pytest.mark.parametrize("next_value", ["//evil.example", "https://evil.example/", ""])
async def test_accepting_goes_home_when_next_is_not_a_page_path(
    main_app, as_viewer, api_stub, next_value
):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_TERMS_ACCEPT,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                "version": "v",
                "next": next_value,
                "confirm_abs": "yes",
            },
        )
    assert (response.status_code, response.headers["location"]) == (303, PAGE_HOME)


async def test_accepting_without_confirming_the_abs_statement_shows_the_prompt_again(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(accepted=False))
    api_stub.answers[("GET", URL_TERMS)] = ApiAnswer(200, _TERMS)
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_TERMS_ACCEPT,
            data={CSRF_FORM_FIELD: SESSION_CSRF, "version": "2027-01-01", "next": "/study/QS1"},
        )
    assert response.status_code == 400
    assert "Confirm the access and benefit-sharing statement to accept." in response.text
    # The header's forms return to the prompt, still carrying the page to go on to.
    assert return_fields(response.text) == {terms_prompt_location("/study/QS1")}
    assert not [c for c in api_stub.calls if c["url"] == URL_TERMS_ACCEPTANCE]


def test_profile_fill_takes_the_cookies_set_values():
    cookie = parse_preferences_cookie("lang:es-MX|scheme:bogus|density:compact")
    assert profile_fill(cookie) == {"ui_language": "es-MX", "ui_density": "compact"}
    assert profile_fill(Preferences(csrf_value=SESSION_CSRF)) == {}


async def test_the_merge_sends_fill_empty_and_answers_the_profile(monkeypatch):
    calls = []

    async def call(request, method, url, *, token=None, json=None, **_):
        calls.append((method, url, token, json))
        return ApiAnswer(200, {"ui_language": "es-MX", "ui_preferences_settled_at": "t"})

    monkeypatch.setattr(session_module, "call_api", call)
    merged = await merge_preferences_into_profile(
        None, SESSION_TOKEN, Preferences(language=UiLanguage.ES_MX, density=UiDensity.UNSET)
    )
    assert merged.profile == {"ui_language": "es-MX", "ui_preferences_settled_at": "t"}
    assert merged.stamped
    assert calls == [
        ("PATCH", URL_USER_ME, SESSION_TOKEN, {"fill_empty": True, "ui_language": "es-MX"})
    ]


async def test_the_merge_without_a_cookie_still_sends_fill_empty(monkeypatch):
    calls = []

    async def call(request, method, url, *, token=None, json=None, **_):
        calls.append(json)
        return ApiAnswer(200, {})

    monkeypatch.setattr(session_module, "call_api", call)
    await merge_preferences_into_profile(None, SESSION_TOKEN, Preferences())
    assert calls == [{"fill_empty": True}]


@pytest.mark.parametrize(
    ("outcome", "logged", "stamped"),
    [
        ("raises", "preferences merge into the profile raised", False),
        ("500", "preferences merge into the profile failed: 500", False),
        (
            "409 then the re-read fails",
            "profile re-read after the preferences merge's 409 failed",
            True,
        ),
        (
            "409 then the re-read raises",
            "profile re-read after the preferences merge's 409 raised",
            True,
        ),
    ],
)
async def test_a_failed_merge_is_logged_and_answers_no_profile(
    monkeypatch, caplog, outcome, logged, stamped
):
    """Each failure is logged once at warning or above, naming the call that failed:
    after a 409, the profile re-read, not the merge. The answer carries no profile,
    and says the stamp is set when the fill answered 409."""

    async def call(_request, method, *_a, **_k):
        if outcome == "raises":
            raise RuntimeError("boom")
        if method == "PATCH" and outcome.startswith("409"):
            return ApiAnswer(409, {"detail": "already filled"})
        if outcome.endswith("raises"):
            raise RuntimeError("boom")
        return ApiAnswer(500, {"detail": "no"})

    monkeypatch.setattr(session_module, "call_api", call)
    with caplog.at_level(logging.WARNING, logger=session_module.__name__):
        merged = await merge_preferences_into_profile(None, SESSION_TOKEN, Preferences())
    assert merged.profile is None
    assert merged.stamped is stamped
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1, warnings
    assert warnings[0].startswith(logged), warnings


def _unfilled_profile() -> dict[str, object]:
    return {
        "ui_language": "",
        "ui_color_scheme": "",
        "ui_density": "",
        "ui_show_cli_commands": False,
        "ui_preferences_settled_at": None,
    }


async def test_only_a_page_route_sends_the_fill(main_app, as_viewer, api_stub):
    """A post the CSRF check refuses and the 404 page for a path no route answers
    read the viewer but send no `fill_empty`; a page route does."""
    as_viewer(stub_session(profile=_unfilled_profile()))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(
        200, {**_unfilled_profile(), "ui_language": "es-MX", "ui_preferences_settled_at": "t"}
    )
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        refused = await client.post(PAGE_SETTINGS, data={CSRF_FORM_FIELD: "x" * 43})
        missing = await client.get("/no-such-page")
        assert (refused.status_code, missing.status_code) == (403, 404)
        assert not [c for c in api_stub.calls if c["method"] == "PATCH"]
        assert (await client.get(PAGE_SETTINGS)).status_code == 200
    assert [c["json"] for c in api_stub.calls if c["method"] == "PATCH"] == [
        {"fill_empty": True, "ui_language": "es-MX"}
    ]


def _patches(api_stub) -> list[object]:
    return [c["json"] for c in api_stub.calls if c["method"] == "PATCH"]


@pytest.mark.parametrize(
    "path", [PAGE_LOGOUT, PAGE_STAY_SIGNED_IN, PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS]
)
async def test_a_post_page_route_sends_no_fill(main_app, as_viewer, api_stub, path):
    """A POST page route that does not write the profile (sign-out, "Stay signed
    in", sign-out of all browsers) sends no `fill_empty`, though its CSRF check
    passes and its page route runs."""
    as_viewer(stub_session(profile=_unfilled_profile()))
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.post(
            path, data={CSRF_FORM_FIELD: SESSION_CSRF}, follow_redirects=False
        )
        assert response.status_code < 400, response.text
    assert _patches(api_stub) == []


_SETTINGS_FORM = {FIELD_LANGUAGE: "", FIELD_COLOR_SCHEME: "", FIELD_DENSITY: ""}
_SETTINGS_FORM_PATCH = {"ui_language": "", "ui_color_scheme": "", "ui_density": ""}
_LANGUAGE_SWITCH = {FIELD_LANGUAGE: "es-MX", FIELD_RETURN_TO: PAGE_HOME}


@pytest.mark.parametrize(
    ("form", "save"),
    [(_SETTINGS_FORM, _SETTINGS_FORM_PATCH), (_LANGUAGE_SWITCH, {"ui_language": "es-MX"})],
    ids=["settings-form", "language-switch"],
)
async def test_a_signed_in_save_before_the_fill_sends_the_fill_first(
    main_app, as_viewer, api_stub, form, save
):
    """A signed-in user whose fill has not run saves Settings (or switches the
    language in the header): the fill goes first and the user's own `PATCH` after
    it, so their choices are the ones stored."""
    as_viewer(stub_session(profile=_unfilled_profile()))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(
        200, {**_unfilled_profile(), "ui_language": "es-MX", "ui_preferences_settled_at": "t"}
    )
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.post(
            PAGE_SETTINGS, data={CSRF_FORM_FIELD: SESSION_CSRF, **form}, follow_redirects=False
        )
    assert response.status_code == 303, response.text
    assert _patches(api_stub) == [{"fill_empty": True, "ui_language": "es-MX"}, save]


async def test_a_signed_in_save_after_the_fill_sends_only_the_save(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, **_SETTINGS_FORM},
            follow_redirects=False,
        )
    assert response.status_code == 303, response.text
    assert _patches(api_stub) == [_SETTINGS_FORM_PATCH]


async def test_a_failed_fill_before_a_save_is_logged_and_the_save_goes_ahead(
    main_app, as_viewer, api_stub, monkeypatch, caplog
):
    async def failing(request, method, url, **kwargs):
        return ApiAnswer(500, {"detail": "boom"})

    monkeypatch.setattr(session_module, "call_api", failing)
    as_viewer(stub_session(profile=_unfilled_profile()))
    caplog.set_level(logging.WARNING, logger=session_module.__name__)
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, **_SETTINGS_FORM},
            follow_redirects=False,
        )
    assert response.status_code == 303, response.text
    assert _patches(api_stub) == [_SETTINGS_FORM_PATCH]
    assert "preferences merge into the profile failed: 500" in caplog.text


class _ProfileApi:
    """`GET` and `PATCH /user/me` against one stored profile, for the pages' call
    order only: these tests pin which calls the pages send and when. What the API
    does with those calls (which fields a `fill_empty` call fills, when the stamp is
    set, what a 409 means) is pinned by the database-backed tests of the browser
    session pages and of `PATCH /user/me`, which run the real route. A `GET` answers
    the stored profile; the first `GET` raises when `raise_first_read`. A
    `fill_empty` call answers 503 for each of the first `failed_fills`, else 409
    without changing anything (this fake does not fill). Any other `PATCH` writes its
    fields and sets no stamp: a test that needs the stamp the route sets seeds it in
    `stored`. Every call is recorded with its status."""

    def __init__(self, *, failed_fills: int = 0, raise_first_read: bool = False):
        self.stored: dict[str, object] = _unfilled_profile()
        self.calls: list[tuple[str, object, int]] = []
        self._failed_fills = failed_fills
        self._raise_read = raise_first_read

    async def __call__(self, request, method, url, *, token=None, params=None, json=None):
        assert url == URL_USER_ME, url
        if method == "GET":
            if self._raise_read:
                self._raise_read = False
                self.calls.append((method, None, 0))
                raise ValueError("1 validation error for UserResponse")
            return self._answer(method, None, 200, dict(self.stored))
        body = dict(json or {})
        if body.pop("fill_empty", False):
            if self._failed_fills:
                self._failed_fills -= 1
                return self._answer(method, json, 503, {"detail": "unavailable"})
            return self._answer(method, json, 409, {"detail": "this fake does not fill"})
        self.stored.update(body)
        return self._answer(method, json, 200, dict(self.stored))

    def _answer(self, method, json, status, body) -> ApiAnswer:
        self.calls.append((method, json, status))
        return ApiAnswer(status, body)

    def patches(self) -> list[tuple[object, int]]:
        return [(json, status) for method, json, status in self.calls if method == "PATCH"]


@pytest.fixture
def live_session(main_app, monkeypatch):
    """A live accepted session read from the cookie, whose profile calls go to the
    `_ProfileApi` given to the returned function."""
    from qiita_common.auth_constants import TokenOrigin

    from qiita_control_plane.auth.token import VerifiedToken
    from qiita_control_plane.pages import settings as settings_module

    async def verify(pool, plaintext, *, record_use):
        return VerifiedToken(
            principal_idx=2,
            token_idx=1,
            scopes=frozenset(),
            origin=TokenOrigin.BROWSER,
            csrf_value=SESSION_CSRF,
        )

    async def accepted(*_args, **_kwargs):
        return TermsAcceptanceState.ACCEPTED

    monkeypatch.setattr(main_app.state, "pool", object(), raising=False)
    monkeypatch.setattr(session_module, "verify_session_token", verify)
    monkeypatch.setattr(session_module, "read_terms_state", accepted)

    def use(api: _ProfileApi) -> _ProfileApi:
        monkeypatch.setattr(session_module, "call_api", api)
        monkeypatch.setattr(settings_module, "call_api", api)
        return api

    return use


async def _save_then_follow(main_app, api: _ProfileApi) -> tuple[int, int]:
    """Post "Match my browser" and the default scheme and density with a cookie
    from before sign-in, seed the stamp the save's write sets
    (`routes.user.patch_me`), then open the page the redirect names."""
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        saved = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, **_SETTINGS_FORM},
            follow_redirects=False,
        )
        assert saved.status_code == 303, saved.text
        api.stored[SETTLED_STAMP_FIELD] = "set by the save"
        page = await client.get(saved.headers["location"])
    return saved.status_code, page.status_code


async def test_a_failed_fill_before_a_save_then_a_stamped_profile_sends_no_fill(
    main_app, live_session
):
    """The fill before the save answers 503 and the save goes ahead; the page the
    redirect opens reads a stamped profile and sends no fill."""
    api = live_session(_ProfileApi(failed_fills=1))
    assert await _save_then_follow(main_app, api) == (303, 200)
    assert api.patches() == [
        ({"fill_empty": True, "ui_language": "es-MX"}, 503),
        (_SETTINGS_FORM_PATCH, 200),
    ]


_PROFILE_READ_FAILED = "Your profile could not be read"
# The notice after a 409 whose re-read failed, which does not say a save is refused.
_STALE_COPY = "Your settings cannot be shown right now. Try again in a moment."


@pytest.mark.parametrize(
    "form",
    [
        {**_SETTINGS_FORM, FIELD_SHOW_CLI_COMMANDS: ["false", "true"]},
        _LANGUAGE_SWITCH,
    ],
    ids=["settings-form", "language-switch"],
)
async def test_a_save_whose_profile_read_fails_writes_nothing(main_app, live_session, caplog, form):
    """The POST's profile read raises: the Settings form and the header's language
    switch send no fill and no write, the stored profile is unchanged, and the
    answer is the Settings page, 503, saying the profile could not be read."""
    api = live_session(_ProfileApi(raise_first_read=True))
    api.stored.update({"ui_language": "en-US", "ui_show_cli_commands": True})
    before = dict(api.stored)
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:en-US|scheme:dark|density:compact")
        saved = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, **form},
            follow_redirects=False,
        )
    assert saved.status_code == 503, saved.text
    assert _PROFILE_READ_FAILED in saved.text
    assert _STALE_COPY not in saved.text
    assert "profile read for a page raised" in caplog.text
    assert api.patches() == []
    assert api.stored == before


async def test_settings_without_a_profile_says_so_instead_of_showing_the_form(
    main_app, live_session
):
    """`GET /settings` whose profile read raises shows no form (so nothing of the
    cookie's is preselected) and says the profile could not be read; the sign-out
    of all browsers stays."""
    api = live_session(_ProfileApi(raise_first_read=True))
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:en-US|scheme:dark|density:compact")
        page = await client.get(PAGE_SETTINGS)
    assert page.status_code == 200, page.text
    assert _PROFILE_READ_FAILED in page.text
    assert _STALE_COPY not in page.text
    assert "Saved in your profile" not in page.text
    assert shown_settings(page.text) == {}
    assert f'<form method="post" action="{PAGE_SETTINGS}">' not in page.text
    assert PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS in page.text
    assert api.patches() == []


async def test_the_saved_notice_does_not_show_when_the_profile_could_not_be_read(
    main_app, live_session
):
    """`GET /settings?saved=true` whose profile read raises shows the unread notice
    alone: "Settings saved." is a message, not a failed save's reason, so it is not
    put before the notice."""
    live_session(_ProfileApi(raise_first_read=True))
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        page = await client.get(SAVED_LOCATION)
    assert page.status_code == 200, page.text
    assert _PROFILE_READ_FAILED in page.text
    assert "Settings saved." not in page.text


async def test_a_language_switch_while_the_fill_fails_writes_the_cookies_other_settings(
    main_app, live_session
):
    """The fill before the header's language switch answers 503: the save writes
    the switched language with the cookie's color scheme and density, which the
    switch does not send, so the stamp the save sets does not leave them uncopied."""
    api = live_session(_ProfileApi(failed_fills=1))
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        saved = await client.post(
            PAGE_SETTINGS,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                FIELD_LANGUAGE: "en-US",
                FIELD_RETURN_TO: PAGE_HOME,
            },
            follow_redirects=False,
        )
    assert saved.status_code == 303, saved.text
    assert saved.headers["location"] == PAGE_HOME
    assert [(method, status) for method, _json, status in api.calls] == [
        ("GET", 200),
        ("PATCH", 503),
        ("PATCH", 200),
    ]
    assert api.patches()[-1] == (
        {"ui_language": "en-US", "ui_color_scheme": "dark", "ui_density": "compact"},
        200,
    )


_COOKIE_SETTINGS = {FIELD_LANGUAGE: "es-MX", FIELD_COLOR_SCHEME: "dark", FIELD_DENSITY: "compact"}


async def test_a_save_of_one_setting_while_the_fill_fails_keeps_the_cookies_others(
    main_app, live_session
):
    """The fill on `GET /settings` and the one before the save both answer 503.
    The form preselects the cookie's settings, the user changes only the CLI toggle
    and saves the form as shown, and the save writes the cookie's settings."""
    api = live_session(_ProfileApi(failed_fills=2))
    fill = {
        "fill_empty": True,
        "ui_language": "es-MX",
        "ui_color_scheme": "dark",
        "ui_density": "compact",
    }
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        page = await client.get(PAGE_SETTINGS)
        assert page.status_code == 200, page.text
        assert shown_settings(page.text) == _COOKIE_SETTINGS
        saved = await client.post(
            PAGE_SETTINGS,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                **shown_settings(page.text),
                FIELD_SHOW_CLI_COMMANDS: ["false", "true"],
            },
            follow_redirects=False,
        )
    assert saved.status_code == 303, saved.text
    assert api.patches() == [
        (fill, 503),
        (fill, 503),
        (
            {
                "ui_language": "es-MX",
                "ui_color_scheme": "dark",
                "ui_density": "compact",
                "ui_show_cli_commands": True,
            },
            200,
        ),
    ]


class _StampedBeforeTheFillApi(_ProfileApi):
    """Between the page's profile read (unstamped, nothing set) and its fill, the
    user sets the color scheme with `qiita profile set`, which stamps the profile:
    the fill answers 409, and the profile re-read after it answers 503."""

    def __init__(self):
        super().__init__()
        self._reread_fails = False

    async def __call__(self, request, method, url, *, token=None, params=None, json=None):
        if method == "PATCH" and (json or {}).get("fill_empty"):
            self.stored.update({"ui_color_scheme": "light", SETTLED_STAMP_FIELD: _STAMPED})
            self._reread_fails = True
            return self._answer(method, json, 409, {"detail": "stamped"})
        if method == "GET" and self._reread_fails:
            self._reread_fails = False
            return self._answer(method, None, 503, {"detail": "unavailable"})
        return await super().__call__(request, method, url, token=token, params=params, json=json)


async def test_a_save_after_a_409_whose_re_read_fails_writes_only_the_forms_fields(
    main_app, live_session
):
    """The 409 says the stamp is set, so the profile the page read before it may be
    stale: the header's language switch writes only the language, and the color
    scheme the user set stays."""
    api = live_session(_StampedBeforeTheFillApi())
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        saved = await client.post(
            PAGE_SETTINGS,
            data={
                CSRF_FORM_FIELD: SESSION_CSRF,
                FIELD_LANGUAGE: "en-US",
                FIELD_RETURN_TO: PAGE_HOME,
            },
            follow_redirects=False,
        )
    assert saved.status_code == 303, saved.text
    assert [(method, status) for method, _json, status in api.calls] == [
        ("GET", 200),
        ("PATCH", 409),
        ("GET", 503),
        ("PATCH", 200),
    ]
    assert api.patches()[-1] == ({"ui_language": "en-US"}, 200)
    assert api.stored["ui_color_scheme"] == "light"
    assert api.stored["ui_density"] == ""


class _StampedThenTheSaveFailsApi(_StampedBeforeTheFillApi):
    """As `_StampedBeforeTheFillApi`, and the save's own `PATCH /user/me` answers 422."""

    async def __call__(self, request, method, url, *, token=None, params=None, json=None):
        if method == "PATCH" and not (json or {}).get("fill_empty"):
            return self._answer(method, json, 422, {"detail": "save refused"})
        return await super().__call__(request, method, url, token=token, params=params, json=json)


async def test_a_failed_save_after_a_409_whose_re_read_fails_shows_its_reason_and_no_form(
    main_app, live_session
):
    """The save after the 409 answers 422: the Settings page shows the API's reason
    and the stale-copy notice, and no form preselected from the stale read. It
    renders in the language that applies after the 409, the browser's (the profile
    sets none and the cookie no longer applies), not the cookie's."""
    api = live_session(_StampedThenTheSaveFailsApi())
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        saved = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_LANGUAGE: "en-US"},
            headers={"accept-language": "en"},
            follow_redirects=False,
        )
    assert saved.status_code == 422, saved.text
    assert '<html lang="en-US"' in saved.text
    assert api.patches()[-1] == ({"ui_language": "en-US"}, 422)
    assert "save refused" in saved.text
    assert _STALE_COPY in saved.text
    assert _PROFILE_READ_FAILED not in saved.text
    assert shown_settings(saved.text) == {}


async def test_a_page_after_a_409_whose_re_read_fails_reads_the_profile_alone(
    main_app, live_session
):
    """After the 409 the page renders from the profile it read, with the cookie
    no longer applying: a profile language '' follows the browser. The Settings
    page shows no form, since the profile it read may be stale (the stored color
    scheme is `light` while the read shows ''), and shows the stale-copy notice,
    which does not say a save is refused."""
    api = live_session(_StampedBeforeTheFillApi())
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        page = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
    assert page.status_code == 200, page.text
    assert '<html lang="en-US"' in page.text
    assert api.stored["ui_color_scheme"] == "light"
    assert _STALE_COPY in page.text
    assert _PROFILE_READ_FAILED not in page.text
    assert "Saved in your profile" not in page.text
    assert shown_settings(page.text) == {}
    assert f'<form method="post" action="{PAGE_SETTINGS}">' not in page.text
    assert PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS in page.text


@pytest.mark.parametrize(
    ("stamp", "shown"),
    [
        (None, {FIELD_LANGUAGE: "en-US", FIELD_COLOR_SCHEME: "dark", FIELD_DENSITY: "compact"}),
        (
            "2026-12-01T00:00:00+00:00",
            {FIELD_LANGUAGE: "en-US", FIELD_COLOR_SCHEME: "", FIELD_DENSITY: ""},
        ),
    ],
    ids=["unstamped", "stamped"],
)
@pytest.mark.parametrize("language", ["en-US", ""], ids=["language-set", "language-unset"])
async def test_the_settings_form_preselects_what_the_page_renders_with(
    main_app, as_viewer, api_stub, stamp, shown, language
):
    """A profile setting where set; the cookie's where the profile's is '' while
    the stamp is unset, and the profile's '' ("Match my browser", "Match my device",
    "Default") once it is set."""
    if not language:
        shown = {**shown, FIELD_LANGUAGE: "es-MX" if stamp is None else ""}
    profile = {**_unfilled_profile(), "ui_language": language, SETTLED_STAMP_FIELD: stamp}
    as_viewer(stub_session(profile=profile))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(503, {"detail": "unavailable"})
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        page = await client.get(PAGE_SETTINGS)
    assert page.status_code == 200, page.text
    assert shown_settings(page.text) == shown


async def test_a_head_and_a_fragment_send_no_fill_and_a_full_page_get_does(
    page_app, as_viewer, api_stub
):
    """Of a page route that answers HEAD as well as GET, the HEAD sends no
    `fill_empty`, and neither does a GET of a fragment route (`page_fragment`); a GET
    of the full page does."""

    @page_app.pages.api_route("/probe-full", methods=["GET", "HEAD"])
    async def full():
        return PlainTextResponse("full")

    @page_app.pages.get("/probe-fragment")
    @page_fragment
    async def fragment():
        return PlainTextResponse("fragment")

    @page_fragment
    @page_app.pages.get("/probe-fragment-above")
    async def fragment_above():
        return PlainTextResponse("fragment")

    as_viewer(stub_session(profile=_unfilled_profile()))
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(
        200, {**_unfilled_profile(), "ui_language": "es-MX", "ui_preferences_settled_at": "t"}
    )
    async with client_for(page_app.build()) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        assert (await client.head("/probe-full")).status_code == 200
        assert (await client.get("/probe-fragment")).text == "fragment"
        assert (await client.get("/probe-fragment-above")).text == "fragment"
        assert _patches(api_stub) == []
        assert (await client.get("/probe-full")).text == "full"
    assert _patches(api_stub) == [{"fill_empty": True, "ui_language": "es-MX"}]


def test_only_a_get_of_a_full_page_sends_the_fill():
    def request(method: str) -> Request:
        return Request({"type": "http", "method": method, "headers": [], "path": "/"})

    assert sends_profile_fill(request("GET"), fragment=False)
    for method in ("HEAD", "POST", "OPTIONS"):
        assert not sends_profile_fill(request(method), fragment=False)
    assert not sends_profile_fill(request("GET"), fragment=True)


async def test_a_sign_in_problem_page_uses_the_live_sessions_language(page_app, as_viewer):
    """A stamped user whose profile language is '' sees the sign-in problem page in
    the browser's language, not an older preferences cookie's. The page shows
    without JavaScript, although the session's pages need it."""

    @page_app.api.get("/probe-sign-in-problem")
    async def problem(request: Request):
        return await render_sign_in_problem(
            request, SignInProblem.TOO_SLOW, return_path=None, window_seconds=60
        )

    as_viewer(stub_session())
    async with client_for(page_app.build()) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.get(
            f"{API_PREFIX}/probe-sign-in-problem", headers={"accept-language": "en"}
        )
    assert response.status_code == 401
    assert '<html lang="en-US"' in response.text
    assert "data-requires-js" not in response.text


@pytest.fixture
def viewer_read_raises(monkeypatch):
    async def read(_request):
        raise RuntimeError("session read failed")

    monkeypatch.setattr(session_module, "_read_viewer", read)


_FALLBACK_LOG = "page without a page route's handler, %s: reading the session failed"


def _assert_anonymous_page(response, path: str, caplog) -> None:
    """The page rendered for a visitor without a session, in the cookie's language,
    and the failed session read logged with the path."""
    assert '<html lang="es-MX"' in response.text
    assert f'action="{PAGE_LOGOUT}"' not in response.text
    assert "data-requires-js" not in response.text
    assert [r for r in caplog.records if r.msg == _FALLBACK_LOG and r.args == (path,)]


async def test_an_error_page_whose_session_read_raises_is_the_anonymous_page(
    main_app, viewer_read_raises, caplog
):
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.get("/no-such-page")
    assert response.status_code == 404
    _assert_anonymous_page(response, "/no-such-page", caplog)


async def test_a_sign_in_problem_page_whose_session_read_raises_is_the_anonymous_page(
    page_app, viewer_read_raises, caplog
):
    path = f"{API_PREFIX}/probe-sign-in-problem"

    @page_app.api.get("/probe-sign-in-problem")
    async def problem(request: Request):
        return await render_sign_in_problem(
            request, SignInProblem.NOT_COMPLETED, return_path=None, window_seconds=60
        )

    async with client_for(page_app.build()) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        response = await client.get(path)
    assert response.status_code == 401
    _assert_anonymous_page(response, path, caplog)


async def test_an_accepted_session_without_a_profile_renders_in_the_cookies_language(
    main_app, as_viewer, api_stub
):
    """The profile read failed (an accepted session, no profile): nothing says the
    fill ran, so the cookie's language applies before the browser's, and no fill is
    sent."""
    as_viewer(PageViewer(session=stub_session().session))
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX")
        page = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
    assert page.status_code == 200
    assert '<html lang="es-MX"' in page.text
    assert _patches(api_stub) == []


async def test_a_merge_another_request_did_first_answers_the_profile_read_again(
    monkeypatch, caplog
):
    """A 409 means the fill already ran (two pages raced): no warning, and the
    answer is the profile as now stored, read again, since the 409 carries none."""
    calls = []
    stored = {"ui_language": "es-MX", "ui_preferences_settled_at": "t"}

    async def call(_request, method, url, *, token=None, json=None, **_):
        calls.append((method, url, token))
        if method == "PATCH":
            return ApiAnswer(409, {"detail": "fill_empty applies once"})
        return ApiAnswer(200, stored)

    monkeypatch.setattr(session_module, "call_api", call)
    with caplog.at_level(logging.WARNING, logger=session_module.__name__):
        merged = await merge_preferences_into_profile(
            None, SESSION_TOKEN, Preferences(language=UiLanguage.ES_MX)
        )
    assert merged.profile == stored
    assert merged.stamped
    assert calls == [
        ("PATCH", URL_USER_ME, SESSION_TOKEN),
        ("GET", URL_USER_ME, SESSION_TOKEN),
    ]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


# ---------------------------------------------------------------------------
# Signed-in Settings
# ---------------------------------------------------------------------------


async def test_signed_in_settings_show_the_profile_and_the_cli_toggle(main_app, as_viewer):
    as_viewer(
        stub_session(
            profile={
                "ui_language": "es-MX",
                "ui_color_scheme": "dark",
                "ui_density": "",
                "ui_show_cli_commands": True,
            }
        )
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    body = response.text
    assert '<html lang="es-MX" data-scheme="dark"' in body
    assert f'name="{FIELD_SHOW_CLI_COMMANDS}" value="true" checked' in body
    assert f'href="{PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS}"' in body


async def test_anonymous_settings_offer_no_cli_toggle(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS)
    assert FIELD_SHOW_CLI_COMMANDS not in response.text


async def test_signed_in_settings_save_to_the_profile_not_the_cookie(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS,
            content=(
                f"{CSRF_FORM_FIELD}={SESSION_CSRF}&{FIELD_LANGUAGE}=&{FIELD_COLOR_SCHEME}=dark"
                f"&{FIELD_DENSITY}=&{FIELD_SHOW_CLI_COMMANDS}=false"
                f"&{FIELD_SHOW_CLI_COMMANDS}=true"
            ),
            headers=_FORM,
        )
    assert (response.status_code, response.headers["location"]) == (303, "/settings?saved=true")
    assert PREFERENCES_COOKIE_NAME not in _set_cookies(response)
    assert api_stub.calls == [
        {
            "method": "PATCH",
            "url": URL_USER_ME,
            "token": SESSION_TOKEN,
            "params": None,
            "json": {
                "ui_language": "",
                "ui_color_scheme": "dark",
                "ui_density": "",
                "ui_show_cli_commands": True,
            },
        }
    ]


async def test_the_language_switch_writes_only_the_profile_language(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_LANGUAGE: "es-MX", FIELD_RETURN_TO: "/"},
        )
    assert (response.status_code, response.headers["location"]) == (303, "/")
    assert [c["json"] for c in api_stub.calls] == [{"ui_language": "es-MX"}]


async def test_a_failed_profile_save_shows_the_servers_reason(main_app, as_viewer, api_stub):
    as_viewer(stub_session())
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(422, {"detail": "bad value"})
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS, data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_DENSITY: "compact"}
        )
    assert response.status_code == 422
    assert '<span lang="en">bad value</span>' in response.text


async def test_before_acceptance_settings_show_the_form_with_the_cookies_values(
    main_app, as_viewer
):
    """A session whose user has not accepted the terms has no profile read: the
    Settings form shows, preselecting the preferences cookie's settings."""
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:es-MX|scheme:dark|density:compact")
        page = await client.get(PAGE_SETTINGS)
    assert page.status_code == 200, page.text
    assert shown_settings(page.text) == {
        FIELD_LANGUAGE: "es-MX",
        FIELD_COLOR_SCHEME: "dark",
        FIELD_DENSITY: "compact",
    }


async def test_before_acceptance_settings_save_to_the_cookie(main_app, as_viewer, api_stub):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await client.post(
            PAGE_SETTINGS, data={CSRF_FORM_FIELD: SESSION_CSRF, FIELD_DENSITY: "compact"}
        )
    assert response.status_code == 303
    assert "density:compact" in _set_cookies(response)[PREFERENCES_COOKIE_NAME]
    assert api_stub.calls == []


# ---------------------------------------------------------------------------
# Language order
# ---------------------------------------------------------------------------


_STAMPED = "2026-12-01T00:00:00+00:00"


@pytest.mark.parametrize(
    ("accepted", "stamp", "profile_language", "cookie_language", "expected"),
    [
        (True, _STAMPED, "es-MX", "en-US", "es-MX"),
        # Once the fill has run (stamped, whether or not it filled anything), a
        # profile '' follows the browser and the cookie is not read.
        (True, _STAMPED, "", "es-MX", "en-US"),
        (True, _STAMPED, "", "", "en-US"),
        # Before the fill (it failed, or has not run), the cookie comes after the
        # profile.
        (True, None, "es-MX", "en-US", "es-MX"),
        (True, None, "", "es-MX", "es-MX"),
        (True, None, "", "", "en-US"),
        # Before acceptance (the anonymous view): cookie, then browser.
        (False, None, None, "es-MX", "es-MX"),
        (False, None, None, "", "en-US"),
    ],
)
async def test_the_page_language_is_profile_then_cookie_until_filled_then_browser(
    main_app, as_viewer, api_stub, accepted, stamp, profile_language, cookie_language, expected
):
    profile = (
        {
            "ui_language": profile_language,
            "ui_color_scheme": "",
            "ui_density": "",
            "ui_show_cli_commands": False,
            "ui_preferences_settled_at": stamp,
        }
        if accepted
        else None
    )
    # The page route asks for the fill while the stamp is unset; it fails here, so
    # the profile stays unfilled for the render.
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(500, {"detail": "no"})
    as_viewer(stub_session(accepted=accepted, profile=profile))
    async with client_for(main_app) as client:
        if cookie_language:
            client.cookies.set(PREFERENCES_COOKIE_NAME, f"lang:{cookie_language}")
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "en"})
    assert f'<html lang="{expected}"' in response.text


@pytest.mark.parametrize(
    ("stamp", "expected_scheme", "expected_density"),
    [(_STAMPED, SCHEME_MATCH_DEVICE, "comfortable"), (None, "dark", "compact")],
    ids=["filled: profile alone", "not filled: cookie after the profile"],
)
async def test_the_color_scheme_and_density_follow_the_same_order(
    main_app, as_viewer, api_stub, stamp, expected_scheme, expected_density
):
    api_stub.answers[("PATCH", URL_USER_ME)] = ApiAnswer(500, {"detail": "no"})
    as_viewer(
        stub_session(
            profile={
                "ui_language": "",
                "ui_color_scheme": "",
                "ui_density": "",
                "ui_show_cli_commands": False,
                "ui_preferences_settled_at": stamp,
            }
        )
    )
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "scheme:dark|density:compact")
        response = await client.get(PAGE_HOME)
    assert f'data-scheme="{expected_scheme}" data-density="{expected_density}"' in response.text


def _whoami(principal_idx: int, terms: str) -> dict[str, object]:
    return {
        "kind": "human",
        "principal_idx": principal_idx,
        "email": "a@example.com",
        "system_role": "user",
        "scopes": [],
        "profile_complete": True,
        "terms_acceptance": terms,
    }


@pytest.fixture
def whoami_answer(monkeypatch):
    """Stub the in-process call `read_terms_state` makes; set `.answer` to what
    `GET /auth/whoami` answers. `.calls` records each call's url and keywords."""

    class Stub:
        def __init__(self) -> None:
            self.answer = ApiAnswer(200, _whoami(2, "accepted"))
            self.calls: list[tuple[str, dict[str, object]]] = []

        async def __call__(self, request, method, url, **kwargs):
            self.calls.append((url, kwargs))
            return self.answer

    stub = Stub()
    monkeypatch.setattr(session_module, "call_api", stub)
    return stub


@pytest.mark.parametrize("terms", list(TermsAcceptanceState))
async def test_the_terms_state_comes_from_whoami_without_recording_a_use(whoami_answer, terms):
    whoami_answer.answer = ApiAnswer(200, _whoami(2, terms.value))
    assert await session_module.read_terms_state(object(), "qk_t", 2) is terms
    assert whoami_answer.calls == [(URL_AUTH_WHOAMI, {"token": "qk_t", "records_use": False})]


async def test_a_whoami_401_reads_as_no_session(whoami_answer):
    whoami_answer.answer = ApiAnswer(401, {"detail": "invalid token"})
    assert await session_module.read_terms_state(object(), "qk_t", 2) is None


@pytest.mark.parametrize(
    ("answer", "raised"),
    [
        (ApiAnswer(500, None), RuntimeError),
        (ApiAnswer(200, {"kind": "anonymous"}), UnreadableAnswer),
        (ApiAnswer(200, _whoami(3, "accepted")), RuntimeError),
    ],
)
async def test_a_whoami_that_is_not_this_users_raises(whoami_answer, answer, raised):
    whoami_answer.answer = answer
    with pytest.raises(raised):
        await session_module.read_terms_state(object(), "qk_t", 2)


async def test_a_session_the_api_refuses_after_the_token_check_is_anonymous(
    main_app, monkeypatch, whoami_answer
):
    """The token check passed, then the session ended before `GET /auth/whoami`:
    the page renders the anonymous view and reads no profile."""
    from qiita_common.auth_constants import TokenOrigin

    from qiita_control_plane.auth.token import VerifiedToken

    async def verify(pool, plaintext, *, record_use):
        return VerifiedToken(
            principal_idx=2,
            token_idx=1,
            scopes=frozenset(),
            origin=TokenOrigin.BROWSER,
            csrf_value=SESSION_CSRF,
        )

    monkeypatch.setattr(main_app.state, "pool", object(), raising=False)
    monkeypatch.setattr(session_module, "verify_session_token", verify)
    whoami_answer.answer = ApiAnswer(401, {"detail": "token revoked"})
    async with client_for(main_app) as client:
        client.cookies.set(SESSION_COOKIE_NAME, SESSION_TOKEN)
        response = await client.get(PAGE_SETTINGS)
    assert response.status_code == 200
    assert f'action="{PAGE_LOGOUT}"' not in response.text
    assert [url for url, _ in whoami_answer.calls] == [URL_AUTH_WHOAMI]

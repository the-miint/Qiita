"""Signing in through the handoff, in Chromium, Firefox and WebKit, and the two
sign-in-window pages.

The chain starts at `/auth/login` on https://localhost, goes to the LoginRocket
stand-in on https://127.0.0.1 (another site), and comes back to `/auth/handoff`
with a JWT signed by the JWKS harness, so the handoff is reached by a cross-site
navigation as it is from AuthRocket. The session cookie is `__Host-` and
SameSite=Strict; each engine must accept it and send it on the page the sign-in
lands on (`pages.sign_in.render_sign_in_continue`). The same response answered as
a 303 instead (`local_stack.HANDOFF_AS_REDIRECT_PATH`) shows why it is a page: on
that redirect, Firefox and WebKit do not send the cookie.
"""

from __future__ import annotations

import secrets
import time
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import pytest
from conftest import ENGINES
from qiita_common.api_paths import URL_AUTH_HANDOFF, URL_AUTH_LOGIN
from qiita_common.page_paths import PAGE_STUDY_LIST, PAGE_TERMS, PAGE_TERMS_ACCEPT
from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
from qiita_control_plane.auth.handoff import (
    LOGIN_COOKIE_NAME,
    LOGIN_NONCE_KEY,
    sign_login_cookie,
    verify_login_cookie,
)
from qiita_control_plane.pages.locations import sign_in_location
from qiita_control_plane.testing.db_seeds import current_terms_version
from qiita_control_plane.testing.local_stack import HANDOFF_AS_REDIRECT_PATH

RETURN_TO = PAGE_STUDY_LIST + "?q=soil"


def _subject(engine: str, what: str) -> str:
    return f"browser-{what}-{engine}-{secrets.token_hex(4)}"


def _sign_in(stack, context, subject: str, return_to: str = RETURN_TO):
    """Start a sign-in at `/auth/login?next=<return_to>` in a new page of `context`,
    as `subject`; return the page once it has left the handoff."""
    stack.stand_in.subject = subject
    page = context.new_page()
    page.goto(stack.url(sign_in_location(return_to)))
    page.wait_for_url(lambda url: URL_AUTH_HANDOFF not in url)
    page.wait_for_load_state("load")
    return page


def _session_cookie(context) -> dict:
    cookies = {c["name"]: c for c in context.cookies()}
    assert SESSION_COOKIE_NAME in cookies, list(cookies)
    return cookies[SESSION_COOKIE_NAME]


def _principal_of(stack, subject: str) -> int:
    return stack.fetchval(
        "SELECT principal_idx FROM qiita.user_identity WHERE subject = $1", subject
    )


def _accepted_subject(stack, new_context, engine: str, what: str) -> str:
    """A user who has signed in once (which provisions them) and accepted the terms."""
    subject = _subject(engine, what)
    _sign_in(stack, new_context(engine), subject)
    stack.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)",
        _principal_of(stack, subject),
        current_terms_version(),
    )
    return subject


@pytest.mark.parametrize("engine", ENGINES)
def test_sign_in_with_an_acceptance_lands_on_the_return_page_signed_in(stack, new_context, engine):
    """handoff → return-to, for a user who has accepted the terms. The engine
    accepts the `__Host-` SameSite=Strict cookie and sends it on the page the
    handoff moves on to."""
    subject = _accepted_subject(stack, new_context, engine, "accepted")
    context = new_context(engine)
    page = _sign_in(stack, context, subject)
    assert page.url == stack.url(RETURN_TO)
    assert page.locator("form.sign-out").count() == 1
    assert page.locator("body[data-requires-js]").count() == 1
    cookie = _session_cookie(context)
    assert (cookie["secure"], cookie["httpOnly"], cookie["sameSite"], cookie["path"]) == (
        True,
        True,
        "Strict",
        "/",
    )
    assert LOGIN_COOKIE_NAME not in {c["name"] for c in context.cookies()}
    # The handoff's address, which carries the JWT, is replaced in the history: the
    # chain leaves as many entries as a page opened with one navigation.
    baseline = context.new_page()
    baseline.goto(stack.url(PAGE_STUDY_LIST))
    assert page.evaluate("history.length") == baseline.evaluate("history.length")


@pytest.mark.parametrize("engine", ENGINES)
def test_no_request_after_the_handoff_carries_its_address_as_referrer(stack, new_context, engine):
    """The handoff's address carries the JWT. Neither the page's own requests
    (stylesheet, icon) nor the meta refresh to the return page, nor any request
    after it, sends it as Referer, and the landing page's `document.referrer` does
    not hold it."""
    subject = _accepted_subject(stack, new_context, engine, "referrer")
    context = new_context(engine)
    stack.stand_in.subject = subject
    page = context.new_page()
    requests = []
    page.on("request", requests.append)
    page.goto(stack.url(sign_in_location(RETURN_TO)))
    page.wait_for_url(stack.url(RETURN_TO))
    page.wait_for_load_state("load")
    handoff = [i for i, r in enumerate(requests) if URL_AUTH_HANDOFF in r.url]
    assert handoff, [r.url for r in requests]
    after = requests[handoff[0] + 1 :]
    assert after, "no request followed the handoff"
    referrers = {r.url: r.all_headers().get("referer") for r in after}
    leaked = {url: ref for url, ref in referrers.items() if ref and "token=" in ref}
    assert not leaked, leaked
    assert "token=" not in page.evaluate("document.referrer")
    assert page.locator("form.sign-out").count() == 1


@pytest.mark.parametrize("engine", ENGINES)
def test_the_handoffs_response_as_a_303_loses_the_session_in_firefox_and_webkit(
    stack, new_context, engine
):
    """Why the handoff ends on a page: the same response answered as a 303. Firefox
    and WebKit do not send the SameSite=Strict cookie that the response sets on its
    own redirect after a cross-site arrival, so the return page is not signed in;
    Chromium sends it. The cookie is stored all the same."""
    subject = _accepted_subject(stack, new_context, engine, "redirect")
    context = new_context(engine)
    stack.stand_in.return_path = HANDOFF_AS_REDIRECT_PATH
    try:
        page = _sign_in(stack, context, subject)
    finally:
        stack.stand_in.return_path = None
    assert page.url == stack.url(RETURN_TO)
    _session_cookie(context)
    signed_in = page.locator("form.sign-out").count() == 1
    if engine == "chromium":
        assert signed_in, (
            "Chromium no longer sends the SameSite=Strict session cookie on the redirect"
            " that the handoff's own response gives after a cross-site arrival"
        )
    else:
        assert not signed_in, (
            f"{engine} now sends the SameSite=Strict session cookie on the redirect that"
            " the handoff's own response gives after a cross-site arrival: the handoff"
            " could answer a redirect again (pages.sign_in.render_sign_in_continue)"
        )


@pytest.mark.parametrize("engine", ENGINES)
def test_sign_in_without_an_acceptance_goes_through_the_prompt_to_the_return_page(
    stack, new_context, engine
):
    """handoff → prompt → accept → return-to."""
    context = new_context(engine)
    page = _sign_in(stack, context, _subject(engine, "prompt"))
    assert page.url.startswith(stack.url(PAGE_TERMS_ACCEPT))
    assert page.locator("form.sign-out").count() == 1
    page.get_by_role("checkbox").check()
    page.get_by_role("button", name="Accept", exact=True).click()
    page.wait_for_url(stack.url(RETURN_TO))
    assert page.locator("form.sign-out").count() == 1
    assert page.locator('a[href^="/terms/accept"]').count() == 0


@pytest.mark.parametrize("engine", ENGINES)
def test_the_return_address_keeps_n(stack, new_context, engine):
    """The address `/auth/login` hands LoginRocket carries `n`, and the stand-in's
    return keeps it beside the token, as the realm's LoginRocket does."""
    before = len(stack.stand_in.requests)
    _sign_in(stack, new_context(engine), _subject(engine, "n"))
    (request,) = stack.stand_in.requests[before:]
    assert quote(f"{URL_AUTH_HANDOFF}?{LOGIN_NONCE_KEY}=", safe="") in request


def _handoff_with_login_cookie(
    stack,
    context,
    *,
    age_seconds: float,
    tamper: bool = False,
    wrong_n: bool = False,
    requests: list | None = None,
):
    """Start a sign-in, then age (or forge) its login cookie in the browser before
    the return reaches the handoff, or give the return another `n`; return the page
    the handoff answers. With `requests`, the page's requests are appended to it."""
    stack.stand_in.subject = _subject("chromium", "window")
    stack.stand_in.hold = True
    try:
        page = context.new_page()
        if requests is not None:
            page.on("request", requests.append)
        page.goto(stack.url(sign_in_location(RETURN_TO)))
        return_address = page.locator("body").inner_text().strip()
    finally:
        stack.stand_in.hold = False
    if wrong_n:
        parts = urlsplit(return_address)
        query = [
            (key, "another-n" if key == LOGIN_NONCE_KEY else value)
            for key, value in parse_qsl(parts.query)
        ]
        assert any(key == LOGIN_NONCE_KEY for key, _ in query), return_address
        return_address = urlunsplit(parts._replace(query=urlencode(query)))
    login = next(c for c in context.cookies() if c["name"] == LOGIN_COOKIE_NAME)
    secret = _login_secret(stack)
    payload = verify_login_cookie(login["value"], secret, max_age_seconds=300)
    payload["timestamp_ms"] = int((time.time() - age_seconds) * 1000)
    value = sign_login_cookie(payload, secret)
    if tamper:
        value = value.split(".")[0] + ".AAAA"
    context.add_cookies(
        [
            {
                "name": LOGIN_COOKIE_NAME,
                "value": value,
                "url": stack.base_url + "/",
                "secure": True,
                "httpOnly": True,
                "sameSite": "Lax",
            }
        ]
    )
    response = page.goto(return_address)
    return page, response


def _login_secret(stack) -> bytes:
    import base64

    return base64.b64decode(stack.env["LOGIN_COOKIE_SECRET_KEY"])


def test_a_stale_sign_in_shows_the_took_too_long_page_with_sign_in_again_to_its_page(
    stack, new_context
):
    page, response = _handoff_with_login_cookie(stack, new_context(), age_seconds=120)
    assert response.status == 401
    assert page.get_by_role("heading", level=1).inner_text() == "The sign-in took too long"
    again = page.get_by_role("link", name="Sign in again")
    assert again.get_attribute("href") == sign_in_location(RETURN_TO)


@pytest.mark.parametrize("case", ["forged", "future_dated"])
def test_an_untrusted_sign_in_shows_the_could_not_be_completed_page_without_a_page(
    stack, new_context, case
):
    page, response = _handoff_with_login_cookie(
        stack,
        new_context(),
        age_seconds=-120 if case == "future_dated" else 0,
        tamper=case == "forged",
    )
    assert response.status == 401
    heading = page.get_by_role("heading", level=1).inner_text()
    assert heading == "The sign-in could not be completed"
    assert page.get_by_role("link", name="Sign in again").get_attribute("href") == URL_AUTH_LOGIN


@pytest.mark.parametrize("case", ["stale", "mismatched_n"])
@pytest.mark.parametrize("engine", ENGINES)
def test_no_request_after_a_refused_handoff_carries_its_address_as_referrer(
    stack, new_context, engine, case
):
    """A refused handoff answers its problem page at the handoff's address, which
    carries the JWT. Neither the page's own requests (stylesheet, icon), nor a link
    followed from it, sends that address as Referer, and the next page's
    `document.referrer` does not hold it."""
    requests: list = []
    page, response = _handoff_with_login_cookie(
        stack,
        new_context(engine),
        age_seconds=120 if case == "stale" else 0,
        wrong_n=case == "mismatched_n",
        requests=requests,
    )
    assert response.status == 401
    page.wait_for_load_state("load")
    page.get_by_role("link", name="Terms of use").click()
    page.wait_for_url(stack.url(PAGE_TERMS))
    page.wait_for_load_state("load")
    handoff = [i for i, r in enumerate(requests) if URL_AUTH_HANDOFF in r.url and "token=" in r.url]
    assert handoff, [r.url for r in requests]
    after = requests[handoff[-1] + 1 :]
    assert any(r.url.endswith(".css") or ".css?" in r.url for r in after), [r.url for r in after]
    assert any(r.url == stack.url(PAGE_TERMS) for r in after), [r.url for r in after]
    referrers = {r.url: r.all_headers().get("referer") for r in after}
    leaked = {url: ref for url, ref in referrers.items() if ref and "token=" in ref}
    assert not leaked, leaked
    assert "token=" not in page.evaluate("document.referrer")


def test_a_return_without_the_login_cookie_mints_nothing_and_starts_over(stack, new_context):
    """Past the cookie's life the browser no longer sends it: the handoff takes the
    no-cookie path, a redirect to `/auth/login` that mints nothing."""
    subject = _subject("chromium", "nocookie")
    stack.stand_in.subject = subject
    url = stack.url(f"{URL_AUTH_HANDOFF}?{LOGIN_NONCE_KEY}=any&token={stack.stand_in.token()}")
    # The new sign-in the redirect starts stops at the stand-in.
    stack.stand_in.subject = None
    context = new_context()
    page = context.new_page()
    redirects: list[tuple[str, str]] = []
    page.on(
        "response",
        lambda r: (
            redirects.append((r.url, r.headers.get("location", "")))
            if r.status in (302, 303)
            else None
        ),
    )
    page.goto(url)
    assert redirects[0] == (url, URL_AUTH_LOGIN)
    assert SESSION_COOKIE_NAME not in {c["name"] for c in context.cookies()}
    pidx = _principal_of(stack, subject)
    minted = stack.fetchval("SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx)
    assert minted == 0

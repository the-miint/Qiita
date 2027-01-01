"""A signed-in page's session in the browser: the no-JavaScript message, a form
posted after the session ended, and the same form answered by a 303 to sign in
instead (Chromium, Firefox and WebKit), a form posted after the session ended from
a page rendered in answer to a post, and the idle warning (Chromium): when it
comes, its modal alert-dialog behavior (W3C APG), "Stay signed in", Escape (which
does the same), "Close", the page once the session has ended, and a study search's
answer scheduling it again.

The idle limit is the server's 30 minutes: the tests move the page's clock
(Playwright's `page.clock`) and the token's `last_used_at` in the database, and
change no constant.
"""

from __future__ import annotations

import base64
import time
from datetime import timedelta
from urllib.parse import urlsplit

import httpx
import pytest
from checks import run_axe
from conftest import ENGINES
from qiita_common.api_paths import URL_AUTH_LOGIN, URL_AUTH_TOKEN_REVOKE_CURRENT
from qiita_common.auth_constants import LAST_USED_AT_COALESCE_INTERVAL
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_HOME,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_STUDY_LIST,
    PAGE_TICKET_LIST,
)
from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
from qiita_control_plane.auth.handoff import (
    LOGIN_COOKIE_MAX_AGE_SECONDS,
    LOGIN_COOKIE_NAME,
    LOGIN_RETURN_TO_KEY,
    verify_login_cookie,
)
from qiita_control_plane.auth.token import BROWSER_SESSION_IDLE_LIMIT
from qiita_control_plane.pages.rendering import IDLE_WARNING_LEAD
from qiita_control_plane.testing.local_stack import SETTINGS_AS_REDIRECT_PATH

LIMIT_MS = BROWSER_SESSION_IDLE_LIMIT.total_seconds() * 1000
LEAD_MS = IDLE_WARNING_LEAD.total_seconds() * 1000
SLACK_MS = LAST_USED_AT_COALESCE_INTERVAL.total_seconds() * 1000


@pytest.mark.parametrize("engine", ENGINES)
def test_without_javascript_a_signed_in_page_shows_only_the_message_and_sign_out(
    stack, new_context, sessions, engine
):
    context = new_context(engine, session=sessions("user"), java_script_enabled=False)
    page = context.new_page()
    page.goto(stack.url(PAGE_TICKET_LIST))
    message = page.locator(".noscript-message")
    assert message.is_visible()
    assert "These pages need JavaScript." in message.inner_text()
    assert not page.get_by_role("heading", level=1).is_visible()
    assert page.get_by_role("button", name="Sign out").is_visible()


@pytest.mark.parametrize("engine", ENGINES)
def test_without_javascript_an_anonymous_page_shows_its_content(stack, new_context, engine):
    page = new_context(engine, java_script_enabled=False).new_page()
    page.goto(stack.url(PAGE_ABOUT))
    assert page.get_by_role("heading", level=1).is_visible()
    assert page.locator(".noscript-message").count() == 0
    page.goto(stack.url(PAGE_HOME))
    # The landing page's service pills, which only its script fills, are hidden.
    assert not page.locator(".service-status").first.is_visible()
    # The header's language menu, which only its script opens, shows its options.
    assert not page.locator(".language-toggle").is_visible()
    assert page.locator(".language-options button[value='es-MX']").is_visible()


@pytest.mark.parametrize("engine", ENGINES)
def test_with_javascript_a_signed_in_page_shows_its_content(stack, new_context, sessions, engine):
    page = new_context(engine, session=sessions("user")).new_page()
    page.goto(stack.url(PAGE_TICKET_LIST))
    assert page.get_by_role("heading", level=1).is_visible()
    assert not page.locator(".noscript-message").is_visible()


def _page_of_an_ended_session(stack, new_context, engine: str):
    """A ticket list page loaded while its session lived, then the session revoked
    from elsewhere, which leaves the cookie in place (`pages.session.session_ended`);
    returns its context and the page."""
    session = stack.session("user")
    context = new_context(engine, session=session)
    page = context.new_page()
    page.goto(stack.url(PAGE_TICKET_LIST))
    page.wait_for_load_state("load")
    revoked = httpx.post(
        stack.url(URL_AUTH_TOKEN_REVOKE_CURRENT),
        headers={"Authorization": f"Bearer {session.token}"},
        verify=False,
    )
    assert revoked.status_code == 204, revoked.text
    return context, page


@pytest.mark.parametrize("engine", ENGINES)
def test_a_form_posted_after_its_session_ended_reaches_sign_in(stack, new_context, engine):
    """A page loaded while its session lived, the session revoked, then the page's
    language switch submitted: the browser arrives at sign-in, the LoginRocket
    stand-in on another origin, and the sign-in returns to the page
    (`pages.csrf._sign_in_again`). The session cookie is gone."""
    context, page = _page_of_an_ended_session(stack, new_context, engine)
    before = len(stack.stand_in.requests)
    # The stand-in answers with the return address instead of sending the browser
    # back to the handoff, so the page stays at sign-in.
    stack.stand_in.subject = "browser-ended-form"
    stack.stand_in.hold = True
    try:
        page.locator("form.language-switch .language-toggle").click()
        page.locator("form.language-switch button[value='es-MX']").click()
        page.wait_for_url(lambda url: url.startswith(f"{stack.stand_in.url}/login?"))
    finally:
        stack.stand_in.hold = False
    assert len(stack.stand_in.requests) == before + 1
    cookies = {c["name"]: c for c in context.cookies()}
    assert SESSION_COOKIE_NAME not in cookies
    secret = base64.b64decode(stack.env["LOGIN_COOKIE_SECRET_KEY"])
    login = verify_login_cookie(
        cookies[LOGIN_COOKIE_NAME]["value"], secret, max_age_seconds=LOGIN_COOKIE_MAX_AGE_SECONDS
    )
    assert login[LOGIN_RETURN_TO_KEY] == PAGE_TICKET_LIST


@pytest.mark.parametrize("engine", ENGINES)
def test_the_same_form_answered_by_a_303_to_sign_in_stops_in_chromium_and_webkit(
    stack, new_context, engine
):
    """Why a form posted after its session ended gets a page: the same answer given
    as a 303 to sign in (`local_stack.SETTINGS_AS_REDIRECT_PATH`). The browser
    follows it to `/auth/login`, which redirects on to the LoginRocket stand-in,
    another origin. Chromium and WebKit stop that redirect under the page's
    `form-action 'self'`, report it on the console, and the page stays as it was;
    Firefox arrives at the stand-in."""
    _, page = _page_of_an_ended_session(stack, new_context, engine)
    switch = page.locator("form.language-switch")
    switch.evaluate("(form, path) => form.setAttribute('action', path)", SETTINGS_AS_REDIRECT_PATH)
    requested: list[str] = []
    page.on("request", lambda request: requested.append(urlsplit(request.url).path))
    console: list[str] = []
    page.on("console", lambda message: console.append(message.text))
    sign_in = f"{stack.stand_in.url}/login?"
    before = len(stack.stand_in.requests)
    # The stand-in holds the browser at sign-in, as in the test above.
    stack.stand_in.subject = "browser-ended-form-303"
    stack.stand_in.hold = True
    arrived = stopped = False
    try:
        switch.locator(".language-toggle").click()
        switch.locator("button[value='es-MX']").click()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            arrived = page.url.startswith(sign_in)
            stopped = any("form-action" in text for text in console)
            if arrived or stopped:
                break
            page.wait_for_timeout(100)
    finally:
        stack.stand_in.hold = False
    # The browser followed the 303 to `/auth/login` on this origin.
    assert URL_AUTH_LOGIN in requested, requested
    if engine == "firefox":
        assert arrived, (
            "Firefox now stops a form submission's redirect to another origin under"
            " form-action 'self', which pages.csrf._sign_in_again says it follows:"
            f" {page.url}, console {console}"
        )
        assert len(stack.stand_in.requests) == before + 1
        return
    assert stopped and not arrived, (
        f"{engine} no longer stops a form submission's redirect to another origin under"
        " form-action 'self', which is why pages.csrf._sign_in_again answers a page:"
        f" {page.url}, console {console}"
    )
    assert page.url == stack.url(PAGE_TICKET_LIST)
    assert len(stack.stand_in.requests) == before


def test_a_form_on_a_page_answered_to_a_post_does_not_return_to_the_posts_path(stack, new_context):
    """Settings rendered in answer to a refused profile save, at the post's path
    (`/settings/profile`), its session revoked, then its Settings form submitted: the
    browser sends that page's address as the `Referer`, and the sign-in does not
    return there, since a GET of that path answers 405 (`pages.csrf._referring_page`),
    but to its default. Chromium."""
    session = stack.session("user")
    context = new_context("chromium", session=session)
    page = context.new_page()
    page.goto(stack.url(PAGE_SETTINGS))
    page.get_by_label("ORCID iD").fill("not-an-orcid")
    page.get_by_role("button", name="Save profile").click()
    page.wait_for_url(stack.url(PAGE_SETTINGS_PROFILE))
    page.wait_for_load_state("load")
    revoked = httpx.post(
        stack.url(URL_AUTH_TOKEN_REVOKE_CURRENT),
        headers={"Authorization": f"Bearer {session.token}"},
        verify=False,
    )
    assert revoked.status_code == 204, revoked.text
    # The stand-in holds the browser at sign-in, as in the tests above.
    stack.stand_in.subject = "browser-ended-form-post-page"
    stack.stand_in.hold = True
    try:
        with page.expect_request(
            lambda request: request.method == "POST" and urlsplit(request.url).path == PAGE_SETTINGS
        ) as posted:
            page.get_by_role("button", name="Save", exact=True).click()
        page.wait_for_url(lambda url: url.startswith(f"{stack.stand_in.url}/login?"))
    finally:
        stack.stand_in.hold = False
    assert posted.value.header_value("referer") == stack.url(PAGE_SETTINGS_PROFILE)
    secret = base64.b64decode(stack.env["LOGIN_COOKIE_SECRET_KEY"])
    cookies = {c["name"]: c for c in context.cookies()}
    login = verify_login_cookie(
        cookies[LOGIN_COOKIE_NAME]["value"], secret, max_age_seconds=LOGIN_COOKIE_MAX_AGE_SECONDS
    )
    assert LOGIN_RETURN_TO_KEY not in login, login


def _set_last_use(stack, token_idx: int, ago: timedelta) -> None:
    stack.execute(
        "UPDATE qiita.api_token SET last_used_at = now() - $2::interval,"
        " created_at = LEAST(created_at, now() - $2::interval) WHERE token_idx = $1",
        token_idx,
        ago,
    )


@pytest.fixture
def idle_page(stack, new_context):
    """A ticket list page of a new session, with the page's clock under the test's
    control from before the page loads."""
    session = stack.session("user")
    context = new_context(session=session)
    page = context.new_page()
    page.clock.install()
    page.goto(stack.url(PAGE_TICKET_LIST))
    page.wait_for_load_state("load")
    return page, session


def _warning(page):
    return page.locator("#idle-warning")


def _open_warning(page) -> None:
    """Focus the header's "Work tickets" link, then move the clock to just past the
    moment the warning shows."""
    page.get_by_role("link", name="Work tickets").focus()
    page.clock.run_for(int(LIMIT_MS - SLACK_MS - LEAD_MS + 1000))
    assert _warning(page).is_visible()


def _closed_and_page_given_back(page) -> None:
    """The warning is hidden, nothing is inert or dimmed, and the focus is back on
    the link that had it."""
    page.wait_for_function("() => document.getElementById('idle-warning').hidden")
    assert page.evaluate("() => document.querySelectorAll('[inert]').length") == 0
    assert page.evaluate("() => getComputedStyle(document.body, '::after').content") == "none"
    assert page.evaluate("() => document.activeElement.textContent.trim()") == "Work tickets"


def _last_use_age(stack, token_idx: int) -> timedelta:
    return stack.fetchval(
        "SELECT now() - last_used_at FROM qiita.api_token WHERE token_idx = $1", token_idx
    )


def test_the_idle_warning_comes_before_the_limit_as_a_modal_alert_dialog(idle_page):
    page, _ = idle_page
    link = page.get_by_role("link", name="Work tickets")
    link.focus()
    page.clock.run_for(int(LIMIT_MS - SLACK_MS - LEAD_MS - 2000))
    assert not _warning(page).is_visible()
    page.clock.run_for(3000)
    warning = page.get_by_role("alertdialog", name="Are you still there?")
    assert warning.is_visible()
    assert warning.get_attribute("aria-modal") == "true"
    assert page.evaluate("() => document.activeElement.textContent.trim()") == "Stay signed in"
    # The rest of the page is inert and dimmed: Tab and Shift+Tab stay inside the
    # dialog, which has two buttons.
    assert page.evaluate("() => document.getElementById('main').inert")
    assert page.evaluate("() => getComputedStyle(document.body, '::after').content") != "none"
    seen = []
    for key in ("Tab", "Shift+Tab", "Tab", "Tab"):
        page.keyboard.press(key)
        assert page.evaluate("() => !!document.activeElement.closest('#idle-warning')"), key
        seen.append(page.evaluate("() => document.activeElement.textContent.trim()"))
    assert seen == ["Close", "Stay signed in", "Close", "Stay signed in"]
    assert not run_axe(page)


def test_close_closes_the_warning_without_keeping_the_session(stack, idle_page):
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    _open_warning(page)
    posts = []
    page.on("request", lambda r: posts.append(r.url) if r.method == "POST" else None)
    close = page.get_by_role("button", name="Close")
    close.focus()
    page.keyboard.press("Enter")
    _closed_and_page_given_back(page)
    # It stays closed until the session check at the limit.
    page.clock.run_for(5000)
    assert not _warning(page).is_visible()
    assert posts == []
    assert _last_use_age(stack, session.token_idx) >= timedelta(minutes=9)


def test_escape_after_a_click_on_the_dialogs_text_keeps_the_session(stack, idle_page):
    """Escape does what "Stay signed in" does, also once a click on the dialog's
    text has moved the focus out of its buttons."""
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    _open_warning(page)
    page.locator("#idle-warning-text").click()
    assert page.evaluate("() => !document.activeElement.closest('#idle-warning')")
    with page.expect_response(lambda r: r.url.endswith("/stay-signed-in")) as answer:
        page.keyboard.press("Escape")
    assert answer.value.status == 204
    _closed_and_page_given_back(page)
    assert _last_use_age(stack, session.token_idx) < timedelta(minutes=1)


def test_escape_after_close_sends_nothing(stack, idle_page):
    """Once "Close" has closed the warning, Escape no longer keeps the session."""
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    _open_warning(page)
    posts = []
    page.on("request", lambda r: posts.append(r.url) if r.method == "POST" else None)
    page.get_by_role("button", name="Close").click()
    page.wait_for_function("() => document.getElementById('idle-warning').hidden")
    page.keyboard.press("Escape")
    page.keyboard.press("Escape")
    page.clock.run_for(2000)
    # A request to this host after the presses: had either press posted, the post
    # would have been sent before it.
    assert page.evaluate("() => fetch('/healthz').then((r) => r.status)") == 200
    assert posts == []
    assert not _warning(page).is_visible()
    assert _last_use_age(stack, session.token_idx) >= timedelta(minutes=9)


def test_tab_and_shift_tab_after_a_click_on_the_dialogs_text_stay_in_the_dialog(idle_page):
    page, _ = idle_page
    _open_warning(page)
    for key in ("Tab", "Shift+Tab"):
        page.locator("#idle-warning-text").click()
        assert page.evaluate("() => !document.activeElement.closest('#idle-warning')"), key
        page.keyboard.press(key)
        assert page.evaluate("() => document.activeElement.tagName") == "BUTTON", key
        assert page.evaluate("() => !!document.activeElement.closest('#idle-warning')"), key


def test_escape_pressed_again_while_the_answer_is_pending_posts_once(stack, idle_page):
    """While a "Stay signed in" post waits for its answer, more Escapes (pressed
    again or held) send nothing more."""
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    _open_warning(page)
    held = []
    page.route("**/stay-signed-in", lambda route: held.append(route))
    posts = []
    page.on("request", lambda r: posts.append(r.url) if r.method == "POST" else None)
    page.locator("#idle-warning-text").click()
    for _ in range(5):
        page.keyboard.press("Escape")
    # A held key: the second keydown is a repeat.
    page.keyboard.down("Escape")
    page.keyboard.down("Escape")
    page.keyboard.up("Escape")
    assert page.evaluate("() => fetch('/healthz').then((r) => r.status)") == 200
    assert len(posts) == 1, posts
    assert len(held) == 1
    with page.expect_response(lambda r: r.url.endswith("/stay-signed-in")) as answer:
        held[0].continue_()
    assert answer.value.status == 204
    _closed_and_page_given_back(page)
    assert len(posts) == 1, posts
    assert _last_use_age(stack, session.token_idx) < timedelta(minutes=1)


def test_an_escape_held_since_before_the_warning_sends_nothing(stack, idle_page):
    """An Escape pressed before the warning showed and still held when it shows: its
    repeats, with no post pending, send nothing and leave the warning open. A new
    press then keeps the session."""
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    page.keyboard.down("Escape")
    posts = []
    page.on("request", lambda r: posts.append(r.url) if r.method == "POST" else None)
    _open_warning(page)
    # The key is still down, so each further keydown is a repeat.
    for _ in range(3):
        page.keyboard.down("Escape")
    # A request to this host after the repeats: had one posted, the post would have
    # been sent before it.
    assert page.evaluate("() => fetch('/healthz').then((r) => r.status)") == 200
    assert posts == []
    assert _warning(page).is_visible()
    page.keyboard.up("Escape")
    with page.expect_response(lambda r: r.url.endswith("/stay-signed-in")) as answer:
        page.keyboard.press("Escape")
    assert answer.value.status == 204
    _closed_and_page_given_back(page)
    assert len(posts) == 1, posts


def test_stay_signed_in_keeps_the_session_and_closes_the_warning(stack, idle_page):
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    _open_warning(page)
    with page.expect_response(lambda r: r.url.endswith("/stay-signed-in")) as answer:
        page.get_by_role("button", name="Stay signed in").click()
    assert answer.value.status == 204
    _closed_and_page_given_back(page)
    assert _last_use_age(stack, session.token_idx) < timedelta(minutes=1)


def test_at_the_limit_the_page_says_the_session_ended(stack, idle_page):
    page, session = idle_page
    _set_last_use(stack, session.token_idx, BROWSER_SESSION_IDLE_LIMIT + timedelta(minutes=1))
    page.clock.run_for(int(LIMIT_MS + 2000))
    page.wait_for_function("() => !document.getElementById('idle-expired').hidden")
    expired = page.locator("#idle-expired")
    assert "You were signed out." in expired.inner_text()
    assert expired.get_by_role("link", name="Sign in again").is_visible()
    assert not _warning(page).is_visible()


def test_the_warning_comes_at_least_20_s_before_the_server_refuses(stack, new_context):
    """A page loaded just under one coalescing interval after the token's last
    recorded use: the server's idle clock already runs from that use, so the page's
    warning must allow for it: WCAG 2.2.1 (Extend) gives the user at least 20 seconds
    to extend."""
    session = stack.session("user")
    _set_last_use(stack, session.token_idx, LAST_USED_AT_COALESCE_INTERVAL - timedelta(seconds=1))
    page = new_context(session=session).new_page()
    page.clock.install()
    page.goto(stack.url(PAGE_TICKET_LIST))
    refused_at_ms = stack.fetchval(
        "SELECT extract(epoch FROM last_used_at + $2::interval) * 1000 FROM qiita.api_token"
        " WHERE token_idx = $1",
        session.token_idx,
        BROWSER_SESSION_IDLE_LIMIT,
    )
    # The page load did not record a use: the last one is under an interval old.
    page.clock.run_for(int(LIMIT_MS - SLACK_MS - LEAD_MS + 1500))
    assert _warning(page).is_visible()
    shown_at_ms = page.evaluate("() => Date.now()")
    assert refused_at_ms - shown_at_ms >= 20_000, (refused_at_ms - shown_at_ms) / 1000


def test_a_search_put_in_place_schedules_the_warning_from_its_read(stack, new_context):
    """The study list's search as you type: its read counts as a use of the session
    on the server (the token's last use moves), and once its answer is in place the
    page's warning is scheduled from when the read was sent, not from the page
    load (`static/pages/session.js`)."""
    session = stack.session("user")
    page = new_context(session=session).new_page()
    page.clock.install()
    page.goto(stack.url(f"{PAGE_STUDY_LIST}?q=coastal"))
    page.wait_for_load_state("load")
    # Back past the coalescing interval, so that the read's use is written.
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    search_at_ms = 10 * 60 * 1000
    page.clock.run_for(search_at_ms)
    page.get_by_role("searchbox", name="Search studies").fill("coastal sage")
    with page.expect_response(lambda r: urlsplit(r.url).query.startswith("q=coastal+sage")):
        page.clock.run_for(5000)
    page.wait_for_function(
        "() => document.getElementById('study-results-status').textContent !== ''"
    )
    sent_ms = page.evaluate("() => Date.now()") - 5000
    deadline = time.monotonic() + 10
    while _last_use_age(stack, session.token_idx) >= timedelta(minutes=1):
        assert time.monotonic() < deadline, "the search's read recorded no use"
        page.wait_for_timeout(100)
    shown_after_ms = int(LIMIT_MS - SLACK_MS - LEAD_MS)
    # 30 s past the moment the page load scheduled the warning for: none.
    page.clock.run_for(shown_after_ms + 30_000 - (search_at_ms + 5000))
    assert not _warning(page).is_visible()
    # Past the moment the search's read scheduled it for.
    page.clock.run_for(sent_ms + shown_after_ms + 3000 - page.evaluate("() => Date.now()"))
    assert _warning(page).is_visible()

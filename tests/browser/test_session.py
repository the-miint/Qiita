"""A signed-in page's session in the browser: the no-JavaScript message (Chromium,
Firefox and WebKit), and the idle warning (Chromium): when it comes, its modal
alert-dialog behavior (W3C APG), "Stay signed in", and the page once the session
has ended.

The idle limit is the server's 30 minutes: the tests move the page's clock
(Playwright's `page.clock`) and the token's `last_used_at` in the database, and
change no constant.
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from checks import run_axe
from conftest import ENGINES
from qiita_common.auth_constants import LAST_USED_AT_COALESCE_INTERVAL
from qiita_common.page_paths import PAGE_ABOUT, PAGE_HOME, PAGE_TICKET_LIST
from qiita_control_plane.auth.token import BROWSER_SESSION_IDLE_LIMIT
from qiita_control_plane.pages.rendering import IDLE_WARNING_LEAD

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


@pytest.mark.parametrize("engine", ENGINES)
def test_with_javascript_a_signed_in_page_shows_its_content(stack, new_context, sessions, engine):
    page = new_context(engine, session=sessions("user")).new_page()
    page.goto(stack.url(PAGE_TICKET_LIST))
    assert page.get_by_role("heading", level=1).is_visible()
    assert not page.locator(".noscript-message").is_visible()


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
    stay = page.get_by_role("button", name="Stay signed in")
    assert page.evaluate("() => document.activeElement.textContent.trim()") == "Stay signed in"
    # The rest of the page is inert: Tab and Shift+Tab stay inside the dialog.
    assert page.evaluate("() => document.getElementById('main').inert")
    for key in ("Tab", "Shift+Tab", "Tab", "Tab"):
        page.keyboard.press(key)
        assert page.evaluate("() => !!document.activeElement.closest('#idle-warning')"), key
    stay.focus()
    assert not run_axe(page)
    # Escape closes it, gives the focus back, and it stays closed.
    page.keyboard.press("Escape")
    assert not _warning(page).is_visible()
    assert not page.evaluate("() => document.getElementById('main').inert")
    assert page.evaluate("() => document.activeElement.textContent.trim()") == "Work tickets"
    page.clock.run_for(5000)
    assert not _warning(page).is_visible()


def test_stay_signed_in_keeps_the_session_and_closes_the_warning(stack, idle_page):
    page, session = idle_page
    _set_last_use(stack, session.token_idx, timedelta(minutes=10))
    page.clock.run_for(int(LIMIT_MS - SLACK_MS - LEAD_MS + 1000))
    assert _warning(page).is_visible()
    with page.expect_response(lambda r: r.url.endswith("/stay-signed-in")) as answer:
        page.get_by_role("button", name="Stay signed in").click()
    assert answer.value.status == 204
    page.wait_for_function("() => document.getElementById('idle-warning').hidden")
    last_use = stack.fetchval(
        "SELECT now() - last_used_at FROM qiita.api_token WHERE token_idx = $1", session.token_idx
    )
    assert last_use < timedelta(minutes=1)


def test_at_the_limit_the_page_says_the_session_ended(stack, idle_page):
    page, session = idle_page
    _set_last_use(stack, session.token_idx, BROWSER_SESSION_IDLE_LIMIT + timedelta(minutes=1))
    page.clock.run_for(int(LIMIT_MS + 2000))
    page.wait_for_function("() => !document.getElementById('idle-expired').hidden")
    expired = page.locator("#idle-expired")
    assert "You were signed out because you were inactive." in expired.inner_text()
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

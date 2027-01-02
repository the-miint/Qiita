"""The keys of the pages' other widgets, in Chromium: a `<details>` summary, the
command-line panel's Copy button, and the header's language menu (W3C APG
disclosure), which also switches the language by mouse in Chromium, Firefox and
WebKit. The header's menu links, as anonymous and signed in. The pause toggle and
the idle warning are in `test_ticket_refresh.py` and `test_session.py`.
"""

from __future__ import annotations

import pytest
from checks import run_axe, sideways_overflow, small_targets
from conftest import ENGINES
from playwright.sync_api import expect
from qiita_common.models import WorkTicketState
from qiita_common.page_paths import PAGE_ABOUT, PAGE_REFERENCE, PAGE_TICKET
from qiita_control_plane.testing.sessions import mint_browser_session


def test_a_summary_opens_and_closes_with_enter_and_space(stack, new_context):
    ticket = stack.new_ticket(WorkTicketState.COMPLETED, action_context='{"reference": "GTDB"}')
    page = new_context(session=stack.ticket_owner).new_page()
    page.goto(stack.url(PAGE_TICKET.format(n=ticket)))
    summary = page.locator("[data-part=context] summary")
    details = page.locator("[data-part=context] details")
    summary.focus()
    page.keyboard.press("Enter")
    assert details.get_attribute("open") is not None
    page.keyboard.press("Space")
    assert details.get_attribute("open") is None


def test_the_copy_button_copies_the_commands_by_keyboard_and_says_so(stack, new_context):
    """A user who chose to see the commands: the panel's Copy button, pressed with
    Enter, puts the commands on the clipboard and "Copied" in the live region."""
    session = stack.db(lambda conn: mint_browser_session(conn, prefix="browser-cli"))
    stack.execute(
        "UPDATE qiita.user SET ui_show_cli_commands = true, ui_preferences_settled_at = now()"
        " WHERE principal_idx = $1",
        session.principal_idx,
    )
    context = new_context(session=session)
    context.grant_permissions(["clipboard-read", "clipboard-write"], origin=stack.base_url)
    page = context.new_page()
    page.goto(stack.url(PAGE_REFERENCE))
    assert not run_axe(page)
    copy = page.get_by_role("button", name="Copy")
    copy.focus()
    page.keyboard.press("Enter")
    page.wait_for_function("() => document.getElementById('live').textContent.includes('Copied')")
    copied = page.evaluate("() => navigator.clipboard.readText()")
    assert copied == page.locator(".cli pre code").inner_text()


def _language_menu(page, name: str = "Language"):
    """The header's language menu: its form, its toggle and its options."""
    menu = page.get_by_role("form", name=name)
    return menu, menu.locator(".language-toggle"), menu.locator(".language-options")


def test_the_language_menu_opens_and_switches_by_keyboard(stack, new_context):
    session = stack.db(lambda conn: mint_browser_session(conn, prefix="browser-language"))
    page = new_context(session=session).new_page()
    page.goto(stack.url(PAGE_REFERENCE))
    _, toggle, options = _language_menu(page)
    expect(toggle).to_have_attribute("aria-expanded", "false")
    expect(toggle).to_have_accessible_name("Language English (United States)")
    expect(options).to_be_hidden()
    toggle.focus()
    page.keyboard.press("Enter")
    expect(toggle).to_have_attribute("aria-expanded", "true")
    expect(options).to_be_visible()
    assert not run_axe(page)
    page.keyboard.press("Tab")
    expect(options.get_by_role("button", name="English (United States)")).to_be_focused()
    page.keyboard.press("Tab")
    expect(options.get_by_role("button", name="Español (México)")).to_be_focused()
    with page.expect_navigation():
        page.keyboard.press("Enter")
    assert page.locator("html").get_attribute("lang") == "es-MX"
    _, toggle, options = _language_menu(page, "Idioma")
    expect(toggle).to_have_accessible_name("Idioma Español (México)")
    assert options.locator("[aria-pressed=true]").get_attribute("lang") == "es-MX"


def test_the_language_menu_closes_on_escape_a_click_outside_and_tabbing_out(
    stack, new_context, sessions
):
    page = new_context(session=sessions("user")).new_page()
    page.goto(stack.url(PAGE_REFERENCE))
    _, toggle, options = _language_menu(page)
    # Escape with the focus on an option: closed, the focus back on the toggle.
    toggle.focus()
    page.keyboard.press("Space")
    page.keyboard.press("Tab")
    expect(options.get_by_role("button", name="English (United States)")).to_be_focused()
    page.keyboard.press("Escape")
    expect(toggle).to_have_attribute("aria-expanded", "false")
    expect(options).to_be_hidden()
    expect(toggle).to_be_focused()
    # A click inside the menu but on none of its controls leaves it open; a click
    # outside it, where nothing takes the focus, closes it.
    toggle.click()
    expect(options).to_be_visible()
    options.click(position={"x": 1, "y": 1})
    expect(toggle).to_have_attribute("aria-expanded", "true")
    page.locator("footer span").first.click()
    expect(toggle).to_have_attribute("aria-expanded", "false")
    # The focus moving past the last option to the next control closes it.
    toggle.focus()
    page.keyboard.press("Enter")
    for _ in range(3):
        page.keyboard.press("Tab")
    expect(page.get_by_role("button", name="Sign out")).to_be_focused()
    expect(toggle).to_have_attribute("aria-expanded", "false")
    expect(options).to_be_hidden()


@pytest.mark.parametrize("engine", ENGINES)
def test_the_language_menu_switches_by_mouse(stack, new_context, engine):
    page = new_context(engine).new_page()
    page.goto(stack.url(PAGE_ABOUT))
    _, toggle, options = _language_menu(page)
    toggle.click()
    expect(toggle).to_have_attribute("aria-expanded", "true")
    with page.expect_navigation():
        options.get_by_role("button", name="Español (México)").click()
    assert page.locator("html").get_attribute("lang") == "es-MX"
    expect(page).to_have_url(stack.url(PAGE_ABOUT))


@pytest.mark.parametrize("script", [True, False], ids=["open", "without-javascript"])
@pytest.mark.parametrize("width", [1280, 390, 320])
def test_the_language_options_fit_the_screen_with_24px_targets(
    stack, new_context, sessions, width, script
):
    """The options as the open menu shows them, and in line without JavaScript, in
    each header: anonymous (Sign in), signed in (Sign out), and before accepting
    the terms (their prompt's link and Sign out)."""
    found = {}
    for view in ("anonymous", "user", "no_terms"):
        for language in ("en-US", "es-MX"):
            context = new_context(
                session=None if view == "anonymous" else sessions(view),
                locale=language,
                viewport={"width": width, "height": 800},
                java_script_enabled=script,
            )
            page = context.new_page()
            page.goto(stack.url(PAGE_ABOUT))
            if script:
                page.locator(".language-toggle").click()
            options = page.locator(".language-options")
            expect(options).to_be_visible()
            box = options.bounding_box()
            assert box is not None
            problems = {
                "overflow_px": sideways_overflow(page),
                "small_targets": small_targets(page),
                "off_screen": box["x"] < 0 or box["x"] + box["width"] > width,
            }
            if any(problems.values()):
                found[view, language] = problems
    assert not found, found


def test_the_menu_links_to_signed_in_pages_only_for_a_signed_in_user(stack, new_context, sessions):
    names = {}
    for view in ("anonymous", "user"):
        session = None if view == "anonymous" else sessions(view)
        page = new_context(session=session).new_page()
        page.goto(stack.url(PAGE_ABOUT))
        menu = page.get_by_role("navigation", name="Main")
        names[view] = menu.get_by_role("link").all_inner_texts()
    assert names == {
        "anonymous": ["Home", "Studies", "References", "Settings", "About"],
        "user": [
            "Home",
            "Studies",
            "Work tickets",
            "What can I run",
            "References",
            "Settings",
            "About",
        ],
    }

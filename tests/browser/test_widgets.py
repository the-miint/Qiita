"""The keys of the pages' other widgets, in Chromium: a `<details>` summary, the
command-line panel's Copy button, and the header's language switch. The pause
toggle and the idle warning are in `test_ticket_refresh.py` and `test_session.py`.
"""

from __future__ import annotations

from checks import run_axe
from qiita_common.models import WorkTicketState
from qiita_common.page_paths import PAGE_REFERENCE, PAGE_TICKET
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


def test_the_language_switch_works_by_keyboard(stack, new_context):
    session = stack.db(lambda conn: mint_browser_session(conn, prefix="browser-language"))
    page = new_context(session=session).new_page()
    page.goto(stack.url(PAGE_REFERENCE))
    switch = page.get_by_role("form", name="Language")
    switch.get_by_role("button", name="Español (México)").focus()
    with page.expect_navigation():
        page.keyboard.press("Enter")
    assert page.locator("html").get_attribute("lang") == "es-MX"
    pressed = page.get_by_role("form", name="Idioma").locator("[aria-pressed=true]")
    assert pressed.get_attribute("lang") == "es-MX"

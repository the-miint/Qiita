"""The ticket page's refresh in Chromium (`static/pages/ticket_refresh.js`): the
pause toggle (W3C APG toggle button), parts updated in place, and the cases the
script's jsdom harness could not establish in a real browser: the `<details>` and
text selection kept across reads, the redirect that sends the page to sign-in, the
stop on a 4xx, a refusal kept across a read, and the focus moved to a part.

Each test changes a ticket of its own (`Stack.new_ticket`) and moves the page's
clock (`page.clock`) to make the next read happen.
"""

from __future__ import annotations

from checks import run_axe
from qiita_common.page_paths import PAGE_TICKET, PAGE_TICKET_RERUN
from qiita_control_plane.pages.ticket_view import FAST_REFRESH_INTERVAL, SLOW_REFRESH_INTERVAL

FAST_MS = int(FAST_REFRESH_INTERVAL.total_seconds() * 1000)
SLOW_MS = int(SLOW_REFRESH_INTERVAL.total_seconds() * 1000)


def _open(stack, new_context, sessions, ticket: int, session=None):
    context = new_context(session=session or sessions("user"))
    page = context.new_page()
    page.clock.install()
    page.goto(stack.url(PAGE_TICKET.format(n=ticket)))
    page.wait_for_load_state("load")
    reads: list[str] = []
    page.on("request", lambda r: reads.append(r.url) if r.url.endswith("/status") else None)
    return page, reads


def _next_read(page, ms: int = FAST_MS) -> None:
    with page.expect_response(lambda r: r.url.endswith("/status")):
        page.clock.run_for(ms + 100)
    page.wait_for_timeout(200)


def test_the_pause_toggle_keeps_its_label_and_says_pressed(stack, new_context, sessions):
    ticket = stack.new_ticket("processing", started=True)
    page, reads = _open(stack, new_context, sessions, ticket)
    pause = page.get_by_role("button", name="Pause updates")
    assert pause.get_attribute("aria-pressed") == "false"
    pause.focus()
    page.keyboard.press("Space")
    assert pause.get_attribute("aria-pressed") == "true"
    assert pause.inner_text() == "Pause updates"
    assert not run_axe(page)
    before = len(reads)
    page.clock.run_for(3 * FAST_MS)
    page.wait_for_timeout(200)
    assert len(reads) == before, "a paused page read the ticket"
    with page.expect_response(lambda r: r.url.endswith("/status")):
        page.keyboard.press("Enter")
    assert pause.get_attribute("aria-pressed") == "false"
    assert pause.inner_text() == "Pause updates"


def test_a_change_is_put_in_place_and_announced_and_a_terminal_state_stops_it(
    stack, new_context, sessions
):
    ticket = stack.new_ticket("processing", started=True, action_context='{"reference": "GTDB"}')
    page, _ = _open(stack, new_context, sessions, ticket)
    page.locator("[data-part=context] summary").click()
    _next_read(page)
    # An unchanged read leaves the part alone, so the opened <details> stays open:
    # the browser serializes the part the same way for the page and the fragment.
    assert page.locator("[data-part=context] details").get_attribute("open") is not None
    stack.execute(
        "UPDATE qiita.work_ticket SET state = 'completed' WHERE work_ticket_idx = $1", ticket
    )
    _next_read(page)
    assert "Completed" in page.locator("[data-part=facts]").inner_text()
    assert page.locator("#live").inner_text().strip() != ""
    assert not page.get_by_role("button", name="Pause updates").is_visible()
    assert page.locator("[data-part=context] details").get_attribute("open") is not None


def test_a_part_holding_a_text_selection_waits_for_a_later_read(stack, new_context, sessions):
    ticket = stack.new_ticket("processing", started=True)
    page, _ = _open(stack, new_context, sessions, ticket)
    page.evaluate(
        """() => {
            const facts = document.querySelector("[data-part=facts]");
            const range = document.createRange();
            range.selectNodeContents(facts.querySelector("dd"));
            getSelection().removeAllRanges();
            getSelection().addRange(range);
        }"""
    )
    selected = page.evaluate("() => getSelection().toString()")
    stack.execute("UPDATE qiita.work_ticket SET retry_count = 1 WHERE work_ticket_idx = $1", ticket)
    _next_read(page)
    facts = page.locator("[data-part=facts]")
    assert "1 of 3 used" not in facts.inner_text()
    assert page.evaluate("() => getSelection().toString()") == selected
    page.evaluate("() => getSelection().removeAllRanges()")
    _next_read(page)
    assert "1 of 3 used" in facts.inner_text()


def test_a_read_answered_by_a_redirect_sends_the_page_to_sign_in(stack, new_context, sessions):
    session = stack.session("user")
    ticket = stack.new_ticket("processing", started=True)
    page, _ = _open(stack, new_context, sessions, ticket, session=session)
    stack.stand_in.subject = None
    stack.execute(
        "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1", session.token_idx
    )
    page.clock.run_for(FAST_MS + 100)
    page.wait_for_url(f"{stack.stand_in.url}/login*")


def test_a_4xx_read_stops_the_refresh_with_the_notice(stack, new_context, sessions):
    ticket = stack.new_ticket("processing", started=True)
    page, reads = _open(stack, new_context, sessions, ticket)
    stack.execute(
        "UPDATE qiita.work_ticket SET originator_principal_idx = $2 WHERE work_ticket_idx = $1",
        ticket,
        stack.seed.users["other"].principal_idx,
    )
    _next_read(page)
    notice = page.locator("#refresh-stopped")
    assert notice.is_visible()
    assert notice.get_by_role("link", name="Open the ticket page").is_visible()
    assert not page.get_by_role("button", name="Pause updates").is_visible()
    before = len(reads)
    page.clock.run_for(3 * SLOW_MS)
    page.wait_for_timeout(200)
    assert len(reads) == before


def test_a_refusal_stays_after_a_read(stack, new_context, sessions):
    """A rerun the server refuses (no orchestrator here) shows its refusal above the
    status block, and a read on the ticket, now QUEUED on the 5 s rate, keeps it."""
    ticket = stack.new_ticket("pending", dispatch_held=True)
    context = new_context(session=sessions("user"))
    page = context.new_page()
    page.goto(stack.url(PAGE_TICKET_RERUN.format(n=ticket)))
    page.clock.install()
    page.locator("main form button[type=submit]").click()
    page.wait_for_load_state("load")
    refusal = page.locator("main [role=alert]").first
    assert refusal.is_visible()
    refusal_text = refusal.inner_text()
    stack.execute(
        "UPDATE qiita.work_ticket SET state = 'queued', started_at = now()"
        " WHERE work_ticket_idx = $1",
        ticket,
    )
    _next_read(page, SLOW_MS)
    assert "Queued" in page.locator("[data-part=facts]").inner_text()
    assert page.locator("main [role=alert]").first.inner_text() == refusal_text
    _next_read(page)


def _focus_rerun_link(page) -> None:
    link = page.get_by_role("link", name="Rerun this ticket…")
    link.focus()
    # A keyboard press marks the focus as keyboard focus, as a Tab to it would.
    page.keyboard.press("Shift")


def test_a_focused_control_that_goes_away_leaves_the_focus_visibly_on_its_part(
    stack, new_context, sessions
):
    ticket = stack.new_ticket("pending", dispatch_held=True)
    page, _ = _open(stack, new_context, sessions, ticket)
    _focus_rerun_link(page)
    stack.execute(
        "UPDATE qiita.work_ticket SET state = 'processing', dispatch_held = false,"
        " started_at = now() WHERE work_ticket_idx = $1",
        ticket,
    )
    _next_read(page, SLOW_MS)
    focused = page.evaluate(
        """() => {
            const el = document.activeElement;
            const s = getComputedStyle(el);
            return {part: el.getAttribute("data-part"), tabindex: el.getAttribute("tabindex"),
                    outline: s.outlineStyle, width: parseFloat(s.outlineWidth),
                    visible: el.matches(":focus-visible")};
        }"""
    )
    assert focused["part"] == "actions"
    assert focused["tabindex"] == "-1"
    assert focused["visible"], focused
    assert focused["outline"] != "none" and focused["width"] >= 2, focused
    # Leaving the part by keyboard removes its tabindex.
    page.keyboard.press("Tab")
    assert page.locator("[data-part=actions]").get_attribute("tabindex") is None

"""The ticket page's refresh in Chromium (`static/pages/ticket_refresh.js`): the
pause toggle (W3C APG toggle button), parts updated in place, and the cases the
script's jsdom harness could not establish in a real browser: the `<details>` and
text selection kept across reads, the redirect that sends the page to sign-in, the
stop on a 4xx, a refusal kept across a read, and the focus moved to a part.

Each test changes a ticket of its own (`Stack.new_ticket`) and moves the page's
clock (`page.clock`) to make the next read happen. Every check waits for a positive
signal: a retrying `expect`, the read after the one checked (the script schedules
it only once it has put the answer in place), or a request the test itself makes
after the reads it counts.
"""

from __future__ import annotations

import time

from checks import run_axe
from playwright.sync_api import expect
from qiita_common.models import WorkTicketState
from qiita_common.page_paths import PAGE_TICKET, PAGE_TICKET_RERUN
from qiita_control_plane.pages.ticket_view import FAST_REFRESH_INTERVAL, SLOW_REFRESH_INTERVAL
from qiita_control_plane.root_paths import HEALTHZ_PATH

FAST_MS = int(FAST_REFRESH_INTERVAL.total_seconds() * 1000)
SLOW_MS = int(SLOW_REFRESH_INTERVAL.total_seconds() * 1000)
# How long a helper below moves the clock for a read before it fails.
READ_TIMEOUT_S = 30


def _is_read(url: str) -> bool:
    return url.endswith("/status")


def _open(stack, new_context, ticket: int, session=None):
    """The ticket page as the ticket's owner, with the page's clock under the test's
    control, and the list of the reads it makes."""
    context = new_context(session=session or stack.ticket_owner)
    page = context.new_page()
    page.clock.install()
    page.goto(stack.url(PAGE_TICKET.format(n=ticket)))
    page.wait_for_load_state("load")
    reads: list[str] = []
    page.on("request", lambda r: reads.append(r.url) if _is_read(r.url) else None)
    return page, reads


def _advance_until(page, event: str, ms: int) -> None:
    """Move the page's clock `ms` (plus a margin) at a time until the page emits
    `event` ("request" or "response") for a read. A read's timer is set only once
    the previous answer has been dealt with, which can come after a step."""
    seen: list[object] = []

    def note(r) -> None:
        if _is_read(r.url):
            seen.append(r)

    page.on(event, note)
    try:
        deadline = time.monotonic() + READ_TIMEOUT_S
        while not seen:
            assert time.monotonic() < deadline, f"no read {event} within {READ_TIMEOUT_S} s"
            page.clock.run_for(ms + 100)
            # Lets the browser's events reach this process; not a wait for the page.
            page.wait_for_timeout(100)
    finally:
        page.remove_listener(event, note)


def _next_read(page, ms: int = FAST_MS) -> None:
    """Move the clock to the next read and wait for its answer."""
    _advance_until(page, "response", ms)


def _next_read_applied(page, ms: int = FAST_MS) -> None:
    """`_next_read`, then wait until the page has dealt with the answer: the script
    schedules the read after it only then, so that read's request is the signal."""
    _next_read(page, ms)
    _advance_until(page, "request", SLOW_MS)


def _reads_so_far(page, reads: list[str]) -> int:
    """How many reads the page has made, counted once a request the test makes now
    has been seen: a read started before it was seen before it."""
    with page.expect_request(lambda r: r.url.endswith(HEALTHZ_PATH)):
        page.evaluate("path => fetch(path)", HEALTHZ_PATH)
    return len(reads)


def test_the_pause_toggle_keeps_its_label_and_says_pressed(stack, new_context):
    ticket = stack.new_ticket(WorkTicketState.PROCESSING, started=True)
    page, reads = _open(stack, new_context, ticket)
    pause = page.get_by_role("button", name="Pause updates")
    expect(pause).to_have_attribute("aria-pressed", "false")
    pause.focus()
    page.keyboard.press("Space")
    expect(pause).to_have_attribute("aria-pressed", "true")
    expect(pause).to_have_text("Pause updates")
    assert not run_axe(page)
    before = _reads_so_far(page, reads)
    page.clock.run_for(3 * FAST_MS)
    # Resuming reads at once: that read is the only one since the pause.
    with page.expect_response(lambda r: _is_read(r.url)):
        page.keyboard.press("Enter")
    assert len(reads) == before + 1, "a paused page read the ticket"
    expect(pause).to_have_attribute("aria-pressed", "false")
    expect(pause).to_have_text("Pause updates")


def test_a_change_is_put_in_place_and_announced_and_a_terminal_state_stops_it(stack, new_context):
    ticket = stack.new_ticket(
        WorkTicketState.PROCESSING, started=True, action_context='{"reference": "GTDB"}'
    )
    page, _ = _open(stack, new_context, ticket)
    details = page.locator("[data-part=context] details")
    page.locator("[data-part=context] summary").click()
    _next_read_applied(page)
    # An unchanged read leaves the part alone, so the opened <details> stays open:
    # the browser serializes the part the same way for the page and the fragment.
    expect(details).to_have_attribute("open", "")
    stack.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state"
        " WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.COMPLETED,
    )
    _next_read(page)
    expect(page.locator("[data-part=facts]")).to_contain_text("Completed")
    expect(page.locator("#live")).not_to_have_text("")
    expect(page.get_by_role("button", name="Pause updates")).to_be_hidden()
    expect(details).to_have_attribute("open", "")


def test_a_part_holding_a_text_selection_waits_for_a_later_read(stack, new_context):
    ticket = stack.new_ticket(WorkTicketState.PROCESSING, started=True)
    page, _ = _open(stack, new_context, ticket)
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
    _next_read_applied(page)
    facts = page.locator("[data-part=facts]")
    assert "1 of 3 used" not in facts.inner_text()
    assert page.evaluate("() => getSelection().toString()") == selected
    page.evaluate("() => getSelection().removeAllRanges()")
    _next_read(page)
    expect(facts).to_contain_text("1 of 3 used")


def test_a_read_answered_by_a_redirect_sends_the_page_to_sign_in(stack, new_context):
    session = stack.owner_session()
    ticket = stack.new_ticket(WorkTicketState.PROCESSING, started=True)
    page, _ = _open(stack, new_context, ticket, session=session)
    stack.stand_in.subject = None
    stack.execute(
        "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1", session.token_idx
    )
    page.clock.run_for(FAST_MS + 100)
    page.wait_for_url(f"{stack.stand_in.url}/login*")


def test_a_4xx_read_stops_the_refresh_with_the_notice(stack, new_context):
    ticket = stack.new_ticket(WorkTicketState.PROCESSING, started=True)
    page, reads = _open(stack, new_context, ticket)
    stack.execute(
        "UPDATE qiita.work_ticket SET originator_principal_idx = $2 WHERE work_ticket_idx = $1",
        ticket,
        stack.seed.users["other"].principal_idx,
    )
    _next_read(page)
    notice = page.locator("#refresh-stopped")
    expect(notice).to_be_visible()
    expect(notice.get_by_role("link", name="Open the ticket page")).to_be_visible()
    expect(page.get_by_role("button", name="Pause updates")).to_be_hidden()
    before = _reads_so_far(page, reads)
    page.clock.run_for(3 * SLOW_MS)
    assert _reads_so_far(page, reads) == before, "a stopped page read the ticket"


def test_a_refusal_stays_after_a_read(stack, new_context):
    """A rerun the server refuses (no orchestrator here) shows its refusal above the
    status block, and a read on the ticket, now QUEUED on the 5 s rate, keeps it."""
    ticket = stack.new_ticket(WorkTicketState.PENDING, dispatch_held=True)
    context = new_context(session=stack.ticket_owner)
    page = context.new_page()
    page.goto(stack.url(PAGE_TICKET_RERUN.format(n=ticket)))
    page.clock.install()
    page.locator("main form button[type=submit]").click()
    page.wait_for_load_state("load")
    refusal = page.locator("main [role=alert]").first
    assert refusal.is_visible()
    refusal_text = refusal.inner_text()
    stack.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state, started_at = now()"
        " WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.QUEUED,
    )
    _next_read(page, SLOW_MS)
    expect(page.locator("[data-part=facts]")).to_contain_text("Queued")
    assert page.locator("main [role=alert]").first.inner_text() == refusal_text


def _focus_rerun_link(page) -> None:
    link = page.get_by_role("link", name="Rerun this ticket…")
    link.focus()
    # A keyboard press marks the focus as keyboard focus, as a Tab to it would.
    page.keyboard.press("Shift")


def test_a_focused_control_that_goes_away_leaves_the_focus_visibly_on_its_part(stack, new_context):
    ticket = stack.new_ticket(WorkTicketState.PENDING, dispatch_held=True)
    page, _ = _open(stack, new_context, ticket)
    _focus_rerun_link(page)
    stack.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state,"
        " dispatch_held = false, started_at = now() WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.PROCESSING,
    )
    _next_read(page, SLOW_MS)
    expect(page.locator("[data-part=actions]")).to_be_focused()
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

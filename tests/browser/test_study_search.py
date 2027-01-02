"""The signed-in study list's search as you type (`static/pages/study_search.js`), in
Chromium: one read after a pause in typing, the results put in place with the
address bar, the forms' return fields and the "Sign in again" link following, the
count announced and the focus left where it was; a read that a newer one supersedes
is aborted and its answer dropped, also when that answer is handed over after the
abort; the access filter and Enter read at once, without a page load; and the page
opening the address instead when the answer has no results (the session ended, an
error), and, after logging the error, when the read fails or the answer carries a
different number of address values than the page.

Each test moves the page's clock (`page.clock`) past the pause after typing, and
waits for a positive signal: the read's answer, a retrying `expect`, or a request
the test itself makes after the reads it counts.
"""

from __future__ import annotations

import re
from urllib.parse import urlsplit

from checks import run_axe
from playwright.sync_api import expect
from qiita_common.page_paths import PAGE_HOME, PAGE_STUDY, PAGE_STUDY_LIST
from qiita_control_plane.pages.locations import sign_in_location
from qiita_control_plane.pages.names import FIELD_RETURN_TO
from qiita_control_plane.pages.study import QUERY_MIN_TIER, QUERY_SEARCH
from qiita_control_plane.root_paths import HEALTHZ_PATH

# Longer than the script's pause after the last keystroke, whatever it is.
PAST_THE_PAUSE_MS = 5000


def _is_list_read(request) -> bool:
    return request.resource_type == "fetch" and urlsplit(request.url).path == PAGE_STUDY_LIST


def _address(query: str, min_tier: str = "public") -> str:
    return f"{PAGE_STUDY_LIST}?{QUERY_SEARCH}={query}&{QUERY_MIN_TIER}={min_tier}"


def _open(stack, new_context, sessions, start: str = PAGE_STUDY_LIST):
    """The study list at `start` as the seeded user, opened after Home so that Back
    has a page to go to, with the page's clock under the test's control; and the
    list reads the page makes from then on."""
    page = new_context(session=sessions("user")).new_page()
    page.clock.install()
    page.goto(stack.url(PAGE_HOME))
    page.goto(stack.url(start))
    page.wait_for_load_state("load")
    reads: list = []
    page.on("request", lambda request: reads.append(request) if _is_list_read(request) else None)
    return page, reads


def _reads_so_far(page, reads: list) -> int:
    """How many list reads the page has made, counted once a request the test makes
    now has been seen: a read started before it was seen before it."""
    with page.expect_request(lambda request: request.url.endswith(HEALTHZ_PATH)):
        page.evaluate("path => fetch(path)", HEALTHZ_PATH)
    return len(reads)


def _count_text(count: int) -> str:
    return f"{count} study" if count == 1 else f"{count} studies"


def test_typing_reads_once_after_a_pause_and_puts_the_results_in_place(
    stack, new_context, sessions
):
    page, reads = _open(stack, new_context, sessions, _address("salton"))
    search = page.get_by_role("searchbox", name="Search studies")
    search.fill("")
    page.keyboard.type("coastal")
    assert _reads_so_far(page, reads) == 0, "the list was read before the pause"
    with page.expect_response(lambda response: _is_list_read(response.request)):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    expected = _address("coastal")
    expect(page).to_have_url(stack.url(expected))
    assert [request.url for request in reads] == [stack.url(expected)]
    results = page.locator("#study-results")
    own = stack.seed.own_study.handle
    expect(results.get_by_role("link", name=own)).to_be_visible()
    count = results.locator("tbody tr").count()
    expect(page.locator("#study-results-status")).to_have_text(_count_text(count))
    assert page.evaluate("() => document.activeElement.name") == QUERY_SEARCH
    returns = page.locator(f'input[name="{FIELD_RETURN_TO}"]')
    assert {returns.nth(i).input_value() for i in range(returns.count())} == {expected}
    expect(page.locator("#idle-expired a")).to_have_attribute("href", sign_in_location(expected))
    assert not run_axe(page)
    # The address bar holds the search: a reload shows the same results, and Back
    # leaves the list.
    page.reload()
    expect(search).to_have_value("coastal")
    assert page.locator("#study-results tbody tr").count() == count
    page.go_back()
    expect(page).to_have_url(stack.url(PAGE_HOME))


def test_a_newer_read_aborts_the_one_in_flight_and_drops_its_answer(stack, new_context, sessions):
    page, reads = _open(stack, new_context, sessions, _address("salton"))
    errors = _console_errors(page)
    held: list = []
    first = _address("coastal")
    page.route(lambda url: url == stack.url(first), lambda route: held.append(route))
    search = page.get_by_role("searchbox", name="Search studies")
    search.fill("")
    page.keyboard.type("coastal")
    with page.expect_request(lambda request: request.url == stack.url(first)):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    page.keyboard.type(" sage")
    second = _address("coastal+sage")
    with page.expect_event("requestfailed", lambda request: request.url == stack.url(first)):
        with page.expect_response(lambda response: response.url == stack.url(second)):
            page.clock.run_for(PAST_THE_PAUSE_MS)
    expect(page).to_have_url(stack.url(second))
    results = page.locator("#study-results")
    expect(results.get_by_role("link", name=stack.seed.own_study.handle)).to_be_visible()
    # The aborted read's answer, if it still came, is not put in place.
    stale = '<div id="study-results"><p id="stale">stale</p></div>'
    for route in held:
        try:
            route.fulfill(status=200, content_type="text/html", body=stale)
        except Exception:
            pass
    _reads_so_far(page, reads)
    assert page.locator("#stale").count() == 0
    expect(page).to_have_url(stack.url(second))
    # The abort is not a failure: nothing is logged for it.
    assert not [text for text in errors if "AbortError" in text], errors


def test_the_access_filter_and_enter_read_at_once_without_a_page_load(stack, new_context, sessions):
    page, reads = _open(stack, new_context, sessions, _address("coastal"))
    page.evaluate("() => { window.sameDocument = true; }")
    with page.expect_response(lambda response: _is_list_read(response.request)):
        page.get_by_label("Your access").select_option("viewer")
    expect(page).to_have_url(stack.url(_address("coastal", "viewer")))
    search = page.get_by_role("searchbox", name="Search studies")
    search.focus()
    with page.expect_response(lambda response: _is_list_read(response.request)):
        page.keyboard.press("Enter")
    expect(page).to_have_url(stack.url(_address("coastal", "viewer")))
    assert page.evaluate("() => window.sameDocument") is True
    assert page.evaluate("() => document.activeElement.name") == QUERY_SEARCH


def test_the_focus_on_a_result_link_stays_on_it_or_goes_to_the_results(
    stack, new_context, sessions
):
    """A read that lands while the focus is on a link in the results: the same link
    in the new results takes it back, and when that link is gone, the results
    region does."""
    page, _ = _open(stack, new_context, sessions, _address("coastal"))
    search = page.get_by_role("searchbox", name="Search studies")
    own = PAGE_STUDY.format(handle=stack.seed.own_study.handle)
    search.click()
    search.press("End")
    page.keyboard.type(" sage")
    page.locator(f'#study-results a[href="{own}"]').focus()
    with page.expect_response(lambda response: _is_list_read(response.request)):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    expect(page).to_have_url(stack.url(_address("coastal+sage")))
    expect(page.locator("#study-results-status")).to_have_text(re.compile(r"\d+ stud"))
    assert page.evaluate("() => document.activeElement.getAttribute('href')") == own
    assert page.evaluate(
        "() => document.getElementById('study-results').contains(document.activeElement)"
    )

    search.fill("salton")
    page.locator(f'#study-results a[href="{own}"]').focus()
    with page.expect_response(lambda response: _is_list_read(response.request)):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    expect(page).to_have_url(stack.url(_address("salton")))
    expect(page.locator(f'#study-results a[href="{own}"]')).to_have_count(0)
    assert page.evaluate("() => document.activeElement.id") == "study-results"


def _search_opens_the_address(page, stack, query: str) -> None:
    """Type `query` into a page marked as the same document, move the clock past
    the pause, and check that the page then loads the address the search read, as a
    new document showing that address's real page."""
    page.evaluate("() => { window.sameDocument = true; }")
    target = stack.url(_address(query))
    page.get_by_role("searchbox", name="Search studies").fill(query)
    with page.expect_navigation(url=target):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    page.wait_for_load_state("load")
    assert page.evaluate("() => window.sameDocument") is None


def _answer_the_read(page, stack, query: str, answer) -> None:
    """Answer the search's read of `query` with `answer(route)`; the page's own load
    of that address goes to the server."""
    target = stack.url(_address(query))

    def handle(route) -> None:
        if route.request.resource_type == "fetch":
            answer(route)
        else:
            route.continue_()

    page.route(lambda url: url == target, handle)


def test_after_the_session_ended_a_search_opens_the_anonymous_list(stack, new_context):
    """The read of a session that ended gets the anonymous list, which has no
    results region: the page loads the address the search read."""
    session = stack.session("user")
    page = new_context(session=session).new_page()
    page.clock.install()
    page.goto(stack.url(_address("coastal")))
    page.wait_for_load_state("load")
    stack.end_session(session)
    _search_opens_the_address(page, stack, "salton")
    expect(page.get_by_role("heading", level=2, name="Public studies")).to_be_visible()
    expect(page.locator("#study-search")).to_have_count(0)


def test_an_error_answer_without_the_results_opens_the_address(stack, new_context, sessions):
    page, _ = _open(stack, new_context, sessions, _address("coastal"))
    _answer_the_read(
        page,
        stack,
        "salton",
        lambda route: route.fulfill(status=502, content_type="text/html", body="<p>502</p>"),
    )
    _search_opens_the_address(page, stack, "salton")
    public = PAGE_STUDY.format(handle=stack.seed.public_study.handle)
    expect(page.locator(f'#study-results a[href="{public}"]')).to_be_visible()


def _console_errors(page) -> list[str]:
    """The console errors the page logs from now on, kept across its navigations."""
    errors: list[str] = []
    page.on(
        "console", lambda message: errors.append(message.text) if message.type == "error" else None
    )
    return errors


def test_a_failed_read_is_logged_and_opens_the_address(stack, new_context, sessions):
    page, _ = _open(stack, new_context, sessions, _address("coastal"))
    errors = _console_errors(page)
    _answer_the_read(page, stack, "salton", lambda route: route.abort("failed"))
    _search_opens_the_address(page, stack, "salton")
    assert any(text.startswith("TypeError") for text in errors), errors


def test_an_answer_with_a_different_number_of_address_values_opens_the_address(
    stack, new_context, sessions
):
    """An answer with the results region but more values from its address than the
    page carries: the page does not copy them by position, says so on the console,
    and loads the address."""
    page, _ = _open(stack, new_context, sessions, _address("coastal"))
    errors = _console_errors(page)
    count = page.locator("[data-page-address]").count()
    extra = '<input type="hidden" value="/elsewhere" data-page-address="value">' * (count + 1)
    body = f'<div id="study-results" data-announce="0 studies"><p>x</p></div>{extra}'
    _answer_the_read(
        page,
        stack,
        "salton",
        lambda route: route.fulfill(status=200, content_type="text/html", body=body),
    )
    _search_opens_the_address(page, stack, "salton")
    assert any(f"the page {count}" in text for text in errors), errors


# Keeps the answer of the read of `window.heldAddress` from the page's script until
# the test calls `window.releaseHeld()`, once its body has been read
# (`window.heldBodyRead`): a stand-in for a browser that hands over an answer after
# the read was aborted. `releaseHeld` resolves in a task after the script's handlers
# of that answer have run.
_HOLD_AN_ANSWER = """
(() => {
  const text = Response.prototype.text;
  Response.prototype.text = function () {
    const body = text.call(this);
    if (!window.heldAddress || !this.url.endsWith(window.heldAddress)) return body;
    window.heldAddress = null;
    body.then(() => { window.heldBodyRead = true; });
    return new Promise((resolve, reject) => {
      window.releaseHeld = () => {
        body.then(resolve, reject);
        return new Promise((done) => {
          const channel = new MessageChannel();
          channel.port1.onmessage = () => done();
          body.then(() => channel.port2.postMessage(null));
        });
      };
    });
  };
})();
"""


def test_a_superseded_reads_answer_handed_over_late_is_dropped(stack, new_context, sessions):
    """A read aborted by a newer one after its body arrived, whose answer still
    reaches the script: neither its results nor its address reach the page."""
    context = new_context(session=sessions("user"))
    context.add_init_script(_HOLD_AN_ANSWER)
    page = context.new_page()
    page.clock.install()
    page.goto(stack.url(_address("coastal")))
    page.wait_for_load_state("load")
    page.evaluate("() => { window.sameDocument = true; }")
    stale = _address("salton")
    page.evaluate("address => { window.heldAddress = address; }", stale)
    search = page.get_by_role("searchbox", name="Search studies")
    search.fill("salton")
    page.clock.run_for(PAST_THE_PAUSE_MS)
    page.wait_for_function("() => window.heldBodyRead === true")
    search.fill("coastal")
    with page.expect_response(lambda response: response.url == stack.url(_address("coastal"))):
        page.clock.run_for(PAST_THE_PAUSE_MS)
    expect(page.locator("#study-results-status")).to_have_text(re.compile(r"\d+ stud"))
    page.evaluate("() => window.releaseHeld()")
    expect(page).to_have_url(stack.url(_address("coastal")))
    salton = PAGE_STUDY.format(handle=stack.seed.public_study.handle)
    assert page.locator(f'#study-results a[href="{salton}"]').count() == 0
    assert page.evaluate("() => window.sameDocument") is True

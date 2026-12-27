"""Home and the ticket pages against stubbed in-process API answers: what each
shows for each state and failure case, the rerun and dismiss rules, the refresh
fragment, and the page messages for refused actions."""

import asyncio
import re

import pytest
from qiita_common.api_paths import (
    URL_ACTION_LIST,
    URL_AUTH_LOGIN,
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_PREFIX,
    URL_USER_ME,
    URL_WORK_TICKET_BY_IDX,
    URL_WORK_TICKET_DISMISS,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_PREFIX,
    URL_WORK_TICKET_RUN,
    URL_WORK_TICKET_STEP,
    URL_WORK_TICKET_STEP_LOGS,
    URL_WORK_TICKET_SUMMARY,
)
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_TICKET,
    PAGE_TICKET_DISMISS,
    PAGE_TICKET_LIST,
    PAGE_TICKET_RERUN,
    PAGE_TICKET_STATUS,
)

from qiita_control_plane.auth.browser_session import REFRESH_HEADER
from qiita_control_plane.db import REFERENCE_LOOKUP_CONCURRENCY
from qiita_control_plane.pages import reference_name
from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.home import AttentionReason, attention_reason
from qiita_control_plane.pages.names import CSRF_FORM_FIELD, FIELD_RETURN_TO
from qiita_control_plane.pages.rendering import STATIC_DIR
from qiita_control_plane.pages.session import MERGE_STAMP_FIELD
from qiita_control_plane.pages.ticket_view import LIST_LIMIT, SLOW_REFRESH_INTERVAL
from qiita_control_plane.reference_handle_walk import LOOKUP_FAILED_LABEL

from .conftest import CONTACT_EMAIL, SESSION_CSRF, client_for, stub_session
from .ticket_fixtures import (
    ACTION,
    action_list,
    logs_body,
    step_row,
    steps_body,
    summary_body,
    ticket_body,
)

_IDX = 81234
_FORM = {"content-type": "application/x-www-form-urlencoded"}


def _ok(body: object) -> ApiAnswer:
    return ApiAnswer(status_code=200, body=body)


def _cli_on() -> dict[str, object]:
    return {
        "ui_language": "",
        "ui_color_scheme": "",
        "ui_density": "",
        "ui_show_cli_commands": True,
    }


def _signed_in(as_viewer, *, cli: bool = False) -> None:
    as_viewer(stub_session(profile=_cli_on() if cli else None))


def _stub_ticket(api_stub, body: dict, *, steps=None, logs=None, actions=(ACTION,)) -> None:
    idx = body["work_ticket_idx"]
    api_stub.answers[("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx))] = _ok(body)
    api_stub.answers[("GET", URL_WORK_TICKET_STEP.format(work_ticket_idx=idx))] = _ok(
        steps_body(idx, steps or [])
    )
    if logs is not None:
        url = URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=logs["step_index"])
        api_stub.answers[("GET", url)] = _ok(logs)
    api_stub.answers[("GET", URL_ACTION_LIST)] = _ok(action_list(*actions))


async def _get(app, path: str, **kwargs):
    async with client_for(app) as client:
        return await client.get(path, **kwargs)


def _main(html: str) -> str:
    return html.split('<main id="main"', 1)[1].split("</main>", 1)[0]


# ---------------------------------------------------------------------------
# Home
# ---------------------------------------------------------------------------


async def test_home_lists_attention_running_and_counts_from_one_summary(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            counts={"failed": 2, "completed": 5, "processing": 1, "cancelled": 1},
            attention=[
                ticket_body(
                    11, state="failed", failure_type="retriable", failure_reason="nfs blip"
                ),
                ticket_body(12, state="completed", follow_on_error="refused: no reference"),
            ],
            running=[ticket_body(13, current_step_index=2, current_step_name="align")],
        )
    )
    response = await _get(main_app, PAGE_HOME)
    main = _main(response.text)
    assert response.status_code == 200
    assert [c["url"] for c in api_stub.calls if c["url"].startswith(URL_WORK_TICKET_PREFIX)] == [
        URL_WORK_TICKET_SUMMARY
    ]
    attention = main.split('id="h-attention"')[1].split('id="h-running"')[0]
    assert f'href="{PAGE_TICKET.format(n=11)}"' in attention
    assert '<pre class="server-text" lang="en">nfs blip</pre>' in attention
    assert '<pre class="server-text" lang="en">refused: no reference</pre>' in attention
    # Each item is the user's own; the dismiss form comes back to Home.
    assert attention.count(f'name="{FIELD_RETURN_TO}" value="{PAGE_HOME}"') == 2
    running = main.split('id="h-running"')[1].split('id="h-counts"')[0]
    assert "Step 3:" in running and ">align<" in running
    counts = main.split('id="h-counts"')[1]
    assert f'href="{PAGE_TICKET_LIST}?state=cancelled"' in counts
    assert "Canceled" in counts and ">cancelled<" not in counts
    assert "state=no_data" not in counts  # a state with no tickets is left out


async def test_home_shows_the_cli_panel_only_with_the_toggle_on(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    off = await _get(main_app, PAGE_HOME)
    _signed_in(as_viewer, cli=True)
    on = await _get(main_app, PAGE_HOME)
    assert 'class="cli"' not in off.text
    panel = on.text.split('class="cli"')[1]
    for command in (
        "qiita ticket summary",
        "qiita ticket list --state failed --failure-type retriable --dismissed no"
        f" --limit {LIST_LIMIT}",
        f"qiita ticket list --follow-on-error --limit {LIST_LIMIT}",
        f"qiita ticket list --active --limit {LIST_LIMIT}",
    ):
        assert command in panel


async def test_home_says_when_a_group_holds_fewer_than_its_total(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(running=[ticket_body(13)], running_total=812, counts={"processing": 812})
    )
    main = _main((await _get(main_app, PAGE_HOME)).text)
    assert "Only the newest 1 of these 812 tickets are listed." in main
    assert '<code translate="no">--action-id</code>' in main


async def test_home_shows_a_failed_summary_read_with_its_status(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = ApiAnswer(
        status_code=503, body={"detail": "database unavailable"}
    )
    response = await _get(main_app, PAGE_HOME)
    assert response.status_code == 503
    assert '<span lang="en">database unavailable</span>' in response.text


async def test_home_names_a_reference_target_by_name_and_version(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            running=[
                ticket_body(21, scope_target={"kind": "reference", "reference_idx": 7}),
                ticket_body(22, scope_target={"kind": "reference", "reference_idx": 8}),
                ticket_body(23, scope_target={"kind": "reference", "reference_idx": 9}),
            ]
        )
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=7))] = _ok(
        {"reference_idx": 7, "name": "silva", "version": "138.1"}
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=8))] = ApiAnswer(
        status_code=404, body={"detail": "not found"}
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=9))] = ApiAnswer(
        status_code=500, body=None
    )
    main = _main((await _get(main_app, PAGE_HOME)).text)
    assert '<code translate="no">silva 138.1</code>' in main
    # The other two answers are labels in the page's words, not code.
    assert '<span class="muted">(no such reference)</span>' in main
    assert '<span class="muted">(could not look up the reference\'s name)</span>' in main
    assert f">{LOOKUP_FAILED_LABEL}</code>" not in main
    assert "reference_idx" not in main


async def test_home_labels_a_missing_reference_in_the_page_language(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            running=[
                ticket_body(21, scope_target={"kind": "reference", "reference_idx": 8}),
                ticket_body(22, scope_target={"kind": "reference", "reference_idx": 9}),
            ]
        )
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=8))] = ApiAnswer(
        status_code=404, body={"detail": "not found"}
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=9))] = ApiAnswer(
        status_code=500, body=None
    )
    main = _main((await _get(main_app, PAGE_HOME, headers={"accept-language": "es-MX"})).text)
    assert "(no such reference)" not in main
    assert "could not look up" not in main
    assert "(no existe esa referencia)" in main
    assert "(no se pudo consultar el nombre de la referencia)" in main


async def test_home_looks_up_a_reference_once_for_both_groups(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    target = {"kind": "reference", "reference_idx": 7}
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            attention=[
                ticket_body(
                    11,
                    state="failed",
                    failure_type="retriable",
                    failure_reason="x",
                    scope_target=target,
                )
            ],
            running=[ticket_body(12, scope_target=target)],
        )
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=7))] = _ok(
        {"reference_idx": 7, "name": "silva", "version": "138.1"}
    )
    main = _main((await _get(main_app, PAGE_HOME)).text)
    assert main.count('<code translate="no">silva 138.1</code>') == 2
    lookups = [c for c in api_stub.calls if c["url"].startswith(f"{URL_REFERENCE_PREFIX}/")]
    assert len(lookups) == 1


async def test_reference_lookups_run_at_most_the_bound_at_once(
    main_app, as_viewer, api_stub, monkeypatch
):
    """A list naming many references looks each up once, at most
    `REFERENCE_LOOKUP_CONCURRENCY` at a time."""
    _signed_in(as_viewer)
    count = 3 * REFERENCE_LOOKUP_CONCURRENCY + 1
    rows = [
        ticket_body(i, scope_target={"kind": "reference", "reference_idx": i})
        for i in range(1, count + 1)
    ]
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(counts={"processing": count})
    )
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": rows, "count": count, "truncated": False}
    )
    in_flight = {"now": 0, "most": 0}

    async def counting(*args, **kwargs):
        in_flight["now"] += 1
        in_flight["most"] = max(in_flight["most"], in_flight["now"])
        try:
            await asyncio.sleep(0.001)
            return await api_stub(*args, **kwargs)
        finally:
            in_flight["now"] -= 1

    monkeypatch.setattr(reference_name, "call_api", counting)
    response = await _get(main_app, PAGE_TICKET_LIST)
    assert response.status_code == 200
    lookups = [c for c in api_stub.calls if c["url"].startswith(f"{URL_REFERENCE_PREFIX}/")]
    assert len(lookups) == count
    # A lookup records no token use: that write would run beside the lookup's reads
    # and outlast its permit (`pages/reference_name.py`).
    assert all(c.get("records_use") is False for c in lookups)
    assert in_flight["most"] == REFERENCE_LOOKUP_CONCURRENCY


async def test_two_pages_at_once_share_the_reference_lookup_bound(
    main_app, as_viewer, api_stub, monkeypatch
):
    """The bound is process-wide: two ticket lists rendered at once run at most
    `REFERENCE_LOOKUP_CONCURRENCY` lookups between them, not that many each."""
    _signed_in(as_viewer)
    count = 3 * REFERENCE_LOOKUP_CONCURRENCY + 1
    rows = [
        ticket_body(i, scope_target={"kind": "reference", "reference_idx": i})
        for i in range(1, count + 1)
    ]
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(counts={"processing": count})
    )
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": rows, "count": count, "truncated": False}
    )
    in_flight = {"now": 0, "most": 0}

    async def counting(*args, **kwargs):
        in_flight["now"] += 1
        in_flight["most"] = max(in_flight["most"], in_flight["now"])
        try:
            await asyncio.sleep(0.001)
            return await api_stub(*args, **kwargs)
        finally:
            in_flight["now"] -= 1

    monkeypatch.setattr(reference_name, "call_api", counting)
    first, second = await asyncio.gather(
        _get(main_app, PAGE_TICKET_LIST), _get(main_app, PAGE_TICKET_LIST)
    )
    assert (first.status_code, second.status_code) == (200, 200)
    lookups = [c for c in api_stub.calls if c["url"].startswith(f"{URL_REFERENCE_PREFIX}/")]
    assert len(lookups) == 2 * count
    assert in_flight["most"] == REFERENCE_LOOKUP_CONCURRENCY


async def test_a_reference_lookup_that_raises_is_the_failed_label(
    main_app, as_viewer, api_stub, monkeypatch
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            running=[ticket_body(21, scope_target={"kind": "reference", "reference_idx": 7})]
        )
    )

    async def raising(request, method, url, **kwargs):
        raise RuntimeError("the in-process call broke")

    monkeypatch.setattr(reference_name, "call_api", raising)
    response = await _get(main_app, PAGE_HOME)
    assert response.status_code == 200
    assert '<span class="muted">(could not look up the reference\'s name)</span>' in _main(
        response.text
    )


@pytest.mark.parametrize(
    "body",
    [{"reference_idx": 7, "name": "silva"}, {"reference_idx": 7, "version": "1"}, {"name": ""}],
)
async def test_a_lookup_answer_that_is_not_a_reference_is_the_failed_label(
    main_app, as_viewer, api_stub, body
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(
            running=[ticket_body(21, scope_target={"kind": "reference", "reference_idx": 7})]
        )
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=7))] = _ok(body)
    main = _main((await _get(main_app, PAGE_HOME)).text)
    assert "could not look up the reference" in main


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        (
            {"state": "failed", "failure_type": "retriable", "failure_reason": "x"},
            AttentionReason.RETRIABLE_FAILURE,
        ),
        ({"state": "completed", "follow_on_error": "refused"}, AttentionReason.FOLLOW_ON_ERROR),
    ],
)
def test_attention_reason_names_the_two_kinds(overrides, reason):
    from qiita_common.models.work_ticket import WorkTicketSummary

    assert attention_reason(WorkTicketSummary.model_validate(ticket_body(**overrides))) is reason


@pytest.mark.parametrize(
    "overrides",
    [
        {"state": "failed", "failure_type": "permanent", "failure_reason": "x"},
        {"state": "completed"},
        {"state": "processing", "follow_on_error": "x"},
    ],
)
def test_attention_reason_raises_on_a_ticket_outside_the_group(overrides):
    from qiita_common.models.work_ticket import WorkTicketSummary

    with pytest.raises(ValueError, match="needs your attention"):
        attention_reason(WorkTicketSummary.model_validate(ticket_body(**overrides)))


def test_attention_reason_names_the_ticket_summary_group_cannot_group():
    from qiita_common.models.work_ticket import WorkTicketSummary

    ticket = WorkTicketSummary.model_validate(ticket_body(81234, state="failed"))
    with pytest.raises(ValueError, match=r"^work_ticket 81234: a failed work ticket has no"):
        attention_reason(ticket)


async def test_home_answers_500_for_an_attention_ticket_outside_the_group(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(attention=[ticket_body(11, state="processing")])
    )
    response = await _get(main_app, PAGE_HOME)
    assert response.status_code == 500


@pytest.mark.parametrize("value", ["%C2%B2", "%D9%A3", "12a", "", "-3"])
async def test_home_ignores_a_dismissed_value_that_is_not_ascii_digits(
    main_app, as_viewer, api_stub, value
):
    _signed_in(as_viewer)
    response = await _get(main_app, f"{PAGE_HOME}?dismissed={value}")
    assert response.status_code == 200
    assert "was dismissed from" not in response.text


# ---------------------------------------------------------------------------
# The ticket list
# ---------------------------------------------------------------------------


async def test_the_list_reads_the_largest_page_and_filters_by_state_with_counts(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(counts={"cancelled": 3, "completed": 4})
    )
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": [ticket_body(31, state="cancelled")], "count": 1, "truncated": False}
    )
    response = await _get(main_app, f"{PAGE_TICKET_LIST}?state=cancelled")
    main = _main(response.text)
    listed = [c for c in api_stub.calls if c["url"] == URL_WORK_TICKET_LIST]
    assert listed[0]["params"] == {"limit": LIST_LIMIT, "state": "cancelled"}
    assert f'href="{PAGE_TICKET_LIST}?state=cancelled" aria-current="true"' in main
    assert re.search(r"All <span class=\"mono\">7</span>", main)
    canceled_badge = (
        '<span class="badge s-cancelled"><span class="icon" aria-hidden="true">⊘</span>'
        "Canceled</span>"
    )
    assert canceled_badge in main
    assert f"qiita ticket list --state cancelled --limit {LIST_LIMIT}" in main


async def test_the_list_says_when_it_was_cut_at_the_page_limit(main_app, as_viewer, api_stub):
    _signed_in(as_viewer, cli=True)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(
        summary_body(counts={"completed": 900, "failed": 3})
    )
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": [ticket_body(31, state="completed")], "count": 1, "truncated": True}
    )
    main = _main((await _get(main_app, PAGE_TICKET_LIST)).text)
    assert "of these 903 tickets are listed" in main
    assert f"qiita ticket list --state completed --limit {LIST_LIMIT}" in main
    assert f"qiita ticket list --state failed --limit {LIST_LIMIT}" in main


async def test_an_unknown_state_filter_is_the_422_page(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    response = await _get(main_app, f"{PAGE_TICKET_LIST}?state=canceled")
    assert response.status_code == 422


_UNREADABLE = "The server answered, but not in a form this page can read."


def _unusable_summaries() -> list[object]:
    """Success bodies Home and the ticket list cannot read as a ticket summary."""
    broken = summary_body(running=[ticket_body(13)])
    del broken["running_now"]["tickets"][0]["state"]
    return [None, {"unexpected": 1}, broken]


@pytest.mark.parametrize("body", _unusable_summaries())
async def test_home_shows_a_summary_body_it_cannot_use_as_a_failed_read(
    main_app, as_viewer, api_stub, caplog, body
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(body)
    response = await _get(main_app, PAGE_HOME)
    assert response.status_code == 502
    main = _main(response.text)
    assert "Your tickets could not be read." in main and _UNREADABLE in main
    if body is not None:
        assert "WorkTicketSummaryResponse" in caplog.text


@pytest.mark.parametrize("which", ["summary", "list"])
async def test_the_ticket_list_shows_a_body_it_cannot_use_as_a_failed_read(
    main_app, as_viewer, api_stub, which
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_SUMMARY)] = _ok(summary_body())
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": [ticket_body(13)], "count": 1, "truncated": False}
    )
    url = URL_WORK_TICKET_SUMMARY if which == "summary" else URL_WORK_TICKET_LIST
    api_stub.answers[("GET", url)] = _ok({"tickets": [{"unexpected": 1}]})
    response = await _get(main_app, PAGE_TICKET_LIST)
    assert response.status_code == 502
    main = _main(response.text)
    assert "Your tickets could not be read." in main and _UNREADABLE in main


# ---------------------------------------------------------------------------
# One ticket
# ---------------------------------------------------------------------------


async def test_an_unreadable_ticket_answers_the_apis_status(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=404, body={"detail": "work_ticket not found"}
    )
    response = await _get(main_app, PAGE_TICKET.format(n=_IDX))
    assert response.status_code == 404
    assert "<h1>Page not found</h1>" in response.text


_TICKET_READS = {
    "401": (ApiAnswer(status_code=401, body={"detail": "SERVER-401-TEXT"}), 401),
    "404": (ApiAnswer(status_code=404, body={"detail": "SERVER-404-TEXT"}), 404),
    "unreadable": (_ok({"work_ticket_idx": _IDX}), 502),
}
_TICKET_READ_PAGE = {
    "401": ("<h1>Sign in to see this page</h1>", '<span lang="en">SERVER-401-TEXT</span>'),
    "404": ("<h1>Page not found</h1>", '<span lang="en">SERVER-404-TEXT</span>'),
    "unreadable": ("<h1>Something went wrong</h1>", None),
}


@pytest.mark.parametrize("read", list(_TICKET_READS))
@pytest.mark.parametrize("page", ["ticket", "rerun-confirmation", "refused-rerun"])
async def test_a_failed_ticket_read_answers_the_apis_status_and_reason(
    main_app, as_viewer, api_stub, read, page
):
    """A ticket read the page cannot show answers as the study pages' reads do
    (`errors.render_api_error_page`): the API's status, or 502 for a body the page
    cannot read, its heading, and the server's reason; after a refused rerun the
    refusal stays above it. A 401 links to sign-in, back to the page asked for, or
    after a refused rerun to the ticket page."""
    _signed_in(as_viewer)
    answer, status = _TICKET_READS[read]
    api_stub.answers[("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX))] = answer
    path = (PAGE_TICKET if page == "ticket" else PAGE_TICKET_RERUN).format(n=_IDX)
    if page == "refused-rerun":
        api_stub.answers[("POST", URL_WORK_TICKET_RUN.format(work_ticket_idx=_IDX))] = ApiAnswer(
            status_code=409, body={"detail": "SERVER-REASON-XYZ"}
        )
        response = await _post(main_app, path)
    else:
        response = await _get(main_app, path)
    assert response.status_code == status
    main = _main(response.text)
    heading, detail = _TICKET_READ_PAGE[read]
    assert heading in main
    if read == "401":
        back = PAGE_TICKET.format(n=_IDX) if page == "refused-rerun" else path
        assert f'<a class="btn btn-primary" href="{URL_AUTH_LOGIN}?next={back}">Sign in</a>' in main
    else:
        assert URL_AUTH_LOGIN not in main
    if detail is None:
        assert "SERVER-" not in main.replace("SERVER-REASON-XYZ", "")
    else:
        assert detail in main
    if page == "refused-rerun":
        refusal = main.split('id="h-refusal"')[1].split("</section>")[0]
        assert "SERVER-REASON-XYZ" in refusal
    else:
        assert 'id="h-refusal"' not in main


async def test_an_unreadable_ticket_shows_the_page_routes_502_page(main_app, as_viewer, api_stub):
    """The ticket page renders the error page for an unreadable ticket itself; with
    no refusal to show, it is the page `routing.PageRoute` answers for one, as the
    rerun confirmation (which leaves the read's failure to the route) shows."""
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX))] = _ok(
        {"work_ticket_idx": _IDX}
    )
    own = await _get(main_app, PAGE_TICKET.format(n=_IDX))
    routed = await _get(main_app, PAGE_TICKET_RERUN.format(n=_IDX))
    assert own.status_code == routed.status_code == 502
    assert _main(own.text) == _main(routed.text)


async def test_steps_are_labeled_from_one_and_commands_keep_the_api_index(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    _stub_ticket(
        api_stub,
        ticket_body(_IDX, state="processing"),
        steps=[
            step_row(0, "hash"),
            step_row(1, "align", state="failed", failure_kind="oom_killed", failure_reason="OOM"),
            step_row(1, "align", attempt=1, state="running"),
        ],
        logs=logs_body(_IDX, 1, "align", attempt=1),
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert "Step 1:" in main and "Step 2:" in main and "Step 0:" not in main
    assert "Attempt 1" in main and "Attempt 2" in main
    assert f"qiita ticket logs {_IDX} --step-index 1" in main
    assert "Log of step 2" in main
    assert '<pre class="log" lang="en" translate="no">warning: &lt;careful&gt;</pre>' in main
    assert "Only the last lines are shown." in main


async def test_a_retriable_failure_is_held_for_a_rerun_without_the_help_address(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    _stub_ticket(
        api_stub,
        ticket_body(
            _IDX,
            state="failed",
            failure_type="retriable",
            failure_stage="submission",
            failure_reason="data plane refused: busy",
        ),
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert "It is held for a rerun, which may clear it." in main
    assert CONTACT_EMAIL not in main.split('id="h-failure"')[1].split("</section>")[0]
    assert '<pre class="server-text" lang="en">data plane refused: busy</pre>' in main
    # A submission-stage failure names no failed step and shows no log tail.
    assert "Log of step" not in main
    assert f'href="{PAGE_TICKET_RERUN.format(n=_IDX)}"' in main
    assert f"qiita ticket run {_IDX}" in main
    assert f"qiita ticket dismiss {_IDX}" in main
    assert f'action="{PAGE_TICKET_DISMISS.format(n=_IDX)}"' in main


@pytest.mark.parametrize(
    ("reason", "kind", "wording", "help_address"),
    [
        (
            "retries_exhausted (3/3); last failure [node_fail]: x",
            "node_fail",
            "Rerun it once the cause is fixed.",
            True,
        ),
        (
            "step OOM-killed at the action memory ceiling (32 GB); memory escalation exhausted,"
            " not retrying. Raise the action memory ceiling or shrink the input. Original: oom",
            "oom_killed",
            "at the most this workflow allows",
            True,
        ),
        ("exit code 2", "exit_nonzero", "Rerunning as is will repeat this failure.", True),
        ("no reads in input", "bad_input", "Rerunning as is will repeat this failure.", False),
    ],
)
async def test_a_permanent_failure_is_worded_by_its_case(
    main_app, as_viewer, api_stub, reason, kind, wording, help_address
):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(
            _IDX,
            state="failed",
            failure_type="permanent",
            failure_stage="step_run",
            failure_step_name="align",
            failure_reason=reason,
        ),
        steps=[step_row(0, "align", state="failed", failure_kind=kind, failure_reason=reason)],
        logs=logs_body(_IDX, 0, "align"),
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    failure = main.split('id="h-failure"')[1].split("</section>")[0]
    assert wording in failure
    assert (f"mailto:{CONTACT_EMAIL}" in failure) is help_address


async def test_waiting_and_follow_on_fields_show_the_servers_text(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(
            _IDX,
            state="completed",
            transient_reason="orchestrator unreachable",
            transient_since="2026-12-26T09:00:00+00:00",
            follow_on_error="follow-on refused: reference missing",
            follow_on_work_ticket_idx=None,
        ),
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    waiting = main.split('id="h-waiting"')[1].split("</section>")[0]
    assert ">Waiting<" in main
    assert 'datetime="2026-12-26T09:00:00+00:00"' in waiting
    assert "This is not a failure." in waiting
    assert '<pre class="server-text" lang="en">orchestrator unreachable</pre>' in waiting
    assert "follow-on refused: reference missing" in main.split('id="h-follow-on"')[1]


async def test_references_in_the_target_and_context_are_named(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(
            _IDX,
            state="completed",
            scope_target={"kind": "reference", "reference_idx": 7},
            action_context={"host_reference_idx": 7, "threads": 4},
        ),
    )
    api_stub.answers[("GET", URL_REFERENCE_BY_IDX.format(reference_idx=7))] = _ok(
        {"reference_idx": 7, "name": "hg38", "version": "p14"}
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert '<code translate="no">hg38 p14</code>' in main
    assert "&#34;host_reference&#34;: {" in main and "&#34;name&#34;: &#34;hg38&#34;" in main
    assert "reference_idx" not in main
    # One lookup for the id the target and the context share.
    lookups = [
        c for c in api_stub.calls if c["url"] == URL_REFERENCE_BY_IDX.format(reference_idx=7)
    ]
    assert len(lookups) == 1


@pytest.mark.parametrize("state", ["failed", "cancelled", "pending"])
async def test_rerun_shows_on_failed_canceled_and_pending(main_app, as_viewer, api_stub, state):
    _signed_in(as_viewer)
    extra = {"failure_type": "permanent", "failure_reason": "x"} if state == "failed" else {}
    _stub_ticket(api_stub, ticket_body(_IDX, state=state, **extra))
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert f'href="{PAGE_TICKET_RERUN.format(n=_IDX)}"' in main


@pytest.mark.parametrize("state", ["processing", "queued", "completed", "no_data"])
async def test_rerun_is_absent_on_other_states(main_app, as_viewer, api_stub, state):
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state=state))
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert PAGE_TICKET_RERUN.format(n=_IDX) not in main
    assert not [c for c in api_stub.calls if c["url"] == URL_ACTION_LIST]


async def test_rerun_is_hidden_with_the_reason_while_a_reap_is_pending(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    _stub_ticket(
        api_stub, ticket_body(_IDX, state="cancelled", reap_pending_since="2026-12-26T09:00:00Z")
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert PAGE_TICKET_RERUN.format(n=_IDX) not in main
    assert "until an operator finishes canceling it" in main
    assert f"qiita ticket run {_IDX}" not in main
    # The reap answers the question, so `GET /action` is not read.
    assert not [c for c in api_stub.calls if c["url"] == URL_ACTION_LIST]


async def test_rerun_is_hidden_when_the_action_version_is_not_available(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="pending"), actions=[(ACTION[0], "older")])
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert PAGE_TICKET_RERUN.format(n=_IDX) not in main
    assert "its workflow version is not available to you" in main


async def test_dismiss_is_not_offered_on_someone_elses_ticket(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(
            _IDX,
            state="failed",
            failure_type="retriable",
            failure_reason="x",
            originator_principal_idx=999,
        ),
    )
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    assert PAGE_TICKET_DISMISS.format(n=_IDX) not in main
    # A wet_lab_admin+ who reads the ticket may rerun it, as `/run` allows.
    assert f'href="{PAGE_TICKET_RERUN.format(n=_IDX)}"' in main


# ---------------------------------------------------------------------------
# The refresh fragment
# ---------------------------------------------------------------------------


async def test_the_fragment_is_the_status_block_alone(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="pending"))
    response = await _get(main_app, PAGE_TICKET_STATUS.format(n=_IDX))
    assert response.status_code == 200
    assert response.text.lstrip().startswith('<div id="ticket-status"')
    assert "<html" not in response.text
    assert 'data-refresh-seconds="60"' in response.text
    slow = int(SLOW_REFRESH_INTERVAL.total_seconds())
    assert f'data-refresh-slow-seconds="{slow}"' in response.text
    assert f'data-page-url="{PAGE_TICKET.format(n=_IDX)}"' in response.text
    assert response.headers["cache-control"] == "private, no-store"


@pytest.mark.parametrize(
    ("state", "started_at", "attribute"),
    [
        ("processing", "now", 'data-refresh-seconds="5"'),
        ("processing", None, 'data-refresh-seconds="60"'),
        ("completed", "now", None),
    ],
)
async def test_the_page_carries_the_refresh_delay_and_drops_it_at_a_terminal_state(
    main_app, as_viewer, api_stub, state, started_at, attribute
):
    from datetime import UTC, datetime

    _signed_in(as_viewer)
    started = datetime.now(UTC).isoformat() if started_at == "now" else None
    _stub_ticket(api_stub, ticket_body(_IDX, state=state, started_at=started))
    response = await _get(main_app, PAGE_TICKET.format(n=_IDX))
    if attribute is None:
        assert "data-refresh-seconds" not in response.text
        assert "ticket_refresh.js" not in response.text
        assert 'id="refresh-pause"' not in response.text
    else:
        assert attribute in response.text
        assert f'data-refresh-header="{REFRESH_HEADER}"' in response.text
        assert 'id="refresh-pause"' in response.text


async def test_the_stop_notice_links_to_the_ticket_page(main_app, as_viewer, api_stub):
    """The notice the refresh shows when the ticket can no longer be read opens the
    ticket's own address; a reload could send the form that rendered the page."""
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="processing"))
    main = _main((await _get(main_app, PAGE_TICKET.format(n=_IDX))).text)
    notice = re.search(r'<span id="refresh-stopped"[^>]*>(.*?)</span>', main, re.S)
    assert notice is not None and " hidden>" in notice.group(0)
    assert f'<a href="{PAGE_TICKET.format(n=_IDX)}">Open the ticket page</a>' in notice.group(1)
    assert "reload" not in notice.group(1).lower()


async def test_the_fragment_sends_no_profile_fill_and_the_page_does(main_app, as_viewer, api_stub):
    viewer = stub_session(profile={MERGE_STAMP_FIELD: None, "ui_language": ""})
    as_viewer(viewer)
    api_stub.answers[("PATCH", URL_USER_ME)] = _ok(
        {**viewer.profile, MERGE_STAMP_FIELD: "2026-12-26T10:00:00+00:00"}
    )
    _stub_ticket(api_stub, ticket_body(_IDX, state="processing"))
    await _get(main_app, PAGE_TICKET_STATUS.format(n=_IDX))
    fragment_patches = [c for c in api_stub.calls if c["method"] == "PATCH"]
    await _get(main_app, PAGE_TICKET.format(n=_IDX))
    page_patches = [c for c in api_stub.calls if c["method"] == "PATCH"]
    assert fragment_patches == []
    assert [c["url"] for c in page_patches] == [URL_USER_ME]


def test_the_refresh_script_sends_the_refresh_header_and_follows_no_redirect():
    script = (STATIC_DIR / "pages" / "ticket_refresh.js").read_text()
    assert 'script.getAttribute("data-refresh-header")' in script
    assert 'headers[refreshHeader] = "1";' in script
    assert "headers: headers," in script
    assert 'redirect: "manual"' in script
    # A redirect opens the ticket page's address; a reload could send a form again.
    assert 'window.location.assign(block.getAttribute("data-page-url"))' in script
    assert "location.reload" not in script
    # The delays come from the server, on the block; none is written in the script.
    assert '"data-refresh-seconds"' in script and '"data-refresh-slow-seconds"' in script
    assert not re.search(r"\b(5000|60000)\b", script)


@pytest.mark.parametrize("path", [PAGE_TICKET, PAGE_TICKET_STATUS, PAGE_TICKET_RERUN])
async def test_a_ticket_body_the_page_cannot_use_is_the_502_page(
    main_app, as_viewer, api_stub, path
):
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="failed"))
    broken = ticket_body(_IDX)
    del broken["scope_target"]
    api_stub.answers[("GET", URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX))] = _ok(broken)
    response = await _get(main_app, path.format(n=_IDX))
    assert response.status_code == 502
    assert "<h1>Something went wrong</h1>" in response.text


@pytest.mark.parametrize("path", [PAGE_TICKET, PAGE_TICKET_STATUS])
async def test_a_steps_or_log_body_the_page_cannot_use_fails_only_its_section(
    main_app, as_viewer, api_stub, path
):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(_IDX, state="processing"),
        steps=[step_row(0, "align", state="running")],
        logs=logs_body(_IDX, 0, "align"),
    )
    logs_url = URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=_IDX, step_index=0)
    api_stub.answers[("GET", logs_url)] = _ok({"stdout": "secret"})
    response = await _get(main_app, path.format(n=_IDX))
    assert response.status_code == 200, response.text
    assert "The log could not be read." in response.text and _UNREADABLE in response.text
    assert "The steps could not be read." not in response.text

    api_stub.answers[("GET", URL_WORK_TICKET_STEP.format(work_ticket_idx=_IDX))] = _ok(
        {"work_ticket_idx": _IDX, "steps": [{"unexpected": 1}]}
    )
    response = await _get(main_app, path.format(n=_IDX))
    assert response.status_code == 200, response.text
    assert "The steps could not be read." in response.text and _UNREADABLE in response.text


async def test_an_action_list_body_the_page_cannot_use_leaves_rerun_shown(
    main_app, as_viewer, api_stub
):
    """As a failed read does: `/run` answers exactly."""
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="cancelled"))
    api_stub.answers[("GET", URL_ACTION_LIST)] = _ok({"actions": [{"unexpected": 1}]})
    response = await _get(main_app, PAGE_TICKET.format(n=_IDX))
    assert response.status_code == 200, response.text
    assert f'href="{PAGE_TICKET_RERUN.format(n=_IDX)}"' in _main(response.text)


# ---------------------------------------------------------------------------
# Rerun and dismiss
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("state", "phrase"),
    [
        ("failed", "logs of every failed attempt will no longer be shown"),
        ("cancelled", "undoes that cancel"),
        ("pending", "without waiting for its turn"),
    ],
)
async def test_the_confirmation_says_what_a_rerun_does_for_the_state(
    main_app, as_viewer, api_stub, state, phrase
):
    _signed_in(as_viewer)
    extra = {"failure_type": "retriable", "failure_reason": "x"} if state == "failed" else {}
    _stub_ticket(api_stub, ticket_body(_IDX, state=state, **extra))
    main = _main((await _get(main_app, PAGE_TICKET_RERUN.format(n=_IDX))).text)
    assert phrase in main
    assert f'<form method="post" action="{PAGE_TICKET_RERUN.format(n=_IDX)}">' in main
    assert f'name="{CSRF_FORM_FIELD}" value="{SESSION_CSRF}"' in main


async def test_the_confirmation_shows_no_form_while_a_reap_is_pending(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub, ticket_body(_IDX, state="cancelled", reap_pending_since="2026-12-26T09:00:00Z")
    )
    main = _main((await _get(main_app, PAGE_TICKET_RERUN.format(n=_IDX))).text)
    assert "<form" not in main
    assert "until an operator finishes canceling it" in main


async def _post(app, path: str, data: dict[str, str] | None = None):
    async with client_for(app) as client:
        return await client.post(
            path, data={CSRF_FORM_FIELD: SESSION_CSRF, **(data or {})}, headers=_FORM
        )


async def test_a_rerun_goes_back_to_the_ticket(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("POST", URL_WORK_TICKET_RUN.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=202, body={"work_ticket_idx": _IDX, "state": "pending"}
    )
    response = await _post(main_app, PAGE_TICKET_RERUN.format(n=_IDX))
    assert response.status_code == 303
    assert response.headers["location"] == f"{PAGE_TICKET.format(n=_IDX)}?notice=rerun"
    _stub_ticket(api_stub, ticket_body(_IDX, state="pending"))
    page = await _get(main_app, response.headers["location"])
    assert "The rerun was started." in page.text


@pytest.mark.parametrize(
    ("status", "detail", "message", "server_parts"),
    [
        (
            409,
            {"reason": "reap_pending", "detail": "reap of job 77 failed: timeout"},
            "until an operator finishes canceling it",
            ["reap_pending", "reap of job 77 failed: timeout"],
        ),
        (
            409,
            "action 'read-mask'/'2026.1' no longer enabled — cannot redrive",
            "The server refused to rerun this ticket.",
            ["no longer enabled"],
        ),
        (
            403,
            {"reason": "missing required action scopes", "missing_scopes": ["mask:write"]},
            "does not carry every permission",
            ["mask:write"],
        ),
        (
            422,
            {"reason": "submit gate refused", "refused": {"pool": "retired"}},
            "stored request no longer passes",
            ["submit gate refused", "&#34;pool&#34;: &#34;retired&#34;"],
        ),
    ],
)
async def test_a_refused_rerun_shows_the_catalog_message_and_the_servers_reason(
    main_app, as_viewer, api_stub, status, detail, message, server_parts
):
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="cancelled"))
    api_stub.answers[("POST", URL_WORK_TICKET_RUN.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=status, body={"detail": detail}
    )
    response = await _post(main_app, PAGE_TICKET_RERUN.format(n=_IDX))
    assert response.status_code == status
    refusal = _main(response.text).split('id="h-refusal"')[1].split("</section>")[0]
    assert message in refusal
    server = refusal.split('<pre class="server-text" lang="en">')[1].split("</pre>")[0]
    for part in server_parts:
        assert part in server


async def test_a_refusal_is_outside_the_block_the_refresh_replaces(main_app, as_viewer, api_stub):
    """The refresh replaces only the block's parts, so a refusal rendered outside
    the block stays on the page after a read."""
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="pending"))
    api_stub.answers[("POST", URL_WORK_TICKET_RUN.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=409, body={"detail": "SERVER-REASON-XYZ"}
    )
    response = await _post(main_app, PAGE_TICKET_RERUN.format(n=_IDX))
    main = _main(response.text)
    assert "ticket_refresh.js" in response.text
    block = main[main.index('<div id="ticket-status"') :]
    assert 'id="h-refusal"' in main and 'id="h-refusal"' not in block
    assert "SERVER-REASON-XYZ" in main and "SERVER-REASON-XYZ" not in block


@pytest.mark.parametrize(
    ("post_path", "post_url", "message"),
    [
        (PAGE_TICKET_RERUN, URL_WORK_TICKET_RUN, "The server refused to rerun this ticket."),
        (
            PAGE_TICKET_DISMISS,
            URL_WORK_TICKET_DISMISS,
            "cannot be dismissed in its current state",
        ),
    ],
    ids=["rerun", "dismiss"],
)
@pytest.mark.parametrize("read", ["unreadable", "failed"])
async def test_a_refusal_whose_ticket_cannot_be_read_again_stays_on_the_error_page(
    main_app, as_viewer, api_stub, post_path, post_url, message, read
):
    """The refused POST is answered once; the ticket read after it fails, and the
    error page shows the refusal above its explanation."""
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX, state="failed"))
    ticket_url = URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX)
    if read == "unreadable":
        broken = ticket_body(_IDX)
        del broken["scope_target"]
        api_stub.answers[("GET", ticket_url)] = _ok(broken)
    else:
        api_stub.answers[("GET", ticket_url)] = ApiAnswer(status_code=500, body=None)
    api_stub.answers[("POST", post_url.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=409, body={"detail": "SERVER-REASON-XYZ"}
    )
    response = await _post(main_app, post_path.format(n=_IDX))
    assert response.status_code == (502 if read == "unreadable" else 500)
    main = _main(response.text)
    assert "<h1>Something went wrong</h1>" in main
    refusal = main.split('id="h-refusal"')[1].split("</section>")[0]
    assert message in refusal and "SERVER-REASON-XYZ" in refusal
    assert main.index('id="h-refusal"') < main.index("Go to the home page")
    assert [c["method"] for c in api_stub.calls if c["method"] != "GET"] == ["POST"]


async def test_a_dismissal_from_home_goes_back_to_home(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("POST", URL_WORK_TICKET_DISMISS.format(work_ticket_idx=_IDX))] = _ok(
        {
            "work_ticket_idx": _IDX,
            "dismissed_state": "failed",
            "dismissed_at": "2026-12-26T10:00:00Z",
        }
    )
    response = await _post(
        main_app, PAGE_TICKET_DISMISS.format(n=_IDX), {FIELD_RETURN_TO: PAGE_HOME}
    )
    assert (response.status_code, response.headers["location"]) == (
        303,
        f"{PAGE_HOME}?dismissed={_IDX}",
    )
    home = await _get(main_app, response.headers["location"])
    assert "The ticket was dismissed from" in home.text
    # The number in the address is not checked against the user's tickets, so the
    # notice does not repeat it.
    assert f"Ticket {_IDX} was dismissed" not in home.text


async def test_a_dismissal_from_the_ticket_goes_back_to_it(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("POST", URL_WORK_TICKET_DISMISS.format(work_ticket_idx=_IDX))] = _ok(
        {
            "work_ticket_idx": _IDX,
            "dismissed_state": "failed",
            "dismissed_at": "2026-12-26T10:00:00Z",
        }
    )
    response = await _post(main_app, PAGE_TICKET_DISMISS.format(n=_IDX))
    assert response.headers["location"] == f"{PAGE_TICKET.format(n=_IDX)}?notice=dismissed"


async def test_a_refused_dismissal_shows_why_and_the_ticket_keeps_its_error(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_ticket(
        api_stub,
        ticket_body(_IDX, state="failed", failure_type="permanent", failure_reason="exit code 2"),
    )
    api_stub.answers[("POST", URL_WORK_TICKET_DISMISS.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=409, body={"detail": {"reason": "not dismissable", "current_state": "failed"}}
    )
    response = await _post(main_app, PAGE_TICKET_DISMISS.format(n=_IDX))
    assert response.status_code == 409
    main = _main(response.text)
    assert "cannot be dismissed in its current state" in main
    assert "exit code 2" in main


async def test_a_dismissal_with_more_fields_than_the_form_sends_is_refused(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    response = await _post(
        main_app, PAGE_TICKET_DISMISS.format(n=_IDX), {FIELD_RETURN_TO: PAGE_HOME, "extra": "1"}
    )
    assert response.status_code == 400
    assert not [c for c in api_stub.calls if c["method"] == "POST"]


async def test_a_rerun_post_without_the_csrf_value_is_refused(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    async with client_for(main_app) as client:
        response = await client.post(PAGE_TICKET_RERUN.format(n=_IDX), data={}, headers=_FORM)
    assert response.status_code == 403
    assert not [c for c in api_stub.calls if c["method"] == "POST"]
    # Refused before the route runs, so no page names the form's page: the header's
    # forms go on to the home page, not to the path the post was sent to.
    assert _return_fields(response.text) == {PAGE_HOME}


def _return_fields(html: str) -> set[str]:
    """The values of the page's `return_to` fields (the header's language switch and
    the idle warning's form)."""
    return set(re.findall(rf'name="{FIELD_RETURN_TO}" value="([^"]*)"', html))


def _sign_in_next(html: str) -> str:
    """The return path of the error page's sign-in link."""
    login = re.escape(URL_AUTH_LOGIN)
    found = re.search(rf'<a class="btn btn-primary" href="{login}\?next=([^"]+)">Sign in</a>', html)
    assert found is not None
    return found.group(1)


@pytest.mark.parametrize("post_path", [PAGE_TICKET_RERUN, PAGE_TICKET_DISMISS])
async def test_a_401_after_a_ticket_post_returns_to_the_ticket_page(
    main_app, as_viewer, api_stub, post_path
):
    """The page answering a refused rerun or dismiss whose ticket read answers 401
    links to sign-in, and its header forms return, to the ticket page, which a GET
    reaches; the post's own path does not answer a GET with that page."""
    _signed_in(as_viewer)
    ticket_url = URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=_IDX)
    api_stub.answers[("GET", ticket_url)] = ApiAnswer(status_code=401, body={"detail": "x"})
    for url in (URL_WORK_TICKET_RUN, URL_WORK_TICKET_DISMISS):
        api_stub.answers[("POST", url.format(work_ticket_idx=_IDX))] = ApiAnswer(
            status_code=401, body={"detail": "x"}
        )
    response = await _post(main_app, post_path.format(n=_IDX))
    assert response.status_code == 401
    back = _sign_in_next(response.text)
    assert back == PAGE_TICKET.format(n=_IDX)
    assert _return_fields(response.text) == {back}
    _stub_ticket(api_stub, ticket_body(_IDX))
    again = await _get(main_app, back, follow_redirects=False)
    assert again.status_code == 200


async def test_a_refused_dismiss_page_returns_its_header_forms_to_the_ticket(
    main_app, as_viewer, api_stub
):
    """The ticket page shown for a refused dismiss is the ticket's page: the header's
    forms return to it, not to the dismiss path."""
    _signed_in(as_viewer)
    _stub_ticket(api_stub, ticket_body(_IDX))
    api_stub.answers[("POST", URL_WORK_TICKET_DISMISS.format(work_ticket_idx=_IDX))] = ApiAnswer(
        status_code=409, body={"detail": "SERVER-REASON"}
    )
    response = await _post(main_app, PAGE_TICKET_DISMISS.format(n=_IDX))
    assert response.status_code == 409
    assert _return_fields(response.text) == {PAGE_TICKET.format(n=_IDX)}

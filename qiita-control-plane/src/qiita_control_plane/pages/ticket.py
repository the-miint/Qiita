"""The ticket pages, each reading the API in process as the signed-in user:

  - `GET /ticket`: the user's tickets (`GET /work-ticket` with the largest `limit`
    it accepts, `ticket_view.LIST_LIMIT`), with a state filter whose counts come from
    `GET /work-ticket/summary`. The counts and the rows are two reads, so they can
    differ by what changed between them.
  - `GET /ticket/{n}`: one ticket (`GET /work-ticket/{n}`), its step attempts
    (`GET /work-ticket/{n}/step`) and a log tail (`GET .../step/{i}/logs`), with the
    rerun and dismiss buttons where they apply (`ticket_view`). A ticket the API
    does not show the user answers the API's status as an error page.
  - `GET /ticket/{n}/status`: the status-and-steps block of the ticket page alone, a
    fragment that `static/pages/ticket_refresh.js` reads while the ticket is not in a
    terminal state. It sends no profile fill (`routing.page_fragment`); the script
    sends the refresh header, so the read does not count as the user's activity.
  - `GET /ticket/{n}/rerun` asks to confirm a rerun, saying what it discards for the
    ticket's state; `POST` the same path reruns it (`POST /work-ticket/{n}/run`).
  - `POST /ticket/{n}/dismiss` takes the ticket off "needs your attention"
    (`POST /work-ticket/{n}/dismiss`); the ticket page still shows its error.

A refused rerun or dismissal renders the ticket page with the refusal
(`ticket_view.rerun_refusal`, `dismiss_refusal`) and the API's status, outside the
block the refresh replaces, so the refusal stays until the user leaves the page.
Each POST passes the pages' CSRF check (`pages.csrf`) before its handler runs.

The ticket's state comes from the ticket read; the steps and the log tail are
separate reads, so on a refresh they can lag the state by one refresh, and the page
derives nothing from their agreement.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, assert_never

from fastapi import Query
from markupsafe import Markup
from pydantic import TypeAdapter
from qiita_common.api_paths import (
    URL_ACTION_LIST,
    URL_WORK_TICKET_BY_IDX,
    URL_WORK_TICKET_DISMISS,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_RUN,
    URL_WORK_TICKET_STEP,
    URL_WORK_TICKET_STEP_LOGS,
    URL_WORK_TICKET_SUMMARY,
)
from qiita_common.models import WorkTicketState
from qiita_common.models.action import ActionListResponse
from qiita_common.models.work_ticket import (
    StepProgressState,
    WorkTicket,
    WorkTicketListResponse,
    WorkTicketStep,
    WorkTicketStepListResponse,
    WorkTicketStepLogs,
    WorkTicketSummaryResponse,
)
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_TICKET,
    PAGE_TICKET_DISMISS,
    PAGE_TICKET_LIST,
    PAGE_TICKET_RERUN,
    PAGE_TICKET_STATUS,
)
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from .access import PageAccess
from .api_client import ApiAnswer, UnreadableAnswer, call_api, read_body
from .badge import Badge
from .errors import render_api_error_page
from .formatting import template_helpers
from .forms import is_form, read_page_form
from .i18n import page_text
from .names import DISMISSED_QUERY, FIELD_RETURN_TO, NOTICE_QUERY
from .reference_name import with_reference_names
from .refusal import Refusal
from .rendering import render_page, render_read_error, set_form_page
from .return_path import safe_return_path
from .routing import page_fragment, page_router
from .session import cached_viewer
from .ticket_data import ticket_href, ticket_rows
from .ticket_view import (
    LIST_LIMIT,
    SLOW_REFRESH_INTERVAL,
    FailureGuidance,
    RerunOffer,
    context_json,
    dismiss_offered,
    dismiss_refusal,
    failure_case,
    failure_guidance,
    failure_type_label,
    is_terminal,
    refresh_delay_seconds,
    rerun_applicable,
    rerun_block_text,
    rerun_confirmation_text,
    rerun_not_applicable_text,
    rerun_offer,
    rerun_refusal,
    state_badge,
    state_label,
    step_state_badge,
    target_parts,
    ticket_commands,
    ticket_list_command,
    ticket_run_command,
)

router = page_router(PageAccess.SIGNED_IN)

# The dismiss form sends its CSRF value and, from Home, the page to return to.
_MAX_DISMISS_FIELDS = 2

_TICKET = TypeAdapter(WorkTicket)
_TICKET_LIST = TypeAdapter(WorkTicketListResponse)
_SUMMARY = TypeAdapter(WorkTicketSummaryResponse)
_STEP_LIST = TypeAdapter(WorkTicketStepListResponse)
_STEP_LOGS = TypeAdapter(WorkTicketStepLogs)
_ACTION_LIST = TypeAdapter(ActionListResponse)

_log = logging.getLogger(__name__)


class TicketNotice(StrEnum):
    """The `notice` query a POST's redirect opens the ticket page with."""

    RERUN = "rerun"
    DISMISSED = "dismissed"


def _notice_text(notice: TicketNotice | None) -> Markup | None:
    match notice:
        case None:
            return None
        case TicketNotice.RERUN:
            return page_text("The rerun was started.")
        case TicketNotice.DISMISSED:
            return page_text('This ticket was dismissed from "Needs your attention".')
    assert_never(notice)


def _token(request: Request) -> str | None:
    return cached_viewer(request).api_token


async def _get(request: Request, url: str, params: dict[str, Any] | None = None) -> ApiAnswer:
    return await call_api(request, "GET", url, token=_token(request), params=params)


# ---------- the list ----------


@router.get(PAGE_TICKET_LIST, response_class=HTMLResponse)
async def ticket_list(
    request: Request, state: WorkTicketState | None = Query(default=None)
) -> Response:
    summary_answer = await _get(request, URL_WORK_TICKET_SUMMARY)
    params: dict[str, Any] = {"limit": LIST_LIMIT}
    if state is not None:
        params["state"] = state.value
    list_answer = await _get(request, URL_WORK_TICKET_LIST, params)
    context: dict[str, object] = {
        **template_helpers(),
        "nav_current": PAGE_TICKET_LIST,
        "show_cli": cached_viewer(request).shows_cli_commands,
        "command": ticket_list_command(state),
        "selected_state": state,
        "list_limit": LIST_LIMIT,
    }
    for answer in (summary_answer, list_answer):
        if not answer.ok:
            return await render_read_error(request, "ticket_list.html", context, answer)
    try:
        summary = read_body(summary_answer, _SUMMARY)
        listing = read_body(list_answer, _TICKET_LIST)
    except UnreadableAnswer:
        _log.exception("the ticket list page's reads")
        # Both answers are successes here, so either gives the unreadable-body message.
        return await render_read_error(request, "ticket_list.html", context, summary_answer)
    counts = summary.counts_by_state
    total = sum(counts.values())
    shown_total = counts.get(state, 0) if state is not None else total
    return await render_page(
        request,
        "ticket_list.html",
        {
            **context,
            "read_error": None,
            "rows": await ticket_rows(request, listing.tickets),
            "truncated": listing.truncated,
            "shown_total": shown_total,
            "all_count": total,
            "filters": [
                (s, state_badge(s), counts.get(s, 0), f"{PAGE_TICKET_LIST}?state={s.value}")
                for s in WorkTicketState
            ],
            "narrowing_commands": (
                [ticket_list_command(s) for s in WorkTicketState if counts.get(s, 0)]
                if listing.truncated and state is None
                else []
            ),
        },
    )


# ---------- one ticket ----------


@dataclass(frozen=True)
class AttemptView:
    step: WorkTicketStep
    badge: Badge


@dataclass(frozen=True)
class StepView:
    # The API's 0-based index, for commands; `number` is the label's 1-based one.
    index: int
    number: int
    name: str
    badge: Badge
    attempts: list[AttemptView]


@dataclass(frozen=True)
class LogTail:
    step: StepView
    logs: WorkTicketStepLogs | None
    error: Markup | None


@dataclass(frozen=True)
class FailureView:
    guidance: FailureGuidance
    type_label: Markup
    stage: str | None
    step_name: str | None
    reason: str | None


def _steps(rows: list[WorkTicketStep]) -> list[StepView]:
    by_index: dict[int, list[WorkTicketStep]] = {}
    for row in rows:
        by_index.setdefault(row.step_index, []).append(row)
    views = []
    for index in sorted(by_index):
        attempts = sorted(by_index[index], key=lambda row: row.attempt)
        latest = attempts[-1]
        views.append(
            StepView(
                index=index,
                number=index + 1,
                name=latest.step_name,
                badge=step_state_badge(latest.state),
                attempts=[AttemptView(step=a, badge=step_state_badge(a.state)) for a in attempts],
            )
        )
    return views


def _log_step(ticket: WorkTicket, steps: list[StepView]) -> StepView | None:
    """The step whose log tail the page shows: on a FAILED ticket the failed step
    (none for a failure outside a step, the submission stage), otherwise the last
    step reached."""
    if ticket.state is WorkTicketState.FAILED:
        if ticket.failure_step_name is None:
            return None
        named = [step for step in steps if step.name == ticket.failure_step_name]
        return named[-1] if named else None
    return steps[-1] if steps else None


def _failed_kind(log_step: StepView | None) -> str | None:
    if log_step is None:
        return None
    failed = [a.step for a in log_step.attempts if a.step.state is StepProgressState.FAILED]
    return failed[-1].failure_kind if failed else None


def _announcement(ticket: WorkTicket, steps: list[StepView]) -> tuple[str, Markup]:
    """What the refresh compares between two reads, and what it announces when that
    changed."""
    latest = steps[-1] if steps else None
    signature = "|".join(
        (
            ticket.state.value,
            str(latest.index) if latest else "-",
            latest.attempts[-1].step.state.value if latest else "-",
            str(len(latest.attempts)) if latest else "-",
        )
    )
    if latest is None:
        text = page_text(
            "Ticket %(n)s: %(state)s.", n=ticket.work_ticket_idx, state=state_label(ticket.state)
        )
    else:
        text = page_text(
            "Ticket %(n)s: %(state)s. Step %(step)s: %(step_state)s.",
            n=ticket.work_ticket_idx,
            state=state_label(ticket.state),
            step=latest.number,
            step_state=latest.badge.label,
        )
    return signature, text


@dataclass(frozen=True)
class TicketPage:
    """Everything the ticket page and its status fragment render."""

    context: dict[str, object]


async def _ticket_page(
    request: Request, n: int, *, refusal: Refusal | None = None
) -> TicketPage | Response:
    """The ticket page's context, or the error page for a ticket the API does not
    show the user or answers in a form the page cannot read
    (`errors.render_api_error_page`). `refusal` is the refused rerun or dismiss this
    page follows: an error page shows it above its explanation, so it is not lost
    with the ticket."""
    viewer = cached_viewer(request)
    if viewer.session is None:
        raise RuntimeError("the ticket pages need a signed-in session (pages.access)")
    ticket_answer = await _get(request, URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=n))
    if not ticket_answer.ok:
        return await render_api_error_page(request, ticket_answer, refusal=refusal)
    try:
        ticket = read_body(ticket_answer, _TICKET)
    except UnreadableAnswer:
        _log.exception("ticket %s: an API answer the page cannot read", n)
        return await render_api_error_page(request, ticket_answer, refusal=refusal)
    named = await with_reference_names(
        request,
        viewer.api_token,
        {
            "scope_target": ticket.scope_target.model_dump(mode="json"),
            "action_context": ticket.action_context,
            "on_success": (
                ticket.on_success.model_dump(mode="json") if ticket.on_success is not None else None
            ),
        },
    )
    target_kind, target = target_parts(named["scope_target"])

    steps_answer = await _get(request, URL_WORK_TICKET_STEP.format(work_ticket_idx=n))
    steps: list[StepView] = []
    steps_error = None
    if steps_answer.ok:
        try:
            steps = _steps(read_body(steps_answer, _STEP_LIST).steps)
        except UnreadableAnswer:
            _log.exception("the steps of ticket %s", n)
            steps_error = steps_answer.error_message()
    else:
        steps_error = steps_answer.error_message()

    log_step = _log_step(ticket, steps)
    log_tail = None
    if log_step is not None:
        logs_answer = await _get(
            request, URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=n, step_index=log_step.index)
        )
        logs = None
        if logs_answer.ok:
            try:
                logs = read_body(logs_answer, _STEP_LOGS)
            except UnreadableAnswer:
                _log.exception("the logs of ticket %s step %s", n, log_step.index)
        log_tail = LogTail(
            step=log_step,
            logs=logs,
            error=logs_answer.error_message() if logs is None else None,
        )

    offer = await _rerun_offer(request, ticket)
    case = failure_case(ticket)
    failure = (
        FailureView(
            guidance=failure_guidance(case, _failed_kind(log_step)),
            type_label=failure_type_label(ticket.failure_type)
            if ticket.failure_type is not None
            else Markup(""),
            stage=ticket.failure_stage.value if ticket.failure_stage is not None else None,
            step_name=ticket.failure_step_name,
            reason=ticket.failure_reason,
        )
        if case is not None
        else None
    )
    dismiss = dismiss_offered(ticket, viewer.session.principal_idx)
    now = datetime.now(UTC)
    signature, announce = _announcement(ticket, steps)
    return TicketPage(
        context={
            **template_helpers(),
            "nav_current": PAGE_TICKET_LIST,
            "show_cli": viewer.shows_cli_commands,
            "ticket": ticket,
            "badge": state_badge(ticket.state),
            "target_kind": target_kind,
            "target": target,
            "action_context": context_json(named["action_context"]),
            "on_success": (
                context_json(named["on_success"]) if named["on_success"] is not None else None
            ),
            "follow_on_href": (
                ticket_href(ticket.follow_on_work_ticket_idx)
                if ticket.follow_on_work_ticket_idx is not None
                else None
            ),
            "steps": steps,
            "steps_error": steps_error,
            "log_tail": log_tail,
            "failure": failure,
            "offer": offer,
            "rerun_block": rerun_block_text(offer.blocked) if offer.blocked else None,
            "rerun_href": PAGE_TICKET_RERUN.format(n=n),
            "dismiss": dismiss,
            "dismiss_path": PAGE_TICKET_DISMISS.format(n=n),
            "field_return_to": FIELD_RETURN_TO,
            "status_url": PAGE_TICKET_STATUS.format(n=n),
            "page_url": PAGE_TICKET.format(n=n),
            "refresh_seconds": refresh_delay_seconds(ticket, now),
            "slow_refresh_seconds": int(SLOW_REFRESH_INTERVAL.total_seconds()),
            "terminal": is_terminal(ticket.state),
            "read_at": now,
            "signature": signature,
            "announce": announce,
            "commands": ticket_commands(
                n,
                log_step_index=log_step.index if log_tail is not None else None,
                rerun=offer.shown,
                dismiss=dismiss,
            ),
            "refusal": None,
        }
    )


async def _rerun_offer(request: Request, ticket: WorkTicket) -> RerunOffer:
    """`ticket_view.rerun_offer`, reading `GET /action` only when the state is one
    `/run` accepts. A failed read leaves the button shown: `/run` answers exactly."""
    if not rerun_applicable(ticket) or ticket.reap_pending_since is not None:
        return rerun_offer(ticket, None)
    answer = await _get(request, URL_ACTION_LIST)
    if not answer.ok:
        return rerun_offer(ticket, None)
    try:
        actions = read_body(answer, _ACTION_LIST).actions
    except UnreadableAnswer:
        _log.exception("the action list for ticket %s's rerun offer", ticket.work_ticket_idx)
        return rerun_offer(ticket, None)
    return rerun_offer(
        ticket, frozenset((action.action_id, action.action_version) for action in actions)
    )


@router.get(PAGE_TICKET, response_class=HTMLResponse)
async def ticket_page(
    request: Request, n: int, notice: TicketNotice | None = Query(default=None, alias=NOTICE_QUERY)
) -> Response:
    page = await _ticket_page(request, n)
    if isinstance(page, Response):
        return page
    return await render_page(
        request, "ticket.html", {**page.context, "live_message": _notice_text(notice)}
    )


@router.get(PAGE_TICKET_STATUS, response_class=HTMLResponse)
@page_fragment
async def ticket_status(request: Request, n: int) -> Response:
    page = await _ticket_page(request, n)
    if isinstance(page, Response):
        return page
    return await render_page(request, "ticket_status.html", page.context)


async def _refused(request: Request, n: int, refusal: Refusal, status_code: int) -> Response:
    page = await _ticket_page(request, n, refusal=refusal)
    if isinstance(page, Response):
        return page
    return await render_page(
        request, "ticket.html", {**page.context, "refusal": refusal}, status_code=status_code
    )


# ---------- rerun ----------


@router.get(PAGE_TICKET_RERUN, response_class=HTMLResponse)
async def rerun_confirmation(request: Request, n: int) -> Response:
    ticket_answer = await _get(request, URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=n))
    if not ticket_answer.ok:
        return await render_api_error_page(request, ticket_answer)
    ticket = read_body(ticket_answer, _TICKET)
    offer = await _rerun_offer(request, ticket)
    return await render_page(
        request,
        "ticket_rerun.html",
        {
            "nav_current": PAGE_TICKET_LIST,
            "show_cli": cached_viewer(request).shows_cli_commands,
            "ticket": ticket,
            "badge": state_badge(ticket.state),
            "ticket_href": ticket_href(n),
            "offer": offer,
            "rerun_block": rerun_block_text(offer.blocked) if offer.blocked else None,
            "confirmation": rerun_confirmation_text(ticket) if offer.shown else [],
            "not_applicable": rerun_not_applicable_text(),
            "rerun_path": PAGE_TICKET_RERUN.format(n=n),
            "command": ticket_run_command(n),
        },
    )


@router.post(PAGE_TICKET_RERUN)
async def rerun(request: Request, n: int) -> Response:
    set_form_page(request, PAGE_TICKET.format(n=n))
    answer = await call_api(
        request, "POST", URL_WORK_TICKET_RUN.format(work_ticket_idx=n), token=_token(request)
    )
    if answer.ok:
        return RedirectResponse(
            f"{PAGE_TICKET.format(n=n)}?{NOTICE_QUERY}={TicketNotice.RERUN.value}", status_code=303
        )
    return await _refused(request, n, rerun_refusal(answer), answer.status_code)


# ---------- dismiss ----------


@router.post(PAGE_TICKET_DISMISS)
async def dismiss(request: Request, n: int) -> Response:
    set_form_page(request, PAGE_TICKET.format(n=n))
    return_path = None
    if is_form(request.headers):
        form = await read_page_form(request, max_fields=_MAX_DISMISS_FIELDS)
        return_path = safe_return_path(form.get(FIELD_RETURN_TO))
    answer = await call_api(
        request, "POST", URL_WORK_TICKET_DISMISS.format(work_ticket_idx=n), token=_token(request)
    )
    if not answer.ok:
        return await _refused(request, n, dismiss_refusal(answer), answer.status_code)
    if return_path == PAGE_HOME:
        return RedirectResponse(f"{PAGE_HOME}?{DISMISSED_QUERY}={n}", status_code=303)
    return RedirectResponse(
        f"{PAGE_TICKET.format(n=n)}?{NOTICE_QUERY}={TicketNotice.DISMISSED.value}", status_code=303
    )

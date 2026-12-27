"""Home, the signed-in view of `/` (`landing.py` routes to it): the tickets that
need the user's attention, those running now, and the counts by state, all from
one `GET /work-ticket/summary` (one snapshot, so the three agree).

A ticket in "needs your attention" carries a dismiss button (the user is its
originator: the summary lists their own tickets), which posts to the ticket's
dismiss route and comes back here.
"""

import logging
from dataclasses import dataclass
from enum import StrEnum

from markupsafe import Markup
from pydantic import TypeAdapter
from qiita_common.api_paths import URL_WORK_TICKET_SUMMARY
from qiita_common.models import WorkTicketState
from qiita_common.models.work_ticket import (
    WorkTicketGroup,
    WorkTicketSummary,
    WorkTicketSummaryResponse,
)
from qiita_common.page_paths import PAGE_HOME, PAGE_TICKET_DISMISS, PAGE_TICKET_LIST
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..work_ticket_summary import SummaryGroup, summary_group
from .api_client import UnreadableAnswer, call_api, read_body
from .badge import Badge
from .formatting import template_helpers
from .i18n import page_text
from .names import FIELD_RETURN_TO
from .rendering import render_page, render_read_error
from .session import cached_viewer
from .ticket_data import TicketRow, ticket_row_groups
from .ticket_view import (
    LIST_LIMIT,
    NEEDS_ATTENTION_COMMANDS,
    RUNNING_NOW_COMMAND,
    SUMMARY_COMMAND,
    dismiss_offered,
    state_badge,
)

# The query parameter Home is opened with after a dismissal: the ticket dismissed.
# The notice it opens does not name the ticket: a dismissed ticket has left the
# summary Home reads, so the page cannot check the number against the user's
# tickets.
DISMISSED_QUERY = "dismissed"

_SUMMARY = TypeAdapter(WorkTicketSummaryResponse)

_log = logging.getLogger(__name__)


class AttentionReason(StrEnum):
    """Why a ticket is in "needs your attention" (`ticket_dismissal`)."""

    RETRIABLE_FAILURE = "retriable_failure"
    FOLLOW_ON_ERROR = "follow_on_error"


def attention_reason(ticket: WorkTicketSummary) -> AttentionReason:
    """The reason of a ticket the summary lists in "needs your attention". Whether a
    ticket belongs there is the server's grouping, `work_ticket_summary.summary_group`
    (the summary lists only tickets not dismissed); this picks which of its two kinds
    the ticket is. Raises ValueError, naming the ticket, for any other ticket or one
    `summary_group` cannot group."""
    try:
        group = summary_group(
            ticket.state.value,
            ticket.failure_type.value if ticket.failure_type is not None else None,
            has_follow_on_error=ticket.follow_on_error is not None,
            dismissed=False,
        )
    except ValueError as exc:
        raise ValueError(f"work_ticket {ticket.work_ticket_idx}: {exc}") from exc
    if group is not SummaryGroup.NEEDS_ATTENTION:
        raise ValueError(
            f"work_ticket {ticket.work_ticket_idx} ({ticket.state.value},"
            f" failure_type {ticket.failure_type}) is not one 'needs your attention' holds"
        )
    if ticket.state is WorkTicketState.COMPLETED:
        return AttentionReason.FOLLOW_ON_ERROR
    return AttentionReason.RETRIABLE_FAILURE


@dataclass(frozen=True)
class AttentionItem:
    row: TicketRow
    reason: AttentionReason
    dismissable: bool


@dataclass(frozen=True)
class StateCount:
    badge: Badge
    count: int
    href: str


@dataclass(frozen=True)
class GroupView[Item]:
    rows: list[Item]
    total: int
    truncated: bool


def _group[Item](group: WorkTicketGroup, rows: list[Item]) -> GroupView[Item]:
    return GroupView(rows=rows, total=group.total, truncated=group.truncated)


def state_counts(counts: dict[WorkTicketState, int]) -> list[StateCount]:
    """The states the user has tickets in, in lifecycle order, each linking to the
    ticket list filtered to it."""
    return [
        StateCount(
            badge=state_badge(state),
            count=counts.get(state, 0),
            href=f"{PAGE_TICKET_LIST}?state={state.value}",
        )
        for state in WorkTicketState
        if counts.get(state, 0)
    ]


def _dismissed_notice(request: Request) -> Markup | None:
    value = request.query_params.get(DISMISSED_QUERY)
    if value is None or not (value.isascii() and value.isdigit()):
        return None
    return page_text('The ticket was dismissed from "Needs your attention".')


async def render_home(request: Request) -> HTMLResponse:
    viewer = cached_viewer(request)
    if viewer.session is None:
        raise RuntimeError("Home needs a signed-in session (landing routes only one here)")
    answer = await call_api(request, "GET", URL_WORK_TICKET_SUMMARY, token=viewer.api_token)
    context: dict[str, object] = {
        **template_helpers(),
        "nav_current": PAGE_HOME,
        "show_cli": viewer.shows_cli_commands,
        "summary_command": SUMMARY_COMMAND,
        "needs_attention_commands": NEEDS_ATTENTION_COMMANDS,
        "running_now_command": RUNNING_NOW_COMMAND,
        "list_limit": LIST_LIMIT,
        "dismiss_path": PAGE_TICKET_DISMISS,
        "field_return_to": FIELD_RETURN_TO,
        "home_path": PAGE_HOME,
        "live_message": _dismissed_notice(request),
    }
    summary = None
    if answer.ok:
        try:
            summary = read_body(answer, _SUMMARY)
        except UnreadableAnswer:
            _log.exception("the ticket summary for Home")
    if summary is None:
        return await render_read_error(
            request, "home.html", context, answer, error_key="summary_error"
        )
    attention_rows, running_rows = await ticket_row_groups(
        request, [summary.needs_attention.tickets, summary.running_now.tickets]
    )
    attention = _group(
        summary.needs_attention,
        [
            AttentionItem(
                row=row,
                reason=attention_reason(row.ticket),
                dismissable=dismiss_offered(row.ticket, viewer.session.principal_idx),
            )
            for row in attention_rows
        ],
    )
    return await render_page(
        request,
        "home.html",
        {
            **context,
            "summary_error": None,
            "attention": attention,
            "attention_reasons": AttentionReason,
            "running": _group(summary.running_now, running_rows),
            "state_counts": state_counts(summary.counts_by_state),
        },
    )

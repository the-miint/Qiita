"""Home, the signed-in view of `/` (`landing.py` routes to it): the tickets that
need the user's attention, those running now, and the counts by state, all from
one `GET /work-ticket/summary` (one snapshot, so the three agree).

A ticket in "needs your attention" carries a dismiss button (the user is its
originator: the summary lists their own tickets), which posts to the ticket's
dismiss route and comes back here.
"""

from dataclasses import dataclass

from markupsafe import Markup
from qiita_common.api_paths import URL_WORK_TICKET_SUMMARY
from qiita_common.models import WorkTicketState
from qiita_common.models.work_ticket import WorkTicketGroup, WorkTicketSummaryResponse
from qiita_common.page_paths import PAGE_HOME, PAGE_TICKET_DISMISS, PAGE_TICKET_LIST
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .api_client import call_api
from .i18n import page_text
from .names import FIELD_RETURN_TO
from .rendering import render_page
from .session import cached_viewer
from .ticket_data import TicketRow, template_helpers, ticket_rows
from .ticket_view import (
    LIST_LIMIT,
    NEEDS_ATTENTION_COMMANDS,
    RUNNING_NOW_COMMAND,
    SUMMARY_COMMAND,
    Badge,
    dismiss_offered,
    state_badge,
)

# The query parameter Home is opened with after a dismissal: the ticket dismissed.
DISMISSED_QUERY = "dismissed"


@dataclass(frozen=True)
class StateCount:
    badge: Badge
    count: int
    href: str


@dataclass(frozen=True)
class GroupView:
    rows: list[TicketRow]
    total: int
    truncated: bool


async def _group(request: Request, group: WorkTicketGroup, bodies: list[dict]) -> GroupView:
    return GroupView(
        rows=await ticket_rows(request, bodies), total=group.total, truncated=group.truncated
    )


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
    if value is None or not value.isdigit():
        return None
    return page_text('Ticket %(n)s was dismissed from "Needs your attention".', n=int(value))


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
    if not answer.ok or not isinstance(answer.body, dict):
        return await render_page(
            request,
            "home.html",
            {**context, "summary_error": answer.error_message()},
            status_code=answer.status_code if not answer.ok else 502,
        )
    summary = WorkTicketSummaryResponse.model_validate(answer.body)
    attention = await _group(
        request, summary.needs_attention, answer.body["needs_attention"]["tickets"]
    )
    running = await _group(request, summary.running_now, answer.body["running_now"]["tickets"])
    return await render_page(
        request,
        "home.html",
        {
            **context,
            "summary_error": None,
            "attention": attention,
            "attention_dismissable": {
                row.ticket.work_ticket_idx
                for row in attention.rows
                if dismiss_offered(row.ticket, viewer.session.principal_idx)
            },
            "running": running,
            "state_counts": state_counts(summary.counts_by_state),
        },
    )

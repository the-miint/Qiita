"""The ticket reads the Home and ticket pages share: rows for a ticket table, built
from the API's ticket summaries with each target's reference named, and the
helpers the ticket templates call."""

from dataclasses import dataclass
from typing import Any

from qiita_common.models.work_ticket import WorkTicketSummary
from qiita_common.page_paths import PAGE_TICKET
from starlette.requests import Request

from .formatting import format_number, format_time, iso_time
from .reference_name import with_reference_names
from .session import cached_viewer
from .ticket_view import Badge, TargetPart, state_badge, target_parts


@dataclass(frozen=True)
class TicketRow:
    """One ticket in a table or a list."""

    ticket: WorkTicketSummary
    href: str
    badge: Badge
    target_kind: str
    target: list[TargetPart]
    # 1-based, for the label; the command and URL keep the API's 0-based index.
    step_number: int | None


def ticket_href(work_ticket_idx: int) -> str:
    return PAGE_TICKET.format(n=work_ticket_idx)


async def ticket_row_groups(
    request: Request, groups: list[list[dict[str, Any]]]
) -> list[list[TicketRow]]:
    """The table rows of each group of the API's ticket summaries
    (`WorkTicketSummary` bodies), each target's reference named by name and version,
    with one lookup set for every group."""
    named_targets = await with_reference_names(
        request,
        cached_viewer(request).api_token,
        [[body["scope_target"] for body in bodies] for bodies in groups],
    )
    return [_rows(bodies, targets) for bodies, targets in zip(groups, named_targets, strict=True)]


async def ticket_rows(request: Request, bodies: list[dict[str, Any]]) -> list[TicketRow]:
    """`ticket_row_groups` of one group."""
    (rows,) = await ticket_row_groups(request, [bodies])
    return rows


def _rows(bodies: list[dict[str, Any]], named_targets: list[dict[str, Any]]) -> list[TicketRow]:
    tickets = [WorkTicketSummary.model_validate(body) for body in bodies]
    rows = []
    for ticket, target in zip(tickets, named_targets, strict=True):
        kind, parts = target_parts(target)
        rows.append(
            TicketRow(
                ticket=ticket,
                href=ticket_href(ticket.work_ticket_idx),
                badge=state_badge(ticket.state),
                target_kind=kind,
                target=parts,
                step_number=(
                    ticket.current_step_index + 1 if ticket.current_step_index is not None else None
                ),
            )
        )
    return rows


def template_helpers() -> dict[str, object]:
    """The formatting functions the ticket templates call."""
    return {"format_number": format_number, "format_time": format_time, "iso_time": iso_time}

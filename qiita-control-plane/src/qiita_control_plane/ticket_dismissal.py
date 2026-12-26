"""The originator's dismissal of a ticket from "needs your attention"
(`qiita.work_ticket_dismissal`). This docstring holds the rules for the table.

"Needs your attention" holds a FAILED ticket with `failure_type` retriable and a
COMPLETED ticket with a `follow_on_error`. A rerun does not take every such ticket
off the list: `/run` refuses a COMPLETED ticket and a ticket whose action version
was disabled, and nothing clears `follow_on_error`. So the originator dismisses the
ticket once they have handled it (`dismiss_work_ticket`).

The table holds one row per ticket and state dismissed. A ticket counts as
dismissed while a row names it with its current state (`dismissed_sql`), so a
dismissed follow-on error does not hide a later failure of the same ticket, and a
dismissed failure does not hide a later follow-on error.

`ticket_redrive.reset_ticket_to_pending` deletes the ticket's FAILED row when it
resets a FAILED or CANCELLED ticket, so a failure of the rerun is listed again. No
reset deletes the COMPLETED row: the reset leaves `follow_on_error` as it was, so
the follow-on error that was dismissed is the one the ticket carries when it
completes again (an alignment `rerun-block` re-arm resets a COMPLETED ticket).
"""

from __future__ import annotations

import asyncpg
from fastapi import HTTPException, status
from qiita_common.auth_constants import SystemRole
from qiita_common.models import FailureType, WorkTicketDismissal, WorkTicketState

from .auth.guards import resource_not_found_detail
from .auth.principal import Principal
from .repositories import require_transaction


def dismissed_sql(alias: str) -> str:
    """A SQL boolean: the `qiita.work_ticket` row aliased `alias` counts as dismissed.
    Raises ValueError when `alias` is not a bare SQL identifier."""
    # `alias` is interpolated into SQL, not bound. Every caller passes a literal, so
    # nothing reaches this from a request today; the check keeps that true of the
    # next caller.
    if not alias.isidentifier():
        raise ValueError(f"dismissed_sql alias must be a bare SQL identifier, got {alias!r}")
    return (
        "EXISTS (SELECT 1 FROM qiita.work_ticket_dismissal wtd"
        f" WHERE wtd.work_ticket_idx = {alias}.work_ticket_idx"
        f" AND wtd.dismissed_state = {alias}.state)"
    )


def is_dismissable(state: str, failure_type: str | None, follow_on_error: str | None) -> bool:
    """Whether a ticket in this state may be dismissed: FAILED with `failure_type`
    retriable, or COMPLETED with a `follow_on_error`."""
    if state == WorkTicketState.FAILED.value:
        return failure_type == FailureType.RETRIABLE.value
    if state == WorkTicketState.COMPLETED.value:
        return follow_on_error is not None
    return False


async def dismiss_work_ticket(
    conn: asyncpg.Connection, *, work_ticket_idx: int, principal: Principal
) -> WorkTicketDismissal:
    """Record that the ticket's originator dismissed it in its current state.

    The ticket row is taken `FOR UPDATE` before its state is read, in the caller's
    transaction, which also writes the dismissal. A rerun's reset updates the same
    row and deletes the FAILED dismissal in its own transaction, so it runs wholly
    before this one (which then refuses the PENDING ticket) or after it (and deletes
    a FAILED dismissal that this one wrote).

    404 when the caller may not read the ticket, as `GET /work-ticket/{idx}`
    answers; 403 for a wet_lab_admin+ who can read it but did not submit it; 409 when
    the ticket is not dismissable (`is_dismissable`). Dismissing a ticket again in
    the same state replaces the earlier record of that state."""
    require_transaction(conn)
    row = await conn.fetchrow(
        "SELECT originator_principal_idx, state, failure_type, follow_on_error"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1 FOR UPDATE",
        work_ticket_idx,
    )
    is_originator = row is not None and row["originator_principal_idx"] == principal.principal_idx
    if row is None or not (is_originator or principal.has_role_at_least(SystemRole.WET_LAB_ADMIN)):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=resource_not_found_detail("work_ticket", work_ticket_idx),
        )
    if not is_originator:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"only the originator of work_ticket {work_ticket_idx} may dismiss it",
        )
    state = row["state"]
    if not is_dismissable(state, row["failure_type"], row["follow_on_error"]):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": (
                    f"work_ticket {work_ticket_idx} is not dismissable: only a failed ticket"
                    " with failure_type retriable, or a completed ticket with a"
                    " follow_on_error, may be dismissed"
                ),
                "current_state": state,
            },
        )
    recorded = await conn.fetchrow(
        "INSERT INTO qiita.work_ticket_dismissal"
        " (work_ticket_idx, dismissed_state, dismissed_by_idx)"
        " VALUES ($1, $2::qiita.work_ticket_state, $3)"
        " ON CONFLICT (work_ticket_idx, dismissed_state) DO UPDATE"
        " SET dismissed_by_idx = EXCLUDED.dismissed_by_idx,"
        "     dismissed_at = now()"
        " RETURNING work_ticket_idx, dismissed_state, dismissed_at",
        work_ticket_idx,
        state,
        principal.principal_idx,
    )
    return WorkTicketDismissal.model_validate(dict(recorded))

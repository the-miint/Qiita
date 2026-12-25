"""Which group of the ticket summary (`GET /work-ticket/summary`) a ticket belongs to.

`summary_group` is the one definition: the route groups the caller's tickets by the
columns that it reads, maps each combination here, and fetches each list's tickets
by the combinations that mapped to it, so the counts and the lists cannot disagree
with this mapping.
"""

from __future__ import annotations

from enum import StrEnum

from qiita_common.models import FailureType, WorkTicketState


class SummaryGroup(StrEnum):
    """The ticket summary's groups. A ticket in COUNT_ONLY appears in the per-state
    counts and in no list. Not persisted."""

    RUNNING_NOW = "running_now"
    NEEDS_ATTENTION = "needs_attention"
    COUNT_ONLY = "count_only"


def summary_group(
    state: str, failure_type: str | None, *, has_follow_on_error: bool, dismissed: bool
) -> SummaryGroup:
    """The group of a ticket with these column values.

    Running now: PENDING, QUEUED, PROCESSING. Needs attention: FAILED with
    `failure_type` retriable, and COMPLETED with a follow-on error, each unless
    dismissed (`ticket_dismissal`). Counts only: everything else (a permanent or
    dismissed FAILED, a COMPLETED without a follow-on error or dismissed, NO_DATA,
    CANCELLED).

    Raises ValueError on a state or failure type this mapping does not name, and
    on a FAILED ticket without a failure type (the database's
    `work_ticket_failure_consistent` CHECK forbids one)."""
    match WorkTicketState(state):
        case WorkTicketState.PENDING | WorkTicketState.QUEUED | WorkTicketState.PROCESSING:
            return SummaryGroup.RUNNING_NOW
        case WorkTicketState.FAILED:
            if failure_type is None:
                raise ValueError("a failed work ticket has no failure_type")
            match FailureType(failure_type):
                case FailureType.RETRIABLE:
                    return SummaryGroup.COUNT_ONLY if dismissed else SummaryGroup.NEEDS_ATTENTION
                case FailureType.PERMANENT:
                    return SummaryGroup.COUNT_ONLY
                case unknown_type:
                    raise ValueError(f"no summary group for failure_type {unknown_type!r}")
        case WorkTicketState.COMPLETED:
            if has_follow_on_error and not dismissed:
                return SummaryGroup.NEEDS_ATTENTION
            return SummaryGroup.COUNT_ONLY
        case WorkTicketState.NO_DATA | WorkTicketState.CANCELLED:
            return SummaryGroup.COUNT_ONLY
        case unknown_state:
            raise ValueError(f"no summary group for work ticket state {unknown_state!r}")

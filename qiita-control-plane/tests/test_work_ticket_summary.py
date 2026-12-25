"""`work_ticket_summary.summary_group`: every state, failure type, follow-on error
and dismissal maps to the group that the ticket summary lists it in, and a state that
the mapping does not name raises."""

import itertools
from enum import StrEnum

import pytest
from qiita_common.models import FailureType, WorkTicketState

from qiita_control_plane import work_ticket_summary
from qiita_control_plane.work_ticket_summary import SummaryGroup, summary_group

_RUNNING = {WorkTicketState.PENDING, WorkTicketState.QUEUED, WorkTicketState.PROCESSING}


def _expected(state, failure_type, has_follow_on_error, dismissed) -> SummaryGroup:
    """The groups written out per state."""
    if state in _RUNNING:
        return SummaryGroup.RUNNING_NOW
    if state is WorkTicketState.FAILED:
        if failure_type is FailureType.RETRIABLE and not dismissed:
            return SummaryGroup.NEEDS_ATTENTION
        return SummaryGroup.COUNT_ONLY
    if state is WorkTicketState.COMPLETED and has_follow_on_error and not dismissed:
        return SummaryGroup.NEEDS_ATTENTION
    return SummaryGroup.COUNT_ONLY


_FAILURE_TYPES = [None, *FailureType]


@pytest.mark.parametrize(
    ("state", "failure_type", "has_follow_on_error", "dismissed"),
    [
        combination
        for combination in itertools.product(
            WorkTicketState, _FAILURE_TYPES, [False, True], [False, True]
        )
        # The work_ticket_failure_consistent CHECK: failure_type is set on FAILED only.
        if (combination[0] is WorkTicketState.FAILED) == (combination[1] is not None)
    ],
)
def test_every_combination_maps_to_its_group(state, failure_type, has_follow_on_error, dismissed):
    got = summary_group(
        state.value,
        None if failure_type is None else failure_type.value,
        has_follow_on_error=has_follow_on_error,
        dismissed=dismissed,
    )
    assert got is _expected(state, failure_type, has_follow_on_error, dismissed)


def test_a_failed_ticket_without_a_failure_type_raises():
    with pytest.raises(ValueError, match="no failure_type"):
        summary_group(
            WorkTicketState.FAILED.value, None, has_follow_on_error=False, dismissed=False
        )


def test_a_state_value_outside_the_enum_raises():
    with pytest.raises(ValueError):
        summary_group("paused", None, has_follow_on_error=False, dismissed=False)


def test_a_state_the_mapping_does_not_name_raises(monkeypatch):
    """A member added to WorkTicketState without a case here raises rather than
    landing in a group by default."""
    extended = StrEnum(
        "WorkTicketState", {**{m.name: m.value for m in WorkTicketState}, "PAUSED": "paused"}
    )
    monkeypatch.setattr(work_ticket_summary, "WorkTicketState", extended)

    with pytest.raises(ValueError, match="no summary group for work ticket state"):
        summary_group("paused", None, has_follow_on_error=False, dismissed=False)


def test_a_failure_type_the_mapping_does_not_name_raises(monkeypatch):
    extended = StrEnum("FailureType", {**{m.name: m.value for m in FailureType}, "OTHER": "other"})
    monkeypatch.setattr(work_ticket_summary, "FailureType", extended)

    with pytest.raises(ValueError, match="no summary group for failure_type"):
        summary_group(
            WorkTicketState.FAILED.value, "other", has_follow_on_error=False, dismissed=False
        )

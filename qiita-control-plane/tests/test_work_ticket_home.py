"""`work_ticket_home.home_group`: every state, failure type, follow-on error and
dismissal maps to the group the home summary shows it in, and an unnamed state raises."""

import itertools
from enum import StrEnum

import pytest
from qiita_common.models import FailureType, WorkTicketState

from qiita_control_plane import work_ticket_home
from qiita_control_plane.work_ticket_home import HomeGroup, home_group

_RUNNING = {WorkTicketState.PENDING, WorkTicketState.QUEUED, WorkTicketState.PROCESSING}


def _expected(state, failure_type, has_follow_on_error, dismissed) -> HomeGroup:
    """The groups as the home page names them, written out per state."""
    if state in _RUNNING:
        return HomeGroup.RUNNING_NOW
    if state is WorkTicketState.FAILED:
        if failure_type is FailureType.RETRIABLE and not dismissed:
            return HomeGroup.NEEDS_ATTENTION
        return HomeGroup.COUNT_ONLY
    if state is WorkTicketState.COMPLETED and has_follow_on_error and not dismissed:
        return HomeGroup.NEEDS_ATTENTION
    return HomeGroup.COUNT_ONLY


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
    got = home_group(
        state.value,
        None if failure_type is None else failure_type.value,
        has_follow_on_error=has_follow_on_error,
        dismissed=dismissed,
    )
    assert got is _expected(state, failure_type, has_follow_on_error, dismissed)


def test_a_failed_ticket_without_a_failure_type_raises():
    with pytest.raises(ValueError, match="no failure_type"):
        home_group(WorkTicketState.FAILED.value, None, has_follow_on_error=False, dismissed=False)


def test_a_state_value_outside_the_enum_raises():
    with pytest.raises(ValueError):
        home_group("paused", None, has_follow_on_error=False, dismissed=False)


def test_a_state_the_mapping_does_not_name_raises(monkeypatch):
    """A member added to WorkTicketState without a case here raises rather than
    landing in a group by default."""
    extended = StrEnum(
        "WorkTicketState", {**{m.name: m.value for m in WorkTicketState}, "PAUSED": "paused"}
    )
    monkeypatch.setattr(work_ticket_home, "WorkTicketState", extended)

    with pytest.raises(ValueError, match="no home group for work ticket state"):
        home_group("paused", None, has_follow_on_error=False, dismissed=False)


def test_a_failure_type_the_mapping_does_not_name_raises(monkeypatch):
    extended = StrEnum("FailureType", {**{m.name: m.value for m in FailureType}, "OTHER": "other"})
    monkeypatch.setattr(work_ticket_home, "FailureType", extended)

    with pytest.raises(ValueError, match="no home group for failure_type"):
        home_group(
            WorkTicketState.FAILED.value, "other", has_follow_on_error=False, dismissed=False
        )

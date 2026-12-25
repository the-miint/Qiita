"""`GET /work-ticket/summary`: the caller's own tickets as the home page groups them."""

import json
from datetime import datetime

import pytest
from qiita_common.api_paths import URL_WORK_TICKET_DISMISS, URL_WORK_TICKET_SUMMARY
from qiita_common.auth_constants import SystemRole
from qiita_common.models import FailureType, WorkTicketState

from qiita_control_plane.routes.work_ticket import _WORK_TICKET_LIST_MAX_LIMIT

pytestmark = pytest.mark.db

_RETRIABLE = FailureType.RETRIABLE.value
_PERMANENT = FailureType.PERMANENT.value


def _ids(group: dict) -> list[int]:
    return [t["work_ticket_idx"] for t in group["tickets"]]


@pytest.mark.parametrize("role", list(SystemRole))
async def test_each_role_reads_its_own_tickets_in_the_three_groups(ticket_env, role):
    caller = await ticket_env.caller(role)
    other = await ticket_env.caller()
    t = {}
    for state in ("pending", "queued", "processing", "completed", "no_data", "cancelled"):
        t[state] = await ticket_env.ticket(caller.principal_idx, state=state)
    t["retriable"] = await ticket_env.ticket(
        caller.principal_idx, state="failed", failure_type=_RETRIABLE
    )
    t["retriable_dismissed"] = await ticket_env.ticket(
        caller.principal_idx, state="failed", failure_type=_RETRIABLE
    )
    t["permanent"] = await ticket_env.ticket(
        caller.principal_idx, state="failed", failure_type=_PERMANENT
    )
    t["follow_on"] = await ticket_env.ticket(caller.principal_idx, follow_on_error="refused")
    t["follow_on_dismissed"] = await ticket_env.ticket(
        caller.principal_idx, follow_on_error="refused"
    )
    for key in ("retriable_dismissed", "follow_on_dismissed"):
        resp = await caller.client.post(URL_WORK_TICKET_DISMISS.format(work_ticket_idx=t[key]))
        assert resp.status_code == 200, resp.text
    # Another user's tickets are not the caller's, whatever the caller's role.
    await ticket_env.ticket(other.principal_idx, state="processing")
    await ticket_env.ticket(other.principal_idx, state="failed", failure_type=_RETRIABLE)

    resp = await caller.client.get(URL_WORK_TICKET_SUMMARY)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["counts_by_state"] == {
        "pending": 1,
        "queued": 1,
        "processing": 1,
        "completed": 3,
        "no_data": 1,
        "failed": 3,
        "cancelled": 1,
    }
    assert _ids(body["running_now"]) == sorted(
        [t["pending"], t["queued"], t["processing"]], reverse=True
    )
    assert (body["running_now"]["total"], body["running_now"]["truncated"]) == (3, False)
    assert _ids(body["needs_attention"]) == sorted([t["retriable"], t["follow_on"]], reverse=True)
    assert (body["needs_attention"]["total"], body["needs_attention"]["truncated"]) == (2, False)


async def test_a_caller_with_no_tickets_reads_zero_counts_and_empty_lists(ticket_env):
    caller = await ticket_env.caller()

    body = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()

    assert body["counts_by_state"] == {state.value: 0 for state in WorkTicketState}
    for group in ("running_now", "needs_attention"):
        assert body[group] == {"tickets": [], "total": 0, "truncated": False}


async def test_a_list_over_the_cap_is_truncated_and_keeps_the_newest(ticket_env):
    caller = await ticket_env.caller()
    first = await ticket_env.ticket(caller.principal_idx, follow_on_error="refused")
    action_id, version, reference_idx = await ticket_env.pool.fetchrow(
        "SELECT action_id, action_version, reference_idx FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        first,
    )
    # The rest in one statement; TicketEnv deletes every ticket of its principals.
    await ticket_env.pool.execute(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, on_success, follow_on_error)"
        " SELECT $1, $2, $3, 'reference', $4, 'completed', $5::jsonb, 'refused'"
        " FROM generate_series(1, $6)",
        action_id,
        version,
        caller.principal_idx,
        reference_idx,
        json.dumps({"action_id": "next", "action_version": "1.0.0"}),
        _WORK_TICKET_LIST_MAX_LIMIT,
    )

    group = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()["needs_attention"]

    assert group["total"] == _WORK_TICKET_LIST_MAX_LIMIT + 1
    assert group["truncated"] is True
    assert len(group["tickets"]) == _WORK_TICKET_LIST_MAX_LIMIT
    assert first not in _ids(group)
    assert _ids(group) == sorted(_ids(group), reverse=True)


async def test_a_ticket_carries_its_started_at(ticket_env):
    caller = await ticket_env.caller()
    idx = await ticket_env.ticket(caller.principal_idx, state="processing")
    started = await ticket_env.pool.fetchval(
        "UPDATE qiita.work_ticket SET started_at = now() WHERE work_ticket_idx = $1"
        " RETURNING started_at",
        idx,
    )

    ticket = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()["running_now"]["tickets"][0]

    assert ticket["work_ticket_idx"] == idx
    assert datetime.fromisoformat(ticket["started_at"]) == started


async def test_anonymous_gets_401(ticket_env):
    caller = await ticket_env.caller()
    caller.client.headers.pop("Authorization")

    resp = await caller.client.get(URL_WORK_TICKET_SUMMARY)

    assert resp.status_code == 401, resp.text

"""`GET /work-ticket/summary`: the caller's own tickets, counted by state and listed
as running now or needing the caller's attention."""

import asyncio
import json
import threading
import uuid
from datetime import datetime

import asyncpg
import pytest
from qiita_common.api_paths import URL_WORK_TICKET_DISMISS, URL_WORK_TICKET_SUMMARY
from qiita_common.auth_constants import SystemRole
from qiita_common.models import FailureType, ReferenceStatus, ScopeTargetKind, WorkTicketState
from qiita_common.models.work_ticket import WORK_TICKET_LIST_MAX_LIMIT

from qiita_control_plane import work_ticket_summary
from qiita_control_plane.routes import work_ticket as work_ticket_routes

pytestmark = pytest.mark.db

_RETRIABLE = FailureType.RETRIABLE.value
_PERMANENT = FailureType.PERMANENT.value
_FAILED = WorkTicketState.FAILED.value
_COMPLETED = WorkTicketState.COMPLETED.value
_RUNNING = [WorkTicketState.PENDING, WorkTicketState.QUEUED, WorkTicketState.PROCESSING]
_COUNT_ONLY = [WorkTicketState.COMPLETED, WorkTicketState.NO_DATA, WorkTicketState.CANCELLED]


def _ids(group: dict) -> list[int]:
    return [t["work_ticket_idx"] for t in group["tickets"]]


@pytest.mark.parametrize("role", list(SystemRole))
async def test_each_role_reads_its_own_tickets_in_the_three_groups(ticket_env, role):
    caller = await ticket_env.caller(role)
    other = await ticket_env.caller()
    t = {}
    for state in _RUNNING + _COUNT_ONLY:
        t[state] = await ticket_env.ticket(caller.principal_idx, state=state.value)
    t["retriable"] = await ticket_env.ticket(
        caller.principal_idx, state=_FAILED, failure_type=_RETRIABLE
    )
    t["retriable_dismissed"] = await ticket_env.ticket(
        caller.principal_idx, state=_FAILED, failure_type=_RETRIABLE
    )
    t["permanent"] = await ticket_env.ticket(
        caller.principal_idx, state=_FAILED, failure_type=_PERMANENT
    )
    t["follow_on"] = await ticket_env.ticket(caller.principal_idx, follow_on_error="refused")
    t["follow_on_dismissed"] = await ticket_env.ticket(
        caller.principal_idx, follow_on_error="refused"
    )
    for key in ("retriable_dismissed", "follow_on_dismissed"):
        resp = await caller.client.post(URL_WORK_TICKET_DISMISS.format(work_ticket_idx=t[key]))
        assert resp.status_code == 200, resp.text
    # Another user's tickets are not the caller's, whatever the caller's role.
    await ticket_env.ticket(other.principal_idx, state=WorkTicketState.PROCESSING.value)
    await ticket_env.ticket(other.principal_idx, state=_FAILED, failure_type=_RETRIABLE)

    resp = await caller.client.get(URL_WORK_TICKET_SUMMARY)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    expected_counts = {state.value: 1 for state in _RUNNING + _COUNT_ONLY}
    expected_counts |= {_COMPLETED: 3, _FAILED: 3}
    assert body["counts_by_state"] == expected_counts
    assert _ids(body["running_now"]) == sorted([t[state] for state in _RUNNING], reverse=True)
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
        " SELECT $1, $2, $3, $7::qiita.scope_target_kind, $4, $8::qiita.work_ticket_state,"
        "        $5::jsonb, 'refused'"
        " FROM generate_series(1, $6)",
        action_id,
        version,
        caller.principal_idx,
        reference_idx,
        json.dumps({"action_id": "next", "action_version": "1.0.0"}),
        WORK_TICKET_LIST_MAX_LIMIT,
        ScopeTargetKind.REFERENCE.value,
        _COMPLETED,
    )

    group = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()["needs_attention"]

    assert group["total"] == WORK_TICKET_LIST_MAX_LIMIT + 1
    assert group["truncated"] is True
    assert len(group["tickets"]) == WORK_TICKET_LIST_MAX_LIMIT
    assert first not in _ids(group)
    assert _ids(group) == sorted(_ids(group), reverse=True)


async def test_a_ticket_carries_its_started_at(ticket_env):
    caller = await ticket_env.caller()
    idx = await ticket_env.ticket(caller.principal_idx, state=WorkTicketState.PROCESSING.value)
    started = await ticket_env.pool.fetchval(
        "UPDATE qiita.work_ticket SET started_at = now() WHERE work_ticket_idx = $1"
        " RETURNING started_at",
        idx,
    )

    ticket = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()["running_now"]["tickets"][0]

    assert ticket["work_ticket_idx"] == idx
    assert datetime.fromisoformat(ticket["started_at"]) == started


@pytest.mark.parametrize("role", list(SystemRole))
async def test_a_failed_reaps_note_is_shown_to_a_system_admin_only(ticket_env, role):
    """Every caller sees `reap_pending_since` on its own ticket; `reap_note` comes back
    to a system_admin only (`sees_reap_note`)."""
    caller = await ticket_env.caller(role)
    idx = await ticket_env.ticket(caller.principal_idx, state=WorkTicketState.PROCESSING.value)
    await ticket_env.pool.execute(
        "UPDATE qiita.work_ticket SET reap_pending_since = now(), reap_note = 'reap failed'"
        " WHERE work_ticket_idx = $1",
        idx,
    )

    resp = await caller.client.get(URL_WORK_TICKET_SUMMARY)

    assert resp.status_code == 200, resp.text
    [ticket] = resp.json()["running_now"]["tickets"]
    assert ticket["work_ticket_idx"] == idx
    assert ticket["reap_pending_since"] is not None
    expected = "reap failed" if role is SystemRole.SYSTEM_ADMIN else None
    assert ticket["reap_note"] == expected


async def test_anonymous_gets_401(ticket_env):
    caller = await ticket_env.caller()
    caller.client.headers.pop("Authorization")

    resp = await caller.client.get(URL_WORK_TICKET_SUMMARY)

    assert resp.status_code == 401, resp.text


async def test_the_counts_and_the_lists_come_from_one_snapshot(
    ticket_env, postgres_url, monkeypatch
):
    """A ticket committed by another connection after the counts were read, and
    before the lists are, is in neither: the lists are read from the counts'
    snapshot. At READ COMMITTED the list would hold one ticket more than its total."""
    caller = await ticket_env.caller()
    running = await ticket_env.ticket(caller.principal_idx, state=WorkTicketState.PENDING.value)
    action_id, version = await ticket_env.action()
    reference_idx = await ticket_env.pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"summary-snapshot-{uuid.uuid4()}",
        caller.principal_idx,
        ReferenceStatus.PENDING.value,
    )
    ticket_env.references.append(reference_idx)
    inserted: list[int] = []

    async def _insert() -> None:
        conn = await asyncpg.connect(postgres_url)
        try:
            inserted.append(
                await conn.fetchval(
                    "INSERT INTO qiita.work_ticket (action_id, action_version,"
                    "  originator_principal_idx, scope_target_kind, reference_idx, state)"
                    " VALUES ($1, $2, $3, $4::qiita.scope_target_kind, $5,"
                    "         $6::qiita.work_ticket_state)"
                    " RETURNING work_ticket_idx",
                    action_id,
                    version,
                    caller.principal_idx,
                    ScopeTargetKind.REFERENCE.value,
                    reference_idx,
                    WorkTicketState.PENDING.value,
                )
            )
        finally:
            await conn.close()

    summary_group = work_ticket_summary.summary_group

    def _group_then_insert_concurrently(*args, **kwargs):
        # Called between the counts query and the list queries. The insert runs and
        # commits on a connection of its own, in a thread with its own event loop,
        # before the route reads the lists.
        if not inserted:
            thread = threading.Thread(target=asyncio.run, args=(_insert(),))
            thread.start()
            thread.join()
        return summary_group(*args, **kwargs)

    monkeypatch.setattr(work_ticket_routes, "summary_group", _group_then_insert_concurrently)

    body = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()

    assert len(inserted) == 1
    assert body["running_now"]["total"] == 1
    assert _ids(body["running_now"]) == [running]
    after = (await caller.client.get(URL_WORK_TICKET_SUMMARY)).json()["running_now"]
    assert _ids(after) == [inserted[0], running]

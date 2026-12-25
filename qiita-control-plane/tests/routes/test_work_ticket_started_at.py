"""`work_ticket.started_at`: set by a claim that moves a PENDING ticket, left by a
startup resume of a ticket already past PENDING, cleared by a rerun's reset, and
returned by the ticket reads."""

from datetime import datetime

import pytest
from qiita_common.api_paths import URL_WORK_TICKET_BY_IDX, URL_WORK_TICKET_LIST
from qiita_common.models import FailureType, WorkTicketState

from qiita_control_plane.runner._db import _claim_for_dispatch
from qiita_control_plane.ticket_redrive import reset_ticket_to_pending

pytestmark = pytest.mark.db

_PENDING = WorkTicketState.PENDING.value
_PROCESSING = WorkTicketState.PROCESSING.value


async def _started_at(pool, idx: int):
    return await pool.fetchval(
        "SELECT started_at FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )


async def _updated_at(pool, idx: int):
    return await pool.fetchval(
        "SELECT updated_at FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )


async def test_a_fresh_claim_sets_started_at(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_PENDING)
    assert await _started_at(ticket_env.pool, idx) is None

    assert await _claim_for_dispatch(ticket_env.pool, idx, resume_from=None)

    started = await _started_at(ticket_env.pool, idx)
    assert started is not None
    now = await ticket_env.pool.fetchval("SELECT now()")
    assert started <= now


async def test_a_resume_claim_of_a_pending_ticket_sets_started_at(ticket_env):
    """Startup recovery resumes a ticket that a stop left PENDING through the resume
    branch; that claim starts its run, so it sets the clock."""
    user = await ticket_env.caller()
    pool = ticket_env.pool
    idx = await ticket_env.ticket(user.principal_idx, state=_PENDING)

    assert await _claim_for_dispatch(pool, idx, resume_from=await _updated_at(pool, idx))

    assert await _started_at(pool, idx) is not None
    state = await pool.fetchval(
        "SELECT state::text FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert state == _PROCESSING


@pytest.mark.parametrize("state", [_PROCESSING, WorkTicketState.QUEUED.value])
async def test_a_resume_claim_of_a_started_ticket_leaves_started_at_as_it_was(ticket_env, state):
    """A restart resumes a ticket already past PENDING without restarting its clock,
    and leaves a ticket claimed before the column existed at NULL."""
    user = await ticket_env.caller()
    pool = ticket_env.pool
    for earlier in ("2026-01-02T03:04:05+00:00", None):
        idx = await ticket_env.ticket(user.principal_idx, state=state)
        updated_at = await pool.fetchval(
            "UPDATE qiita.work_ticket SET started_at = $2::timestamptz"
            " WHERE work_ticket_idx = $1 RETURNING updated_at",
            idx,
            None if earlier is None else datetime.fromisoformat(earlier),
        )

        assert await _claim_for_dispatch(pool, idx, resume_from=updated_at)

        started = await _started_at(pool, idx)
        assert (None if started is None else started.isoformat()) == earlier


async def test_a_reset_to_pending_clears_started_at(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(
        user.principal_idx,
        state=WorkTicketState.FAILED.value,
        failure_type=FailureType.RETRIABLE.value,
    )
    await ticket_env.pool.execute(
        "UPDATE qiita.work_ticket SET started_at = now() WHERE work_ticket_idx = $1", idx
    )

    async with ticket_env.pool.acquire() as conn, conn.transaction():
        assert await reset_ticket_to_pending(
            conn, work_ticket_idx=idx, from_state=WorkTicketState.FAILED.value
        )

    assert await _started_at(ticket_env.pool, idx) is None


async def test_the_ticket_reads_return_started_at(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_PENDING)
    unstarted = (await user.client.get(URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx))).json()
    assert unstarted["started_at"] is None

    assert await _claim_for_dispatch(ticket_env.pool, idx, resume_from=None)
    started = await _started_at(ticket_env.pool, idx)

    one = (await user.client.get(URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx))).json()
    listed = (await user.client.get(URL_WORK_TICKET_LIST)).json()["tickets"]
    assert datetime.fromisoformat(one["started_at"]) == started
    assert [datetime.fromisoformat(t["started_at"]) for t in listed] == [started]

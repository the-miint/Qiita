"""`POST /work-ticket/{idx}/dismiss`, the dismissal record, and where it is read.

Who may dismiss which ticket, the row lock against a concurrent rerun, the list
filters that read the record, the reruns that delete it, and the digest's held
count. The alignment `rerun-block` path is tested in `test_align_rerun.py`.
"""

import asyncio
import json
from datetime import datetime

import pytest
from qiita_common.api_paths import (
    URL_WORK_TICKET_DISMISS,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_RUN,
)
from qiita_common.auth_constants import SystemRole
from qiita_common.models import FailureType, WorkTicketFailureStage, WorkTicketState

from qiita_control_plane.auth.principal import HumanUser
from qiita_control_plane.notify.sweeper import _held_count
from qiita_control_plane.ticket_dismissal import dismiss_work_ticket
from qiita_control_plane.ticket_redrive import reset_ticket_to_pending
from qiita_control_plane.work_ticket_cancel import cancel_work_ticket

pytestmark = pytest.mark.db

_FAILED = WorkTicketState.FAILED.value
_COMPLETED = WorkTicketState.COMPLETED.value
_RETRIABLE = FailureType.RETRIABLE.value


async def _dismiss(client, idx: int):
    return await client.post(URL_WORK_TICKET_DISMISS.format(work_ticket_idx=idx))


async def _listed(client, **params) -> list[int]:
    resp = await client.get(URL_WORK_TICKET_LIST, params={"limit": 500, **params})
    assert resp.status_code == 200, resp.text
    return [t["work_ticket_idx"] for t in resp.json()["tickets"]]


async def _dismissals(pool, idx: int) -> dict[str, int]:
    """The ticket's dismissals: the state each dismissed, and who dismissed it."""
    rows = await pool.fetch(
        "SELECT dismissed_state::text AS state, dismissed_by_idx"
        " FROM qiita.work_ticket_dismissal WHERE work_ticket_idx = $1",
        idx,
    )
    return {row["state"]: row["dismissed_by_idx"] for row in rows}


def _as_principal(principal_idx: int) -> HumanUser:
    """The originator as the dismiss function receives it from the route."""
    return HumanUser(
        principal_idx=principal_idx,
        email="unused",
        system_role=SystemRole.USER,
        scopes=frozenset(),
        profile_complete=True,
        disabled=False,
        retired=False,
    )


async def _fail_again(pool, idx: int) -> None:
    """Put a reset ticket back in FAILED retriable, as a rerun that fails would."""
    await pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state,"
        " failure_type = $3::qiita.failure_type,"
        " failure_stage = $4::qiita.work_ticket_failure_stage, failure_reason = 'boom again'"
        " WHERE work_ticket_idx = $1",
        idx,
        _FAILED,
        _RETRIABLE,
        WorkTicketFailureStage.FINALIZE.value,
    )


async def _complete_again(pool, idx: int) -> None:
    """Put a reset ticket in COMPLETED, as a rerun that succeeds would."""
    await pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state,"
        " failure_type = NULL, failure_stage = NULL, failure_reason = NULL"
        " WHERE work_ticket_idx = $1",
        idx,
        _COMPLETED,
    )


# ---------------------------------------------------------------------------
# Who may dismiss which ticket
# ---------------------------------------------------------------------------


async def test_the_originator_dismisses_a_failed_retriable_ticket(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["work_ticket_idx"], body["dismissed_state"]) == (idx, _FAILED)
    assert await _dismissals(ticket_env.pool, idx) == {_FAILED: user.principal_idx}


async def test_the_originator_dismisses_with_a_token_carrying_no_scope(ticket_env):
    """No scope is required, as for `/run`: being the originator is the check."""
    user = await ticket_env.caller(scopes=[])
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 200, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {_FAILED: user.principal_idx}


async def test_the_originator_dismisses_a_completed_ticket_with_a_follow_on_error(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, follow_on_error="refused: no access")

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 200, resp.text
    assert resp.json()["dismissed_state"] == _COMPLETED


@pytest.mark.parametrize(
    ("state", "failure_type", "follow_on_error"),
    [
        (_FAILED, FailureType.PERMANENT.value, None),
        (_COMPLETED, None, None),
        (WorkTicketState.PENDING.value, None, None),
        (WorkTicketState.QUEUED.value, None, None),
        (WorkTicketState.PROCESSING.value, None, None),
        (WorkTicketState.NO_DATA.value, None, None),
        (WorkTicketState.CANCELLED.value, None, None),
    ],
)
async def test_a_ticket_that_is_not_dismissable_is_refused(
    ticket_env, state, failure_type, follow_on_error
):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(
        user.principal_idx, state=state, failure_type=failure_type, follow_on_error=follow_on_error
    )

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["current_state"] == state
    assert await _dismissals(ticket_env.pool, idx) == {}


async def test_another_user_gets_404_as_for_a_missing_ticket(ticket_env):
    owner = await ticket_env.caller()
    other = await ticket_env.caller()
    idx = await ticket_env.ticket(owner.principal_idx, state=_FAILED, failure_type=_RETRIABLE)

    resp = await _dismiss(other.client, idx)
    missing = await _dismiss(other.client, 2**62)

    assert resp.status_code == 404, resp.text
    assert missing.status_code == 404
    assert resp.json()["detail"] == f"work_ticket {idx} not found"
    assert await _dismissals(ticket_env.pool, idx) == {}


@pytest.mark.parametrize("role", [SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN])
async def test_an_admin_who_reads_the_ticket_but_did_not_submit_it_gets_403(ticket_env, role):
    owner = await ticket_env.caller()
    admin = await ticket_env.caller(role)
    idx = await ticket_env.ticket(owner.principal_idx, state=_FAILED, failure_type=_RETRIABLE)

    resp = await _dismiss(admin.client, idx)

    assert resp.status_code == 403, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {}


async def test_dismissing_in_another_state_adds_a_record_for_that_state(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")
    assert (await _dismiss(user.client, idx)).status_code == 200
    await _fail_again(ticket_env.pool, idx)

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 200, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {
        _COMPLETED: user.principal_idx,
        _FAILED: user.principal_idx,
    }


async def test_dismissing_again_in_the_same_state_replaces_that_record(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    first = datetime.fromisoformat((await _dismiss(user.client, idx)).json()["dismissed_at"])

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 200, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {_FAILED: user.principal_idx}
    assert datetime.fromisoformat(resp.json()["dismissed_at"]) >= first


async def test_anonymous_gets_401(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    user.client.headers.pop("Authorization")

    resp = await _dismiss(user.client, idx)

    assert resp.status_code == 401, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {}


# ---------------------------------------------------------------------------
# The row lock against a concurrent rerun
# ---------------------------------------------------------------------------


async def test_a_dismissal_waits_for_a_concurrent_reset_and_then_refuses(ticket_env):
    """A rerun's reset holds the ticket row until it commits. The dismissal's
    `FOR UPDATE` waits for it, then reads PENDING and refuses, so no dismissal is left
    on the reset ticket. Without the lock the dismissal reads the pre-reset FAILED row
    and records itself on a ticket the rerun just reset."""
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    principal = _as_principal(user.principal_idx)
    pool = ticket_env.pool

    async with pool.acquire() as rerun, pool.acquire() as dismisser:
        rerun_tx = rerun.transaction()
        await rerun_tx.start()
        try:
            assert await reset_ticket_to_pending(rerun, work_ticket_idx=idx, from_state=_FAILED)

            async def _dismiss_in_own_transaction():
                async with dismisser.transaction():
                    return await dismiss_work_ticket(
                        dismisser, work_ticket_idx=idx, principal=principal
                    )

            dismissal = asyncio.create_task(_dismiss_in_own_transaction())
            await asyncio.sleep(0.5)
            assert not dismissal.done(), "the dismissal did not wait for the reset's row lock"
        finally:
            await rerun_tx.commit()
        with pytest.raises(Exception) as refused:
            await asyncio.wait_for(dismissal, 10)

    assert getattr(refused.value, "status_code", None) == 409, refused.value
    assert await _dismissals(pool, idx) == {}


async def test_a_reset_that_waits_for_a_dismissal_then_deletes_it(ticket_env):
    """The other order: the dismissal holds the row, the reset waits for it, and once
    the dismissal commits the reset deletes what it wrote."""
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    principal = _as_principal(user.principal_idx)
    pool = ticket_env.pool

    async with pool.acquire() as dismisser, pool.acquire() as rerun:
        dismiss_tx = dismisser.transaction()
        await dismiss_tx.start()
        try:
            await dismiss_work_ticket(dismisser, work_ticket_idx=idx, principal=principal)

            async def _reset_in_own_transaction():
                async with rerun.transaction():
                    return await reset_ticket_to_pending(
                        rerun, work_ticket_idx=idx, from_state=_FAILED
                    )

            reset = asyncio.create_task(_reset_in_own_transaction())
            await asyncio.sleep(0.5)
            assert not reset.done(), "the reset did not wait for the dismissal's row lock"
        finally:
            await dismiss_tx.commit()
        assert await asyncio.wait_for(reset, 10)

    assert await _dismissals(pool, idx) == {}


# ---------------------------------------------------------------------------
# The list filters
# ---------------------------------------------------------------------------


async def test_the_dismissed_selector_each_way_and_omitted(ticket_env):
    user = await ticket_env.caller()
    dismissed = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    kept = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, dismissed)).status_code == 200

    assert await _listed(user.client, dismissed="true") == [dismissed]
    assert await _listed(user.client, dismissed="false") == [kept]
    assert await _listed(user.client) == [kept, dismissed]
    # The failure_type filter knows nothing of dismissal.
    assert await _listed(user.client, failure_type=_RETRIABLE) == [kept, dismissed]


@pytest.mark.parametrize(
    ("state", "failure_type"),
    [
        (_FAILED, _RETRIABLE),
        (WorkTicketState.PROCESSING.value, None),
        (WorkTicketState.PENDING.value, None),
    ],
)
async def test_the_follow_on_error_filter_lists_completed_tickets_only(
    ticket_env, state, failure_type
):
    """A ticket outside COMPLETED that carries a follow_on_error (a re-armed ticket
    keeps it) is not listed."""
    user = await ticket_env.caller()
    completed = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")
    await ticket_env.ticket(
        user.principal_idx, state=state, failure_type=failure_type, follow_on_error="refused"
    )

    assert await _listed(user.client, follow_on_error="true") == [completed]


@pytest.mark.parametrize(
    ("params", "named"),
    [
        ({"dismissed": "true"}, "dismissed=true"),
        ({"active": "true"}, "active=true"),
        ({"failure_type": _RETRIABLE}, f"failure_type={_RETRIABLE}"),
        ({"state": _FAILED}, f"state={_FAILED}"),
        ({"state": WorkTicketState.PENDING.value}, f"state={WorkTicketState.PENDING.value}"),
    ],
)
async def test_the_follow_on_error_filter_refuses_a_filter_that_contradicts_it(
    ticket_env, params, named
):
    user = await ticket_env.caller()
    await ticket_env.ticket(user.principal_idx, follow_on_error="refused")

    resp = await user.client.get(URL_WORK_TICKET_LIST, params={"follow_on_error": "true", **params})

    assert resp.status_code == 422, resp.text
    assert named in resp.json()["detail"]


async def test_the_follow_on_error_filter_takes_the_filters_that_agree_with_it(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")

    listed = await _listed(user.client, follow_on_error="true", state=_COMPLETED, dismissed="false")

    assert listed == [idx]


async def test_the_follow_on_error_filter_leaves_out_dismissed_tickets(ticket_env):
    user = await ticket_env.caller()
    dismissed = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")
    kept = await ticket_env.ticket(user.principal_idx, follow_on_error="refused too")
    await ticket_env.ticket(user.principal_idx)  # completed, no follow-on error
    assert (await _dismiss(user.client, dismissed)).status_code == 200

    assert await _listed(user.client, follow_on_error="true") == [kept]


async def test_a_dismissal_hides_a_ticket_only_in_the_state_it_dismissed(ticket_env):
    """A dismissed follow-on error does not hide a later failure of the same ticket."""
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")
    assert (await _dismiss(user.client, idx)).status_code == 200
    assert await _listed(user.client, dismissed="false") == []

    await _fail_again(ticket_env.pool, idx)

    assert await _listed(user.client, dismissed="false") == [idx]
    assert await _listed(user.client, dismissed="true") == []


# ---------------------------------------------------------------------------
# Which dismissals a rerun deletes
# ---------------------------------------------------------------------------


async def test_run_deletes_the_dismissal_and_a_new_failure_is_listed(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, idx)).status_code == 200

    resp = await user.client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=idx))
    assert resp.status_code == 202, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {}

    await _fail_again(ticket_env.pool, idx)
    assert await _listed(user.client, dismissed="false") == [idx]


async def test_a_run_from_failed_keeps_the_dismissal_of_a_completed_state(ticket_env):
    """A COMPLETED ticket's follow-on error was dismissed, the ticket was reset and
    failed (as a re-arm and its failure leave it), and its failure was dismissed too.
    The run from FAILED deletes the FAILED dismissal only, so the follow-on error is
    still dismissed when the ticket completes again, and a new failure is listed."""
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, follow_on_error="refused")
    assert (await _dismiss(user.client, idx)).status_code == 200
    async with ticket_env.pool.acquire() as conn, conn.transaction():
        assert await reset_ticket_to_pending(conn, work_ticket_idx=idx, from_state=_COMPLETED)
    await _fail_again(ticket_env.pool, idx)
    assert (await _dismiss(user.client, idx)).status_code == 200

    resp = await user.client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=idx))

    assert resp.status_code == 202, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {_COMPLETED: user.principal_idx}
    await _complete_again(ticket_env.pool, idx)
    assert await _listed(user.client, dismissed="false") == []
    assert await _listed(user.client, follow_on_error="true") == []
    await _fail_again(ticket_env.pool, idx)
    assert await _listed(user.client, dismissed="false") == [idx]


async def test_failed_then_cancelled_then_run_deletes_the_dismissal(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, idx)).status_code == 200

    class _Backend:
        async def cancel(self, _idx):
            return []

    outcome = await cancel_work_ticket(ticket_env.pool, _Backend(), idx)
    assert outcome["state"] == WorkTicketState.CANCELLED.value
    # The record stays through the cancel, and hides nothing while CANCELLED.
    assert await _dismissals(ticket_env.pool, idx) == {_FAILED: user.principal_idx}
    assert await _listed(user.client, dismissed="false") == [idx]

    resp = await user.client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=idx))
    assert resp.status_code == 202, resp.text
    assert await _dismissals(ticket_env.pool, idx) == {}

    await _fail_again(ticket_env.pool, idx)
    assert await _listed(user.client, dismissed="false") == [idx]


async def test_a_reset_from_completed_deletes_no_dismissal(ticket_env):
    """The alignment re-arm resets a COMPLETED ticket. A FAILED dismissal left from an
    earlier failure stays too: only a reset from FAILED or CANCELLED deletes it."""
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, idx)).status_code == 200
    await _complete_again(ticket_env.pool, idx)
    await ticket_env.pool.execute(
        "UPDATE qiita.work_ticket SET on_success = $2::jsonb, follow_on_error = 'refused'"
        " WHERE work_ticket_idx = $1",
        idx,
        json.dumps({"action_id": "next", "action_version": "1.0.0"}),
    )
    assert (await _dismiss(user.client, idx)).status_code == 200

    async with ticket_env.pool.acquire() as conn, conn.transaction():
        assert await reset_ticket_to_pending(conn, work_ticket_idx=idx, from_state=_COMPLETED)

    assert await _dismissals(ticket_env.pool, idx) == {
        _COMPLETED: user.principal_idx,
        _FAILED: user.principal_idx,
    }


@pytest.mark.parametrize("isolation", ["repeatable_read", "serializable"])
async def test_a_reset_outside_read_committed_raises_and_changes_nothing(ticket_env, isolation):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, idx)).status_code == 200

    with pytest.raises(RuntimeError, match="needs a READ COMMITTED transaction"):
        async with ticket_env.pool.acquire() as conn, conn.transaction(isolation=isolation):
            await reset_ticket_to_pending(conn, work_ticket_idx=idx, from_state=_FAILED)

    state = await ticket_env.pool.fetchval(
        "SELECT state::text FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert state == _FAILED
    assert await _dismissals(ticket_env.pool, idx) == {_FAILED: user.principal_idx}


async def test_a_deleted_ticket_takes_its_dismissal_with_it(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    assert (await _dismiss(user.client, idx)).status_code == 200

    await ticket_env.delete_tickets()

    assert await _dismissals(ticket_env.pool, idx) == {}


# ---------------------------------------------------------------------------
# The digest's held count
# ---------------------------------------------------------------------------


async def test_the_digest_held_count_leaves_out_dismissed_tickets(ticket_env):
    user = await ticket_env.caller()
    dismissed = await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    await ticket_env.ticket(user.principal_idx, state=_FAILED, failure_type=_RETRIABLE)
    await ticket_env.ticket(
        user.principal_idx, state=_FAILED, failure_type=FailureType.PERMANENT.value
    )
    async with ticket_env.pool.acquire() as conn:
        assert await _held_count(conn, user.principal_idx) == 2
        assert (await _dismiss(user.client, dismissed)).status_code == 200
        assert await _held_count(conn, user.principal_idx) == 1

"""insert_sequenced_pool with an explicit idx: the band check, which applies to every
caller, and a preflight-less create racing another insert at the same idx."""

import asyncio
import secrets

import pytest
from qiita_common.models import LEGACY_IDX_RESERVED_CEILING

from qiita_control_plane.repositories.sequencing_run import PayloadMismatch, insert_sequenced_pool
from qiita_control_plane.testing.db_seeds import free_reserved_pool_idx, seed_user_principal

pytestmark = pytest.mark.db


@pytest.mark.parametrize("idx", [0, LEGACY_IDX_RESERVED_CEILING])
async def test_insert_sequenced_pool_explicit_idx_outside_reserved_band_raises(postgres_pool, idx):
    """insert_sequenced_pool refuses an idx outside the reserved band before any SQL."""
    async with postgres_pool.acquire() as conn:
        with pytest.raises(ValueError, match="explicit sequenced_pool idx"):
            await insert_sequenced_pool(conn, sequencing_run_idx=1, created_by_idx=1, idx=idx)


async def _seed_run(postgres_pool) -> tuple[int, int]:
    owner_idx = await seed_user_principal(postgres_pool, prefix="pfless", suffix="owner")
    run_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        f"pfless-run-{secrets.token_hex(4)}",
        owner_idx,
    )
    return run_idx, owner_idx


async def _wait_until_lock_waiting(postgres_pool, pid: int, task: asyncio.Task) -> None:
    """Return once backend `pid` waits on a lock, so the test knows B reached its
    INSERT and is blocked on A's row rather than not started yet. If B's task ends
    first, its exception (or result) is what the test reports."""
    for _ in range(200):
        if task.done():
            raise AssertionError(f"B finished before waiting on a lock: {await task!r}")
        if (
            await postgres_pool.fetchval(
                "SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1", pid
            )
            == "Lock"
        ):
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"backend {pid} never waited on a lock")


@pytest.mark.parametrize(
    ("a_has_preflight", "a_commits", "expected"),
    [(False, True, "reused"), (False, False, "created"), (True, True, "mismatch")],
    ids=["first-commits", "first-rolls-back", "first-has-preflight"],
)
async def test_insert_sequenced_pool_preflightless_idx_waits_on_a_concurrent_insert(
    postgres_pool, a_has_preflight, a_commits, expected
):
    """A preflight-less create at an idx another transaction is inserting at waits for
    it: once that one commits it reuses the row (or, if that row has a pre-flight,
    raises PayloadMismatch); once it rolls back it inserts."""
    run_idx, owner_idx = await _seed_run(postgres_pool)
    pool_idx = await free_reserved_pool_idx(postgres_pool)
    blob = b"concurrent-preflight" if a_has_preflight else None
    async with postgres_pool.acquire() as conn_a, postgres_pool.acquire() as conn_b:
        tx_a = conn_a.transaction()
        await tx_a.start()
        await insert_sequenced_pool(
            conn_a,
            sequencing_run_idx=run_idx,
            run_preflight_blob=blob,
            run_preflight_filename="a.db" if blob else None,
            created_by_idx=owner_idx,
            idx=pool_idx,
        )

        async def b():
            async with conn_b.transaction():
                return await insert_sequenced_pool(
                    conn_b, sequencing_run_idx=run_idx, created_by_idx=owner_idx, idx=pool_idx
                )

        task = asyncio.create_task(b())
        await _wait_until_lock_waiting(postgres_pool, conn_b.get_server_pid(), task)
        await (tx_a.commit() if a_commits else tx_a.rollback())
        if expected == "mismatch":
            with pytest.raises(PayloadMismatch):
                await task
        else:
            assert await task == (pool_idx, expected == "created")

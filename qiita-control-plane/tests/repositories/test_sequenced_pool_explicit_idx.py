"""insert_sequenced_pool with an explicit idx: the band check, which applies to every
caller, a preflight-less create racing another insert at the same idx, and a collided
row deleted before it is read (for insert_sequencing_run too)."""

import asyncio
import secrets

import pytest
from qiita_common.models import LEGACY_IDX_RESERVED_CEILING

from qiita_control_plane.repositories._sample_helpers import TransientWriteRaceError
from qiita_control_plane.repositories.sequencing_run import (
    PayloadMismatch,
    insert_sequenced_pool,
    insert_sequencing_run,
)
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


class _DeleteAfterInsert:
    """`conn`, except that right after the first `fetchval` (the INSERT) another
    connection deletes and commits the row at `idx` in `table`, so the follow-up read
    finds no row: the window a concurrent delete can land in."""

    def __init__(self, conn, postgres_pool, table: str, idx: int) -> None:
        self._conn = conn
        self._postgres_pool = postgres_pool
        self._table = table
        self._idx = idx
        self._deleted = False

    async def fetchval(self, *args, **kwargs):
        result = await self._conn.fetchval(*args, **kwargs)
        if not self._deleted:
            self._deleted = True
            await self._postgres_pool.execute(
                f"DELETE FROM qiita.{self._table} WHERE idx = $1", self._idx
            )
        return result

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.parametrize("has_preflight", [False, True], ids=["preflightless", "preflight"])
async def test_insert_sequenced_pool_collided_row_deleted_before_read_raises_transient(
    postgres_pool, has_preflight
):
    """The row that the insert collided with is deleted before the follow-up read: a
    TransientWriteRaceError (the routes answer 503), and nothing is written."""
    run_idx, owner_idx = await _seed_run(postgres_pool)
    pool_idx = await free_reserved_pool_idx(postgres_pool)
    blob = b"deleted-preflight" if has_preflight else None
    filename = "d.db" if has_preflight else None
    async with postgres_pool.acquire() as conn:
        await insert_sequenced_pool(
            conn,
            sequencing_run_idx=run_idx,
            run_preflight_blob=blob,
            run_preflight_filename=filename,
            created_by_idx=owner_idx,
            idx=pool_idx,
        )
        with pytest.raises(TransientWriteRaceError):
            await insert_sequenced_pool(
                _DeleteAfterInsert(conn, postgres_pool, "sequenced_pool", pool_idx),
                sequencing_run_idx=run_idx,
                run_preflight_blob=blob,
                run_preflight_filename=filename,
                created_by_idx=owner_idx,
                idx=pool_idx,
            )
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.sequenced_pool WHERE idx = $1", pool_idx
        )
        == 0
    )


async def test_insert_sequencing_run_collided_row_deleted_before_read_raises_transient(
    postgres_pool,
):
    """insert_sequencing_run, the same window: the run that its insert collided with is
    deleted before the follow-up read, a TransientWriteRaceError (the route answers
    503)."""
    run_idx, owner_idx = await _seed_run(postgres_pool)
    instrument_run_id = await postgres_pool.fetchval(
        "SELECT instrument_run_id FROM qiita.sequencing_run WHERE idx = $1", run_idx
    )
    async with postgres_pool.acquire() as conn:
        with pytest.raises(TransientWriteRaceError):
            await insert_sequencing_run(
                _DeleteAfterInsert(conn, postgres_pool, "sequencing_run", run_idx),
                instrument_run_id=instrument_run_id,
                platform="illumina",
                created_by_idx=owner_idx,
            )

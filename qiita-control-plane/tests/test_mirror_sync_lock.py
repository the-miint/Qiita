"""The wait for a lake mirror sync's advisory lock, against a real Postgres: a pool's
`command_timeout` must not end it before the sync's own `lock_timeout` does."""

import dataclasses

import asyncpg
import pytest

from qiita_control_plane.actions import library as lib

pytestmark = pytest.mark.db


async def test_a_sync_waiting_on_a_held_lock_ends_at_lock_timeout_not_command_timeout(
    postgres_url, tmp_path
):
    """With the lock held elsewhere, the sync gives up with LockNotAvailableError (the
    route's 503) once its `lock_timeout` passes, even on a pool whose
    `command_timeout` is shorter, which on its own would cancel the wait with a
    TimeoutError (a 500)."""
    spec = dataclasses.replace(lib._FEATURE_GENOME_SYNC, lock_timeout_ms=2_000)

    async def _unreached(conn, dest):
        raise AssertionError("the rows were written without the lock")

    pool = await asyncpg.create_pool(postgres_url, min_size=2, max_size=2, command_timeout=0.5)
    try:
        async with pool.acquire() as holder, holder.transaction():
            await holder.execute("SELECT pg_advisory_xact_lock($1)", spec.lock_key)
            with pytest.raises(asyncpg.LockNotAvailableError):
                await lib._sync_lake_mirror(
                    pool,
                    spec,
                    dest=tmp_path / "mirror.parquet",
                    write_rows=_unreached,
                    signing_key=b"\x00" * 32,
                    data_plane_url="grpc://unused:1",
                )
    finally:
        await pool.close()

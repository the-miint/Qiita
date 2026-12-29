"""Run a request against a principal that is being deleted."""

import asyncio
from collections.abc import Awaitable, Callable

import asyncpg
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX

from qiita_control_plane.auth.principal_delete import delete_user_principal
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by


async def respond_during_principal_delete[T](
    pool: asyncpg.Pool,
    principal_idx: int,
    request: Callable[[], Awaitable[T]],
    *,
    actor_principal_idx: int = SYSTEM_PRINCIPAL_IDX,
) -> T:
    """Start `request` while an uncommitted delete holds the principal, commit the
    delete once the request waits on it, and return what the request answered. The
    request reads the account as it was until it waits. Fails if it never waits."""
    task = None
    async with pool.acquire() as conn:
        try:
            async with conn.transaction():
                deleted = await delete_user_principal(
                    conn,
                    principal_idx=principal_idx,
                    actor_principal_idx=actor_principal_idx,
                    reason="test",
                )
                assert deleted is not None, f"principal {principal_idx} has no user account"
                task = asyncio.ensure_future(request())
                await asyncio.wait_for(until_blocked_by(pool, conn, task), 10)
                assert not task.done(), "the request ended without waiting for the delete"
            return await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)

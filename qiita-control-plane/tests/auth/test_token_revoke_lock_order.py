"""The token revokes' lock order (`auth.token`): `revoke_token`,
`revoke_principal_tokens` and `revoke_replaced_browser_token` lock the token's
holder before its tokens, the order a delete of the holder's account and a change of
their system role take, so a revoke deadlocks with neither; each refuses to run
outside a transaction, and a sign-in replacing a session of a user being deleted
waits for the delete and finds nothing to revoke."""

import asyncio
from types import SimpleNamespace

import pytest
from qiita_common.auth_constants import AuthEventType, SystemRole, TokenOrigin, TokenRevokeReason

from qiita_control_plane.auth import token as auth_token
from qiita_control_plane.auth.principal_delete import delete_user_principal
from qiita_control_plane.auth.system_role import SystemRoleChange, set_system_role
from qiita_control_plane.auth.token import (
    mint_api_token,
    mint_browser_token,
    revoke_principal_tokens,
    revoke_replaced_browser_token,
    revoke_token,
)
from qiita_control_plane.testing.db_seeds import seed_user_principal
from qiita_control_plane.testing.db_teardown import teardown_principals
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

pytestmark = pytest.mark.db


@pytest.fixture
async def env(postgres_pool):
    """The token holder (`target`), a system_admin (`admin`) who deletes the holder's
    account or changes their role, and a second user (`other`) whose sign-in replaces
    the holder's session."""

    async def user(suffix, role=SystemRole.USER):
        return await seed_user_principal(
            postgres_pool, prefix="token-revoke", suffix=suffix, system_role=role
        )

    ns = SimpleNamespace(
        pool=postgres_pool,
        admin=await user("admin", SystemRole.SYSTEM_ADMIN),
        target=await user("target"),
        other=await user("other"),
    )
    yield ns
    await teardown_principals(postgres_pool, [ns.target, ns.other, ns.admin])


async def _revoke_paused_before_its_event(env, monkeypatch, revoke, concurrent):
    """Run `revoke(conn, token_idx)` in a transaction, held after its token UPDATE and
    before its `token_revoke` event, start `concurrent(other)` in a transaction on a
    second connection, then let the revoke go on once `concurrent` waits for it.
    Answers the revoke's and `concurrent`'s results and the token."""
    revoked_token = await mint_browser_token(
        env.pool, principal_idx=env.target, label="b", scopes=[]
    )
    record = auth_token.record_event_bulk
    reached, release = asyncio.Event(), asyncio.Event()
    revoking = running = None
    async with env.pool.acquire() as conn:

        async def record_once_released(pool_or_conn, **kwargs):
            if pool_or_conn is conn:
                reached.set()
                await release.wait()
            return await record(pool_or_conn, **kwargs)

        monkeypatch.setattr(auth_token, "record_event_bulk", record_once_released)

        async def run_revoke():
            async with conn.transaction():
                return await revoke(conn, revoked_token.token_idx)

        async def run_concurrent():
            async with env.pool.acquire() as other, other.transaction():
                return await concurrent(other)

        try:
            revoking = asyncio.create_task(run_revoke())
            await asyncio.wait_for(reached.wait(), 10)
            running = asyncio.create_task(run_concurrent())
            await asyncio.wait_for(until_blocked_by(env.pool, conn, running), 10)
            release.set()
            revoked, result = await asyncio.wait_for(asyncio.gather(revoking, running), 10)
        finally:
            release.set()
            await cancel_unfinished(revoking, running)
    return revoked, result, revoked_token.token_idx


def _delete_holder(env):
    """`concurrent` for `_revoke_paused_before_its_event`: a delete of the token's
    holder."""

    async def delete(conn):
        return await delete_user_principal(
            conn, principal_idx=env.target, actor_principal_idx=env.admin, reason="r"
        )

    return delete


def _revoke_by(env, path):
    """`revoke` for `_revoke_paused_before_its_event`: `revoke_token` of the token
    (`DELETE /auth/token/{idx}`, the pages' sign-out) for "one token", and
    `revoke_principal_tokens` of the holder's browser tokens
    (`POST /auth/token/revoke-all`, the admin's revokes) for "the holder's tokens".
    Answers whether it revoked the token."""

    async def revoke(conn, token_idx):
        if path == "one token":
            return await revoke_token(
                conn,
                token_idx=token_idx,
                principal_idx=env.target,
                reason=TokenRevokeReason.SELF_REVOKE,
            )
        result = await revoke_principal_tokens(
            conn,
            principal_idx=env.target,
            origin=TokenOrigin.BROWSER,
            actor_principal_idx=env.target,
            reason=TokenRevokeReason.SELF_BULK,
        )
        return token_idx in result.revoked_token_idxs

    return revoke


async def test_a_sign_in_replacing_a_session_does_not_deadlock_with_a_delete_of_its_holder(
    env, monkeypatch
):
    """The sign-in has revoked the session it replaces and not yet written the event
    on the session's holder when the delete of that holder starts. The sign-in locked
    the holder before the token, as the delete does, so the delete waits for it."""

    async def replace(conn, token_idx):
        return await revoke_replaced_browser_token(
            conn, token_idx=token_idx, actor_principal_idx=env.other
        )

    revoked, deleted, token_idx = await _revoke_paused_before_its_event(
        env, monkeypatch, replace, _delete_holder(env)
    )
    assert revoked
    assert deleted is not None
    assert token_idx not in deleted.revoked_token_idxs


@pytest.mark.parametrize("path", ["one token", "the holder's tokens"])
async def test_a_token_revoke_does_not_deadlock_with_a_delete_of_its_holder(env, monkeypatch, path):
    """As for a sign-in replacing a session: `revoke_token` and
    `revoke_principal_tokens` lock the holder before its tokens, so a delete of the
    holder that starts meanwhile waits for them."""
    revoked, deleted, token_idx = await _revoke_paused_before_its_event(
        env, monkeypatch, _revoke_by(env, path), _delete_holder(env)
    )
    assert revoked
    assert deleted is not None
    assert token_idx not in deleted.revoked_token_idxs


@pytest.mark.parametrize("path", ["one token", "the holder's tokens"])
async def test_a_token_revoke_does_not_deadlock_with_a_change_of_its_holders_role(
    env, monkeypatch, path
):
    """A change of the holder's role (`set_system_role`) locks the holder FOR UPDATE
    and then revokes their browser tokens, the order a delete takes, so it waits for
    a revoke that started first, and finds the token revoked."""

    async def change_role(conn):
        return await set_system_role(
            conn,
            principal_idx=env.target,
            role=SystemRole.WET_LAB_ADMIN,
            actor_principal_idx=env.admin,
        )

    revoked, changed, _ = await _revoke_paused_before_its_event(
        env, monkeypatch, _revoke_by(env, path), change_role
    )
    assert revoked
    assert changed == SystemRoleChange(old_role=SystemRole.USER, revoked_token_idxs=[])


@pytest.mark.parametrize(
    "path",
    ["one token", "the holder's tokens", "a replaced session", "a cli token as a replaced session"],
)
async def test_a_token_revoke_outside_a_transaction_is_refused(env, path):
    """The lock on the holder lasts only as long as the caller's transaction. A
    replaced session's revoke is refused before it reads the token, so a token it
    would not revoke is refused too."""
    if path == "a cli token as a replaced session":
        _, token_idx = await mint_api_token(
            env.pool, principal_idx=env.target, label="c", scopes=[], origin=TokenOrigin.CLI
        )
    else:
        minted = await mint_browser_token(env.pool, principal_idx=env.target, label="b", scopes=[])
        token_idx = minted.token_idx
    async with env.pool.acquire() as conn:
        with pytest.raises(RuntimeError, match="outside a transaction"):
            if path == "one token":
                await revoke_token(
                    conn,
                    token_idx=token_idx,
                    principal_idx=env.target,
                    reason=TokenRevokeReason.SELF_REVOKE,
                )
            elif path == "the holder's tokens":
                await revoke_principal_tokens(
                    conn,
                    principal_idx=env.target,
                    origin=TokenOrigin.BROWSER,
                    actor_principal_idx=env.target,
                    reason=TokenRevokeReason.SELF_BULK,
                )
            else:
                await revoke_replaced_browser_token(
                    conn, token_idx=token_idx, actor_principal_idx=env.other
                )
    revoked_at = await env.pool.fetchval(
        "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1", token_idx
    )
    assert revoked_at is None


async def test_a_sign_in_replacing_a_session_of_a_user_being_deleted_revokes_nothing(env):
    """The delete revokes and removes the session itself; the sign-in waits for it
    and finds nothing left to revoke."""
    replaced = await mint_browser_token(env.pool, principal_idx=env.target, label="b", scopes=[])

    async def replace():
        async with env.pool.acquire() as conn, conn.transaction():
            return await revoke_replaced_browser_token(
                conn, token_idx=replaced.token_idx, actor_principal_idx=env.other
            )

    assert await respond_during_principal_delete(env.pool, env.target, replace) is False
    reasons = await env.pool.fetch(
        "SELECT detail->>'reason' AS reason FROM qiita.auth_event"
        " WHERE event_type = $1 AND (detail->>'token_idx')::bigint = $2",
        AuthEventType.TOKEN_REVOKE,
        replaced.token_idx,
    )
    assert [r["reason"] for r in reasons] == [TokenRevokeReason.PRINCIPAL_DELETED]

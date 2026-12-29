"""POST /api/v1/admin/principal/{idx}/delete."""

import asyncio
import json
import secrets
from datetime import UTC, datetime
from types import SimpleNamespace

import asyncpg
import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_ADMIN_PRINCIPAL_DELETE, URL_STUDY_ACCESS
from qiita_common.auth_constants import (
    SYSTEM_PRINCIPAL_IDX,
    AuthEventType,
    Scope,
    SystemRole,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.models import Tier, UploadStatus

from qiita_control_plane.auth import principal_delete
from qiita_control_plane.auth import token as auth_token
from qiita_control_plane.auth.audit import record_event
from qiita_control_plane.auth.principal import resolve_oidc
from qiita_control_plane.auth.principal_delete import (
    DELETED_USER_DISPLAY_NAME,
    DELETED_USER_RETIRE_REASON,
    delete_user_principal,
)
from qiita_control_plane.auth.system_role import SystemRoleChange, set_system_role
from qiita_control_plane.auth.token import (
    mint_api_token,
    mint_browser_token,
    revoke_principal_tokens,
    revoke_replaced_browser_token,
    revoke_token,
)
from qiita_control_plane.testing.db_seeds import (
    seed_bare_reference,
    seed_biosample,
    seed_service_principal,
    seed_study,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    teardown_ena_import_batch,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

pytestmark = pytest.mark.db


@pytest.fixture
async def env(postgres_pool):
    """The app, a system_admin's client, a target user, and a second user who owns
    what the target must not. Teardown sweeps `batches`, `studies` and `biosamples`, then runs
    `cleanup`'s (sql, args) last-in first-out."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.oidc_verifier = None
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )

    async def user(suffix, role=SystemRole.USER):
        return await seed_user_principal(
            postgres_pool, prefix="principal-delete", suffix=suffix, system_role=role
        )

    ns = SimpleNamespace(
        pool=postgres_pool,
        admin=await user("admin", SystemRole.SYSTEM_ADMIN),
        target=await user("target"),
        other=await user("other"),
        cleanup=[],
        studies=[],
        biosamples=[],
        batches=[],
        extra_principals=[],
    )
    token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=ns.admin,
        label="admin",
        scopes=[Scope.ADMIN_USER],
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        ns.client = client
        yield ns
    await teardown_ena_import_batch(postgres_pool, ns.batches)
    await teardown_entity_graph(
        postgres_pool, study_idxs=ns.studies, biosample_idxs=ns.biosamples, prep_sample_idxs=[]
    )
    for sql, args in reversed(ns.cleanup):
        await postgres_pool.execute(sql, *args)
    await teardown_principals(postgres_pool, [ns.target, ns.other, *ns.extra_principals, ns.admin])


async def _delete(env, principal_idx=None, reason="left the lab"):
    idx = env.target if principal_idx is None else principal_idx
    return await env.client.post(
        URL_ADMIN_PRINCIPAL_DELETE.format(principal_idx=idx), json={"reason": reason}
    )


async def _study(env, owner_idx):
    idx = await seed_study(env.pool, owner_idx=owner_idx, title=f"pd-{secrets.token_hex(4)}")
    env.studies.append(idx)
    return idx


async def _user_exists(env):
    return await env.pool.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = $1)", env.target
    )


@pytest.mark.parametrize("role", list(SystemRole))
async def test_delete_removes_the_account_and_keeps_what_it_created(env, role):
    await env.pool.execute(
        "UPDATE qiita.principal SET system_role = $2 WHERE idx = $1", env.target, role
    )
    await env.pool.execute(
        "INSERT INTO qiita.user_identity (principal_idx, issuer, subject) VALUES ($1, 'iss', $2)",
        env.target,
        secrets.token_hex(8),
    )
    _, token_idx = await mint_api_token(
        env.pool,
        principal_idx=env.target,
        label="t",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    viewed, joined = await _study(env, env.other), await _study(env, env.other)
    await seed_study_access(
        env.pool, study_idx=viewed, principal_idx=env.target, access_tier=Tier.VIEWER
    )
    await seed_study_access(
        env.pool, study_idx=joined, principal_idx=env.target, access_tier=Tier.MEMBER
    )
    reference_idx = await seed_bare_reference(env.pool, label="pd", created_by_idx=env.target)
    env.cleanup.append(("DELETE FROM qiita.reference WHERE reference_idx = $1", (reference_idx,)))

    resp = await _delete(env)

    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "principal_idx": env.target,
        "revoked_token_idxs": [token_idx],
        "removed_study_access_count": 2,
    }
    for table in ("user", "user_identity", "api_token", "study_access", "terms_acceptance"):
        left = await env.pool.fetchval(
            f"SELECT count(*) FROM qiita.{table} WHERE principal_idx = $1", env.target
        )
        assert left == 0, table
    principal = await env.pool.fetchrow(
        "SELECT display_name, system_role, retired, retired_by_idx, retire_reason"
        " FROM qiita.principal WHERE idx = $1",
        env.target,
    )
    assert tuple(principal) == (
        DELETED_USER_DISPLAY_NAME,
        SystemRole.USER,
        True,
        env.admin,
        DELETED_USER_RETIRE_REASON,
    )
    assert env.target == await env.pool.fetchval(
        "SELECT created_by_idx FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    event = await env.pool.fetchrow(
        "SELECT actor_principal_idx, detail FROM qiita.auth_event"
        " WHERE principal_idx = $1 AND event_type = $2",
        env.target,
        AuthEventType.PRINCIPAL_DELETED,
    )
    assert event["actor_principal_idx"] == env.admin
    assert json.loads(event["detail"]) == {
        "reason": "left the lab",
        "system_role": role,
        "was_disabled": False,
        "was_retired": False,
        "removed_study_access": [
            {"study_idx": viewed, "access_tier": "viewer"},
            {"study_idx": joined, "access_tier": "member"},
        ],
    }


async def _ticket(env, state, on_success=None):
    action_id = f"pd-{secrets.token_hex(4)}"
    await env.pool.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, '1', 'reference', '{}'::text[], '{}'::jsonb, '{}'::jsonb, '[]'::jsonb,"
        "         1, 1, '1 minute', 'active', 'failed')",
        action_id,
    )
    env.cleanup.append(("DELETE FROM qiita.action WHERE action_id = $1", (action_id,)))
    reference_idx = await seed_bare_reference(env.pool, label="pd")
    env.cleanup.append(("DELETE FROM qiita.reference WHERE reference_idx = $1", (reference_idx,)))
    idx = await env.pool.fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, on_success)"
        " VALUES ($1, '1', $2, 'reference', $3, $4::qiita.work_ticket_state, $5::jsonb)"
        " RETURNING work_ticket_idx",
        action_id,
        env.target,
        reference_idx,
        state,
        json.dumps(on_success) if on_success else None,
    )
    env.cleanup.append(("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", (idx,)))
    return idx


async def _batch(env, state):
    idx = await env.pool.fetchval(
        "INSERT INTO qiita.ena_import_batch (submitted_by_principal_idx) VALUES ($1) RETURNING idx",
        env.target,
    )
    env.batches.append(idx)
    await env.pool.execute(
        "INSERT INTO qiita.ena_import_batch_item (batch_idx, ena_study_accession, state)"
        " VALUES ($1, 'PRJEB1', $2)",
        idx,
        state,
    )
    return idx


async def _block_study_admin(env):
    idx = await _study(env, env.other)
    await seed_study_access(
        env.pool, study_idx=idx, principal_idx=env.target, access_tier=Tier.ADMIN
    )
    return idx


async def _block_pi(env):
    idx = await _study(env, env.other)
    await env.pool.execute(
        "UPDATE qiita.study SET principal_investigator_idx = $2 WHERE idx = $1", idx, env.target
    )
    return idx


async def _block_biosample(env):
    idx = await seed_biosample(env.pool, owner_idx=env.target, created_by_idx=env.other)
    env.biosamples.append(idx)
    return idx


_FOLLOW_ON = {"action_id": "next", "action_version": "1", "action_context": {}}


@pytest.mark.parametrize(
    "kind, block",
    [
        # Owned with no study_access row: ownership alone refuses.
        ("study_owner", lambda env: _study(env, env.target)),
        ("study_admin", _block_study_admin),
        ("study_principal_investigator", _block_pi),
        ("biosample_owner", _block_biosample),
        ("unfinished_work_ticket", lambda env: _ticket(env, "processing")),
        ("unfinished_work_ticket", lambda env: _ticket(env, "completed", _FOLLOW_ON)),
        ("running_ena_import_batch", lambda env: _batch(env, "registered")),
    ],
)
async def test_delete_refused_while_the_user_holds_something(env, kind, block):
    idx = await block(env)
    resp = await _delete(env)
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == "principal_in_use"
    assert detail["blockers"] == {kind: {"count": 1, "idxs": [idx]}}
    assert await _user_exists(env)


async def test_finished_work_does_not_refuse(env):
    await _ticket(env, "completed")
    for column, value in (("follow_on_work_ticket_idx", 1), ("follow_on_error", "refused")):
        idx = await _ticket(env, "completed", _FOLLOW_ON)
        await env.pool.execute(
            f"UPDATE qiita.work_ticket SET {column} = $2 WHERE work_ticket_idx = $1", idx, value
        )
    await _batch(env, "failed")
    resp = await _delete(env)
    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize("status", [UploadStatus.PENDING, UploadStatus.READY])
async def test_uploads_do_not_refuse_and_stay(env, status):
    """No route cancels or removes an upload, so if uploads refused the delete, one that
    nobody uses would refuse it permanently."""
    idx = await env.pool.fetchval(
        "INSERT INTO qiita.upload (created_by_idx, source_filename, status, completed_at)"
        " VALUES ($1, 'reads.fastq.gz', $2, $3) RETURNING upload_idx",
        env.target,
        status,
        None if status == UploadStatus.PENDING else datetime.now(UTC),
    )
    env.cleanup.append(("DELETE FROM qiita.upload WHERE upload_idx = $1", (idx,)))
    resp = await _delete(env)
    assert resp.status_code == 200, resp.text
    kept = await env.pool.fetchrow(
        "SELECT created_by_idx, status, source_filename FROM qiita.upload WHERE upload_idx = $1",
        idx,
    )
    assert tuple(kept) == (env.target, status, "reads.fastq.gz")


@pytest.mark.parametrize("status", ["disabled", "retired"])
async def test_delete_accepts_an_inactive_user(env, status):
    await env.pool.execute(
        f"UPDATE qiita.principal SET {status} = true, {status}_at = '2026-01-01',"
        f" {status}_by_idx = $2, {status.removesuffix('d')}_reason = 'earlier' WHERE idx = $1",
        env.target,
        env.other,
    )
    resp = await _delete(env)
    assert resp.status_code == 200, resp.text
    row = await env.pool.fetchrow(
        "SELECT disabled, retired, retired_by_idx, retire_reason,"
        " retired_at = '2026-01-01' AS kept_date"
        " FROM qiita.principal WHERE idx = $1",
        env.target,
    )
    by = env.other if status == "retired" else env.admin
    assert tuple(row) == (False, True, by, DELETED_USER_RETIRE_REASON, status == "retired")


async def test_the_same_identity_can_log_in_again_as_a_new_user(env):
    identity = SimpleNamespace(
        issuer="https://idp.test",
        subject=secrets.token_hex(8),
        email=f"{secrets.token_hex(4)}@test.local",
    )
    verifier = SimpleNamespace(verify=lambda bearer: identity)
    first = await resolve_oidc(env.pool, verifier, "jwt")
    env.extra_principals.append(first.principal_idx)
    await env.pool.execute(
        "UPDATE qiita.principal SET system_role = 'wet_lab_admin' WHERE idx = $1",
        first.principal_idx,
    )

    resp = await _delete(env, first.principal_idx)
    assert resp.status_code == 200, resp.text
    second = await resolve_oidc(env.pool, verifier, "jwt")
    env.extra_principals.append(second.principal_idx)

    assert second.principal_idx != first.principal_idx
    assert (second.email, second.system_role) == (identity.email, SystemRole.USER)
    assert not second.profile_complete


async def test_delete_refuses_self_system_and_non_users(env):
    assert (await _delete(env, env.admin)).status_code == 403
    assert (await _delete(env, SYSTEM_PRINCIPAL_IDX)).status_code == 403
    service = await seed_service_principal(env.pool, prefix="pd", suffix="svc")
    env.cleanup.append(("DELETE FROM qiita.principal WHERE idx = $1", (service,)))
    env.cleanup.append(("DELETE FROM qiita.service_account WHERE principal_idx = $1", (service,)))
    assert (await _delete(env, service)).status_code == 404
    assert (await _delete(env, 2**62)).status_code == 404
    assert (await _delete(env)).status_code == 200
    assert (await _delete(env)).status_code == 404


async def test_delete_needs_a_reason(env):
    assert (await _delete(env, reason="  ")).status_code == 422
    assert await _user_exists(env)


@pytest.mark.parametrize(
    "role, scope",
    [
        (SystemRole.USER, Scope.ADMIN_USER),
        (SystemRole.WET_LAB_ADMIN, Scope.ADMIN_USER),
        (SystemRole.SYSTEM_ADMIN, Scope.SELF_PROFILE),
    ],
)
async def test_delete_needs_system_admin_and_its_scope(env, role, scope):
    await env.pool.execute(
        "UPDATE qiita.principal SET system_role = $2 WHERE idx = $1", env.other, role
    )
    token, _ = await mint_api_token(
        env.pool,
        principal_idx=env.other,
        label="o",
        scopes=[scope],
        origin=TokenOrigin.CLI,
    )
    resp = await env.client.post(
        URL_ADMIN_PRINCIPAL_DELETE.format(principal_idx=env.target),
        json={"reason": "x"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403
    assert await _user_exists(env)


async def test_delete_waits_for_a_study_being_created_and_then_refuses(env):
    task = None
    async with env.pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            study_idx = await seed_study(conn, owner_idx=env.target, title="pd-race")
            task = asyncio.create_task(_delete(env))
            await asyncio.wait_for(until_blocked_by(env.pool, conn, task), 10)
            assert not task.done()
            await tr.commit()
            env.studies.append(study_idx)
            resp = await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)
    assert resp.status_code == 409
    assert resp.json()["detail"]["blockers"]["study_owner"]["idxs"] == [study_idx]


async def _delete_while_held(env, hold):
    """Run the delete while another transaction holds what `hold(conn)` wrote or
    locked; commit that once the delete waits on it, and return the delete's answer."""
    task = None
    async with env.pool.acquire() as conn:
        try:
            async with conn.transaction():
                await hold(conn)
                task = asyncio.create_task(_delete(env))
                await asyncio.wait_for(until_blocked_by(env.pool, conn, task), 10)
                assert not task.done()
            return await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)


async def test_delete_waits_for_the_ownership_triggers_lock(env):
    """The advisory lock alone: no row of the principal is locked."""
    resp = await _delete_while_held(
        env,
        lambda conn: conn.execute("SELECT pg_advisory_xact_lock_shared($1::bigint)", env.target),
    )
    assert resp.status_code == 200, resp.text


async def test_delete_does_not_deadlock_with_a_study_about_to_be_created(env):
    """The creator holds the trigger's lock and has not named the principal yet: the
    delete waits without holding the row the creator's foreign key needs."""
    task = None
    async with env.pool.acquire() as conn:
        try:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock_shared($1::bigint)", env.target)
                task = asyncio.create_task(_delete(env))
                await asyncio.wait_for(until_blocked_by(env.pool, conn, task), 10)
                study_idx = await seed_study(conn, owner_idx=env.target, title="pd-race")
            env.studies.append(study_idx)
            resp = await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["blockers"]["study_owner"]["idxs"] == [study_idx]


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


async def test_an_admin_deleted_meanwhile_cannot_delete(env):
    """Of two admins deleting each other, the second is refused."""
    resp = await respond_during_principal_delete(
        env.pool, env.admin, lambda: _delete(env), actor_principal_idx=env.other
    )
    assert resp.status_code == 401, resp.text
    assert await _user_exists(env)


async def test_an_admin_demoted_meanwhile_cannot_delete(env):
    resp = await _delete_while_held(
        env,
        lambda conn: conn.execute(
            "UPDATE qiita.principal SET system_role = 'user' WHERE idx = $1", env.admin
        ),
    )
    assert resp.status_code == 403, resp.text
    assert await _user_exists(env)


async def test_a_login_with_a_new_email_records_no_drift_on_a_deleted_account(env):
    subject = secrets.token_hex(8)
    await env.pool.execute(
        "INSERT INTO qiita.user_identity (principal_idx, issuer, subject) VALUES ($1, 'iss', $2)",
        env.target,
        subject,
    )
    identity = SimpleNamespace(issuer="iss", subject=subject, email="new@test.local")
    verifier = SimpleNamespace(verify=lambda bearer: identity)
    with pytest.raises(HTTPException) as exc:
        await respond_during_principal_delete(
            env.pool, env.target, lambda: resolve_oidc(env.pool, verifier, "jwt")
        )
    assert exc.value.status_code == 401
    assert not await env.pool.fetchval(
        "SELECT count(*) FROM qiita.auth_event"
        " WHERE principal_idx = $1 AND event_type = 'email_drift'",
        env.target,
    )


async def test_receipts_and_past_events_keep_the_address(env):
    receipt = await env.pool.fetchval(
        "INSERT INTO qiita.email_receipt (template_name, template_context, recipient_email,"
        "  recipient_principal_idx, subject, body_text, transport)"
        " VALUES ('t', '{}'::jsonb, 'was@test.local', $1, 's', 'b', 'capture') RETURNING idx",
        env.target,
    )
    env.cleanup.append(("DELETE FROM qiita.email_receipt WHERE idx = $1", (receipt,)))
    await record_event(
        env.pool,
        event_type=AuthEventType.EMAIL_DRIFT,
        principal_idx=env.target,
        detail={"outcome": "updated", "from": "was@test.local", "to": "is@test.local"},
    )
    assert (await _delete(env)).status_code == 200
    kept = await env.pool.fetchrow(
        "SELECT (SELECT recipient_email::text FROM qiita.email_receipt WHERE idx = $1),"
        " (SELECT detail->>'from' FROM qiita.auth_event"
        "   WHERE principal_idx = $2 AND event_type = 'email_drift')",
        receipt,
        env.target,
    )
    assert tuple(kept) == ("was@test.local", "was@test.local")


async def test_delete_sees_a_batch_submitted_as_it_starts(env):
    """The principal row lock alone: an ENA batch takes no advisory lock."""

    async def submit(conn):
        env.batch = await conn.fetchval(
            "INSERT INTO qiita.ena_import_batch (submitted_by_principal_idx)"
            " VALUES ($1) RETURNING idx",
            env.target,
        )
        await conn.execute(
            "INSERT INTO qiita.ena_import_batch_item (batch_idx, ena_study_accession)"
            " VALUES ($1, 'PRJEB1')",
            env.batch,
        )
        env.batches.append(env.batch)

    resp = await _delete_while_held(env, submit)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["blockers"]["running_ena_import_batch"]["idxs"] == [env.batch]


async def test_delete_sees_a_grant_raised_to_admin_as_it_starts(env):
    study_idx = await _study(env, env.other)
    await seed_study_access(
        env.pool, study_idx=study_idx, principal_idx=env.target, access_tier=Tier.VIEWER
    )
    resp = await _delete_while_held(
        env,
        lambda conn: conn.execute(
            "UPDATE qiita.study_access SET access_tier = 'admin'"
            " WHERE study_idx = $1 AND principal_idx = $2",
            study_idx,
            env.target,
        ),
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["blockers"]["study_admin"]["idxs"] == [study_idx]


async def test_delete_answers_503_when_the_account_stays_locked(env, monkeypatch):
    monkeypatch.setattr(principal_delete, "_LOCK_TIMEOUT_MS", 100)
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock_shared($1::bigint)", env.target)
        resp = await asyncio.wait_for(_delete(env), 5)
    assert resp.status_code == 503, resp.text
    assert "Retry-After" in resp.headers
    assert await _user_exists(env)


async def test_delete_answers_503_on_a_deadlock(env, monkeypatch):
    async def deadlock(*args, **kwargs):
        raise asyncpg.DeadlockDetectedError("deadlock detected")

    monkeypatch.setattr("qiita_control_plane.routes.admin.delete_user_principal", deadlock)
    resp = await _delete(env)
    assert resp.status_code == 503, resp.text
    assert "Retry-After" in resp.headers


async def test_a_grant_that_waits_for_the_delete_is_refused(env):
    study_idx = await _study(env, env.other)
    email = await env.pool.fetchval(
        "SELECT email FROM qiita.user WHERE principal_idx = $1", env.target
    )
    token, _ = await mint_api_token(
        env.pool,
        principal_idx=env.other,
        label="o",
        scopes=[Scope.STUDY_WRITE],
        origin=TokenOrigin.CLI,
    )
    resp = await respond_during_principal_delete(
        env.pool,
        env.target,
        lambda: env.client.post(
            URL_STUDY_ACCESS.format(study_idx=study_idx),
            json={"email": email, "access_tier": "admin"},
            headers={"Authorization": f"Bearer {token}"},
        ),
    )
    assert resp.status_code == 422, resp.text
    assert not await env.pool.fetchval(
        "SELECT count(*) FROM qiita.study_access WHERE principal_idx = $1", env.target
    )


async def test_refusal_counts_all_and_lists_the_lowest(env, monkeypatch):
    monkeypatch.setattr(principal_delete, "BLOCKER_LIST_LIMIT", 2)
    idxs = [await _study(env, env.target) for _ in range(3)]
    resp = await _delete(env)
    assert resp.json()["detail"]["blockers"] == {
        "study_owner": {"count": 3, "idxs": sorted(idxs)[:2]}
    }

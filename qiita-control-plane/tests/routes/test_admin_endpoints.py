"""Integration tests for /api/v1/admin/*."""

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_AUDIT,
    URL_ADMIN_PRINCIPAL_DELETE,
    URL_ADMIN_PRINCIPAL_DISABLED,
    URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    URL_ADMIN_PRINCIPAL_RETIRED,
    URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS,
    URL_ADMIN_PRINCIPAL_REVOKE_TOKENS,
    URL_ADMIN_PRINCIPAL_SYSTEM_ROLE,
    URL_ADMIN_SERVICE_ACCOUNT,
)
from qiita_common.auth_constants import (
    MSG_PRINCIPAL_NOT_FOUND,
    SYSTEM_PRINCIPAL_IDX,
    AuthEventType,
    Scope,
    SystemRole,
    TokenOrigin,
    TokenRevokeReason,
)

from qiita_control_plane.testing.db_seeds import record_terms_acceptance, seed_service_principal
from qiita_control_plane.testing.db_teardown import teardown_principals
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

pytestmark = pytest.mark.db


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture
async def admin_client(postgres_pool, jwks_harness):
    """App with the resolver wired (no OIDC verifier needed; admin tests use
    PAT-resolved principals)."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.oidc_verifier = None
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
    )
    created: list[int] = []
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        ac._created_principals = created
        yield ac

    await teardown_principals(postgres_pool, created)


async def _seed_human(
    postgres_pool,
    *,
    email: str,
    role: str = SystemRole.USER,
) -> int:
    pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        email,
        role,
        SYSTEM_PRINCIPAL_IDX,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
        " VALUES ($1, $2, 'X', 'Y', 'Z')",
        pidx,
        email,
    )
    await record_terms_acceptance(postgres_pool, pidx)
    return pidx


async def _admin_token(postgres_pool, admin_client) -> str:
    """Seed a fresh system_admin and return a PAT for them with full admin scopes."""
    from qiita_control_plane.auth.token import mint_api_token

    admin_idx = await _seed_human(
        postgres_pool,
        email=f"admin-{id(admin_client)}@example.com",
        role=SystemRole.SYSTEM_ADMIN,
    )
    admin_client._created_principals.append(admin_idx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=admin_idx,
        label="admin-test",
        scopes=[
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_WRITE,
            Scope.ADMIN_USER,
            Scope.ADMIN_SERVICE_ACCOUNT,
            Scope.ADMIN_AUDIT_READ,
        ],
        origin=TokenOrigin.CLI,
    )
    return plaintext, admin_idx


def _track(client, pidx):
    client._created_principals.append(pidx)


def _detail(row) -> dict:
    raw = row["detail"]
    return json.loads(raw) if isinstance(raw, str) else (raw or {})


# ---------------------------------------------------------------------------
# POST /admin/service-accounts
# ---------------------------------------------------------------------------


async def test_post_service_accounts_admin_only(admin_client, postgres_pool):
    """A non-admin token gets 403."""
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(postgres_pool, email="non-admin@example.com")
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="non-admin",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    resp = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {plaintext}"},
        json={"name": "blocked-svc", "scopes": [Scope.FEATURE_MINT]},
    )
    assert resp.status_code == 403


async def test_post_service_accounts_returns_token_once(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json={
            "name": "ok-svc",
            "scopes": [Scope.FEATURE_MINT, Scope.REFERENCE_READ],
        },
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["token"].startswith("qk_")
    assert body["principal_idx"] > 0
    _track(admin_client, body["principal_idx"])

    origin = await postgres_pool.fetchval(
        "SELECT origin FROM qiita.api_token WHERE token_idx = $1", body["token_idx"]
    )
    assert origin == TokenOrigin.SERVICE
    mint_detail = _detail(
        await postgres_pool.fetchrow(
            "SELECT detail FROM qiita.auth_event WHERE event_type = $1 AND principal_idx = $2",
            AuthEventType.TOKEN_MINT,
            body["principal_idx"],
        )
    )
    assert mint_detail["origin"] == TokenOrigin.SERVICE
    assert mint_detail["kind"] == "service_account_initial"


async def test_post_service_accounts_requires_explicit_scopes(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"name": "no-scopes", "scopes": []},
    )
    assert resp.status_code == 422


async def test_post_service_accounts_rejects_scope_outside_service_ceiling(
    admin_client, postgres_pool
):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"name": "evil-svc", "scopes": [Scope.FEATURE_MINT, Scope.ADMIN_USER]},
    )
    assert resp.status_code == 422
    # Flat 422 body (matches /auth/pat shape) — top-level rejected_scopes.
    assert Scope.ADMIN_USER in resp.json()["rejected_scopes"]


async def test_post_service_accounts_duplicate_name_409(admin_client, postgres_pool):
    """A second create with the same name returns 409 with a name-specific
    detail. The detail body is asserted (not just the status) because the
    route's UniqueViolation handler dispatches on the constraint name; if
    that dispatch ever falls through (e.g., the constraint gets renamed in
    a migration), the response would become a 500 and this test catches it."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    payload = {"name": "dup-svc", "scopes": [Scope.FEATURE_MINT]}
    r1 = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json=payload,
    )
    assert r1.status_code == 201
    _track(admin_client, r1.json()["principal_idx"])
    r2 = await admin_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json=payload,
    )
    assert r2.status_code == 409
    assert r2.json()["detail"] == "service account named 'dup-svc' already exists"


# ---------------------------------------------------------------------------
# PATCH /admin/principals/{idx}/disabled
# ---------------------------------------------------------------------------


async def test_patch_principal_disabled_admin_only(admin_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(postgres_pool, email="not-admin@example.com")
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    target = await _seed_human(postgres_pool, email="target@example.com")
    _track(admin_client, target)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {plaintext}"},
        json={"disabled": True, "reason": "test"},
    )
    assert resp.status_code == 403


async def test_patch_principal_disabled_then_enabled_round_trip(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="rt-target@example.com")
    _track(admin_client, target)

    r1 = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True, "reason": "investigation"},
    )
    assert r1.status_code == 204
    state = await postgres_pool.fetchrow(
        "SELECT disabled, disabled_at, disable_reason FROM qiita.principal WHERE idx = $1",
        target,
    )
    assert state["disabled"] is True
    assert state["disable_reason"] == "investigation"

    r2 = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": False},
    )
    assert r2.status_code == 204
    state = await postgres_pool.fetchrow(
        "SELECT disabled, disabled_at, disable_reason FROM qiita.principal WHERE idx = $1",
        target,
    )
    assert state["disabled"] is False
    assert state["disabled_at"] is None
    assert state["disable_reason"] is None


async def test_patch_principal_disabled_requires_reason(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="no-reason@example.com")
    _track(admin_client, target)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True},
    )
    assert resp.status_code == 422


async def test_cannot_disable_system_principal(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=1),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True, "reason": "evil"},
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# PATCH /admin/principals/{idx}/retired
# ---------------------------------------------------------------------------


async def test_patch_principal_retired_revokes_all_tokens(admin_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="will-retire@example.com")
    _track(admin_client, target)
    for i in range(2):
        await mint_api_token(
            postgres_pool,
            principal_idx=target,
            label=f"t{i}",
            scopes=[Scope.SELF_PROFILE],
            origin=TokenOrigin.CLI,
        )
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_RETIRED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"reason": "left lab"},
    )
    assert resp.status_code == 204
    n_active = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1 AND revoked_at IS NULL",
        target,
    )
    assert n_active == 0


async def test_patch_principal_retired_is_terminal(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="term@example.com")
    _track(admin_client, target)
    r1 = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_RETIRED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"reason": "first"},
    )
    assert r1.status_code == 204
    # Trying to disable a retired principal: DB trigger enforces no
    # transition out of retired (CHECK forbids both-true; the route's
    # WHERE clause filters out retired).
    r2 = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True, "reason": "should-fail"},
    )
    assert r2.status_code == 409


async def test_admin_cannot_retire_themselves(admin_client, postgres_pool):
    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_RETIRED.format(principal_idx=admin_idx),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"reason": "self"},
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# PATCH /admin/principals/{idx}/system-role
# ---------------------------------------------------------------------------


async def test_patch_principal_system_role_writes_audit_event(admin_client, postgres_pool):
    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="role-target@example.com")
    _track(admin_client, target)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.WET_LAB_ADMIN, "reason": "promo"},
    )
    assert resp.status_code == 204

    new_role = await postgres_pool.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1", target
    )
    assert new_role == SystemRole.WET_LAB_ADMIN

    rows = await postgres_pool.fetch(
        "SELECT detail, actor_principal_idx FROM qiita.auth_event"
        " WHERE event_type = 'system_role_change' AND principal_idx = $1",
        target,
    )
    assert rows
    detail = _detail(rows[-1])
    assert detail["from"] == SystemRole.USER
    assert detail["to"] == SystemRole.WET_LAB_ADMIN
    assert rows[-1]["actor_principal_idx"] == admin_idx


async def _mint_one_of_each_origin(
    postgres_pool, client, user_idx: int
) -> tuple[dict[TokenOrigin, int], dict[TokenOrigin, int]]:
    """One active token of every origin, each on the kind of principal its mint
    sites give it to: `cli` and `browser` on the user `user_idx`, `service` on a
    fresh service account. Returns the token_idxs and the holders, keyed by
    origin."""
    from qiita_control_plane.auth.token import mint_api_token

    service_account = await seed_service_principal(
        postgres_pool, prefix="each-origin-svc", suffix=str(user_idx)
    )
    _track(client, service_account)
    holder = {
        TokenOrigin.CLI: user_idx,
        TokenOrigin.BROWSER: user_idx,
        TokenOrigin.SERVICE: service_account,
    }
    tokens = {}
    for origin in TokenOrigin:
        _, tokens[origin] = await mint_api_token(
            postgres_pool,
            principal_idx=holder[origin],
            label=f"each-{origin}",
            scopes=[],
            origin=origin,
        )
    return tokens, holder


async def _revoked_token_idxs(postgres_pool, principal_idx: int) -> set[int]:
    rows = await postgres_pool.fetch(
        "SELECT token_idx FROM qiita.api_token WHERE principal_idx = $1 AND revoked_at IS NOT NULL",
        principal_idx,
    )
    return {r["token_idx"] for r in rows}


async def _revoke_events(postgres_pool, principal_idx: int) -> list:
    return await postgres_pool.fetch(
        "SELECT detail, actor_principal_idx FROM qiita.auth_event"
        " WHERE event_type = $1 AND principal_idx = $2 ORDER BY event_idx",
        AuthEventType.TOKEN_REVOKE,
        principal_idx,
    )


async def test_patch_principal_system_role_change_revokes_browser_tokens_only(
    admin_client, postgres_pool
):
    """A change of role revokes the user's browser tokens, one token_revoke event
    each with the admin as actor; the cli tokens stay active."""
    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="role-revoke@example.com")
    _track(admin_client, target)
    tokens, _ = await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.WET_LAB_ADMIN, "reason": "promo"},
    )
    assert resp.status_code == 204

    assert await _revoked_token_idxs(postgres_pool, target) == {tokens[TokenOrigin.BROWSER]}
    events = await _revoke_events(postgres_pool, target)
    assert [(_detail(e), e["actor_principal_idx"]) for e in events] == [
        (
            {
                "token_idx": tokens[TokenOrigin.BROWSER],
                "reason": TokenRevokeReason.SYSTEM_ROLE_CHANGE,
            },
            admin_idx,
        )
    ]


async def test_patch_principal_system_role_unchanged_revokes_nothing(admin_client, postgres_pool):
    """Setting the role the user already holds leaves every token active."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="role-same@example.com")
    _track(admin_client, target)
    await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.USER, "reason": "no-op"},
    )
    assert resp.status_code == 204
    assert await _revoked_token_idxs(postgres_pool, target) == set()
    assert await _revoke_events(postgres_pool, target) == []


async def test_set_system_role_refuses_outside_a_transaction(admin_client, postgres_pool):
    """`set_system_role` raises before it writes when its connection is not in
    a transaction: its role change and revocation must commit together."""
    from qiita_control_plane.auth.system_role import set_system_role

    target = await _seed_human(postgres_pool, email="role-no-tx@example.com")
    _track(admin_client, target)

    async with postgres_pool.acquire() as conn:
        with pytest.raises(RuntimeError, match="called outside a transaction"):
            await set_system_role(
                conn,
                principal_idx=target,
                role=SystemRole.WET_LAB_ADMIN,
                actor_principal_idx=None,
            )
    role = await postgres_pool.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1", target
    )
    assert role == SystemRole.USER


async def test_patch_principal_system_role_unknown_principal_is_404(admin_client, postgres_pool):
    """A PATCH naming no principal answers 404."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    missing = await postgres_pool.fetchval(
        "SELECT coalesce(max(idx), 0) + 1000 FROM qiita.principal"
    )

    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=missing),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.WET_LAB_ADMIN, "reason": "ghost"},
    )
    assert (resp.status_code, resp.json()["detail"]) == (404, MSG_PRINCIPAL_NOT_FOUND)


async def test_set_system_role_direct_db_change_revokes_browser_tokens_only(
    admin_client, postgres_pool, postgres_url
):
    """`qiita-admin set-system-role`'s direct-database path revokes the user's
    browser tokens on a change of role, one token_revoke event each with no
    actor; its cli tokens stay active."""
    from qiita_control_plane.cli.admin.role import _set_system_role

    email = "direct-role-revoke@example.com"
    target = await _seed_human(postgres_pool, email=email)
    _track(admin_client, target)
    tokens, _ = await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    idx, revoked = await _set_system_role(postgres_url, email, SystemRole.WET_LAB_ADMIN)

    assert (idx, revoked) == (target, [tokens[TokenOrigin.BROWSER]])
    role = await postgres_pool.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1", target
    )
    assert role == SystemRole.WET_LAB_ADMIN
    assert await _revoked_token_idxs(postgres_pool, target) == {tokens[TokenOrigin.BROWSER]}
    events = await _revoke_events(postgres_pool, target)
    assert [(_detail(e), e["actor_principal_idx"]) for e in events] == [
        (
            {
                "token_idx": tokens[TokenOrigin.BROWSER],
                "reason": TokenRevokeReason.SYSTEM_ROLE_CHANGE,
            },
            None,
        )
    ]


async def test_set_system_role_direct_db_unchanged_revokes_nothing(
    admin_client, postgres_pool, postgres_url
):
    from qiita_control_plane.cli.admin.role import _set_system_role

    email = "direct-role-same@example.com"
    target = await _seed_human(postgres_pool, email=email)
    _track(admin_client, target)
    await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    assert await _set_system_role(postgres_url, email, SystemRole.USER) == (target, [])
    assert await _revoked_token_idxs(postgres_pool, target) == set()
    assert await _revoke_events(postgres_pool, target) == []


async def _role_change_behind_a_held_one(postgres_pool, target: int, second_change) -> object:
    """Change `target` to wet_lab_admin on a connection of its own and hold that
    uncommitted while `second_change()` starts; commit once the second waits on
    it, then return the second's result."""
    async with postgres_pool.acquire() as first:
        task, committed = None, False
        first_tr = first.transaction()
        await first_tr.start()
        try:
            await first.execute("SELECT 1 FROM qiita.principal WHERE idx = $1 FOR UPDATE", target)
            await first.execute(
                "UPDATE qiita.principal SET system_role = $1 WHERE idx = $2",
                SystemRole.WET_LAB_ADMIN,
                target,
            )
            task = asyncio.create_task(second_change())
            await asyncio.wait_for(until_blocked_by(postgres_pool, first, task), timeout=10)
            assert not task.done()
            await first_tr.commit()
            committed = True
            return await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await first_tr.rollback()


async def test_patch_principal_system_role_reads_the_role_a_concurrent_change_wrote(
    admin_client, postgres_pool
):
    """Two role changes at once: the second reads the role the first wrote. The
    first makes the user a wet_lab_admin; the second sets `user`, which is then a
    change, so it records `from: wet_lab_admin` and revokes the browser token."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="role-race@example.com")
    _track(admin_client, target)
    tokens, _ = await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    resp = await _role_change_behind_a_held_one(
        postgres_pool,
        target,
        lambda: admin_client.patch(
            URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
            headers={"Authorization": f"Bearer {admin_token}"},
            json={"system_role": SystemRole.USER, "reason": "back"},
        ),
    )

    assert resp.status_code == 204
    role_events = await postgres_pool.fetch(
        "SELECT detail FROM qiita.auth_event WHERE event_type = $1 AND principal_idx = $2",
        AuthEventType.SYSTEM_ROLE_CHANGE,
        target,
    )
    assert [_detail(e) for e in role_events] == [
        {"from": SystemRole.WET_LAB_ADMIN, "to": SystemRole.USER, "reason": "back"}
    ]
    assert await _revoked_token_idxs(postgres_pool, target) == {tokens[TokenOrigin.BROWSER]}


async def test_set_system_role_direct_db_reads_the_role_a_concurrent_change_wrote(
    admin_client, postgres_pool, postgres_url
):
    """As the PATCH route test above, through `qiita-admin set-system-role`'s
    direct-database path: the second change sees wet_lab_admin and revokes."""
    from qiita_control_plane.cli.admin.role import _set_system_role

    email = "direct-role-race@example.com"
    target = await _seed_human(postgres_pool, email=email)
    _track(admin_client, target)
    tokens, _ = await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    result = await _role_change_behind_a_held_one(
        postgres_pool,
        target,
        lambda: _set_system_role(postgres_url, email, SystemRole.USER),
    )

    assert result == (target, [tokens[TokenOrigin.BROWSER]])
    assert await _revoked_token_idxs(postgres_pool, target) == {tokens[TokenOrigin.BROWSER]}


async def test_patch_principal_system_role_refuses_self(admin_client, postgres_pool):
    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=admin_idx),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.USER, "reason": "oops"},
    )
    assert resp.status_code == 403
    role = await postgres_pool.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1", admin_idx
    )
    assert role == SystemRole.SYSTEM_ADMIN


async def test_patch_principal_system_role_admin_only(admin_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(postgres_pool, email="not-admin-role@example.com")
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    target = await _seed_human(postgres_pool, email="rt2@example.com")
    _track(admin_client, target)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {plaintext}"},
        json={"system_role": SystemRole.SYSTEM_ADMIN},
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# POST /admin/principal/lookup-by-email
# ---------------------------------------------------------------------------


async def _lookup(client, token, email):
    return await client.post(
        URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
        headers={"Authorization": f"Bearer {token}"},
        json={"email": email},
    )


async def test_lookup_principal_by_email_case_insensitive(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="lookup-target@example.com")
    _track(admin_client, target)
    resp = await _lookup(admin_client, admin_token, "Lookup-Target@Example.com")
    assert resp.status_code == 200
    assert resp.json() == {
        "principal_idx": target,
        "system_role": SystemRole.USER,
        "disabled": False,
        "retired": False,
    }


async def test_lookup_principal_by_email_unknown_is_404(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await _lookup(admin_client, admin_token, "never-logged-in@example.com")
    assert resp.status_code == 404


async def test_lookup_principal_by_email_rejects_malformed_email(admin_client, postgres_pool):
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    resp = await _lookup(admin_client, admin_token, "a\x00b@x.org")
    assert resp.status_code == 422


async def test_lookup_principal_by_email_requires_admin_user_scope(admin_client, postgres_pool):
    """A system_admin whose token lacks admin:user is refused on the scope alone."""
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(
        postgres_pool, email="narrow-admin@example.com", role=SystemRole.SYSTEM_ADMIN
    )
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    resp = await _lookup(admin_client, plaintext, "narrow-admin@example.com")
    assert resp.status_code == 403
    assert resp.json()["detail"].startswith("missing required scope 'admin:user'")


async def test_lookup_principal_by_email_requires_system_admin_role(admin_client, postgres_pool):
    """A wet_lab_admin whose token carries admin:user is refused on the role alone.

    The resolver intersects the token with the role's ceiling, which drops
    admin:user, so both guards would refuse this caller.
    """
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(
        postgres_pool, email="wla-lookup@example.com", role=SystemRole.WET_LAB_ADMIN
    )
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.ADMIN_USER],
        origin=TokenOrigin.CLI,
    )
    resp = await _lookup(admin_client, plaintext, "wla-lookup@example.com")
    assert resp.status_code == 403
    # The scope guard would also 403 here, with a different detail; the detail
    # is what shows the role guard answered.
    assert resp.json()["detail"].startswith("requires system_role")


# ---------------------------------------------------------------------------
# GET /admin/audit
# ---------------------------------------------------------------------------


async def test_get_audit_log_admin_only(admin_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(postgres_pool, email="audit-blocked@example.com")
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    resp = await admin_client.get(
        URL_ADMIN_AUDIT,
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 403


async def test_get_audit_log_filters(admin_client, postgres_pool):
    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="audit-target@example.com")
    _track(admin_client, target)
    # Generate some events: role change, disable, enable.
    await admin_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.WET_LAB_ADMIN},
    )
    await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True, "reason": "x"},
    )
    # Filtered by event_type.
    resp = await admin_client.get(
        URL_ADMIN_AUDIT,
        headers={"Authorization": f"Bearer {admin_token}"},
        params={"event_type": "system_role_change", "principal_idx": target},
    )
    assert resp.status_code == 200, resp.text
    rows = resp.json()
    assert all(r["event_type"] == "system_role_change" for r in rows)
    assert all(r["principal_idx"] == target for r in rows)


# ---------------------------------------------------------------------------
# POST /admin/principal/{idx}/revoke-all-tokens
# POST /admin/principal/{idx}/revoke-tokens?origin=
# ---------------------------------------------------------------------------

# Both admin revoke routes, with the query each needs, for the checks they share
# (role, scope policy, 404, rollback).
_ADMIN_REVOKE_ROUTES = [
    pytest.param(URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS, None, id="revoke-all-tokens"),
    pytest.param(
        URL_ADMIN_PRINCIPAL_REVOKE_TOKENS, {"origin": TokenOrigin.CLI}, id="revoke-tokens"
    ),
]


@pytest.mark.parametrize(("url", "params"), _ADMIN_REVOKE_ROUTES)
async def test_revoke_all_tokens_admin_only(admin_client, postgres_pool, url, params):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_human(postgres_pool, email="revoke-blocked@example.com")
    _track(admin_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="x",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    target = await _seed_human(postgres_pool, email="rt-target@example.com")
    _track(admin_client, target)
    resp = await admin_client.post(
        url.format(principal_idx=target),
        params=params,
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 403


@pytest.mark.parametrize(("url", "params"), _ADMIN_REVOKE_ROUTES)
async def test_revoke_all_tokens_requires_admin_service_accounts_for_service_target(
    admin_client, postgres_pool, url, params
):
    """An admin token with admin:users but NOT admin:service_accounts
    cannot bulk-revoke tokens for a service-account-kind target."""
    from qiita_control_plane.auth.token import mint_api_token

    # Fresh admin with admin:users but explicitly NOT admin:service_accounts.
    admin_idx = await _seed_human(
        postgres_pool,
        email="narrow-admin@example.com",
        role=SystemRole.SYSTEM_ADMIN,
    )
    _track(admin_client, admin_idx)
    narrow_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=admin_idx,
        label="narrow",
        scopes=[
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_WRITE,
            Scope.ADMIN_USER,
            # admin:service_accounts intentionally absent
            Scope.ADMIN_AUDIT_READ,
        ],
        origin=TokenOrigin.CLI,
    )

    # Service-account target.
    svc_idx = await seed_service_principal(postgres_pool, prefix="narrow-svc", suffix="target")
    _track(admin_client, svc_idx)

    resp = await admin_client.post(
        url.format(principal_idx=svc_idx),
        params=params,
        headers={"Authorization": f"Bearer {narrow_token}"},
    )
    assert resp.status_code == 403
    assert Scope.ADMIN_SERVICE_ACCOUNT in resp.json()["detail"]


@pytest.mark.parametrize(("url", "params"), _ADMIN_REVOKE_ROUTES)
async def test_revoke_all_tokens_requires_admin_users_for_user_target(
    admin_client, postgres_pool, url, params
):
    """Symmetric: admin:service_accounts alone is not enough for a user target."""
    from qiita_control_plane.auth.token import mint_api_token

    admin_idx = await _seed_human(
        postgres_pool,
        email="svc-only-admin@example.com",
        role=SystemRole.SYSTEM_ADMIN,
    )
    _track(admin_client, admin_idx)
    narrow_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=admin_idx,
        label="svc-only",
        scopes=[
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            # admin:users intentionally absent
            Scope.ADMIN_SERVICE_ACCOUNT,
        ],
        origin=TokenOrigin.CLI,
    )

    user_target = await _seed_human(
        postgres_pool,
        email="narrow-user-target@example.com",
    )
    _track(admin_client, user_target)

    resp = await admin_client.post(
        url.format(principal_idx=user_target),
        params=params,
        headers={"Authorization": f"Bearer {narrow_token}"},
    )
    assert resp.status_code == 403
    assert Scope.ADMIN_USER in resp.json()["detail"]


@pytest.mark.parametrize(("url", "params"), _ADMIN_REVOKE_ROUTES)
async def test_revoke_all_tokens_unknown_principal_404(admin_client, postgres_pool, url, params):
    """A principal_idx with no principal row answers 404 and records no event."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    missing = await postgres_pool.fetchval(
        "SELECT coalesce(max(idx), 0) + 1000 FROM qiita.principal"
    )
    resp = await admin_client.post(
        url.format(principal_idx=missing),
        params=params,
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"] == MSG_PRINCIPAL_NOT_FOUND
    assert await _revoke_events(postgres_pool, missing) == []


async def test_revoke_all_tokens_revokes_all_active_and_skips_revoked(admin_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="bulk-revoke@example.com")
    _track(admin_client, target)
    # Two active tokens, of two origins: without `?origin=` every origin is revoked.
    _, t1 = await mint_api_token(
        postgres_pool, principal_idx=target, label="a", scopes=[], origin=TokenOrigin.CLI
    )
    _, t2 = await mint_api_token(
        postgres_pool, principal_idx=target, label="b", scopes=[], origin=TokenOrigin.BROWSER
    )
    # One pre-revoked token: counted without `?origin=`.
    _, t3 = await mint_api_token(
        postgres_pool, principal_idx=target, label="pre", scopes=[], origin=TokenOrigin.CLI
    )
    await postgres_pool.execute(
        "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1",
        t3,
    )

    resp = await admin_client.post(
        URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert set(body["revoked_token_idxs"]) == {t1, t2}
    assert body["already_revoked_count"] == 1

    # All three are now revoked.
    n_active = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1 AND revoked_at IS NULL",
        target,
    )
    assert n_active == 0

    # One token_revoke event per newly-revoked token (not for already-revoked).
    rows = await postgres_pool.fetch(
        "SELECT detail FROM qiita.auth_event"
        " WHERE event_type = 'token_revoke' AND principal_idx = $1"
        "   AND actor_principal_idx = $2",
        target,
        admin_idx,
    )
    revoked_in_audit = [_detail(r)["token_idx"] for r in rows]
    assert set(revoked_in_audit) == {t1, t2}


@pytest.mark.parametrize("origin", list(TokenOrigin))
async def test_revoke_tokens_with_origin_revokes_only_that_origin(
    admin_client, postgres_pool, origin
):
    """`revoke-tokens?origin=` revokes only the target's active tokens of that origin, and
    `already_revoked_count` counts only that origin's earlier revocations. The
    request goes to both the user (holding `cli` and `browser` tokens) and the
    service account (holding `service` ones); the one that holds no token of
    `origin` keeps every token."""
    from qiita_control_plane.auth.token import mint_api_token

    admin_token, admin_idx = await _admin_token(postgres_pool, admin_client)
    user = await _seed_human(postgres_pool, email=f"origin-revoke-{origin}@example.com")
    _track(admin_client, user)
    active, holder = await _mint_one_of_each_origin(postgres_pool, admin_client, user)
    # One earlier-revoked token of every origin, on its holder, so the user's
    # count over every origin (2) differs from its count over one (1).
    for pre_origin in TokenOrigin:
        _, pre = await mint_api_token(
            postgres_pool,
            principal_idx=holder[pre_origin],
            label=f"pre-{pre_origin}",
            scopes=[],
            origin=pre_origin,
        )
        await postgres_pool.execute(
            "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1", pre
        )

    for target in sorted(set(holder.values())):
        revoked_before = await _revoked_token_idxs(postgres_pool, target)
        holds_origin = holder[origin] == target
        expected = [active[origin]] if holds_origin else []
        resp = await admin_client.post(
            URL_ADMIN_PRINCIPAL_REVOKE_TOKENS.format(principal_idx=target),
            params={"origin": origin},
            headers={"Authorization": f"Bearer {admin_token}"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "revoked_token_idxs": expected,
            "already_revoked_count": 1 if holds_origin else 0,
        }
        assert await _revoked_token_idxs(postgres_pool, target) == revoked_before | set(expected)
        events = await _revoke_events(postgres_pool, target)
        assert [(_detail(e), e["actor_principal_idx"]) for e in events] == [
            ({"token_idx": tidx, "reason": TokenRevokeReason.ADMIN_BULK}, admin_idx)
            for tidx in expected
        ]


@pytest.mark.parametrize(
    "params", [{}, {"origin": "pat"}], ids=["origin-missing", "origin-unknown"]
)
async def test_revoke_tokens_refuses_without_a_known_origin(admin_client, postgres_pool, params):
    """`revoke-tokens` without `origin`, or with one that is not a TokenOrigin,
    answers 422 and revokes nothing."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="origin-refused@example.com")
    _track(admin_client, target)
    await _mint_one_of_each_origin(postgres_pool, admin_client, target)

    resp = await admin_client.post(
        URL_ADMIN_PRINCIPAL_REVOKE_TOKENS.format(principal_idx=target),
        params=params,
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert resp.status_code == 422
    assert await _revoked_token_idxs(postgres_pool, target) == set()
    assert await _revoke_events(postgres_pool, target) == []


async def test_revoke_all_tokens_takes_no_origin(admin_client, postgres_pool):
    """`revoke-all-tokens` has no `origin` parameter: a request that sends one
    still revokes every token of the target."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="all-ignores-origin@example.com")
    _track(admin_client, target)
    active, holder = await _mint_one_of_each_origin(postgres_pool, admin_client, target)
    on_target = {active[o] for o in TokenOrigin if holder[o] == target}

    resp = await admin_client.post(
        URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS.format(principal_idx=target),
        params={"origin": TokenOrigin.BROWSER},
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert resp.status_code == 200, resp.text
    assert set(resp.json()["revoked_token_idxs"]) == on_target
    assert await _revoked_token_idxs(postgres_pool, target) == on_target


# ---------------------------------------------------------------------------
# Atomicity: primary write rolls back if audit insert fails
# ---------------------------------------------------------------------------


async def test_patch_principal_disabled_rolls_back_when_audit_fails(
    admin_client, postgres_pool, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the UPDATE that disabled the principal
    must roll back so disabled=true and audit-missing never both hold."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="rollback-disabled@example.com")
    _track(admin_client, target)

    monkeypatch.setattr("qiita_control_plane.routes.admin.record_event", audit_failure)

    resp = await fail_safe_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"disabled": True, "reason": "test"},
    )

    state = await postgres_pool.fetchrow(
        "SELECT disabled, disabled_at, disable_reason FROM qiita.principal WHERE idx = $1",
        target,
    )
    actual = (resp.status_code, dict(state))
    expected = (500, {"disabled": False, "disabled_at": None, "disable_reason": None})
    assert actual == expected


async def test_patch_principal_retired_rolls_back_when_audit_fails(
    admin_client, postgres_pool, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the UPDATE that retired the principal
    must roll back."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="rollback-retired@example.com")
    _track(admin_client, target)

    monkeypatch.setattr("qiita_control_plane.routes.admin.record_event", audit_failure)

    resp = await fail_safe_client.patch(
        URL_ADMIN_PRINCIPAL_RETIRED.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"reason": "test rollback"},
    )

    state = await postgres_pool.fetchrow(
        "SELECT retired, retired_at, retire_reason FROM qiita.principal WHERE idx = $1",
        target,
    )
    actual = (resp.status_code, dict(state))
    expected = (500, {"retired": False, "retired_at": None, "retire_reason": None})
    assert actual == expected


async def test_patch_principal_system_role_rolls_back_when_audit_fails(
    admin_client, postgres_pool, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the UPDATE that changed system_role must
    roll back so the recorded role and the audit detail never disagree, and so
    must the revocation of the user's browser token, which precedes the failing
    audit write: the revocation runs and revokes the token, and afterwards the
    token is active and no `token_revoke` event for it remains."""
    from qiita_control_plane.auth import system_role
    from qiita_control_plane.auth.token import mint_api_token

    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="rollback-role@example.com")
    _track(admin_client, target)
    _, browser_token = await mint_api_token(
        postgres_pool,
        principal_idx=target,
        label="rollback-role-browser",
        scopes=[],
        origin=TokenOrigin.BROWSER,
    )

    revoked_in_transaction: list[int] = []
    revoke = system_role.revoke_browser_tokens_on_role_change

    async def _recording_revoke(conn, **kwargs):
        result = await revoke(conn, **kwargs)
        revoked_in_transaction.extend(result.revoked_token_idxs)
        return result

    monkeypatch.setattr(system_role, "revoke_browser_tokens_on_role_change", _recording_revoke)
    monkeypatch.setattr("qiita_control_plane.routes.admin.record_event", audit_failure)

    resp = await fail_safe_client.patch(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=target),
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"system_role": SystemRole.WET_LAB_ADMIN, "reason": "promo"},
    )

    role = await postgres_pool.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1",
        target,
    )
    browser_revoked_at = await postgres_pool.fetchval(
        "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1", browser_token
    )
    browser_revoke_events = [
        e
        for e in await _revoke_events(postgres_pool, target)
        if _detail(e).get("token_idx") == browser_token
    ]
    actual = (
        resp.status_code,
        revoked_in_transaction,
        role,
        browser_revoked_at,
        browser_revoke_events,
    )
    expected = (500, [browser_token], SystemRole.USER, None, [])
    assert actual == expected


@pytest.mark.parametrize(("url", "params"), _ADMIN_REVOKE_ROUTES)
async def test_revoke_all_tokens_rolls_back_when_audit_fails(
    admin_client, postgres_pool, monkeypatch, audit_failure, fail_safe_client, url, params
):
    """If the bulk audit insert fails, the token revocations must roll back."""
    from qiita_control_plane.auth.token import mint_api_token

    admin_token, _ = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(postgres_pool, email="rollback-bulk@example.com")
    _track(admin_client, target)
    for i in range(2):
        await mint_api_token(
            postgres_pool,
            principal_idx=target,
            label=f"t{i}",
            scopes=[Scope.SELF_PROFILE],
            origin=TokenOrigin.CLI,
        )

    monkeypatch.setattr("qiita_control_plane.auth.token.record_event_bulk", audit_failure)

    resp = await fail_safe_client.post(
        url.format(principal_idx=target),
        params=params,
        headers={"Authorization": f"Bearer {admin_token}"},
    )

    n_active = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1 AND revoked_at IS NULL",
        target,
    )
    actual = (resp.status_code, n_active)
    expected = (500, 2)
    assert actual == expected


async def test_post_service_account_rolls_back_when_audit_fails(
    admin_client, postgres_pool, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the principal + service_account + api_token
    writes must all roll back so no orphaned row outlives the failed audit."""
    admin_token, _ = await _admin_token(postgres_pool, admin_client)

    monkeypatch.setattr("qiita_control_plane.routes.admin.record_event", audit_failure)

    # Attempt create with a unique name so the post-state query can isolate
    # any row that would survive a broken rollback.
    resp = await fail_safe_client.post(
        URL_ADMIN_SERVICE_ACCOUNT,
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"name": "rollback-svc", "scopes": [Scope.FEATURE_MINT]},
    )

    # Count rows across all three tables the route writes into; service_account
    # and principal are queried by the attempted name, api_token by FK join
    # back to that principal. All three must be zero if the tx rolled back.
    state = await postgres_pool.fetchrow(
        "SELECT"
        " (SELECT count(*) FROM qiita.principal"
        "    WHERE display_name = $1) AS principal_count,"
        " (SELECT count(*) FROM qiita.service_account"
        "    WHERE name = $1) AS service_account_count,"
        " (SELECT count(*) FROM qiita.api_token at"
        "    JOIN qiita.principal p ON p.idx = at.principal_idx"
        "    WHERE p.display_name = $1) AS api_token_count",
        "rollback-svc",
    )
    actual = (resp.status_code, dict(state))
    expected = (
        500,
        {"principal_count": 0, "service_account_count": 0, "api_token_count": 0},
    )
    assert actual == expected


_STANDING_CHANGES = [
    pytest.param(URL_ADMIN_PRINCIPAL_DISABLED, {"disabled": True, "reason": "r"}, id="disable"),
    pytest.param(URL_ADMIN_PRINCIPAL_RETIRED, {"reason": "r"}, id="retire"),
    pytest.param(
        URL_ADMIN_PRINCIPAL_SYSTEM_ROLE, {"system_role": "user", "reason": "r"}, id="role"
    ),
]
_STANDING_SQL = "SELECT system_role, disabled, retired FROM qiita.principal WHERE idx = $1"


@pytest.mark.parametrize("url, body", _STANDING_CHANGES)
@pytest.mark.parametrize(
    "removed, expected",
    [
        ("retired = true, retired_at = now(), retired_by_idx = 1", 401),
        ("disabled = true, disabled_at = now(), disabled_by_idx = 1", 401),
        ("system_role = 'user'", 403),
    ],
    ids=["retired", "disabled", "demoted"],
)
async def test_an_admin_who_loses_standing_meanwhile_changes_nobody(
    admin_client, postgres_pool, url, body, removed, expected
):
    """The other admin's uncommitted change of the actor is waited for, then seen."""
    token, admin_idx = await _admin_token(postgres_pool, admin_client)
    target = await _seed_human(
        postgres_pool, email="standing@example.com", role=SystemRole.SYSTEM_ADMIN
    )
    _track(admin_client, target)
    before = await postgres_pool.fetchrow(_STANDING_SQL, target)
    task = None
    async with postgres_pool.acquire() as conn:
        try:
            async with conn.transaction():
                await conn.execute(
                    f"UPDATE qiita.principal SET {removed} WHERE idx = $1", admin_idx
                )
                task = asyncio.create_task(
                    admin_client.patch(
                        url.format(principal_idx=target),
                        headers={"Authorization": f"Bearer {token}"},
                        json=body,
                    )
                )
                await asyncio.wait_for(until_blocked_by(postgres_pool, conn, task), 10)
                assert not task.done()
            resp = await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)
    assert resp.status_code == expected, resp.text
    assert await postgres_pool.fetchrow(_STANDING_SQL, target) == before


@pytest.mark.parametrize(
    "method, url, body, done",
    [
        *[pytest.param("PATCH", *p.values, 204, id=p.id) for p in _STANDING_CHANGES],
        pytest.param("POST", URL_ADMIN_PRINCIPAL_DELETE, {"reason": "r"}, 200, id="delete"),
    ],
)
async def test_two_admins_removing_each_other_leave_one(
    admin_client, postgres_pool, monkeypatch, method, url, body, done
):
    """Both have passed the check of their own standing before either changes the other."""
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.routes import admin

    first_token, first = await _admin_token(postgres_pool, admin_client)
    second = await _seed_human(
        postgres_pool, email="crossing@example.com", role=SystemRole.SYSTEM_ADMIN
    )
    _track(admin_client, second)
    second_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=second,
        label="crossing",
        scopes=[Scope.ADMIN_USER],
        origin=TokenOrigin.CLI,
    )
    both_checked = asyncio.Barrier(2)
    hold = admin.hold_acting_admin

    async def hold_then_meet(conn, actor):
        await hold(conn, actor)
        await both_checked.wait()

    monkeypatch.setattr(admin, "hold_acting_admin", hold_then_meet)

    def change(token, target):
        return admin_client.request(
            method,
            url.format(principal_idx=target),
            headers={"Authorization": f"Bearer {token}"},
            json=body,
        )

    responses = await asyncio.wait_for(
        asyncio.gather(change(first_token, second), change(second_token, first)), 20
    )
    assert sorted(r.status_code for r in responses) == [done, 503]
    assert all("Retry-After" in r.headers for r in responses if r.status_code == 503)
    standing = [await postgres_pool.fetchrow(_STANDING_SQL, idx) for idx in (first, second)]
    active = [s for s in standing if tuple(s) == (SystemRole.SYSTEM_ADMIN, False, False)]
    assert len(active) == 1


@pytest.mark.parametrize("disabled, expected", [(True, 403), (False, 204)])
async def test_admin_cannot_disable_themselves(admin_client, postgres_pool, disabled, expected):
    """Setting `disabled=false` on oneself stays the no-op it is on any active principal."""
    token, admin_idx = await _admin_token(postgres_pool, admin_client)
    resp = await admin_client.patch(
        URL_ADMIN_PRINCIPAL_DISABLED.format(principal_idx=admin_idx),
        headers={"Authorization": f"Bearer {token}"},
        json={"disabled": disabled, "reason": "self"},
    )
    assert resp.status_code == expected
    assert not (await postgres_pool.fetchrow(_STANDING_SQL, admin_idx))["disabled"]

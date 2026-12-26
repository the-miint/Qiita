"""Auth boundary matrix for guarded routes.

Every guarded route is exercised against the standard negative-case set:
    (no_auth, 401) — no Authorization header
    (wrong_role / wrong_kind, 403) — authenticated but wrong role/kind
    (wrong_scope, 403) — authenticated but token lacks required scope
    (disabled_principal, 401) — principal disabled at the resolver layer
    (revoked_token, 401) — token revoked after issue
    (expired_token, 401) — token expires_at in the past

GET /api/v1/reference/{id} is anonymous-OK by design and is excluded
from the matrix; its dedicated coverage (anonymous=200, authenticated=200)
lives at the bottom of this file.
"""

import secrets
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_DOGET,
    URL_REFERENCE_PREFIX,
    URL_USER_ME,
)
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole, TokenOrigin
from qiita_common.models import ReferenceStatus

from qiita_control_plane.testing.db_seeds import record_terms_acceptance

pytestmark = pytest.mark.db


def _unique_suffix(human_label: str) -> str:
    """Combine a readable label with a random component so reruns of the
    same test don't collide on UNIQUE constraints (user.email,
    service_account.name)."""
    return f"{human_label}-{secrets.token_hex(4)}"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture
async def boundary_client(postgres_pool):
    """Bare client — tests pass their own Authorization header per case.

    Settings is initialized because routes/reference.py routes pull
    `get_flight_signing_key` (and one pulls `get_data_plane_url`) before the auth
    guard runs; without it those routes 500 instead of 401/403.
    """
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="grpc://localhost:50051",
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac


async def _seed_human_with_token(
    postgres_pool,
    *,
    system_role: str,
    scopes: list[str],
    profile_complete: bool = True,
    suffix: str | None = None,
    expires_at: datetime | None = None,
    disabled: bool = False,
    revoked: bool = False,
):
    """Seed a fresh human + mint a PAT with the given shape.

    The principal is created per-call with a unique display_name so tests
    don't collide on email uniqueness across the session. Returns the token
    plaintext and the principal_idx.
    """
    from qiita_control_plane.auth.token import mint_api_token

    # Always append a random component so reruns of the same test don't
    # collide on user.email (UNIQUE).
    base = suffix or f"{datetime.now(UTC).timestamp() * 1e6:.0f}"
    display_name = f"boundary-{_unique_suffix(base)}"
    email = f"{display_name}@example.com"
    async with postgres_pool.acquire() as conn:
        async with conn.transaction():
            pidx = await conn.fetchval(
                "INSERT INTO qiita.principal"
                "  (display_name, system_role, created_by_idx)"
                " VALUES ($1, $2, $3) RETURNING idx",
                display_name,
                system_role,
                SYSTEM_PRINCIPAL_IDX,
            )
            if profile_complete:
                await conn.execute(
                    "INSERT INTO qiita.user"
                    "  (principal_idx, email, affiliation, address, phone)"
                    " VALUES ($1, $2, 'X', 'Y', 'Z')",
                    pidx,
                    email,
                )
                await record_terms_acceptance(conn, pidx)
            else:
                await conn.execute(
                    "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                    pidx,
                    email,
                )
                await record_terms_acceptance(conn, pidx)
    plaintext, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="boundary-test",
        scopes=scopes,
        expires_at=expires_at,
        origin=TokenOrigin.CLI,
    )
    if disabled:
        await postgres_pool.execute(
            "UPDATE qiita.principal SET disabled = true,"
            " disabled_at = now(), disabled_by_idx = $1, disable_reason = 'test'"
            " WHERE idx = $2",
            SYSTEM_PRINCIPAL_IDX,
            pidx,
        )
    if revoked:
        await postgres_pool.execute(
            "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1",
            token_idx,
        )
    return plaintext, pidx


async def _seed_service_with_token(
    postgres_pool,
    *,
    scopes: list[str],
    suffix: str | None = None,
):
    from qiita_control_plane.auth.token import mint_api_token

    base = suffix or f"{datetime.now(UTC).timestamp() * 1e6:.0f}"
    # Random component to avoid service_account.name UNIQUE collisions across runs.
    name = f"boundary-svc-{_unique_suffix(base)}"
    async with postgres_pool.acquire() as conn:
        async with conn.transaction():
            pidx = await conn.fetchval(
                "INSERT INTO qiita.principal"
                "  (display_name, system_role, created_by_idx)"
                " VALUES ($1, $2, $3) RETURNING idx",
                name,
                SystemRole.USER,
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.service_account (principal_idx, name) VALUES ($1, $2)",
                pidx,
                name,
            )
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="boundary-svc",
        scopes=scopes,
        origin=TokenOrigin.SERVICE,
    )
    return plaintext, pidx


def _h(token: str | None) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


# ---------------------------------------------------------------------------
# POST /api/v1/reference — require_complete_profile + scope reference:write
# ---------------------------------------------------------------------------


_BODY_REF = {"name": "boundary-ref", "version": "1.0", "kind": "sequence_reference"}


async def test_post_references_no_auth_401(boundary_client):
    resp = await boundary_client.post(URL_REFERENCE_PREFIX, json=_BODY_REF)
    assert resp.status_code == 401


async def test_post_references_service_account_403(boundary_client, postgres_pool):
    """Service kind cannot create references — require_human rejects."""
    token, _ = await _seed_service_with_token(
        postgres_pool,
        scopes=[
            Scope.FEATURE_MINT,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_REGISTER_FILES,
            Scope.TICKET_DOGET,
        ],
        suffix="ref-svc",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 403


async def test_post_references_missing_scope_403(boundary_client, postgres_pool):
    """Human + complete profile but no reference:write scope."""
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.USER,
        scopes=[Scope.SELF_PROFILE, Scope.REFERENCE_READ],
        suffix="ref-no-scope",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 403


async def test_post_references_incomplete_profile_422(boundary_client, postgres_pool):
    """require_complete_profile gives 422 when profile is incomplete."""
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.WET_LAB_ADMIN,
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ, Scope.REFERENCE_WRITE],
        profile_complete=False,
        suffix="ref-incomplete",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 422


async def test_post_references_disabled_principal_401(boundary_client, postgres_pool):
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.WET_LAB_ADMIN,
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ, Scope.REFERENCE_WRITE],
        disabled=True,
        suffix="ref-disabled",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 401


async def test_post_references_revoked_token_401(boundary_client, postgres_pool):
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.WET_LAB_ADMIN,
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ, Scope.REFERENCE_WRITE],
        revoked=True,
        suffix="ref-revoked",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 401


async def test_post_references_expired_token_401(boundary_client, postgres_pool):
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.WET_LAB_ADMIN,
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ, Scope.REFERENCE_WRITE],
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
        suffix="ref-expired",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_PREFIX,
        json=_BODY_REF,
        headers=_h(token),
    )
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# POST /reference/{id}/feature/mint — require_service + feature:mint
# ---------------------------------------------------------------------------


async def _seed_active_reference(postgres_pool, suffix: str) -> int:
    # Random component prevents (name, version) UNIQUE collisions across runs.
    return await postgres_pool.fetchval(
        "INSERT INTO qiita.reference"
        "  (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', 'hashing', $2)"
        " RETURNING reference_idx",
        f"boundary-mint-{_unique_suffix(suffix)}",
        SYSTEM_PRINCIPAL_IDX,
    )


# ---------------------------------------------------------------------------
# POST /reference/{id}/ticket/doget — any-of reference:read (public reference
# data, humans) OR ticket:doget (the compute service account)
# ---------------------------------------------------------------------------


async def test_doget_no_auth_401(boundary_client, postgres_pool):
    ref_idx = await _seed_active_reference(postgres_pool, "doget-no-auth")
    resp = await boundary_client.post(
        URL_REFERENCE_DOGET.format(reference_idx=ref_idx),
        json={"table": "reference_sequences"},
    )
    assert resp.status_code == 401


async def test_doget_missing_scope_403(boundary_client, postgres_pool):
    """A principal WITHOUT reference:read is refused — the reference DoGet ticket
    route is gated on reference:read (reference data is public)."""
    ref_idx = await _seed_active_reference(postgres_pool, "doget-no-scope")
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.USER,
        scopes=[Scope.SELF_PROFILE],  # deliberately NO reference:read
        suffix="doget-no-scope",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_DOGET.format(reference_idx=ref_idx),
        json={"table": "reference_sequences"},
        headers=_h(token),
    )
    assert resp.status_code == 403


async def test_doget_reference_read_grants_ticket(boundary_client, postgres_pool):
    """A human holding only reference:read CAN mint a reference DoGet ticket —
    reference sequences are public reference data (this is what powers the
    `qiita reference export` user CLI). Previously this required the service-only
    ticket:doget scope."""
    # A streamable ('active') reference so the request reaches (and passes) the
    # scope gate rather than the status gate (_seed_active_reference is 'hashing').
    ref_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"doget-ref-read-{_unique_suffix('active')}",
        SYSTEM_PRINCIPAL_IDX,
        ReferenceStatus.ACTIVE.value,
    )
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.USER,
        scopes=[Scope.SELF_PROFILE, Scope.REFERENCE_READ],
        suffix="doget-ref-read",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_DOGET.format(reference_idx=ref_idx),
        json={"table": "reference_sequences"},
        headers=_h(token),
    )
    assert resp.status_code == 201, resp.text


async def test_doget_ticket_doget_only_service_account_still_grants(boundary_client, postgres_pool):
    """The compute service account holds `ticket:doget` but NOT `reference:read`
    (its live grant is exactly [sequence_range:mint, ticket:doget]). The route
    accepts EITHER scope (any-of), so this compute-shaped principal keeps minting
    the reference DoGet tickets its sharded builds + OGU depend on — the change is
    strictly additive. Regression guard: gating on reference:read ALONE would 403
    this principal (the fixture masks it by also granting reference:read)."""
    ref_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"doget-svc-{_unique_suffix('doget-only')}",
        SYSTEM_PRINCIPAL_IDX,
        ReferenceStatus.ACTIVE.value,
    )
    token, _ = await _seed_service_with_token(
        postgres_pool,
        scopes=[Scope.SEQUENCE_RANGE_MINT, Scope.TICKET_DOGET],  # NO reference:read
        suffix="doget-only-svc",
    )
    resp = await boundary_client.post(
        URL_REFERENCE_DOGET.format(reference_idx=ref_idx),
        json={"table": "reference_sequence_chunks", "feature_idx": [1, 2, 3]},
        headers=_h(token),
    )
    assert resp.status_code == 201, resp.text


# ---------------------------------------------------------------------------
# GET /api/v1/user/me — require_human
# ---------------------------------------------------------------------------


async def test_get_me_anonymous_401(boundary_client):
    resp = await boundary_client.get(URL_USER_ME)
    assert resp.status_code == 401


async def test_get_me_service_403(boundary_client, postgres_pool):
    token, _ = await _seed_service_with_token(
        postgres_pool,
        scopes=[Scope.FEATURE_MINT],
        suffix="me-svc",
    )
    resp = await boundary_client.get(URL_USER_ME, headers=_h(token))
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# PATCH /api/v1/user/me — require_human + self:profile
# ---------------------------------------------------------------------------


async def test_patch_me_missing_scope_403(boundary_client, postgres_pool):
    """Human, but token doesn't carry self:profile."""
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.USER,
        scopes=[Scope.REFERENCE_READ],  # no self:profile
        suffix="patch-no-scope",
    )
    resp = await boundary_client.patch(
        URL_USER_ME,
        json={"affiliation": "X"},
        headers=_h(token),
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# GET /reference/{id} — anonymous-OK by design
# ---------------------------------------------------------------------------


async def test_get_reference_anonymous_returns_200(boundary_client, postgres_pool):
    ref_idx = await _seed_active_reference(postgres_pool, "get-anon")
    resp = await boundary_client.get(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert resp.status_code == 200
    body = resp.json()
    assert body["reference_idx"] == ref_idx
    assert body["created_by_idx"] is not None


async def test_get_reference_authenticated_returns_200(boundary_client, postgres_pool):
    """Authenticated reads also work — same payload as anonymous."""
    ref_idx = await _seed_active_reference(postgres_pool, "get-auth")
    token, _ = await _seed_human_with_token(
        postgres_pool,
        system_role=SystemRole.USER,
        scopes=[Scope.REFERENCE_READ],
        suffix="get-auth",
    )
    resp = await boundary_client.get(
        URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), headers=_h(token)
    )
    assert resp.status_code == 200
    assert resp.json()["reference_idx"] == ref_idx

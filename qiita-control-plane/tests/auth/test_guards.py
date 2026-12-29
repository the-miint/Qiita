"""Unit tests for guards. Guards are FastAPI deps; we exercise them by
synthesizing the dep input directly (no FastAPI request needed).

Most guards in this module operate purely on a passed-in Principal and
require no DB. `require_study_access` is the exception — it takes the
study_idx from the path, looks up the caller's access row, and applies
the tier policy. Its tests carry `pytest.mark.db` and seed real rows
via `postgres_pool`.
"""

import secrets

import pytest
import pytest_asyncio
from fastapi import HTTPException
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole
from qiita_common.models import StudyRecordView, Tier

from qiita_control_plane.auth.guards import (
    _TIER_ORDER,
    OwnedResourceRefusal,
    _access_row_allows,
    caller_effective_tier,
    caller_metadata_tiers,
    caller_tier_reaches,
    classify_owned_resource_refusal,
    raise_for_owned_resource_refusal,
    resource_not_owned_detail,
    study_access_via,
    study_record_view,
    tier_at_least,
)
from qiita_control_plane.repositories.study_access import (
    CallerMetadataTiers,
    CallerStudyAccessRow,
)
from qiita_control_plane.testing.db_seeds import (
    seed_study,
    seed_study_access,
    set_study_default_tier,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.tiers import TIER_RANK


def _human(*, role=SystemRole.USER, scopes=frozenset(), profile_complete=True):
    from qiita_control_plane.auth.principal import HumanUser

    return HumanUser(
        principal_idx=2,
        email="alice@example.com",
        system_role=role,
        scopes=scopes,
        profile_complete=profile_complete,
        disabled=False,
        retired=False,
    )


def _service(scopes=frozenset()):
    from qiita_control_plane.auth.principal import ServiceAccount

    return ServiceAccount(
        principal_idx=3,
        name="orchestrator",
        scopes=scopes,
        disabled=False,
        retired=False,
    )


def _anon():
    from qiita_control_plane.auth.principal import Anonymous

    return Anonymous()


# ---------------------------------------------------------------------------
# require_human / require_service / require_authenticated
# ---------------------------------------------------------------------------


def test_require_human_returns_human():
    from qiita_control_plane.auth.guards import require_human

    h = _human()
    assert require_human(h) is h


def test_require_human_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_human

    with pytest.raises(HTTPException) as exc:
        require_human(_anon())
    assert exc.value.status_code == 401


def test_require_human_403_on_service_account():
    from qiita_control_plane.auth.guards import require_human

    with pytest.raises(HTTPException) as exc:
        require_human(_service())
    assert exc.value.status_code == 403


def test_require_service_returns_service():
    from qiita_control_plane.auth.guards import require_service

    s = _service()
    assert require_service(s) is s


def test_require_service_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_service

    with pytest.raises(HTTPException) as exc:
        require_service(_anon())
    assert exc.value.status_code == 401


def test_require_service_403_on_human():
    from qiita_control_plane.auth.guards import require_service

    with pytest.raises(HTTPException) as exc:
        require_service(_human())
    assert exc.value.status_code == 403


def test_require_authenticated_returns_human():
    from qiita_control_plane.auth.guards import require_authenticated

    h = _human()
    assert require_authenticated(h) is h


def test_require_authenticated_returns_service():
    from qiita_control_plane.auth.guards import require_authenticated

    s = _service()
    assert require_authenticated(s) is s


def test_require_authenticated_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_authenticated

    with pytest.raises(HTTPException) as exc:
        require_authenticated(_anon())
    assert exc.value.status_code == 401


# ---------------------------------------------------------------------------
# require_role_at_least
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "user_role,required,should_pass",
    [
        (SystemRole.USER, SystemRole.USER, True),
        (SystemRole.USER, SystemRole.WET_LAB_ADMIN, False),
        (SystemRole.USER, SystemRole.SYSTEM_ADMIN, False),
        (SystemRole.WET_LAB_ADMIN, SystemRole.USER, True),
        (SystemRole.WET_LAB_ADMIN, SystemRole.WET_LAB_ADMIN, True),
        (SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN, False),
        (SystemRole.SYSTEM_ADMIN, SystemRole.USER, True),
        (SystemRole.SYSTEM_ADMIN, SystemRole.WET_LAB_ADMIN, True),
        (SystemRole.SYSTEM_ADMIN, SystemRole.SYSTEM_ADMIN, True),
    ],
)
def test_require_role_at_least_matrix(user_role, required, should_pass):
    from qiita_control_plane.auth.guards import require_role_at_least

    dep = require_role_at_least(required)
    if should_pass:
        assert dep(_human(role=user_role))
    else:
        with pytest.raises(HTTPException) as exc:
            dep(_human(role=user_role))
        assert exc.value.status_code == 403


def test_require_role_at_least_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_role_at_least

    with pytest.raises(HTTPException) as exc:
        require_role_at_least(SystemRole.USER)(_anon())
    assert exc.value.status_code == 401


def test_require_role_at_least_returns_403_for_service_account():
    """Service accounts don't fit the human hierarchy — every role check
    against them is a 403 (not a 401)."""
    from qiita_control_plane.auth.guards import require_role_at_least

    with pytest.raises(HTTPException) as exc:
        require_role_at_least(SystemRole.USER)(_service())
    assert exc.value.status_code == 403


# ---------------------------------------------------------------------------
# require_scope
# ---------------------------------------------------------------------------


def test_require_scope_pass_when_scope_present():
    from qiita_control_plane.auth.guards import require_scope

    dep = require_scope(Scope.REFERENCE_READ)
    h = _human(scopes=frozenset({Scope.SELF_PROFILE, Scope.REFERENCE_READ}))
    assert dep(h) is h


def test_require_scope_403_when_scope_missing():
    from qiita_control_plane.auth.guards import require_scope

    dep = require_scope(Scope.ADMIN_USER)
    with pytest.raises(HTTPException) as exc:
        dep(_human(scopes=frozenset({Scope.SELF_PROFILE})))
    assert exc.value.status_code == 403


def test_require_scope_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_scope

    with pytest.raises(HTTPException) as exc:
        require_scope(Scope.SELF_PROFILE)(_anon())
    assert exc.value.status_code == 401


def test_require_scope_works_for_service_account_with_matching_scope():
    """Service accounts pass scope checks identically to humans — the only
    role constraint is from require_role_at_least, not require_scope."""
    from qiita_control_plane.auth.guards import require_scope

    s = _service(scopes=frozenset({Scope.FEATURE_MINT}))
    dep = require_scope(Scope.FEATURE_MINT)
    assert dep(s) is s


# ---------------------------------------------------------------------------
# require_any_scope — passes on ANY one of the listed scopes
# ---------------------------------------------------------------------------


def test_require_any_scope_pass_when_first_present():
    from qiita_control_plane.auth.guards import require_any_scope

    dep = require_any_scope(Scope.PREP_SAMPLE_READ, Scope.SEQUENCE_RANGE_MINT)
    h = _human(scopes=frozenset({Scope.PREP_SAMPLE_READ}))
    assert dep(h) is h


def test_require_any_scope_pass_when_second_present():
    """The motivating case: the compute SA holds sequence_range:mint but not
    prep_sample:read and must still pass the GET /sequence-range guard."""
    from qiita_control_plane.auth.guards import require_any_scope

    s = _service(scopes=frozenset({Scope.SEQUENCE_RANGE_MINT}))
    dep = require_any_scope(Scope.PREP_SAMPLE_READ, Scope.SEQUENCE_RANGE_MINT)
    assert dep(s) is s


def test_require_any_scope_403_when_none_present():
    from qiita_control_plane.auth.guards import require_any_scope

    dep = require_any_scope(Scope.PREP_SAMPLE_READ, Scope.SEQUENCE_RANGE_MINT)
    with pytest.raises(HTTPException) as exc:
        dep(_service(scopes=frozenset({Scope.FEATURE_MINT})))
    assert exc.value.status_code == 403


def test_require_any_scope_401_on_anonymous():
    from qiita_control_plane.auth.guards import require_any_scope

    with pytest.raises(HTTPException) as exc:
        require_any_scope(Scope.PREP_SAMPLE_READ, Scope.SEQUENCE_RANGE_MINT)(_anon())
    assert exc.value.status_code == 401


# ---------------------------------------------------------------------------
# stale-token hint: a scope-403 whose real cause is a PAT minted before the
# scope was added to the caller's role ceiling should tell them to re-login.
# ---------------------------------------------------------------------------


def test_require_scope_403_stale_token_hints_relogin():
    """Role grants the scope (it's in the live ceiling) but the token predates
    the grant — the 403 detail carries an actionable re-login hint."""
    from qiita_control_plane.auth.guards import require_scope
    from qiita_control_plane.auth.scopes import role_ceiling

    granted = next(iter(role_ceiling(SystemRole.SYSTEM_ADMIN)))
    dep = require_scope(granted)
    # admin role, but the token itself carries none of its ceiling scopes.
    h = _human(role=SystemRole.SYSTEM_ADMIN, scopes=frozenset())
    with pytest.raises(HTTPException) as exc:
        dep(h)
    assert exc.value.status_code == 403
    assert "qiita login" in exc.value.detail
    # ...and the machine-readable marker header the CLI keys off (truthy value).
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    assert (exc.value.headers or {}).get(STALE_TOKEN_SCOPE_HEADER)


def test_require_scope_403_no_hint_when_scope_outside_ceiling():
    """A genuinely-unentitled caller (scope not in their role ceiling) gets the
    plain 403 with no re-login hint — re-minting wouldn't help them."""
    from qiita_control_plane.auth.guards import require_scope
    from qiita_control_plane.auth.scopes import role_ceiling

    assert Scope.ADMIN_USER not in role_ceiling(SystemRole.USER)
    dep = require_scope(Scope.ADMIN_USER)
    with pytest.raises(HTTPException) as exc:
        dep(_human(role=SystemRole.USER, scopes=frozenset({Scope.SELF_PROFILE})))
    assert exc.value.status_code == 403
    assert "qiita login" not in exc.value.detail
    # No stale marker either — re-login wouldn't grant a scope outside the ceiling.
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    assert not (exc.value.headers or {}).get(STALE_TOKEN_SCOPE_HEADER)


def test_require_scope_403_no_hint_for_service_account():
    """Service accounts don't use the role ceiling, so no re-login hint."""
    from qiita_control_plane.auth.guards import require_scope

    dep = require_scope(Scope.FEATURE_MINT)
    with pytest.raises(HTTPException) as exc:
        dep(_service(scopes=frozenset()))
    assert exc.value.status_code == 403
    assert "qiita login" not in exc.value.detail
    # No marker either — service accounts don't use the role ceiling.
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    assert not (exc.value.headers or {}).get(STALE_TOKEN_SCOPE_HEADER)


def test_require_any_scope_403_stale_token_hints_relogin():
    from qiita_control_plane.auth.guards import require_any_scope
    from qiita_control_plane.auth.scopes import role_ceiling

    granted = next(iter(role_ceiling(SystemRole.SYSTEM_ADMIN)))
    dep = require_any_scope(granted, Scope.ADMIN_USER)
    h = _human(role=SystemRole.SYSTEM_ADMIN, scopes=frozenset())
    with pytest.raises(HTTPException) as exc:
        dep(h)
    assert exc.value.status_code == 403
    assert "qiita login" in exc.value.detail
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    assert (exc.value.headers or {}).get(STALE_TOKEN_SCOPE_HEADER)


def test_require_any_scope_403_no_marker_when_all_scopes_outside_ceiling():
    """Negative twin of the stale case for require_any_scope: when none of the
    required scopes is in the caller's ceiling, no re-login hint and no marker
    header — symmetric with the require_scope outside-ceiling test above."""
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    from qiita_control_plane.auth.guards import require_any_scope
    from qiita_control_plane.auth.scopes import role_ceiling

    assert Scope.ADMIN_USER not in role_ceiling(SystemRole.USER)
    assert Scope.ADMIN_SERVICE_ACCOUNT not in role_ceiling(SystemRole.USER)
    dep = require_any_scope(Scope.ADMIN_USER, Scope.ADMIN_SERVICE_ACCOUNT)
    with pytest.raises(HTTPException) as exc:
        dep(_human(role=SystemRole.USER, scopes=frozenset({Scope.SELF_PROFILE})))
    assert exc.value.status_code == 403
    assert "qiita login" not in exc.value.detail
    assert not (exc.value.headers or {}).get(STALE_TOKEN_SCOPE_HEADER)


# ---------------------------------------------------------------------------
# require_human_with_role — composes require_human + role check
# ---------------------------------------------------------------------------
# These tests exercise the role-check body of the helper directly.
# Anonymous/Service rejection is delegated to require_human (tested above)
# via the FastAPI dep chain; calling the body with a non-human input is
# not a real production code path.


def test_require_human_with_role_returns_human_user_with_sufficient_role():
    from qiita_control_plane.auth.guards import require_human_with_role

    dep = require_human_with_role(SystemRole.USER)
    h = _human(role=SystemRole.SYSTEM_ADMIN)
    assert dep(h) is h


def test_require_human_with_role_403_on_insufficient_role():
    from qiita_control_plane.auth.guards import require_human_with_role

    dep = require_human_with_role(SystemRole.SYSTEM_ADMIN)
    with pytest.raises(HTTPException) as exc:
        dep(_human(role=SystemRole.WET_LAB_ADMIN))
    assert exc.value.status_code == 403


# ---------------------------------------------------------------------------
# require_complete_profile
# ---------------------------------------------------------------------------


def test_require_complete_profile_passes_when_complete():
    from qiita_control_plane.auth.guards import require_complete_profile

    h = _human(profile_complete=True)
    assert require_complete_profile(h) is h


def test_require_complete_profile_422_when_incomplete():
    from qiita_control_plane.auth.guards import require_complete_profile

    h = _human(profile_complete=False)
    with pytest.raises(HTTPException) as exc:
        require_complete_profile(h)
    assert exc.value.status_code == 422
    assert exc.value.detail["reason"] == "profile_incomplete"
    # The guard does NOT carry per-field missing list — the route layer
    # (POST /auth/pat) owns that, since it can pull the actual field
    # values from the DB.
    assert "missing_fields" not in exc.value.detail


# ---------------------------------------------------------------------------
# require_study_access (DB-bound)
# ---------------------------------------------------------------------------
# Resource-access guards consult the DB; tests below seed real rows. Each
# test calls the dep directly with a synthesized Principal and the
# postgres_pool fixture instead of going through a FastAPI request.


async def _seed_user_for_study(pool, *, suffix: str, role: SystemRole = SystemRole.USER) -> int:
    name = f"req-sa-{suffix}-{secrets.token_hex(4)}"
    pidx = await pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        name,
        role,
        SYSTEM_PRINCIPAL_IDX,
    )
    await pool.execute(
        "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
        pidx,
        f"{name}@test.local",
    )
    return pidx


def _human_with_idx(principal_idx: int, role: SystemRole = SystemRole.USER):
    """HumanUser pinned to a given principal_idx. Required for DB tests
    where the synthesized principal must match a real seeded user."""
    from qiita_control_plane.auth.principal import HumanUser

    return HumanUser(
        principal_idx=principal_idx,
        email=f"u{principal_idx}@test.local",
        system_role=role,
        scopes=frozenset(),
        profile_complete=True,
        disabled=False,
        retired=False,
    )


@pytest_asyncio.fixture
async def study_access_ctx(postgres_pool):
    """Seed a caller-user, an owner-user, and a study owned by the owner."""
    caller_idx = await _seed_user_for_study(postgres_pool, suffix="caller")
    owner_idx = await _seed_user_for_study(postgres_pool, suffix="owner")
    study_idx = await seed_study(
        postgres_pool, owner_idx=owner_idx, title=f"req-sa-{secrets.token_hex(4)}"
    )

    yield {
        "pool": postgres_pool,
        "caller_idx": caller_idx,
        "owner_idx": owner_idx,
        "study_idx": study_idx,
    }

    await teardown_entity_graph(
        postgres_pool, study_idxs=[study_idx], biosample_idxs=[], prep_sample_idxs=[]
    )
    await delete_principal(postgres_pool, [caller_idx, owner_idx])


@pytest.mark.db
async def test_require_study_access_anonymous_raises_401(study_access_ctx):
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.MEMBER)
    with pytest.raises(HTTPException) as exc:
        await dep(
            study_idx=study_access_ctx["study_idx"],
            p=_anon(),
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 401


@pytest.mark.db
async def test_require_study_access_system_admin_bypasses(study_access_ctx):
    # System admin bypasses without needing a study_access row.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.ADMIN)
    admin = _human_with_idx(study_access_ctx["caller_idx"], role=SystemRole.SYSTEM_ADMIN)
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=admin,
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_access_owner_bypasses(study_access_ctx):
    # Study owner authorized at every tier without needing a study_access row.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.ADMIN)
    owner = _human_with_idx(study_access_ctx["owner_idx"])
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=owner,
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_access_admin_tier_meets_member_min(study_access_ctx):
    from qiita_control_plane.auth.guards import require_study_access

    await seed_study_access(
        study_access_ctx["pool"],
        study_idx=study_access_ctx["study_idx"],
        principal_idx=study_access_ctx["caller_idx"],
        access_tier=Tier.ADMIN,
    )
    dep = require_study_access(Tier.MEMBER)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=caller,
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_access_viewer_tier_below_member_min_raises_403(
    study_access_ctx,
):
    from qiita_control_plane.auth.guards import require_study_access

    await seed_study_access(
        study_access_ctx["pool"],
        study_idx=study_access_ctx["study_idx"],
        principal_idx=study_access_ctx["caller_idx"],
        access_tier=Tier.VIEWER,
    )
    dep = require_study_access(Tier.MEMBER)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            study_idx=study_access_ctx["study_idx"],
            p=caller,
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 403


@pytest.mark.db
async def test_require_study_access_no_access_row_below_min_raises_403(
    study_access_ctx,
):
    # Caller has no study_access row → effective tier PUBLIC, fails MEMBER.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.MEMBER)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            study_idx=study_access_ctx["study_idx"],
            p=caller,
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 403


@pytest.mark.db
async def test_require_study_access_no_access_row_with_public_min_passes(
    study_access_ctx,
):
    # Caller has no study_access row → effective tier PUBLIC, meets PUBLIC.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.PUBLIC)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=caller,
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_access_nonexistent_study_raises_404(study_access_ctx):
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.PUBLIC)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            study_idx=-1,
            p=caller,
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 404


# ---------------------------------------------------------------------------
# require_study_access — bypass_role parameterization
# ---------------------------------------------------------------------------


@pytest.mark.db
async def test_require_study_access_bypass_role_wet_lab_admin_bypasses(
    study_access_ctx,
):
    # bypass_role=WET_LAB_ADMIN lets a wet_lab_admin caller through
    # without a study_access row, even when the study's default_tier
    # would otherwise require member.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.ADMIN, bypass_role=SystemRole.WET_LAB_ADMIN)
    caller = _human_with_idx(study_access_ctx["caller_idx"], role=SystemRole.WET_LAB_ADMIN)
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=caller,
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_access_bypass_role_wet_lab_admin_does_not_bypass_regular_user(
    study_access_ctx,
):
    # Regular user is below WET_LAB_ADMIN threshold → falls through to
    # the tier comparison; no access row → public-by-absence vs the
    # study's default_tier=member yields 403.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.ADMIN, bypass_role=SystemRole.WET_LAB_ADMIN)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            study_idx=study_access_ctx["study_idx"],
            p=caller,
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 403


@pytest.mark.db
async def test_require_study_access_bypass_role_wet_lab_admin_admits_system_admin(
    study_access_ctx,
):
    # has_role_at_least is monotonic, so a system_admin caller passes
    # a WET_LAB_ADMIN bypass threshold trivially.
    from qiita_control_plane.auth.guards import require_study_access

    dep = require_study_access(Tier.ADMIN, bypass_role=SystemRole.WET_LAB_ADMIN)
    caller = _human_with_idx(study_access_ctx["caller_idx"], role=SystemRole.SYSTEM_ADMIN)
    result = await dep(
        study_idx=study_access_ctx["study_idx"],
        p=caller,
        pool=study_access_ctx["pool"],
    )
    assert result is None


# ---------------------------------------------------------------------------
# require_study_exists (DB-bound)
# ---------------------------------------------------------------------------
# Existence-only sibling of require_study_access; no Principal in scope, so
# tests synthesize the call with just study_idx and pool.


@pytest.mark.db
async def test_require_study_exists_passes_for_existing_study(study_access_ctx):
    from qiita_control_plane.auth.guards import require_study_exists

    # The seeded study's idx must pass the guard with no return value.
    result = await require_study_exists(
        study_idx=study_access_ctx["study_idx"],
        pool=study_access_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_study_exists_raises_404_for_missing_study(study_access_ctx):
    from qiita_control_plane.auth.guards import require_study_exists

    # A negative idx never matches because the IDENTITY column only
    # issues positive values.
    with pytest.raises(HTTPException) as exc:
        await require_study_exists(
            study_idx=-1,
            pool=study_access_ctx["pool"],
        )
    assert exc.value.status_code == 404
    assert "study -1 not found" in exc.value.detail


# ---------------------------------------------------------------------------
# require_caller_owns_run / require_caller_owns_pool (DB-bound)
# ---------------------------------------------------------------------------
# Caller-creator predicates over sequencing_run and sequenced_pool. Both
# guards share the same shape: anonymous → 401; role-bypass at or above
# bypass_role; otherwise 404 on missing resource and 403 on a non-creator
# caller. Tests seed real rows so we exercise the asyncpg.Record path
# (created_by_idx column read) end-to-end.


async def _seed_sequencing_run_for_test(pool, *, created_by_idx: int) -> int:
    return await pool.fetchval(
        "INSERT INTO qiita.sequencing_run ("
        "  instrument_run_id, platform, created_by_idx"
        ") VALUES ($1, 'illumina', $2) RETURNING idx",
        f"run-{secrets.token_hex(4)}",
        created_by_idx,
    )


async def _seed_sequenced_pool_for_test(
    pool, *, sequencing_run_idx: int, created_by_idx: int
) -> int:
    return await pool.fetchval(
        "INSERT INTO qiita.sequenced_pool ("
        "  sequencing_run_idx, created_by_idx"
        ") VALUES ($1, $2) RETURNING idx",
        sequencing_run_idx,
        created_by_idx,
    )


@pytest_asyncio.fixture
async def run_and_pool_ctx(postgres_pool):
    """Seed a creator-user, a stranger-user, a sequencing_run owned by the
    creator, and a sequenced_pool attached to that run, also owned by the
    creator. Cleanup walks the FK chain in reverse."""
    creator_idx = await _seed_user_for_study(postgres_pool, suffix="creator")
    stranger_idx = await _seed_user_for_study(postgres_pool, suffix="stranger")
    run_idx = await _seed_sequencing_run_for_test(postgres_pool, created_by_idx=creator_idx)
    pool_idx = await _seed_sequenced_pool_for_test(
        postgres_pool, sequencing_run_idx=run_idx, created_by_idx=creator_idx
    )

    yield {
        "pool": postgres_pool,
        "creator_idx": creator_idx,
        "stranger_idx": stranger_idx,
        "run_idx": run_idx,
        "pool_idx": pool_idx,
    }

    await delete_idxs(postgres_pool, "sequenced_pool", pool_idx)
    await delete_idxs(postgres_pool, "sequencing_run", run_idx)
    await delete_principal(postgres_pool, [creator_idx, stranger_idx])


@pytest.mark.db
async def test_require_caller_owns_run_creator_passes(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    caller = _human_with_idx(run_and_pool_ctx["creator_idx"])
    result = await dep(
        sequencing_run_idx=run_and_pool_ctx["run_idx"],
        p=caller,
        pool=run_and_pool_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_caller_owns_run_stranger_raises_403(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    caller = _human_with_idx(run_and_pool_ctx["stranger_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequencing_run_idx=run_and_pool_ctx["run_idx"],
            p=caller,
            pool=run_and_pool_ctx["pool"],
        )
    expected_detail = resource_not_owned_detail("sequencing_run", run_and_pool_ctx["run_idx"])
    assert (exc.value.status_code, exc.value.detail) == (403, expected_detail)


@pytest.mark.db
async def test_require_caller_owns_run_wet_lab_admin_bypasses(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    caller = _human_with_idx(run_and_pool_ctx["stranger_idx"], role=SystemRole.WET_LAB_ADMIN)
    result = await dep(
        sequencing_run_idx=run_and_pool_ctx["run_idx"],
        p=caller,
        pool=run_and_pool_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_caller_owns_run_system_admin_bypasses(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    caller = _human_with_idx(run_and_pool_ctx["stranger_idx"], role=SystemRole.SYSTEM_ADMIN)
    result = await dep(
        sequencing_run_idx=run_and_pool_ctx["run_idx"],
        p=caller,
        pool=run_and_pool_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_caller_owns_run_anonymous_raises_401(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequencing_run_idx=run_and_pool_ctx["run_idx"],
            p=_anon(),
            pool=run_and_pool_ctx["pool"],
        )
    assert exc.value.status_code == 401


@pytest.mark.db
async def test_require_caller_owns_run_missing_run_raises_404(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_run

    dep = require_caller_owns_run()
    caller = _human_with_idx(run_and_pool_ctx["creator_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequencing_run_idx=-1,
            p=caller,
            pool=run_and_pool_ctx["pool"],
        )
    assert exc.value.status_code == 404


@pytest.mark.db
async def test_require_caller_owns_pool_creator_passes(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_pool

    dep = require_caller_owns_pool()
    caller = _human_with_idx(run_and_pool_ctx["creator_idx"])
    result = await dep(
        sequenced_pool_idx=run_and_pool_ctx["pool_idx"],
        p=caller,
        pool=run_and_pool_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_caller_owns_pool_stranger_raises_403(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_pool

    dep = require_caller_owns_pool()
    caller = _human_with_idx(run_and_pool_ctx["stranger_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequenced_pool_idx=run_and_pool_ctx["pool_idx"],
            p=caller,
            pool=run_and_pool_ctx["pool"],
        )
    expected_detail = resource_not_owned_detail("sequenced_pool", run_and_pool_ctx["pool_idx"])
    assert (exc.value.status_code, exc.value.detail) == (403, expected_detail)


@pytest.mark.db
async def test_require_caller_owns_pool_wet_lab_admin_bypasses(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_pool

    dep = require_caller_owns_pool()
    caller = _human_with_idx(run_and_pool_ctx["stranger_idx"], role=SystemRole.WET_LAB_ADMIN)
    result = await dep(
        sequenced_pool_idx=run_and_pool_ctx["pool_idx"],
        p=caller,
        pool=run_and_pool_ctx["pool"],
    )
    assert result is None


@pytest.mark.db
async def test_require_caller_owns_pool_anonymous_raises_401(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_pool

    dep = require_caller_owns_pool()
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequenced_pool_idx=run_and_pool_ctx["pool_idx"],
            p=_anon(),
            pool=run_and_pool_ctx["pool"],
        )
    assert exc.value.status_code == 401


@pytest.mark.db
async def test_require_caller_owns_pool_missing_pool_raises_404(run_and_pool_ctx):
    from qiita_control_plane.auth.guards import require_caller_owns_pool

    dep = require_caller_owns_pool()
    caller = _human_with_idx(run_and_pool_ctx["creator_idx"])
    with pytest.raises(HTTPException) as exc:
        await dep(
            sequenced_pool_idx=-1,
            p=caller,
            pool=run_and_pool_ctx["pool"],
        )
    assert exc.value.status_code == 404


# ---------------------------------------------------------------------------
# require_caller_has_tier_on_all_studies — the tier-parameterized generalization
# of require_caller_has_admin_on_all_studies. The ADMIN form is a wrapper, so
# these also cover it.
# ---------------------------------------------------------------------------


async def _grant(ctx, access_tier: Tier) -> None:
    await seed_study_access(
        ctx["pool"],
        study_idx=ctx["study_idx"],
        principal_idx=ctx["caller_idx"],
        access_tier=access_tier,
    )


@pytest.mark.db
@pytest.mark.parametrize(
    ("granted", "passes"),
    [
        pytest.param(Tier.VIEWER, True, id="viewer-meets-viewer"),
        pytest.param(Tier.MEMBER, True, id="member-exceeds-viewer"),
        pytest.param(Tier.ADMIN, True, id="admin-exceeds-viewer"),
        pytest.param(None, False, id="no-row-is-public-and-fails"),
    ],
)
async def test_tier_on_all_studies_compares_by_rank_not_string(study_access_ctx, granted, passes):
    """A minimum of VIEWER admits VIEWER and everything above it.

    The comparison must go through `_TIER_ORDER`, never the enum members: `Tier`
    is a StrEnum and compares LEXICALLY, where 'admin' < 'member' < 'public' <
    'viewer'. A naive `>=` would admit a PUBLIC caller at a VIEWER minimum and
    reject an ADMIN one — silently inverting the ladder on a read gate.
    """
    from qiita_control_plane.auth.guards import require_caller_has_tier_on_all_studies

    if granted is not None:
        await _grant(study_access_ctx, granted)
    caller = _human_with_idx(study_access_ctx["caller_idx"])

    async def _call():
        await require_caller_has_tier_on_all_studies(
            study_access_ctx["pool"],
            caller=caller,
            study_idxs=[study_access_ctx["study_idx"]],
            min_tier=Tier.VIEWER,
        )

    if passes:
        await _call()
    else:
        with pytest.raises(HTTPException) as exc:
            await _call()
        assert exc.value.status_code == 403
        assert str(study_access_ctx["study_idx"]) in str(exc.value.detail)


@pytest.mark.db
async def test_tier_on_all_studies_admin_wrapper_is_unchanged(study_access_ctx):
    """The ADMIN-specific entry point keeps its exact behavior and message.

    Its two production call sites (routes/sequenced_sample.py, and
    work_ticket_submit.py via _check_prep_sample_study_access) must not notice
    the generalization. VIEWER is enough for the new read gate but must still fail the old
    write gate.
    """
    from qiita_control_plane.auth.guards import require_caller_has_admin_on_all_studies

    await _grant(study_access_ctx, Tier.VIEWER)
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    with pytest.raises(HTTPException) as exc:
        await require_caller_has_admin_on_all_studies(
            study_access_ctx["pool"],
            caller=caller,
            study_idxs=[study_access_ctx["study_idx"]],
        )
    assert exc.value.status_code == 403
    assert "'admin'" in str(exc.value.detail)


@pytest.mark.db
async def test_tier_on_all_studies_keeps_the_owner_and_bypass_shortcuts(study_access_ctx):
    """Owner and role bypass survive the generalization — the owner holds no
    study_access row, and wet_lab_admin+ short-circuits before any DB read."""
    from qiita_control_plane.auth.guards import require_caller_has_tier_on_all_studies

    owner = _human_with_idx(study_access_ctx["owner_idx"])
    await require_caller_has_tier_on_all_studies(
        study_access_ctx["pool"],
        caller=owner,
        study_idxs=[study_access_ctx["study_idx"]],
        min_tier=Tier.VIEWER,
    )
    wla = _human_with_idx(study_access_ctx["caller_idx"], role=SystemRole.WET_LAB_ADMIN)
    await require_caller_has_tier_on_all_studies(
        study_access_ctx["pool"],
        caller=wla,
        study_idxs=[study_access_ctx["study_idx"]],
        min_tier=Tier.VIEWER,
    )


@pytest.mark.db
async def test_tier_on_all_studies_401_on_anonymous(study_access_ctx):
    from qiita_control_plane.auth.guards import require_caller_has_tier_on_all_studies

    with pytest.raises(HTTPException) as exc:
        await require_caller_has_tier_on_all_studies(
            study_access_ctx["pool"],
            caller=_anon(),
            study_idxs=[study_access_ctx["study_idx"]],
            min_tier=Tier.VIEWER,
        )
    assert exc.value.status_code == 401


@pytest.mark.db
async def test_filter_studies_returns_only_the_readable_subset(study_access_ctx):
    """The narrowing counterpart of the raising gate, tested directly rather
    than only through the discovery routes.

    The invariant that matters is one-directional: the result must never be
    WIDER than what was asked for. A study the caller cannot read must not
    appear, because the set it returns is what decides which prep_samples a
    pool listing exposes.
    """
    from qiita_control_plane.auth.guards import filter_studies_caller_can_read

    await _grant(study_access_ctx, Tier.VIEWER)
    readable = study_access_ctx["study_idx"]
    # A second study the caller holds nothing on. Seeded here rather than in the
    # fixture so the fixture stays shared with the raising-gate tests.
    unreadable = await seed_study(
        study_access_ctx["pool"],
        owner_idx=study_access_ctx["owner_idx"],
        title=f"req-sa-{secrets.token_hex(4)}",
    )
    caller = _human_with_idx(study_access_ctx["caller_idx"])
    try:
        got = await filter_studies_caller_can_read(
            study_access_ctx["pool"],
            caller=caller,
            # Duplicated on purpose: dedup must not change the answer.
            study_idxs=[readable, unreadable, readable],
            min_tier=Tier.VIEWER,
        )
        assert got == {readable}
    finally:
        await teardown_entity_graph(
            study_access_ctx["pool"],
            study_idxs=[unreadable],
            biosample_idxs=[],
            prep_sample_idxs=[],
        )


@pytest.mark.db
@pytest.mark.parametrize(
    ("caller_kind", "expected_all"),
    [
        pytest.param("bypass", True, id="wet-lab-admin-gets-everything"),
        pytest.param("anonymous", False, id="anonymous-gets-nothing"),
    ],
)
async def test_filter_studies_edge_callers(study_access_ctx, caller_kind, expected_all):
    """Bypass returns the input unfiltered with no DB read; Anonymous returns
    the empty set rather than raising — a listing route fronts its own 401 via
    `require_human`, and a filter that raised would be a surprising shape."""
    from qiita_control_plane.auth.guards import filter_studies_caller_can_read

    caller = (
        _human_with_idx(study_access_ctx["caller_idx"], role=SystemRole.WET_LAB_ADMIN)
        if caller_kind == "bypass"
        else _anon()
    )
    got = await filter_studies_caller_can_read(
        study_access_ctx["pool"],
        caller=caller,
        study_idxs=[study_access_ctx["study_idx"]],
        min_tier=Tier.VIEWER,
    )
    assert got == ({study_access_ctx["study_idx"]} if expected_all else set())


@pytest.mark.db
async def test_filter_studies_empty_input_is_empty(study_access_ctx):
    from qiita_control_plane.auth.guards import filter_studies_caller_can_read

    got = await filter_studies_caller_can_read(
        study_access_ctx["pool"],
        caller=_human_with_idx(study_access_ctx["caller_idx"]),
        study_idxs=[],
        min_tier=Tier.VIEWER,
    )
    assert got == set()


# ---------------------------------------------------------------------------
# The read rule: a public default admits a read by a caller with no grant
# ---------------------------------------------------------------------------

# (the study's default tier, the gate's minimum tier, whether a caller who
# neither owns the study nor holds a grant on it passes). Such a caller ranks
# public on every study, so they pass a PUBLIC minimum anywhere. Only a public
# default also admits them at VIEWER, and nothing admits them above it. The
# viewer- and admin-default rows show that the default must be public, not
# merely at or below the minimum.
_READ_RULE_CASES = [
    pytest.param(Tier.PUBLIC, Tier.PUBLIC, True, id="public-default-at-public"),
    pytest.param(Tier.PUBLIC, Tier.VIEWER, True, id="public-default-at-viewer"),
    pytest.param(Tier.PUBLIC, Tier.MEMBER, False, id="public-default-at-member"),
    pytest.param(Tier.PUBLIC, Tier.ADMIN, False, id="public-default-at-admin"),
    pytest.param(Tier.VIEWER, Tier.VIEWER, False, id="viewer-default-at-viewer"),
    pytest.param(Tier.MEMBER, Tier.PUBLIC, True, id="member-default-at-public"),
    pytest.param(Tier.MEMBER, Tier.VIEWER, False, id="member-default-at-viewer"),
    pytest.param(Tier.MEMBER, Tier.MEMBER, False, id="member-default-at-member"),
    pytest.param(Tier.MEMBER, Tier.ADMIN, False, id="member-default-at-admin"),
    pytest.param(Tier.ADMIN, Tier.VIEWER, False, id="admin-default-at-viewer"),
]


async def _gate_admits(
    gate: str, ctx, *, caller, min_tier: Tier, refusal_status: int = 403
) -> bool:
    """Whether `gate` admits `caller` on ctx's study at `min_tier`: True when it
    passes, False when it refuses (`refusal_status` from the raising gates, the
    study left out by the narrowing one)."""
    from qiita_control_plane.auth.guards import (
        filter_studies_caller_can_read,
        require_caller_has_tier_on_all_studies,
        require_study_access,
    )

    study_idx, pool = ctx["study_idx"], ctx["pool"]
    if gate == "filter_studies_caller_can_read":
        got = await filter_studies_caller_can_read(
            pool, caller=caller, study_idxs=[study_idx], min_tier=min_tier
        )
        return got == {study_idx}
    try:
        if gate == "require_caller_has_tier_on_all_studies":
            await require_caller_has_tier_on_all_studies(
                pool, caller=caller, study_idxs=[study_idx], min_tier=min_tier
            )
        else:
            await require_study_access(min_tier)(study_idx=study_idx, p=caller, pool=pool)
    except HTTPException as exc:
        assert exc.status_code == refusal_status, exc.detail
        return False
    return True


_READ_RULE_GATES = [
    "filter_studies_caller_can_read",
    "require_caller_has_tier_on_all_studies",
    "require_study_access",
]


@pytest.mark.db
@pytest.mark.parametrize("gate", _READ_RULE_GATES)
@pytest.mark.parametrize(("default_tier", "min_tier", "admitted"), _READ_RULE_CASES)
async def test_a_public_default_admits_a_no_grant_caller_to_a_read(
    study_access_ctx, gate, default_tier, min_tier, admitted
):
    """Every gate that decides study access agrees on the read rule: a caller
    with no grant reads a study whose default tier is public, and is refused
    anything above a read there, and anything above public everywhere else."""
    await set_study_default_tier(
        study_access_ctx["pool"], study_idx=study_access_ctx["study_idx"], tier=default_tier
    )
    caller = _human_with_idx(study_access_ctx["caller_idx"])

    got = await _gate_admits(gate, study_access_ctx, caller=caller, min_tier=min_tier)

    assert got is admitted


@pytest.mark.db
@pytest.mark.parametrize("gate", _READ_RULE_GATES)
async def test_a_public_default_does_not_admit_anonymous(study_access_ctx, gate):
    """A public default admits signed-in callers only: every gate refuses
    Anonymous on a public-default study, the raising gates with 401 and the
    narrowing one with the empty set."""
    await set_study_default_tier(
        study_access_ctx["pool"], study_idx=study_access_ctx["study_idx"], tier=Tier.PUBLIC
    )

    got = await _gate_admits(
        gate, study_access_ctx, caller=_anon(), min_tier=Tier.VIEWER, refusal_status=401
    )

    assert got is False


@pytest.mark.parametrize("row_default_tier", [Tier.PUBLIC, None], ids=["public-default", "no-row"])
def test_access_row_allows_refuses_anonymous(row_default_tier):
    """The predicate itself refuses Anonymous, on a public-default study and on
    the missing-study row it otherwise admits, so a gate without its own 401
    does not admit Anonymous."""
    row = None if row_default_tier is None else _access_row(default_tier=row_default_tier)
    assert _access_row_allows(row, caller=_anon(), min_tier=Tier.PUBLIC) is False


# ---------------------------------------------------------------------------
# Study-record read rule (study_record_view, caller_effective_tier, caller_tier_reaches)
# ---------------------------------------------------------------------------


def _access_row(*, owner_idx=99, access_tier=None, default_tier=Tier.MEMBER):
    return CallerStudyAccessRow(
        owner_idx=owner_idx, access_tier=access_tier, default_tier=default_tier
    )


@pytest.mark.parametrize(
    ("default_tier", "grant", "expected"),
    [
        (Tier.MEMBER, None, None),
        (Tier.MEMBER, Tier.VIEWER, StudyRecordView.SUMMARY),
        (Tier.ADMIN, Tier.VIEWER, StudyRecordView.SUMMARY),
        (Tier.ADMIN, Tier.MEMBER, StudyRecordView.SUMMARY),
        (Tier.MEMBER, Tier.MEMBER, StudyRecordView.FULL),
        (Tier.VIEWER, Tier.VIEWER, StudyRecordView.FULL),
        (Tier.PUBLIC, Tier.VIEWER, StudyRecordView.FULL),
    ],
)
def test_study_record_view_is_full_at_default_tier_and_summary_below(default_tier, grant, expected):
    row = _access_row(access_tier=grant, default_tier=default_tier)
    assert study_record_view(row, caller=_human_with_idx(7)) is expected


def test_study_record_view_is_public_through_the_public_default_alone():
    """No grant, not the owner, no bypass role: only the study's public default
    admits the caller, so they read the public view, not the full record."""
    row = _access_row(default_tier=Tier.PUBLIC)
    assert study_record_view(row, caller=_human_with_idx(7)) is StudyRecordView.PUBLIC


@pytest.mark.parametrize(
    ("owner_idx", "role"),
    [(7, SystemRole.USER), (99, SystemRole.WET_LAB_ADMIN)],
    ids=["owner", "bypass_role"],
)
def test_study_record_view_is_full_on_a_public_study_for_owner_and_bypass(owner_idx, role):
    row = _access_row(owner_idx=owner_idx, default_tier=Tier.PUBLIC)
    assert study_record_view(row, caller=_human_with_idx(7, role=role)) is StudyRecordView.FULL


def test_study_record_view_owner_is_full_even_without_a_row():
    row = _access_row(owner_idx=7, default_tier=Tier.ADMIN)
    assert study_record_view(row, caller=_human_with_idx(7)) is StudyRecordView.FULL


def test_study_record_view_bypass_role_is_full():
    caller = _human_with_idx(7, role=SystemRole.WET_LAB_ADMIN)
    assert study_record_view(_access_row(), caller=caller) is StudyRecordView.FULL


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (_access_row(owner_idx=7), Tier.ADMIN),  # owner, no row
        (_access_row(owner_idx=7, access_tier=Tier.VIEWER), Tier.ADMIN),
        (_access_row(access_tier=Tier.MEMBER), Tier.MEMBER),
        (_access_row(), Tier.PUBLIC),
    ],
)
def test_caller_effective_tier_reports_an_owner_as_admin(row, expected):
    assert caller_effective_tier(row, caller=_human_with_idx(7)) is expected


def test_caller_tier_reaches_ignores_a_bypass_role():
    """min_tier filters on the caller's relationship to the study, so a role
    that reads every study does not reach `viewer` on one it holds no grant on."""
    caller = _human_with_idx(7, role=SystemRole.WET_LAB_ADMIN)
    assert not caller_tier_reaches(_access_row(), caller=caller, tier=Tier.VIEWER)
    shared = _access_row(access_tier=Tier.MEMBER)
    assert caller_tier_reaches(shared, caller=caller, tier=Tier.MEMBER)
    assert not caller_tier_reaches(shared, caller=caller, tier=Tier.ADMIN)


def test_caller_tier_reaches_ignores_a_public_default():
    """min_tier filters on the caller's own tier, so a public default, which
    admits every signed-in caller to a read, does not lift a caller with no
    grant to `viewer`. They rank public there, as everywhere else."""
    public_study = _access_row(default_tier=Tier.PUBLIC)
    caller = _human_with_idx(7)
    assert caller_tier_reaches(public_study, caller=caller, tier=Tier.PUBLIC)
    assert not caller_tier_reaches(public_study, caller=caller, tier=Tier.VIEWER)


@pytest.mark.parametrize(
    ("row", "role", "expected"),
    [
        (_access_row(owner_idx=7, access_tier=Tier.ADMIN), SystemRole.USER, "owner"),
        (_access_row(access_tier=Tier.VIEWER, default_tier=Tier.PUBLIC), SystemRole.USER, "grant"),
        (_access_row(default_tier=Tier.PUBLIC), SystemRole.WET_LAB_ADMIN, "public"),
        (_access_row(), SystemRole.WET_LAB_ADMIN, "role"),
    ],
)
def test_study_access_via_names_the_strongest_reason(row, role, expected):
    assert study_access_via(row, caller=_human_with_idx(7, role=role)) == expected


# ---------------------------------------------------------------------------
# Metadata read tiers (caller_metadata_tiers, tier_at_least)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("held", list(Tier))
@pytest.mark.parametrize("required", list(Tier))
def test_tier_at_least_follows_privilege_not_spelling(held, required):
    """Tier is a StrEnum, so a bare >= would compare spellings; tier_at_least
    must follow the privilege order."""
    assert tier_at_least(held, required) is (TIER_RANK[held] >= TIER_RANK[required])


@pytest.mark.db
async def test_tier_order_matches_postgres_enum_order(postgres_pool):
    """The Python ranking and qiita.tier's declaration order must agree: the
    visibility functions compare tiers in SQL, the guards in Python, and a
    caller judged by both would otherwise be admitted by one and refused by
    the other."""
    labels = await postgres_pool.fetch(
        "SELECT e.enumlabel FROM pg_enum e"
        " JOIN pg_type t ON t.oid = e.enumtypid"
        " JOIN pg_namespace n ON n.oid = t.typnamespace"
        " WHERE n.nspname = 'qiita' AND t.typname = 'tier'"
        " ORDER BY e.enumsortorder"
    )
    assert [Tier(r["enumlabel"]) for r in labels] == sorted(_TIER_ORDER, key=_TIER_ORDER.get)


@pytest.mark.db
async def test_caller_metadata_tiers_anonymous_reads_at_public(postgres_pool):
    assert await caller_metadata_tiers(postgres_pool, _anon()) == CallerMetadataTiers(
        study_tiers={}, default=Tier.PUBLIC
    )


@pytest.mark.db
@pytest.mark.parametrize("role", [SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN])
async def test_caller_metadata_tiers_bypass_role_reads_at_admin_everywhere(study_access_ctx, role):
    """A bypass-role caller reads every value, including on a study they hold
    no grant on, without a per-study lookup."""
    caller = _human_with_idx(study_access_ctx["caller_idx"], role=role)
    tiers = await caller_metadata_tiers(study_access_ctx["pool"], caller)
    assert tiers == CallerMetadataTiers(study_tiers={}, default=Tier.ADMIN)
    assert tiers.tier_on(study_access_ctx["study_idx"]) is Tier.ADMIN


@pytest.mark.db
async def test_caller_metadata_tiers_maps_grants_and_ownership(study_access_ctx):
    """The caller reads at a grant's tier, at admin on an owned study even
    without a row, and at public on every other study."""
    pool = study_access_ctx["pool"]
    caller_idx = study_access_ctx["caller_idx"]
    owned_idx = await seed_study(
        pool, owner_idx=caller_idx, title=f"req-sa-owned-{secrets.token_hex(4)}"
    )
    try:
        await seed_study_access(
            pool,
            study_idx=study_access_ctx["study_idx"],
            principal_idx=caller_idx,
            access_tier=Tier.VIEWER,
        )

        tiers = await caller_metadata_tiers(pool, _human_with_idx(caller_idx))

        assert tiers == CallerMetadataTiers(
            study_tiers={study_access_ctx["study_idx"]: Tier.VIEWER, owned_idx: Tier.ADMIN},
            default=Tier.PUBLIC,
        )
        assert tiers.tier_on(owned_idx + 100_000) is Tier.PUBLIC
    finally:
        await teardown_entity_graph(
            pool, study_idxs=[owned_idx], biosample_idxs=[], prep_sample_idxs=[]
        )


@pytest.mark.db
async def test_caller_metadata_tiers_service_account_reads_at_its_grants(study_access_ctx):
    """A service account holds no role, so no bypass: it reads at whatever
    grants its principal holds, and public everywhere else."""
    from qiita_control_plane.auth.principal import ServiceAccount

    pool = study_access_ctx["pool"]
    service_idx = await pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        f"req-sa-svc-{secrets.token_hex(4)}",
        SystemRole.USER,
        SYSTEM_PRINCIPAL_IDX,
    )
    try:
        await seed_study_access(
            pool,
            study_idx=study_access_ctx["study_idx"],
            principal_idx=service_idx,
            access_tier=Tier.MEMBER,
        )
        caller = ServiceAccount(
            principal_idx=service_idx,
            name="svc",
            scopes=frozenset(),
            disabled=False,
            retired=False,
        )

        tiers = await caller_metadata_tiers(pool, caller)

        assert tiers == CallerMetadataTiers(
            study_tiers={study_access_ctx["study_idx"]: Tier.MEMBER}, default=Tier.PUBLIC
        )
    finally:
        # Ahead of the sweep: the grant references the principal deleted next.
        await pool.execute("DELETE FROM qiita.study_access WHERE principal_idx = $1", service_idx)
        await teardown_principals(pool, service_idx)


# ---------------------------------------------------------------------------
# classify_owned_resource_refusal / raise_for_owned_resource_refusal (pure)
# ---------------------------------------------------------------------------

_CALLER_IDX = 7
_OTHER_IDX = 8


@pytest.mark.parametrize(
    ("owner_idx", "retired", "bypasses_ownership", "expected"),
    [
        pytest.param(None, False, False, OwnedResourceRefusal.NOT_FOUND, id="missing"),
        pytest.param(None, False, True, OwnedResourceRefusal.NOT_FOUND, id="missing-bypass"),
        pytest.param(_CALLER_IDX, False, False, None, id="owned-live"),
        pytest.param(_CALLER_IDX, True, False, OwnedResourceRefusal.RETIRED, id="owned-retired"),
        pytest.param(_OTHER_IDX, False, False, OwnedResourceRefusal.NOT_OWNED, id="unowned-live"),
        pytest.param(_OTHER_IDX, True, False, OwnedResourceRefusal.NOT_FOUND, id="unowned-retired"),
        pytest.param(_OTHER_IDX, False, True, None, id="bypass-live"),
        pytest.param(_OTHER_IDX, True, True, OwnedResourceRefusal.RETIRED, id="bypass-retired"),
    ],
)
def test_classify_owned_resource_refusal(owner_idx, retired, bypasses_ownership, expected):
    """Tests the case where each combination of existence, ownership, retirement
    and bypass is classified: a missing resource is not found, an unowned live one
    not owned, an unowned retired one not found, a retired one the caller may act
    on retired, and anything else may be acted on."""
    refusal = classify_owned_resource_refusal(
        owner_idx,
        retired=retired,
        caller_idx=_CALLER_IDX,
        bypasses_ownership=bypasses_ownership,
    )

    assert refusal is expected


@pytest.mark.parametrize(
    ("refusal", "expected"),
    [
        (OwnedResourceRefusal.NOT_FOUND, (404, "widget 42 not found")),
        (OwnedResourceRefusal.NOT_OWNED, (403, "caller does not own widget 42")),
        (OwnedResourceRefusal.RETIRED, (409, "widget 42 is retired")),
    ],
    ids=["not-found", "not-owned", "retired"],
)
def test_raise_for_owned_resource_refusal(refusal, expected):
    """Tests the case where each refusal is raised: its status, with the detail
    naming the resource by its label and idx."""
    with pytest.raises(HTTPException) as exc_info:
        raise_for_owned_resource_refusal(refusal, resource_label="widget", resource_idx=42)

    assert (exc_info.value.status_code, exc_info.value.detail) == expected


def test_raise_for_owned_resource_refusal_none():
    """Tests the case where there is no refusal: nothing is raised."""
    raised = raise_for_owned_resource_refusal(None, resource_label="widget", resource_idx=42)

    assert raised is None

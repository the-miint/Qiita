"""Integration tests for /api/v1/study routes: POST, GET, PATCH, and the
bulk lookup-by-accession endpoint.

POST: covers happy-path creation across the three caller-role variants,
the lab-tech-on-behalf rule, auth / scope guards, the collapsed
owner-eligibility 422 surface (parametrized across the six
ineligibility shapes), Pydantic validation, and the route's
exception-mapping path (PI FK 422, owner non-user 422).

GET: covers the wiring-level cases (round-trip with POST, 401, missing
scope 403, 404, no-grant 403, viewer grant admitted); exhaustive tier-policy
edge cases live at the guard level in tests/auth/test_guards.py.
GET (list): who sees which study (owner, grantee, public-default, no access,
wet_lab_admin, anonymous), that the list and GET /study/{idx} agree, the
min_tier filter, full-text search, and cursor paging.

PATCH: covers the auth-bar variants (owner self, study admin tier,
wet_lab_admin role bypass), If-Match concurrency (428 / 412), body
validation (empty, extra-forbidden, explicit-null title, empty title),
the exception-mapping paths (PI FK 422, duplicate accession 409), and
the ETag bump.

POST /lookup-by-accession: covers resolved/missing wire shape, input
dedup preserving order, the no-per-row-access-predicate behavior, auth
and scope guards, and the request-model rejection paths.
"""

import asyncio
import secrets
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_STUDY_BY_IDX,
    URL_STUDY_LOOKUP,
    URL_STUDY_LOOKUP_BY_ACCESSION,
    URL_STUDY_PREFIX,
)
from qiita_common.auth_constants import Scope
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    EXPORT_ENTITY_ID,
    IDX_KEY,
    LEGACY_IDX_RESERVED_CEILING,
    StudyAccessVia,
    StudyRecordView,
    Tier,
)

from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.study import (
    get_or_create_study_by_ena_accessions,
    lock_study_accession,
)
from qiita_control_plane.routes import study as study_routes
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    seed_service_principal,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.unique_names import unique_accession

from .conftest import (
    OWNER_INELIGIBILITY_KINDS,
    IneligibilityKind,
    _grant_study_access,
    assert_owner_ineligibility_422,
    etag_for_row,
    resolve_ineligible_owner_idx,
)

pytestmark = pytest.mark.db


_SEED_PREFIX = "st-route"
_ELIGIBILITY_DETAIL = "owner is not eligible to own studies"


def _unique_title(prefix: str = "study") -> str:
    return f"{prefix}_{secrets.token_hex(4)}"


# ---------------------------------------------------------------------------
# Teardown
# ---------------------------------------------------------------------------


async def _cleanup_tracked(pool, created: dict) -> None:
    """Drop every test-created row: the study graph, then the service subtype
    rows, then the principals."""
    await teardown_entity_graph(
        pool, study_idxs=created["study"], biosample_idxs=[], prep_sample_idxs=[]
    )
    if created["service_account_principals"]:
        await pool.execute(
            "DELETE FROM qiita.service_account WHERE principal_idx = ANY($1::bigint[])",
            created["service_account_principals"],
        )
    all_principals = created["user_principals"] + created["service_account_principals"]
    await delete_principal(pool, all_principals)


# ---------------------------------------------------------------------------
# Per-test ctx fixture
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture wrapping role_keyed_clients with a route-specific
    `created` tracker the teardown reads.

    The session principals (admin, wet_lab_admin, regular_user) are
    fixture-managed and never go in the cleanup list."""
    created: dict = {
        "study": [],
        "user_principals": [],
        "service_account_principals": [],
    }
    yield {**role_keyed_clients, "created": created}
    await _cleanup_tracked(role_keyed_clients["pool"], created)


@pytest_asyncio.fixture
async def no_study_write_client(make_pat_client):
    """A regular_user PAT with a scope set that EXCLUDES Scope.STUDY_WRITE —
    drives the require_scope guard's missing-scope 403."""
    return await make_pat_client(label="st-no-write", scopes=[Scope.SELF_PROFILE])


# ---------------------------------------------------------------------------
# Route-call helper
# ---------------------------------------------------------------------------


async def _post_study(client, ctx, **body):
    """POST the create-study route and, on 201, track created rows for cleanup."""
    resp = await client.post(URL_STUDY_PREFIX, json=body)
    if resp.status_code == 201:
        rj = resp.json()
        ctx["created"]["study"].append(rj["study_idx"])
    return resp


# ===========================================================================
# Happy paths
# ===========================================================================


async def test_post_study_regular_user_self_owner_idx_omitted(ctx):
    """Body without owner_idx defaults to caller-creates-own-study; the
    auto-grant ADMIN row targets the caller, granted_by_idx = caller."""
    title = _unique_title("self-omitted")
    resp = await _post_study(ctx["user"], ctx, title=title)
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    assert rj["study_idx"] > 0
    assert rj["owner_idx"] == ctx["user_session"]["principal_idx"]
    assert rj["created_by_idx"] == ctx["user_session"]["principal_idx"]
    assert rj["title"] == title
    # An omitted default_tier falls back to member.
    assert rj["default_tier"] == Tier.MEMBER

    grant = await ctx["pool"].fetchrow(
        "SELECT access_tier, granted_by_idx"
        " FROM qiita.study_access"
        " WHERE study_idx = $1 AND principal_idx = $2",
        rj["study_idx"],
        rj["owner_idx"],
    )
    assert grant["access_tier"] == Tier.ADMIN
    assert grant["granted_by_idx"] == ctx["user_session"]["principal_idx"]


async def test_post_study_regular_user_self_owner_idx_explicit(ctx):
    """An explicit owner_idx that equals the caller's principal_idx is
    treated the same as omitting it — no on-behalf rule trip."""
    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("self-explicit"),
        owner_idx=ctx["user_session"]["principal_idx"],
    )
    assert resp.status_code == 201, resp.text


async def test_post_study_full_body_round_trips(ctx):
    """Every settable column on StudyCreate, including extra_metadata
    and a non-default default_tier, is reflected in the response."""
    extra = {"site": "ucsd", "project_type": "METAGENOMIC", "vamps_id": "VAMPS-1"}
    title = _unique_title("full")
    resp = await _post_study(
        ctx["user"],
        ctx,
        title=title,
        alias="p-1",
        description="desc",
        abstract="abs",
        funding="NIH-R01",
        ena_study_accession="ERP000001",
        bioproject_accession="PRJNA000001",
        notes="notes-1",
        extra_metadata=extra,
        default_tier=Tier.VIEWER,
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    caller_idx = ctx["user_session"]["principal_idx"]
    expected = {
        "view": StudyRecordView.FULL,
        # Auto-generated by the DB; copy actual into expected so the
        # equality confirms field presence without pinning the values.
        "study_idx": rj["study_idx"],
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        # Read from the table independently of the route under test.
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.STUDY, entity_idx=rj["study_idx"]
        ),
        "owner_idx": caller_idx,
        "principal_investigator_idx": None,
        "title": title,
        "alias": "p-1",
        "description": "desc",
        "abstract": "abs",
        "funding": "NIH-R01",
        "ena_study_accession": "ERP000001",
        "bioproject_accession": "PRJNA000001",
        "notes": "notes-1",
        "last_submission_at": None,
        "submission_error": None,
        "extra_metadata": extra,
        "default_tier": Tier.VIEWER,
        "created_by_idx": caller_idx,
    }
    assert rj == expected


async def test_post_study_wet_lab_admin_on_behalf_of_other_user(ctx):
    """A wet_lab_admin can name a different user as owner; the admin is
    `created_by_idx`, the named user is `owner_idx`, and the auto-grant
    ADMIN row targets the named user (not the admin)."""
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="wet-target")
    ctx["created"]["user_principals"].append(target_idx)

    resp = await _post_study(
        ctx["wet"],
        ctx,
        title=_unique_title("wet-onbehalf"),
        owner_idx=target_idx,
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    assert rj["owner_idx"] == target_idx
    assert rj["created_by_idx"] == ctx["wet_session"]["principal_idx"]

    grant = await ctx["pool"].fetchrow(
        "SELECT access_tier, granted_by_idx"
        " FROM qiita.study_access"
        " WHERE study_idx = $1 AND principal_idx = $2",
        rj["study_idx"],
        target_idx,
    )
    assert grant["access_tier"] == Tier.ADMIN
    assert grant["granted_by_idx"] == ctx["wet_session"]["principal_idx"]

    # The admin caller does NOT get a study_access row from the auto-grant.
    admin_grant = await ctx["pool"].fetchval(
        "SELECT 1 FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        rj["study_idx"],
        ctx["wet_session"]["principal_idx"],
    )
    assert admin_grant is None


async def test_post_study_system_admin_on_behalf_of_other_user(ctx):
    """A system_admin is also above the wet_lab_admin threshold so the
    on-behalf path is open to them too."""
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="adm-target")
    ctx["created"]["user_principals"].append(target_idx)

    resp = await _post_study(
        ctx["admin"],
        ctx,
        title=_unique_title("adm-onbehalf"),
        owner_idx=target_idx,
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["owner_idx"] == target_idx


async def test_post_study_with_principal_investigator(ctx):
    """A valid principal_investigator_idx pointing at a user-kind
    principal is accepted and round-trips through the response."""
    pi_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="pi-good")
    ctx["created"]["user_principals"].append(pi_idx)

    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("with-pi"),
        principal_investigator_idx=pi_idx,
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["principal_investigator_idx"] == pi_idx


# ===========================================================================
# Lab-tech-on-behalf rule
# ===========================================================================


async def test_post_study_regular_user_setting_other_owner_idx_403(ctx):
    """A regular USER caller cannot set owner_idx to a different
    principal — only wet_lab_admin or higher passes the on-behalf rule."""
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="reg-target")
    ctx["created"]["user_principals"].append(target_idx)

    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("reg-onbehalf"),
        owner_idx=target_idx,
    )
    assert resp.status_code == 403
    assert "wet_lab_admin or higher" in resp.json()["detail"]


# ===========================================================================
# Auth / scope guards
# ===========================================================================


async def test_post_study_anonymous_401(ctx):
    """No Authorization header → require_complete_profile chain raises 401."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(URL_STUDY_PREFIX, json={"title": _unique_title("anon")})
    assert resp.status_code == 401


async def test_post_study_user_without_study_write_scope_403(ctx, no_study_write_client):
    """A regular_user PAT that omits Scope.STUDY_WRITE is rejected by
    require_scope before the route body runs."""
    resp = await no_study_write_client.post(
        URL_STUDY_PREFIX, json={"title": _unique_title("no-scope")}
    )
    assert resp.status_code == 403
    assert "study:write" in resp.json()["detail"]


# ===========================================================================
# Owner eligibility — collapsed 422 surface
# ===========================================================================
# Like the biosample handler, all ineligibility cases collapse to the
# same 422 detail to avoid leaking principal-state to callers probing
# arbitrary owner_idx values. Kept as one parametrized test so each kind
# still locks in that the matching backend code path emits 422 — a
# regression where one input accidentally yields 500 / 409 / 201 still
# surfaces here.


@pytest.mark.parametrize("kind", OWNER_INELIGIBILITY_KINDS)
async def test_post_study_owner_ineligibility_422(ctx, kind: IneligibilityKind):
    owner_idx = await resolve_ineligible_owner_idx(
        ctx["pool"],
        kind=kind,
        prefix=f"{_SEED_PREFIX}-elig",
        created=ctx["created"],
    )

    async def _post(idx: int):
        return await _post_study(
            ctx["wet"],
            ctx,
            title=_unique_title(f"elig-{kind}"),
            owner_idx=idx,
        )

    await assert_owner_ineligibility_422(
        post_with_owner_idx=_post,
        expected_detail=_ELIGIBILITY_DETAIL,
        owner_idx=owner_idx,
    )


# ===========================================================================
# Body validation
# ===========================================================================


async def test_post_study_empty_body_422(ctx):
    """Pydantic rejects {} because title is required."""
    resp = await ctx["user"].post(URL_STUDY_PREFIX, json={})
    assert resp.status_code == 422


async def test_post_study_empty_title_422(ctx):
    """Pydantic min_length=1 rejects an empty title."""
    resp = await ctx["user"].post(URL_STUDY_PREFIX, json={"title": ""})
    assert resp.status_code == 422


async def test_post_study_unknown_key_422(ctx):
    """A key StudyCreate does not define is a 422 (see its model_config)."""
    resp = await _post_study(ctx["user"], ctx, title=_unique_title("unknown-key"), study_id=1)
    assert resp.status_code == 422


# ===========================================================================
# Repository exception mapping
# ===========================================================================


async def test_post_study_unknown_pi_idx_422(ctx):
    """A principal_investigator_idx past the highest existing idx hits
    tg_principal_must_be_user (BEFORE-INSERT trigger fires ahead of the
    FK constraint), so all bad-PI inputs collapse to one 422 message."""
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.principal")
    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("bad-pi"),
        principal_investigator_idx=max_idx + 100_000,
    )
    assert resp.status_code == 422
    assert (
        resp.json()["detail"] == "principal_investigator_idx must reference a user-kind principal"
    )


async def test_post_study_pi_idx_is_service_account_422(ctx):
    """A service-account-kind PI trips the user-kind trigger; the route
    maps it to 422 with the disambiguated principal_investigator message."""
    svc_idx = await seed_service_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="pi-svc")
    ctx["created"]["service_account_principals"].append(svc_idx)

    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("pi-svc"),
        principal_investigator_idx=svc_idx,
    )
    assert resp.status_code == 422
    assert (
        resp.json()["detail"] == "principal_investigator_idx must reference a user-kind principal"
    )


async def test_post_study_duplicate_ena_accession_409(ctx):
    """Tests the case where two POSTs supply the same non-null
    ena_study_accession: the second trips the
    study_ena_study_accession_unique constraint and the route maps it
    to 409 with the per-column detail."""
    shared_accession = f"ERP{secrets.token_hex(4)}"

    first = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("dup-first"),
        ena_study_accession=shared_accession,
    )
    assert first.status_code == 201, first.text

    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("dup-second"),
        ena_study_accession=shared_accession,
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == "ena_study_accession already in use"


async def test_post_study_duplicate_bioproject_accession_409(ctx):
    """Tests the case where two POSTs supply the same non-null
    bioproject_accession: the second trips the
    study_bioproject_accession_unique constraint and the route maps it
    to 409 with the per-column detail."""
    shared_accession = f"PRJNA{secrets.token_hex(4)}"

    first = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("dup-bp-first"),
        bioproject_accession=shared_accession,
    )
    assert first.status_code == 201, first.text

    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("dup-bp-second"),
        bioproject_accession=shared_accession,
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == "bioproject_accession already in use"


async def test_post_study_two_null_ena_accessions_both_succeed(ctx):
    """Tests the case where two POSTs both omit ena_study_accession:
    Postgres UNIQUE treats NULLs as distinct, so two NULLs do not
    collide."""
    first = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("null-first"),
    )
    assert first.status_code == 201, first.text
    assert first.json()["ena_study_accession"] is None

    second = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("null-second"),
    )
    assert second.status_code == 201, second.text
    assert second.json()["ena_study_accession"] is None


# ===========================================================================
# Explicit study_idx — the band reserved for studies from legacy Qiita
# ===========================================================================


async def _free_reserved_study_idx(pool) -> int:
    """An idx in the reserved band that no study holds. Picked at random rather
    than lowest-free so tests running at once do not reach for the same one."""
    idx = await pool.fetchval(
        "SELECT i FROM generate_series(1, $1::int - 1) AS i"
        " WHERE NOT EXISTS (SELECT 1 FROM qiita.study WHERE idx = i)"
        " ORDER BY random() LIMIT 1",
        LEGACY_IDX_RESERVED_CEILING,
    )
    assert idx is not None, "every study_idx in the reserved band is taken"
    return idx


async def test_post_study_system_admin_explicit_study_idx_lands_there(ctx):
    """A system_admin's explicit study_idx is the row's idx, on behalf of another
    owner, and the row gets what a minted one does: its export_entity_id and
    the owner's ADMIN study_access row."""
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="idx-owner")
    ctx["created"]["user_principals"].append(target_idx)
    study_idx = await _free_reserved_study_idx(ctx["pool"])

    resp = await _post_study(
        ctx["admin"],
        ctx,
        title=_unique_title("explicit-idx"),
        study_idx=study_idx,
        owner_idx=target_idx,
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    assert rj["study_idx"] == study_idx
    assert rj["owner_idx"] == target_idx
    assert rj["export_entity_id"] == await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx
    )
    grant = await ctx["pool"].fetchval(
        "SELECT access_tier FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        target_idx,
    )
    assert grant == Tier.ADMIN


async def test_post_study_without_study_idx_mints_above_reserved_band(ctx):
    """A minted idx is at or above LEGACY_IDX_RESERVED_CEILING. Pins the constant
    against the identity the database actually runs: a ceiling set above it
    would admit explicit idxs the identity also mints."""
    resp = await _post_study(ctx["user"], ctx, title=_unique_title("minted-idx"))
    assert resp.status_code == 201, resp.text
    assert resp.json()["study_idx"] >= LEGACY_IDX_RESERVED_CEILING


@pytest.mark.parametrize("role", ["wet", "user"])
async def test_post_study_explicit_study_idx_below_system_admin_403(ctx, role):
    """An explicit study_idx is system_admin only; wet_lab_admin, which may
    create on behalf of others, still may not choose the idx."""
    study_idx = await _free_reserved_study_idx(ctx["pool"])

    resp = await _post_study(
        ctx[role], ctx, title=_unique_title(f"idx-{role}"), study_idx=study_idx
    )
    assert resp.status_code == 403, resp.text
    assert "requires system_admin" in resp.json()["detail"]
    assert await ctx["pool"].fetchval("SELECT 1 FROM qiita.study WHERE idx = $1", study_idx) is None


async def test_post_study_explicit_study_idx_in_use_409(ctx):
    """A second create at the same explicit study_idx trips study_pkey and maps
    to 409 with the per-column detail."""
    study_idx = await _free_reserved_study_idx(ctx["pool"])
    first = await _post_study(
        ctx["admin"], ctx, title=_unique_title("idx-first"), study_idx=study_idx
    )
    assert first.status_code == 201, first.text

    resp = await _post_study(
        ctx["admin"], ctx, title=_unique_title("idx-second"), study_idx=study_idx
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == "study_idx already in use"


async def test_post_study_explicit_study_idx_at_ceiling_422(ctx):
    """The ceiling itself is outside the band: it is the identity's first value."""
    resp = await _post_study(
        ctx["admin"],
        ctx,
        title=_unique_title("idx-ceiling"),
        study_idx=LEGACY_IDX_RESERVED_CEILING,
    )
    assert resp.status_code == 422, resp.text


# ===========================================================================
# GET /api/v1/study/{study_idx} — wiring tests
# ===========================================================================
# Tier-policy edge cases (default_tier resolution, public-by-absence,
# bypass_role semantics) are exhaustively covered at the guard level in
# tests/auth/test_guards.py. The route tests below confirm only that the
# guard is wired to the GET handler and that the happy-path response
# matches what POST returned for the same row.


@pytest_asyncio.fixture
async def no_study_read_client(make_pat_client):
    """A regular_user PAT with a scope set that EXCLUDES Scope.STUDY_READ —
    drives the GET route's require_scope guard's missing-scope 403."""
    return await make_pat_client(label="st-no-read", scopes=[Scope.SELF_PROFILE])


async def test_get_study_returns_same_shape_as_post(ctx):
    """A study created via POST round-trips through GET unchanged — same
    fields, same values, including JSONB extra_metadata."""
    extra = {"site": "ucsd", "project_type": "METAGENOMIC", "vamps_id": "VAMPS-1"}
    title = _unique_title("get-roundtrip")
    create_resp = await _post_study(
        ctx["user"],
        ctx,
        title=title,
        alias="alias-1",
        description="desc",
        abstract="abs",
        funding="NIH-R01",
        ena_study_accession="ERP000001",
        notes="notes-1",
        extra_metadata=extra,
        default_tier=Tier.VIEWER,
    )
    assert create_resp.status_code == 201, create_resp.text
    posted = create_resp.json()

    # Owner has ADMIN auto-grant which beats the viewer default_tier;
    # the same client therefore passes the read-access policy.
    get_resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=posted["study_idx"]))
    assert get_resp.status_code == 200, get_resp.text
    assert get_resp.json() == posted


async def test_get_study_anonymous_401(ctx):
    """No Authorization header → require_scope chain raises 401 ahead of
    any DB lookup."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_STUDY_BY_IDX.format(study_idx=1))
    assert resp.status_code == 401


async def test_get_study_user_without_study_read_scope_403(ctx, no_study_read_client):
    """A regular_user PAT that omits Scope.STUDY_READ is rejected by
    require_scope before the access guard runs."""
    create_resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("get-no-scope"),
    )
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await no_study_read_client.get(URL_STUDY_BY_IDX.format(study_idx=study_idx))
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_get_study_nonexistent_404(ctx):
    """An idx past the highest existing study yields 404 for a
    wet_lab_admin caller. The require_study_access bypass path returns
    without a DB lookup, so this 404 is sourced from the
    require_study_exists guard composed alongside it."""
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["wet"].get(URL_STUDY_BY_IDX.format(study_idx=max_idx + 100_000))
    assert resp.status_code == 404


async def test_get_study_without_grant_403(ctx):
    """A regular user with no study_access row on a study whose
    default_tier is 'member' has effective tier public-by-absence, below
    the record minimum of 'viewer', and receives 403."""
    # Create the study as a wet_lab_admin on behalf of a fresh user so
    # the regular_user caller in ctx is NOT the owner (owner has the
    # ADMIN auto-grant which would otherwise pass any tier check).
    other_owner = await seed_user_principal(
        ctx["pool"], prefix=_SEED_PREFIX, suffix="get-403-owner"
    )
    ctx["created"]["user_principals"].append(other_owner)

    create_resp = await _post_study(
        ctx["wet"],
        ctx,
        title=_unique_title("get-403"),
        owner_idx=other_owner,
        default_tier=Tier.MEMBER,
    )
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=study_idx))
    assert resp.status_code == 403
    assert "requires a grant" in resp.json()["detail"]


@pytest.mark.parametrize(
    ("default_tier", "grant", "status", "view"),
    [
        (Tier.MEMBER, Tier.VIEWER, 200, StudyRecordView.SUMMARY),
        (Tier.ADMIN, Tier.VIEWER, 200, StudyRecordView.SUMMARY),
        (Tier.ADMIN, Tier.MEMBER, 200, StudyRecordView.SUMMARY),
        (Tier.MEMBER, Tier.MEMBER, 200, StudyRecordView.FULL),
        (Tier.MEMBER, None, 403, None),
        (Tier.PUBLIC, None, 200, StudyRecordView.PUBLIC),
        (Tier.PUBLIC, Tier.VIEWER, 200, StudyRecordView.FULL),
    ],
)
async def test_get_study_view_follows_the_callers_tier(ctx, default_tier, grant, status, view):
    """The full record at or above the study's default_tier; below it, a grant
    reads only the summary, which carries none of the record's private fields.
    A caller whom only a public default admits reads the public view, with the
    fields that docs/architecture/data-model.md lists for it."""
    other_owner = await seed_user_principal(
        ctx["pool"], prefix=_SEED_PREFIX, suffix=f"view-{secrets.token_hex(3)}"
    )
    ctx["created"]["user_principals"].append(other_owner)
    created = await _post_study(
        ctx["wet"],
        ctx,
        title=_unique_title("view"),
        owner_idx=other_owner,
        default_tier=default_tier,
        description="a description",
        abstract="an abstract",
        funding="a grant",
        notes="private note",
        extra_metadata={"k": "v"},
    )
    assert created.status_code == 201, created.text
    study_idx = created.json()["study_idx"]
    if grant:
        await _grant_study_access(
            ctx,
            study_idx=study_idx,
            principal_idx=ctx["user_session"]["principal_idx"],
            access_tier=grant,
            granted_by_idx=other_owner,
        )

    resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=study_idx))
    assert resp.status_code == status, resp.text
    if view is None:
        return
    body = resp.json()
    assert body["view"] == view
    if view == StudyRecordView.SUMMARY:
        assert set(body) == {
            "view",
            "study_idx",
            "export_entity_id",
            "title",
            "alias",
            "bioproject_accession",
            "ena_study_accession",
            "default_tier",
            "updated_at",
        }
        assert body["export_entity_id"] == await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx
        )
        assert ETAG_HEADER not in resp.headers
    elif view == StudyRecordView.PUBLIC:
        assert set(body) == {
            "view",
            "export_entity_id",
            "title",
            "alias",
            "description",
            "abstract",
            "funding",
            "bioproject_accession",
            "ena_study_accession",
            "default_tier",
        }
        assert (body["description"], body["abstract"], body["funding"]) == (
            "a description",
            "an abstract",
            "a grant",
        )
        assert body["export_entity_id"] == await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx
        )
        assert ETAG_HEADER not in resp.headers
    else:
        assert body["notes"] == "private note"


async def test_get_study_sets_etag_header(ctx):
    """Tests the case where GET returns the row's ETag header so a client can
    feed it as the If-Match value on a subsequent PATCH (mirrors the biosample
    and sequenced-sample read handlers)."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("get-etag"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)


# ===========================================================================
# PATCH /api/v1/study/{study_idx}
# ===========================================================================


def _assert_etag_quoted(resp) -> None:
    """Confirm the ETag header is present and wrapped in double quotes
    (RFC 7232 entity-tag grammar). The inside is opaque-by-contract."""
    etag = resp.headers.get(ETAG_HEADER)
    assert etag is not None and etag.startswith('"') and etag.endswith('"')


async def _post_study_owned_by_other(ctx) -> int:
    """Seed a study owned by a fresh user (not any of the role-keyed
    session principals), via wet_lab_admin on-behalf. Returns the
    study_idx; tracks the owner principal and the study for cleanup."""
    other_owner = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="patch-other")
    ctx["created"]["user_principals"].append(other_owner)
    resp = await _post_study(
        ctx["wet"],
        ctx,
        title=_unique_title("patch-other"),
        owner_idx=other_owner,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["study_idx"]


async def test_patch_study_owner_self_patch_happy_path(ctx):
    """Tests the case where a study's owner PATCHes their own study via
    the owner-bypass path inside require_study_access (no explicit
    study_access row needed). Response is a full StudyResponse and only
    the targeted column changed."""
    create_resp = await _post_study(
        ctx["user"], ctx, title=_unique_title("patch-self"), alias="alias-pre"
    )
    assert create_resp.status_code == 201, create_resp.text
    posted = create_resp.json()
    study_idx = posted["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"alias": "alias-post"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)
    rj = resp.json()
    expected = {**posted, "alias": "alias-post", "updated_at": rj["updated_at"]}
    assert rj == expected


async def test_patch_study_admin_tier_grant_happy_path(ctx):
    """Tests the case where a non-owner caller who holds an explicit
    Tier.ADMIN study_access grant patches the study successfully
    (Tier.ADMIN is the min_tier the route requires)."""
    study_idx = await _post_study_owned_by_other(ctx)
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"notes": "patched-by-tier-admin"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["notes"] == "patched-by-tier-admin"


async def test_patch_study_wet_lab_admin_role_bypass(ctx):
    """Tests the case where a wet_lab_admin who has no study_access on
    the study patches successfully via the bypass_role path inside
    require_study_access (no DB access-tier lookup runs)."""
    study_idx = await _post_study_owned_by_other(ctx)
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["wet"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"notes": "patched-by-wet"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["notes"] == "patched-by-wet"


async def test_patch_study_etag_advances_on_ena_accession_round_trip(ctx):
    """Tests the case where a PATCH writes a new ena_study_accession
    and the response's ETag advances past the If-Match value (the
    study_set_updated_at trigger bumps updated_at on every UPDATE, and
    the route surfaces that bump as the new ETag)."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-etag"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    new_acc = f"ERP{secrets.token_hex(4)}"

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"ena_study_accession": new_acc},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    new_etag = resp.headers[ETAG_HEADER]
    assert new_etag != if_match
    assert resp.json()["ena_study_accession"] == new_acc


async def test_patch_study_sets_bioproject_accession(ctx):
    """Tests the case where a PATCH writes a new bioproject_accession; the
    column is on the study PATCH surface and the response reflects it."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-bp"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    new_acc = f"PRJNA{secrets.token_hex(4)}"

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"bioproject_accession": new_acc},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["bioproject_accession"] == new_acc


async def test_study_clear_submission_error_on_new_attempt_trigger(ctx):
    """Tests the case where bumping last_submission_at on a study row nulls a
    previously set submission_error via the shared clear-on-new-attempt
    trigger. Driven at the DB layer because the submission-tracking columns
    are subsystem-owned and are not on the study PATCH surface."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("trig"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    pool = ctx["pool"]

    # Seed a submission_error without touching last_submission_at; the trigger
    # keys off last_submission_at, so it does not fire on this UPDATE.
    await pool.execute(
        "UPDATE qiita.study SET submission_error = $2 WHERE idx = $1",
        study_idx,
        "ENA timed out",
    )
    # Bump last_submission_at alone; the trigger fires and nulls the error.
    await pool.execute(
        "UPDATE qiita.study SET last_submission_at = $2 WHERE idx = $1",
        study_idx,
        datetime(2026, 2, 1, 8, 30, tzinfo=UTC),
    )

    row = await pool.fetchrow(
        "SELECT last_submission_at, submission_error FROM qiita.study WHERE idx = $1",
        study_idx,
    )
    assert row["last_submission_at"] is not None
    assert row["submission_error"] is None


@pytest.mark.parametrize(
    "field, value",
    [
        ("last_submission_at", "2026-02-01T08:30:00+00:00"),
        ("submission_error", "boom"),
    ],
)
async def test_patch_study_submission_field_forbidden_422(ctx, field, value):
    """Tests the case where a PATCH targets a submission-tracking column.
    These columns are subsystem-owned and absent from StudyPatchRequest, so
    extra='forbid' rejects the body with 422 — no owner or admin can write
    submission state through the (owner-accessible) study PATCH route."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-sub"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={field: value},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


async def test_patch_study_anonymous_401(ctx):
    """Tests the case where the request carries no Authorization header.
    require_scope raises 401 before any DB lookup."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.patch(
            URL_STUDY_BY_IDX.format(study_idx=1),
            json={"alias": "x"},
            headers={IF_MATCH_HEADER: '"unused"'},
        )
    assert resp.status_code == 401


async def test_patch_study_caller_without_study_write_scope_403(ctx, no_study_write_client):
    """Tests the case where the caller's PAT carries a scope set that
    excludes Scope.STUDY_WRITE. require_scope rejects with 403 before
    any access guard runs."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-no-scope"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await no_study_write_client.patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"alias": "x"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 403
    assert "study:write" in resp.json()["detail"]


async def test_patch_study_caller_with_scope_without_tier_403(ctx):
    """Tests the case where a regular user holds Scope.STUDY_WRITE but
    is not the owner and has no Tier.ADMIN study_access grant on the
    study. require_study_access returns 403."""
    study_idx = await _post_study_owned_by_other(ctx)
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"alias": "x"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 403


async def test_patch_study_nonexistent_404(ctx):
    """Tests the case where a wet_lab_admin attempts to PATCH an idx
    past the highest existing study. require_study_access's bypass-role
    path returns without a DB lookup, so the 404 surfaces from the
    require_study_exists guard composed alongside it."""
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["wet"].patch(
        URL_STUDY_BY_IDX.format(study_idx=max_idx + 100_000),
        json={"alias": "x"},
        headers={IF_MATCH_HEADER: '"unused"'},
    )
    assert resp.status_code == 404


async def test_patch_study_mismatched_if_match_412(ctx):
    """Tests the case where the caller sends an If-Match value that does
    not equal the row's current ETag (e.g., a stale value). The
    FOR UPDATE preflight returns 412 and no UPDATE runs."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-412"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"alias": "x"},
        headers={IF_MATCH_HEADER: '"stale"'},
    )
    assert resp.status_code == 412
    assert resp.json()["detail"] == "If-Match did not match"


async def test_patch_study_missing_if_match_428(ctx):
    """Tests the case where the caller omits the If-Match header.
    require_if_match raises 428 once the auth and existence gates pass."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-428"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx), json={"alias": "x"}
    )
    assert resp.status_code == 428
    assert resp.json()["detail"] == "If-Match header required"


async def test_patch_study_empty_body_422(ctx):
    """Tests the case where the body is `{}`. PatchRequestModel's
    at_least_one_field validator rejects empty bodies with 422."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-empty"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


async def test_patch_study_extra_forbidden_field_422(ctx):
    """Tests the case where the body names a field outside
    StudyPatchRequest's field set (owner_idx is intentionally excluded
    from the patchable set). Pydantic extra='forbid' rejects with 422."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-extra"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"owner_idx": ctx["user_session"]["principal_idx"]},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


async def test_patch_study_explicit_null_title_422(ctx):
    """Tests the case where the caller sends `{"title": null}`. The
    shared NOT_NULL_FIELDS validator on PatchRequestModel rejects with
    422 since title backs a NOT NULL column."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-null"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"title": None},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422
    assert "title" in resp.text


async def test_patch_study_empty_title_422(ctx):
    """Tests the case where the caller sends `{"title": ""}`. Pydantic
    min_length=1 on the field rejects with 422 before any DB work."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-empty-title"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"title": ""},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


async def test_patch_study_unknown_pi_idx_422(ctx):
    """Tests the case where a PATCH supplies a principal_investigator_idx
    past the highest existing principal. tg_principal_must_be_user
    fires (BEFORE-INSERT trigger ahead of the FK constraint); the route
    maps the RaiseError to 422 with the disambiguated PI message."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-bad-pi"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.principal")

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"principal_investigator_idx": max_idx + 100_000},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422
    assert (
        resp.json()["detail"] == "principal_investigator_idx must reference a user-kind principal"
    )


async def test_patch_study_pi_is_service_account_422(ctx):
    """Tests the case where the candidate principal_investigator_idx
    points at a service-account-kind principal. tg_principal_must_be_user
    trips; the route maps it to 422 with the disambiguated PI message."""
    create_resp = await _post_study(ctx["user"], ctx, title=_unique_title("patch-pi-svc"))
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    svc_idx = await seed_service_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="patch-pi-svc")
    ctx["created"]["service_account_principals"].append(svc_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"principal_investigator_idx": svc_idx},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422
    assert (
        resp.json()["detail"] == "principal_investigator_idx must reference a user-kind principal"
    )


async def test_patch_study_duplicate_ena_accession_409(ctx):
    """Tests the case where a PATCH would set ena_study_accession to a
    value already held by another study. The
    study_ena_study_accession_unique constraint fires; the route maps
    the unique-violation to 409 via the shared
    raise_for_unique_violation helper."""
    shared_accession = f"ERP{secrets.token_hex(4)}"
    first = await _post_study(
        ctx["user"], ctx, title=_unique_title("patch-dup-1"), ena_study_accession=shared_accession
    )
    assert first.status_code == 201, first.text
    second = await _post_study(ctx["user"], ctx, title=_unique_title("patch-dup-2"))
    assert second.status_code == 201, second.text
    study_idx = second.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"ena_study_accession": shared_accession},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"] == "ena_study_accession already in use"


async def test_patch_study_duplicate_bioproject_accession_409(ctx):
    """Tests the case where a PATCH would set bioproject_accession to a
    value already held by another study: the
    study_bioproject_accession_unique constraint fires and the route maps
    the unique-violation to 409 with the per-column detail."""
    shared_accession = f"PRJNA{secrets.token_hex(4)}"
    first = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("patch-dup-bp-1"),
        bioproject_accession=shared_accession,
    )
    assert first.status_code == 201, first.text
    second = await _post_study(ctx["user"], ctx, title=_unique_title("patch-dup-bp-2"))
    assert second.status_code == 201, second.text
    study_idx = second.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)

    resp = await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={"bioproject_accession": shared_accession},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"] == "bioproject_accession already in use"


# ===========================================================================
# Writes naming the accession of a study another transaction holds uncommitted
# ===========================================================================
# A first ENA import creates its study and registers into it in one transaction,
# so the study row stays uncommitted for as long as registration runs. A native
# create or edit naming the same accession waits on that row's unique-index entry;
# the route bounds the wait and answers 409, rather than holding the
# request until the app pool's command_timeout ends it in a 500.

_HOLDER_WAIT_BOUND_MS = 300


@asynccontextmanager
async def _import_creating_study(ctx, *, bioproject: str, ena_study: str):
    """Hold a study open as a first ENA import does: created under the accession
    lock and not yet committed. Rolls back on exit, as a failed import does."""
    async with ctx["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await lock_study_accession(conn, bioproject_accession=bioproject)
            _, created = await get_or_create_study_by_ena_accessions(
                conn,
                bioproject_accession=bioproject,
                ena_study_accession=ena_study,
                owner_idx=ctx["user_session"]["principal_idx"],
                created_by_idx=ctx["user_session"]["principal_idx"],
                title=_unique_title("importing"),
            )
            assert created
            yield conn
        finally:
            await tr.rollback()


def _accession_pair() -> dict[str, str]:
    return {
        "bioproject_accession": f"PRJEB{secrets.randbelow(10**9):09d}",
        "ena_study_accession": f"ERP{secrets.randbelow(10**9):09d}",
    }


async def _patch_new_study(ctx, field: str, value: str):
    created = await _post_study(ctx["user"], ctx, title=_unique_title("patch-held"))
    assert created.status_code == 201, created.text
    study_idx = created.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    return await ctx["user"].patch(
        URL_STUDY_BY_IDX.format(study_idx=study_idx),
        json={field: value},
        headers={IF_MATCH_HEADER: if_match},
    )


@pytest.mark.parametrize("verb", ["post", "patch"])
@pytest.mark.parametrize("field", ["bioproject_accession", "ena_study_accession"])
async def test_write_naming_an_accession_an_import_holds_answers_409(ctx, monkeypatch, verb, field):
    """Whether the import commits (and the write is then a 409) or rolls back (and
    the write then lands) is not known while it runs; the answer is a 409 (why:
    `routes.study._accession_held`), sent while the import still holds the study."""
    monkeypatch.setattr(study_routes, "_ACCESSION_WRITE_LOCK_TIMEOUT_MS", _HOLDER_WAIT_BOUND_MS)
    accessions = _accession_pair()
    async with _import_creating_study(
        ctx,
        bioproject=accessions["bioproject_accession"],
        ena_study=accessions["ena_study_accession"],
    ):
        if verb == "post":
            write = _post_study(
                ctx["user"], ctx, title=_unique_title("held"), **{field: accessions[field]}
            )
        else:
            write = _patch_new_study(ctx, field, accessions[field])
        resp = await asyncio.wait_for(write, timeout=10)
    assert resp.status_code == 409, resp.text
    assert "Retry-After" not in resp.headers
    # A client reads the detail; it names what is happening, not the database's terms.
    detail = resp.json()["detail"]
    assert "being created" in detail and "ENA import" in detail
    assert "transaction" not in detail and "uncommitted" not in detail


async def test_patch_waiting_on_a_concurrent_patch_of_the_row_still_answers_412(ctx, monkeypatch):
    """The bound starts after the FOR UPDATE preflight, so a PATCH queued behind another
    edit of the same row outwaits it and then reads the stale If-Match as 412; only
    the write itself is bounded."""
    monkeypatch.setattr(study_routes, "_ACCESSION_WRITE_LOCK_TIMEOUT_MS", _HOLDER_WAIT_BOUND_MS)
    created = await _post_study(ctx["user"], ctx, title=_unique_title("patch-queued"))
    assert created.status_code == 201, created.text
    study_idx = created.json()["study_idx"]
    if_match = await etag_for_row(ctx["pool"], table="qiita.study", row_idx=study_idx)
    task = None
    try:
        async with ctx["pool"].acquire() as holder:
            async with holder.transaction():
                await holder.execute(
                    "UPDATE qiita.study SET alias = 'first' WHERE idx = $1", study_idx
                )
                task = asyncio.create_task(
                    ctx["user"].patch(
                        URL_STUDY_BY_IDX.format(study_idx=study_idx),
                        json={"alias": "second"},
                        headers={IF_MATCH_HEADER: if_match},
                    )
                )
                await asyncio.wait_for(until_blocked_by(ctx["pool"], holder, task), timeout=10)
                await asyncio.sleep(_HOLDER_WAIT_BOUND_MS * 2 / 1000)
                assert not task.done()
        resp = await asyncio.wait_for(task, timeout=10)
    finally:
        await cancel_unfinished(task)
    assert resp.status_code == 412, resp.text


async def test_post_naming_an_accession_lands_once_the_import_holding_it_rolls_back(
    ctx, monkeypatch
):
    """The bound only ends a wait that outlasts it: a create waiting on an import
    that rolls back in time creates the study, as it would have with no import."""
    monkeypatch.setattr(study_routes, "_ACCESSION_WRITE_LOCK_TIMEOUT_MS", 10_000)
    accessions = _accession_pair()
    task = None
    try:
        async with _import_creating_study(
            ctx,
            bioproject=accessions["bioproject_accession"],
            ena_study=accessions["ena_study_accession"],
        ) as holder:
            task = asyncio.create_task(
                _post_study(
                    ctx["user"],
                    ctx,
                    title=_unique_title("after-rollback"),
                    bioproject_accession=accessions["bioproject_accession"],
                )
            )
            await asyncio.wait_for(until_blocked_by(ctx["pool"], holder, task), timeout=10)
            assert not task.done()
        resp = await asyncio.wait_for(task, timeout=10)
    finally:
        await cancel_unfinished(task)
    assert resp.status_code == 201, resp.text


# ===========================================================================
# POST /api/v1/study/lookup-by-accession — bulk accession → idx resolver
# ===========================================================================
# Tests below cover the resolved/missing wire shape, input-order dedup,
# the no-per-row-access-predicate security invariant (Scope.STUDY_READ
# resolves the idx; reading row contents still requires GET /study/{idx}),
# and the request-model rejection paths.


async def _create_study_with_accession(
    ctx, *, accession: str, field: str = "bioproject_accession"
) -> int:
    """Create a study via POST carrying `accession` in the named accession
    column (default bioproject_accession) and return its idx; cleanup is
    handled by _post_study's tracker."""
    resp = await _post_study(
        ctx["user"],
        ctx,
        title=_unique_title("lookup"),
        **{field: accession},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["study_idx"]


async def test_lookup_study_by_accession_returns_resolved_map_and_missing_list(ctx):
    """Tests the case where the lookup body mixes seeded and absent
    accessions: with accession_field omitted the default keys on
    bioproject_accession, `resolved` carries the hits and `missing` echoes
    the absent value in input order."""
    acc_a = unique_accession("PRJ-LOOKUP-A")
    acc_b = unique_accession("PRJ-LOOKUP-B")
    acc_missing = unique_accession("PRJ-LOOKUP-MISS")
    study_a = await _create_study_with_accession(ctx, accession=acc_a)
    study_b = await _create_study_with_accession(ctx, accession=acc_b)

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": [acc_a, acc_b, acc_missing]},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "resolved": {acc_a: study_a, acc_b: study_b},
        "missing": [acc_missing],
    }


async def test_lookup_study_by_accession_resolves_by_ena_when_specified(ctx):
    """Tests the case where the body sets accession_field to
    ena_study_accession: a study seeded with that column resolves, and a
    study seeded only with bioproject does not."""
    ena_acc = unique_accession("ERP-LOOKUP-ENA")
    bioproject_acc = unique_accession("PRJ-LOOKUP-ONLY")
    ena_study = await _create_study_with_accession(
        ctx, accession=ena_acc, field="ena_study_accession"
    )
    await _create_study_with_accession(ctx, accession=bioproject_acc)

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={
            "accessions": [ena_acc, bioproject_acc],
            "accession_field": "ena_study_accession",
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "resolved": {ena_acc: ena_study},
        "missing": [bioproject_acc],
    }


async def test_lookup_study_by_accession_rejects_invalid_accession_field_422(ctx):
    """Tests the case where accession_field is outside StudyAccessionField —
    the Literal rejects it at the wire boundary with 422 before any DB
    work runs."""
    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": ["PRJ000001"], "accession_field": "title"},
    )
    assert resp.status_code == 422


async def test_lookup_study_by_accession_dedups_input_preserving_order(ctx):
    """Tests the case where the body repeats accessions: each value is
    deduped and `missing` echoes the deduped values in first-occurrence
    order."""
    acc = unique_accession("PRJ-LOOKUP-DUP")
    study_idx = await _create_study_with_accession(ctx, accession=acc)
    acc_miss = unique_accession("PRJ-LOOKUP-DUP-MISS")

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": [acc_miss, acc, acc_miss, acc]},
    )
    assert resp.status_code == 200, resp.text
    # Input-order dedup: first occurrence wins.
    assert resp.json() == {"resolved": {acc: study_idx}, "missing": [acc_miss]}


async def test_lookup_study_by_accession_no_access_caller_still_resolves(ctx):
    """Tests the case where a regular user with no qiita.study_access row
    on a wet-lab-admin-owned study still gets the resolved idx — the
    lookup route runs no per-row access predicate (response carries only
    the natural-key → idx map; GET /study/{idx} still gates access)."""
    acc = unique_accession("PRJ-LOOKUP-NOACC")
    # wet_lab_admin owns the study; the regular_user has no study_access row.
    create_resp = await _post_study(
        ctx["wet"],
        ctx,
        title=_unique_title("lookup-noacc"),
        bioproject_accession=acc,
    )
    assert create_resp.status_code == 201, create_resp.text
    study_idx = create_resp.json()["study_idx"]

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": [acc]},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {acc: study_idx}, "missing": []}


async def test_lookup_study_by_accession_anonymous_401(ctx):
    """Tests the case where the call carries no auth — require_human
    raises 401 before any DB work runs."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(
            URL_STUDY_LOOKUP_BY_ACCESSION,
            json={"accessions": ["ERP000001"]},
        )
    assert resp.status_code == 401


async def test_lookup_study_by_accession_missing_scope_403(ctx, no_study_read_client):
    """Tests the case where the caller's PAT scope set excludes
    Scope.STUDY_READ — require_scope raises 403 before any DB work."""
    resp = await no_study_read_client.post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": ["ERP000001"]},
    )
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_lookup_study_by_accession_rejects_empty_list_422(ctx):
    """Tests the case where `accessions` is an empty list — the request
    model's min_length=1 rejects it at the wire boundary with 422."""
    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": []},
    )
    assert resp.status_code == 422


async def test_lookup_study_by_accession_rejects_empty_string_422(ctx):
    """Tests the case where any element of `accessions` is an empty
    string — the per-element min_length=1 rejects it at the wire boundary
    with 422."""
    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": [""]},
    )
    assert resp.status_code == 422


async def test_lookup_study_by_accession_rejects_extra_field_422(ctx):
    """Tests the case where the body carries an unknown key —
    extra='forbid' rejects with 422 rather than silently dropping it."""
    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP_BY_ACCESSION,
        json={"accessions": ["ERP000001"], "unknown": "x"},
    )
    assert resp.status_code == 422


# ===========================================================================
# POST /api/v1/study/lookup — bulk natural-key → idx resolver
# ===========================================================================


# same-pattern-ok: per-entity twin of the POST /biosample/lookup tests; the overlap with the
# deprecated lookup route's tests ends when that route is removed
async def test_lookup_study_resolves_by_export_entity_id(ctx):
    """Tests the case where the body keys on export_entity_id: a study's minted
    id resolves to that same id (the default return_key), and an unknown id
    lands in `missing`."""
    study_idx = await _create_study_with_accession(
        ctx, accession=unique_accession("PRJ-LOOKUP-EXP")
    )
    export_id = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx
    )
    unknown_id = unique_accession("EXPORT-LOOKUP-MISS")

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP,
        json={"key": EXPORT_ENTITY_ID, "values": [export_id, unknown_id]},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {export_id: export_id}, "missing": [unknown_id]}


async def test_lookup_study_resolves_by_bioproject_accession(ctx):
    """Tests the case where the body keys on bioproject_accession: a seeded
    accession resolves to the study's export_entity_id, the default return_key,
    and an absent one lands in `missing`."""
    acc = unique_accession("PRJ-LOOKUP-NEW")
    acc_missing = unique_accession("PRJ-LOOKUP-NEW-MISS")
    study_idx = await _create_study_with_accession(ctx, accession=acc)
    export_id = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx
    )

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP,
        json={"key": "bioproject_accession", "values": [acc, acc_missing]},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {acc: export_id}, "missing": [acc_missing]}


# same-pattern-ok: per-entity twin of the POST /biosample/lookup tests
async def test_lookup_study_returns_idx_when_asked(ctx):
    """Tests the case where the body sets return_key to idx: a seeded accession
    resolves to the study's idx instead of its export_entity_id."""
    acc = unique_accession("PRJ-LOOKUP-IDX")
    study_idx = await _create_study_with_accession(ctx, accession=acc)

    resp = await ctx["user"].post(
        URL_STUDY_LOOKUP,
        json={"key": "bioproject_accession", "values": [acc], "return_key": IDX_KEY},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {acc: study_idx}, "missing": []}


# same-pattern-ok: per-entity twin of the POST /biosample/lookup tests; the overlap with the
# deprecated lookup route's tests ends when that route is removed
@pytest.mark.parametrize(
    "body",
    [
        {"values": ["PRJ000001"]},
        {"key": "title", "values": ["PRJ000001"]},
        {"key": "bioproject_accession", "values": []},
        {"key": "bioproject_accession", "values": ["PRJ000001"], "return_key": "study_idx"},
    ],
    ids=["key-absent", "key-invalid", "values-empty", "return-key-invalid"],
)
async def test_lookup_study_rejects_bad_body_422(ctx, body):
    """Tests the case where the body omits `key`, names a key outside
    StudyLookupKey, carries no values, or names a return_key outside
    LookupReturnKey: the request model rejects it with 422 before any DB work
    runs."""
    resp = await ctx["user"].post(URL_STUDY_LOOKUP, json=body)
    assert resp.status_code == 422


# same-pattern-ok: per-entity twin of the POST /biosample/lookup tests; the overlap with the
# deprecated lookup route's tests ends when that route is removed
async def test_lookup_study_missing_scope_403(ctx, no_study_read_client):
    """Tests the case where the caller's PAT scope set excludes
    Scope.STUDY_READ: require_scope raises 403 before any DB work."""
    resp = await no_study_read_client.post(
        URL_STUDY_LOOKUP,
        json={"key": EXPORT_ENTITY_ID, "values": ["anything"]},
    )
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


# ===========================================================================
# GET /api/v1/study — the caller's readable studies
# ===========================================================================
# Every test tags its studies' titles with a fresh token and searches for it,
# so studies left by other tests in the shared DB never enter the assertions.


async def _seed_list_fixture(ctx) -> tuple[str, dict[str, int]]:
    """Four studies, one per way a caller can (not) see a study, from the
    regular user's point of view: owned by someone else and not shared
    (`private`), shared with them at viewer on a member-default study
    (`shared`), public-default (`public`), and their own (`own`)."""
    token = f"lst{secrets.token_hex(4)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"list-{token}")
    ctx["created"]["user_principals"].append(other)
    idxs: dict[str, int] = {}
    for name, tier in (("private", Tier.MEMBER), ("shared", Tier.MEMBER), ("public", Tier.PUBLIC)):
        resp = await _post_study(
            ctx["wet"], ctx, title=f"{token} {name}", owner_idx=other, default_tier=tier
        )
        assert resp.status_code == 201, resp.text
        idxs[name] = resp.json()["study_idx"]
    await _grant_study_access(
        ctx,
        study_idx=idxs["shared"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=other,
    )
    resp = await _post_study(ctx["user"], ctx, title=f"{token} own")
    assert resp.status_code == 201, resp.text
    idxs["own"] = resp.json()["study_idx"]
    return token, idxs


async def _list(client, **params) -> dict:
    resp = await client.get(URL_STUDY_PREFIX, params=params)
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _export_ids(ctx, idxs: dict[str, int]) -> dict[str, str]:
    """Each fixture study's export_entity_id, read from the table. A row that
    only a public default admits carries no study_idx, so a test that lists
    one keys every row on this instead."""
    return {
        name: await fetch_export_entity_id(ctx["pool"], kind=EntityKind.STUDY, entity_idx=idx)
        for name, idx in idxs.items()
    }


async def test_list_studies_shows_owned_shared_and_public_only(ctx):
    token, idxs = await _seed_list_fixture(ctx)
    qs = await _export_ids(ctx, idxs)
    body = await _list(ctx["user"], q=token)
    # Keyed on the export_entity_id that each row carries, read from the table
    # independently.
    rows = {r["export_entity_id"]: r for r in body["studies"]}
    assert set(rows) == {qs["shared"], qs["public"], qs["own"]}
    assert rows[qs["shared"]]["caller_tier"] == Tier.VIEWER
    assert rows[qs["public"]]["caller_tier"] == Tier.PUBLIC
    assert rows[qs["own"]]["access_via"] == StudyAccessVia.OWNER
    assert rows[qs["shared"]]["access_via"] == StudyAccessVia.GRANT
    assert rows[qs["public"]]["access_via"] == StudyAccessVia.PUBLIC
    # A viewer grant on a member-default study reads only its summary.
    assert rows[qs["shared"]]["record_view"] == StudyRecordView.SUMMARY
    # Only the public default admits them to the public study: its public view,
    # whose row carries no study_idx and no updated_at.
    assert set(rows[qs["public"]]) == {
        "export_entity_id",
        "title",
        "alias",
        "bioproject_accession",
        "ena_study_accession",
        "default_tier",
        "caller_tier",
        "access_via",
        "record_view",
    }
    assert rows[qs["public"]]["record_view"] == StudyRecordView.PUBLIC
    assert rows[qs["own"]]["record_view"] == StudyRecordView.FULL
    assert rows[qs["shared"]]["study_idx"] == idxs["shared"]
    assert rows[qs["own"]]["study_idx"] == idxs["own"]
    # Newest first.
    newest_first = sorted(("shared", "public", "own"), key=idxs.__getitem__, reverse=True)
    assert [r["export_entity_id"] for r in body["studies"]] == [qs[n] for n in newest_first]


async def test_list_studies_agrees_with_get_by_idx(ctx):
    """For every fixture study, the list includes it exactly when
    GET /study/{idx} admits the same caller."""
    token, idxs = await _seed_list_fixture(ctx)
    qs = await _export_ids(ctx, idxs)
    listed = {r["export_entity_id"] for r in (await _list(ctx["user"], q=token))["studies"]}
    for name, idx in idxs.items():
        status = (await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=idx))).status_code
        assert (status == 200) == (qs[name] in listed), (name, status)


async def test_list_studies_wet_lab_admin_sees_every_study(ctx):
    token, idxs = await _seed_list_fixture(ctx)
    rows = {r["study_idx"]: r for r in (await _list(ctx["wet"], q=token))["studies"]}
    assert set(rows) == set(idxs.values())
    # Ungranted and not public: readable only by role, which access_via names
    # where caller_tier ('public') could not.
    assert rows[idxs["private"]]["access_via"] == StudyAccessVia.ROLE
    assert rows[idxs["private"]]["caller_tier"] == Tier.PUBLIC


async def test_list_studies_min_tier_filters_on_the_callers_own_tier(ctx):
    token, idxs = await _seed_list_fixture(ctx)
    viewer = {
        r["study_idx"] for r in (await _list(ctx["user"], q=token, min_tier=Tier.VIEWER))["studies"]
    }
    assert viewer == {idxs["shared"], idxs["own"]}
    member = {
        r["study_idx"] for r in (await _list(ctx["user"], q=token, min_tier=Tier.MEMBER))["studies"]
    }
    assert member == {idxs["own"]}
    # Applies to a role-bypass caller too: the wet_lab_admin holds no grant here.
    assert (await _list(ctx["wet"], q=token, min_tier=Tier.VIEWER))["studies"] == []


async def test_list_studies_search_matches_title_words(ctx):
    token, idxs = await _seed_list_fixture(ctx)
    body = await _list(ctx["user"], q=f"{token} shared")
    assert [r["study_idx"] for r in body["studies"]] == [idxs["shared"]]


async def test_list_studies_cursor_pages_through_without_gaps_or_repeats(ctx):
    """limit=1 forces one candidate study per page; following the cursor
    yields exactly the readable set, newest first, each study once."""
    token, idxs = await _seed_list_fixture(ctx)
    qs = await _export_ids(ctx, idxs)
    seen: list[str] = []
    params: dict = {"q": token, "limit": 1}
    for _ in range(10):
        body = await _list(ctx["user"], **params)
        seen += [r["export_entity_id"] for r in body["studies"]]
        if body["next_after_study_idx"] is None:
            break
        params["after_study_idx"] = body["next_after_study_idx"]
    newest_first = sorted(("shared", "public", "own"), key=idxs.__getitem__, reverse=True)
    assert seen == [qs[n] for n in newest_first]


async def test_list_studies_anonymous_401(ctx):
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_STUDY_PREFIX)
    assert resp.status_code == 401


async def test_list_studies_requires_study_read_scope(ctx, no_study_read_client):
    resp = await no_study_read_client.get(URL_STUDY_PREFIX)
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_list_studies_min_tier_pages_are_not_padded_with_dropped_rows(ctx):
    """With min_tier above public, the public study between the caller's own
    and the shared one is not a candidate, so page two is the shared study —
    not an empty page carrying a cursor."""
    token, idxs = await _seed_list_fixture(ctx)
    first = await _list(ctx["user"], q=token, min_tier=Tier.VIEWER, limit=1)
    assert [r["study_idx"] for r in first["studies"]] == [idxs["own"]]
    second = await _list(
        ctx["user"],
        q=token,
        min_tier=Tier.VIEWER,
        limit=1,
        after_study_idx=first["next_after_study_idx"],
    )
    assert [r["study_idx"] for r in second["studies"]] == [idxs["shared"]]


async def test_list_studies_reads_past_dropped_candidates_to_the_end(ctx):
    """min_tier=member: the viewer-shared study is a candidate (the caller
    holds a grant) that the tier check drops. The page after the caller's own
    study reads past it and reports the end, rather than returning an empty
    page with a cursor."""
    token, idxs = await _seed_list_fixture(ctx)
    first = await _list(ctx["user"], q=token, min_tier=Tier.MEMBER, limit=1)
    assert [r["study_idx"] for r in first["studies"]] == [idxs["own"]]
    second = await _list(
        ctx["user"],
        q=token,
        min_tier=Tier.MEMBER,
        limit=1,
        after_study_idx=first["next_after_study_idx"],
    )
    assert second == {"studies": [], "next_after_study_idx": None}


async def test_list_studies_agrees_with_get_by_idx_for_wet_lab_admin(ctx):
    """The role bypass is the other path through the record rule: the list
    still includes a study exactly when GET /study/{idx} admits the caller."""
    token, idxs = await _seed_list_fixture(ctx)
    listed = {r["study_idx"] for r in (await _list(ctx["wet"], q=token))["studies"]}
    for name, idx in idxs.items():
        status = (await ctx["wet"].get(URL_STUDY_BY_IDX.format(study_idx=idx))).status_code
        assert (status == 200) == (idx in listed), (name, status)


async def test_list_studies_explicit_public_min_tier_matches_no_filter(ctx):
    """Every readable study clears min_tier=public, so it must not narrow the
    list — in particular it must not take the relationship-only path."""
    token, _ = await _seed_list_fixture(ctx)
    for client in (ctx["user"], ctx["wet"]):
        plain = await _list(client, q=token)
        public = await _list(client, q=token, min_tier=Tier.PUBLIC)
        assert public == plain


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 501},
        {"q": ""},
        {"q": "x" * 201},
        {"after_study_idx": 0},
        {"min_tier": "owner"},
        {"q": "a\x00b"},  # Postgres text cannot hold NUL
    ],
)
async def test_list_studies_rejects_bad_parameters(ctx, params):
    resp = await ctx["user"].get(URL_STUDY_PREFIX, params=params)
    assert resp.status_code == 422, resp.text


async def test_list_studies_service_account_403(ctx, compute_worker_service_account):
    """study:read is outside the service-account scope ceiling, so a worker
    token can never list studies."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    headers = {"Authorization": f"Bearer {compute_worker_service_account['token']}"}
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=headers
    ) as sa:
        resp = await sa.get(URL_STUDY_PREFIX)
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_list_studies_stops_after_the_fill_round_cap_and_resumes(ctx):
    """One request reads at most _MAX_LIST_FILL_ROUNDS candidate batches. With
    limit=1 and min_tier=member, every newer viewer-shared study is a candidate
    the tier check drops, so the first request spends its rounds, returns an
    empty page with a cursor, and following the cursor reaches the one
    member-shared study, then the end."""
    from qiita_control_plane.routes.study import _MAX_LIST_FILL_ROUNDS

    token = f"lst{secrets.token_hex(4)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"cap-{token}")
    ctx["created"]["user_principals"].append(other)

    async def shared(name: str, tier: Tier) -> int:
        resp = await _post_study(ctx["wet"], ctx, title=f"{token} {name}", owner_idx=other)
        assert resp.status_code == 201, resp.text
        idx = resp.json()["study_idx"]
        await _grant_study_access(
            ctx,
            study_idx=idx,
            principal_idx=ctx["user_session"]["principal_idx"],
            access_tier=tier,
            granted_by_idx=other,
        )
        return idx

    member_idx = await shared("member", Tier.MEMBER)  # oldest, so read last
    viewer_idxs = [
        await shared(f"viewer{i}", Tier.VIEWER) for i in range(_MAX_LIST_FILL_ROUNDS + 1)
    ]

    params = {"q": token, "min_tier": Tier.MEMBER, "limit": 1}
    first = await _list(ctx["user"], **params)
    # Rounds spent on the newest viewer studies: nothing kept, cursor at the last one read.
    assert first == {
        "studies": [],
        "next_after_study_idx": sorted(viewer_idxs, reverse=True)[_MAX_LIST_FILL_ROUNDS - 1],
    }

    second = await _list(ctx["user"], **params, after_study_idx=first["next_after_study_idx"])
    assert [r["study_idx"] for r in second["studies"]] == [member_idx]

    third = await _list(ctx["user"], **params, after_study_idx=second["next_after_study_idx"])
    assert third == {"studies": [], "next_after_study_idx": None}


async def test_list_studies_summary_reader_cannot_search_fields_they_cannot_read(ctx):
    """A word only in a member-default study's notes: the owner finds the
    study by it; a viewer, who reads only the summary, does not -- or the
    search would disclose the notes the record withholds. The summary fields,
    accessions included, stay searchable for them."""
    token, secret = f"lst{secrets.token_hex(4)}", f"zq{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"leak-{token}")
    ctx["created"]["user_principals"].append(other)
    accession = f"PRJNA{secrets.randbelow(10**9)}"
    created = await _post_study(
        ctx["wet"],
        ctx,
        title=f"{token} plain",
        owner_idx=other,
        notes=f"internal {secret}",
        bioproject_accession=accession,
    )
    idx = created.json()["study_idx"]
    await _grant_study_access(
        ctx,
        study_idx=idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=other,
    )

    assert (await _list(ctx["user"], q=secret))["studies"] == []
    by_title = (await _list(ctx["user"], q=token))["studies"]
    assert [r["study_idx"] for r in by_title] == [idx]
    by_accession = (await _list(ctx["user"], q=accession))["studies"]
    assert [r["study_idx"] for r in by_accession] == [idx]
    # A full-record reader (a wet_lab_admin) does find it by the note.
    full = (await _list(ctx["wet"], q=secret))["studies"]
    assert [r["study_idx"] for r in full] == [idx]


async def test_list_studies_public_reader_cannot_search_fields_the_public_view_leaves_out(ctx):
    """A public-default study with one word only in its notes and another only
    in its abstract. A caller with no grant reads its public view, so they find
    it by the abstract's word and not by the notes' word, which the public view
    leaves out. A full-record reader (a wet_lab_admin) finds it by either."""
    token = f"lst{secrets.token_hex(4)}"
    secret, described = f"zq{secrets.token_hex(5)}", f"zd{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"pub-{token}")
    ctx["created"]["user_principals"].append(other)
    created = await _post_study(
        ctx["wet"],
        ctx,
        title=f"{token} open",
        owner_idx=other,
        default_tier=Tier.PUBLIC,
        notes=f"internal {secret}",
        abstract=f"about {described}",
    )
    assert created.status_code == 201, created.text
    idx = created.json()["study_idx"]

    qs = await fetch_export_entity_id(ctx["pool"], kind=EntityKind.STUDY, entity_idx=idx)

    assert (await _list(ctx["user"], q=secret))["studies"] == []
    by_abstract = (await _list(ctx["user"], q=described))["studies"]
    assert [(r["export_entity_id"], r["record_view"]) for r in by_abstract] == [
        (qs, StudyRecordView.PUBLIC)
    ]
    for word in (secret, described):
        full = (await _list(ctx["wet"], q=word))["studies"]
        assert [r["study_idx"] for r in full] == [idx], word


@pytest.mark.parametrize("view", [StudyRecordView.PUBLIC, StudyRecordView.SUMMARY])
async def test_list_studies_cursor_does_not_reveal_matches_on_hidden_fields(ctx, view):
    """Enough studies that match `q` only in their notes to spend every fill
    round, read through a view that leaves the notes out: the page is empty and
    has no cursor. A cursor would say that studies matched on the hidden notes,
    and name one of them. The same caller lists every one of them, in that
    view, by a word in their titles."""
    from qiita_control_plane.routes.study import _MAX_LIST_FILL_ROUNDS

    token, secret = f"lst{secrets.token_hex(4)}", f"zq{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"cur-{token}")
    ctx["created"]["user_principals"].append(other)
    for n in range(_MAX_LIST_FILL_ROUNDS):
        created = await _post_study(
            ctx["wet"],
            ctx,
            title=f"{token} hidden {n}",
            owner_idx=other,
            default_tier=Tier.PUBLIC if view is StudyRecordView.PUBLIC else Tier.MEMBER,
            notes=f"internal {secret}",
        )
        assert created.status_code == 201, created.text
        if view is StudyRecordView.SUMMARY:
            await _grant_study_access(
                ctx,
                study_idx=created.json()["study_idx"],
                principal_idx=ctx["user_session"]["principal_idx"],
                access_tier=Tier.VIEWER,
                granted_by_idx=other,
            )

    assert await _list(ctx["user"], q=secret, limit=1) == {
        "studies": [],
        "next_after_study_idx": None,
    }
    by_title = await _list(ctx["user"], q=token, limit=_MAX_LIST_FILL_ROUNDS + 1)
    assert [r["record_view"] for r in by_title["studies"]] == [view] * _MAX_LIST_FILL_ROUNDS


async def test_list_studies_grant_at_the_default_tier_searches_the_full_record(ctx):
    """A member grant on a viewer-default study reaches its default, so the
    grantee reads the full record and finds the study by a word in its notes.
    'member' sorts before 'viewer' as text, so this also pins the comparison to
    the tiers' order."""
    token, secret = f"lst{secrets.token_hex(4)}", f"zq{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"mem-{token}")
    ctx["created"]["user_principals"].append(other)
    created = await _post_study(
        ctx["wet"],
        ctx,
        title=f"{token} granted",
        owner_idx=other,
        default_tier=Tier.VIEWER,
        notes=f"internal {secret}",
    )
    idx = created.json()["study_idx"]
    await _grant_study_access(
        ctx,
        study_idx=idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.MEMBER,
        granted_by_idx=other,
    )
    rows = (await _list(ctx["user"], q=secret))["studies"]
    assert [(r["study_idx"], r["record_view"]) for r in rows] == [(idx, StudyRecordView.FULL)]


async def test_list_studies_search_words_may_span_the_accessions_and_other_fields(ctx):
    """One query whose words fall in a study's abstract and in its accession
    finds the study for a public-view reader and for a full-record reader
    alike: each view's fields are searched as one document."""
    token, word = f"lst{secrets.token_hex(4)}", f"zd{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"span-{token}")
    ctx["created"]["user_principals"].append(other)
    accession = f"PRJNA{secrets.randbelow(10**9)}"
    created = await _post_study(
        ctx["wet"],
        ctx,
        title=f"{token} spanning",
        owner_idx=other,
        default_tier=Tier.PUBLIC,
        abstract=f"about {word}",
        bioproject_accession=accession,
    )
    assert created.status_code == 201, created.text
    qs = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.STUDY, entity_idx=created.json()["study_idx"]
    )
    for client, view in ((ctx["user"], StudyRecordView.PUBLIC), (ctx["wet"], StudyRecordView.FULL)):
        rows = (await _list(client, q=f"{word} {accession}"))["studies"]
        assert [(r["export_entity_id"], r["record_view"]) for r in rows] == [(qs, view)], view


async def test_list_studies_role_reader_searches_the_full_record_under_min_tier(ctx):
    """A wet_lab_admin reads every study's full record, also when `min_tier`
    limits the listing to their own grants: a study they hold only a viewer
    grant on is found by a word in its notes."""
    token, secret = f"lst{secrets.token_hex(4)}", f"zq{secrets.token_hex(5)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"role-{token}")
    ctx["created"]["user_principals"].append(other)
    created = await _post_study(
        ctx["wet"], ctx, title=f"{token} granted", owner_idx=other, notes=f"internal {secret}"
    )
    idx = created.json()["study_idx"]
    await _grant_study_access(
        ctx,
        study_idx=idx,
        principal_idx=ctx["wet_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=other,
    )
    rows = (await _list(ctx["wet"], q=secret, min_tier=Tier.VIEWER))["studies"]
    assert [(r["study_idx"], r["record_view"]) for r in rows] == [(idx, StudyRecordView.FULL)]


async def test_list_studies_owner_without_an_access_row_is_admin(ctx):
    """An owner whose own study_access row was deleted is still listed, as
    admin, passes every min_tier, and still reads the full record."""
    token = f"lst{secrets.token_hex(4)}"
    created = await _post_study(ctx["user"], ctx, title=f"{token} mine")
    idx = created.json()["study_idx"]
    me = ctx["user_session"]["principal_idx"]
    await ctx["pool"].execute(
        "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2", idx, me
    )
    for min_tier in (None, Tier.VIEWER, Tier.ADMIN):
        params = {"q": token} | ({"min_tier": min_tier} if min_tier else {})
        rows = (await _list(ctx["user"], **params))["studies"]
        assert [(r["study_idx"], r["caller_tier"], r["access_via"]) for r in rows] == [
            (idx, Tier.ADMIN, StudyAccessVia.OWNER)
        ], min_tier
    resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=idx))
    assert resp.status_code == 200 and resp.json()["view"] == StudyRecordView.FULL


async def test_list_studies_pages_past_a_dropped_row_mid_page(ctx):
    """Grants newest-first member, member, viewer, member, member and
    limit=3, min_tier=member: the first page drops the viewer study and stops
    at two; its cursor must still lead to the remaining two. Every other paging
    test uses limit=1, which a premature end-of-list can pass."""
    token = f"lst{secrets.token_hex(4)}"
    other = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix=f"page-{token}")
    ctx["created"]["user_principals"].append(other)
    member_idxs = []
    grants = [Tier.MEMBER, Tier.MEMBER, Tier.VIEWER, Tier.MEMBER, Tier.MEMBER]
    for i, grant in enumerate(reversed(grants)):
        idx = (await _post_study(ctx["wet"], ctx, title=f"{token} s{i}", owner_idx=other)).json()[
            "study_idx"
        ]
        await _grant_study_access(
            ctx,
            study_idx=idx,
            principal_idx=ctx["user_session"]["principal_idx"],
            access_tier=grant,
            granted_by_idx=other,
        )
        if grant == Tier.MEMBER:
            member_idxs.append(idx)
    seen: list[int] = []
    params: dict = {"q": token, "limit": 3, "min_tier": Tier.MEMBER}
    for _ in range(10):
        body = await _list(ctx["user"], **params)
        seen += [r["study_idx"] for r in body["studies"]]
        if body["next_after_study_idx"] is None:
            break
        params["after_study_idx"] = body["next_after_study_idx"]
    assert seen == sorted(member_idxs, reverse=True)

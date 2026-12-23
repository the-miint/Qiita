"""Integration tests for the biosample routes."""

import asyncio
import base64
import re
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import date
from decimal import Decimal
from functools import partial
from typing import get_args

import asyncpg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_BIOSAMPLE_RETIRED,
    URL_BIOSAMPLE_BULK_BY_STUDY,
    URL_BIOSAMPLE_BULK_LINK_BY_STUDY,
    URL_BIOSAMPLE_BY_IDX,
    URL_BIOSAMPLE_BY_STUDY,
    URL_BIOSAMPLE_BY_STUDY_AND_IDX,
    URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD,
    URL_BIOSAMPLE_LIST_BY_STUDY,
    URL_BIOSAMPLE_LOOKUP,
    URL_BIOSAMPLE_LOOKUP_BY_STUDY,
    URL_BIOSAMPLE_METADATA_BY_STUDY,
    URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD,
    URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
    URL_BIOSAMPLE_RESOLVE_ROSTER,
    URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    URL_BIOSAMPLE_STUDY_LINK,
    URL_BIOSAMPLE_STUDY_LIST,
    URL_SEQUENCED_SAMPLE_FROM_RUN,
)
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole, TokenOrigin
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    BIOSAMPLE_ATTRIBUTE_FIELDS,
    BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    EXPORT_ENTITY_ID,
    IDX_KEY,
    MATRIX_TUBE_ID_KEY,
    RUN_PREFLIGHT_MAX_BYTES,
    UNIQUE_FIELD_KEY,
    BiosampleAccessionField,
    BiosampleBulkImportReport,
    BiosampleStudyLinkResponse,
    BiosampleStudyLookupKey,
    FieldDataType,
    LookupReturnKey,
    Platform,
    StudyRecordView,
    Tier,
    normalize_matrix_tube_id,
)
from qiita_common.models.biosample import BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH
from run_preflight import InputSampleIdentifiers, InputSampleIdentity, load_db_bytes

from qiita_control_plane import preflight_presubmit
from qiita_control_plane.auth.guards import (
    no_read_path_detail,
    resource_not_found_detail,
    resource_not_owned_detail,
)
from qiita_control_plane.repositories import _sample_helpers as sample_helpers
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.routes import _helpers as route_helpers
from qiita_control_plane.routes import biosample as routes_biosample
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    fetch_seeded_metagenome_term,
    retire_biosample,
    retire_biosample_to_study_link,
    seed_biosample,
    seed_biosample_global_field,
    seed_biosample_to_study_link,
    seed_globally_linked_study_field,
    seed_local_study_field,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
)
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.preflight import (
    AMPLICON_CONTROL_SAMPLE,
    AMPLICON_STANDARD_SAMPLE,
    by_sample_name,
    do_not_use_warnings,
    edit_preflight,
    read_preflight,
)
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE
from qiita_control_plane.testing.unique_names import (
    unique_accession,
    unique_field_name,
    unique_matrix_tube_id,
)

from .conftest import (
    _REQUEST_TIMEOUT_S,
    BIOSAMPLE_FIELD_SURFACE,
    BIOSAMPLE_STUDY_LIST_SURFACE,
    OWNER_INELIGIBILITY_KINDS,
    PUBLIC_DEFAULT_CASE,
    SAMPLE_STUDY_LIST_CASES,
    STUDY_FIELD_CREATE_AUTHZ_CASES,
    STUDY_FIELD_CREATE_CONFLICT_CASES,
    STUDY_FIELD_LIST_AUTHZ_CASES,
    STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ_CASES,
    STUDY_SCOPED_SAMPLE_READ_AUTHZ_CASES,
    STUDY_SCOPED_SAMPLE_WRITE_AUTHZ_CASES,
    IneligibilityKind,
    _finish,
    _grant_study_access,
    _seed_study,
    assert_owner_ineligibility_422,
    assert_sample_study_list,
    assert_study_field_create_authz,
    assert_study_field_create_conflict,
    assert_study_field_get_authz,
    assert_study_field_list_authz,
    assert_study_scoped_sample_admin_authz,
    assert_study_scoped_sample_read_authz,
    assert_study_scoped_sample_write_authz,
    etag_for_row,
    post_study_field,
    resolve_ineligible_owner_idx,
    seed_sample_linked_to_studies,
    study_list_item,
    unique_instrument_id,
)

pytestmark = pytest.mark.db


_SEED_PREFIX = "bs-route"
_ELIGIBILITY_DETAIL = "owner is not eligible to own biosamples"
_ABSENT_BIOSAMPLE_IDX = "999999999999"
# One display_name for every access-matrix study. display_name is unique per
# study, so reusing it across them costs nothing and lets the matrix's request
# builder name the field without threading it through the driver.
_AUTHZ_FIELD_NAME = "Authz Unique Id"
_AUTHZ_FIELD_VALUE = "Sample 1"
_MINIMAL_ROSTER_BODY = {
    "rows": [
        {
            "item_id": "1",
            "biosample": {"matrix_tube_id": "1"},
            "primary_project": {"export_entity_id": "QS1"},
        }
    ]
}

# What a by-unique-field resolution case stages: the study it seeded, and the
# (field name, value) pair its route should be sent.
SetupResult = tuple[int, str, str]


# ---------------------------------------------------------------------------
# Biosample-specific seed helpers
# ---------------------------------------------------------------------------


async def _seed_metadata_checklist(pool, *, suffix: str) -> int:
    return await pool.fetchval(
        "INSERT INTO qiita.metadata_checklist (name) VALUES ($1) RETURNING idx",
        f"bs-route-cl-{suffix}-{secrets.token_hex(4)}",
    )


# ---------------------------------------------------------------------------
# Teardown
# ---------------------------------------------------------------------------


async def _cleanup_tracked(pool, created: dict) -> None:
    """Drop the biosample entity graph, then the rows that outlive it, then the
    principals.

    The two principal-subtype lists are tracked separately because the FK
    from those subtype tables back to qiita.principal is ON DELETE RESTRICT,
    so the subtype row must go first.
    """
    await teardown_entity_graph(
        pool,
        study_idxs=created["study"],
        biosample_idxs=created["biosample"],
        prep_sample_idxs=[],
    )
    # biosample_metadata.value_missing_reason_idx FKs missing_value_reason
    # ON DELETE RESTRICT; sweep after the metadata rows are gone.
    await delete_idxs(pool, "missing_value_reason", created["missing_value_reason"])
    # A global field is referenced by the study-local fields the sweep removed.
    await delete_idxs(pool, "biosample_global_field", created["biosample_global_field"])
    await delete_idxs(pool, "metadata_checklist", created["metadata_checklist"])
    # api_token has an ON DELETE RESTRICT FK to qiita.principal, so any
    # tokens minted against per-test principals (currently only the
    # service-account PATCH test does so) must go before the principal
    # sweep. Tokens for the session-scoped fixtures never appear here
    # because their principals are never tracked in `created`.
    all_principals = created["user_principals"] + created["service_account_principals"]
    if all_principals:
        await pool.execute(
            "DELETE FROM qiita.api_token WHERE principal_idx = ANY($1::bigint[])",
            all_principals,
        )
    if created["service_account_principals"]:
        await pool.execute(
            "DELETE FROM qiita.service_account WHERE principal_idx = ANY($1::bigint[])",
            created["service_account_principals"],
        )
    await delete_principal(pool, all_principals)


# ---------------------------------------------------------------------------
# Per-test ctx fixture
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture wrapping role_keyed_clients with a route-specific
    `created` tracker the teardown reads.

    `created` lists are populated either by the test (for seeded support
    rows) or by `_post_biosample` (for rows the route created on success).
    """
    created: dict = {
        "missing_value_reason": [],
        "biosample_global_field": [],
        "biosample": [],
        "study": [],
        "metadata_checklist": [],
        "user_principals": [],
        "service_account_principals": [],
    }
    yield {**role_keyed_clients, "created": created}
    await _cleanup_tracked(role_keyed_clients["pool"], created)


# ---------------------------------------------------------------------------
# Route-call helper
# ---------------------------------------------------------------------------


async def _post_biosample(client, ctx, study_idx: int, **body):
    """POST the route and, on 201, track the biosample for teardown."""
    resp = await client.post(URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx), json=body)
    if resp.status_code == 201:
        rj = resp.json()
        ctx["created"]["biosample"].append(rj["biosample_idx"])
    return resp


# ===========================================================================
# Happy paths
# ===========================================================================


async def test_post_biosample_wet_lab_admin_self_owner(ctx):
    # Wet_lab_admin caller names themselves as the owner — eligibility
    # pre-flight runs against the caller's own principal_idx (caller is
    # profile-complete via require_complete_profile, so the lookup
    # passes) and the create succeeds.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="wet-self"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="WET-SELF-1",
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    expected = {
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning the idx value.
        # The Field(gt=0) constraint on BiosampleImportResponse already
        # rejects a zero idx at the route boundary.
        "biosample_idx": rj["biosample_idx"],
        # Read from the table independently of the route under test.
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=rj["biosample_idx"]
        ),
        "owner_id_biosample_study_field_idx": rj["owner_id_biosample_study_field_idx"],
        "owner_id_biosample_study_field_created": True,
    }
    assert rj == expected

    owner_idx = await ctx["pool"].fetchval(
        "SELECT owner_idx FROM qiita.biosample WHERE idx = $1", rj["biosample_idx"]
    )
    assert owner_idx == ctx["wet_session"]["principal_idx"]


async def test_post_biosample_wet_lab_admin_on_behalf_of_other_user(ctx):
    # Wet_lab_admin owns a study and creates a biosample for a separate user.
    # Lab-tech rule passes (caller is wet_lab_admin); eligibility passes
    # (target is profile-complete user).
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="wet-target")
    ctx["created"]["user_principals"].append(target_idx)
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="wet")

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=target_idx,
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="WET-1",
    )
    assert resp.status_code == 201, resp.text

    owner_idx = await ctx["pool"].fetchval(
        "SELECT owner_idx FROM qiita.biosample WHERE idx = $1", resp.json()["biosample_idx"]
    )
    assert owner_idx == target_idx


async def test_post_biosample_system_admin_on_behalf_of_other_user(ctx):
    # System admin creates a biosample on behalf of a fresh user, on a
    # study they do own. Distinct from the bypass test below — here the
    # focus is the on-behalf rule satisfaction by system_admin role.
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="adm-target")
    ctx["created"]["user_principals"].append(target_idx)
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="adm"
    )

    resp = await _post_biosample(
        ctx["admin"],
        ctx,
        study_idx,
        owner_idx=target_idx,
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="ADM-1",
    )
    assert resp.status_code == 201, resp.text


async def test_post_biosample_response_reports_field_created_flag_states(ctx):
    # Two consecutive POSTs with the same owner_biosample_id_field_name
    # must report owner_id_biosample_study_field_created=True then False, with both
    # responses pointing at the same owner_id_biosample_study_field_idx.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="reuse"
    )

    field_name = unique_field_name()
    r1 = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="V-A",
    )
    r2 = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="V-B",
    )
    assert r1.status_code == 201, r1.text
    assert r2.status_code == 201, r2.text
    rj1, rj2 = r1.json(), r2.json()
    assert rj1["owner_id_biosample_study_field_created"] is True
    assert rj2["owner_id_biosample_study_field_created"] is False
    assert rj1["owner_id_biosample_study_field_idx"] == rj2["owner_id_biosample_study_field_idx"]


# ===========================================================================
# Auth / scope / role guards
# ===========================================================================


async def test_post_biosample_regular_user_owner_passes(ctx):
    # Regular user creates a biosample on a study they own; the owner
    # bypass in `require_study_access` admits the owner at every tier
    # without a study_access row.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="user-own"
    )

    resp = await _post_biosample(
        ctx["user"],
        ctx,
        study_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="USER-OWN-1",
    )
    assert resp.status_code == 201, resp.text


async def test_post_biosample_regular_user_no_access_403(ctx):
    # Regular user posts to a study owned by the wet_lab_admin with no
    # study_access row: tier resolves to public-by-absence, below
    # Tier.ADMIN, so require_study_access raises 403.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="no-access"
    )

    resp = await _post_biosample(
        ctx["user"],
        ctx,
        study_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="X",
    )
    assert resp.status_code == 403
    assert "admin" in resp.json()["detail"]


async def test_post_biosample_regular_user_admin_tier_passes(ctx):
    # Regular user does not own the study but has Tier.ADMIN via
    # study_access; the tier check on the new route gate accepts the grant.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="user-grant"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["user"],
        ctx,
        study_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="USER-GRANT-1",
    )
    assert resp.status_code == 201, resp.text


async def test_post_biosample_regular_user_viewer_tier_403(ctx):
    # A study_access row at viewer tier is below the route's ADMIN floor;
    # require_study_access raises 403. Pins that the gate is genuinely
    # checking the tier rather than only the row's existence.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="user-viewer"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["user"],
        ctx,
        study_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="X",
    )
    assert resp.status_code == 403
    assert "admin" in resp.json()["detail"]


async def test_post_biosample_anonymous_401(ctx):
    # No Authorization header → require_complete_profile chain raises 401.
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="anon")

    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(
            URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx),
            json={
                "owner_idx": ctx["wet_session"]["principal_idx"],
                "owner_biosample_id_field_name": unique_field_name(),
                "owner_biosample_id_value": "X",
            },
        )
    assert resp.status_code == 401


async def test_post_biosample_user_without_biosample_write_scope_403(
    ctx, no_biosample_write_client
):
    # Regular user holds a PAT that omits Scope.BIOSAMPLE_WRITE; require_scope
    # rejects with 403 before the role check runs.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="noscope"
    )

    resp = await no_biosample_write_client.post(
        URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx),
        json={
            "owner_idx": ctx["user_session"]["principal_idx"],
            "owner_biosample_id_field_name": unique_field_name(),
            "owner_biosample_id_value": "X",
        },
    )
    assert resp.status_code == 403
    assert "biosample:write" in resp.json()["detail"]


# ===========================================================================
# Owner eligibility — collapsed 422 surface
# ===========================================================================
# All ineligibility cases collapse to one 422 detail by design (avoids leaking
# principal-state to callers probing arbitrary owner_idx values). Kept as one
# parametrized test so each kind still locks in that the matching backend
# code path emits 422 — a regression where one input accidentally yields
# 500 / 409 / 201 still surfaces here.


@pytest.mark.parametrize("kind", OWNER_INELIGIBILITY_KINDS)
async def test_post_biosample_owner_ineligibility_422(ctx, kind: IneligibilityKind):
    # The wet_lab_admin owns the study so the auth/role/study-existence
    # guards all pass; only the owner_idx eligibility branch trips.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix=f"elig-{kind}"
    )

    owner_idx = await resolve_ineligible_owner_idx(
        ctx["pool"],
        kind=kind,
        prefix=f"{_SEED_PREFIX}-elig",
        created=ctx["created"],
    )

    async def _post(idx: int):
        return await _post_biosample(
            ctx["wet"],
            ctx,
            study_idx,
            owner_idx=idx,
            owner_biosample_id_field_name=unique_field_name(),
            owner_biosample_id_value="X",
        )

    await assert_owner_ineligibility_422(
        post_with_owner_idx=_post,
        expected_detail=_ELIGIBILITY_DETAIL,
        owner_idx=owner_idx,
    )


# ===========================================================================
# Path / data validation
# ===========================================================================


async def test_post_biosample_nonexistent_study_404(ctx):
    # Pick a study_idx well past the current MAX, so require_study_exists
    # finds no row → 404.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_BY_STUDY.format(study_idx=max_idx + 100_000),
        json={
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "owner_biosample_id_field_name": unique_field_name(),
            "owner_biosample_id_value": "X",
        },
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_post_biosample_empty_body_422(ctx):
    # Pydantic validation rejects {} because owner_idx,
    # owner_biosample_id_field_name, and owner_biosample_id_value are
    # all required.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="empty"
    )

    resp = await ctx["wet"].post(URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx), json={})
    assert resp.status_code == 422
    # The Pydantic missing-fields list must include owner_idx now that it
    # is required at the model level.
    missing_locs = {tuple(err["loc"]) for err in resp.json()["detail"]}
    assert ("body", "owner_idx") in missing_locs
    assert ("body", "owner_biosample_id_field_name") in missing_locs
    assert ("body", "owner_biosample_id_value") in missing_locs


async def test_post_biosample_empty_owner_biosample_id_field_name_422(ctx):
    # Pydantic min_length=1 rejects an empty string for the field-name field.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="emptyname"
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx),
        json={
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "owner_biosample_id_field_name": "",
            "owner_biosample_id_value": "X",
        },
    )
    assert resp.status_code == 422


# ===========================================================================
# Repository exception mapping
# ===========================================================================


@pytest.mark.parametrize(
    "body_field,make_value,expected_detail",
    [
        (
            "biosample_accession",
            lambda: unique_accession("BS-DUP"),
            "biosample_accession already in use",
        ),
        (
            "matrix_tube_id",
            unique_matrix_tube_id,
            "matrix_tube_id already in use",
        ),
    ],
)
async def test_post_biosample_duplicate_unique_column_409(
    ctx, body_field, make_value, expected_detail
):
    """Tests the case where a second POST tries to claim a value that
    another biosample already carries in a unique-constrained column: the
    route maps asyncpg.UniqueViolationError to 409 with a per-column
    mapped message. Parameterizing over the unique-constrained columns
    keeps the per-column 409 surface pinned through one definition.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dup-col"
    )

    value = make_value()
    r1 = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-1",
        **{body_field: value},
    )
    assert r1.status_code == 201, r1.text

    r2 = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-2",
        **{body_field: value},
    )
    assert r2.status_code == 409
    assert r2.json()["detail"] == expected_detail


async def test_post_biosample_with_matrix_tube_id_round_trips(ctx):
    """Tests the case where a POST carries matrix_tube_id with a leading
    zero: the value reaches the DB with leading zeros intact and the
    subsequent GET surfaces the same string verbatim.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="tube-rt"
    )
    tube_id = unique_matrix_tube_id()
    # Sanity-check the test fixture: a generator that ever produced a
    # string with no leading zero would silently weaken this test.
    assert tube_id.startswith("0")

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="TUBE-1",
        matrix_tube_id=tube_id,
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    get_resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert get_resp.status_code == 200, get_resp.text
    assert get_resp.json()["matrix_tube_id"] == tube_id


@pytest.mark.parametrize("bad_value", ["abc", "12-34", "", "0 1"])
async def test_post_biosample_bad_matrix_tube_id_format_422(ctx, bad_value):
    """Tests the case where matrix_tube_id violates the digits-only
    contract: the Pydantic validator on BiosampleImportRequest rejects
    the body at the wire boundary with 422 before reaching the DB CHECK.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="tube-bad"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-1",
        matrix_tube_id=bad_value,
    )
    assert resp.status_code == 422


@pytest.mark.parametrize("bad_value", ["1234567", "12345678", "123456789", "12345678901", "1" * 51])
async def test_post_biosample_bad_matrix_tube_id_length_422(ctx, bad_value):
    """Tests the case where matrix_tube_id is not exactly 10 digits long:
    the Pydantic validator on BiosampleImportRequest rejects the body at
    the wire boundary with 422.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="tube-long"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-1",
        matrix_tube_id=bad_value,
    )
    assert resp.status_code == 422


async def test_post_biosample_metadata_checklist_name_resolves(ctx):
    # A known checklist name resolves to its idx server-side and lands on
    # the created biosample.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="cl-name"
    )
    checklist_name = f"ERC-test-{secrets.token_hex(4)}"
    checklist_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.metadata_checklist (name) VALUES ($1) RETURNING idx",
        checklist_name,
    )
    ctx["created"]["metadata_checklist"].append(checklist_idx)

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-1",
        metadata_checklist_name=checklist_name,
    )
    assert resp.status_code == 201
    bs_idx = resp.json()["biosample_idx"]
    stored = await ctx["pool"].fetchval(
        "SELECT metadata_checklist_idx FROM qiita.biosample WHERE idx = $1", bs_idx
    )
    assert stored == checklist_idx

    # Read-back surfaces the checklist as a ref carrying both idx and name.
    get_resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert get_resp.status_code == 200
    assert get_resp.json()["metadata_checklist"] == {"idx": checklist_idx, "name": checklist_name}


async def test_post_biosample_unknown_metadata_checklist_name_422(ctx):
    # A checklist name with no matching row is rejected with a clean 422
    # before any write, rather than surfacing as an FK violation.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bad-cl"
    )
    missing_name = f"ERC-missing-{secrets.token_hex(4)}"

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="V-1",
        metadata_checklist_name=missing_name,
    )
    assert resp.status_code == 422
    expected_detail = (
        f"metadata_checklist_name {missing_name!r} does not reference an existing checklist"
    )
    assert resp.json()["detail"] == expected_detail


# ===========================================================================
# Metadata dict
# ===========================================================================


async def test_post_biosample_metadata_writes_global_fields(ctx):
    # Seed two global fields (DATE and NUMERIC) and post metadata that
    # references both by display_name. Verify the route round-trips the
    # parsed values into the matching value_* columns and creates one
    # globally-linked study field per global field.
    suffix = secrets.token_hex(4)
    date_global = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_date_{suffix}",
        display_name=f"Collection Date {suffix}",
        data_type=FieldDataType.DATE,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    num_global = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_num_{suffix}",
        display_name=f"Latitude {suffix}",
        data_type=FieldDataType.NUMERIC,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].extend([date_global, num_global])

    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="meta")

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="META-WRITE-1",
        metadata={
            f"Collection Date {suffix}": "2026-05-06",
            f"Latitude {suffix}": "32.7",
        },
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    # Verify the metadata rows landed with the correct typed values. Scoped to the
    # two fields under test — _post_biosample injects the required host_taxon_id,
    # whose own non-owner-id row is not what this asserts.
    rows = await ctx["pool"].fetch(
        "SELECT global_field_idx, value_text, value_numeric, value_date"
        " FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = ANY($2::bigint[])"
        " ORDER BY global_field_idx",
        bs_idx,
        sorted([date_global, num_global]),
    )
    expected = sorted(
        [
            {
                "global_field_idx": date_global,
                "value_text": None,
                "value_numeric": None,
                "value_date": date(2026, 5, 6),
            },
            {
                "global_field_idx": num_global,
                "value_text": None,
                "value_numeric": Decimal("32.7"),
                "value_date": None,
            },
        ],
        key=lambda r: r["global_field_idx"],
    )
    assert [dict(r) for r in rows] == expected


async def test_post_biosample_metadata_global_internal_names_resolves(ctx):
    # With global_internal_names, a metadata KEY equal to a global field's
    # internal_name resolves to that field (its display_name would not).
    suffix = secrets.token_hex(4)
    num_global = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_int_{suffix}",
        display_name=f"Latitude {suffix}",
        data_type=FieldDataType.NUMERIC,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(num_global)

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="int-meta"
    )

    # Key on internal_name, not display_name; the flag is on.
    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="INT-WRITE-1",
        metadata={f"r_int_{suffix}": "32.7"},
        global_internal_names=True,
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    # The value landed against the internal-name-resolved global field.
    row = await ctx["pool"].fetchrow(
        "SELECT value_numeric FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = $2",
        bs_idx,
        num_global,
    )
    assert row["value_numeric"] == Decimal("32.7")


async def test_post_biosample_globally_linked_owner_field_409(ctx):
    # Seed a global field and post a metadata value against it so a
    # globally-linked biosample_study_field exists at (study, name).
    # A second POST that names that same display_name as the owner-id
    # field must be rejected: the owner-id row is purely-local PII and
    # cannot be written through a global slot. Maps to 409.
    suffix = secrets.token_hex(4)
    linked_name = f"Globally Linked {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_glob_{suffix}",
        display_name=linked_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="glob-owner"
    )

    seed_resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="SEED-OWNER",
        metadata={linked_name: "seed-value"},
    )
    assert seed_resp.status_code == 201, seed_resp.text

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=linked_name,
        owner_biosample_id_value="DOOMED",
    )
    assert resp.status_code == 409, resp.text
    assert linked_name in resp.json()["detail"]


async def test_post_biosample_writes_existing_local_field_201(ctx):
    """Tests the case where a metadata key names an existing purely-local study
    field: the route writes the value locally (global_field_idx NULL) and 201s.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="local"
    )
    local_name = unique_field_name("local")
    local_idx = await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=local_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name("owner"),
        owner_biosample_id_value="LOCAL-201",
        metadata={local_name: "local-value"},
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    # Scoped to the field under test so the auto-injected required host_taxon_id
    # row is not in view.
    rows = await ctx["pool"].fetch(
        "SELECT biosample_study_field_idx, global_field_idx, value_text"
        " FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND is_owner_biosample_id = false"
        "   AND biosample_study_field_idx = $2",
        bs_idx,
        local_idx,
    )
    assert [dict(r) for r in rows] == [
        {
            "biosample_study_field_idx": local_idx,
            "global_field_idx": None,
            "value_text": "local-value",
        }
    ]


async def test_post_biosample_writes_alias_through_to_global_201(ctx):
    """Tests the case where a metadata key names a study-local alias of a
    global field: the route writes through to the global slot and 201s.
    """
    suffix = secrets.token_hex(4)
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_alias_{suffix}",
        display_name=f"Global Label {suffix}",
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="alias"
    )
    alias_name = f"Alias Label {suffix}"
    alias_idx = await seed_globally_linked_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        global_field_idx=global_idx,
        display_name=alias_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name("owner"),
        owner_biosample_id_value="ALIAS-201",
        metadata={alias_name: "alias-value"},
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    # Scoped to the field under test so the auto-injected required host_taxon_id
    # row is not in view.
    rows = await ctx["pool"].fetch(
        "SELECT biosample_study_field_idx, global_field_idx, value_text"
        " FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND is_owner_biosample_id = false"
        "   AND biosample_study_field_idx = $2",
        bs_idx,
        alias_idx,
    )
    assert [dict(r) for r in rows] == [
        {
            "biosample_study_field_idx": alias_idx,
            "global_field_idx": global_idx,
            "value_text": "alias-value",
        }
    ]


async def test_post_biosample_cross_field_conflict_422(ctx):
    """Tests the case where a metadata key names a global field shadowed by a
    purely-local study field of the same name: the route returns 422.
    """
    suffix = secrets.token_hex(4)
    shared_name = f"Shared Label {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_conflict_{suffix}",
        display_name=shared_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="conflict"
    )
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=shared_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name("owner"),
        owner_biosample_id_value="CONFLICT-422",
        metadata={shared_name: "x"},
    )
    assert resp.status_code == 422, resp.text
    assert shared_name in resp.json()["detail"]


async def test_post_biosample_duplicate_global_target_422(ctx):
    """Tests the case where a global field's own label and a study-local alias
    of it both appear in the metadata: the route returns 422 naming both.
    """
    suffix = secrets.token_hex(4)
    global_label = f"Global Label {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_dup_{suffix}",
        display_name=global_label,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dup")
    alias_name = f"Alias Label {suffix}"
    await seed_globally_linked_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        global_field_idx=global_idx,
        display_name=alias_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name("owner"),
        owner_biosample_id_value="DUP-422",
        metadata={global_label: "a", alias_name: "b"},
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert global_label in detail
    assert alias_name in detail


async def test_post_biosample_metadata_unknown_field_422(ctx):
    # Two metadata keys that have no matching biosample_global_field row.
    # The route's MetadataUnknownFieldsError handler must return
    # 422 with both unknown names listed.
    suffix = secrets.token_hex(4)
    unknown_a = f"Unknown A {suffix}"
    unknown_b = f"Unknown B {suffix}"
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="meta-unk"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="META-UNK-1",
        metadata={unknown_a: "x", unknown_b: "y"},
    )
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert unknown_a in detail
    assert unknown_b in detail


@pytest.mark.parametrize(
    "data_type, bad_value",
    [
        (FieldDataType.NUMERIC, "not-a-number"),
        (FieldDataType.DATE, "not-a-date"),
        (FieldDataType.BOOLEAN, "yes"),
    ],
)
async def test_post_biosample_metadata_unparseable_value_422(ctx, data_type, bad_value):
    # Seed a global field with the given data_type, then post a metadata
    # entry whose text value cannot be coerced to that type. The route
    # must return 422 with the failing field name in the detail.
    suffix = secrets.token_hex(4)
    display_name = f"Field {data_type} {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"r_unp_{suffix}",
        display_name=display_name,
        data_type=data_type,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="meta-bad"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="META-BAD-1",
        metadata={display_name: bad_value},
    )
    assert resp.status_code == 422
    assert display_name in resp.json()["detail"]


async def test_post_biosample_metadata_owner_id_collision_422(ctx):
    # The metadata dict carries a key equal to owner_biosample_id_field_name.
    # The composer raises BiosampleOwnerIdFieldCollisionError pre-write; the
    # route maps it to 422 with the colliding name in the detail.
    shared_name = unique_field_name("collide")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="meta-coll"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=shared_name,
        owner_biosample_id_value="META-COLL-1",
        metadata={shared_name: "x"},
    )
    assert resp.status_code == 422
    assert shared_name in resp.json()["detail"]
    assert "owner_biosample_id_field_name" in resp.json()["detail"]


async def test_post_biosample_owner_id_missing_value_marker_422(ctx):
    """Tests the case where owner_biosample_id_value matches a known
    missing_value_reason name: the composer raises
    BiosampleOwnerIdMissingValueError and the route maps it to 422
    naming the offending value. No biosample row is created.
    """
    reason_name = f"reason_{secrets.token_hex(4)}"
    reason_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        reason_name,
    )
    ctx["created"]["missing_value_reason"].append(reason_idx)
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="owner-mv"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name("owner_mv"),
        owner_biosample_id_value=reason_name,
        metadata={},
    )
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert reason_name in detail
    assert "missing-value marker" in detail

    # No biosample row landed: the pre-flight rejection fired before any
    # INSERT, and the route's transaction rolled back.
    bs_count = await ctx["pool"].fetchval(
        "SELECT COUNT(*) FROM qiita.biosample_to_study WHERE study_idx = $1",
        study_idx,
    )
    assert bs_count == 0


async def test_post_biosample_metadata_uses_seeded_globals(ctx):
    # Realistic 6-field MIxS-style import that resolves global fields against
    # the seeded biosample global-field rows instead of creating throwaway
    # global fields. The two environmental-context fields are ENVO terminology
    # fields, so their values are submitted as ENVO term_ids and resolve into
    # value_terminology_term_idx. Cleanup tracks only the per-test study-field
    # and metadata rows so the seeded globals survive.
    display_names = [
        "collection date",
        "geographic location (country and/or sea)",
        "geographic location (latitude)",
        "geographic location (longitude)",
        "broad-scale environmental context",
        "local environmental context",
    ]
    rows = await ctx["pool"].fetch(
        "SELECT idx, display_name FROM qiita.biosample_global_field"
        " WHERE display_name = ANY($1::text[])",
        display_names,
    )
    display_to_idx = {r["display_name"]: r["idx"] for r in rows}
    # Sanity-check: every seeded display_name resolved before we run the route.
    assert set(display_to_idx) == set(display_names)

    # The two environmental-context fields are ENVO terminology fields; resolve
    # the seeded term idxs their submitted term_ids will land on.
    envo_term_ids = {
        "broad-scale environmental context": "ENVO:01000249",
        "local environmental context": "ENVO:00000469",
    }
    term_rows = await ctx["pool"].fetch(
        "SELECT tt.term_id, tt.idx FROM qiita.terminology_term tt"
        " JOIN qiita.terminology t ON t.idx = tt.terminology_idx"
        " WHERE t.name = 'ENVO' AND tt.term_id = ANY($1::text[])",
        list(envo_term_ids.values()),
    )
    term_id_to_idx = {r["term_id"]: r["idx"] for r in term_rows}
    assert set(term_id_to_idx) == set(envo_term_ids.values())

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="seeded-meta"
    )

    # Metadata keys mirror the seeded display_names exactly so the composer's
    # display_name → global_field_idx lookup hits all six rows.
    metadata = {
        "collection date": "2025",
        "geographic location (country and/or sea)": "USA",
        "geographic location (latitude)": "32.7157",
        "geographic location (longitude)": "-117.1611",
        "broad-scale environmental context": envo_term_ids["broad-scale environmental context"],
        "local environmental context": envo_term_ids["local environmental context"],
    }

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name="sample_name",
        owner_biosample_id_value="s1-00023",
        metadata=metadata,
    )
    assert resp.status_code == 201, resp.text

    # Track per-test study-field and metadata rows for teardown; the seeded
    # biosample_global_field rows are intentionally NOT tracked here so the
    # cross-study seed survives this test.
    bs_idx = resp.json()["biosample_idx"]

    # Verify every metadata row landed in the correct typed value_* column:
    # typed scalars in value_text/value_numeric/value_date, ENVO terms in
    # value_terminology_term_idx.
    # Scoped to the six seeded fields under test; the required host_taxon_id that
    # _post_biosample injects writes its own row, which this assertion is not about.
    rows = await ctx["pool"].fetch(
        "SELECT global_field_idx, value_text, value_numeric, value_date,"
        " value_terminology_term_idx"
        " FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = ANY($2::bigint[])"
        " ORDER BY global_field_idx",
        bs_idx,
        sorted(display_to_idx.values()),
    )
    expected = sorted(
        [
            {
                "global_field_idx": display_to_idx["collection date"],
                "value_text": "2025",
                "value_numeric": None,
                "value_date": None,
                "value_terminology_term_idx": None,
            },
            {
                "global_field_idx": display_to_idx["geographic location (country and/or sea)"],
                "value_text": "USA",
                "value_numeric": None,
                "value_date": None,
                "value_terminology_term_idx": None,
            },
            {
                "global_field_idx": display_to_idx["geographic location (latitude)"],
                "value_text": None,
                "value_numeric": Decimal("32.7157"),
                "value_date": None,
                "value_terminology_term_idx": None,
            },
            {
                "global_field_idx": display_to_idx["geographic location (longitude)"],
                "value_text": None,
                "value_numeric": Decimal("-117.1611"),
                "value_date": None,
                "value_terminology_term_idx": None,
            },
            {
                "global_field_idx": display_to_idx["broad-scale environmental context"],
                "value_text": None,
                "value_numeric": None,
                "value_date": None,
                "value_terminology_term_idx": term_id_to_idx["ENVO:01000249"],
            },
            {
                "global_field_idx": display_to_idx["local environmental context"],
                "value_text": None,
                "value_numeric": None,
                "value_date": None,
                "value_terminology_term_idx": term_id_to_idx["ENVO:00000469"],
            },
        ],
        key=lambda r: r["global_field_idx"],
    )
    assert [dict(r) for r in rows] == expected


# ===========================================================================
# GET /api/v1/study/{study_idx}/biosample/list-idxs
# ===========================================================================
#
# Read endpoint. Tests cover the auth/access matrix (anonymous, missing
# scope, no access, viewer access, admin role bypass), the
# require_study_exists+require_study_access composition (admin still gets
# 404 on a non-existent study_idx), and the row-level filters (retired
# link / retired biosample excluded).


async def _seed_link_to_study(ctx, *, study_idx, owner_idx):
    """Seed a biosample owned by `owner_idx` and link it to `study_idx`.

    Wraps the db_seeds primitives so the per-test setup stays a single line."""
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=study_idx,
        created_by_idx=owner_idx,
    )
    return bs_idx


async def _seed_authz_sample(ctx, study_idx):
    """Seed one biosample and link it to the study.

    It is owned by the wet_lab_admin no matter which principal owns the study,
    since the study-scoped routes gate on study access rather than on who owns
    the sample.
    """
    return await _seed_link_to_study(
        ctx, study_idx=study_idx, owner_idx=ctx["wet_session"]["principal_idx"]
    )


async def _seed_authz_sample_with_unique_value(ctx, study_idx):
    """Seed the unique field and the biosample every access case addresses.

    Done as the bypass-role client so the seed succeeds whichever principal the
    case under test makes the study's owner.
    """
    # Public, so the matrix measures the route's own gate: what each tier sees
    # of a value is pinned by the metadata visibility route tests.
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={
            "display_name": _AUTHZ_FIELD_NAME,
            "data_type": FieldDataType.TEXT,
            "unique_in_study": True,
            "tier_override": Tier.PUBLIC,
        },
    )
    assert created.status_code == 201, created.text

    bs_idx = await _seed_authz_sample(ctx, study_idx)
    written = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {_AUTHZ_FIELD_NAME: _AUTHZ_FIELD_VALUE}
    )
    assert written.status_code == 200, written.text
    return bs_idx


async def test_list_biosample_idxs_anonymous_401(ctx):
    # No Authorization header → require_human chain raises 401.
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="anon"
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 401


async def test_list_biosample_idxs_missing_scope_403(ctx, no_study_read_client):
    # A regular_user PAT that omits Scope.STUDY_READ is rejected by
    # require_scope before the access-tier check runs.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="no-scope"
    )
    resp = await no_study_read_client.get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_list_biosample_idxs_nonexistent_study_regular_user_404(ctx):
    # require_study_exists fires before require_study_access for a regular
    # user, so a study_idx past the highest existing study returns 404.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=max_idx + 100_000))
    assert resp.status_code == 404


async def test_list_biosample_idxs_nonexistent_study_admin_404(ctx):
    # Even with the wet_lab_admin role bypass on require_study_access,
    # require_study_exists still surfaces 404 — the route composes both
    # so admin-bypass callers do not silently get an empty list for a
    # non-existent study.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["admin"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=max_idx + 100_000))
    assert resp.status_code == 404


async def test_list_biosample_idxs_no_access_403(ctx):
    # Regular user is neither owner nor study_access row holder; effective
    # tier is public-by-absence, below the route's viewer minimum → 403.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="no-access"
    )
    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 403


async def test_list_biosample_idxs_public_default_returns_payload(ctx):
    # The regular user holds no grant, but the study's default tier is public,
    # which admits a read: the study's linked biosample is listed.
    owner_idx = ctx["admin_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=owner_idx, suffix="public-default", default_tier=Tier.PUBLIC
    )
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=owner_idx)

    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "idxs": [bs_idx],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }


async def test_list_biosample_idxs_owner_returns_payload(ctx):
    # Study owner bypasses the tier comparison; the response carries the
    # documented envelope with the regular-user system_role.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="owner"
    )
    bs_idxs = [
        await _seed_link_to_study(
            ctx,
            study_idx=study_idx,
            owner_idx=ctx["user_session"]["principal_idx"],
        )
        for _ in range(2)
    ]

    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": list(reversed(bs_idxs)),
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_biosample_idxs_viewer_access_returns_payload(ctx):
    # Regular user with an explicit viewer-tier study_access row passes
    # the tier check (viewer >= viewer); the empty study returns the
    # zero-row envelope.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="viewer"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["admin_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_biosample_idxs_wet_lab_admin_bypasses_access(ctx):
    # The wet_lab_admin role bypasses require_study_access without a
    # study_access row, and `caller_system_role` reflects the caller's
    # actual role.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="wet-bypass"
    )
    bs_idx = await _seed_link_to_study(
        ctx,
        study_idx=study_idx,
        owner_idx=ctx["admin_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [bs_idx],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_biosample_idxs_system_admin_bypasses_access(ctx):
    # The system_admin role also bypasses require_study_access; the
    # caller_system_role reflects the actual database value.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="adm-bypass"
    )

    resp = await ctx["admin"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.SYSTEM_ADMIN,
    }
    assert resp.json() == expected


async def test_list_biosample_idxs_excludes_retired_link_and_retired_biosample(ctx):
    # Three links: one active, one with the link retired, one with the
    # underlying biosample retired entity-wide. Only the active row
    # surfaces.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="retired"
    )
    owner_idx = ctx["user_session"]["principal_idx"]
    active_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=owner_idx)
    retired_link_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=owner_idx)
    retired_bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=owner_idx)
    await retire_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=retired_link_idx,
        study_idx=study_idx,
        retired_by_idx=owner_idx,
    )
    await retire_biosample(
        ctx["pool"],
        biosample_idx=retired_bs_idx,
        retired_by_idx=owner_idx,
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [active_idx],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


# ===========================================================================
# Single-biosample GET — /api/v1/biosample/{biosample_idx}
# ===========================================================================
#
# Access policy: wet_lab_admin and system_admin bypass; otherwise the caller
# must be the biosample's owner OR have a qiita.study_access row on a
# non-retired biosample_to_study link. Retired biosamples 404 unconditionally
# until the planned wet_lab_admin retired-retrieval surface lands.


@pytest_asyncio.fixture
async def no_biosample_read_client(make_pat_client):
    """A regular_user PAT with a scope set that EXCLUDES Scope.BIOSAMPLE_READ —
    drives the require_scope guard's missing-scope 403 on the GET route."""
    return await make_pat_client(label="bs-no-read", scopes=[Scope.SELF_PROFILE])


def _assert_etag_quoted(resp) -> None:
    """Confirm the ETag header is present and wrapped in double quotes.
    Format inside the quotes is opaque-by-contract."""
    etag = resp.headers.get(ETAG_HEADER)
    assert etag is not None and etag.startswith('"') and etag.endswith('"')


async def test_get_biosample_owner_returns_response(ctx):
    # The regular-user client (system_role=user) reads a biosample whose
    # owner_idx matches its own principal_idx. Caller's role is below
    # the wet_lab_admin bypass threshold, and no biosample_to_study link or
    # study_access row is seeded, so owning the biosample is the only read
    # path (caller.principal_idx == biosample.owner_idx).
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": owner_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": owner_idx,
        # Auto-generated by the DB; copy actual values into expected so
        # the equality confirms field presence without pinning timestamps.
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "caller_system_role": SystemRole.USER,
    }
    assert rj == expected


async def test_get_biosample_via_study_access_returns_response(ctx):
    # The caller is not the owner; access comes through a study_access row
    # on the (active) biosample_to_study link, at viewer, the read rule's floor.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="get-via-access"
    )
    bs_idx = await _seed_link_to_study(
        ctx, study_idx=study_idx, owner_idx=ctx["wet_session"]["principal_idx"]
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    wet_idx = ctx["wet_session"]["principal_idx"]
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": wet_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": wet_idx,
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning timestamps.
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "caller_system_role": SystemRole.USER,
    }
    assert rj == expected


async def test_get_biosample_wet_lab_admin_bypasses_access(ctx):
    # wet_lab_admin reads a biosample they have no owner relationship to
    # and no study_access row on. Role bypass alone authorizes the read,
    # and caller_system_role reflects the actual database value.
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": owner_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": owner_idx,
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning timestamps.
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert rj == expected


async def test_get_biosample_system_admin_bypasses_access(ctx):
    # system_admin reads a biosample with no owner / access path.
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    resp = await ctx["admin"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": owner_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": owner_idx,
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning timestamps.
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "caller_system_role": SystemRole.SYSTEM_ADMIN,
    }
    assert rj == expected


async def test_get_biosample_carries_missing_reason_marker(ctx):
    """Tests the case where a globally-linked metadata row is an
    intentionally-missing entry: the GET response surfaces the row's
    value as a MissingReasonRef on the wire (idx + name).
    """
    suffix = secrets.token_hex(4)
    reason_name = f"reason_{suffix}"
    reason_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        reason_name,
    )
    ctx["created"]["missing_value_reason"].append(reason_idx)

    # NUMERIC global field; a literal reason name would fail typed parsing
    # without the missing-reason routing, so the assertion pinpoints that
    # the read returned the marker shape (not a coerced typed value).
    internal_name = f"r_miss_{suffix}"
    display_name = f"Latitude {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="get-miss"
    )
    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="META-MISS-1",
        metadata={display_name: reason_name},
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": ctx["wet_session"]["principal_idx"],
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": rj["last_metadata_change_at"],
        "created_by_idx": ctx["wet_session"]["principal_idx"],
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {
            internal_name: {
                "display_name": display_name,
                "description": None,
                "data_type": FieldDataType.NUMERIC,
                "value": {"kind": "missing_reason", "idx": reason_idx, "name": reason_name},
            },
        },
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    # _post_biosample injects the enforced-required host_taxon_id; it is not what
    # this test is about, so drop it before the whole-response comparison.
    rj["global_metadata"].pop(BIOSAMPLE_FIELD_HOST_TAXON_ID, None)
    assert rj == expected


async def test_get_biosample_carries_terminology_term(ctx):
    """Tests the case where a globally-linked metadata row is a terminology
    term (value_terminology_term_idx populated): the GET response surfaces
    the row's value as a TerminologyTermRef on the wire.
    """
    # Reuse the seeded NCBI Taxonomy + metagenome term.
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]

    # TERMINOLOGY global field bound to NCBI Taxonomy so the
    # value_terminology_term_idx write satisfies the field contract.
    suffix = secrets.token_hex(4)
    internal_name = f"r_term_{suffix}"
    display_name = f"Sample Taxon {suffix}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.TERMINOLOGY,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
        terminology_idx=terminology_idx,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="get-term"
    )
    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="META-TERM-1",
        metadata={display_name: term_row["term_id"]},
    )
    assert resp.status_code == 201, resp.text
    bs_idx = resp.json()["biosample_idx"]

    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": ctx["wet_session"]["principal_idx"],
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": rj["last_metadata_change_at"],
        "created_by_idx": ctx["wet_session"]["principal_idx"],
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {
            internal_name: {
                "display_name": display_name,
                "description": None,
                "data_type": FieldDataType.TERMINOLOGY,
                "value": {
                    "kind": "terminology_term",
                    "idx": term_row["idx"],
                    "term_id": term_row["term_id"],
                    "label": term_row["label"],
                    "alternate_label": None,
                },
            },
        },
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    rj["global_metadata"].pop(BIOSAMPLE_FIELD_HOST_TAXON_ID, None)
    assert rj == expected


async def test_get_biosample_anonymous_401(ctx):
    # No Authorization header → require_human raises 401.
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 401


async def test_get_biosample_missing_scope_403(ctx, no_biosample_read_client):
    # Regular user holds a PAT that omits Scope.BIOSAMPLE_READ; require_scope
    # rejects with 403 before any DB read runs.
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    resp = await no_biosample_read_client.get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 403
    assert "biosample:read" in resp.json()["detail"]


async def test_get_biosample_no_access_403(ctx):
    # The regular user is not the biosample's owner and has no study_access
    # row on any non-retired link, so it has no read path and the route
    # surfaces 403 (existence is already revealed by the prior 404
    # path being skipped — admin-bypass and tier-mismatch share the 403
    # spelling per project conventions).
    owner_idx = ctx["wet_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    expected_detail = no_read_path_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, bs_idx)
    assert (resp.status_code, resp.json()) == (403, {"detail": expected_detail})


@pytest.mark.parametrize(
    ("default_tier", "retire_link", "expected_status"),
    [
        pytest.param(Tier.PUBLIC, False, 200, id="public-default"),
        pytest.param(Tier.MEMBER, False, 403, id="member-default"),
        pytest.param(Tier.PUBLIC, True, 403, id="public-default-retired-link"),
    ],
)
async def test_get_biosample_via_a_public_default(ctx, default_tier, retire_link, expected_status):
    # The regular user owns neither the biosample nor the study and holds no
    # grant. An active link to a study whose default tier is public is a read
    # path; a member default is not, and neither is a retired link.
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=wet_idx, suffix="get-via-public", default_tier=default_tier
    )
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    if retire_link:
        await retire_biosample_to_study_link(
            ctx["pool"], biosample_idx=bs_idx, study_idx=study_idx, retired_by_idx=wet_idx
        )

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))

    assert resp.status_code == expected_status, resp.text


async def test_get_biosample_via_one_readable_link_among_unreadable_ones(ctx):
    # The biosample is linked to a public-default study and to a member-default
    # study the regular user holds nothing on. One active link to a study whose
    # data the caller may read is a read path; the global read does not require
    # every link, as the prep_sample cohort reads do.
    wet_idx = ctx["wet_session"]["principal_idx"]
    public_idx = await _seed_study(
        ctx, owner_idx=wet_idx, suffix="get-any-link-public", default_tier=Tier.PUBLIC
    )
    private_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-any-link-private")
    bs_idx = await _seed_link_to_study(ctx, study_idx=private_idx, owner_idx=wet_idx)
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=public_idx, created_by_idx=wet_idx
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))

    assert resp.status_code == 200, resp.text


async def test_get_biosample_via_a_retired_link_to_a_granted_study_403(ctx):
    # A viewer grant on the study is no read path once the biosample's link to
    # that study is retired.
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-via-retired")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=wet_idx,
    )
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_idx, retired_by_idx=wet_idx
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))

    assert resp.status_code == 403, resp.text


async def test_get_biosample_via_an_owned_study_without_a_grant(ctx):
    # The regular user owns the study but holds no study_access row on it (a
    # wet_lab_admin can revoke the owner's row; ownership still admits them to
    # every read of the study). An active link to that study is a read path to a
    # biosample someone else owns.
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="get-via-owned"
    )
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))

    assert resp.status_code == 200, resp.text


async def test_get_biosample_nonexistent_404(ctx):
    # An idx well past MAX → fetch_biosample returns None → 404 before the
    # access predicate runs.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.biosample")
    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=max_idx + 100_000))
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_get_biosample_retired_404_even_for_wet_lab_admin(ctx):
    # Retired biosamples 404 unconditionally for now, even for wet_lab_admin.
    # This pins the carve-out documented in the route docstring; once the
    # planned retired-retrieval surface lands, this test will be relaxed
    # for wet_lab_admin and a parallel test pinned for the non-admin path.
    owner_idx = ctx["user_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)
    await retire_biosample(ctx["pool"], biosample_idx=bs_idx, retired_by_idx=owner_idx)

    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_get_biosample_returns_only_global_metadata(ctx):
    # Round-trip the import POST through the GET to verify the GET surfaces
    # the globally-linked entry but not the purely-local owner-biosample-id
    # row. The POST writes one global metadata row + one owner-id row;
    # the GET response's global_metadata dict must contain only the global
    # entry, keyed on the field's internal_name.
    suffix = secrets.token_hex(4)
    internal_name = f"host_subject_id_{suffix}"
    display_name = f"Host Subject ID {suffix}"

    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    # Patch the description column directly; the seed helper carries only
    # the columns the import surface needs.
    await ctx["pool"].execute(
        "UPDATE qiita.biosample_global_field SET description = $2 WHERE idx = $1",
        global_idx,
        "Host's stable identifier",
    )

    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="get-md"
    )

    post_resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="GET-MD-1",
        metadata={display_name: "HOST-99"},
    )
    assert post_resp.status_code == 201, post_resp.text
    bs_idx = post_resp.json()["biosample_idx"]

    resp = await ctx["wet"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx))
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected_metadata = {
        internal_name: {
            "display_name": display_name,
            "description": "Host's stable identifier",
            "data_type": FieldDataType.TEXT,
            "value": "HOST-99",
        }
    }
    rj["global_metadata"].pop(BIOSAMPLE_FIELD_HOST_TAXON_ID, None)
    assert rj["global_metadata"] == expected_metadata


# ===========================================================================
# GET /api/v1/biosample/{biosample_idx}/study/list
# ===========================================================================


@pytest.mark.parametrize("case", SAMPLE_STUDY_LIST_CASES)
async def test_list_studies_for_biosample(ctx, case, no_biosample_read_client):
    """Tests the case where a caller reads a biosample's studies, for each
    shared study-roster case: active links sorted with their public IDs, titles and
    accessions, retired links left out, the retired-biosample and missing-sample
    404s, and the no-read-path, anonymous, and scope refusals.
    """
    await assert_sample_study_list(
        ctx,
        case=case,
        surface=BIOSAMPLE_STUDY_LIST_SURFACE,
        no_scope_client=no_biosample_read_client,
    )


async def _seed_wet_biosample_in_studies(ctx, study_idxs: list[int]) -> int:
    """Seed a biosample that the wet_lab_admin owns, linked to each study."""
    biosample_idx = await seed_sample_linked_to_studies(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idxs=study_idxs,
    )
    return biosample_idx


_READ_PATH_VIEW = {
    "owner": StudyRecordView.FULL,
    "viewer_grant": StudyRecordView.SUMMARY,
    PUBLIC_DEFAULT_CASE: StudyRecordView.PUBLIC,
}


@pytest.mark.parametrize("read_path", list(_READ_PATH_VIEW))
async def test_list_studies_for_biosample_lists_only_readable_studies(ctx, read_path):
    """Tests the case where a regular user may read one of a biosample's two linked
    studies, as its owner, through a grant or through a public default: 200
    listing that study alone at its record view, and nothing of the other.
    Through the public default it carries no study_idx key.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    readable_idx = await _seed_study(
        ctx,
        owner_idx=ctx["user_session"]["principal_idx"] if read_path == "owner" else wet_idx,
        suffix="roster-readable",
        default_tier=Tier.PUBLIC if read_path == PUBLIC_DEFAULT_CASE else None,
    )
    hidden_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="roster-hidden")
    if read_path == "viewer_grant":
        await _grant_study_access(
            ctx,
            study_idx=readable_idx,
            principal_idx=ctx["user_session"]["principal_idx"],
            access_tier=Tier.VIEWER,
            granted_by_idx=wet_idx,
        )
    biosample_idx = await _seed_wet_biosample_in_studies(ctx, [readable_idx, hidden_idx])

    resp = await ctx["user"].get(URL_BIOSAMPLE_STUDY_LIST.format(biosample_idx=biosample_idx))

    expected = {
        "studies": [await study_list_item(ctx["pool"], readable_idx, _READ_PATH_VIEW[read_path])],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert (resp.status_code, resp.json()) == (200, expected)


async def test_list_studies_for_biosample_grant_and_public_default(ctx):
    """Tests the case where a regular user reads one linked study through a
    grant and another only through its public default: 200 listing both, the
    granted one with its study_idx and the public one with no study_idx key.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    granted_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="roster-granted")
    public_idx = await _seed_study(
        ctx, owner_idx=wet_idx, suffix="roster-public", default_tier=Tier.PUBLIC
    )
    await _grant_study_access(
        ctx,
        study_idx=granted_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=wet_idx,
    )
    biosample_idx = await _seed_wet_biosample_in_studies(ctx, [granted_idx, public_idx])

    resp = await ctx["user"].get(URL_BIOSAMPLE_STUDY_LIST.format(biosample_idx=biosample_idx))

    expected = {
        "studies": [
            await study_list_item(ctx["pool"], granted_idx, StudyRecordView.SUMMARY),
            await study_list_item(ctx["pool"], public_idx, StudyRecordView.PUBLIC),
        ],
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert (resp.status_code, resp.json()) == (200, expected)


async def test_list_studies_for_biosample_owner_without_a_readable_study(ctx):
    """Tests the case where the biosample's owner can read none of its linked
    studies: owning it admits them, but no study through it, so 200 with an
    empty list.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="roster-owner"
    )
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=biosample_idx,
        study_idx=study_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_STUDY_LIST.format(biosample_idx=biosample_idx))

    expected = {
        "studies": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert (resp.status_code, resp.json()) == (200, expected)


async def test_list_studies_for_biosample_retired_link_is_no_read_path(ctx):
    """Tests the case where a regular user's only granted study has a retired link
    to the biosample: no read path, so 403, not an empty list.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="roster-retired-link")
    other_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="roster-retired-other")
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=wet_idx,
    )
    biosample_idx = await _seed_wet_biosample_in_studies(ctx, [study_idx, other_idx])
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, retired_by_idx=wet_idx
    )

    resp = await ctx["user"].get(URL_BIOSAMPLE_STUDY_LIST.format(biosample_idx=biosample_idx))

    expected_detail = no_read_path_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx)
    assert (resp.status_code, resp.json()) == (403, {"detail": expected_detail})


async def test_list_studies_for_biosample_retired_biosample_404(ctx):
    """Tests the case where a regular user who can read the linked study asks for a
    retired biosample's studies: 404, as GET /biosample/{idx} answers.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="roster-retired-bs")
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=wet_idx,
    )
    biosample_idx = await _seed_wet_biosample_in_studies(ctx, [study_idx])
    await retire_biosample(ctx["pool"], biosample_idx=biosample_idx, retired_by_idx=wet_idx)

    resp = await ctx["user"].get(URL_BIOSAMPLE_STUDY_LIST.format(biosample_idx=biosample_idx))

    expected = (
        404,
        {"detail": resource_not_found_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx)},
    )
    assert (resp.status_code, resp.json()) == expected


# ===========================================================================
# GET /api/v1/study/{study_idx}/biosample/{biosample_idx}
# ===========================================================================


@pytest.mark.parametrize("owns_study", [True, False])
async def test_get_biosample_in_study_returns_global_and_local_metadata(ctx, owns_study):
    """Tests the case where a study-linked biosample carries both a globally-
    linked metadata value and a purely-local row (the owner-biosample-id): the
    study-scoped GET returns the core row, global_metadata keyed by
    internal_name, and local_metadata keyed by display_name including the
    owner-id row, with an ETag header. The caller is wet_lab_admin; with
    owns_study False they hold neither ownership of nor a study_access row on
    the study, so the role bypass alone admits them and the owner-id row comes
    back regardless.
    """
    suffix = secrets.token_hex(4)
    internal_name = f"host_subject_id_{suffix}"
    display_name = f"Host Subject ID {suffix}"

    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    # Patch the description directly; the seed helper carries only the columns
    # the import surface needs.
    await ctx["pool"].execute(
        "UPDATE qiita.biosample_global_field SET description = $2 WHERE idx = $1",
        global_idx,
        "Host's stable identifier",
    )

    wet_idx = ctx["wet_session"]["principal_idx"]
    # One knob: who owns the study and the biosample. When that is not the
    # caller, the wet_lab_admin has no relationship to the study at all.
    study_owner_idx = wet_idx if owns_study else ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=study_owner_idx, suffix=f"get-in-study-{owns_study}"
    )
    owner_field_name = unique_field_name()

    post_resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=study_owner_idx,
        owner_biosample_id_field_name=owner_field_name,
        owner_biosample_id_value="OWNER-ID-1",
        metadata={display_name: "HOST-99"},
    )
    assert post_resp.status_code == 201, post_resp.text
    bs_idx = post_resp.json()["biosample_idx"]

    resp = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    # The import auto-injects a required host_taxon_id row; drop it so the
    # equality pins only the Host Subject ID field this test actually set.
    rj["global_metadata"].pop(BIOSAMPLE_FIELD_HOST_TAXON_ID, None)
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": study_owner_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        # Auto-generated by the metadata write; copy actual into expected so
        # the equality confirms presence without pinning the timestamp.
        "last_metadata_change_at": rj["last_metadata_change_at"],
        "created_by_idx": wet_idx,
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {
            internal_name: {
                "display_name": display_name,
                "description": "Host's stable identifier",
                "data_type": FieldDataType.TEXT,
                "value": "HOST-99",
            }
        },
        "local_metadata": {
            owner_field_name: {
                "display_name": owner_field_name,
                "description": None,
                "data_type": FieldDataType.TEXT,
                "value": "OWNER-ID-1",
            }
        },
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert rj == expected


async def test_get_biosample_in_study_admin_tier_returns_response(ctx):
    """Tests the case where a regular user holds ADMIN study access (not the
    role bypass): the study_access row admits them, so the study-scoped GET
    returns 200 with empty metadata dicts for a bare link.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-admin-tier")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=wet_idx,
    )

    resp = await ctx["user"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": wet_idx,
        "metadata_checklist": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": wet_idx,
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "local_metadata": {},
        "caller_system_role": SystemRole.USER,
    }
    assert rj == expected


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_READ_AUTHZ_CASES)
async def test_get_biosample_in_study_authz(ctx, case, no_biosample_read_client):
    """Tests the case where each row of the study-scoped sample read matrix
    calls the by-idx read: the VIEWER floor, the role bypass, the scope check,
    the unauthenticated refusal, and the missing-study 404 all hold.
    """

    async def _send(client, study_idx, sample_idx):
        return await client.get(
            URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=sample_idx)
        )

    await assert_study_scoped_sample_read_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_read_client,
        seed_sample=_seed_authz_sample,
        send=_send,
        success_status=200,
        required_scope="biosample:read",
    )


async def test_get_biosample_in_study_not_linked_404(ctx):
    """Tests the case where the biosample exists but has no non-retired link to
    the path study: the GET is 404, checked before the biosample's own state so
    a caller never learns about a biosample outside their study.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-unlinked")
    # A biosample owned by wet but linked to a different study, so it is not
    # linked to study_idx.
    other_study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-unlinked-other")
    bs_idx = await _seed_link_to_study(ctx, study_idx=other_study_idx, owner_idx=wet_idx)

    resp = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_get_biosample_in_study_retired_link_404(ctx):
    """Tests the case where the biosample's link to the path study is retired
    while the biosample itself stays active: the GET is 404, so a retired link
    withdraws read access instead of leaving the record fully visible.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-retlink")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_idx, retired_by_idx=wet_idx
    )

    resp = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_get_biosample_in_study_retired_404(ctx):
    """Tests the case where the biosample is linked to the study but the
    biosample itself is retired: the link check passes, then the retired
    carve-out returns 404 (mirroring the biosample-level read).
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="get-retired")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await retire_biosample(ctx["pool"], biosample_idx=bs_idx, retired_by_idx=wet_idx)

    resp = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.status_code == 404, resp.text
    assert "not found" in resp.json()["detail"]


# ===========================================================================
# PATCH /api/v1/biosample/{biosample_idx}
# ===========================================================================


@pytest_asyncio.fixture
async def no_biosample_write_patch_client(make_pat_client):
    """A regular_user PAT with a scope set that EXCLUDES Scope.BIOSAMPLE_WRITE
    — drives the require_scope guard's missing-scope 403 on the PATCH route."""
    return await make_pat_client(label="bs-patch-no-write", scopes=[Scope.SELF_PROFILE])


async def _etag_for(pool, bs_idx: int) -> str:
    """Build the quoted ISO-8601 ETag the route emits for a biosample row
    that carries no metadata newer than its own updated_at.

    Thin biosample-flavored wrapper around the shared etag_for_row
    conftest helper so the test-file call sites keep their existing
    two-argument shape.
    """
    return await etag_for_row(pool, table="qiita.biosample", row_idx=bs_idx)


async def _seed_biosample_for_patch(ctx) -> int:
    """Seed a wet_lab_admin-owned biosample with a known accession; track for cleanup.

    Returns the biosample idx. Caller pre-loads any field they want to test
    PATCHing later; the seed gives the row enough columns to round-trip.
    """
    owner_idx = ctx["wet_session"]["principal_idx"]
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)
    return bs_idx


async def test_patch_biosample_wet_lab_admin_happy_path(ctx):
    # Wet_lab_admin patches a single column; response shape mirrors the
    # GET route's BiosampleResponse, ETag header is set, and the
    # full-object equality confirms only the targeted column changed.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)
    new_acc = unique_accession("PATCH-OK")

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"biosample_accession": new_acc},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    _assert_etag_quoted(resp)

    rj = resp.json()
    owner_idx = ctx["wet_session"]["principal_idx"]
    expected = {
        "biosample_idx": bs_idx,
        "export_entity_id": await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=bs_idx
        ),
        "owner_idx": owner_idx,
        "metadata_checklist": None,
        "biosample_accession": new_acc,
        "ena_sample_accession": None,
        "matrix_tube_id": None,
        "last_submission_at": None,
        "submission_error": None,
        "last_metadata_change_at": None,
        "created_by_idx": owner_idx,
        # Auto-generated; copy actual into expected so equality confirms
        # field presence without pinning timestamps.
        "created_at": rj["created_at"],
        "updated_at": rj["updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": {},
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert rj == expected


async def test_patch_biosample_explicit_null_clears_field(ctx):
    # Seed a biosample with a checklist set, then PATCH metadata_checklist_name
    # to explicit null. The model_fields_set distinction (absent vs. null)
    # is what makes this clear-the-column path work.
    checklist_idx = await _seed_metadata_checklist(ctx["pool"], suffix="patch-clear")
    ctx["created"]["metadata_checklist"].append(checklist_idx)
    owner_idx = ctx["wet_session"]["principal_idx"]
    bs_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample (owner_idx, created_by_idx, metadata_checklist_idx)"
        " VALUES ($1, $1, $2) RETURNING idx",
        owner_idx,
        checklist_idx,
    )
    ctx["created"]["biosample"].append(bs_idx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"metadata_checklist_name": None},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["metadata_checklist"] is None


async def test_patch_biosample_etag_advances(ctx):
    # The response's ETag header must differ from the request's If-Match
    # value: the schema's biosample_set_updated_at trigger bumps
    # updated_at, and the route surfaces that bump in the new ETag.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "transient"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 200, resp.text
    new_etag = resp.headers[ETAG_HEADER]
    assert new_etag != if_match
    assert new_etag.startswith('"') and new_etag.endswith('"')


async def test_patch_biosample_service_account_403_pending_restructure(ctx):
    # Pin the deferred-behavior contract: a service-account caller, even
    # one whose qiita.principal.system_role is wet_lab_admin and whose
    # PAT carries Scope.BIOSAMPLE_WRITE, currently 403s here.
    # require_role_at_least's ServiceAccount-always-fails rule (auth
    # model treats service-account authz as scope-only;
    # auth/principal.py ServiceAccount carries no system_role field) is
    # what produces the 403. The NCBI / ENA submission subsystem will
    # need a separate scope-gated surface, OR the auth model will need
    # to widen so ServiceAccount carries a role, before this PATCH can
    # accept service-account writes. When that work lands, this test
    # should flip to assert 200 (or be replaced by a happy-path test
    # against the new surface).
    suffix = secrets.token_hex(4)
    svc_name = f"bs-patch-svc-{suffix}"
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            svc_principal_idx = await conn.fetchval(
                "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
                " VALUES ($1, $2, $3) RETURNING idx",
                svc_name,
                SystemRole.WET_LAB_ADMIN,
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.service_account (principal_idx, name) VALUES ($1, $2)",
                svc_principal_idx,
                svc_name,
            )
    ctx["created"]["service_account_principals"].append(svc_principal_idx)

    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.main import app

    plaintext, _ = await mint_api_token(
        ctx["pool"],
        principal_idx=svc_principal_idx,
        label=f"svc-{suffix}",
        scopes=[Scope.BIOSAMPLE_WRITE],
        origin=TokenOrigin.SERVICE,
    )

    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as svc:
        resp = await svc.patch(
            URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
            json={"submission_error": "subsystem-recorded"},
            headers={IF_MATCH_HEADER: if_match},
        )
    assert resp.status_code == 403, resp.text
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_patch_biosample_anonymous_401(ctx):
    # No Authorization header → require_role_at_least chain raises 401.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.patch(
            URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
            json={"submission_error": "x"},
            headers={IF_MATCH_HEADER: if_match},
        )
    assert resp.status_code == 401


async def test_patch_biosample_regular_user_403(ctx):
    # Regular user (system_role=user) holds BIOSAMPLE_WRITE but is below
    # the wet_lab_admin role bar; require_role_at_least returns 403.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["user"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "x"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 403


async def test_patch_biosample_missing_scope_403(ctx, no_biosample_write_patch_client):
    # Regular user with a PAT lacking Scope.BIOSAMPLE_WRITE: the role
    # guard runs first and rejects on role; that is still a 403, just
    # for the role reason rather than the scope reason. This pins that
    # callers without the write scope can never reach the route.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await no_biosample_write_patch_client.patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "x"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 403


async def test_patch_biosample_missing_if_match_428(ctx):
    # No If-Match header → 428 before any DB read runs.
    bs_idx = await _seed_biosample_for_patch(ctx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "x"},
    )
    assert resp.status_code == 428
    assert IF_MATCH_HEADER in resp.json()["detail"]


async def test_patch_biosample_mismatched_if_match_412(ctx):
    # If-Match supplied but does not match the current ETag → 412.
    bs_idx = await _seed_biosample_for_patch(ctx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "x"},
        headers={IF_MATCH_HEADER: '"2000-01-01T00:00:00+00:00"'},
    )
    assert resp.status_code == 412


async def test_patch_biosample_nonexistent_404(ctx):
    # Nonexistent idx → 404. The dummy If-Match value never gets compared
    # because existence trips first.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.biosample")
    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=max_idx + 100_000),
        json={"submission_error": "x"},
        headers={IF_MATCH_HEADER: '"2000-01-01T00:00:00+00:00"'},
    )
    assert resp.status_code == 404


async def test_patch_biosample_retired_409(ctx):
    # Retired biosamples cannot be PATCHed; 409 distinguishes "row is in
    # a state that blocks the operation" from the missing-row 404.
    bs_idx = await _seed_biosample_for_patch(ctx)
    await retire_biosample(
        ctx["pool"],
        biosample_idx=bs_idx,
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"submission_error": "x"},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 409
    assert "retired" in resp.json()["detail"]


async def test_patch_biosample_empty_body_422(ctx):
    # Empty JSON body trips BiosamplePatchRequest's "at least one field"
    # validator before the route runs.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


async def test_patch_biosample_immutable_field_422(ctx):
    # `retired` is managed by retirement endpoints, not the PATCH
    # surface; extra="forbid" on BiosamplePatchRequest rejects it.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"retired": True},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422


@pytest.mark.parametrize("kind", OWNER_INELIGIBILITY_KINDS)
async def test_patch_biosample_owner_ineligibility_422(ctx, kind: IneligibilityKind):
    # Same eligibility surface as the import endpoint; one parametrized
    # pass over every ineligibility shape pins that the PATCH route
    # collapses each to the shared 422 detail.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)
    bad_owner = await resolve_ineligible_owner_idx(
        ctx["pool"],
        kind=kind,
        prefix=f"{_SEED_PREFIX}-patch-elig",
        created=ctx["created"],
    )

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"owner_idx": bad_owner},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == _ELIGIBILITY_DETAIL


async def test_patch_biosample_owner_self_incomplete_profile_422(ctx):
    # Pin the self-target eligibility check: a wet_lab_admin caller whose
    # own profile is incomplete must not be able to PATCH owner_idx to
    # their own principal_idx. The PATCH route is role-gated only (no
    # require_complete_profile), so the eligibility helper is the only
    # line of defense and must run on every call -- no caller-state
    # short-circuit.
    suffix = secrets.token_hex(4)
    caller_idx = await seed_user_principal(
        ctx["pool"],
        prefix=_SEED_PREFIX,
        suffix=f"patch-incomplete-wet-{suffix}",
        profile_complete=False,
        system_role=SystemRole.WET_LAB_ADMIN,
    )
    ctx["created"]["user_principals"].append(caller_idx)

    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.main import app

    plaintext, _ = await mint_api_token(
        ctx["pool"],
        principal_idx=caller_idx,
        label=f"incomplete-wet-{suffix}",
        scopes=[Scope.BIOSAMPLE_WRITE],
        origin=TokenOrigin.CLI,
    )

    # Seed a biosample owned by the session-scoped wet_lab_admin so the
    # candidate (the test caller's own idx) differs from the current
    # owner; the PATCH attempts an ownership transfer to self.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as caller:
        resp = await caller.patch(
            URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
            json={"owner_idx": caller_idx},
            headers={IF_MATCH_HEADER: if_match},
        )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == _ELIGIBILITY_DETAIL


@pytest.mark.parametrize(
    "column,make_value",
    [
        ("biosample_accession", lambda: unique_accession("PATCH-A")),
        ("matrix_tube_id", unique_matrix_tube_id),
    ],
)
async def test_patch_biosample_duplicate_unique_column_409(ctx, column, make_value):
    """Tests the case where a PATCH tries to claim a value that another
    biosample already carries in a unique-constrained column: the route
    maps asyncpg.UniqueViolationError to 409 with a per-column detail
    that names the violated column. Parameterizing over the unique-
    constrained columns keeps the per-column 409 surface pinned through
    one definition.
    """
    value = make_value()
    owner_idx = ctx["wet_session"]["principal_idx"]
    bs_a = await ctx["pool"].fetchval(
        f"INSERT INTO qiita.biosample (owner_idx, created_by_idx, {column})"
        " VALUES ($1, $1, $2) RETURNING idx",
        owner_idx,
        value,
    )
    ctx["created"]["biosample"].append(bs_a)
    bs_b = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_b)

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_b),
        json={column: value},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 409
    assert column in resp.json()["detail"]


async def test_patch_biosample_unknown_metadata_checklist_name_422(ctx):
    # A checklist name with no matching row is rejected with a clean 422
    # before the UPDATE, rather than surfacing as an FK violation.
    bs_idx = await _seed_biosample_for_patch(ctx)
    if_match = await _etag_for(ctx["pool"], bs_idx)
    missing_name = f"ERC-missing-{secrets.token_hex(4)}"

    resp = await ctx["wet"].patch(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=bs_idx),
        json={"metadata_checklist_name": missing_name},
        headers={IF_MATCH_HEADER: if_match},
    )
    assert resp.status_code == 422
    expected_detail = (
        f"metadata_checklist_name {missing_name!r} does not reference an existing checklist"
    )
    assert resp.json()["detail"] == expected_detail


# ---------------------------------------------------------------------------
# POST /biosample/lookup — bulk natural-key → idx resolver
# ---------------------------------------------------------------------------


async def _seed_biosample_with_accession(
    ctx,
    *,
    accession: str,
    owner_idx: int,
    field: BiosampleAccessionField = "biosample_accession",
) -> int:
    """Seed a non-retired biosample carrying `accession` in the named
    accession column (default biosample_accession); track for cleanup and
    return its idx."""
    if field not in get_args(BiosampleAccessionField):
        raise ValueError(f"invalid biosample accession field: {field!r}")
    # Column name is interpolated because Postgres can't parameter-bind
    # identifiers; the guard above pins it to the accession-column set.
    idx = await ctx["pool"].fetchval(
        f"INSERT INTO qiita.biosample (owner_idx, created_by_idx, {field})"
        " VALUES ($1, $1, $2) RETURNING idx",
        owner_idx,
        accession,
    )
    ctx["created"]["biosample"].append(idx)
    return idx


async def _seed_biosample_with_matrix_tube_id(ctx, *, matrix_tube_id: str, owner_idx: int) -> int:
    """Seed a non-retired biosample carrying the given matrix_tube_id;
    track for cleanup and return its idx."""
    idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample (owner_idx, created_by_idx, matrix_tube_id)"
        " VALUES ($1, $1, $2) RETURNING idx",
        owner_idx,
        matrix_tube_id,
    )
    ctx["created"]["biosample"].append(idx)
    return idx


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
async def test_lookup_biosample_resolves_by_export_entity_id(ctx):
    """Tests the case where the body keys on export_entity_id: a biosample's
    minted id resolves to that same id (the default return_key), and an unknown
    id lands in `missing`."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    biosample_idx = await _seed_biosample_with_accession(
        ctx, accession=unique_accession("LOOKUP-EXP"), owner_idx=owner_idx
    )
    export_id = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
    )
    unknown_id = unique_accession("EXPORT-LOOKUP-MISS")

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_LOOKUP,
        json={"key": EXPORT_ENTITY_ID, "values": [export_id, unknown_id]},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {export_id: export_id}, "missing": [unknown_id]}


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
async def test_lookup_biosample_returns_idx_when_asked(ctx):
    """Tests the case where the body sets return_key to idx: a seeded accession
    resolves to the biosample's idx instead of its export_entity_id."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    acc = unique_accession("LOOKUP-IDX")
    biosample_idx = await _seed_biosample_with_accession(ctx, accession=acc, owner_idx=owner_idx)

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_LOOKUP,
        json={"key": "biosample_accession", "values": [acc], "return_key": IDX_KEY},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {acc: biosample_idx}, "missing": []}


async def test_lookup_biosample_resolves_by_matrix_tube_id_excluding_retired(ctx):
    """Tests the case where the body keys on matrix_tube_id: a live biosample's
    tube resolves to its export_entity_id, and a retired biosample's tube lands
    in `missing`."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    live_tube = unique_matrix_tube_id()
    retired_tube = unique_matrix_tube_id()
    live_idx = await _seed_biosample_with_matrix_tube_id(
        ctx, matrix_tube_id=live_tube, owner_idx=owner_idx
    )
    retired_idx = await _seed_biosample_with_matrix_tube_id(
        ctx, matrix_tube_id=retired_tube, owner_idx=owner_idx
    )
    await retire_biosample(ctx["pool"], biosample_idx=retired_idx, retired_by_idx=owner_idx)

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_LOOKUP,
        json={"key": "matrix_tube_id", "values": [live_tube, retired_tube]},
    )
    assert resp.status_code == 200, resp.text
    live_export_id = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=live_idx
    )
    assert resp.json() == {"resolved": {live_tube: live_export_id}, "missing": [retired_tube]}


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
@pytest.mark.parametrize(
    "body",
    [
        {"values": ["SAMN00000001"]},
        {"key": "owner_idx", "values": ["SAMN00000001"]},
        {"key": "biosample_accession", "values": []},
        {"key": "biosample_accession", "values": [""]},
        {"key": "matrix_tube_id", "values": ["abc"]},
        {"key": "biosample_accession", "values": ["SAMN00000001"], "return_key": "biosample_idx"},
        {"key": "biosample_accession", "values": ["SAMN00000001"], "unknown": "x"},
    ],
    ids=[
        "key-absent",
        "key-invalid",
        "values-empty",
        "value-blank",
        "tube-malformed",
        "return-key-invalid",
        "extra-field",
    ],
)
async def test_lookup_biosample_rejects_bad_body_422(ctx, body):
    """Tests the case where the body omits `key`, names a key outside
    BiosampleLookupKey, carries no values or a blank one, carries a malformed
    tube id under matrix_tube_id, names a return_key outside LookupReturnKey, or
    carries an unknown field: the request model rejects it with 422 before any
    DB work runs."""
    resp = await ctx["wet"].post(URL_BIOSAMPLE_LOOKUP, json=body)
    assert resp.status_code == 422


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
async def test_lookup_biosample_missing_scope_403(ctx, no_biosample_read_client):
    """Tests the case where the caller's PAT scope set excludes
    Scope.BIOSAMPLE_READ: require_scope raises 403 before any DB work."""
    resp = await no_biosample_read_client.post(
        URL_BIOSAMPLE_LOOKUP,
        json={"key": EXPORT_ENTITY_ID, "values": ["anything"]},
    )
    assert resp.status_code == 403
    assert "biosample:read" in resp.json()["detail"]


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
async def test_lookup_biosample_resolves_for_caller_without_access(ctx):
    """Tests the case where a regular user who cannot read a wet-lab-admin-owned
    biosample looks it up: the idx still resolves (see lookup_biosample for
    why)."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    acc = unique_accession("LOOKUP-USER")
    biosample_idx = await _seed_biosample_with_accession(ctx, accession=acc, owner_idx=owner_idx)
    get_resp = await ctx["user"].get(URL_BIOSAMPLE_BY_IDX.format(biosample_idx=biosample_idx))
    assert get_resp.status_code == 403, get_resp.text

    resp = await ctx["user"].post(
        URL_BIOSAMPLE_LOOKUP,
        json={"key": "biosample_accession", "values": [acc], "return_key": IDX_KEY},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {acc: biosample_idx}, "missing": []}


# same-pattern-ok: per-entity twin of the POST /study/lookup tests
async def test_lookup_biosample_anonymous_401(ctx):
    """Tests the case where the call carries no auth: require_human raises 401
    before any DB work runs."""
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(
            URL_BIOSAMPLE_LOOKUP, json={"key": "export_entity_id", "values": ["anything"]}
        )
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# POST /biosample/resolve-roster — roster resolution by external identifiers
# ---------------------------------------------------------------------------
# The route: the facts it gathers from Postgres, the 200 shape, the 422 detail
# that names every problem, the retired-row exclusions, and its scopes.


async def _seed_tube_in_study(ctx, *, study_idx: int, tube: str) -> int:
    """A biosample carrying `tube`, actively linked to `study_idx`."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    biosample_idx = await _seed_biosample_with_matrix_tube_id(
        ctx, matrix_tube_id=tube, owner_idx=owner_idx
    )
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
    )
    return biosample_idx


async def _study_handle(ctx, study_idx: int) -> str:
    return await fetch_export_entity_id(ctx["pool"], kind=EntityKind.STUDY, entity_idx=study_idx)


async def test_resolve_roster_by_tube_returns_biosample_and_study(ctx):
    """Tests the case where the biosample is named by a tube that lost its
    leading zero: the route resolves the stored form."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-ok")
    tube = unique_matrix_tube_id()
    biosample_idx = await _seed_tube_in_study(ctx, study_idx=study_idx, tube=tube)
    primary = {"export_entity_id": await _study_handle(ctx, study_idx)}

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                {
                    "item_id": "7",
                    "biosample": {"matrix_tube_id": tube.lstrip("0") or "0"},
                    "primary_project": primary,
                }
            ]
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "rows": [
            {
                "item_id": "7",
                "biosample_idx": biosample_idx,
                "primary_study_idx": study_idx,
                "secondary_study_idxs": [],
            }
        ]
    }


async def test_resolve_roster_422_names_every_problem(ctx):
    """Tests the case where several rows fail for different reasons: the 422
    names each problem against its row."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-bad")
    handle = await _study_handle(ctx, study_idx)
    linked = unique_matrix_tube_id()
    await _seed_tube_in_study(ctx, study_idx=study_idx, tube=linked)
    unlinked = unique_matrix_tube_id()
    await _seed_biosample_with_matrix_tube_id(ctx, matrix_tube_id=unlinked, owner_idx=owner_idx)
    unknown = unique_matrix_tube_id()

    def row(item_id: str, tube: str) -> dict:
        return {
            "item_id": item_id,
            "biosample": {"matrix_tube_id": tube},
            "primary_project": {"export_entity_id": handle},
        }

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                row("ok", linked),
                row("nolink", unlinked),
                row("gone", unknown),
                row("plasma", "800805.001.V1.Plasma"),
            ]
        },
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == {
        "message": "3 of 4 roster rows did not resolve",
        "problems": [
            {
                "item_id": "nolink",
                "message": f"the biosample with matrix_tube_id '{unlinked}' is not in the"
                f" study with export_entity_id '{handle}'",
            },
            {
                "item_id": "gone",
                "message": f"no biosample has matrix_tube_id '{unknown}'; register it before submitting",  # noqa: E501
            },
            {
                "item_id": "plasma",
                "message": "'800805.001.V1.Plasma' is not a matrix tube id (1 to 10 digits)",
            },
        ],
    }


async def test_resolve_roster_skips_retired_biosample_and_link(ctx):
    """Tests the case where a biosample is retired, and where a biosample's only
    study link is retired: neither resolves."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-retired")
    handle = await _study_handle(ctx, study_idx)
    retired_tube = unique_matrix_tube_id()
    retired_bs = await _seed_tube_in_study(ctx, study_idx=study_idx, tube=retired_tube)
    await retire_biosample(ctx["pool"], biosample_idx=retired_bs, retired_by_idx=owner_idx)
    unlinked_tube = unique_matrix_tube_id()
    unlinked_bs = await _seed_tube_in_study(ctx, study_idx=study_idx, tube=unlinked_tube)
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=unlinked_bs, study_idx=study_idx, retired_by_idx=owner_idx
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                {
                    "item_id": item_id,
                    "biosample": {"matrix_tube_id": tube},
                    "primary_project": {"export_entity_id": handle},
                }
                for item_id, tube in (("r", retired_tube), ("u", unlinked_tube))
            ]
        },
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["problems"] == [
        {
            "item_id": "r",
            "message": f"no biosample has matrix_tube_id '{retired_tube}'; register it before submitting",  # noqa: E501
        },
        {
            "item_id": "u",
            "message": f"the biosample with matrix_tube_id '{unlinked_tube}' is not in the"
            f" study with export_entity_id '{handle}'",
        },
    ]


async def test_resolve_roster_by_accession(ctx):
    """Tests the case where the biosample and study are named by accession."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-acc")
    project = unique_accession("PRJNA")
    await ctx["pool"].execute(
        "UPDATE qiita.study SET bioproject_accession = $1 WHERE idx = $2", project, study_idx
    )
    accession = unique_accession("SAMN")
    biosample_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample (owner_idx, created_by_idx, biosample_accession)"
        " VALUES ($1, $1, $2) RETURNING idx",
        owner_idx,
        accession,
    )
    ctx["created"]["biosample"].append(biosample_idx)
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                {
                    "item_id": "1",
                    "biosample": {"biosample_accession": accession},
                    "primary_project": {"bioproject_accession": project},
                }
            ]
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "rows": [
            {
                "item_id": "1",
                "biosample_idx": biosample_idx,
                "primary_study_idx": study_idx,
                "secondary_study_idxs": [],
            }
        ]
    }


async def _seed_biosample_in_studies(ctx, *, study_idxs: list[int]) -> int:
    """A biosample with a tube, actively linked to each of `study_idxs`."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    biosample_idx = await _seed_biosample_with_matrix_tube_id(
        ctx, matrix_tube_id=unique_matrix_tube_id(), owner_idx=owner_idx
    )
    for study_idx in study_idxs:
        await seed_biosample_to_study_link(
            ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
        )
    return biosample_idx


async def test_resolve_roster_by_export_entity_id(ctx):
    """Tests the case where the biosample and both of its studies are named only
    by export_entity_id."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    primary_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-ee-1")
    secondary_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-ee-2")
    biosample_idx = await _seed_biosample_in_studies(ctx, study_idxs=[primary_idx, secondary_idx])
    biosample_handle = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                {
                    "item_id": "1",
                    "biosample": {"export_entity_id": biosample_handle},
                    "primary_project": {"export_entity_id": await _study_handle(ctx, primary_idx)},
                    "secondary_projects": [
                        {"export_entity_id": await _study_handle(ctx, secondary_idx)}
                    ],
                }
            ]
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "rows": [
            {
                "item_id": "1",
                "biosample_idx": biosample_idx,
                "primary_study_idx": primary_idx,
                "secondary_study_idxs": [secondary_idx],
            }
        ]
    }


async def test_resolve_roster_secondary_not_linked(ctx):
    """Tests the case where a secondary study is not among the biosample's links."""
    owner_idx = ctx["wet_session"]["principal_idx"]
    primary_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-sec-1")
    other_idx = await _seed_study(ctx, owner_idx=owner_idx, suffix="roster-sec-2")
    biosample_idx = await _seed_biosample_in_studies(ctx, study_idxs=[primary_idx])
    biosample_handle = await fetch_export_entity_id(
        ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
    )
    other_handle = await _study_handle(ctx, other_idx)

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_RESOLVE_ROSTER,
        json={
            "rows": [
                {
                    "item_id": "1",
                    "biosample": {"export_entity_id": biosample_handle},
                    "primary_project": {"export_entity_id": await _study_handle(ctx, primary_idx)},
                    "secondary_projects": [{"export_entity_id": other_handle}],
                }
            ]
        },
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["problems"] == [
        {
            "item_id": "1",
            "message": f"the biosample with export_entity_id '{biosample_handle}' is not in"
            f" the study with export_entity_id '{other_handle}'",
        }
    ]


@pytest.mark.parametrize(
    "scopes",
    [[Scope.BIOSAMPLE_READ], [Scope.STUDY_READ]],
    ids=["no-study-read", "no-biosample-read"],
)
async def test_resolve_roster_needs_both_read_scopes(make_pat_client, scopes):
    client = await make_pat_client(label="roster-scope", scopes=scopes)
    resp = await client.post(URL_BIOSAMPLE_RESOLVE_ROSTER, json=_MINIMAL_ROSTER_BODY)
    assert resp.status_code == 403, resp.text


async def test_resolve_roster_anonymous_401(ctx):
    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(URL_BIOSAMPLE_RESOLVE_ROSTER, json=_MINIMAL_ROSTER_BODY)
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# POST /api/v1/biosample/presubmit-preflight
# ---------------------------------------------------------------------------
# The route: the 200 shape, each 422 it maps, and its role and scopes.


def _presubmit_body(preflight_bytes: bytes, **fields) -> dict:
    """Return a presubmit request body carrying `preflight_bytes` base64-encoded."""
    body = {"preflight": base64.b64encode(preflight_bytes).decode(), **fields}
    return body


def _amplicon_preflight_with_one_usable_sample(
    build_amplicon_preflight, sample_name: str, cleared: tuple[str, ...]
) -> tuple[bytes, list[InputSampleIdentity], str]:
    """Return the amplicon fixture with every input sample except `sample_name`
    flagged do-not-use and that sample's `cleared` identifiers cleared, together
    with its input sample identities and its one project's bioproject
    accession."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    usable = by_sample_name(original_identities, sample_name)
    preflight_bytes = edit_preflight(
        original, keep={usable.input_sample_idx}, clear={usable.input_sample_idx: cleared}
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()
    bioproject = project_identity.identifiers.bioproject_accession
    return preflight_bytes, input_sample_identities, bioproject


async def test_presubmit_preflight_route_creates_control(ctx, build_amplicon_preflight):
    """Tests the case where the only usable input sample is a control with no
    identifier: the route answers 200 with the preflight carrying the new
    biosample's export id, and a warning for each do-not-use input sample."""
    preflight_bytes, input_sample_identities, bioproject = (
        _amplicon_preflight_with_one_usable_sample(
            build_amplicon_preflight,
            AMPLICON_CONTROL_SAMPLE,
            ("biosample_accession", "matrix_tube_id"),
        )
    )
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(preflight_bytes)
    )

    # Hand the sweep whatever biosample the route linked to the study, before asserting
    rows = await ctx["pool"].fetch(
        "SELECT biosample_idx FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    created_idxs = [row["biosample_idx"] for row in rows]
    ctx["created"]["biosample"].extend(created_idxs)
    assert resp.status_code == 200, resp.text
    (biosample_idx,) = created_idxs
    export_id = await ctx["pool"].fetchval(
        "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
        biosample_idx,
    )

    # The control comes back named only by the new biosample's export id
    body = resp.json()
    returned_identities, _ = read_preflight(base64.b64decode(body["presubmitted_preflight"]))
    returned_control = by_sample_name(returned_identities, AMPLICON_CONTROL_SAMPLE)
    expected = (
        {
            "presubmitted_preflight": body["presubmitted_preflight"],
            "warnings": [
                warning.model_dump(mode="json")
                for warning in do_not_use_warnings(input_sample_identities)
            ],
        },
        InputSampleIdentifiers(None, None, export_id, None),
    )
    assert (body, returned_control.biosample) == expected


async def test_presubmitted_control_retired_before_its_sequenced_sample_409(
    ctx, build_amplicon_preflight
):
    """Tests the case where a control that presubmit created is retired before its
    sequenced sample is created: the create answers 409 naming the biosample, and
    succeeds once the biosample is un-retired."""
    preflight_bytes, _, bioproject = _amplicon_preflight_with_one_usable_sample(
        build_amplicon_preflight,
        AMPLICON_CONTROL_SAMPLE,
        ("biosample_accession", "matrix_tube_id"),
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=wet_idx, suffix="presubmit-retired", bioproject_accession=bioproject
    )
    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(preflight_bytes)
    )
    rows = await ctx["pool"].fetch(
        "SELECT biosample_idx FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    ctx["created"]["biosample"].extend(row["biosample_idx"] for row in rows)
    assert resp.status_code == 200, resp.text
    (control_idx,) = [row["biosample_idx"] for row in rows]

    run_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, $2::qiita.platform, $3) RETURNING idx",
        unique_instrument_id("presubmit-retired"),
        Platform.ILLUMINA,
        wet_idx,
    )
    pool_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        wet_idx,
    )
    url = URL_SEQUENCED_SAMPLE_FROM_RUN.format(
        sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
    )
    sample_body = {
        "biosample_idx": control_idx,
        "prep_protocol_idx": await ctx["pool"].fetchval(
            "SELECT idx FROM qiita.prep_protocol WHERE name = 'short_read_metagenomics'"
        ),
        "owner_idx": wet_idx,
        "sequenced_pool_item_id": "control-well",
        "primary_study_idx": study_idx,
    }
    retired_url = URL_ADMIN_BIOSAMPLE_RETIRED.format(biosample_idx=control_idx)
    prep_sample_idxs: list[int] = []

    async def _create_sequenced_sample():
        resp = await ctx["wet"].post(url, json=sample_body)
        if resp.status_code == 201:
            prep_sample_idxs.append(resp.json()["prep_sample_idx"])
        return resp

    try:
        retire = await ctx["admin"].patch(
            retired_url, json={"retired": True, "reason": "control dropped from the plate"}
        )
        assert retire.status_code == 204, retire.text
        refused = await _create_sequenced_sample()
        assert (refused.status_code, refused.json()["detail"]) == (
            409,
            f"biosample {control_idx} is retired",
        )

        unretire = await ctx["admin"].patch(retired_url, json={"retired": False})
        assert unretire.status_code == 204, unretire.text
        created = await _create_sequenced_sample()
        assert created.status_code == 201, created.text
    finally:
        await teardown_entity_graph(
            ctx["pool"], study_idxs=[], biosample_idxs=[], prep_sample_idxs=prep_sample_idxs
        )
        await ctx["pool"].execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
        await ctx["pool"].execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


async def test_presubmit_preflight_route_problems_422(ctx, build_amplicon_preflight):
    """Tests the case where a standard input sample's accession names nothing:
    the route answers 422 with an AllOrNothingFailure naming the problem."""
    preflight_bytes, input_sample_identities, bioproject = (
        _amplicon_preflight_with_one_usable_sample(
            build_amplicon_preflight, AMPLICON_STANDARD_SAMPLE, ("matrix_tube_id",)
        )
    )
    await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )
    standard = by_sample_name(input_sample_identities, AMPLICON_STANDARD_SAMPLE)

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(preflight_bytes)
    )

    accession = standard.biosample.biosample_accession
    expected = (
        422,
        {
            "detail": {
                "message": f"1 of {len(input_sample_identities) + 1} items have problems",
                "problems": [
                    {
                        "item_id": standard.locator,
                        "message": f"sample_name {standard.sample_name!r}: no biosample has"
                        f" biosample_accession {accession!r}",
                    }
                ],
            }
        },
    )
    assert (resp.status_code, resp.json()) == expected


async def test_presubmit_preflight_route_tube_taken_after_lookup_409(
    ctx, build_amplicon_preflight, monkeypatch
):
    """Tests the case where another biosample takes a control's tube id after
    presubmit looked the tube up and found nothing: the route answers 409
    naming the tube conflict, with nothing written."""
    preflight_bytes, input_sample_identities, bioproject = (
        _amplicon_preflight_with_one_usable_sample(
            build_amplicon_preflight, AMPLICON_CONTROL_SAMPLE, ("biosample_accession",)
        )
    )
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )
    control = by_sample_name(input_sample_identities, AMPLICON_CONTROL_SAMPLE)
    tube = normalize_matrix_tube_id(control.biosample.matrix_tube_id)

    # Hide the tube from presubmit's lookup, then give it to another biosample
    original_fetch = preflight_presubmit.fetch_presubmit_facts

    async def _fetch_missing_tube(*args, **kwargs):
        facts = await original_fetch(*args, **kwargs)
        hidden = replace(facts, biosample_by_key={**facts.biosample_by_key, MATRIX_TUBE_ID_KEY: {}})
        return hidden

    monkeypatch.setattr(preflight_presubmit, "fetch_presubmit_facts", _fetch_missing_tube)
    seed_resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="TUBE-TAKEN",
        matrix_tube_id=tube,
    )
    assert seed_resp.status_code == 201, seed_resp.text

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(preflight_bytes)
    )

    linked_count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    expected = (409, {"detail": "matrix_tube_id already in use"}, 1)
    assert (resp.status_code, resp.json(), linked_count) == expected


async def test_presubmit_preflight_route_concurrent_same_file_one_control(
    ctx, build_amplicon_preflight
):
    """Tests the case where two presubmits of the same bytes, whose control has no
    identifier, run at once: the later one either reuses the earlier one's
    biosample or answers 409, and the project's study ends up with one biosample
    for the control."""
    preflight_bytes, _, bioproject = _amplicon_preflight_with_one_usable_sample(
        build_amplicon_preflight,
        AMPLICON_CONTROL_SAMPLE,
        ("biosample_accession", "matrix_tube_id"),
    )
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )
    body = _presubmit_body(preflight_bytes)

    responses = await asyncio.gather(
        ctx["wet"].post(URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=body),
        ctx["wet"].post(URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=body),
    )

    # Hand the sweep whatever biosample the routes linked to the study, before asserting
    rows = await ctx["pool"].fetch(
        "SELECT biosample_idx FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    created_idxs = [row["biosample_idx"] for row in rows]
    ctx["created"]["biosample"].extend(created_idxs)
    statuses = sorted(resp.status_code for resp in responses)
    statuses_allowed = statuses in ([200, 200], [200, 409])
    assert (statuses_allowed, len(created_idxs)) == (True, 1), statuses


async def test_presubmit_preflight_route_control_created_after_lookup_409(
    ctx, build_amplicon_preflight, monkeypatch
):
    """Tests the case where another presubmit of the same bytes has created the
    control's biosample but this one's lookup did not see it: creating the
    biosample again conflicts, so the route answers 409 saying to send the file
    again, with nothing written."""
    preflight_bytes, _, bioproject = _amplicon_preflight_with_one_usable_sample(
        build_amplicon_preflight,
        AMPLICON_CONTROL_SAMPLE,
        ("biosample_accession", "matrix_tube_id"),
    )
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )
    body = _presubmit_body(preflight_bytes)
    first = await ctx["wet"].post(URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=body)
    assert first.status_code == 200, first.text

    # Hide the earlier presubmit's biosample from this one's lookup
    original_fetch = preflight_presubmit.fetch_presubmit_facts

    async def _fetch_missing_earlier_control(*args, **kwargs):
        facts = await original_fetch(*args, **kwargs)
        hidden = replace(facts, previously_created_controls={})
        return hidden

    monkeypatch.setattr(
        preflight_presubmit, "fetch_presubmit_facts", _fetch_missing_earlier_control
    )
    resp = await ctx["wet"].post(URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=body)

    # Hand the sweep the earlier presubmit's biosample, before asserting
    rows = await ctx["pool"].fetch(
        "SELECT biosample_idx FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    created_idxs = [row["biosample_idx"] for row in rows]
    ctx["created"]["biosample"].extend(created_idxs)
    expected_detail = (
        "another presubmit of this file created one of its controls first;"
        " nothing was written, so send the file again"
    )
    expected = (409, {"detail": expected_detail}, 1)
    assert (resp.status_code, resp.json(), len(created_idxs)) == expected


async def test_presubmit_preflight_route_owner_field_not_unique_409(ctx, build_amplicon_preflight):
    """Tests the case where the project's study already has a field named like the
    one presubmit stores a created control's owner biosample id in, and that field
    is not unique in the study: the route answers 409 naming the field without the
    request-field wording, since the caller never named it, and creates nothing."""
    preflight_bytes, _, bioproject = _amplicon_preflight_with_one_usable_sample(
        build_amplicon_preflight,
        AMPLICON_CONTROL_SAMPLE,
        ("biosample_accession", "matrix_tube_id"),
    )
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=preflight_presubmit.CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(preflight_bytes)
    )

    linked_count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    owner_field = preflight_presubmit.CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD
    expected_detail = (
        f"owner biosample id field name {owner_field!r} does not declare its values"
        " unique within this study"
    )
    expected = (409, {"detail": expected_detail}, 0)
    assert (resp.status_code, resp.json(), linked_count) == expected


async def test_presubmit_preflight_route_malformed_422(ctx):
    """Tests the case where the uploaded bytes are not a SQLite database: the
    route answers 422 saying the file is not a readable preflight."""
    with pytest.raises(ValueError) as reading_error:
        load_db_bytes(b"not a preflight")

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(b"not a preflight")
    )

    expected = (
        422,
        {"detail": f"the uploaded file is not a readable preflight: {reading_error.value}"},
    )
    assert (resp.status_code, resp.json()) == expected


async def test_presubmit_preflight_route_preflight_over_limit_422(ctx):
    """Tests the case where the preflight is RUN_PREFLIGHT_MAX_BYTES, then one
    byte more: the first gets past the body's validation to the preflight read
    (not a SQLite database here), the second is refused by the body's size limit."""
    at_cap = b"\x01" * RUN_PREFLIGHT_MAX_BYTES

    ok = await ctx["wet"].post(URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(at_cap))
    over = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(at_cap + b"\x01")
    )

    actual = (
        ok.status_code,
        ok.json()["detail"].startswith("the uploaded file is not a readable preflight"),
        over.status_code,
        [(e["loc"], e["type"]) for e in over.json()["detail"]],
    )
    assert actual == (422, True, 422, [(["body", "preflight"], "too_long")])


async def test_presubmit_preflight_route_legacy_field_missing_422(ctx, build_amplicon_preflight):
    """Tests the case where the legacy sample_name lookup is on and the study has
    no sample_name field: the route answers 422 naming the study by its
    bioproject accession."""
    preflight_bytes, _, bioproject = _amplicon_preflight_with_one_usable_sample(
        build_amplicon_preflight,
        AMPLICON_STANDARD_SAMPLE,
        ("biosample_accession", "matrix_tube_id"),
    )
    await _seed_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        suffix="presubmit",
        bioproject_accession=bioproject,
    )

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
        json=_presubmit_body(preflight_bytes, check_legacy_sample_name=True),
    )

    expected = (
        422,
        {
            "detail": f"the study with bioproject_accession {bioproject!r} has no biosample"
            " field 'sample_name', so the legacy sample_name lookup cannot run there"
        },
    )
    assert (resp.status_code, resp.json()) == expected


async def test_presubmit_preflight_route_regular_user_403(ctx):
    """Tests the case where the caller is below wet_lab_admin: the route
    answers 403."""
    resp = await ctx["user"].post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(b"not a preflight")
    )
    assert resp.status_code == 403, resp.text


async def test_presubmit_preflight_route_incomplete_profile_422(ctx):
    """Tests the case where the caller is a wet_lab_admin whose profile is
    incomplete: the route answers 422 profile_incomplete before reading the
    preflight, since it would make the caller the owner of every control it
    creates."""
    # The app is built at import time, so it is imported after the test setup
    from qiita_control_plane.auth.token import mint_api_token  # noqa: PLC0415
    from qiita_control_plane.main import app  # noqa: PLC0415

    # Seed a wet_lab_admin with an incomplete profile and a token holding every scope
    suffix = secrets.token_hex(4)
    caller_idx = await seed_user_principal(
        ctx["pool"],
        prefix=_SEED_PREFIX,
        suffix=f"presubmit-incomplete-{suffix}",
        profile_complete=False,
        system_role=SystemRole.WET_LAB_ADMIN,
    )
    ctx["created"]["user_principals"].append(caller_idx)
    plaintext, _ = await mint_api_token(
        ctx["pool"],
        principal_idx=caller_idx,
        label=f"presubmit-incomplete-{suffix}",
        scopes=[Scope.BIOSAMPLE_WRITE, Scope.STUDY_READ, Scope.STUDY_WRITE],
        origin=TokenOrigin.CLI,
    )

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as caller:
        resp = await caller.post(
            URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(b"not a preflight")
        )

    expected = (422, {"detail": {"detail": "profile incomplete", "reason": "profile_incomplete"}})
    assert (resp.status_code, resp.json()) == expected


@pytest.mark.parametrize(
    "missing_scope", [Scope.BIOSAMPLE_WRITE, Scope.STUDY_READ, Scope.STUDY_WRITE]
)
async def test_presubmit_preflight_route_needs_each_scope(make_pat_client, missing_scope):
    """Tests the case where the caller's token lacks one of the route's scopes:
    the route answers 403 naming it."""
    scopes = [
        scope
        for scope in (Scope.BIOSAMPLE_WRITE, Scope.STUDY_READ, Scope.STUDY_WRITE)
        if scope != missing_scope
    ]
    client = await make_pat_client(label="presubmit-scope", scopes=scopes)

    resp = await client.post(
        URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT, json=_presubmit_body(b"not a preflight")
    )

    assert (resp.status_code, str(missing_scope) in resp.json()["detail"]) == (403, True)


# ===========================================================================
# POST /api/v1/study/{study_idx}/biosample-field — create study-local field
# ===========================================================================


async def _post_biosample_field(client, ctx, study_idx: int, **body):
    """POST the create-field route and, on 201, track the created row."""
    return await post_study_field(
        surface=BIOSAMPLE_FIELD_SURFACE,
        client=client,
        study_idx=study_idx,
        **body,
    )


async def test_create_biosample_field_admin_local(ctx):
    """Tests the case where an ADMIN-grant user creates a purely-local field:
    the 201 body is the created resource.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="cf-adm"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    display_name = unique_field_name("Local")

    resp = await _post_biosample_field(
        ctx["user"], ctx, study_idx, display_name=display_name, data_type=FieldDataType.NUMERIC
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    expected = {
        "biosample_study_field_idx": body["biosample_study_field_idx"],
        "study_idx": study_idx,
        "biosample_global_field_idx": None,
        "display_name": display_name,
        "description": None,
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "unique_in_study": False,
        "created_by_idx": ctx["user_session"]["principal_idx"],
        "created_at": body["created_at"],
        "updated_at": body["updated_at"],
    }
    assert body == expected


async def test_create_biosample_field_admin_linked_inherits(ctx):
    """Tests the case where an ADMIN-tier user links a field to a global field:
    the response resolves the inherited data_type from the global row.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="cf-link"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    suffix = secrets.token_hex(4)
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"cf_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.NUMERIC,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    display_name = unique_field_name("Linked")

    resp = await _post_biosample_field(
        ctx["user"],
        ctx,
        study_idx,
        display_name=display_name,
        biosample_global_field_idx=global_idx,
        description="linked",
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    expected = {
        "biosample_study_field_idx": body["biosample_study_field_idx"],
        "study_idx": study_idx,
        "biosample_global_field_idx": global_idx,
        "display_name": display_name,
        "description": "linked",
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "unique_in_study": False,
        "created_by_idx": ctx["user_session"]["principal_idx"],
        "created_at": body["created_at"],
        "updated_at": body["updated_at"],
    }
    assert body == expected


@pytest.mark.parametrize("case", STUDY_FIELD_CREATE_AUTHZ_CASES)
async def test_create_biosample_field_authz(ctx, case, no_biosample_write_client):
    """Tests the case where each row of the shared access matrix calls the
    create-field route: owner, admin and member grants, and wet_lab_admin
    bypass are admitted; no access, a viewer grant, and a missing scope are
    refused; a nonexistent study is 404 even for a role-bypass caller.
    """
    await assert_study_field_create_authz(
        ctx,
        case=case,
        surface=BIOSAMPLE_FIELD_SURFACE,
        no_scope_client=no_biosample_write_client,
    )


@pytest.mark.parametrize("case", STUDY_FIELD_CREATE_CONFLICT_CASES)
async def test_create_biosample_field_conflict(ctx, case):
    """Tests the case where each row of the shared conflict matrix calls the
    create-field route: a name already on the study is a 409, rebinding that
    name to a different global field is a 409, and a global-field link naming
    no row is a 422.
    """
    await assert_study_field_create_conflict(ctx, case=case, surface=BIOSAMPLE_FIELD_SURFACE)


async def test_create_biosample_field_terminology_coupling_422(ctx):
    """Tests the case where data_type=terminology without terminology_idx fails
    the Pydantic coupling validator (422) before any DB work.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="cf-term"
    )
    resp = await ctx["user"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": unique_field_name("X"), "data_type": FieldDataType.TERMINOLOGY},
    )
    assert resp.status_code == 422


async def test_create_biosample_field_linked_with_data_type_422(ctx):
    """Tests the case where linked mode plus an inherited attribute (data_type)
    fails the Pydantic mode-coupling validator (422).
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="cf-linkbad"
    )
    resp = await ctx["user"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={
            "display_name": unique_field_name("X"),
            "biosample_global_field_idx": 1,
            "data_type": FieldDataType.TEXT,
        },
    )
    assert resp.status_code == 422


# ===========================================================================
# POST /api/v1/study/{study_idx}/biosample/{biosample_idx}/link
# ===========================================================================


async def _post_study_link(client, study_idx: int, biosample_idx: int):
    url = URL_BIOSAMPLE_STUDY_LINK.format(study_idx=study_idx, biosample_idx=biosample_idx)
    resp = await client.post(url)
    return resp


async def _seed_biosample_owned_by(ctx, owner_key: str) -> int:
    """Seed a biosample owned by ctx[f'{owner_key}_session'] and track it."""
    owner_idx = ctx[f"{owner_key}_session"]["principal_idx"]
    biosample_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(biosample_idx)
    return biosample_idx


async def _fetch_link_row(pool, *, biosample_idx: int, study_idx: int) -> dict | None:
    row = await pool.fetchrow(
        "SELECT * FROM qiita.biosample_to_study WHERE biosample_idx = $1 AND study_idx = $2",
        biosample_idx,
        study_idx,
    )
    link_row = None if row is None else dict(row)
    return link_row


def _expected_active_link_row(
    actual: dict | None, *, biosample_idx: int, study_idx: int, created_by_idx: int
) -> dict:
    """Build the row that a freshly created link should be, copying the
    table-defaulted created_at from `actual`."""
    return {
        "biosample_idx": biosample_idx,
        "study_idx": study_idx,
        "created_by_idx": created_by_idx,
        "created_at": None if actual is None else actual["created_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
    }


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ_CASES)
async def test_create_biosample_study_link_authz(ctx, no_biosample_write_client, case):
    """Tests the case where each study-side access shape calls the link create on a
    biosample the regular user owns: the ADMIN minimum, the wet_lab_admin bypass,
    the scope check, the unauthenticated refusal, and the missing-study 404.
    """

    async def _seed(ctx, _study_idx):
        return await _seed_biosample_owned_by(ctx, "user")

    await assert_study_scoped_sample_admin_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_write_client,
        seed_sample=_seed,
        send=_post_study_link,
        success_status=201,
        required_scope="biosample:write",
    )


async def test_create_biosample_study_link(ctx):
    """Tests the case where the biosample's owner, already linked elsewhere, links
    it into a study they own: 201 with the new row, which the table now holds.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    other_study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-other")
    target_study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-target")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=biosample_idx,
        study_idx=other_study_idx,
        created_by_idx=user_idx,
    )

    resp = await _post_study_link(ctx["user"], target_study_idx, biosample_idx)

    assert resp.status_code == 201, resp.text
    link_row = await _fetch_link_row(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=target_study_idx
    )
    expected_row = _expected_active_link_row(
        link_row, biosample_idx=biosample_idx, study_idx=target_study_idx, created_by_idx=user_idx
    )
    assert link_row == expected_row
    expected_response = BiosampleStudyLinkResponse(
        biosample_idx=biosample_idx,
        study_idx=target_study_idx,
        created_by_idx=user_idx,
        created_at=expected_row["created_at"],
    )
    assert BiosampleStudyLinkResponse.model_validate(resp.json()) == expected_response


@pytest.mark.parametrize(
    ("caller_key", "study_owner_key", "biosample_owner_key", "expected_status"),
    [
        pytest.param("admin", "user", "user", 201, id="system_admin_owns_neither"),
        pytest.param("wet", "user", "user", 201, id="wet_lab_admin_owns_neither"),
        pytest.param("user", "user", "wet", 403, id="study_owner_not_biosample_owner"),
    ],
)
async def test_create_biosample_study_link_biosample_owner_rule(
    ctx, caller_key, study_owner_key, biosample_owner_key, expected_status
):
    """Tests the case where the caller passes the study gate but may or may not own
    the live biosample: only its owner or a wet_lab_admin+ links it, and a refused
    caller gets a 403 naming the biosample and no link row.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx[f"{study_owner_key}_session"]["principal_idx"], suffix="link-owner"
    )
    biosample_idx = await _seed_biosample_owned_by(ctx, biosample_owner_key)

    resp = await _post_study_link(ctx[caller_key], study_idx, biosample_idx)

    assert resp.status_code == expected_status, resp.text
    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    if expected_status == 403:
        assert resp.json() == {"detail": resource_not_owned_detail("biosample", biosample_idx)}
        assert link_row is None
    else:
        expected_row = _expected_active_link_row(
            link_row,
            biosample_idx=biosample_idx,
            study_idx=study_idx,
            created_by_idx=ctx[f"{caller_key}_session"]["principal_idx"],
        )
        assert link_row == expected_row


# The biosample-state refusals hold for the role-bypass callers, who skip the
# ownership lookup, as well as for the biosample's owner, who passes it.
_BIOSAMPLE_STATE_CALLERS = pytest.mark.parametrize("caller_key", ["user", "wet", "admin"])


@_BIOSAMPLE_STATE_CALLERS
async def test_create_biosample_study_link_nonexistent_biosample(ctx, caller_key):
    """Tests the case where the biosample idx names no row: 404, the answer that a
    caller who does not own a retired biosample also gets.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="link-missing"
    )
    missing_idx = await ctx["pool"].fetchval(
        "SELECT COALESCE(MAX(idx), 0) + 100000 FROM qiita.biosample"
    )

    resp = await _post_study_link(ctx[caller_key], study_idx, missing_idx)

    assert resp.status_code == 404, resp.text
    assert resp.json() == {
        "detail": resource_not_found_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, missing_idx)
    }


@_BIOSAMPLE_STATE_CALLERS
async def test_create_biosample_study_link_retired_biosample(ctx, caller_key):
    """Tests the case where a caller tries to link a retired biosample: 409 and
    no link row.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-retired-bs")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await retire_biosample(ctx["pool"], biosample_idx=biosample_idx, retired_by_idx=user_idx)

    resp = await _post_study_link(ctx[caller_key], study_idx, biosample_idx)

    assert resp.status_code == 409, resp.text
    assert resp.json() == {"detail": f"biosample {biosample_idx} is retired"}
    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    assert link_row is None


async def test_create_biosample_study_link_waits_for_concurrent_owner_change(ctx):
    """Tests the case where a transaction that moves the biosample to another owner
    is still open when the owner's link request arrives: the request waits on the
    row lock, then sees the committed owner and answers the not-owner 403.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-race")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")

    task, committed = None, False
    async with ctx["pool"].acquire() as other:
        tr = other.transaction()
        await tr.start()
        try:
            await other.execute(
                "UPDATE qiita.biosample SET owner_idx = $2 WHERE idx = $1",
                biosample_idx,
                ctx["wet_session"]["principal_idx"],
            )
            task = asyncio.create_task(_post_study_link(ctx["user"], study_idx, biosample_idx))
            await asyncio.wait_for(until_blocked_by(ctx["pool"], other, task), _REQUEST_TIMEOUT_S)
            assert not task.done()
            await tr.commit()
            committed = True
            resp = await _finish(task)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await tr.rollback()

    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    assert (resp.status_code, resp.json(), link_row) == (
        403,
        {"detail": resource_not_owned_detail("biosample", biosample_idx)},
        None,
    )


async def test_create_biosample_study_link_not_blocked_by_open_fk_insert(ctx):
    """Tests the case where another transaction has an uncommitted link of the same
    biosample into a different study: the request does not wait on it, and answers
    201 while that transaction is still open.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    other_study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-open-other")
    target_study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-open-target")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")

    task = None
    async with ctx["pool"].acquire() as other:
        tr = other.transaction()
        await tr.start()
        try:
            await seed_biosample_to_study_link(
                other,
                biosample_idx=biosample_idx,
                study_idx=other_study_idx,
                created_by_idx=user_idx,
            )
            task = asyncio.create_task(
                _post_study_link(ctx["user"], target_study_idx, biosample_idx)
            )
            resp = await _finish(task)
        finally:
            await cancel_unfinished(task)
            await tr.rollback()

    assert resp.status_code == 201, resp.text
    link_row = await _fetch_link_row(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=target_study_idx
    )
    expected_row = _expected_active_link_row(
        link_row, biosample_idx=biosample_idx, study_idx=target_study_idx, created_by_idx=user_idx
    )
    assert link_row == expected_row


async def test_create_biosample_study_link_unowned_retired_biosample(ctx):
    """Tests the case where a caller who passes the study gate but does not own
    the biosample tries to link it, and it is retired: the missing-biosample 404,
    so the answer does not reveal that it exists, and no link row.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-unowned-retired")
    biosample_idx = await _seed_biosample_owned_by(ctx, "wet")
    await retire_biosample(
        ctx["pool"],
        biosample_idx=biosample_idx,
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_study_link(ctx["user"], study_idx, biosample_idx)

    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    outcome = (resp.status_code, resp.json(), link_row)
    assert outcome == (
        404,
        {"detail": resource_not_found_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx)},
        None,
    )


async def test_create_biosample_study_link_already_linked_active(ctx):
    """Tests the case where an active link for the pair already exists: 200 with
    that link, whose creator is the one who first linked it, and the row is left
    as it was.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-dup-active")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=wet_idx
    )
    row_before = await _fetch_link_row(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx
    )

    resp = await _post_study_link(ctx["user"], study_idx, biosample_idx)

    assert resp.status_code == 200, resp.text
    expected_response = BiosampleStudyLinkResponse(
        biosample_idx=biosample_idx,
        study_idx=study_idx,
        created_by_idx=wet_idx,
        created_at=row_before["created_at"],
    )
    row_after = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    outcome = (BiosampleStudyLinkResponse.model_validate(resp.json()), row_after)
    assert outcome == (expected_response, row_before)


async def test_create_biosample_study_link_already_linked_retired(ctx):
    """Tests the case where the pair's link exists and is retired: 409 naming
    the retired link, and the row is left as it was.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="link-dup-retired")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=user_idx
    )
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, retired_by_idx=user_idx
    )
    row_before = await _fetch_link_row(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx
    )

    resp = await _post_study_link(ctx["user"], study_idx, biosample_idx)

    expected_detail = f"biosample {biosample_idx} has a retired link to study {study_idx}"
    row_after = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    outcome = (resp.status_code, resp.json(), row_after)
    assert outcome == (409, {"detail": expected_detail}, row_before)


# ===========================================================================
# POST /api/v1/study/{study_idx}/biosample/bulk-link
# ===========================================================================

# The kinds of identifier that a bulk link accepts.
_BULK_LINK_KEYS = [
    EXPORT_ENTITY_ID,
    IDX_KEY,
    "biosample_accession",
    "ena_sample_accession",
    "matrix_tube_id",
]


async def _post_bulk_link(client, study_idx: int, key: str, values: list[str]):
    url = URL_BIOSAMPLE_BULK_LINK_BY_STUDY.format(study_idx=study_idx)
    resp = await client.post(url, json={"key": key, "values": values})
    return resp


@pytest.mark.parametrize("key", _BULK_LINK_KEYS)
async def test_link_biosamples_bulk(ctx, key):
    """Tests the case where the wet lab admin links a biosample named by each
    identifier kind: 201 listing the value as linked, and the table holds a new
    link created by the caller.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix=f"bulk-link-{key}"
    )
    value, _unknown, biosample_idx = await _seed_biosample_named_by_kind(
        ctx, key=key, study_idx=study_idx, display_name=None
    )

    resp = await _post_bulk_link(ctx["wet"], study_idx, key, [value])

    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    expected_row = _expected_active_link_row(
        link_row, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=wet_idx
    )
    outcome = (resp.status_code, resp.json(), link_row)
    assert outcome == (201, {"linked": [value], "already_linked": []}, expected_row)


async def test_link_biosamples_bulk_already_linked(ctx):
    """Tests the case where one biosample is new to the study and another is
    already actively linked: 201 listing each under its outcome in request order,
    and the existing link is left as it was.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-mixed")
    existing_idx = await _seed_biosample_owned_by(ctx, "user")
    new_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=existing_idx, study_idx=study_idx, created_by_idx=user_idx
    )
    existing_before = await _fetch_link_row(
        ctx["pool"], biosample_idx=existing_idx, study_idx=study_idx
    )

    resp = await _post_bulk_link(ctx["user"], study_idx, IDX_KEY, [str(existing_idx), str(new_idx)])

    existing_after = await _fetch_link_row(
        ctx["pool"], biosample_idx=existing_idx, study_idx=study_idx
    )
    new_row = await _fetch_link_row(ctx["pool"], biosample_idx=new_idx, study_idx=study_idx)
    expected_new_row = _expected_active_link_row(
        new_row, biosample_idx=new_idx, study_idx=study_idx, created_by_idx=user_idx
    )
    expected_body = {"linked": [str(new_idx)], "already_linked": [str(existing_idx)]}
    outcome = (resp.status_code, resp.json(), existing_after, new_row)
    assert outcome == (201, expected_body, existing_before, expected_new_row)


async def test_link_biosamples_bulk_all_already_linked(ctx):
    """Tests the case where every biosample is already actively linked: 200, since
    the request created nothing, listing every value as already linked.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-all-linked")
    biosample_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=user_idx
    )

    resp = await _post_bulk_link(ctx["user"], study_idx, IDX_KEY, [str(biosample_idx)])

    expected_body = {"linked": [], "already_linked": [str(biosample_idx)]}
    assert (resp.status_code, resp.json()) == (200, expected_body)


async def test_link_biosamples_bulk_refuses_every_problem(ctx):
    """Tests the case where one request names, besides one biosample that the
    caller may link, an idx with no biosample, a live biosample that the caller
    does not own, a retired one that the caller does not own, a retired one that
    the caller owns, and one whose link to the study is retired: one 422 lists
    every problem in request order, each naming the value sent, and nothing is
    linked.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-refused")
    linkable_idx = await _seed_biosample_owned_by(ctx, "user")
    unowned_idx = await _seed_biosample_owned_by(ctx, "wet")
    unowned_retired_idx = await _seed_biosample_owned_by(ctx, "wet")
    await retire_biosample(ctx["pool"], biosample_idx=unowned_retired_idx, retired_by_idx=wet_idx)
    owned_retired_idx = await _seed_biosample_owned_by(ctx, "user")
    await retire_biosample(ctx["pool"], biosample_idx=owned_retired_idx, retired_by_idx=user_idx)
    retired_link_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=retired_link_idx, study_idx=study_idx, created_by_idx=user_idx
    )
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=retired_link_idx, study_idx=study_idx, retired_by_idx=user_idx
    )
    values = [
        str(linkable_idx),
        _ABSENT_BIOSAMPLE_IDX,
        str(unowned_idx),
        str(unowned_retired_idx),
        str(owned_retired_idx),
        str(retired_link_idx),
    ]

    resp = await _post_bulk_link(ctx["user"], study_idx, IDX_KEY, values)

    expected_problems = [
        (_ABSENT_BIOSAMPLE_IDX, f"there is no biosample with idx '{_ABSENT_BIOSAMPLE_IDX}'"),
        (str(unowned_idx), f"caller does not own the biosample with idx '{unowned_idx}'"),
        (str(unowned_retired_idx), f"there is no biosample with idx '{unowned_retired_idx}'"),
        (str(owned_retired_idx), f"the biosample with idx '{owned_retired_idx}' is retired"),
        (
            str(retired_link_idx),
            f"the biosample with idx '{retired_link_idx}' has a retired link to study {study_idx}",
        ),
    ]
    expected_detail = {
        "message": "5 of 6 values could not be linked",
        "problems": [
            {"item_id": item_id, "message": message} for item_id, message in expected_problems
        ],
    }
    linkable_row = await _fetch_link_row(
        ctx["pool"], biosample_idx=linkable_idx, study_idx=study_idx
    )
    outcome = (resp.status_code, resp.json(), linkable_row)
    assert outcome == (422, {"detail": expected_detail}, None)


def _record_link_inserts(monkeypatch) -> list[int]:
    """Make the route's link inserts also append each entity_idx to the returned
    list, in the order they are attempted."""
    inserted_idxs: list[int] = []
    real_insert = routes_biosample.insert_entity_to_study

    async def _recording_insert(*args, **kwargs):
        inserted_idxs.append(kwargs["entity_idx"])
        return await real_insert(*args, **kwargs)

    monkeypatch.setattr(routes_biosample, "insert_entity_to_study", _recording_insert)
    return inserted_idxs


async def test_link_biosamples_bulk_refused_request_inserts_nothing(ctx, monkeypatch):
    """Tests the case where a value's biosample is not the caller's, so the request is
    refused before any link is written: no link insert is attempted, not even for
    the biosample that the caller may link, which a request naming it alone does
    insert.
    """
    inserted_idxs = _record_link_inserts(monkeypatch)
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-no-writes")
    linkable_idx = await _seed_biosample_owned_by(ctx, "user")
    unowned_idx = await _seed_biosample_owned_by(ctx, "wet")

    refused = await _post_bulk_link(
        ctx["user"], study_idx, IDX_KEY, [str(linkable_idx), str(unowned_idx)]
    )
    inserted_when_refused = list(inserted_idxs)
    accepted = await _post_bulk_link(ctx["user"], study_idx, IDX_KEY, [str(linkable_idx)])

    outcome = (refused.status_code, inserted_when_refused, accepted.status_code, inserted_idxs)
    assert outcome == (422, [], 201, [linkable_idx])


async def test_link_biosamples_bulk_refused_after_insert_rolls_back(ctx, monkeypatch):
    """Tests the case where every biosample may be linked, so the links are inserted,
    and one pair's existing link then turns out to be retired: the request is
    refused with a 422, and the link inserted for the other biosample is rolled
    back.
    """
    inserted_idxs = _record_link_inserts(monkeypatch)
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-rollback")
    linkable_idx = await _seed_biosample_owned_by(ctx, "user")
    retired_link_idx = await _seed_biosample_owned_by(ctx, "user")
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=retired_link_idx, study_idx=study_idx, created_by_idx=user_idx
    )
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=retired_link_idx, study_idx=study_idx, retired_by_idx=user_idx
    )

    resp = await _post_bulk_link(
        ctx["user"], study_idx, IDX_KEY, [str(linkable_idx), str(retired_link_idx)]
    )

    linkable_row = await _fetch_link_row(
        ctx["pool"], biosample_idx=linkable_idx, study_idx=study_idx
    )
    outcome = (resp.status_code, inserted_idxs, linkable_row)
    assert outcome == (422, [linkable_idx, retired_link_idx], None)


async def test_link_biosamples_bulk_unknown_value(ctx):
    """Tests the case where a value of a natural key names no biosample: a 422
    naming the value by its kind, as sent.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-unknown")
    _value, unknown, _biosample_idx = await _seed_biosample_named_by_kind(
        ctx, key=EXPORT_ENTITY_ID, study_idx=study_idx, display_name=None
    )

    resp = await _post_bulk_link(ctx["user"], study_idx, EXPORT_ENTITY_ID, [unknown])

    expected_detail = {
        "message": "1 of 1 values could not be linked",
        "problems": [
            {
                "item_id": unknown,
                "message": f"there is no biosample with export_entity_id {unknown!r}",
            }
        ],
    }
    assert (resp.status_code, resp.json()) == (422, {"detail": expected_detail})


async def test_link_biosamples_bulk_bypass(ctx):
    """Tests the case where the wet lab admin links biosamples that the regular
    user owns into the regular user's study: both are linked.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-bypass")
    biosample_idxs = [await _seed_biosample_owned_by(ctx, "user") for _ in range(2)]
    values = [str(biosample_idx) for biosample_idx in biosample_idxs]

    resp = await _post_bulk_link(ctx["wet"], study_idx, IDX_KEY, values)

    assert (resp.status_code, resp.json()) == (201, {"linked": values, "already_linked": []})


async def test_link_biosamples_bulk_identifier_changed_before_lock(ctx):
    """Tests the case where a transaction that changes the biosample's tube id is
    still open when a bulk link naming it by the old tube id arrives: the request
    resolves the old value, waits on the row lock, sees the changed row, and
    answers a retryable 503 without linking anything.
    """
    user_idx = ctx["user_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=user_idx, suffix="bulk-link-race")
    old_tube_id = unique_matrix_tube_id()
    biosample_idx = await _seed_biosample_with_matrix_tube_id(
        ctx, matrix_tube_id=old_tube_id, owner_idx=user_idx
    )

    task, committed = None, False
    async with ctx["pool"].acquire() as other:
        tr = other.transaction()
        await tr.start()
        try:
            await other.execute(
                "UPDATE qiita.biosample SET matrix_tube_id = $2 WHERE idx = $1",
                biosample_idx,
                unique_matrix_tube_id(),
            )
            task = asyncio.create_task(
                _post_bulk_link(ctx["user"], study_idx, "matrix_tube_id", [old_tube_id])
            )
            await asyncio.wait_for(until_blocked_by(ctx["pool"], other, task), _REQUEST_TIMEOUT_S)
            assert not task.done()
            await tr.commit()
            committed = True
            resp = await _finish(task)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await tr.rollback()

    link_row = await _fetch_link_row(ctx["pool"], biosample_idx=biosample_idx, study_idx=study_idx)
    expected_detail = "a biosample's matrix_tube_id changed while this request ran; nothing was linked — resubmit the identical request"  # noqa: E501
    outcome = (resp.status_code, resp.json(), resp.headers.get("Retry-After"), link_row)
    assert outcome == (503, {"detail": expected_detail}, "1", None)


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ_CASES)
async def test_link_biosamples_bulk_authz(ctx, no_biosample_write_client, case):
    """Tests the case where each study-side access shape calls the bulk link on a
    biosample that the regular user owns: the ADMIN minimum, the wet_lab_admin
    bypass, the scope check, the unauthenticated refusal, and the missing-study 404.
    """

    async def _seed(ctx, _study_idx):
        return await _seed_biosample_owned_by(ctx, "user")

    async def _send(client, study_idx, biosample_idx):
        return await _post_bulk_link(client, study_idx, IDX_KEY, [str(biosample_idx)])

    await assert_study_scoped_sample_admin_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_write_client,
        seed_sample=_seed,
        send=_send,
        success_status=201,
        required_scope="biosample:write",
    )


# ===========================================================================
# PATCH /api/v1/study/{study_idx}/biosample/{biosample_idx}/metadata
# ===========================================================================


async def _patch_biosample_metadata(
    client, study_idx, biosample_idx, metadata, *, global_internal_names=None
):
    """PATCH the study-scoped biosample metadata route with a metadata dict.

    global_internal_names None omits the flag from the body, exercising the
    route's own default rather than restating it.
    """
    body = {"metadata": metadata}
    if global_internal_names is not None:
        body["global_internal_names"] = global_internal_names
    return await client.patch(
        URL_BIOSAMPLE_METADATA_BY_STUDY.format(study_idx=study_idx, biosample_idx=biosample_idx),
        json=body,
    )


async def _seed_study_with_unique_field(
    ctx, *, suffix, unique_in_study=True, data_type=FieldDataType.TEXT
):
    """Seed a wet-owned study carrying one purely-local field. Returns
    (study_idx, display_name, study_field_idx).

    Only a text field may declare unique_in_study. Seeding any other data_type
    therefore means passing unique_in_study False; otherwise the create route
    refuses the field and the 201 assertion below is what fails.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix=suffix)
    display_name = unique_field_name("Uniq")
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={
            "display_name": display_name,
            "data_type": data_type,
            "unique_in_study": unique_in_study,
        },
    )
    assert created.status_code == 201, created.text
    field_idx = created.json()["biosample_study_field_idx"]
    return study_idx, display_name, field_idx


async def test_patch_biosample_metadata_duplicate_on_unique_field_409(ctx):
    """Tests the case where a second biosample is given a value another
    biosample in the study already holds through a unique_in_study field:
    the collision answers 409 rather than reaching the caller as a 500.
    """
    study_idx, display_name, _ = await _seed_study_with_unique_field(ctx, suffix="uniq-dup")
    wet_idx = ctx["wet_session"]["principal_idx"]
    first_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    second_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    first = await _patch_biosample_metadata(
        ctx["wet"], study_idx, first_idx, {display_name: "Sample 1"}
    )
    assert first.status_code == 200, first.text

    second = await _patch_biosample_metadata(
        ctx["wet"], study_idx, second_idx, {display_name: "Sample 1"}
    )

    assert second.status_code == 409, second.text
    assert "is unique within this study" in second.json()["detail"]


async def test_patch_biosample_metadata_missing_marker_on_unique_field_422(ctx):
    """Tests the case where a unique_in_study field is given a missing-value
    marker: the field cannot hold one, and the refusal is a 422.
    """
    study_idx, display_name, _ = await _seed_study_with_unique_field(ctx, suffix="uniq-miss")
    wet_idx = ctx["wet_session"]["principal_idx"]
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {display_name: "not applicable"}
    )

    assert resp.status_code == 422, resp.text
    # Assert the reason, not just the field name: an unknown-field or parse
    # rejection would also be a 422 naming this field.
    assert "cannot be given a missing-value marker" in resp.json()["detail"]


async def _seed_linked_biosample_and_global_field(ctx, *, suffix, data_type=FieldDataType.TEXT):
    """Seed a wet-owned study, a biosample linked to it, and one global field.

    Returns (study_idx, biosample_idx, global_field_idx, display_name,
    internal_name). The two names are deliberately distinct spellings, matching
    every global field the migrations seed.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix=suffix)
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    token = secrets.token_hex(4)
    display_name = f"Field {token}"
    internal_name = f"field_{token}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)
    return study_idx, bs_idx, global_idx, display_name, internal_name


async def test_patch_biosample_metadata_inserts_global_and_local(ctx):
    """Tests the case where a wet_lab_admin upserts one globally-linked value and
    one purely-local value: both are INSERTED, reported per field in input order
    with their resolved scope, stored value, and the internal_name each reads
    back under -- populated for the global field, None for the local one.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        global_name,
        global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-ins")
    local_name = f"Local {secrets.token_hex(4)}"
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=local_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {global_name: "GVAL", local_name: "LVAL"}
    )
    assert resp.status_code == 200, resp.text

    rj = resp.json()
    expected = {
        "results": {
            global_name: {
                "scope": "global",
                "outcome": "inserted",
                "value": "GVAL",
                "internal_name": global_internal,
            },
            local_name: {
                "scope": "local",
                "outcome": "inserted",
                "value": "LVAL",
                "internal_name": None,
            },
        }
    }
    assert rj == expected
    # The per-field report is keyed in the caller's input order.
    assert list(rj["results"].keys()) == [global_name, local_name]


async def test_patch_biosample_metadata_updates_existing_value(ctx):
    """Tests the case where a second write to the same field with a new value
    overwrites in place: the outcome is UPDATED and the new value is stored.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        name,
        internal_name,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-upd")
    first = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "V1"})
    assert first.status_code == 200, first.text

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "V2"})
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "results": {
            name: {
                "scope": "global",
                "outcome": "updated",
                "value": "V2",
                "internal_name": internal_name,
            }
        }
    }


async def test_patch_biosample_metadata_unchanged_on_identical_value(ctx):
    """Tests the case where a field is rewritten with its current value: the
    outcome is UNCHANGED and nothing is modified.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        name,
        internal_name,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-unch")
    first = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "SAME"})
    assert first.status_code == 200, first.text

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "SAME"})
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "results": {
            name: {
                "scope": "global",
                "outcome": "unchanged",
                "value": "SAME",
                "internal_name": internal_name,
            }
        }
    }


async def test_patch_biosample_metadata_numeric_reports_stored_form(ctx):
    """Tests the case where a NUMERIC field is rewritten with a value that is
    numerically equal to the one already stored. A differing scale carries
    measurement precision, so it overwrites; a differing notation for the same
    stored digits does not. Either way the response reports the value in the
    form it is stored with, not the text the caller sent.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        name,
        internal_name,
    ) = await _seed_linked_biosample_and_global_field(
        ctx, suffix="patch-scale", data_type=FieldDataType.NUMERIC
    )
    first = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "5"})
    assert first.status_code == 200, first.text

    scaled = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "5.0"})
    assert scaled.status_code == 200, scaled.text
    assert scaled.json() == {
        "results": {
            name: {
                "scope": "global",
                "outcome": "updated",
                "value": "5.0",
                "internal_name": internal_name,
            }
        }
    }

    exponent = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "50e-1"})
    assert exponent.status_code == 200, exponent.text
    assert exponent.json() == {
        "results": {
            name: {
                "scope": "global",
                "outcome": "unchanged",
                "value": "5.0",
                "internal_name": internal_name,
            }
        }
    }


async def test_patch_biosample_metadata_internal_name_is_the_read_key(ctx):
    """Tests the case where a caller writes a global field by display_name and
    then reads the biosample back: the reported internal_name is the key
    global_metadata carries, while the display_name the caller sent appears in
    neither metadata map. A purely-local value reports no internal_name and does
    read back under the key it was sent with.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        global_name,
        global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-roundtrip")
    local_name = f"Local {secrets.token_hex(4)}"
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=local_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    written = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {global_name: "GVAL", local_name: "LVAL"}
    )
    assert written.status_code == 200, written.text

    read = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert read.status_code == 200, read.text

    # Each result's internal_name (or the sent key, when it is None) names the
    # map entry the value came back under.
    results = written.json()["results"]
    read_body = read.json()
    assert results[global_name]["internal_name"] == global_internal
    assert read_body["global_metadata"][global_internal]["value"] == "GVAL"
    assert global_name not in read_body["global_metadata"]
    assert global_name not in read_body["local_metadata"]
    assert results[local_name]["internal_name"] is None
    assert read_body["local_metadata"][local_name]["value"] == "LVAL"


async def test_patch_biosample_metadata_alias_reports_global_internal_name(ctx):
    """Tests the case where the written key resolves through a study-local alias
    of a global field: the write lands in the global slot, so the result reports
    the alias's target global internal_name rather than the alias display_name,
    and the value reads back under that internal_name.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        global_name,
        global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-alias")
    alias_name = f"Alias {secrets.token_hex(4)}"
    created_field = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": alias_name, "biosample_global_field_idx": global_idx},
    )
    assert created_field.status_code == 201, created_field.text

    written = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {alias_name: "AVAL"})
    assert written.status_code == 200, written.text
    assert written.json() == {
        "results": {
            alias_name: {
                "scope": "global",
                "outcome": "inserted",
                "value": "AVAL",
                "internal_name": global_internal,
            }
        }
    }

    read = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert read.status_code == 200, read.text
    read_body = read.json()
    assert read_body["global_metadata"][global_internal]["value"] == "AVAL"
    assert alias_name not in read_body["local_metadata"]
    # The global field's own display_name was never written, so it is not a key
    # either -- the alias spelling and the canonical label are both absent.
    assert global_name not in read_body["global_metadata"]


async def test_patch_biosample_metadata_internal_name_keying_round_trips(ctx):
    """Tests the case where the body sets global_internal_names and keys a global
    field on its internal_name: the write resolves global, and the key the caller
    sent is the key global_metadata carries, so the sent and read keys match.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        global_name,
        global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-intname")

    written = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {global_internal: "IVAL"}, global_internal_names=True
    )
    assert written.status_code == 200, written.text
    assert written.json() == {
        "results": {
            global_internal: {
                "scope": "global",
                "outcome": "inserted",
                "value": "IVAL",
                "internal_name": global_internal,
            }
        }
    }

    read = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert read.status_code == 200, read.text
    read_body = read.json()
    assert read_body["global_metadata"][global_internal]["value"] == "IVAL"
    # The display_name was never the write key and is not a read key either.
    assert global_name not in read_body["global_metadata"]


async def test_patch_biosample_metadata_display_name_422_under_internal_name_keying(ctx):
    """Tests the case where the body sets global_internal_names but keys a global
    field on its display_name: the key matches no global internal_name and no
    study-local field, so it is rejected rather than silently resolving.
    """
    (
        study_idx,
        bs_idx,
        _global_idx,
        global_name,
        _internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-intname-wrong")

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {global_name: "x"}, global_internal_names=True
    )
    assert resp.status_code == 422, resp.text
    assert "unknown metadata fields" in resp.json()["detail"]


async def test_patch_biosample_metadata_alias_not_covered_by_internal_name_keying(ctx):
    """Tests the case where the body sets global_internal_names but the key names
    a study-local alias of a global field: the alias still resolves, writing the
    global slot, so the value reads back under the global's internal_name rather
    than the key sent. The flag narrows the mismatch, it does not remove it.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        _global_name,
        global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-intname-alias")
    alias_name = f"Alias {secrets.token_hex(4)}"
    created_field = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": alias_name, "biosample_global_field_idx": global_idx},
    )
    assert created_field.status_code == 201, created_field.text

    written = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {alias_name: "AVAL"}, global_internal_names=True
    )
    assert written.status_code == 200, written.text
    assert written.json() == {
        "results": {
            alias_name: {
                "scope": "global",
                "outcome": "inserted",
                "value": "AVAL",
                "internal_name": global_internal,
            }
        }
    }

    read = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert read.status_code == 200, read.text
    read_body = read.json()
    assert read_body["global_metadata"][global_internal]["value"] == "AVAL"
    assert alias_name not in read_body["global_metadata"]
    assert alias_name not in read_body["local_metadata"]


async def test_patch_biosample_metadata_unknown_field_422(ctx):
    """Tests the case where a metadata key resolves to no field on the study:
    the write is rejected 422 rather than creating a field.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-unk")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {"No Such Field": "x"})
    assert resp.status_code == 422, resp.text
    assert "unknown metadata fields" in resp.json()["detail"]


async def test_patch_biosample_metadata_parse_422(ctx):
    """Tests the case where a value cannot be parsed as the field's data_type:
    a non-numeric text for a NUMERIC field is a 422.
    """
    (
        study_idx,
        bs_idx,
        _global_idx,
        name,
        _internal_name,
    ) = await _seed_linked_biosample_and_global_field(
        ctx, suffix="patch-parse", data_type=FieldDataType.NUMERIC
    )
    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {name: "not-a-number"})
    assert resp.status_code == 422, resp.text
    assert "could not parse" in resp.json()["detail"]


async def test_patch_biosample_metadata_owner_id_field_422(ctx):
    """Tests the case where the metadata names the owner-biosample-id field: it
    cannot be written as ordinary metadata (422).
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-owner")
    owner_field = unique_field_name()
    post = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=wet_idx,
        owner_biosample_id_field_name=owner_field,
        owner_biosample_id_value="OWNER-1",
    )
    assert post.status_code == 201, post.text
    bs_idx = post.json()["biosample_idx"]

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {owner_field: "NEW"})
    assert resp.status_code == 422, resp.text
    assert "owner-sample-id" in resp.json()["detail"]


async def test_patch_biosample_metadata_foreign_study_409(ctx):
    """Tests the case where a global slot already carries another study's value:
    writing a different value from a second study is a cross-study slot
    collision (409), not an in-place overwrite.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_a = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-fs-a")
    study_b = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-fs-b")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_a, owner_idx=wet_idx)
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_b, created_by_idx=wet_idx
    )
    token = secrets.token_hex(4)
    global_name = f"Field {token}"
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"field_{token}",
        display_name=global_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    # Study A writes the global value first (contributing study = A).
    first = await _patch_biosample_metadata(ctx["wet"], study_a, bs_idx, {global_name: "VAL-A"})
    assert first.status_code == 200, first.text

    # Study B writing a different value to the same global slot collides.
    resp = await _patch_biosample_metadata(ctx["wet"], study_b, bs_idx, {global_name: "VAL-B"})
    assert resp.status_code == 409, resp.text


async def test_patch_biosample_metadata_empty_body_422(ctx):
    """Tests the case where the metadata dict is empty: rejected at the wire
    boundary (min_length=1).
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-empty")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {})
    assert resp.status_code == 422, resp.text


async def test_patch_biosample_metadata_nul_value_422(ctx):
    """Tests the case where a metadata value carries a NUL: refused at the wire
    boundary, where it would otherwise validate and fail at the driver on a
    byte no text column can store.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-nul")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {"ph": "a\x00b"})

    assert resp.status_code == 422, resp.text


async def test_patch_biosample_metadata_not_linked_404(ctx):
    """Tests the case where the biosample is not linked to the path study: 404,
    the same wording as a nonexistent sample.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-nolink")
    other_study = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-nolink-other")
    bs_idx = await _seed_link_to_study(ctx, study_idx=other_study, owner_idx=wet_idx)

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {"F": "x"})
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_patch_biosample_metadata_retired_link_404(ctx):
    """Tests the case where the biosample's link to the path study is retired
    while the biosample itself stays active: the metadata write is 404, so a
    retired link withdraws write access rather than only read access.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-retlink")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_idx, retired_by_idx=wet_idx
    )

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {"F": "x"})
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


@pytest.mark.parametrize("value_exists", [False, True], ids=["insert", "overwrite"])
async def test_patch_biosample_metadata_link_retired_mid_write_404(
    ctx, study_link_gate_reports_live, value_exists
):
    """Tests the case where the link is retired after the route's gate cleared
    it: the database refuses the write and the route answers the same 404 the
    gate would have, for a first value and for an overwrite alike.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    suffix = "patch-race-over" if value_exists else "patch-race-ins"
    (
        study_idx,
        bs_idx,
        global_idx,
        global_name,
        _global_internal,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix=suffix)
    if value_exists:
        seed_resp = await _patch_biosample_metadata(
            ctx["wet"], study_idx, bs_idx, {global_name: "BEFORE"}
        )
        assert seed_resp.status_code == 200, seed_resp.text
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_idx, retired_by_idx=wet_idx
    )

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {global_name: "AFTER"})
    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"] == f"biosample {bs_idx} is not linked to study {study_idx}"

    # The refused write left the slot as it was.
    stored_value = await ctx["pool"].fetchval(
        "SELECT value_text FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = $2",
        bs_idx,
        global_idx,
    )
    assert stored_value == ("BEFORE" if value_exists else None)


async def test_patch_biosample_metadata_retired_409(ctx):
    """Tests the case where the biosample is retired: its metadata cannot be
    written (409), checked after the link passes.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-ret")
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    await retire_biosample(ctx["pool"], biosample_idx=bs_idx, retired_by_idx=wet_idx)

    resp = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {"F": "x"})
    assert resp.status_code == 409, resp.text
    assert "retired" in resp.json()["detail"]


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_WRITE_AUTHZ_CASES)
async def test_patch_biosample_metadata_authz(ctx, case, no_biosample_write_patch_client):
    """Tests the case where each row of the study-scoped sample write matrix
    calls the metadata write: the MEMBER minimum, the role bypass, the scope
    check, the unauthenticated refusal, and the missing-study 404 all hold.

    The allowed rows rewrite the value the seed already wrote, so a permitted
    call answers 200 without depending on what the write does to the slot.
    """

    async def _send(client, study_idx, sample_idx):
        return await _patch_biosample_metadata(
            client, study_idx, sample_idx, {_AUTHZ_FIELD_NAME: _AUTHZ_FIELD_VALUE}
        )

    await assert_study_scoped_sample_write_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_write_patch_client,
        seed_sample=_seed_authz_sample_with_unique_value,
        send=_send,
        success_status=200,
        required_scope="biosample:write",
    )


async def test_patch_biosample_metadata_admin_tier_writes(ctx):
    """Tests the case where a regular user with ADMIN study access (not the role
    bypass) writes metadata: the value is INSERTED.
    """
    (
        study_idx,
        bs_idx,
        global_idx,
        name,
        internal_name,
    ) = await _seed_linked_biosample_and_global_field(ctx, suffix="patch-admin")
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_biosample_metadata(ctx["user"], study_idx, bs_idx, {name: "AVAL"})
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "results": {
            name: {
                "scope": "global",
                "outcome": "inserted",
                "value": "AVAL",
                "internal_name": internal_name,
            }
        }
    }


# ===========================================================================
# GET /api/v1/study/{study_idx}/biosample-field
# ===========================================================================


async def _list_biosample_fields(client, study_idx: int):
    return await client.get(BIOSAMPLE_FIELD_SURFACE.url_template.format(study_idx=study_idx))


async def test_list_biosample_fields_in_study_resolves_linked_and_local(ctx):
    """Tests the case where a study carries one globally-linked and one
    purely-local field: both come back ordered by display_name, the linked one
    with data_type, required, and terminology_idx resolved from its global row.

    The global row's three inherited columns all differ from the local field's,
    so each one discriminates whether the read resolved it or fell back to the
    study row.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="lf-mix"
    )
    # Reuse the seeded NCBI Taxonomy so the global field can be TERMINOLOGY,
    # which the local field cannot be without a terminology of its own.
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]
    suffix = secrets.token_hex(4)
    global_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"lf_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TERMINOLOGY,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
        terminology_idx=terminology_idx,
        required=True,
    )
    ctx["created"]["biosample_global_field"].append(global_idx)

    # Names chosen so the local field sorts first, proving the ORDER BY rather
    # than insertion order.
    local_name = unique_field_name("AAA-local")
    linked_name = unique_field_name("ZZZ-linked")
    local_resp = await _post_biosample_field(
        ctx["user"], ctx, study_idx, display_name=local_name, data_type=FieldDataType.TEXT
    )
    assert local_resp.status_code == 201, local_resp.text
    linked_resp = await _post_biosample_field(
        ctx["user"], ctx, study_idx, display_name=linked_name, biosample_global_field_idx=global_idx
    )
    assert linked_resp.status_code == 201, linked_resp.text

    resp = await _list_biosample_fields(ctx["user"], study_idx)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    expected = [
        {
            "biosample_study_field_idx": body[0]["biosample_study_field_idx"],
            "created_at": body[0]["created_at"],
            "updated_at": body[0]["updated_at"],
            "study_idx": study_idx,
            "biosample_global_field_idx": None,
            "display_name": local_name,
            "description": None,
            "data_type": FieldDataType.TEXT,
            "required": False,
            "terminology_idx": None,
            "tier_override": None,
            "unique_in_study": False,
            "created_by_idx": ctx["user_session"]["principal_idx"],
        },
        {
            "biosample_study_field_idx": body[1]["biosample_study_field_idx"],
            "created_at": body[1]["created_at"],
            "updated_at": body[1]["updated_at"],
            "study_idx": study_idx,
            "biosample_global_field_idx": global_idx,
            "display_name": linked_name,
            "description": None,
            "data_type": FieldDataType.TERMINOLOGY,
            "required": True,
            "terminology_idx": terminology_idx,
            "tier_override": None,
            "unique_in_study": False,
            "created_by_idx": ctx["user_session"]["principal_idx"],
        },
    ]
    assert body == expected


async def test_list_biosample_fields_in_study_no_fields_empty(ctx):
    """Tests the case where the study exists but carries no fields: the route
    returns an empty list rather than a 404."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="lf-empty"
    )

    resp = await _list_biosample_fields(ctx["user"], study_idx)
    assert resp.status_code == 200, resp.text
    assert resp.json() == []


async def test_list_biosample_fields_in_study_excludes_other_studies(ctx):
    """Tests the case where two studies each carry a field: the response is
    scoped to the path's study only."""
    owner_idx = ctx["user_session"]["principal_idx"]
    study_a = await _seed_study(ctx, owner_idx=owner_idx, suffix="lf-sa")
    study_b = await _seed_study(ctx, owner_idx=owner_idx, suffix="lf-sb")
    name_a = unique_field_name("OnlyA")
    for study_idx, name in ((study_a, name_a), (study_b, unique_field_name("OnlyB"))):
        created = await _post_biosample_field(
            ctx["user"], ctx, study_idx, display_name=name, data_type=FieldDataType.TEXT
        )
        assert created.status_code == 201, created.text

    resp = await _list_biosample_fields(ctx["user"], study_a)
    assert resp.status_code == 200, resp.text
    assert [row["display_name"] for row in resp.json()] == [name_a]


async def test_list_biosample_fields_in_study_anonymous_401(ctx):
    """Tests the case where an unauthenticated caller hits the route: the
    require_human gate rejects with 401 even for a real study."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="lf-anon"
    )

    from qiita_control_plane.main import app

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await _list_biosample_fields(anon, study_idx)
    assert resp.status_code == 401


@pytest.mark.parametrize("case", STUDY_FIELD_LIST_AUTHZ_CASES)
async def test_list_biosample_fields_in_study_authz(ctx, case, no_biosample_read_client):
    """Tests the case where each row of the shared list access matrix calls the
    route: owner, viewer/member/admin grants, and wet_lab_admin bypass are
    admitted; no access and a missing scope are refused; a nonexistent study is
    404 even for a role-bypass caller.
    """
    await assert_study_field_list_authz(
        ctx,
        case=case,
        surface=BIOSAMPLE_FIELD_SURFACE,
        no_scope_client=no_biosample_read_client,
    )


@pytest.mark.parametrize("case", STUDY_FIELD_LIST_AUTHZ_CASES)
async def test_get_biosample_field_authz(ctx, case, no_biosample_read_client):
    """Tests the case where each row of the shared list access matrix calls the
    read-one route: it sits at the same viewer floor as the list, since both
    return a field definition and no metadata value.
    """
    await assert_study_field_get_authz(
        ctx,
        case=case,
        surface=BIOSAMPLE_FIELD_SURFACE,
        no_scope_client=no_biosample_read_client,
    )


async def test_import_biosample_mints_owner_id_field_unique_in_study(ctx):
    """Tests the case where an import creates the owner-id field: it is minted
    already declaring that its values identify the study's samples.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="uniq-mint"
    )

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="Sample 1",
    )

    assert resp.status_code == 201, resp.text
    assert resp.json()["owner_id_biosample_study_field_created"] is True
    flagged = await ctx["pool"].fetchval(
        "SELECT unique_in_study FROM qiita.biosample_study_field WHERE idx = $1",
        resp.json()["owner_id_biosample_study_field_idx"],
    )
    assert flagged is True


async def test_import_biosample_rejects_owner_id_field_not_unique_in_study(ctx):
    """Tests the case where the named field already exists without the policy:
    the import is refused rather than treating a field that guarantees no
    distinctness as the owner's identifier.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="uniq-unflagged"
    )
    field_name = unique_field_name()
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": field_name, "data_type": FieldDataType.TEXT},
    )
    assert created.status_code == 201, created.text

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="Sample 1",
    )

    assert resp.status_code == 409, resp.text
    assert "does not declare its values unique within this study" in resp.json()["detail"]


async def test_import_biosample_accepts_owner_id_field_already_unique_in_study(ctx):
    """Tests the case where the named field already exists WITH the policy:
    the import proceeds, so declaring the field up front is a supported flow.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="uniq-preflagged"
    )
    field_name = unique_field_name()
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": field_name, "data_type": FieldDataType.TEXT, "unique_in_study": True},
    )
    assert created.status_code == 201, created.text

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="Sample 1",
    )

    assert resp.status_code == 201, resp.text
    assert resp.json()["owner_id_biosample_study_field_created"] is False


async def test_import_biosample_rejects_owner_id_field_not_text(ctx):
    """Tests the case where the named field stores a non-text value: the import
    is refused up front rather than sending text to a non-text field and
    failing deep in the database.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="uniq-numeric"
    )
    field_name = unique_field_name()
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=study_idx),
        json={"display_name": field_name, "data_type": FieldDataType.NUMERIC},
    )
    assert created.status_code == 201, created.text

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="Sample 1",
    )

    assert resp.status_code == 409, resp.text
    assert "does not store text" in resp.json()["detail"]


async def test_import_biosample_rejects_repeated_owner_id_in_one_study(ctx):
    """Tests the case where a second biosample claims an owner id the study
    already holds: the refusal names the value, not a generic conflict.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="uniq-repeat"
    )
    field_name = unique_field_name()
    first = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="Sample 1",
    )
    assert first.status_code == 201, first.text

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=field_name,
        owner_biosample_id_value="Sample 1",
    )

    assert resp.status_code == 409, resp.text
    assert f"already used by another biosample through {field_name!r}" in resp.json()["detail"]


async def test_import_biosample_allows_same_owner_id_in_another_study(ctx):
    """Tests the case where one owner names samples the same way in two
    studies: the policy is per-study, so the second study is unaffected by
    the first's values.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    first_study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="uniq-study-a")
    second_study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="uniq-study-b")
    field_name = unique_field_name()

    for study_idx in (first_study_idx, second_study_idx):
        resp = await _post_biosample(
            ctx["wet"],
            ctx,
            study_idx,
            owner_idx=wet_idx,
            owner_biosample_id_field_name=field_name,
            owner_biosample_id_value="Sample 1",
        )
        assert resp.status_code == 201, resp.text


# same-pattern-ok: the sibling of the study-field deadlock cases in
# test_sample_field.py, differing only in which route is driven and which call
# is made to deadlock; this repo marks route twins rather than factoring them.
async def test_patch_biosample_metadata_deadlock_503(ctx, monkeypatch):
    """Tests the case where the database aborts the metadata write to break a
    lock tie: the caller is told the condition is transient rather than
    receiving an unclassified failure.
    """
    study_idx, display_name, _ = await _seed_study_with_unique_field(ctx, suffix="md-dead")
    biosample_idx = await seed_biosample(
        ctx["pool"],
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["biosample"].append(biosample_idx)
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=biosample_idx,
        study_idx=study_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    async def _deadlock(conn, **kwargs):
        raise asyncpg.DeadlockDetectedError("deadlock detected")

    monkeypatch.setattr(route_helpers, "write_sample_metadata", _deadlock)

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, biosample_idx, {display_name: "anything"}
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


async def test_patch_biosample_metadata_redeclared_field_409(ctx, monkeypatch):
    """Tests the case where the field a value is being written through is
    widened to text after this request chose its value column but before the
    row lands: the write is refused, nothing is stored, and the answer says the
    field changed shape rather than reporting an unclassified failure.

    The refusal is the database's -- the real widen commits and the real
    contract trigger rejects the row. What the patch decides is only when the
    widen lands, there being no seam in the route between the two steps.
    """
    study_idx, display_name, field_idx = await _seed_study_with_unique_field(
        ctx, suffix="md-redecl", unique_in_study=False, data_type=FieldDataType.NUMERIC
    )
    biosample_idx = await seed_biosample(
        ctx["pool"],
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["biosample"].append(biosample_idx)
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=biosample_idx,
        study_idx=study_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    widen_committed = False
    original_preflight = sample_helpers.preflight_sample_metadata

    async def _widen_after_preflight(conn, **kwargs):
        nonlocal widen_committed
        resolved = await original_preflight(conn, **kwargs)
        # Its own connection, so the redeclaration is committed and visible to
        # the write below rather than riding this request's transaction.
        async with ctx["pool"].acquire() as editor, editor.transaction():
            await editor.execute(
                f"SET LOCAL lock_timeout = '{route_helpers.METADATA_LOCK_TIMEOUT_MS}ms'"
            )
            await sample_helpers.widen_study_field_to_text(
                editor, spec=BIOSAMPLE_METADATA_SPEC, study_field_idx=field_idx
            )
        widen_committed = True
        return resolved

    monkeypatch.setattr(sample_helpers, "preflight_sample_metadata", _widen_after_preflight)

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, biosample_idx, {display_name: "2.5"}
    )

    # Without this the patch could stop being reached and the test would pass
    # having staged no redeclaration at all.
    assert widen_committed
    assert resp.status_code == 409, resp.text
    assert "redeclared" in resp.json()["detail"]
    stored = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata WHERE biosample_study_field_idx = $1",
        field_idx,
    )
    assert stored == 0


# same-pattern-ok: as above, on the import route rather than the metadata PATCH.
async def test_post_biosample_deadlock_503(ctx, monkeypatch):
    """Tests the case where the database aborts the import to break a lock
    tie: the caller is told the condition is transient rather than receiving an
    unclassified failure.
    """
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="imp-dead"
    )

    async def _deadlock(conn, **kwargs):
        raise asyncpg.DeadlockDetectedError("deadlock detected")

    monkeypatch.setattr(routes_biosample, "import_biosample_from_owner_biosample_id", _deadlock)

    resp = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        owner_biosample_id_field_name=unique_field_name(),
        owner_biosample_id_value="IMP-DEAD-1",
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


# ===========================================================================
# POST /api/v1/study/{study_idx}/biosample/by-unique-field
# ===========================================================================


async def _lookup_by_unique_field(client, study_idx, display_name, value):
    """POST the by-unique-field lookup with the given identifying pair."""
    return await client.post(
        URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD.format(study_idx=study_idx),
        json={"unique_field_display_name": display_name, "unique_field_value": value},
    )


async def _seed_biosample_carrying_unique_value(
    ctx, *, suffix, value, data_type=FieldDataType.TEXT
):
    """Seed a study with one unique_in_study field and a biosample carrying
    `value` through it. Returns (study_idx, display_name, biosample_idx).
    """
    study_idx, display_name, _ = await _seed_study_with_unique_field(
        ctx, suffix=suffix, data_type=data_type
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    bs_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    written = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {display_name: value})
    assert written.status_code == 200, written.text
    return study_idx, display_name, bs_idx


# same-pattern-ok: per-entity route coverage; a shared factory would hide which
# handler answered
async def test_patch_biosample_metadata_unique_field_rewrite_422(ctx):
    """Tests the case where the by-idx write changes a value stored through a
    unique_in_study field: the refusal reaches this route too, so addressing
    the sample by idx is not a way around it.
    """
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="idx-rewrite", value="Sample 1"
    )

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {display_name: "Sample 2"}
    )

    assert resp.status_code == 422, resp.text
    assert "cannot be changed" in resp.json()["detail"]
    stored = await _lookup_by_unique_field(ctx["wet"], study_idx, display_name, "Sample 1")
    assert stored.status_code == 200, stored.text
    assert stored.json()["biosample_idx"] == bs_idx


# same-pattern-ok: per-entity route coverage; a shared factory would hide which
# handler answered
async def test_patch_biosample_metadata_unique_field_resend_200(ctx):
    """Tests the case where the by-idx write re-sends the value already stored
    through a unique_in_study field: there is nothing to change, so the write
    lands untouched rather than tripping the refusal.
    """
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="idx-resend", value="Sample 1"
    )

    resp = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {display_name: "Sample 1"}
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["results"][display_name]["outcome"] == "unchanged"


# ---------------------------------------------------------------------------
# resolve_unique_field_values / resolve_biosample_idxs_by_kind
#
# resolve_unique_field_values is a repository function, but its tests stay here
# because they seed the study's unique field and its values through this
# module's API-backed helpers (_seed_study_with_unique_field and the metadata
# PATCH).
# ---------------------------------------------------------------------------


async def test_resolve_unique_field_values(ctx):
    """Tests the case where several values of a unique field are resolved at
    once: each carried value maps to its biosample, keyed as sent, and a value
    that no biosample carries is absent."""
    study_idx, display_name, _ = await _seed_study_with_unique_field(ctx, suffix="ufv-hit")
    wet_idx = ctx["wet_session"]["principal_idx"]
    first_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    second_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
    for biosample_idx, value in ((first_idx, "S-1"), (second_idx, "S-2")):
        written = await _patch_biosample_metadata(
            ctx["wet"], study_idx, biosample_idx, {display_name: value}
        )
        assert written.status_code == 200, written.text

    resolved = await sample_helpers.resolve_unique_field_values(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=display_name,
        values=["S-1", "S-2", "S-3"],
        tiers=ADMIN_EVERYWHERE,
    )

    assert resolved == {"S-1": first_idx, "S-2": second_idx}


@pytest.mark.parametrize("field_state", ["absent", "not-unique"])
async def test_resolve_unique_field_values_bad_field_raises(ctx, field_state):
    """Tests the case where the named field does not exist on the study, or
    exists without declaring unique_in_study: each raises the exception that
    names its condition."""
    study_idx, display_name, field_idx = await _seed_study_with_unique_field(
        ctx, suffix=f"ufv-{field_state}", unique_in_study=field_state != "not-unique"
    )
    named = unique_field_name("Missing") if field_state == "absent" else display_name

    with pytest.raises(
        (sample_helpers.MetadataUnknownFieldsError, sample_helpers.StudyFieldNotUniqueInStudyError)
    ) as caught:
        await sample_helpers.resolve_unique_field_values(
            ctx["pool"],
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=named,
            values=["S-1"],
            tiers=ADMIN_EVERYWHERE,
        )

    # Compare the exception's type and every attribute it carries
    if field_state == "absent":
        expected = (sample_helpers.MetadataUnknownFieldsError, {"field_keys": [named]})
    else:
        expected = (
            sample_helpers.StudyFieldNotUniqueInStudyError,
            {
                "entity_kind": sample_helpers.SampleEntityKind.BIOSAMPLE,
                "study_idx": study_idx,
                "display_name": display_name,
                "study_field_idx": field_idx,
            },
        )
    assert (type(caught.value), vars(caught.value)) == expected


async def _seed_biosample_named_by_kind(ctx, *, key, study_idx, display_name):
    """Seed one wet-owned biosample that a value of identifier kind `key` names.

    Returns (value, unknown, biosample_idx), `unknown` being a value of that
    kind that names nothing. Only under unique_field is the biosample linked to
    study_idx; the value is written to that study's field `display_name`.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    unknown = unique_accession("RBK-MISS")
    if key == "matrix_tube_id":
        value = unique_matrix_tube_id()
        unknown = unique_matrix_tube_id()
        biosample_idx = await _seed_biosample_with_matrix_tube_id(
            ctx, matrix_tube_id=value, owner_idx=wet_idx
        )
    elif key == UNIQUE_FIELD_KEY:
        value = "S-1"
        biosample_idx = await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx)
        written = await _patch_biosample_metadata(
            ctx["wet"], study_idx, biosample_idx, {display_name: value}
        )
        assert written.status_code == 200, written.text
    else:
        accession = unique_accession("RBK")
        field = "ena_sample_accession" if key == "ena_sample_accession" else "biosample_accession"
        biosample_idx = await _seed_biosample_with_accession(
            ctx, accession=accession, owner_idx=wet_idx, field=field
        )
        value = {
            "biosample_accession": accession,
            "ena_sample_accession": accession,
            EXPORT_ENTITY_ID: await fetch_export_entity_id(
                ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
            ),
            IDX_KEY: str(biosample_idx),
        }[key]
        if key == IDX_KEY:
            unknown = _ABSENT_BIOSAMPLE_IDX
    return value, unknown, biosample_idx


@pytest.mark.parametrize("key", get_args(BiosampleStudyLookupKey))
async def test_resolve_biosample_idxs_by_kind(ctx, key):
    """Tests the case where the one biosample that a value names is retired and,
    except under unique_field, outside the study: it still resolves, since the
    caller decides which biosamples count. A value naming nothing is absent,
    under every key."""
    study_idx, display_name, _ = await _seed_study_with_unique_field(ctx, suffix=f"rbk-{key}")
    value, unknown, biosample_idx = await _seed_biosample_named_by_kind(
        ctx, key=key, study_idx=study_idx, display_name=display_name
    )
    await retire_biosample(
        ctx["pool"], biosample_idx=biosample_idx, retired_by_idx=ctx["wet_session"]["principal_idx"]
    )
    field_name = display_name if key == UNIQUE_FIELD_KEY else None

    async with ctx["pool"].acquire() as conn:
        resolved = await routes_biosample.resolve_biosample_idxs_by_kind(
            conn,
            study_idx=study_idx,
            key=key,
            values=[value, unknown],
            unique_field_display_name=field_name,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = {value: biosample_idx}
    assert resolved == expected


async def test_lookup_biosample_in_study_by_unique_field(ctx):
    """Tests the case where a study's own name for a sample resolves it: the
    response is that biosample's study-scoped view, carrying the value under
    the field it was written through and an ETag the caller can reuse.
    """
    value = "Sample 1"
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="lookup-text", value=value
    )

    resp = await _lookup_by_unique_field(ctx["wet"], study_idx, display_name, value)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["biosample_idx"] == bs_idx
    assert body["local_metadata"][display_name]["value"] == value
    by_idx = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )
    assert resp.headers[ETAG_HEADER] == by_idx.headers[ETAG_HEADER]


async def test_lookup_biosample_in_study_by_unique_field_nul_value_422(ctx):
    """Tests the case where the identifying value carries a NUL: the pair is
    refused at the wire, the route never reaching the query that would fail on
    a byte no text column can store.
    """
    study_idx, display_name, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix="lookup-nul", value="Sample 1"
    )

    resp = await _lookup_by_unique_field(ctx["wet"], study_idx, display_name, "a\x00b")

    assert resp.status_code == 422, resp.text


async def test_lookup_biosample_in_study_by_unique_field_matches_by_idx_read(ctx):
    """Tests the case where the same biosample is fetched both ways: the
    by-unique-field response body is the by-idx response body, so the two
    routes are one view reached by two addresses.
    """
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="lookup-same", value="Sample 1"
    )

    by_field = await _lookup_by_unique_field(ctx["wet"], study_idx, display_name, "Sample 1")
    by_idx = await ctx["wet"].get(
        URL_BIOSAMPLE_BY_STUDY_AND_IDX.format(study_idx=study_idx, biosample_idx=bs_idx)
    )

    assert by_field.status_code == 200, by_field.text
    assert by_idx.status_code == 200, by_idx.text
    assert by_field.json() == by_idx.json()
    assert by_field.headers[ETAG_HEADER] == by_idx.headers[ETAG_HEADER]


async def test_lookup_biosample_in_study_by_unique_field_strips_padding(ctx):
    """Tests the case where the identifying pair arrives with surrounding
    whitespace: both halves strip at the wire, so a padded spelling resolves
    the same sample as its unpadded one.
    """
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="lookup-pad", value="Sample 1"
    )

    resp = await _lookup_by_unique_field(
        ctx["wet"], study_idx, f"  {display_name}  ", "  Sample 1  "
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["biosample_idx"] == bs_idx


# ---------------------------------------------------------------------------
# Resolution refusals shared by every by-unique-field route
# ---------------------------------------------------------------------------


async def _setup_unknown_field(ctx, case):
    """A study whose fields do not include the name the caller will send."""
    study_idx, _, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix=case, value="Sample 1"
    )
    return study_idx, unique_field_name("Absent"), "Sample 1"


async def _setup_not_unique_field(ctx, case):
    """A field holding the value but not declaring unique_in_study."""
    study_idx, display_name, _ = await _seed_study_with_unique_field(
        ctx, suffix=case, unique_in_study=False
    )
    bs_idx = await _seed_authz_sample(ctx, study_idx)
    written = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {display_name: "Sample 1"}
    )
    assert written.status_code == 200, written.text
    return study_idx, display_name, "Sample 1"


async def _setup_no_match(ctx, case):
    """A usable field, sent a value no sample in the study carries."""
    study_idx, display_name, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix=case, value="Sample 1"
    )
    return study_idx, display_name, "Sample 2"


async def _setup_wrong_case(ctx, case):
    """The stored value, sent in a different case."""
    study_idx, display_name, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix=case, value="Sample 1"
    )
    return study_idx, display_name, "sample 1"


async def _setup_wrong_case_field_name(ctx, case):
    """The stored field's name, sent in a different case."""
    study_idx, display_name, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix=case, value="Sample 1"
    )
    return study_idx, display_name.upper(), "Sample 1"


async def _setup_other_study(ctx, case):
    """A second study with a same-named unique field and no such value."""
    _, display_name, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix=f"{case}-a", value="Sample 1"
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    other_study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix=f"{case}-b")
    created = await ctx["wet"].post(
        URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY.format(study_idx=other_study_idx),
        json={
            "display_name": display_name,
            "data_type": FieldDataType.TEXT,
            "unique_in_study": True,
        },
    )
    assert created.status_code == 201, created.text
    return other_study_idx, display_name, "Sample 1"


async def _setup_retired_link(ctx, case):
    """The value still resolves, but its sample's study link is retired."""
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix=case, value="Sample 1"
    )
    await retire_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=study_idx,
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )
    return study_idx, display_name, "Sample 1"


# case -> (setup, expected status, expected detail fragment). Every by-unique-field
# route resolves its sample through one helper, so these refusals are one
# behavior reached by several verbs rather than a behavior per route. A case
# whose routes disagree does not belong here: a retired biosample is 404 on a
# read and 409 on a write, so it stays a per-route test below.
#
# The detail fragment is not decoration. Three cases expect 422, and a write
# whose resolution wrongly SUCCEEDED would also answer 422 from its metadata
# body -- so status alone would pass those cases for the wrong reason.
_UNIQUE_FIELD_RESOLUTION: dict[str, tuple[Callable[..., Awaitable[SetupResult]], int, str]] = {
    "unknown_field": (_setup_unknown_field, 422, "does not exist on study"),
    "not_unique_field": (_setup_not_unique_field, 422, "not unique within the study"),
    "no_match": (_setup_no_match, 404, "through field"),
    "wrong_case": (_setup_wrong_case, 404, "through field"),
    "wrong_case_field_name": (_setup_wrong_case_field_name, 422, "does not exist on study"),
    "other_study": (_setup_other_study, 404, "through field"),
    "retired_link": (_setup_retired_link, 404, "through field"),
}
UNIQUE_FIELD_RESOLUTION_CASES = tuple(_UNIQUE_FIELD_RESOLUTION)


async def _assert_unique_field_resolution(ctx, *, case, send):
    """Drive one shared resolution case and assert its status and reason.

    `send(client, study_idx, display_name, value)` issues the route's own
    request, so one driver serves every route that addresses a sample this way.
    """
    setup, expected_status, expected_detail = _UNIQUE_FIELD_RESOLUTION[case]
    study_idx, display_name, value = await setup(ctx, case)

    resp = await send(ctx["wet"], study_idx, display_name, value)

    assert resp.status_code == expected_status, resp.text
    assert expected_detail in resp.json()["detail"], resp.text


@pytest.mark.parametrize("case", UNIQUE_FIELD_RESOLUTION_CASES)
async def test_lookup_biosample_in_study_by_unique_field_resolution(ctx, case):
    """Tests the case where each shared resolution case reaches the lookup."""
    await _assert_unique_field_resolution(ctx, case=case, send=_lookup_by_unique_field)


async def test_lookup_biosample_in_study_by_unique_field_retired_biosample_404(ctx):
    """Tests the case where the resolved biosample is itself retired: the read
    answers 404, matching the by-idx read's retired carve-out, and says only
    that the pair named nothing -- the caller sent no idx and learns none.
    """
    study_idx, display_name, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="lookup-retbs", value="Sample 1"
    )
    await retire_biosample(
        ctx["pool"], biosample_idx=bs_idx, retired_by_idx=ctx["wet_session"]["principal_idx"]
    )

    resp = await _lookup_by_unique_field(ctx["wet"], study_idx, display_name, "Sample 1")

    assert resp.status_code == 404, resp.text
    expected_detail = (
        f"there is no biosample on study {study_idx} carrying 'Sample 1'"
        f" through field {display_name!r}"
    )
    assert resp.json()["detail"] == expected_detail


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_READ_AUTHZ_CASES)
async def test_lookup_biosample_in_study_by_unique_field_authz(ctx, case, no_biosample_read_client):
    """Tests the case where each row of the study-scoped sample read matrix
    calls the lookup: the route enforces the same bar as its by-idx twin.
    """

    async def _send(client, study_idx, sample_idx):
        return await _lookup_by_unique_field(
            client, study_idx, _AUTHZ_FIELD_NAME, _AUTHZ_FIELD_VALUE
        )

    await assert_study_scoped_sample_read_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_read_client,
        seed_sample=_seed_authz_sample_with_unique_value,
        send=_send,
        success_status=200,
        required_scope="biosample:read",
    )


# ===========================================================================
# POST /api/v1/study/{study_idx}/biosample/lookup
# ===========================================================================


async def _lookup_in_study(client, study_idx, body):
    """POST the study-scoped biosample lookup with the given body."""
    return await client.post(URL_BIOSAMPLE_LOOKUP_BY_STUDY.format(study_idx=study_idx), json=body)


@pytest.mark.parametrize("return_key", get_args(LookupReturnKey))
@pytest.mark.parametrize("key", get_args(BiosampleStudyLookupKey))
async def test_lookup_biosample_in_study(ctx, key, return_key):
    """Tests the case where a value of each identifier kind names a live
    biosample linked to the study: it resolves to the identifier that the request
    chose, and a value naming nothing is missing."""
    study_idx, display_name, _ = await _seed_study_with_unique_field(
        ctx, suffix=f"lbs-{key}-{return_key}"
    )
    value, unknown, biosample_idx = await _seed_biosample_named_by_kind(
        ctx, key=key, study_idx=study_idx, display_name=display_name
    )
    body = {"key": key, "values": [value, unknown], "return_key": return_key}
    if key == UNIQUE_FIELD_KEY:
        body["unique_field_display_name"] = display_name
    else:
        await seed_biosample_to_study_link(
            ctx["pool"],
            biosample_idx=biosample_idx,
            study_idx=study_idx,
            created_by_idx=ctx["wet_session"]["principal_idx"],
        )
    identifier = biosample_idx
    if return_key == EXPORT_ENTITY_ID:
        identifier = await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
        )

    resp = await _lookup_in_study(ctx["wet"], study_idx, body)

    assert resp.status_code == 200, resp.text
    assert resp.json() == {"resolved": {value: identifier}, "missing": [unknown]}


async def test_lookup_biosample_in_study_missing(ctx):
    """Tests the case where values name a biosample not linked to the study, a
    retired biosample, one whose link is retired, and an idx that no biosample has,
    one of them sent twice: each is missing, listed once in input order, and
    only the live, linked biosample resolves."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="lbs-missing")
    live, retired, retired_link = [
        await _seed_link_to_study(ctx, study_idx=study_idx, owner_idx=wet_idx) for _ in range(3)
    ]
    unlinked = await seed_biosample(ctx["pool"], owner_idx=wet_idx, created_by_idx=wet_idx)
    ctx["created"]["biosample"].append(unlinked)
    await retire_biosample(ctx["pool"], biosample_idx=retired, retired_by_idx=wet_idx)
    await retire_biosample_to_study_link(
        ctx["pool"], biosample_idx=retired_link, study_idx=study_idx, retired_by_idx=wet_idx
    )
    values = [str(idx) for idx in (live, unlinked, retired, retired_link)]
    values += [_ABSENT_BIOSAMPLE_IDX, str(unlinked)]

    resp = await _lookup_in_study(
        ctx["wet"], study_idx, {"key": IDX_KEY, "values": values, "return_key": IDX_KEY}
    )

    assert resp.status_code == 200, resp.text
    expected = {
        "resolved": {str(live): live},
        "missing": [str(unlinked), str(retired), str(retired_link), _ABSENT_BIOSAMPLE_IDX],
    }
    assert resp.json() == expected


@pytest.mark.parametrize("case", UNIQUE_FIELD_RESOLUTION_CASES)
async def test_lookup_biosample_in_study_unique_field_resolution(ctx, case):
    """Tests the case where each shared resolution case reaches the study
    lookup: a field that the single lookups refuse is refused the same way, and a
    value that they answer 404 for is missing."""
    setup, single_status, expected_detail = _UNIQUE_FIELD_RESOLUTION[case]
    study_idx, display_name, value = await setup(ctx, case)
    body = {"key": UNIQUE_FIELD_KEY, "unique_field_display_name": display_name, "values": [value]}

    resp = await _lookup_in_study(ctx["wet"], study_idx, body)

    if single_status == 404:
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"resolved": {}, "missing": [value]}
    else:
        assert resp.status_code == single_status, resp.text
        assert expected_detail in resp.json()["detail"], resp.text


async def test_lookup_biosample_in_study_bad_body_422(ctx):
    """Tests the case where the body fails the request model, by naming
    unique_field without a field: the route refuses it."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="lbs-422"
    )

    body = {"key": UNIQUE_FIELD_KEY, "values": ["S-1"]}
    resp = await _lookup_in_study(ctx["wet"], study_idx, body)

    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_READ_AUTHZ_CASES)
async def test_lookup_biosample_in_study_authz(ctx, case, no_biosample_read_client):
    """Tests the case where each row of the study-scoped sample read matrix
    calls the study lookup: the route enforces the same bar as the reads."""

    async def _send(client, study_idx, sample_idx):
        body = {"key": IDX_KEY, "values": [str(sample_idx)]}
        return await _lookup_in_study(client, study_idx, body)

    await assert_study_scoped_sample_read_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_read_client,
        seed_sample=_seed_authz_sample,
        send=_send,
        success_status=200,
        required_scope=Scope.BIOSAMPLE_READ,
    )


# ===========================================================================
# PATCH /api/v1/study/{study_idx}/biosample/by-unique-field/metadata
# ===========================================================================


async def _patch_by_unique_field(client, study_idx, display_name, value, metadata=None):
    """PATCH the by-unique-field metadata route.

    `metadata` defaults to a one-key probe body, for the cases that expect the
    request to be refused during resolution and so never reach the write.
    """
    return await client.patch(
        URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD.format(study_idx=study_idx),
        json={
            "unique_field_display_name": display_name,
            "unique_field_value": value,
            "metadata": metadata if metadata is not None else {"Probe Field": "x"},
        },
    )


@pytest.mark.parametrize("case", UNIQUE_FIELD_RESOLUTION_CASES)
async def test_patch_biosample_metadata_by_unique_field_resolution(ctx, case):
    """Tests the case where each shared resolution case reaches the write."""
    await _assert_unique_field_resolution(ctx, case=case, send=_patch_by_unique_field)


async def test_patch_biosample_metadata_by_unique_field(ctx):
    """Tests the case where a study's own name for a sample addresses a write:
    the value lands on that biosample and the response reports the idx it
    resolved to alongside the per-field result.
    """
    study_idx, id_field, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-ok", value="Sample 1"
    )
    target_field = f"Target {secrets.token_hex(4)}"
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=target_field,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_by_unique_field(
        ctx["wet"], study_idx, id_field, "Sample 1", metadata={target_field: "LVAL"}
    )

    assert resp.status_code == 200, resp.text
    expected = {
        "biosample_idx": bs_idx,
        "results": {
            target_field: {
                "scope": "local",
                "outcome": "inserted",
                "value": "LVAL",
                "internal_name": None,
            }
        },
    }
    assert resp.json() == expected


async def test_patch_biosample_metadata_by_unique_field_matches_by_idx_write(ctx):
    """Tests the case where the same write is issued both ways: the
    by-unique-field response is the by-idx response plus the resolved
    biosample_idx, so the two addresses share one write path.
    """
    study_idx, id_field, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-parity", value="Sample 1"
    )
    target_field = f"Target {secrets.token_hex(4)}"
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=target_field,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    by_idx = await _patch_biosample_metadata(ctx["wet"], study_idx, bs_idx, {target_field: "LVAL"})
    assert by_idx.status_code == 200, by_idx.text

    # Re-writing the same value is UNCHANGED through either address, so the two
    # bodies are comparable without the second write racing the first.
    by_idx_again = await _patch_biosample_metadata(
        ctx["wet"], study_idx, bs_idx, {target_field: "LVAL"}
    )
    by_field = await _patch_by_unique_field(
        ctx["wet"], study_idx, id_field, "Sample 1", metadata={target_field: "LVAL"}
    )

    assert by_idx_again.status_code == 200, by_idx_again.text
    assert by_field.status_code == 200, by_field.text
    assert by_field.json() == by_idx_again.json() | {"biosample_idx": bs_idx}


async def test_patch_biosample_metadata_by_unique_field_refuses_identifying_rewrite(ctx):
    """Tests the case where the identifying field is itself written with a
    different value: the write is refused, so the value that resolved the
    sample still names it afterwards.
    """
    study_idx, id_field, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-rename", value="Sample 1"
    )

    resp = await _patch_by_unique_field(
        ctx["wet"], study_idx, id_field, "Sample 1", metadata={id_field: "Sample 1 fixed"}
    )

    assert resp.status_code == 422, resp.text
    assert "cannot be changed" in resp.json()["detail"]
    # The pair that addressed the sample still addresses it, and the value the
    # write offered names nothing.
    unmoved = await _lookup_by_unique_field(ctx["wet"], study_idx, id_field, "Sample 1")
    assert unmoved.status_code == 200, unmoved.text
    assert unmoved.json()["biosample_idx"] == bs_idx
    absent = await _lookup_by_unique_field(ctx["wet"], study_idx, id_field, "Sample 1 fixed")
    assert absent.status_code == 404, absent.text


async def test_patch_biosample_metadata_by_unique_field_identifying_resend_200(ctx):
    """Tests the case where the identifying field is written with the value it
    already holds: the pair resolves, nothing changes, and the no-op is not
    mistaken for a rewrite.
    """
    study_idx, id_field, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-resend", value="Sample 1"
    )

    resp = await _patch_by_unique_field(
        ctx["wet"], study_idx, id_field, "Sample 1", metadata={id_field: "Sample 1"}
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["biosample_idx"] == bs_idx
    assert resp.json()["results"][id_field]["outcome"] == "unchanged"


async def test_patch_biosample_metadata_by_unique_field_owner_id_identifies_not_written(ctx):
    """Tests the case where the owner-biosample-id field is the identifier: it
    is unique_in_study so it resolves the sample, but naming it in the body is
    the same 422 the by-idx write gives, since it is changed only through its
    own surface.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="wpatch-ownerid")
    owner_field = unique_field_name("OwnerId")
    created = await _post_biosample(
        ctx["wet"],
        ctx,
        study_idx,
        owner_idx=wet_idx,
        owner_biosample_id_field_name=owner_field,
        owner_biosample_id_value="OWNER-1",
    )
    assert created.status_code == 201, created.text

    resp = await _patch_by_unique_field(
        ctx["wet"], study_idx, owner_field, "OWNER-1", metadata={owner_field: "OWNER-2"}
    )

    assert resp.status_code == 422, resp.text
    assert "owner-sample-id field" in resp.json()["detail"]


async def test_patch_biosample_metadata_by_unique_field_retired_biosample_409(ctx):
    """Tests the case where the resolved biosample is retired: unlike the read,
    which answers 404, a write answers 409 -- its metadata cannot be written --
    and names the sample by the pair the caller sent rather than by an idx it
    never did.
    """
    study_idx, id_field, bs_idx = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-retbs", value="Sample 1"
    )
    await retire_biosample(
        ctx["pool"], biosample_idx=bs_idx, retired_by_idx=ctx["wet_session"]["principal_idx"]
    )

    resp = await _patch_by_unique_field(ctx["wet"], study_idx, id_field, "Sample 1")

    assert resp.status_code == 409, resp.text
    expected_detail = (
        f"the biosample on study {study_idx} carrying 'Sample 1'"
        f" through field {id_field!r} is retired"
    )
    assert resp.json()["detail"] == expected_detail


async def test_patch_biosample_metadata_by_unique_field_empty_metadata_422(ctx):
    """Tests the case where the metadata dict is empty: the wire boundary
    refuses it before the route resolves anything.
    """
    study_idx, id_field, _ = await _seed_biosample_carrying_unique_value(
        ctx, suffix="wpatch-empty", value="Sample 1"
    )

    resp = await _patch_by_unique_field(ctx["wet"], study_idx, id_field, "Sample 1", metadata={})

    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("case", STUDY_SCOPED_SAMPLE_WRITE_AUTHZ_CASES)
async def test_patch_biosample_metadata_by_unique_field_authz(
    ctx, case, no_biosample_write_patch_client
):
    """Tests the case where each row of the study-scoped sample write matrix
    calls the by-unique-field write: it enforces the same bar as its by-idx
    twin. The allowed rows rewrite the value the seed already wrote, so a
    permitted call answers 200 without depending on the write's outcome.
    """

    async def _send(client, study_idx, sample_idx):
        return await _patch_by_unique_field(
            client,
            study_idx,
            _AUTHZ_FIELD_NAME,
            _AUTHZ_FIELD_VALUE,
            metadata={_AUTHZ_FIELD_NAME: _AUTHZ_FIELD_VALUE},
        )

    await assert_study_scoped_sample_write_authz(
        ctx,
        case=case,
        no_scope_client=no_biosample_write_patch_client,
        seed_sample=_seed_authz_sample_with_unique_value,
        send=_send,
        success_status=200,
        required_scope="biosample:write",
    )


# ===========================================================================
# Bulk import — the wetlab front door (POST /study/{idx}/biosample/bulk)
# ===========================================================================


def _bulk_columns(rows: list[dict]) -> list[str]:
    """The columns of a file that `rows` came from: every metadata key and every
    attribute that a row sets, in the order of first appearance."""
    columns: dict[str, None] = {}
    for row in rows:
        row_keys = [*row.get("metadata", {}), *(a for a in BIOSAMPLE_ATTRIBUTE_FIELDS if a in row)]
        columns.update(dict.fromkeys(row_keys))
    return list(columns)


async def _post_bulk_payload(client, ctx, study_idx: int, payload: dict):
    """POST `payload` to the bulk route and, on 201, track every created biosample
    for teardown."""
    resp = await client.post(URL_BIOSAMPLE_BULK_BY_STUDY.format(study_idx=study_idx), json=payload)
    if resp.status_code == 201:
        for result in resp.json()["results"]:
            ctx["created"]["biosample"].append(result["biosample_idx"])
    return resp


def _preview_approval_code(resp) -> str | None:
    """Return the approval code of a bulk import answered with a preview, or None
    for any other answer."""
    if resp.status_code != 409:
        return None
    detail = resp.json()["detail"]
    approval_code = detail.get("approval_code") if isinstance(detail, dict) else None
    return approval_code


async def _post_bulk_payload_approved(client, ctx, study_idx: int, payload: dict):
    """POST `payload` to the bulk route, resend once with the approval code if it
    answers with a preview, and return the last answer as it came."""
    resp = await _post_bulk_payload(client, ctx, study_idx, payload)
    approval_code = _preview_approval_code(resp)
    if approval_code is not None:
        approved_payload = {**payload, "approval_code": approval_code}
        resp = await _post_bulk_payload(client, ctx, study_idx, approved_payload)
    return resp


async def _post_biosamples_bulk(client, ctx, study_idx: int, rows: list[dict]):
    """POST `rows` to the bulk route with the columns that the rows fill, resend
    once with the approval code if it answers with a preview, and return the last
    answer as it came."""
    payload = {"rows": rows, "columns": _bulk_columns(rows)}
    resp = await _post_bulk_payload_approved(client, ctx, study_idx, payload)
    return resp


async def test_bulk_import_creates_all_rows(ctx):
    """A plate's worth of samples in one all-or-nothing call: every row becomes a
    biosample, and results come back in request order."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-ok")
    field_name = unique_field_name("BulkId")
    rows = [
        {
            "owner_idx": wet_idx,
            "owner_biosample_id_field_name": field_name,
            "owner_biosample_id_value": f"BULK-{i}",
        }
        for i in range(3)
    ]

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 201, resp.text

    results = resp.json()["results"]
    assert len(results) == 3
    assert all(r["biosample_idx"] > 0 for r in results)
    # The owner-id field is created once (first row) and reused thereafter.
    assert [r["owner_id_biosample_study_field_created"] for r in results] == [True, False, False]
    # Each row carries its export_entity_id, read from the table independently.
    expected_ids = [
        await fetch_export_entity_id(
            ctx["pool"], kind=EntityKind.BIOSAMPLE, entity_idx=r["biosample_idx"]
        )
        for r in results
    ]
    assert [r["export_entity_id"] for r in results] == expected_ids

    count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    assert count == 3


async def test_import_refuses_an_owner_id_held_by_a_retired_biosample(ctx):
    """A retired biosample keeps its owner id in the study, so a bulk row or a single
    import naming it is refused with that biosample's handle; a live holder keeps
    the generic refusal."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-retired-id")
    field_name = unique_field_name("BulkId")
    resp = await _post_biosamples_bulk(
        ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, field_name, ["KEEP", "GONE"])
    )
    assert resp.status_code == 201, resp.text
    retired = resp.json()["results"][1]
    retire = await ctx["admin"].patch(
        URL_ADMIN_BIOSAMPLE_RETIRED.format(biosample_idx=retired["biosample_idx"]),
        json={"retired": True, "reason": "duplicate"},
    )
    assert retire.status_code == 204, retire.text

    expected = (
        409,
        f"owner_biosample_id_value 'GONE' through {field_name!r} belongs to retired"
        f" biosample {retired['export_entity_id']}; ask a system_admin to un-retire it, or"
        " change owner_biosample_id_value",
    )
    resp = await _post_biosamples_bulk(
        ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, field_name, ["NEW", "GONE"])
    )
    assert (resp.status_code, resp.json()["detail"]) == expected
    single_body = _bulk_rows(wet_idx, field_name, ["GONE"])[0]
    single = await _post_biosample(ctx["wet"], ctx, study_idx, **single_body)
    assert (single.status_code, single.json()["detail"]) == expected
    live = await _post_biosamples_bulk(
        ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, field_name, ["KEEP"])
    )
    assert live.status_code == 409, live.text
    assert "already used by another biosample" in live.json()["detail"]
    count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    assert count == 2
    # The retired biosample holds the id through its own field only.
    other_field = unique_field_name("OtherId")
    for values in (["FIRST"], ["GONE"]):
        resp = await _post_biosamples_bulk(
            ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, other_field, values)
        )
        assert resp.status_code == 201, resp.text


def _bulk_rows(owner_idx: int, field_name: str, values: list[str]) -> list[dict]:
    return [
        {
            "owner_idx": owner_idx,
            "owner_biosample_id_field_name": field_name,
            "owner_biosample_id_value": value,
        }
        for value in values
    ]


async def test_bulk_import_is_atomic_and_names_the_failing_row(ctx):
    """A bad row rolls the WHOLE batch back, and the error names it.

    Row 2's owner id is a missing-value marker, which the composer refuses only
    once rows 0 and 1 are written; the batch is all-or-nothing, so none of them,
    nor the owner-id field row 0 created, may persist."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-atomic")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B", "not applicable"])

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"].startswith(
        "row 2 (counting from 0; owner_biosample_id_value='not applicable'): "
    )

    links = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    fields = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_study_field WHERE study_idx = $1", study_idx
    )
    assert (links, fields) == (0, 0)


async def test_bulk_import_refuses_a_repeated_owner_id_naming_both_rows(ctx):
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-dup")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["DUP", "OK", "DUP"])

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"].startswith("rows 0 and 2 (counting from 0) both give")
    links = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    assert links == 0


async def test_bulk_import_refuses_several_owners(ctx):
    """One owner per batch: two concurrent batches each spanning two owners
    could otherwise take the owners' insert locks in opposite orders."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-owners")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])
    rows[1]["owner_idx"] = ctx["admin_session"]["principal_idx"]

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 422, resp.text
    assert "same owner_idx" in resp.text and "row 1" in resp.text


async def test_bulk_import_refuses_several_owner_id_fields(ctx):
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-fields")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["SAME", "X"])
    rows[1]["owner_biosample_id_field_name"] = unique_field_name("OtherId")

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 422, resp.text
    assert "same owner_biosample_id_field_name" in resp.text
    fields = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_study_field WHERE study_idx = $1", study_idx
    )
    assert fields == 0


@pytest.mark.parametrize("too_many", ["rows", "values"])
async def test_bulk_import_over_a_size_cap_is_a_small_422(ctx, too_many):
    """Refused on counts alone, and the 422 does not echo the oversized batch."""
    from qiita_common.models.biosample import (
        BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES,
        BIOSAMPLE_BULK_IMPORT_MAX_ROWS,
    )

    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix=f"bulk-cap-{too_many}")
    if too_many == "rows":
        n, keys = BIOSAMPLE_BULK_IMPORT_MAX_ROWS + 1, 0
    else:
        keys = 100
        n = BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES // keys + 1
    rows = _bulk_rows(wet_idx, "id", [f"v{i}" for i in range(n)])
    for row in rows:
        row["metadata"] = {f"k{k}": "x" for k in range(keys)}

    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_BULK_BY_STUDY.format(study_idx=study_idx),
        json={"rows": rows, "columns": _bulk_columns(rows)},
    )
    assert resp.status_code == 422, resp.text[:300]
    assert len(resp.content) < 2048
    assert "send the file in several requests" in resp.text


async def test_bulk_import_at_the_column_cap_creates_every_field(ctx):
    """Tests the case where a file has exactly the column cap of new columns,
    then one more: the first is reported, approved and creates a study field per
    column; the second is refused and creates nothing."""
    from qiita_common.models.biosample import BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS

    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-cap-columns")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])
    for row in rows:
        row["metadata"] = {f"c{c}": "x" for c in range(BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS)}
    over_cap = {"rows": rows, "columns": [*_bulk_columns(rows), "one-more"]}

    refused = await _post_bulk_payload(ctx["wet"], ctx, study_idx, over_cap)
    assert refused.status_code == 422, refused.text[:300]
    assert len(refused.content) < 2048
    assert f"at most {BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS} items" in refused.text

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 201, resp.text[:300]
    fields = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_study_field WHERE study_idx = $1", study_idx
    )
    # One field per column, and the owner biosample id field.
    assert (len(resp.json()["results"]), fields) == (2, BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS + 1)


async def test_bulk_import_transient_failure_keeps_retry_after(ctx, monkeypatch):
    """A deadlock on any row is the batch's, not the row's: 503 with the
    Retry-After the single route sends, and no row prefix."""
    real = routes_biosample.import_biosample_from_owner_biosample_id
    calls = 0

    async def deadlock_on_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise asyncpg.DeadlockDetectedError("probe")
        return await real(*args, **kwargs)

    monkeypatch.setattr(
        routes_biosample, "import_biosample_from_owner_biosample_id", deadlock_on_second
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-retry")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 503, resp.text
    assert resp.headers.get("Retry-After")
    assert not resp.json()["detail"].startswith("row ")


async def test_import_waiting_on_the_owner_lock_past_the_timeout_is_a_503(ctx, postgres_url):
    """Each biosample INSERT takes the owner's advisory lock until commit, shared.
    With that lock held exclusive elsewhere, as a delete of the user holds it,
    both import routes wait past the pool's command timeout and must answer the
    retryable 503, not a 500."""
    from qiita_control_plane.db import get_pool
    from qiita_control_plane.main import app

    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-lockwait")
    field_name = unique_field_name("BulkId")
    holder = await ctx["pool"].acquire()
    short_pool = await get_pool(postgres_url, command_timeout=1)
    saved_pool, app.state.pool = app.state.pool, short_pool
    try:
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute("SELECT pg_advisory_xact_lock($1)", wet_idx)
        single = await ctx["wet"].post(
            URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx),
            json={
                **_bulk_rows(wet_idx, field_name, ["S"])[0],
                "metadata": {BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "not applicable"},
            },
        )
        bulk = await _post_biosamples_bulk(
            ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, field_name, ["B"])
        )
        await holder_tx.rollback()
    finally:
        app.state.pool = saved_pool
        await short_pool.close()
        await ctx["pool"].release(holder)

    assert single.status_code == 503, single.text
    assert single.headers.get("Retry-After")
    assert single.json()["detail"] == routes_biosample._MSG_IMPORT_LOCK_WAIT
    assert bulk.status_code == 503, bulk.text
    assert bulk.headers.get("Retry-After")
    assert bulk.json()["detail"] == routes_biosample._MSG_BULK_IMPORT_INTERRUPTED


@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.DeadlockDetectedError("probe"),
        asyncpg.QueryCanceledError("probe"),
        sample_helpers.TransientWriteRaceError(row_label="probe", slot_summary="probe"),
    ],
    ids=["deadlock", "query-canceled", "write-race"],
)
async def test_bulk_import_phase2_transient_is_a_503(ctx, monkeypatch, exc):
    """A transient failure raised from the phase-2 batched metadata write (a
    deadlock, a lock wait that timed out on the batched statement, or a write that
    lost a race with a concurrent delete) is the batch's, not the row's: the bulk
    import's retryable 503 with a Retry-After, not a 500. Phase 2 is the slow
    statement most likely to hit the pool's command timeout, so it must map
    transients as phase 1 does."""

    async def boom(*args, **kwargs):
        raise exc

    monkeypatch.setattr(routes_biosample, "insert_new_entities_metadata_batch", boom)
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-phase2")
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])
    for row in rows:
        row["metadata"] = {BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "not applicable"}

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 503, resp.text
    assert resp.headers.get("Retry-After")
    assert resp.json()["detail"] == routes_biosample._MSG_BULK_IMPORT_INTERRUPTED


async def test_bulk_import_unexpected_error_names_the_row(ctx, monkeypatch):
    """A failure that is not mapped to an HTTP status stays a 500 with its
    traceback, carrying a note that names the row."""
    real = routes_biosample.import_biosample_from_owner_biosample_id
    calls = 0

    async def fail_on_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("probe")
        return await real(*args, **kwargs)

    monkeypatch.setattr(
        routes_biosample, "import_biosample_from_owner_biosample_id", fail_on_second
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-500")

    with pytest.raises(RuntimeError, match="probe") as caught:
        await _post_biosamples_bulk(
            ctx["wet"], ctx, study_idx, _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])
        )
    assert any("failed at row 1" in note for note in caught.value.__notes__)


async def test_bulk_import_regular_user_no_access_403(ctx):
    """Same access gate as the single import: a regular user with no ADMIN access
    to the study is refused."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bulk-noaccess"
    )
    resp = await _post_biosamples_bulk(
        ctx["user"],
        ctx,
        study_idx,
        [
            {
                "owner_idx": ctx["user_session"]["principal_idx"],
                "owner_biosample_id_field_name": unique_field_name("BulkId"),
                "owner_biosample_id_value": "X",
            }
        ],
    )
    assert resp.status_code == 403, resp.text
    assert "admin" in resp.json()["detail"]


async def test_bulk_import_without_biosample_write_scope_403(ctx, no_biosample_write_client):
    """A PAT that omits biosample:write is rejected before any write."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bulk-noscope"
    )
    resp = await no_biosample_write_client.post(
        URL_BIOSAMPLE_BULK_BY_STUDY.format(study_idx=study_idx),
        json={
            "rows": [
                {
                    "owner_idx": ctx["user_session"]["principal_idx"],
                    "owner_biosample_id_field_name": unique_field_name("BulkId"),
                    "owner_biosample_id_value": "X",
                }
            ],
            "columns": [],
        },
    )
    assert resp.status_code == 403
    assert "biosample:write" in resp.json()["detail"]


async def test_bulk_import_empty_rows_422(ctx):
    """An empty batch is refused by the request model (rows has min_length=1)."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bulk-empty"
    )
    resp = await ctx["wet"].post(
        URL_BIOSAMPLE_BULK_BY_STUDY.format(study_idx=study_idx), json={"rows": [], "columns": []}
    )
    assert resp.status_code == 422, resp.text


def _spy_per_value_writes(monkeypatch) -> list[int]:
    """Count the bulk route's per-value fallback writes (one call per row)."""
    calls: list[int] = []
    real = routes_biosample.write_resolved_metadata_entries

    async def spy(*args, **kwargs):
        calls.append(kwargs["entity_idx"])
        return await real(*args, **kwargs)

    monkeypatch.setattr(routes_biosample, "write_resolved_metadata_entries", spy)
    return calls


async def test_bulk_import_writes_every_rows_metadata_in_one_batch(ctx, monkeypatch):
    """The batched write stores each row's values, local and global, without
    touching the per-value path."""
    per_value = _spy_per_value_writes(monkeypatch)
    study_idx, field_name, field_idx = await _seed_study_with_unique_field(
        ctx, suffix="bulk-batch", unique_in_study=False
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B", "C"])
    for i, row in enumerate(rows):
        row["metadata"] = {
            field_name: f"depth {i}",
            BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "not applicable",
        }

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 201, resp.text
    assert per_value == []
    biosample_idxs = [r["biosample_idx"] for r in resp.json()["results"]]
    stored = await ctx["pool"].fetch(
        "SELECT biosample_idx, value_text FROM qiita.biosample_metadata"
        " WHERE biosample_study_field_idx = $1 ORDER BY biosample_idx",
        field_idx,
    )
    assert [(r["biosample_idx"], r["value_text"]) for r in stored] == [
        (idx, f"depth {i}") for i, idx in enumerate(biosample_idxs)
    ]
    # The global host taxon id (a missing-value marker here) went in too, once per row.
    host = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata m"
        " JOIN qiita.biosample_global_field g ON g.idx = m.global_field_idx"
        " WHERE g.internal_name = $2 AND m.biosample_idx = ANY($1::bigint[])",
        biosample_idxs,
        BIOSAMPLE_FIELD_HOST_TAXON_ID,
    )
    assert host == 3


@pytest.mark.parametrize(
    ("values", "failing_row"),
    [
        (["SAME", "OTHER", "SAME"], 2),
        (["SAME", "SAME", "B", "C", "D"], 1),
        (["A", "B", "C", "D", "E", "F", "A"], 6),
    ],
)
async def test_bulk_import_conflict_found_at_write_falls_back_and_names_the_row(
    ctx, monkeypatch, values, failing_row
):
    """Two rows give the same value to a unique_in_study field. Validation cannot
    see that; the batched INSERT can, and only as an anonymous unique violation.
    The batch rolls back, the rows before the second of the two are found by
    halving and written in batches, and the rows from it on are replayed row by
    row, so the caller gets the per-value diagnosis for that row after one
    per-value write, and nothing is stored."""
    per_value = _spy_per_value_writes(monkeypatch)
    study_idx, field_name, _ = await _seed_study_with_unique_field(
        ctx, suffix=f"bulk-uniqfall-{len(values)}"
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    names = [f"R{i}" for i in range(len(values))]
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), names)
    for row, value in zip(rows, values, strict=True):
        row["metadata"] = {field_name: value}

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"].startswith(
        f"row {failing_row} (counting from 0; owner_biosample_id_value='R{failing_row}'): "
    )
    assert len(per_value) == 1
    links = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    assert links == 0


@pytest.mark.parametrize("disputed", [0, 2, 5])
async def test_bulk_import_row_refused_only_by_the_batch_is_written_and_the_rest_batched(
    ctx, monkeypatch, disputed
):
    """The batch refuses any entries that include one row, the first, a middle or
    the last, while the per-value path accepts it. That row is found by halving
    and written value by value, the rows after it go back to the batch, and every
    row's value is stored."""
    per_value = _spy_per_value_writes(monkeypatch)
    real_batch = routes_biosample.insert_new_entities_metadata_batch

    async def refuse_disputed_row(*args, entries, **kwargs):
        if any(value == f"depth {disputed}" for _, resolved in entries for _, value in resolved):
            return False
        return await real_batch(*args, entries=entries, **kwargs)

    monkeypatch.setattr(routes_biosample, "insert_new_entities_metadata_batch", refuse_disputed_row)
    study_idx, field_name, field_idx = await _seed_study_with_unique_field(
        ctx, suffix=f"bulk-disagree-{disputed}", unique_in_study=False
    )
    wet_idx = ctx["wet_session"]["principal_idx"]
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), [f"R{i}" for i in range(6)])
    for i, row in enumerate(rows):
        row["metadata"] = {field_name: f"depth {i}"}

    resp = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, rows)
    assert resp.status_code == 201, resp.text
    biosample_idxs = [r["biosample_idx"] for r in resp.json()["results"]]
    stored = await ctx["pool"].fetch(
        "SELECT biosample_idx, value_text FROM qiita.biosample_metadata"
        " WHERE biosample_study_field_idx = $1 ORDER BY biosample_idx",
        field_idx,
    )
    assert (per_value, [(r["biosample_idx"], r["value_text"]) for r in stored]) == (
        [biosample_idxs[disputed]],
        [(idx, f"depth {i}") for i, idx in enumerate(biosample_idxs)],
    )


# ---------------------------------------------------------------------------
# Bulk import — the pre-approval report and the approval code
# ---------------------------------------------------------------------------

_WRONG_APPROVAL_CODE = "0" * BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH
_EMPTY_BULK_REPORT = {
    "global_field_columns": [],
    "study_field_columns": [],
    "new_study_local_field_columns": [],
    "blank_cells": [],
    "blank_attribute_cells": [],
    "empty_columns": [],
    "new_owner_biosample_id_field": None,
}


async def _seed_bulk_report_study(ctx, *, suffix: str) -> tuple[int, dict, str]:
    """Seed a wet-owned study carrying one purely-local text field, plus one global
    text field. Returns (study_idx, the global field's names and idx, the local
    field's display_name)."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix=suffix)
    token = secrets.token_hex(4)
    global_field = {"display_name": f"Field {token}", "internal_name": f"field_{token}"}
    global_field["idx"] = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=global_field["internal_name"],
        display_name=global_field["display_name"],
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"]["biosample_global_field"].append(global_field["idx"])
    local_name = unique_field_name("Local")
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=local_name,
        created_by_idx=wet_idx,
    )
    return study_idx, global_field, local_name


def _named_like_global_detail(column: str, internal_name: str) -> str:
    """Return the 422 detail for a new column named like a global's display_name."""
    return (
        f"column {column!r} would become a new study-local field with the same name as"
        f" a global field; rename it to the global field's internal_name {internal_name!r},"
        " or link it to that global field with create-field"
    )


def _new_owner_field(rows: list[dict], near_matches: list[dict] | None = None) -> dict:
    """Return the report entry for the owner-biosample-id field that `rows` name,
    as a field the import would create."""
    return {
        "column": rows[0]["owner_biosample_id_field_name"],
        "near_matches": near_matches or [],
    }


async def _bulk_study_counts(ctx, study_idx: int) -> tuple[int, int]:
    """Return the number of biosample links and of study fields on study_idx."""
    links = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )
    fields = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_study_field WHERE study_idx = $1", study_idx
    )
    return links, fields


@pytest.mark.parametrize(
    ("matched_on", "global_internal_names"),
    [("display_name", False), ("internal_name", True)],
)
async def test_import_biosamples_bulk_preview(ctx, matched_on, global_internal_names):
    """Tests the case where a file with metadata and attribute columns is sent
    without an approval code: the route answers 409 with the report of how each
    column would be used, in the run's global namespace, and creates nothing."""
    study_idx, global_field, local_name = await _seed_bulk_report_study(
        ctx, suffix=f"bulk-preview-{matched_on}"
    )
    global_column = global_field[matched_on]
    new_column = global_field["display_name"].replace("Field", "Fild")
    empty_column = unique_field_name("Empty")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A", "B"])
    rows[0]["metadata"] = {global_column: "g0", local_name: "l0", new_column: "n0"}
    rows[1]["metadata"] = {global_column: "g1", new_column: "n1"}
    rows[0]["matrix_tube_id"] = unique_matrix_tube_id()
    for row in rows:
        row["global_internal_names"] = global_internal_names
    payload = {
        "rows": rows,
        "columns": [global_column, local_name, new_column, empty_column, "matrix_tube_id"],
    }

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    report = {
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "global_field_columns": [
            {
                "column": global_column,
                "matched_on": matched_on,
                "internal_name": global_field["internal_name"],
                "display_name": global_field["display_name"],
                "data_type": FieldDataType.TEXT,
            }
        ],
        "study_field_columns": [
            {
                "column": local_name,
                "data_type": FieldDataType.TEXT,
                "linked_global_internal_name": None,
            }
        ],
        "new_study_local_field_columns": [
            {
                "column": new_column,
                "near_matches": [
                    {
                        "name": global_field["display_name"],
                        "source": "global",
                        "name_kind": "display_name",
                    },
                    {
                        "name": global_field["internal_name"],
                        "source": "global",
                        "name_kind": "internal_name",
                    },
                ],
            }
        ],
        "blank_cells": [{"column": local_name, "blank_count": 1, "row_count": 2}],
        "blank_attribute_cells": [{"column": "matrix_tube_id", "blank_count": 1, "row_count": 2}],
        "empty_columns": [empty_column],
    }
    code = detail["approval_code"]
    message = f"nothing was created: this file needs approval. If every column in the report is used as you intend, approve by resending with approval_code {code}. If not, change the file and send it again for a new report."  # noqa: E501
    assert detail == {"message": message, "approval_code": code, "report": report}
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_approval_code_matches(ctx):
    """Tests the case where a file is resent with the approval code of its report:
    every row is created."""
    study_idx, global_field, local_name = await _seed_bulk_report_study(ctx, suffix="bulk-approved")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A", "B"])
    rows[0]["metadata"] = {global_field["display_name"]: "g0", local_name: "l0"}
    rows[1]["metadata"] = {global_field["display_name"]: "g1"}
    payload = {"rows": rows, "columns": [global_field["display_name"], local_name]}
    preview = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)
    assert preview.status_code == 409, preview.text
    approved_payload = {**payload, "approval_code": preview.json()["detail"]["approval_code"]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, approved_payload)

    assert resp.status_code == 201, resp.text
    links, _ = await _bulk_study_counts(ctx, study_idx)
    assert links == 2


@pytest.mark.parametrize(
    "transient_error",
    [
        asyncpg.DeadlockDetectedError("probe"),
        TimeoutError(),
        asyncpg.QueryCanceledError("probe"),
        sample_helpers.TransientWriteRaceError(row_label="probe", slot_summary="probe"),
    ],
    ids=["deadlock", "timeout", "query-canceled", "write-race"],
)
async def test_import_biosamples_bulk_new_field_transient_error(ctx, monkeypatch, transient_error):
    """Tests the case where creating an approved file's new fields is interrupted
    by a deadlock, a lock wait past the timeout, or a write race (which the field
    helper maps to its own 503): the route answers the batch's retryable 503 with
    Retry-After, and nothing is created."""
    study_idx, _, _ = await _seed_bulk_report_study(ctx, suffix="bulk-new-field-transient")
    new_column = unique_field_name("New")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {new_column: "n0"}
    payload = {"rows": rows, "columns": [new_column]}
    preview = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)
    assert preview.status_code == 409, preview.text
    approved_payload = {**payload, "approval_code": preview.json()["detail"]["approval_code"]}

    async def _interrupted(*args, **kwargs):
        raise transient_error

    # The field's INSERT fails, so `create_and_map_study_field`'s own mapping runs.
    monkeypatch.setattr(route_helpers, "create_study_field_and_read_back", _interrupted)

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, approved_payload)

    expected_detail = routes_biosample._MSG_BULK_IMPORT_INTERRUPTED
    outcome = (resp.status_code, resp.json(), resp.headers.get("Retry-After"))
    assert outcome == (503, {"detail": expected_detail}, "1")
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_approval_code_stale(ctx):
    """Tests the case where the study's fields change between the report and the
    approved run: the old code no longer matches, so the route answers with the new
    report and a new code, and creates nothing."""
    study_idx, _, _ = await _seed_bulk_report_study(ctx, suffix="bulk-stale")
    new_column = unique_field_name("New")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {new_column: "n0"}
    payload = {"rows": rows, "columns": [new_column]}
    preview = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)
    assert preview.status_code == 409, preview.text
    old_code = preview.json()["detail"]["approval_code"]
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=new_column,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_bulk_payload(
        ctx["wet"], ctx, study_idx, {**payload, "approval_code": old_code}
    )

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "study_field_columns": [
            {
                "column": new_column,
                "data_type": FieldDataType.TEXT,
                "linked_global_internal_name": None,
            }
        ],
    }
    code = detail["approval_code"]
    message = f"nothing was created. Approval code {old_code} does not match the file's current report. If every column in the current report is used as you intend, approve by resending with approval_code {code}. If not, change the file and send it again for a new report."  # noqa: E501
    assert detail == {"message": message, "approval_code": code, "report": report}
    assert detail["approval_code"] != old_code
    assert await _bulk_study_counts(ctx, study_idx) == (0, 2)


async def test_import_biosamples_bulk_approval_code_wrong(ctx):
    """Tests the case where a file is sent with a code that no report issued: the
    route answers with the report and the same code that a request without one
    gets, and creates nothing."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-wrong-code")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {global_field["display_name"]: "g0"}
    payload = {"rows": rows, "columns": [global_field["display_name"]]}
    preview = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)
    assert preview.status_code == 409, preview.text
    code = preview.json()["detail"]["approval_code"]

    resp = await _post_bulk_payload(
        ctx["wet"], ctx, study_idx, {**payload, "approval_code": _WRONG_APPROVAL_CODE}
    )

    assert resp.status_code == 409, resp.text
    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "global_field_columns": [
            {
                "column": global_field["display_name"],
                "matched_on": "display_name",
                "internal_name": global_field["internal_name"],
                "display_name": global_field["display_name"],
                "data_type": FieldDataType.TEXT,
            }
        ],
    }
    message = f"nothing was created. Approval code {_WRONG_APPROVAL_CODE} does not match the file's current report. If every column in the current report is used as you intend, approve by resending with approval_code {code}. If not, change the file and send it again for a new report."  # noqa: E501
    assert resp.json()["detail"] == {"message": message, "approval_code": code, "report": report}
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_preview_attribute_named_metadata_column(ctx):
    """Tests the case where the rows carry a column named like a biosample
    attribute only as a metadata key, one row leaving it blank: it is reported as
    the study field of that name, its blank cell as metadata, and the approved run
    creates the rows."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="bulk-attr-named")
    await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name="matrix_tube_id",
        created_by_idx=wet_idx,
    )
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A", "B"])
    rows[0]["metadata"] = {"matrix_tube_id": "rack 3"}
    payload = {"rows": rows, "columns": ["matrix_tube_id"]}

    preview = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    assert preview.status_code == 409, preview.text
    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "study_field_columns": [
            {
                "column": "matrix_tube_id",
                "data_type": FieldDataType.TEXT,
                "linked_global_internal_name": None,
            }
        ],
        "blank_cells": [{"column": "matrix_tube_id", "blank_count": 1, "row_count": 2}],
    }
    assert preview.json()["detail"]["report"] == report
    approved_payload = {**payload, "approval_code": preview.json()["detail"]["approval_code"]}
    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, approved_payload)
    assert resp.status_code == 201, resp.text


async def test_import_biosamples_bulk_creates_new_column_fields(ctx):
    """Tests the case where an approved file has a column that names no field, a
    column blank in every row, and a global column: the new column becomes a
    purely-local text field with every other attribute at its default, and holds
    each row's value; the empty column gets no field."""
    study_idx, global_field, local_name = await _seed_bulk_report_study(
        ctx, suffix="bulk-new-fields"
    )
    id_field = unique_field_name("BulkId")
    new_column = unique_field_name("New")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], id_field, ["A", "B"])
    for i, row in enumerate(rows):
        row["metadata"] = {new_column: f"n{i}", global_field["display_name"]: f"g{i}"}
    columns = [new_column, unique_field_name("Empty"), global_field["display_name"]]
    payload = {"rows": rows, "columns": columns}

    resp = await _post_bulk_payload_approved(ctx["wet"], ctx, study_idx, payload)

    assert resp.status_code == 201, resp.text
    fields = await ctx["pool"].fetch(
        "SELECT display_name, biosample_global_field_idx, data_type::text, required,"
        " description, tier_override::text, unique_in_study"
        " FROM qiita.biosample_study_field"
        " WHERE study_idx = $1 AND display_name <> ALL($2::text[]) ORDER BY display_name",
        study_idx,
        [id_field, local_name],
    )
    expected_fields = sorted(
        [
            {
                "display_name": new_column,
                "biosample_global_field_idx": None,
                "data_type": FieldDataType.TEXT,
                "required": False,
                "description": None,
                "tier_override": None,
                "unique_in_study": False,
            },
            {
                "display_name": global_field["display_name"],
                "biosample_global_field_idx": global_field["idx"],
                "data_type": None,
                "required": None,
                "description": None,
                "tier_override": None,
                "unique_in_study": False,
            },
        ],
        key=lambda field: field["display_name"],
    )
    assert [dict(field) for field in fields] == expected_fields
    biosample_idxs = [result["biosample_idx"] for result in resp.json()["results"]]
    stored = await ctx["pool"].fetch(
        "SELECT m.biosample_idx, m.value_text FROM qiita.biosample_metadata m"
        " JOIN qiita.biosample_study_field f ON f.idx = m.biosample_study_field_idx"
        " WHERE f.study_idx = $1 AND f.display_name = $2 ORDER BY m.biosample_idx",
        study_idx,
        new_column,
    )
    expected_stored = [(idx, f"n{i}") for i, idx in enumerate(biosample_idxs)]
    assert [(r["biosample_idx"], r["value_text"]) for r in stored] == expected_stored


async def test_import_biosamples_bulk_new_column_fields_roll_back(ctx):
    """Tests the case where an approved run creates a field for a new column and
    a later row then fails: the batch rolls back, the created field with it, and
    the study is left with only the field it had before."""
    study_idx, _, _ = await _seed_bulk_report_study(ctx, suffix="bulk-new-fields-rollback")
    new_column = unique_field_name("New")
    rows = _bulk_rows(
        ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A", "not applicable"]
    )
    for row in rows:
        row["metadata"] = {new_column: "n"}
    payload = {"rows": rows, "columns": [new_column]}

    resp = await _post_bulk_payload_approved(ctx["wet"], ctx, study_idx, payload)

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"].startswith(
        "row 1 (counting from 0; owner_biosample_id_value='not applicable'): "
    )
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


@pytest.mark.parametrize(
    ("attribute_column", "approval_code"),
    [(False, None), (True, None), (False, _WRONG_APPROVAL_CODE)],
    ids=["no-columns", "filled-attribute-column", "code-ignored"],
)
async def test_import_biosamples_bulk_no_report(ctx, attribute_column, approval_code):
    """Tests the case where a file's report would be empty (an existing
    owner-biosample-id field, and no other columns or only attribute columns with
    every cell filled): the rows are created on the first call, and an approval code
    sent with it is ignored."""
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bulk-no-report"
    )
    owner_field = unique_field_name("BulkId")
    first_rows = _bulk_rows(ctx["wet_session"]["principal_idx"], owner_field, ["Z"])
    first = await _post_biosamples_bulk(ctx["wet"], ctx, study_idx, first_rows)
    assert first.status_code == 201, first.text
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], owner_field, ["A", "B"])
    if attribute_column:
        for row in rows:
            row["matrix_tube_id"] = unique_matrix_tube_id()
    payload = {"rows": rows, "columns": _bulk_columns(rows)}
    if approval_code is not None:
        payload["approval_code"] = approval_code

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    assert resp.status_code == 201, resp.text
    links, _ = await _bulk_study_counts(ctx, study_idx)
    assert links == 3


async def test_import_biosamples_bulk_preview_new_owner_field(ctx):
    """Tests the case where a file with no other columns names an
    owner-biosample-id field that the study lacks but that resembles one of its
    fields: the route answers with a report naming the field it would create, with
    the near match, and creates nothing."""
    study_idx, _, local_name = await _seed_bulk_report_study(ctx, suffix="bulk-new-owner")
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], local_name[:-1], ["A"])
    payload = {"rows": rows, "columns": []}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    near_match = {"name": local_name, "source": "study", "name_kind": "display_name"}
    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows, [near_match]),
    }
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["report"] == report
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


@pytest.mark.parametrize("unusable", ["linked", "not-text", "not-unique"])
async def test_import_biosamples_bulk_preview_existing_owner_field_unusable(ctx, unusable):
    """Tests the case where a file names an existing owner-biosample-id field that
    cannot hold owner names (linked to a global field, not text, or not unique in
    the study): the request is refused with the 409 that the approved run would
    give, not a report, and nothing is created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-owner-unusable")
    wet_idx = ctx["wet_session"]["principal_idx"]
    owner_field = unique_field_name("Owner")
    if unusable == "linked":
        await seed_globally_linked_study_field(
            ctx["pool"],
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=global_field["idx"],
            display_name=owner_field,
            created_by_idx=wet_idx,
        )
    else:
        await seed_local_study_field(
            ctx["pool"],
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=owner_field,
            created_by_idx=wet_idx,
            data_type=FieldDataType.NUMERIC if unusable == "not-text" else FieldDataType.TEXT,
        )
    rows = _bulk_rows(wet_idx, owner_field, ["A"])
    payload = {"rows": rows, "columns": []}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    expected_details = {
        "linked": f"owner_biosample_id_field_name {owner_field!r} is already bound to a"
        " global field on this study",
        "not-text": f"owner_biosample_id_field_name {owner_field!r} does not store text"
        " (data_type is 'numeric'); name a different field",
        "not-unique": f"owner_biosample_id_field_name {owner_field!r} does not declare its"
        " values unique within this study; make it unique or name a different field",
    }
    assert (resp.status_code, resp.json()["detail"]) == (409, expected_details[unusable])
    assert await _bulk_study_counts(ctx, study_idx) == (0, 2)


@pytest.mark.parametrize("global_internal_names", [False, True], ids=["display", "internal"])
async def test_import_biosamples_bulk_preview_owner_field_named_like_global(
    ctx, global_internal_names
):
    """Tests the case where a file names a new owner-biosample-id field with a
    global field's display_name, under either naming setting: the request is
    refused with a 422, not a report, and nothing is created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-owner-global")
    owner_field = global_field["display_name"]
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], owner_field, ["A"])
    rows[0]["global_internal_names"] = global_internal_names
    payload = {"rows": rows, "columns": []}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    expected_detail = (
        f"owner_biosample_id_field_name {owner_field!r} would become a new study-local"
        " field with the same name as a global field; choose a different name"
    )
    assert (resp.status_code, resp.json()["detail"]) == (422, expected_detail)
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_preview_classification_error(ctx):
    """Tests the case where two columns of a file resolve to one global field: the
    request without an approval code is refused with the classification's 422, not
    a report, and nothing is created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-preview-err")
    alias = unique_field_name("Alias")
    await seed_globally_linked_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        global_field_idx=global_field["idx"],
        display_name=alias,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {global_field["display_name"]: "g0", alias: "a0"}
    payload = {"rows": rows, "columns": [global_field["display_name"], alias]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    expected_detail = (
        f"metadata fields {[global_field['display_name'], alias]!r}"
        " all resolve to the same global field"
    )
    assert (resp.status_code, resp.json()["detail"]) == (422, expected_detail)
    assert await _bulk_study_counts(ctx, study_idx) == (0, 2)


async def test_import_biosamples_bulk_preview_new_column_named_like_global(ctx):
    """Tests the case where, under internal names, one column fills a global field
    and another would become a new study-local field named like that global's
    display_name: the request is refused with a 422, not a report, and nothing is
    created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-new-like-global")
    global_column, new_column = global_field["internal_name"], global_field["display_name"]
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {global_column: "g0", new_column: "n0"}
    rows[0]["global_internal_names"] = True
    payload = {"rows": rows, "columns": [global_column, new_column]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    expected_detail = _named_like_global_detail(new_column, global_field["internal_name"])
    assert (resp.status_code, resp.json()["detail"]) == (422, expected_detail)
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_preview_lone_column_named_like_global(ctx):
    """Tests the case where, under internal names, a file's only column is named
    like a global field's display_name and no column fills that global: the
    request is refused with a 422, not a report, and nothing is created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-lone-like-global")
    new_column = global_field["display_name"]
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {new_column: "n0"}
    rows[0]["global_internal_names"] = True
    payload = {"rows": rows, "columns": [new_column]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    expected_detail = _named_like_global_detail(new_column, global_field["internal_name"])
    assert (resp.status_code, resp.json()["detail"]) == (422, expected_detail)
    assert await _bulk_study_counts(ctx, study_idx) == (0, 1)


async def test_import_biosamples_bulk_preview_linked_study_field(ctx):
    """Tests the case where a column names a study field linked to a global field:
    the report lists it among the study-field columns with the linked global's
    internal_name."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-linked-field")
    alias = unique_field_name("Alias")
    await seed_globally_linked_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        global_field_idx=global_field["idx"],
        display_name=alias,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    rows = _bulk_rows(ctx["wet_session"]["principal_idx"], unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {alias: "a0"}
    payload = {"rows": rows, "columns": [alias]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "study_field_columns": [
            {
                "column": alias,
                "data_type": FieldDataType.TEXT,
                "linked_global_internal_name": global_field["internal_name"],
            }
        ],
    }
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["report"] == report


@pytest.mark.parametrize("linked_to_other_global", [False, True], ids=["local", "other-global"])
async def test_import_biosamples_bulk_preview_global_name_taken(ctx, linked_to_other_global):
    """Tests the case where, under internal names, a column fills a global field
    whose display_name the study already uses for a field not linked to that
    global (purely local, or linked to another global): the request is refused
    with a 422 naming the column, not a report, and nothing is created."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-name-taken")
    wet_idx = ctx["wet_session"]["principal_idx"]
    if linked_to_other_global:
        other_global_idx = await seed_biosample_global_field(
            ctx["pool"],
            internal_name=f"other_{secrets.token_hex(4)}",
            display_name=f"Other {secrets.token_hex(4)}",
            data_type=FieldDataType.TEXT,
            created_by_idx=SYSTEM_PRINCIPAL_IDX,
        )
        ctx["created"]["biosample_global_field"].append(other_global_idx)
        await seed_globally_linked_study_field(
            ctx["pool"],
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=other_global_idx,
            display_name=global_field["display_name"],
            created_by_idx=wet_idx,
        )
    else:
        await seed_local_study_field(
            ctx["pool"],
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=global_field["display_name"],
            created_by_idx=wet_idx,
        )
    global_column = global_field["internal_name"]
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {global_column: "g0"}
    rows[0]["global_internal_names"] = True
    payload = {"rows": rows, "columns": [global_column]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    conflict = (
        "a field of that name bound to a different global field"
        if linked_to_other_global
        else "a purely-local field of that name"
    )
    expected_detail = (
        f"metadata field {global_column!r} fills global field"
        f" {global_field['display_name']!r}, but this study already has {conflict}"
    )
    assert (resp.status_code, resp.json()["detail"]) == (422, expected_detail)
    assert await _bulk_study_counts(ctx, study_idx) == (0, 2)


async def test_import_biosamples_bulk_preview_global_name_held_by_same_global(ctx):
    """Tests the case where, under internal names, a column fills a global field
    whose display_name the study already uses for a field linked to that same
    global: the route answers with a report, not a refusal."""
    study_idx, global_field, _ = await _seed_bulk_report_study(ctx, suffix="bulk-name-same")
    wet_idx = ctx["wet_session"]["principal_idx"]
    await seed_globally_linked_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        global_field_idx=global_field["idx"],
        display_name=global_field["display_name"],
        created_by_idx=wet_idx,
    )
    global_column = global_field["internal_name"]
    rows = _bulk_rows(wet_idx, unique_field_name("BulkId"), ["A"])
    rows[0]["metadata"] = {global_column: "g0"}
    rows[0]["global_internal_names"] = True
    payload = {"rows": rows, "columns": [global_column]}

    resp = await _post_bulk_payload(ctx["wet"], ctx, study_idx, payload)

    report = {
        **_EMPTY_BULK_REPORT,
        "new_owner_biosample_id_field": _new_owner_field(rows),
        "global_field_columns": [
            {
                "column": global_column,
                "matched_on": "internal_name",
                "internal_name": global_field["internal_name"],
                "display_name": global_field["display_name"],
                "data_type": FieldDataType.TEXT,
            }
        ],
    }
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["report"] == report


def test__bulk_import_approval_code():
    """Tests the case where the same report is coded for different studies and
    global namespaces: the code is a fixed-length hex string that is the same for
    equal inputs and differs when the study or the namespace differs."""
    report = BiosampleBulkImportReport.model_validate(
        {**_EMPTY_BULK_REPORT, "empty_columns": ["Empty"]}
    )
    code = partial(routes_biosample._bulk_import_approval_code, report)

    codes = [
        code(study_idx=1, global_internal_names=False),
        code(study_idx=1, global_internal_names=False),
        code(study_idx=2, global_internal_names=False),
        code(study_idx=1, global_internal_names=True),
    ]

    assert re.fullmatch(f"[0-9a-f]{{{BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH}}}", codes[0])
    assert (codes[0] == codes[1], len(set(codes))) == (True, 3)

"""Integration tests for the sequenced-sample composer route:

  POST /api/v1/sequencing-run/{run_idx}/sequenced-pool/{pool_idx}/sequenced-sample

Exercises happy paths (single-study and multi-study via primary +
secondary), the scope guard, the caller-creator guard on the path's
sequenced_pool (`require_caller_owns_pool`, wet_lab_admin+ bypass),
the body-level multi-study admin-access check
(`caller_tiers_with_admin_on` — every listed study must
admit the caller at Tier.ADMIN, owner / wet_lab_admin+ bypass),
Pydantic body validation including the primary-in-secondary rejection,
the (run, pool) path-consistency 422, owner eligibility 422,
unknown-metadata-field 422, missing biosample-link 422, duplicate
sequenced_pool_item_id 409, and full transaction rollback on
trigger-raised failures. Also covers the import route's sequencing_run
advisory-lock critical section: the staged-roster 409, the lock-timeout
503, lock serialization against a held key, and a native insert landing
in the roster a concurrent staging read produces. The `/run` redrive of a
download-ena-study ticket is covered here too, as it reuses the roster and
download-ticket seed helpers.
"""

import asyncio
import json
import secrets
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.api_paths import (
    URL_SEQUENCED_POOL_BY_STUDY,
    URL_SEQUENCED_SAMPLE_BY_IDX,
    URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX,
    URL_SEQUENCED_SAMPLE_FROM_RUN,
    URL_SEQUENCED_SAMPLE_LIST_BY_POOL,
    URL_SEQUENCED_SAMPLE_LIST_BY_RUN,
    URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL,
    URL_SEQUENCED_SAMPLE_LIST_BY_STUDY,
    URL_SEQUENCED_SAMPLE_METADATA_BY_STUDY,
    URL_WORK_TICKET_RUN,
)
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole, TokenOrigin
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    ComputeTarget,
    FailureType,
    FieldDataType,
    Platform,
    ScopeTargetKind,
    StepHandleWire,
    StepProgressState,
    StepStatus,
    StepStatusWire,
    Tier,
    WorkTicketFailureStage,
    WorkTicketState,
)

from qiita_control_plane import step_progress
from qiita_control_plane.cli._common import CLI_HTTP_TIMEOUT_SECONDS
from qiita_control_plane.db import LOCK_WAIT_TIMEOUT_MS
from qiita_control_plane.ena_import.submit import DOWNLOAD_ENA_STUDY_ACTION_VERSION
from qiita_control_plane.main import app
from qiita_control_plane.repositories import INT4_MASK
from qiita_control_plane.repositories._sample_helpers import (
    _get_or_create_globally_linked_study_field,
)
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.sequence_range import mint_sequence_range
from qiita_control_plane.repositories.sequencing_run import POOL_RESOLVE_LOCK_CLASS
from qiita_control_plane.routes import _helpers as route_helpers
from qiita_control_plane.routes import sequenced_sample as sequenced_sample_routes
from qiita_control_plane.runner import ENA_RUN_MAP_BINDING, _stage_ena_run_roster, run_workflow
from qiita_control_plane.testing.db_seeds import (
    NCBI_TAXONOMY_HUMAN_TERM_ID,
    delete_action_if_created,
    fetch_missing_value_reason_idx,
    fetch_ncbi_taxonomy_term,
    fetch_seeded_metagenome_term,
    retire_biosample,
    retire_prep_sample_to_study_link,
    seed_action_if_absent,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_host_filter_profile,
    seed_host_reference,
    seed_local_metadata_value,
    seed_local_study_field,
    seed_prep_sample_global_field,
    seed_user_principal,
    set_study_default_tier,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.postgres import until_advisory_lock_awaited
from qiita_control_plane.testing.unique_names import unique_accession, unique_ena_accession
from qiita_control_plane.workspace import (
    STEP_MANIFEST_FILENAME,
    step_attempt_dir,
    step_output_dir,
    ticket_workspace,
)

from .conftest import (
    OWNER_INELIGIBILITY_KINDS,
    IneligibilityKind,
    _grant_study_access,
    _seed_study,
    assert_owner_ineligibility_422,
    assert_submission_error_cleared_on_new_attempt,
    resolve_ineligible_owner_idx,
    unique_instrument_id,
)

pytestmark = pytest.mark.db


_SEED_PREFIX = "ss-route"
_ELIGIBILITY_DETAIL = "owner is not eligible to own prep samples"


def _unique_item_id(prefix: str = "ITEM") -> str:
    return f"{prefix}-{secrets.token_hex(6)}"


# ---------------------------------------------------------------------------
# Teardown
# ---------------------------------------------------------------------------


async def _cleanup_tracked(pool, created: dict) -> None:
    """Drop the work tickets, then the sample entity graph, then everything the
    sweep does not own."""
    # work_ticket's PK is work_ticket_idx (not idx), so delete_idxs does not apply.
    await pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
        created["work_ticket"],
    )
    await teardown_entity_graph(
        pool,
        study_idxs=created["study"],
        biosample_idxs=created["biosample"],
        prep_sample_idxs=created["prep_sample"],
    )
    # host_filter_profile FKs the reference with ON DELETE RESTRICT, so the
    # profiles must go before the references they point at, just below.
    await delete_idxs(pool, "host_filter_profile", created["host_filter_profile"])
    # The reference PK is reference_idx (not idx), so delete_idxs does not apply.
    if created["reference"]:
        await pool.execute(
            "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
            created["reference"],
        )
    await delete_idxs(pool, "sequenced_pool", created["sequenced_pool"])
    await delete_idxs(pool, "sequencing_run", created["sequencing_run"])
    # Both are referenced only by metadata and study-field rows the sweep removed.
    await delete_idxs(pool, "prep_sample_global_field", created["prep_sample_global_field"])
    await delete_idxs(pool, "missing_value_reason", created["missing_value_reason"])
    await teardown_principals(
        pool, created["user_principals"] + created["service_account_principals"]
    )


# ---------------------------------------------------------------------------
# Per-test ctx fixture
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture: route-keyed clients plus a `created` tracker.

    Also seeds the download-ena-study action row
    that a staged-roster work_ticket FKs, and removes it afterwards iff
    this test created it."""
    created: dict = {
        "work_ticket": [],
        "host_filter_profile": [],
        "reference": [],
        "prep_sample": [],
        "sequenced_pool": [],
        "sequencing_run": [],
        "biosample": [],
        "study": [],
        "prep_sample_global_field": [],
        "missing_value_reason": [],
        "user_principals": [],
        "service_account_principals": [],
    }
    download_action_created = await seed_action_if_absent(
        role_keyed_clients["pool"],
        action_id=DOWNLOAD_ENA_STUDY_ACTION_ID,
        version=DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        target_kind=ScopeTargetKind.SEQUENCED_POOL.value,
    )
    yield {**role_keyed_clients, "created": created}
    await _cleanup_tracked(role_keyed_clients["pool"], created)
    await delete_action_if_created(
        role_keyed_clients["pool"],
        action_id=DOWNLOAD_ENA_STUDY_ACTION_ID,
        version=DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        created=download_action_created,
    )


# ---------------------------------------------------------------------------
# Test-local seed helpers
# ---------------------------------------------------------------------------


async def _seed_biosample_linked_to_study(ctx, *, owner_idx: int, study_idx: int) -> int:
    """Insert a biosample owned by `owner_idx`, link it (non-retired) to the
    study, and track both rows. The biosample-to-study link is required by
    the prep_sample_to_study_reject_without_biosample_link trigger.
    """
    bs_idx = await seed_biosample(ctx["pool"], owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(bs_idx)
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=study_idx,
        created_by_idx=owner_idx,
    )
    return bs_idx


async def _seed_run_and_pool(
    ctx, suffix: str, *, created_by_idx: int | None = None
) -> tuple[int, int]:
    """Insert one sequencing_run and one sequenced_pool attached to it;
    track both. Returns (run_idx, pool_idx). Both rows take the same
    creator; defaults to the wet_lab_admin session principal when
    `created_by_idx` is omitted, so existing callers see no behavior
    change. Pass the regular_user session principal_idx to exercise
    the new caller-creator semantics on the pool / sample routes."""
    creator = created_by_idx if created_by_idx is not None else ctx["wet_session"]["principal_idx"]
    run_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        unique_instrument_id(suffix),
        creator,
    )
    ctx["created"]["sequencing_run"].append(run_idx)
    pool_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequenced_pool"
        " (sequencing_run_idx, run_preflight_blob, run_preflight_filename, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        run_idx,
        b"\x00\x01\x02",
        f"preflight-{suffix}.sqlite",
        creator,
    )
    ctx["created"]["sequenced_pool"].append(pool_idx)
    return run_idx, pool_idx


async def _fetch_prep_protocol_idx(ctx, name: str = "short_read_metagenomics") -> int:
    """Resolve a seeded prep_protocol idx by name."""
    return await ctx["pool"].fetchval("SELECT idx FROM qiita.prep_protocol WHERE name = $1", name)


async def _post_sequenced_sample(client, ctx, run_idx, pool_idx, **body):
    """POST the composer route; on 201, track every row the composer wrote."""
    resp = await client.post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        ),
        json=body,
    )
    if resp.status_code == 201:
        ps_idx = resp.json()["prep_sample_idx"]
        ctx["created"]["prep_sample"].append(ps_idx)
    return resp


# ===========================================================================
# Happy paths
# ===========================================================================


async def test_import_sequenced_sample_from_run_wet_lab_admin_minimal(ctx):
    # Single study, no metadata, no accessions. Verifies the prep_sample,
    # sequenced_sample, and prep_sample_to_study rows all land and that
    # the response shape matches the model.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "wet-min")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="min")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    item_id = _unique_item_id("WET-MIN")

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    expected = {
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning idx values.
        "prep_sample_idx": rj["prep_sample_idx"],
        "sequenced_sample_idx": rj["sequenced_sample_idx"],
    }
    assert rj == expected

    # Verify the rows landed with the expected linkage.
    ps_row = await ctx["pool"].fetchrow(
        "SELECT biosample_idx, owner_idx, prep_protocol_idx, processing_kind,"
        " created_by_idx FROM qiita.prep_sample WHERE idx = $1",
        rj["prep_sample_idx"],
    )
    expected_ps_row = {
        "biosample_idx": bs_idx,
        "owner_idx": ctx["wet_session"]["principal_idx"],
        "prep_protocol_idx": protocol_idx,
        "processing_kind": "sequenced",
        "created_by_idx": ctx["wet_session"]["principal_idx"],
    }
    assert dict(ps_row) == expected_ps_row

    ss_row = await ctx["pool"].fetchrow(
        "SELECT prep_sample_idx, sequenced_pool_idx, sequenced_pool_item_id,"
        " processing_kind, ena_experiment_accession, ena_run_accession"
        " FROM qiita.sequenced_sample WHERE idx = $1",
        rj["sequenced_sample_idx"],
    )
    expected_ss_row = {
        "prep_sample_idx": rj["prep_sample_idx"],
        "sequenced_pool_idx": pool_idx,
        "sequenced_pool_item_id": item_id,
        "processing_kind": "sequenced",
        "ena_experiment_accession": None,
        "ena_run_accession": None,
    }
    assert dict(ss_row) == expected_ss_row


async def test_import_sequenced_sample_rejects_host_references(ctx):
    # Host references are not a sample-creation property — they parameterize the
    # read mask and are supplied at human-filter submission. The create request
    # forbids unknown keys, so a stray host-ref key is rejected (422) and never
    # reaches a column (the columns no longer exist).
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "wet-host")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="host")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("WET-HOST"),
        primary_study_idx=study_idx,
        host_rype_reference_idx=7,
    )
    assert resp.status_code == 422, resp.text


async def test_import_sequenced_sample_from_run_with_metadata(ctx):
    # Happy path that exercises the metadata path against a seeded global
    # field (alias). Verifies the row count, the prep_sample_study_field
    # created flag, and the value_text round-trip.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "wet-meta")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="meta")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    item_id = _unique_item_id("WET-META")

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
        metadata={"Design description": "amp-001", "Title": "Wet-lab amplicon prep 001"},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()

    # Verify the two metadata rows landed with the right text values.
    # The join through prep_sample_study_field implicitly proves both
    # field rows were created on this fresh study.
    rows = await ctx["pool"].fetch(
        "SELECT psf.display_name, psm.value_text"
        " FROM qiita.prep_sample_metadata psm"
        " JOIN qiita.prep_sample_study_field psf"
        "   ON psf.idx = psm.prep_sample_study_field_idx"
        " WHERE psm.prep_sample_idx = $1"
        " ORDER BY psf.display_name",
        rj["prep_sample_idx"],
    )
    assert [(r["display_name"], r["value_text"]) for r in rows] == [
        ("Design description", "amp-001"),
        ("Title", "Wet-lab amplicon prep 001"),
    ]


async def test_import_sequenced_sample_from_run_writes_existing_local_field(ctx):
    """Tests the case where the metadata names a purely-local prep_sample field
    the study already has: the composer writes the value through that existing
    field row instead of refusing the name.
    """
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "wet-local")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="local"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    # The field exists on the study before the import, and is purely local:
    # nothing in the import request can create one.
    local_display_name = f"Lab note {secrets.token_hex(4)}"
    local_field_idx = await seed_local_study_field(
        ctx["pool"],
        spec=PREP_SAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=local_display_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("WET-LOCAL"),
        primary_study_idx=study_idx,
        metadata={local_display_name: "LOCAL-1"},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()

    # The row must hang off the pre-seeded field with no global link; a write
    # through a global slot, or a newly minted field, would change both columns.
    rows = await ctx["pool"].fetch(
        "SELECT prep_sample_study_field_idx, global_field_idx, value_text"
        " FROM qiita.prep_sample_metadata WHERE prep_sample_idx = $1",
        rj["prep_sample_idx"],
    )
    expected_rows = [
        {
            "prep_sample_study_field_idx": local_field_idx,
            "global_field_idx": None,
            "value_text": "LOCAL-1",
        }
    ]
    assert [dict(r) for r in rows] == expected_rows


async def test_import_sequenced_prep_sample_metadata_missing_value_persists(ctx):
    """Tests the case where a metadata text value matches a known
    missing_value_reason name: the composer routes the value to
    value_missing_reason_idx and the persisted row has every typed value
    column NULL.
    """
    suffix = secrets.token_hex(4)
    reason_name = f"reason_{suffix}"
    reason_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        reason_name,
    )
    ctx["created"]["missing_value_reason"].append(reason_idx)

    # NUMERIC global field; a literal reason name fails typed parsing
    # without the missing-reason routing, so the test pinpoints that
    # routing fires.
    global_idx = await seed_prep_sample_global_field(
        ctx["pool"],
        internal_name=f"num_{suffix}",
        display_name=f"Latitude {suffix}",
        data_type=FieldDataType.NUMERIC,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["prep_sample_global_field"].append(global_idx)

    run_idx, pool_idx = await _seed_run_and_pool(ctx, "wet-missing")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="missing"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    item_id = _unique_item_id("WET-MISSING")

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
        metadata={f"Latitude {suffix}": reason_name},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()

    # value_missing_reason_idx populated; every typed value column NULL.
    rows = await ctx["pool"].fetch(
        "SELECT global_field_idx, value_text, value_numeric, value_date,"
        " value_missing_reason_idx"
        " FROM qiita.prep_sample_metadata"
        " WHERE prep_sample_idx = $1",
        rj["prep_sample_idx"],
    )
    assert [dict(r) for r in rows] == [
        {
            "global_field_idx": global_idx,
            "value_text": None,
            "value_numeric": None,
            "value_date": None,
            "value_missing_reason_idx": reason_idx,
        }
    ]


# ===========================================================================
# Checklist name resolution (sets the composer's prep_sample checklist)
# ===========================================================================


async def test_post_sequenced_sample_metadata_checklist_name_resolves(ctx):
    # A known checklist name on create resolves to its idx server-side and
    # lands on the composer's prep_sample row. ERC000015 is seeded, so no
    # checklist fixture is needed.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "cl-name")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="cl")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    checklist_idx = await ctx["pool"].fetchval(
        "SELECT idx FROM qiita.metadata_checklist WHERE name = 'ERC000015'"
    )

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("CL"),
        primary_study_idx=study_idx,
        metadata_checklist_name="ERC000015",
    )
    assert resp.status_code == 201, resp.text
    stored = await ctx["pool"].fetchval(
        "SELECT metadata_checklist_idx FROM qiita.prep_sample WHERE idx = $1",
        resp.json()["prep_sample_idx"],
    )
    assert stored == checklist_idx


async def test_post_sequenced_sample_unknown_metadata_checklist_name_422(ctx):
    # A checklist name with no matching row is rejected with a clean 422
    # before any write, rather than surfacing as an FK violation.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "bad-cl")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="badcl"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    missing_name = f"ERC-missing-{secrets.token_hex(4)}"

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("BADCL"),
        primary_study_idx=study_idx,
        metadata_checklist_name=missing_name,
    )
    assert resp.status_code == 422
    expected_detail = (
        f"metadata_checklist_name {missing_name!r} does not reference an existing checklist"
    )
    assert resp.json()["detail"] == expected_detail


# ===========================================================================
# Auth / scope / role guards
# ===========================================================================


async def test_import_sequenced_sample_from_run_anonymous_401(ctx):
    app.state.pool = ctx["pool"]
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "anon")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(
            URL_SEQUENCED_SAMPLE_FROM_RUN.format(
                sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
            ),
            json={
                "biosample_idx": 1,
                "prep_protocol_idx": 1,
                "owner_idx": 1,
                "sequenced_pool_item_id": "X",
                "primary_study_idx": 1,
            },
        )
    assert resp.status_code == 401


async def test_import_sequenced_sample_from_run_missing_scope_403(ctx, no_prep_sample_write_client):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "noscope")
    resp = await no_prep_sample_write_client.post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        ),
        json={
            "biosample_idx": 1,
            "prep_protocol_idx": 1,
            "owner_idx": 1,
            "sequenced_pool_item_id": "X",
            "primary_study_idx": 1,
        },
    )
    assert resp.status_code == 403
    assert "prep_sample:write" in resp.json()["detail"]


async def test_import_sequenced_sample_from_run_regular_user_not_pool_creator_403(ctx):
    # Regular user attempts to compose against a pool created by the
    # wet_lab_admin (see `_seed_run_and_pool`, which writes both run and
    # pool with the wet_session principal as `created_by_idx`). Scope
    # passes (prep_sample:write is in the USER ceiling); the
    # require_caller_owns_pool() guard rejects with 403 naming the pool.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "user")
    resp = await _post_sequenced_sample(
        ctx["user"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=1,
        prep_protocol_idx=1,
        owner_idx=1,
        sequenced_pool_item_id="X",
        primary_study_idx=1,
    )
    assert resp.status_code == 403
    assert f"sequenced_pool {pool_idx}" in resp.json()["detail"]


async def test_import_sequenced_sample_from_run_regular_user_pool_creator_passes(ctx):
    # End-to-end user happy path: regular user owns the study, created
    # the run and pool, links a biosample they own, and composes a
    # sample. All three gates pass — pool ownership, body-level
    # admin-access check (owner bypass), and owner eligibility.
    run_idx, pool_idx = await _seed_run_and_pool(
        ctx, "user-creator", created_by_idx=ctx["user_session"]["principal_idx"]
    )
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="user"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["user_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["user"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("USER"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text


async def test_import_sequenced_sample_from_run_regular_user_no_admin_tier_403(ctx):
    # Caller-creator guard passes (user owns the pool) but the body-level
    # multi-study check rejects: the primary study is owned by the
    # wet_lab_admin, the user has no study_access row → effective tier
    # public-by-absence, below Tier.ADMIN. The 403 detail names the
    # offending study so the client knows which study to ask access for.
    run_idx, pool_idx = await _seed_run_and_pool(
        ctx, "user-no-tier", created_by_idx=ctx["user_session"]["principal_idx"]
    )
    # Study owned by someone else; user has no access row.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="no-tier"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["user"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("USER-NO"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 403
    assert "admin" in resp.json()["detail"]
    assert f"study {study_idx}" in resp.json()["detail"]


async def test_import_sequenced_sample_from_run_regular_user_admin_tier_passes(ctx):
    # User does not own the primary study but has Tier.ADMIN via
    # study_access. The body-level multi-study check accepts the grant.
    run_idx, pool_idx = await _seed_run_and_pool(
        ctx, "user-grant", created_by_idx=ctx["user_session"]["principal_idx"]
    )
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="grant"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["user_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["user"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["user_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("USER-GR"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text


# ===========================================================================
# Owner eligibility — collapsed 422 surface
# ===========================================================================


@pytest.mark.parametrize("kind", OWNER_INELIGIBILITY_KINDS)
async def test_import_sequenced_sample_from_run_owner_ineligible_422(ctx, kind: IneligibilityKind):
    # Every ineligibility case collapses to one 422 detail; same shape as
    # the biosample import route exercises.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, f"elig-{kind}")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix=f"elig-{kind}"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    owner_idx = await resolve_ineligible_owner_idx(
        ctx["pool"],
        kind=kind,
        prefix=f"{_SEED_PREFIX}-elig",
        created=ctx["created"],
    )

    async def _post(idx: int):
        return await _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            biosample_idx=bs_idx,
            prep_protocol_idx=protocol_idx,
            owner_idx=idx,
            sequenced_pool_item_id=_unique_item_id("ELIG"),
            primary_study_idx=study_idx,
        )

    await assert_owner_ineligibility_422(
        post_with_owner_idx=_post,
        expected_detail=_ELIGIBILITY_DETAIL,
        owner_idx=owner_idx,
    )


# ===========================================================================
# Path / data validation
# ===========================================================================


async def test_import_sequenced_sample_from_run_nonexistent_pool_404(ctx):
    run_idx, _ = await _seed_run_and_pool(ctx, "nopool")
    max_pool = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequenced_pool")
    resp = await ctx["wet"].post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=max_pool + 100_000
        ),
        json={
            "biosample_idx": 1,
            "prep_protocol_idx": 1,
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "sequenced_pool_item_id": "X",
            "primary_study_idx": 1,
        },
    )
    assert resp.status_code == 404
    assert "sequenced_pool" in resp.json()["detail"]


async def test_import_sequenced_sample_from_run_pool_belongs_to_different_run_422(ctx):
    # Two distinct runs and one pool attached to the second one. Posting
    # to (run_a, pool_for_b) must fail the path-consistency check with 422.
    run_a, _ = await _seed_run_and_pool(ctx, "path-a")
    _, pool_for_b = await _seed_run_and_pool(ctx, "path-b")
    resp = await ctx["wet"].post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_a, sequenced_pool_idx=pool_for_b
        ),
        json={
            "biosample_idx": 1,
            "prep_protocol_idx": 1,
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "sequenced_pool_item_id": "X",
            "primary_study_idx": 1,
        },
    )
    assert resp.status_code == 422
    assert "does not belong to" in resp.json()["detail"]


async def test_import_sequenced_sample_from_run_primary_in_secondary_422(ctx):
    # The model_validator on SequencedSampleCreateRequest rejects a request
    # whose primary_study_idx also appears in secondary_study_idxs.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "p-in-s")
    resp = await ctx["wet"].post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        ),
        json={
            "biosample_idx": 1,
            "prep_protocol_idx": 1,
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "sequenced_pool_item_id": "X",
            "primary_study_idx": 1,
            "secondary_study_idxs": [1, 2],
        },
    )
    assert resp.status_code == 422
    assert any("primary_study_idx" in err.get("msg", "") for err in resp.json()["detail"])


async def test_import_sequenced_sample_from_run_multi_study_happy_path(ctx):
    # Two studies, both linked to the biosample. Primary owns the metadata
    # field row; secondary still gets a prep_sample_to_study row but does
    # not own a prep_sample_study_field.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "multi-ok")
    primary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="multi-ok-p"
    )
    secondary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="multi-ok-s"
    )
    # Biosample must be linked to every requested study or the
    # prep_sample_to_study_reject_without_biosample_link trigger fires.
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=primary_idx,
    )
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=secondary_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("MULTI"),
        primary_study_idx=primary_idx,
        secondary_study_idxs=[secondary_idx],
        metadata={"Title": "multi-001"},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()

    # Both prep_sample_to_study rows landed.
    linked = await ctx["pool"].fetch(
        "SELECT study_idx FROM qiita.prep_sample_to_study WHERE prep_sample_idx = $1"
        " ORDER BY study_idx",
        rj["prep_sample_idx"],
    )
    assert sorted(r["study_idx"] for r in linked) == sorted([primary_idx, secondary_idx])

    # Asymmetric ownership: primary_study_idx owns the prep_sample_study_field
    # row for the metadata field; the secondary study shares the value
    # through the global slot but owns no field row of its own. Exactly one
    # field row must exist across both studies, and it must be primary's.
    field_owner_rows = await ctx["pool"].fetch(
        "SELECT study_idx FROM qiita.prep_sample_study_field"
        " WHERE display_name = $1 AND study_idx = ANY($2::bigint[])"
        " ORDER BY study_idx",
        "Title",
        sorted([primary_idx, secondary_idx]),
    )
    assert [r["study_idx"] for r in field_owner_rows] == [primary_idx]


async def test_import_sequenced_sample_from_run_duplicate_secondary_dedupes(ctx):
    # A secondary study repeated in secondary_study_idxs is collapsed to a
    # single prep_sample_to_study row rather than tripping the
    # (prep_sample_idx, study_idx) primary key.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "dup-sec")
    primary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dup-sec-p"
    )
    secondary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dup-sec-s"
    )
    # Biosample must be linked to every requested study or the
    # prep_sample_to_study_reject_without_biosample_link trigger fires.
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=primary_idx,
    )
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=secondary_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("DUP"),
        primary_study_idx=primary_idx,
        secondary_study_idxs=[secondary_idx, secondary_idx],
        metadata={"Title": "dup-001"},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()

    # The repeated secondary collapses: exactly one link row per distinct
    # study (primary plus the single secondary), no duplicate row.
    linked = await ctx["pool"].fetch(
        "SELECT study_idx FROM qiita.prep_sample_to_study WHERE prep_sample_idx = $1"
        " ORDER BY study_idx",
        rj["prep_sample_idx"],
    )
    assert sorted(r["study_idx"] for r in linked) == sorted([primary_idx, secondary_idx])


async def test_import_sequenced_sample_from_run_extra_field_422(ctx):
    # Request model carries extra="forbid".
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "xtra")
    resp = await ctx["wet"].post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        ),
        json={
            "biosample_idx": 1,
            "prep_protocol_idx": 1,
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "sequenced_pool_item_id": "X",
            "primary_study_idx": 1,
            "not_a_field": 5,
        },
    )
    assert resp.status_code == 422


async def test_import_sequenced_sample_from_run_missing_required_field_422(ctx):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "missing")
    resp = await ctx["wet"].post(
        URL_SEQUENCED_SAMPLE_FROM_RUN.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        ),
        json={},
    )
    assert resp.status_code == 422
    missing_locs = {tuple(err["loc"]) for err in resp.json()["detail"]}
    assert ("body", "biosample_idx") in missing_locs
    assert ("body", "prep_protocol_idx") in missing_locs
    assert ("body", "owner_idx") in missing_locs
    assert ("body", "sequenced_pool_item_id") in missing_locs
    assert ("body", "primary_study_idx") in missing_locs


# ===========================================================================
# Composer error mappings
# ===========================================================================


async def test_import_sequenced_sample_from_run_unknown_metadata_field_422(ctx):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "unk")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="unk")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    bad_a = f"Unknown A {secrets.token_hex(4)}"
    bad_b = f"Unknown B {secrets.token_hex(4)}"

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("UNK"),
        primary_study_idx=study_idx,
        metadata={bad_a: "x", bad_b: "y"},
    )
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert bad_a in detail
    assert bad_b in detail


async def test_import_sequenced_sample_from_run_missing_biosample_link_422(ctx):
    # The biosample is owned by the wet_lab_admin but is NOT linked to the
    # study. The prep_sample_to_study_reject_without_biosample_link trigger
    # fires inside the composer's link INSERT; the route maps the marker
    # substring to 422 and names the exact failing study from the error
    # DETAIL rather than the ambiguous "the requested study".
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "nolink")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="nolink"
    )
    bs_idx = await seed_biosample(
        ctx["pool"],
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["biosample"].append(bs_idx)
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("NOLINK"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 422
    # The exact failing study / biosample are named, not collapsed to a
    # vague phrase — the route reads them from the trigger's error DETAIL.
    assert resp.json()["detail"] == (
        f"prep_sample cannot be linked to study_idx={study_idx}:"
        f" biosample_idx={bs_idx} is not linked to that study"
        " (or the link is retired)"
    )

    # Verify the transaction rolled back — no prep_sample row exists for
    # this biosample.
    leftover = await ctx["pool"].fetchval(
        "SELECT COUNT(*) FROM qiita.prep_sample WHERE biosample_idx = $1",
        bs_idx,
    )
    assert leftover == 0


async def test_import_sequenced_sample_secondary_link_422_names_that_study(ctx):
    # The biosample is linked to the primary study but NOT to the
    # secondary. The composer inserts the primary link (passes) then the
    # secondary link, which trips the
    # prep_sample_to_study_reject_without_biosample_link trigger. The 422
    # must name the *secondary* study — the one that actually failed —
    # since a body listing several studies makes "the requested study"
    # ambiguous.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "sec-nolink")
    primary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="sec-nolink-p"
    )
    secondary_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="sec-nolink-s"
    )
    # Biosample linked to the primary only; the secondary link is missing.
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=primary_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("SECNOLINK"),
        primary_study_idx=primary_idx,
        secondary_study_idxs=[secondary_idx],
    )
    assert resp.status_code == 422
    # The failing study is the secondary; the exact-string match proves
    # the message names it and not the (validly-linked) primary.
    assert resp.json()["detail"] == (
        f"prep_sample cannot be linked to study_idx={secondary_idx}:"
        f" biosample_idx={bs_idx} is not linked to that study"
        " (or the link is retired)"
    )

    # The whole composer transaction rolled back: no prep_sample landed.
    leftover = await ctx["pool"].fetchval(
        "SELECT COUNT(*) FROM qiita.prep_sample WHERE biosample_idx = $1",
        bs_idx,
    )
    assert leftover == 0


async def test_import_sequenced_sample_from_run_duplicate_pool_item_id_409(ctx):
    # Two POSTs to the same pool with the same sequenced_pool_item_id; the
    # second trips sequenced_sample_pool_item_id_unique and the route maps
    # to 409 with the human-readable detail.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "dup")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dup")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    item_id = _unique_item_id("DUP")

    common = dict(
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
    )
    r1 = await _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **common)
    r2 = await _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **common)
    assert r1.status_code == 201, r1.text
    assert r2.status_code == 409
    assert r2.json()["detail"] == "sequenced_pool_item_id already in use for this pool"


async def test_import_sequenced_sample_from_run_retired_biosample_409(ctx):
    """A retired biosample takes no new prep_sample, though its study link is live."""
    wet_idx = ctx["wet_session"]["principal_idx"]
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "retired-bs")
    study_idx = await _seed_study(ctx, owner_idx=wet_idx, suffix="retired-bs")
    bs_idx = await _seed_biosample_linked_to_study(ctx, owner_idx=wet_idx, study_idx=study_idx)
    await retire_biosample(ctx["pool"], biosample_idx=bs_idx, retired_by_idx=wet_idx)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=await _fetch_prep_protocol_idx(ctx),
        owner_idx=wet_idx,
        sequenced_pool_item_id=_unique_item_id("RETIRED-BS"),
        primary_study_idx=study_idx,
    )
    assert (resp.status_code, resp.json()["detail"]) == (409, f"biosample {bs_idx} is retired")
    count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.prep_sample WHERE biosample_idx = $1", bs_idx
    )
    assert count == 0


async def test_import_sequenced_sample_from_run_unknown_biosample_idx_422(ctx):
    # An idx past MAX(biosample.idx) trips the prep_sample_biosample_idx_fkey
    # FK; the composer surfaces ForeignKeyViolationError and the route maps
    # it to 422 with the user-friendly detail.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "bad-bs")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="bad-bs"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    max_bs = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.biosample")

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=max_bs + 100_000,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("BAD-BS"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 422
    assert "biosample" in resp.json()["detail"]


# ===========================================================================
# Auth: system_admin happy path
# ===========================================================================


async def test_import_sequenced_sample_from_run_system_admin_happy_path(ctx):
    # system_admin caller acts on behalf of a separate user.
    target_idx = await seed_user_principal(ctx["pool"], prefix=_SEED_PREFIX, suffix="adm-target")
    ctx["created"]["user_principals"].append(target_idx)

    run_idx, pool_idx = await _seed_run_and_pool(ctx, "adm")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="adm"
    )
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=target_idx,
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    resp = await _post_sequenced_sample(
        ctx["admin"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=target_idx,
        sequenced_pool_item_id=_unique_item_id("ADM"),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text

    # Verify created_by_idx is the system_admin caller, owner_idx is the
    # target user, and the row's processing_kind is 'sequenced'.
    ps = await ctx["pool"].fetchrow(
        "SELECT owner_idx, created_by_idx, processing_kind FROM qiita.prep_sample WHERE idx = $1",
        resp.json()["prep_sample_idx"],
    )
    expected_ps = {
        "owner_idx": target_idx,
        "created_by_idx": ctx["admin_session"]["principal_idx"],
        "processing_kind": "sequenced",
    }
    assert dict(ps) == expected_ps


# ===========================================================================
# Test-local seed helpers for the read endpoints
# ===========================================================================


async def _seed_one_sequenced_sample(
    ctx, suffix: str, *, metadata: dict[str, str] | None = None
) -> dict:
    """Drive the composer route to land one sequenced_sample on a fresh run,
    pool, study, biosample. Returns a dict carrying every idx the read-side
    tests need so callers do not have to re-derive them.
    """
    # Seed every upstream row the composer requires; created_by_idx is the
    # wet_lab_admin caller throughout so the response's created_by_idx is
    # deterministic.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, suffix)
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix=suffix)
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    item_id = _unique_item_id(suffix.upper())

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
        metadata=metadata or {},
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    return {
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "study_idx": study_idx,
        "biosample_idx": bs_idx,
        "protocol_idx": protocol_idx,
        "item_id": item_id,
        "prep_sample_idx": rj["prep_sample_idx"],
        "sequenced_sample_idx": rj["sequenced_sample_idx"],
    }


async def _retire_prep_sample(pool, *, prep_sample_idx: int, retired_by_idx: int) -> None:
    """Flip a prep_sample row to retired via direct SQL; mirrors the
    retire_biosample seed helper. No dedicated seed helper exists yet because
    retirement is otherwise driven by routes that have not landed.
    """
    # Single UPDATE satisfies the retirement-consistent CHECK by populating
    # all three NOT-NULL retirement audit columns alongside the flag flip.
    await pool.execute(
        "UPDATE qiita.prep_sample"
        " SET retired = true, retired_by_idx = $1, retired_at = now(), retire_reason = $2"
        " WHERE idx = $3",
        retired_by_idx,
        "test cleanup",
        prep_sample_idx,
    )


def _expected_read_response(
    seeded: dict,
    *,
    rj: dict,
    owner_idx: int,
    created_by_idx: int,
    caller_system_role: SystemRole,
    global_metadata: dict,
    has_metadata: bool,
) -> dict:
    """Build the full SequencedSampleResponse expected dict, copying every
    auto-generated timestamp from the actual response so the equality
    confirms presence-and-shape without pinning timing values.

    Centralizes the column-by-column expectation so the parameter list says
    only what varies between tests (owner / creator / role / metadata).
    """
    # last_metadata_change_at is set iff the response carries a metadata
    # value; has_metadata says whether it does.
    expected_last_meta = rj["last_metadata_change_at"] if has_metadata else None
    return {
        "sequenced_sample_idx": seeded["sequenced_sample_idx"],
        "prep_sample_idx": seeded["prep_sample_idx"],
        "biosample_idx": seeded["biosample_idx"],
        "owner_idx": owner_idx,
        "prep_protocol_idx": seeded["protocol_idx"],
        "metadata_checklist": None,
        "sequenced_pool_idx": seeded["pool_idx"],
        "sequenced_pool_item_id": seeded["item_id"],
        "ena_experiment_accession": None,
        "ena_run_accession": None,
        "last_submission_at": None,
        "submission_error": None,
        # Read metrics: NULL on a freshly-imported sample (not yet
        # processed by fastq-to-parquet/1.2.0); fraction is computed-on-read and
        # serializes None when raw is absent.
        "raw_read_count_r1r2": None,
        "biological_read_count_r1r2": None,
        "quality_filtered_read_count_r1r2": None,
        "spikein_read_count_r1r2": None,
        "fraction_passing_quality_filter": None,
        "last_metadata_change_at": expected_last_meta,
        "created_by_idx": created_by_idx,
        "created_at": rj["created_at"],
        "effective_updated_at": rj["effective_updated_at"],
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
        "global_metadata": global_metadata,
        "caller_system_role": caller_system_role,
    }


# ===========================================================================
# GET /sequencing-run/{idx}/sequenced-sample/list-idxs — happy paths
# ===========================================================================


async def test_list_sequenced_sample_idxs_wet_lab_admin_empty(ctx):
    # Empty run (no pool, no sequenced_sample) returns the zero-row envelope
    # without 404; require_sequencing_run_exists passes because the run row
    # itself exists.
    run_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        unique_instrument_id("list-empty"),
        ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["sequencing_run"].append(run_idx)

    resp = await ctx["wet"].get(URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=run_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_wet_lab_admin_returns_newest_first(ctx):
    # Two sequenced_samples on the same run: list must surface them in
    # (created_at DESC, idx DESC) order — second-landed first.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "list-two")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="list-two"
    )
    bs_a = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    bs_b = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    # Land two; track the order so the assertion knows the expected reverse.
    ss_ids = []
    for bs, suffix in ((bs_a, "A"), (bs_b, "B")):
        resp = await _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            biosample_idx=bs,
            prep_protocol_idx=protocol_idx,
            owner_idx=ctx["wet_session"]["principal_idx"],
            sequenced_pool_item_id=_unique_item_id(f"LIST-{suffix}"),
            primary_study_idx=study_idx,
        )
        assert resp.status_code == 201, resp.text
        ss_ids.append(resp.json()["sequenced_sample_idx"])

    resp = await ctx["wet"].get(URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=run_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": list(reversed(ss_ids)),
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_truncated(ctx, monkeypatch):
    # Drop the hard cap to 1 so two seeded rows force the truncation
    # branch: the route fetches cap+1, flags truncated, then slices back
    # to the cap. The route reads the cap as a module global at call
    # time, so monkeypatching the attribute takes effect.
    monkeypatch.setattr(
        "qiita_control_plane.routes.sequenced_sample._SEQUENCED_SAMPLE_HARD_CAP",
        1,
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "list-trunc")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="list-trunc"
    )
    bs_a = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    bs_b = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    # Land two sequenced_samples on the one run, newest last.
    ss_ids = []
    for bs, suffix in ((bs_a, "A"), (bs_b, "B")):
        resp = await _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            biosample_idx=bs,
            prep_protocol_idx=protocol_idx,
            owner_idx=ctx["wet_session"]["principal_idx"],
            sequenced_pool_item_id=_unique_item_id(f"TRUNC-{suffix}"),
            primary_study_idx=study_idx,
        )
        assert resp.status_code == 201, resp.text
        ss_ids.append(resp.json()["sequenced_sample_idx"])

    resp = await ctx["wet"].get(URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=run_idx))
    assert resp.status_code == 200, resp.text
    # cap=1 keeps only the newest (second-landed) row after the slice.
    expected = {
        "idxs": [ss_ids[1]],
        "count": 1,
        "truncated": True,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_excludes_retired_prep_sample(ctx):
    # Two sequenced_samples; retire the supertype prep_sample of one. The
    # list response carries only the non-retired one.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "list-ret")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="list-ret"
    )
    bs_a = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    bs_b = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    # Land both, then retire the prep_sample under the first one.
    landed = []
    for bs, suffix in ((bs_a, "X"), (bs_b, "Y")):
        resp = await _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            biosample_idx=bs,
            prep_protocol_idx=protocol_idx,
            owner_idx=ctx["wet_session"]["principal_idx"],
            sequenced_pool_item_id=_unique_item_id(f"RET-{suffix}"),
            primary_study_idx=study_idx,
        )
        assert resp.status_code == 201, resp.text
        landed.append(resp.json())
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=landed[0]["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=run_idx))
    assert resp.status_code == 200, resp.text
    # Only the second sequenced_sample survives the retired-prep filter.
    expected = {
        "idxs": [landed[1]["sequenced_sample_idx"]],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_system_admin_happy_path(ctx):
    # system_admin caller passes the require_role_at_least(WET_LAB_ADMIN)
    # gate via the hierarchical role check; response carries the actual role.
    seeded = await _seed_one_sequenced_sample(ctx, "list-adm")

    resp = await ctx["admin"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=seeded["run_idx"])
    )
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [seeded["sequenced_sample_idx"]],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.SYSTEM_ADMIN,
    }
    assert resp.json() == expected


# ===========================================================================
# GET /sequencing-run/{idx}/sequenced-sample/list-idxs — auth / 404
# ===========================================================================


async def test_list_sequenced_sample_idxs_anonymous_401(ctx):
    seeded = await _seed_one_sequenced_sample(ctx, "list-anon")
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(
            URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=seeded["run_idx"])
        )
    assert resp.status_code == 401


async def test_list_sequenced_sample_idxs_missing_scope_403(ctx, no_prep_sample_read_client):
    seeded = await _seed_one_sequenced_sample(ctx, "list-noscope")
    resp = await no_prep_sample_read_client.get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=seeded["run_idx"])
    )
    assert resp.status_code == 403
    assert "prep_sample:read" in resp.json()["detail"]


async def test_list_sequenced_sample_idxs_regular_user_role_403(ctx):
    # Regular user session carries PREP_SAMPLE_READ via the USER role ceiling,
    # so the scope gate passes and require_role_at_least(WET_LAB_ADMIN) is
    # what trips — distinct rejection from the missing-scope path above.
    seeded = await _seed_one_sequenced_sample(ctx, "list-user")
    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=seeded["run_idx"])
    )
    assert resp.status_code == 403
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_list_sequenced_sample_idxs_nonexistent_run_404(ctx):
    max_run = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequencing_run")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN.format(sequencing_run_idx=max_run + 100_000)
    )
    assert resp.status_code == 404
    assert "sequencing_run" in resp.json()["detail"]


# ===========================================================================
# GET /sequencing-run/{run}/sequenced-pool/{pool}/sequenced-sample/list
# (pool-scoped, richer rows: prep_sample_idx + sequenced_pool_item_id)
# ===========================================================================


async def _seed_pool_sample(ctx, *, run_idx, pool_idx, study_idx, protocol_idx, suffix):
    """Land one sequenced_sample on the given (run, pool) and return the full
    SequencedSampleListItem dict the pool- and run-scoped lists are expected to
    surface. A freshly-seeded sample carries no ENA accessions and its minimal
    biosample carries no biosample/ena-sample accessions, so all four accession
    fields are None."""
    bs = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    item_id = _unique_item_id(suffix)
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    return {
        "sequenced_sample_idx": rj["sequenced_sample_idx"],
        "prep_sample_idx": rj["prep_sample_idx"],
        "biosample_idx": bs,
        "sequenced_pool_item_id": item_id,
        "ena_experiment_accession": None,
        "ena_run_accession": None,
        "biosample_accession": None,
        "ena_sample_accession": None,
        # PacBio protocol facts: null for a non-PacBio (here, unparseable) preflight.
        "sheet_type": None,
        "twist_adaptor_id": None,
        "syndna_is_twisted": None,
        # A freshly seeded sample has no work tickets, so both list routes report
        # has_read_mask_ticket False.
        "has_read_mask_ticket": False,
        # Read counts are written by persist-read-metrics, so an unprocessed
        # sample reports all four NULL and no fraction.
        "raw_read_count_r1r2": None,
        "biological_read_count_r1r2": None,
        "quality_filtered_read_count_r1r2": None,
        "spikein_read_count_r1r2": None,
        "fraction_passing_quality_filter": None,
        # Only the POOL-scoped list resolves host filtering (it needs the run's
        # platform); the run-scoped list leaves it None. Pool-scoped tests that
        # compare the full item override this via _with_host_filter().
        "host_filter": None,
    }


def _no_host_filter(biosample_idx: int) -> dict:
    """The host_filter block a freshly-seeded sample, which has no host, gets on the pool roster."""
    return {
        "outcome": "pass_through",
        "host_term_idx": None,
        "rype_reference_idx": None,
        "minimap2_reference_idx": None,
        "reason": (
            f"{BIOSAMPLE_FIELD_HOST_TAXON_ID} is not set on biosample {biosample_idx},"
            " so it has no host"
        ),
        "host_absent": True,
    }


def _with_host_filter(items):
    """Return `items` with each one's expected pool-roster host_filter block set."""
    return [{**i, "host_filter": _no_host_filter(i["biosample_idx"])} for i in items]


async def test_list_pool_samples_happy_path(ctx):
    # Two samples in one pool; the list returns both with their
    # prep_sample_idx + pool_item_id, ordered by sequenced_pool_item_id.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-list")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-list"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    landed = [
        await _seed_pool_sample(
            ctx,
            run_idx=run_idx,
            pool_idx=pool_idx,
            study_idx=study_idx,
            protocol_idx=protocol_idx,
            suffix=f"POOL-{s}",
        )
        for s in ("A", "B")
    ]

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    expected = {
        "samples": _with_host_filter(sorted(landed, key=lambda s: s["sequenced_pool_item_id"])),
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_pool_samples_carries_read_counts(ctx):
    # The pool roster is the pool's per-sample read table: each row carries the
    # four per-stage counts and the fraction recomputed from them. Seeded with
    # no work ticket, so this also pins that the counts come from the SAMPLE —
    # a sample the ticket list cannot reach still reports its reads.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-reads")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-reads"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    processed = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="POOL-READS-A",
    )
    unprocessed = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="POOL-READS-B",
    )
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET raw_read_count_r1r2 = 1000,"
        " biological_read_count_r1r2 = 900, quality_filtered_read_count_r1r2 = 800,"
        " spikein_read_count_r1r2 = 10 WHERE idx = $1",
        processed["sequenced_sample_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    by_idx = {s["sequenced_sample_idx"]: s for s in resp.json()["samples"]}
    got = by_idx[processed["sequenced_sample_idx"]]
    assert got["raw_read_count_r1r2"] == 1000
    assert got["biological_read_count_r1r2"] == 900
    assert got["quality_filtered_read_count_r1r2"] == 800
    assert got["spikein_read_count_r1r2"] == 10
    assert got["fraction_passing_quality_filter"] == pytest.approx(0.8)
    assert got["has_read_mask_ticket"] is False
    # An unprocessed sample keeps its own row with all four counts null.
    assert by_idx[unprocessed["sequenced_sample_idx"]]["raw_read_count_r1r2"] is None
    assert by_idx[unprocessed["sequenced_sample_idx"]]["fraction_passing_quality_filter"] is None


async def test_list_pool_samples_unparseable_preflight_degrades_to_null(ctx):
    # The seeded pool carries placeholder (non-SQLite) preflight bytes. The listing
    # must not 500 when the stored blob can't be parsed — its PacBio protocol facts
    # are simply absent, and host filtering resolves from sample metadata regardless.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-badpf")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-badpf"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="POOL-BADPF",
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    # The one sample is returned; its PacBio facts are absent (unparseable blob).
    assert body["samples"][0]["sheet_type"] is None


async def test_list_pool_samples_empty(ctx):
    # A pool with no samples returns the zero-row envelope, not 404 — the
    # require_sequenced_pool_in_run guard passes on the existing pool.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-empty")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "samples": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }


async def test_list_pool_samples_excludes_retired_prep_sample(ctx):
    # Retiring one sample's supertype prep_sample drops it from the list.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-ret")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-ret"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    keep = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="POOL-KEEP",
    )
    drop = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="POOL-DROP",
    )
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=drop["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    assert body["samples"] == _with_host_filter([keep])


async def test_list_pool_samples_truncated(ctx, monkeypatch):
    # cap=1 forces the truncation branch on two seeded rows.
    monkeypatch.setattr(
        "qiita_control_plane.routes.sequenced_sample._SEQUENCED_SAMPLE_HARD_CAP",
        1,
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-trunc")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-trunc"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    landed = [
        await _seed_pool_sample(
            ctx,
            run_idx=run_idx,
            pool_idx=pool_idx,
            study_idx=study_idx,
            protocol_idx=protocol_idx,
            suffix=f"POOL-T{s}",
        )
        for s in ("A", "B")
    ]

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    # cap=1 keeps the first row in sequenced_pool_item_id order.
    first = sorted(landed, key=lambda s: s["sequenced_pool_item_id"])[0]
    assert body == {
        "samples": _with_host_filter([first]),
        "count": 1,
        "truncated": True,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }


async def test_list_pool_samples_pool_not_in_run_422(ctx):
    # Pool exists but belongs to a different run → 422 from
    # require_sequenced_pool_in_run.
    run_a, pool_a = await _seed_run_and_pool(ctx, "pool-xrun-a")
    run_b, _pool_b = await _seed_run_and_pool(ctx, "pool-xrun-b")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_b, sequenced_pool_idx=pool_a
        )
    )
    assert resp.status_code == 422
    assert "does not belong to" in resp.json()["detail"]


async def test_list_pool_samples_nonexistent_pool_404(ctx):
    run_idx, _pool_idx = await _seed_run_and_pool(ctx, "pool-404")
    max_pool = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequenced_pool")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=max_pool + 100_000
        )
    )
    assert resp.status_code == 404
    assert "sequenced_pool" in resp.json()["detail"]


async def test_list_pool_samples_anonymous_401(ctx):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-anon")
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(
            URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
                sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
            )
        )
    assert resp.status_code == 401


async def test_list_pool_samples_missing_scope_403(ctx, no_prep_sample_read_client):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-noscope")
    resp = await no_prep_sample_read_client.get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 403
    assert "prep_sample:read" in resp.json()["detail"]


async def test_list_pool_samples_regular_user_role_403(ctx):
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-user")
    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 403
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


# ===========================================================================
# GET /api/v1/study/{study_idx}/sequenced-sample/list-idxs
# ===========================================================================
#
# Study-scoped roster read. Auth mirrors the biosample study-roster read:
# Scope.STUDY_READ + require_study_exists + require_study_access(viewer,
# wet_lab_admin bypass). Tests cover the owner / viewer happy paths, the
# missing-scope and no-access 403s, the anonymous 401, and the row-level
# filters (retired prep_sample_to_study link / retired prep_sample
# excluded).


async def _seed_sequenced_sample_linked_to_study(ctx, *, study_idx: int, suffix: str) -> dict:
    """Land one sequenced_sample whose supertype prep_sample is linked to
    `study_idx`. The study is created and owned by the calling test; this
    helper only seeds the run / pool / biosample the composer requires and
    POSTs the composite as the wet_lab_admin client (the composer route
    gates on require_role_at_least(WET_LAB_ADMIN)). Returns the composer's
    JSON (prep_sample_idx + sequenced_sample_idx).
    """
    run_idx, pool_idx = await _seed_run_and_pool(ctx, suffix)
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id(suffix.upper()),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_list_sequenced_sample_idxs_in_study_owner_returns_payload(ctx):
    # Study owner bypasses the tier comparison; two linked sequenced_samples
    # surface newest-linked first with the regular-user system_role.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="study-owner"
    )
    ss_ids = []
    for n in range(2):
        seeded = await _seed_sequenced_sample_linked_to_study(
            ctx, study_idx=study_idx, suffix=f"sown-{n}"
        )
        ss_ids.append(seeded["sequenced_sample_idx"])

    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": list(reversed(ss_ids)),
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_public_default_returns_payload(ctx):
    # Regular user with no grant on a study whose default tier is public: the
    # default admits a read, so the linked sequenced_sample surfaces.
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["admin_session"]["principal_idx"],
        suffix="study-public",
        default_tier=Tier.PUBLIC,
    )
    seeded = await _seed_sequenced_sample_linked_to_study(ctx, study_idx=study_idx, suffix="spub")

    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "idxs": [seeded["sequenced_sample_idx"]],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }


async def test_list_sequenced_sample_idxs_in_study_viewer_access_returns_payload(ctx):
    # Regular user with an explicit viewer-tier study_access row passes the
    # tier check (viewer >= viewer); the empty study returns the zero-row
    # envelope.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="study-viewer"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["admin_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_excludes_retired_link_and_retired_prep_sample(
    ctx,
):
    # Three linked sequenced_samples: one active, one with the
    # prep_sample_to_study link retired, one with the supertype prep_sample
    # retired entity-wide. Only the active row surfaces.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="study-retired"
    )
    owner_idx = ctx["user_session"]["principal_idx"]
    active = await _seed_sequenced_sample_linked_to_study(
        ctx, study_idx=study_idx, suffix="ret-act"
    )
    retired_link = await _seed_sequenced_sample_linked_to_study(
        ctx, study_idx=study_idx, suffix="ret-link"
    )
    retired_prep = await _seed_sequenced_sample_linked_to_study(
        ctx, study_idx=study_idx, suffix="ret-prep"
    )
    await retire_prep_sample_to_study_link(
        ctx["pool"],
        prep_sample_idx=retired_link["prep_sample_idx"],
        study_idx=study_idx,
        retired_by_idx=owner_idx,
    )
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=retired_prep["prep_sample_idx"],
        retired_by_idx=owner_idx,
    )

    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [active["sequenced_sample_idx"]],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_anonymous_401(ctx):
    # No Authorization header → require_human chain raises 401.
    app.state.pool = ctx["pool"]
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="study-anon"
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 401


async def test_list_sequenced_sample_idxs_in_study_missing_scope_403(ctx, no_study_read_client):
    # A regular_user PAT that omits Scope.STUDY_READ is rejected by
    # require_scope before the access-tier check runs.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="study-noscope"
    )
    resp = await no_study_read_client.get(
        URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx)
    )
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_list_sequenced_sample_idxs_in_study_no_access_403(ctx):
    # Regular user is neither owner nor study_access row holder; effective
    # tier is public-by-absence, below the route's viewer minimum → 403.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="study-noaccess"
    )
    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 403


async def test_list_sequenced_sample_idxs_in_study_nonexistent_study_regular_user_404(ctx):
    # require_study_exists fires before require_study_access for a regular
    # user, so a study_idx past the highest existing study returns 404.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=max_idx + 100_000)
    )
    assert resp.status_code == 404


async def test_list_sequenced_sample_idxs_in_study_nonexistent_study_admin_404(ctx):
    # Even with the wet_lab_admin/system_admin role bypass on
    # require_study_access, require_study_exists still surfaces 404 — the
    # route composes both so admin-bypass callers do not silently get an
    # empty list for a non-existent study.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["admin"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=max_idx + 100_000)
    )
    assert resp.status_code == 404


async def test_list_sequenced_sample_idxs_in_study_wet_lab_admin_bypasses_access(ctx):
    # The wet_lab_admin role bypasses require_study_access without a
    # study_access row on a study it does not own; caller_system_role
    # reflects the caller's actual role.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="study-wet-bypass"
    )
    seeded = await _seed_sequenced_sample_linked_to_study(ctx, study_idx=study_idx, suffix="wetbyp")

    resp = await ctx["wet"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [seeded["sequenced_sample_idx"]],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_system_admin_bypasses_access(ctx):
    # The system_admin role also bypasses require_study_access; the empty
    # study returns the zero-row envelope with the actual role.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="study-adm-bypass"
    )

    resp = await ctx["admin"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    expected = {
        "idxs": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.SYSTEM_ADMIN,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_truncated(ctx, monkeypatch):
    # Drop the hard cap to 1 so two linked sequenced_samples force the
    # truncation branch: the route fetches cap+1, flags truncated, then
    # slices back to the cap. The route reads the cap as a module global
    # at call time, so monkeypatching the attribute takes effect.
    monkeypatch.setattr(
        "qiita_control_plane.routes.sequenced_sample._SEQUENCED_SAMPLE_HARD_CAP",
        1,
    )
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="study-trunc"
    )
    ss_ids = []
    for n in range(2):
        seeded = await _seed_sequenced_sample_linked_to_study(
            ctx, study_idx=study_idx, suffix=f"trunc-{n}"
        )
        ss_ids.append(seeded["sequenced_sample_idx"])

    resp = await ctx["user"].get(URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    # cap=1 keeps only the newest-linked (second-seeded) row after the slice.
    expected = {
        "idxs": [ss_ids[1]],
        "count": 1,
        "truncated": True,
        "caller_system_role": SystemRole.USER,
    }
    assert resp.json() == expected


async def test_list_sequenced_sample_idxs_in_study_surfaces_secondary_link(ctx):
    # A sequenced_sample created with primary=A, secondary=[B] must surface
    # in the study-scoped roster for B as well as A. The repository walks
    # prep_sample_to_study with WHERE pts.study_idx = $1, which holds both
    # link kinds; this test closes the secondary branch of that query.
    primary_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="sec-roster-p"
    )
    secondary_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="sec-roster-s"
    )
    # Biosample must be linked to every requested study or the
    # prep_sample_to_study_reject_without_biosample_link trigger fires.
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=primary_idx,
    )
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=bs_idx,
        study_idx=secondary_idx,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    # Compose one sequenced_sample whose supertype prep_sample lands a
    # primary link to A and a secondary link to B in prep_sample_to_study.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "sec-roster")
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("SECROSTER"),
        primary_study_idx=primary_idx,
        secondary_study_idxs=[secondary_idx],
    )
    assert resp.status_code == 201, resp.text
    ss_idx = resp.json()["sequenced_sample_idx"]
    expected = {
        "idxs": [ss_idx],
        "count": 1,
        "truncated": False,
        "caller_system_role": SystemRole.USER,
    }

    # Secondary side: the sample must appear in the roster for B even
    # though B is the secondary link, not the primary.
    secondary_resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=secondary_idx)
    )
    assert secondary_resp.status_code == 200, secondary_resp.text
    assert secondary_resp.json() == expected

    # Primary side: the same sample also surfaces in the roster for A,
    # confirming a single sample participates in both rosters.
    primary_resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_STUDY.format(study_idx=primary_idx)
    )
    assert primary_resp.status_code == 200, primary_resp.text
    assert primary_resp.json() == expected


# ===========================================================================
# GET /sequenced-sample/{idx} — happy paths
# ===========================================================================


async def test_get_sequenced_sample_wet_lab_admin_no_metadata(ctx):
    # Minimal happy path: no metadata, no accessions; full-object equality
    # against the response with timestamps copied from actual.
    seeded = await _seed_one_sequenced_sample(ctx, "get-min")

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    assert rj == expected

    # ETag is set in RFC 7232 quoted form; opaque to the test beyond shape.
    etag = resp.headers[ETAG_HEADER]
    assert etag.startswith('"') and etag.endswith('"')


async def test_get_sequenced_sample_surfaces_read_metrics(ctx):
    # After processing, the three per-stage read counts are populated;
    # the GET surfaces them and the computed-on-read fraction (850/1000 = 0.85).
    seeded = await _seed_one_sequenced_sample(ctx, "get-metrics")
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET raw_read_count_r1r2 = 1000,"
        " biological_read_count_r1r2 = 900, quality_filtered_read_count_r1r2 = 850,"
        " spikein_read_count_r1r2 = 40"
        " WHERE idx = $1",
        seeded["sequenced_sample_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    assert rj["raw_read_count_r1r2"] == 1000
    assert rj["biological_read_count_r1r2"] == 900
    assert rj["quality_filtered_read_count_r1r2"] == 850
    assert rj["spikein_read_count_r1r2"] == 40
    assert rj["fraction_passing_quality_filter"] == pytest.approx(0.85)


async def test_get_sequenced_sample_carries_global_metadata(ctx):
    # Two pre-seeded prep_sample_global_field display_names (Design description,
    # Title) land via the composer; the GET surfaces both keyed on internal_name.
    seeded = await _seed_one_sequenced_sample(
        ctx,
        "get-meta",
        metadata={"Design description": "amp-007", "Title": "Wet-lab amplicon prep 007"},
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    # The seeded global fields' internal_names are 'design_description' and
    # 'title'; the GET keys global_metadata on internal_name.
    expected_metadata = {
        "design_description": {
            "display_name": "Design description",
            "description": None,
            "data_type": FieldDataType.TEXT,
            "value": "amp-007",
        },
        "title": {
            "display_name": "Title",
            "description": None,
            "data_type": FieldDataType.TEXT,
            "value": "Wet-lab amplicon prep 007",
        },
    }
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata=expected_metadata,
        has_metadata=True,
    )
    assert rj == expected


async def test_get_sequenced_sample_carries_missing_reason_marker(ctx):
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
    internal_name = f"num_{suffix}"
    display_name = f"Latitude {suffix}"
    global_idx = await seed_prep_sample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["prep_sample_global_field"].append(global_idx)

    seeded = await _seed_one_sequenced_sample(
        ctx,
        "get-missing",
        metadata={display_name: reason_name},
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected_metadata = {
        internal_name: {
            "display_name": display_name,
            "description": None,
            "data_type": FieldDataType.NUMERIC,
            "value": {"kind": "missing_reason", "idx": reason_idx, "name": reason_name},
        },
    }
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata=expected_metadata,
        has_metadata=True,
    )
    assert rj == expected


async def test_get_sequenced_sample_carries_terminology_term(ctx):
    """Tests the case where a globally-linked metadata row is a terminology
    term (value_terminology_term_idx populated): the GET response surfaces
    the row's value as a TerminologyTermRef on the wire.
    """
    # Reuse the seeded NCBI Taxonomy + metagenome term.
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]

    # TERMINOLOGY global field bound to NCBI Taxonomy on the prep_sample
    # side; no terminology-typed prep_sample_global_field ships in the
    # production seed.
    suffix = secrets.token_hex(4)
    internal_name = f"term_{suffix}"
    display_name = f"Sample Taxon {suffix}"
    global_idx = await seed_prep_sample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=FieldDataType.TERMINOLOGY,
        created_by_idx=ctx["wet_session"]["principal_idx"],
        terminology_idx=terminology_idx,
    )
    ctx["created"]["prep_sample_global_field"].append(global_idx)

    seeded = await _seed_one_sequenced_sample(
        ctx,
        "get-term",
        metadata={display_name: term_row["term_id"]},
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected_metadata = {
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
    }
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata=expected_metadata,
        has_metadata=True,
    )
    assert rj == expected


async def test_get_sequenced_sample_system_admin_happy_path(ctx):
    # system_admin satisfies the role gate via the hierarchical check; full
    # response equality confirms caller_system_role surfaces correctly.
    seeded = await _seed_one_sequenced_sample(ctx, "get-adm")
    resp = await ctx["admin"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.SYSTEM_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    assert rj == expected


# ===========================================================================
# GET /sequenced-sample/{idx} — auth / 404
# ===========================================================================


async def test_get_sequenced_sample_anonymous_401(ctx):
    seeded = await _seed_one_sequenced_sample(ctx, "get-anon")
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(
            URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
        )
    assert resp.status_code == 401


async def test_get_sequenced_sample_missing_scope_403(ctx, no_prep_sample_read_client):
    seeded = await _seed_one_sequenced_sample(ctx, "get-noscope")
    resp = await no_prep_sample_read_client.get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 403
    assert "prep_sample:read" in resp.json()["detail"]


async def test_get_sequenced_sample_regular_user_role_403(ctx):
    # Default regular-user session carries PREP_SAMPLE_READ; scope passes,
    # require_role_at_least(WET_LAB_ADMIN) is what rejects.
    seeded = await _seed_one_sequenced_sample(ctx, "get-user")
    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 403
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_get_sequenced_sample_nonexistent_404(ctx):
    max_ss = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequenced_sample")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=max_ss + 100_000)
    )
    assert resp.status_code == 404
    assert "sequenced_sample" in resp.json()["detail"]


async def test_get_sequenced_sample_retired_prep_sample_404(ctx):
    # The retired-row carve-out 404s a sequenced_sample whose supertype
    # prep_sample has been retired, matching the biosample GET surface.
    seeded = await _seed_one_sequenced_sample(ctx, "get-ret")
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 404
    assert "sequenced_sample" in resp.json()["detail"]


# ===========================================================================
# PATCH /sequenced-sample/{idx} — helpers
# ===========================================================================


async def _get_etag(client, sequenced_sample_idx: int) -> str:
    """GET the resource and return the ETag header value for use as If-Match.

    Avoids reproducing the route's effective_updated_at formula in test
    code — the GET endpoint is the canonical source for the ETag, and
    coupling PATCH tests to it (rather than to the SQL) means a future
    ETag-format change updates both endpoints in one place.
    """
    # Pull the resource and lift the header verbatim.
    resp = await client.get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=sequenced_sample_idx)
    )
    assert resp.status_code == 200, resp.text
    return resp.headers[ETAG_HEADER]


# ===========================================================================
# PATCH /sequenced-sample/{idx} — happy paths
# ===========================================================================


async def test_patch_sequenced_sample_single_field_writes_and_bumps_etag(ctx):
    # PATCH one ENA accession; full-object equality on the response, with
    # the changed column overriding the seeded default and the ETag bumping.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-ena-exp")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])

    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX9000001"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    expected["ena_experiment_accession"] = "ERX9000001"
    assert rj == expected

    # ETag bumps off the bumped sequenced_sample.updated_at via the trigger.
    new_etag = resp.headers[ETAG_HEADER]
    assert new_etag != pre_etag
    assert new_etag.startswith('"') and new_etag.endswith('"')


async def test_patch_sequenced_sample_all_subtype_fields(ctx):
    # PATCH all four subtype-table columns in one request; full-object
    # equality confirms every field surfaces and the trigger does not
    # clobber the caller-set submission_error because last_submission_at
    # and submission_error are both supplied in the same UPDATE.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-all")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])

    body = {
        "ena_experiment_accession": "ERX9000002",
        "ena_run_accession": "ERR9000002",
        "last_submission_at": "2026-01-15T12:00:00+00:00",
        "submission_error": "rejected: schema validation failed",
    }
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json=body,
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    expected["ena_experiment_accession"] = "ERX9000002"
    expected["ena_run_accession"] = "ERR9000002"
    expected["last_submission_at"] = rj["last_submission_at"]
    expected["submission_error"] = "rejected: schema validation failed"
    assert rj == expected


async def test_patch_sequenced_sample_system_admin_happy_path(ctx):
    # system_admin satisfies the role gate via the hierarchical role check.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-adm")
    pre_etag = await _get_etag(ctx["admin"], seeded["sequenced_sample_idx"])

    resp = await ctx["admin"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"submission_error": "transient ENA outage"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.SYSTEM_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    expected["submission_error"] = "transient ENA outage"
    assert rj == expected


async def test_patch_sequenced_sample_submission_error_clearing_trigger(ctx):
    # The shared clear-submission-error-on-new-attempt trigger nulls
    # submission_error when last_submission_at changes and the same UPDATE
    # does not also set it. The helper drives that two-PATCH sequence; the
    # full-object check confirms the rest of the row is untouched.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-trig")
    url = URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    initial_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])

    rj = await assert_submission_error_cleared_on_new_attempt(
        ctx["wet"], url, initial_etag=initial_etag
    )

    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata={},
        has_metadata=False,
    )
    expected["last_submission_at"] = rj["last_submission_at"]
    expected["submission_error"] = None
    assert rj == expected


# ===========================================================================
# PATCH /sequenced-sample/{idx} — concurrency
# ===========================================================================


async def test_patch_sequenced_sample_missing_if_match_428(ctx):
    seeded = await _seed_one_sequenced_sample(ctx, "patch-no-im")
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1"},
    )
    assert resp.status_code == 428
    assert resp.json()["detail"] == "If-Match header required"


async def test_patch_sequenced_sample_stale_if_match_412(ctx):
    # A second PATCH that races against the first sees the post-commit
    # ETag and 412s on its stale If-Match.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-stale")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])

    # First PATCH commits and bumps the ETag.
    r1 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert r1.status_code == 200, r1.text

    # Second PATCH submits with the stale ETag; 412 with no second write.
    r2 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_run_accession": "ERR1"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert r2.status_code == 412
    assert r2.json()["detail"] == "If-Match did not match"

    # Confirm the second PATCH did not land — ena_run_accession is still NULL.
    leftover = await ctx["pool"].fetchval(
        "SELECT ena_run_accession FROM qiita.sequenced_sample WHERE idx = $1",
        seeded["sequenced_sample_idx"],
    )
    assert leftover is None


# ===========================================================================
# PATCH /sequenced-sample/{idx} — auth / 404 / 409
# ===========================================================================


async def test_patch_sequenced_sample_anonymous_401(ctx):
    seeded = await _seed_one_sequenced_sample(ctx, "patch-anon")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.patch(
            URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
            json={"ena_experiment_accession": "ERX1"},
            headers={IF_MATCH_HEADER: pre_etag},
        )
    assert resp.status_code == 401


async def test_patch_sequenced_sample_non_admin_no_scope_403(ctx, no_prep_sample_write_client):
    # Caller is a regular user whose PAT also lacks Scope.PREP_SAMPLE_WRITE.
    # require_role_at_least is declared (and resolved) before require_scope,
    # so the role guard rejects first: a 403 for the role reason, not the
    # scope reason. This test therefore pins only that such a caller cannot
    # reach the route at all -- it does NOT exercise require_scope in
    # isolation, because no fixture mints a wet_lab_admin PAT stripped of
    # the write scope. The analogous biosample / sequencing_run scope
    # tests share this same limitation.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-noscope")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    resp = await no_prep_sample_write_client.patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 403


async def test_patch_sequenced_sample_regular_user_role_403(
    ctx, regular_user_with_prep_sample_write_client
):
    # PAT with prep_sample:write passes the scope gate; role gate rejects
    # because the default user session lacks the wet_lab_admin role.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-user")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    resp = await regular_user_with_prep_sample_write_client.patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 403
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_patch_sequenced_sample_service_account_403_pending_restructure(ctx):
    # Pin the deferred-behavior contract: a service-account caller, even
    # one whose qiita.principal.system_role is wet_lab_admin and whose
    # PAT carries Scope.PREP_SAMPLE_WRITE, currently 403s here.
    # require_role_at_least's ServiceAccount-always-fails rule (auth
    # model treats service-account authz as scope-only;
    # auth/principal.py ServiceAccount carries no system_role field) is
    # what produces the 403. The ENA submission subsystem will need a
    # separate scope-gated surface, OR the auth model will need to widen
    # so ServiceAccount carries a role, before this PATCH can accept
    # service-account writes. When that work lands, this test should
    # flip to assert 200 (or be replaced by a happy-path test against
    # the new surface) AND the assert isinstance(caller, HumanUser)
    # guard at the top of patch_sequenced_sample becomes reachable;
    # whoever does the widening must add an assert-reachable test
    # alongside flipping this one. The sibling pin on the biosample
    # PATCH is test_patch_biosample_service_account_403_pending_restructure.
    suffix = secrets.token_hex(4)
    svc_name = f"ss-patch-svc-{suffix}"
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

    plaintext, _ = await mint_api_token(
        ctx["pool"],
        principal_idx=svc_principal_idx,
        label=f"svc-{suffix}",
        scopes=[Scope.PREP_SAMPLE_WRITE],
        origin=TokenOrigin.SERVICE,
    )

    seeded = await _seed_one_sequenced_sample(ctx, "patch-svc")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as svc:
        resp = await svc.patch(
            URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
            json={"submission_error": "subsystem-recorded"},
            headers={IF_MATCH_HEADER: pre_etag},
        )
    assert resp.status_code == 403, resp.text
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_patch_sequenced_sample_nonexistent_404(ctx):
    # Non-existent idx: the FOR UPDATE preflight returns None and the
    # route emits 404 before considering retired / ETag.
    max_ss = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequenced_sample")
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=max_ss + 100_000),
        json={"ena_experiment_accession": "ERX1"},
        headers={IF_MATCH_HEADER: '"2026-01-01T00:00:00+00:00"'},
    )
    assert resp.status_code == 404
    assert "sequenced_sample" in resp.json()["detail"]


async def test_patch_sequenced_sample_retired_prep_sample_409(ctx):
    # Retired prep_sample under the sequenced_sample → 409 (distinct from
    # the GET surface, which 404s the retired row via the carve-out).
    seeded = await _seed_one_sequenced_sample(ctx, "patch-ret")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1"},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 409
    assert "retired" in resp.json()["detail"]


async def test_patch_sequenced_sample_ena_experiment_accession_collision_409(ctx):
    # Two sequenced_samples of different biosamples; first claims an ENA
    # experiment accession; second PATCH that targets the same accession trips
    # the one-biosample rule (an ENA experiment is of one sample) and the route
    # maps to 409 with the user-friendly detail.
    a = await _seed_one_sequenced_sample(ctx, "patch-exp-a")
    b = await _seed_one_sequenced_sample(ctx, "patch-exp-b")

    etag_a = await _get_etag(ctx["wet"], a["sequenced_sample_idx"])
    r1 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=a["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX_DUP"},
        headers={IF_MATCH_HEADER: etag_a},
    )
    assert r1.status_code == 200, r1.text

    etag_b = await _get_etag(ctx["wet"], b["sequenced_sample_idx"])
    r2 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=b["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX_DUP"},
        headers={IF_MATCH_HEADER: etag_b},
    )
    assert r2.status_code == 409
    assert r2.json()["detail"] == (
        "ena_experiment_accession is held by a sequenced_sample of another biosample"
    )


async def test_ena_experiment_accession_is_shared_only_within_one_biosample(ctx):
    # An ENA experiment is one library of one sample, sequenced on one or more
    # lanes, and each lane's run is its own sequenced_sample: a second
    # sequenced_sample of the same biosample takes the experiment accession,
    # while one of another biosample is refused.
    accession = unique_accession("ERX")
    first = await _seed_one_sequenced_sample(ctx, "exp-share")
    etag = await _get_etag(ctx["wet"], first["sequenced_sample_idx"])
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=first["sequenced_sample_idx"]),
        json={"ena_experiment_accession": accession},
        headers={IF_MATCH_HEADER: etag},
    )
    assert resp.status_code == 200, resp.text

    owner_idx = ctx["wet_session"]["principal_idx"]
    body = {
        "prep_protocol_idx": first["protocol_idx"],
        "owner_idx": owner_idx,
        "primary_study_idx": first["study_idx"],
        "metadata": {},
        "ena_experiment_accession": accession,
    }
    same_biosample = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        first["run_idx"],
        first["pool_idx"],
        biosample_idx=first["biosample_idx"],
        sequenced_pool_item_id=_unique_item_id("EXP-SHARE-LANE2"),
        **body,
    )
    assert same_biosample.status_code == 201, same_biosample.text

    other_biosample_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=owner_idx, study_idx=first["study_idx"]
    )
    other_biosample = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        first["run_idx"],
        first["pool_idx"],
        biosample_idx=other_biosample_idx,
        sequenced_pool_item_id=_unique_item_id("EXP-SHARE-OTHER"),
        **body,
    )
    assert other_biosample.status_code == 409, other_biosample.text
    assert other_biosample.json()["detail"] == (
        "ena_experiment_accession is held by a sequenced_sample of another biosample"
    )

    held_by = await ctx["pool"].fetch(
        "SELECT idx FROM qiita.sequenced_sample WHERE ena_experiment_accession = $1",
        accession,
    )
    assert {r["idx"] for r in held_by} == {
        first["sequenced_sample_idx"],
        same_biosample.json()["sequenced_sample_idx"],
    }


async def test_patch_sequenced_sample_ena_run_accession_collision_409(ctx):
    # Same shape as the experiment-accession collision test but exercises
    # the second unique index so both error-map entries are covered.
    a = await _seed_one_sequenced_sample(ctx, "patch-run-a")
    b = await _seed_one_sequenced_sample(ctx, "patch-run-b")

    etag_a = await _get_etag(ctx["wet"], a["sequenced_sample_idx"])
    r1 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=a["sequenced_sample_idx"]),
        json={"ena_run_accession": "ERR9000099"},
        headers={IF_MATCH_HEADER: etag_a},
    )
    assert r1.status_code == 200, r1.text

    etag_b = await _get_etag(ctx["wet"], b["sequenced_sample_idx"])
    r2 = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=b["sequenced_sample_idx"]),
        json={"ena_run_accession": "ERR9000099"},
        headers={IF_MATCH_HEADER: etag_b},
    )
    assert r2.status_code == 409
    assert r2.json()["detail"] == "ena_run_accession already in use"


# ===========================================================================
# PATCH /sequenced-sample/{idx} — body validation
# ===========================================================================


async def test_patch_sequenced_sample_empty_body_422(ctx):
    # at_least_one_field validator on PatchRequestModel rejects empty bodies.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-empty")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 422


async def test_patch_sequenced_sample_extra_field_422(ctx):
    # extra="forbid" on SequencedSamplePatchRequest rejects unknown columns.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-extra")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"ena_experiment_accession": "ERX1", "not_a_field": 5},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 422


async def test_patch_sequenced_sample_supertype_field_422(ctx):
    # owner_idx lives on the prep_sample supertype and is intentionally
    # not in the subtype-only patch body; extra="forbid" rejects it 422.
    seeded = await _seed_one_sequenced_sample(ctx, "patch-super")
    pre_etag = await _get_etag(ctx["wet"], seeded["sequenced_sample_idx"])
    resp = await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"]),
        json={"owner_idx": ctx["wet_session"]["principal_idx"]},
        headers={IF_MATCH_HEADER: pre_etag},
    )
    assert resp.status_code == 422


# ===========================================================================
# GET /api/v1/sequencing-run/{run}/sequenced-sample/list (run-scoped, full rows)
# ===========================================================================
#
# Run-scoped sibling of the pool-scoped list: returns the richer
# SequencedSampleListItem rows for every active sequenced_sample across all
# pools in the run. Auth mirrors the pool list (Scope.PREP_SAMPLE_READ +
# wet_lab_admin); require_sequencing_run_exists 404s an unknown run.


async def _seed_second_pool_on_run(ctx, run_idx, *, suffix: str) -> int:
    """Insert a second sequenced_pool on an existing run; track + return its idx."""
    pool_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequenced_pool"
        " (sequencing_run_idx, run_preflight_blob, run_preflight_filename, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        run_idx,
        b"\x00\x01",
        f"preflight-{suffix}.sqlite",
        ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["sequenced_pool"].append(pool_idx)
    return pool_idx


async def test_list_run_samples_returns_items_across_pools(ctx):
    # A run with two pools, one sample each: the run-scoped list aggregates
    # every active sequenced_sample across the run, ascending by idx.
    run_idx, pool_a = await _seed_run_and_pool(ctx, "run-list")
    pool_b = await _seed_second_pool_on_run(ctx, run_idx, suffix="run-list-b")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="run-list"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    s_a = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_a,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="RUN-A",
    )
    s_b = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_b,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="RUN-B",
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 200, resp.text
    expected = {
        "samples": sorted([s_a, s_b], key=lambda s: s["sequenced_sample_idx"]),
        "count": 2,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert resp.json() == expected


async def test_list_run_samples_carries_read_counts(ctx):
    # The run-scoped list carries the same per-sample read counts as the
    # pool-scoped one — its own copy of the projection, so it needs its own
    # populated-value assertion.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "run-reads")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="run-reads"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    sample = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="RUN-READS",
    )
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET raw_read_count_r1r2 = 1000,"
        " biological_read_count_r1r2 = 900, quality_filtered_read_count_r1r2 = 800,"
        " spikein_read_count_r1r2 = 10 WHERE idx = $1",
        sample["sequenced_sample_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 200, resp.text
    got = next(
        s
        for s in resp.json()["samples"]
        if s["sequenced_sample_idx"] == sample["sequenced_sample_idx"]
    )
    assert got["raw_read_count_r1r2"] == 1000
    assert got["biological_read_count_r1r2"] == 900
    assert got["quality_filtered_read_count_r1r2"] == 800
    assert got["spikein_read_count_r1r2"] == 10
    assert got["fraction_passing_quality_filter"] == pytest.approx(0.8)


async def test_list_run_samples_surfaces_accessions(ctx):
    # The four accession columns surface from the join: set them on the
    # sequenced_sample (ENA) and its biosample, then confirm the row carries
    # the values rather than the null placeholders a fresh sample shows.
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "run-acc")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="run-acc"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    sample = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="RUN-ACC",
    )
    ss_idx = sample["sequenced_sample_idx"]
    bs_idx = sample["biosample_idx"]
    # idx-derived accessions keep the UNIQUE constraints collision-free.
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample"
        " SET ena_experiment_accession = $2, ena_run_accession = $3 WHERE idx = $1",
        ss_idx,
        f"ERX-{ss_idx}",
        f"ERR-{ss_idx}",
    )
    await ctx["pool"].execute(
        "UPDATE qiita.biosample"
        " SET biosample_accession = $2, ena_sample_accession = $3 WHERE idx = $1",
        bs_idx,
        f"SAMEA-{bs_idx}",
        f"ERS-{bs_idx}",
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 200, resp.text
    expected_item = {
        **sample,
        "ena_experiment_accession": f"ERX-{ss_idx}",
        "ena_run_accession": f"ERR-{ss_idx}",
        "biosample_accession": f"SAMEA-{bs_idx}",
        "ena_sample_accession": f"ERS-{bs_idx}",
    }
    assert resp.json()["samples"] == [expected_item]


async def test_list_run_samples_empty(ctx):
    # A run with no sequenced_samples returns the zero-row envelope.
    run_idx, _pool_idx = await _seed_run_and_pool(ctx, "run-empty")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "samples": [],
        "count": 0,
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }


async def test_list_run_samples_unknown_run_404(ctx):
    max_run = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequencing_run")
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=max_run + 100_000)
    )
    assert resp.status_code == 404
    assert "sequencing_run" in resp.json()["detail"]


async def test_list_run_samples_regular_user_role_403(ctx):
    run_idx, _pool_idx = await _seed_run_and_pool(ctx, "run-user")
    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 403
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_list_run_samples_anonymous_401(ctx):
    run_idx, _pool_idx = await _seed_run_and_pool(ctx, "run-anon")
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(
            URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
        )
    assert resp.status_code == 401


async def test_list_run_samples_missing_scope_403(ctx, no_prep_sample_read_client):
    run_idx, _pool_idx = await _seed_run_and_pool(ctx, "run-noscope")
    resp = await no_prep_sample_read_client.get(
        URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=run_idx)
    )
    assert resp.status_code == 403
    assert "prep_sample:read" in resp.json()["detail"]


async def test_list_pool_samples_carries_pacbio_protocol_facts(ctx, build_case5_preflight):
    """A PacBio pool's roster carries sheet_type / twist_adaptor_id /
    syndna_is_twisted, all derived from the stored blob.

    This is the keying that matters: the PacBio composer uses `pacbio_sample_idx`
    as the sequenced_pool_item_id (NOT the barcode — that only locates the BAM on
    disk and is not unique across PacBio protocols), so the sample-idx-keyed map
    from the pre-flight lines up with the roster.
    """
    from qiita_control_plane.preflight import pacbio_protocol_from_blob

    # The SAME builder the ingest-CLI and preflight-reader tests use, so this route
    # is exercised against exactly the bytes those pin. Accessions are populated:
    # `get_pacbio_sample_info` requires them, and a real stored blob always has them
    # (ingest would have refused it otherwise).
    blob = build_case5_preflight().read_bytes()
    facts = pacbio_protocol_from_blob(blob)
    assert facts, "fixture produced no PacBio rows"
    item_id = sorted(facts)[0]
    assert item_id.isdigit(), f"pool-item-id must be pacbio_sample_idx, got {item_id!r}"

    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pool-pacbio")
    # Swap the placeholder bytes for the real PacBio pre-flight.
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_pool SET run_preflight_blob = $1 WHERE idx = $2",
        blob,
        pool_idx,
    )
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="pool-pacbio"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    bs = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    # The pool-item-id IS str(pacbio_sample_idx) — that is what makes the roster join
    # work; submit-pacbio-ingest assigns exactly this.
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=item_id,
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text

    listed = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert listed.status_code == 200, listed.text
    (sample,) = listed.json()["samples"]
    expected = facts[item_id]
    assert sample["sheet_type"] == expected.sheet_type == "pacbio_absquant"
    assert sample["twist_adaptor_id"] == expected.twist_adaptor_id
    assert sample["syndna_is_twisted"] is False


# ---------------------------------------------------------------------------
# host_filter — the resolved plan the roster reports per sample
# ---------------------------------------------------------------------------


async def _bind_host_taxon_field(ctx, study_idx):
    """Create the study's `host_taxon_id` field, bound to the seeded GLOBAL field.

    The binding is the whole point: `biosample_metadata.global_field_idx` is
    populated by trigger only for a globally-linked study field, and that column
    is what the resolver reads. A same-named purely-local field would leave it
    NULL and the sample would (correctly) resolve as having no host set.
    """
    global_field_idx = await ctx["pool"].fetchval(
        "SELECT idx FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_HOST_TAXON_ID,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=global_field_idx,
            display_name=BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
            created_by_idx=ctx["wet_session"]["principal_idx"],
        )
    return field_idx


async def _write_host_taxon(ctx, *, biosample_idx, field_idx, term_idx=None, reason_idx=None):
    """Write the sample's host_taxon_id as either a terminology term or a missing-reason."""
    column = "value_terminology_term_idx" if term_idx is not None else "value_missing_reason_idx"
    await ctx["pool"].execute(
        f"INSERT INTO qiita.biosample_metadata"
        f" (biosample_idx, biosample_study_field_idx, {column}, created_by_idx)"
        f" VALUES ($1, $2, $3, $4)",
        biosample_idx,
        field_idx,
        term_idx if term_idx is not None else reason_idx,
        ctx["wet_session"]["principal_idx"],
    )


async def _seed_illumina_human_profile(ctx, suffix):
    """Seed a host reference pair + an illumina profile for human (9606).

    Returns (human_term_idx, rype_idx, minimap2_idx).
    """
    principal_idx = ctx["wet_session"]["principal_idx"]
    rype_idx = await seed_host_reference(
        ctx["pool"], name=f"hf-rype-{suffix}", created_by_idx=principal_idx
    )
    ctx["created"]["reference"].append(rype_idx)
    minimap2_idx = await seed_host_reference(
        ctx["pool"], name=f"hf-mm2-{suffix}", created_by_idx=principal_idx
    )
    ctx["created"]["reference"].append(minimap2_idx)
    human_term = await fetch_ncbi_taxonomy_term(ctx["pool"], NCBI_TAXONOMY_HUMAN_TERM_ID)
    profile_idx = await seed_host_filter_profile(
        ctx["pool"],
        host_term_idx=human_term["idx"],
        platform=Platform.ILLUMINA,
        rype_reference_idx=rype_idx,
        minimap2_reference_idx=minimap2_idx,
        created_by_idx=principal_idx,
    )
    ctx["created"]["host_filter_profile"].append(profile_idx)
    return human_term["idx"], rype_idx, minimap2_idx


async def _roster_host_filter(ctx, run_idx, pool_idx):
    """GET the pool roster; return {sequenced_pool_item_id: host_filter block}."""
    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_LIST_BY_POOL.format(
            sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
        )
    )
    assert resp.status_code == 200, resp.text
    return {s["sequenced_pool_item_id"]: s["host_filter"] for s in resp.json()["samples"]}


async def test_roster_resolves_host_filter_per_sample(ctx):
    """One pool, four samples, four different host_taxon_id states — the roster
    reports each sample's own resolution, not a pool-wide verdict.

    This is the whole reason the resolution is exposed read-only: an operator can
    see, before submitting anything, exactly which samples would be depleted,
    which would be passed through, and which would abort.
    """
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "hf-mix")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="hf-mix"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    field_idx = await _bind_host_taxon_field(ctx, study_idx)
    human_term_idx, rype_idx, minimap2_idx = await _seed_illumina_human_profile(ctx, "mix")

    samples = {
        name: await _seed_pool_sample(
            ctx,
            run_idx=run_idx,
            pool_idx=pool_idx,
            study_idx=study_idx,
            protocol_idx=protocol_idx,
            suffix=f"HF-{name}",
        )
        for name in ("HUMAN", "WATER", "BLANK", "ABSENT")
    }

    # A human host with a profile -> FILTER against both stages.
    await _write_host_taxon(
        ctx,
        biosample_idx=samples["HUMAN"]["biosample_idx"],
        field_idx=field_idx,
        term_idx=human_term_idx,
    )
    # Deliberately no host -> PASS_THROUGH.
    await _write_host_taxon(
        ctx,
        biosample_idx=samples["WATER"]["biosample_idx"],
        field_idx=field_idx,
        reason_idx=await fetch_missing_value_reason_idx(ctx["pool"], "not applicable"),
    )
    # A control -> CONTROL (a marker; the pool decides what it filters against).
    await _write_host_taxon(
        ctx,
        biosample_idx=samples["BLANK"]["biosample_idx"],
        field_idx=field_idx,
        reason_idx=await fetch_missing_value_reason_idx(ctx["pool"], "missing: control sample"),
    )
    # samples["ABSENT"] gets no host_taxon_id at all -> PASS_THROUGH.

    by_item = await _roster_host_filter(ctx, run_idx, pool_idx)

    human = by_item[samples["HUMAN"]["sequenced_pool_item_id"]]
    assert human["outcome"] == "filter"
    assert human["host_term_idx"] == human_term_idx
    assert human["rype_reference_idx"] == rype_idx
    assert human["minimap2_reference_idx"] == minimap2_idx

    water = by_item[samples["WATER"]["sequenced_pool_item_id"]]
    assert water["outcome"] == "pass_through"
    assert water["rype_reference_idx"] is None

    blank = by_item[samples["BLANK"]["sequenced_pool_item_id"]]
    assert blank["outcome"] == "control"
    assert blank["rype_reference_idx"] is None

    absent = by_item[samples["ABSENT"]["sequenced_pool_item_id"]]
    assert absent["outcome"] == "pass_through"
    assert "no host" in absent["reason"]


async def test_roster_unresolved_when_host_has_no_profile_on_this_platform(ctx):
    """A known host with no build for the run's platform is UNRESOLVED — and its
    reason names the taxon, so an operator can act on it.

    Names the missing profile rather than the host, so the fix (seed a profile)
    is clear.
    """
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "hf-noprof")
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="hf-noprof"
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    field_idx = await _bind_host_taxon_field(ctx, study_idx)
    # A human host, but NO profile seeded for it on any platform.
    human_term = await fetch_ncbi_taxonomy_term(ctx["pool"], NCBI_TAXONOMY_HUMAN_TERM_ID)
    sample = await _seed_pool_sample(
        ctx,
        run_idx=run_idx,
        pool_idx=pool_idx,
        study_idx=study_idx,
        protocol_idx=protocol_idx,
        suffix="HF-NOPROF",
    )
    await _write_host_taxon(
        ctx,
        biosample_idx=sample["biosample_idx"],
        field_idx=field_idx,
        term_idx=human_term["idx"],
    )

    by_item = await _roster_host_filter(ctx, run_idx, pool_idx)
    block = by_item[sample["sequenced_pool_item_id"]]

    assert block["outcome"] == "unresolved"
    # The taxon rides along on the failure, so the message is actionable.
    assert block["host_term_idx"] == human_term["idx"]
    assert "no host_filter_profile" in block["reason"]
    assert block["rype_reference_idx"] is None


# ===========================================================================
# GET /study/{study_idx}/sequenced-sample/{sequenced_sample_idx}
# ===========================================================================


async def test_get_sequenced_sample_in_study_returns_global_and_local_metadata(ctx):
    """Tests the case where a study-linked sequenced_sample carries both a
    globally-linked prep_sample metadata value and a purely-local prep_sample
    row: the study-scoped GET returns the joined row, global_metadata keyed by
    internal_name, and local_metadata keyed by display_name, with an ETag. The
    caller is wet_lab_admin, whose role sees every value.
    """
    seeded = await _seed_one_sequenced_sample(
        ctx,
        "get-in-study",
        metadata={"Design description": "amp-007", "Title": "Wet-lab amplicon prep 007"},
    )
    local_display_name = f"Lab note {secrets.token_hex(4)}"
    metadata_idx, _ = await seed_local_metadata_value(
        ctx["pool"],
        spec=PREP_SAMPLE_METADATA_SPEC,
        entity_idx=seeded["prep_sample_idx"],
        study_idx=seeded["study_idx"],
        display_name=local_display_name,
        value="LOCAL-1",
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.WET_LAB_ADMIN,
        global_metadata={
            "design_description": {
                "display_name": "Design description",
                "description": None,
                "data_type": FieldDataType.TEXT,
                "value": "amp-007",
            },
            "title": {
                "display_name": "Title",
                "description": None,
                "data_type": FieldDataType.TEXT,
                "value": "Wet-lab amplicon prep 007",
            },
        },
        has_metadata=True,
    )
    # The study-scoped response adds this study's purely-local metadata, keyed
    # by display_name, on top of the sequenced-sample-level response.
    expected["local_metadata"] = {
        local_display_name: {
            "display_name": local_display_name,
            "description": None,
            "data_type": FieldDataType.TEXT,
            "value": "LOCAL-1",
        }
    }
    assert rj == expected

    etag = resp.headers[ETAG_HEADER]
    assert etag.startswith('"') and etag.endswith('"')


async def test_get_sequenced_sample_in_study_admin_tier_returns_response(ctx):
    """Tests the case where a regular user holds ADMIN study access (not the
    role bypass): the study_access row admits them, so the study-scoped GET
    returns 200 with empty metadata dicts for a bare sequenced_sample.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-admin-tier")
    await _grant_study_access(
        ctx,
        study_idx=seeded["study_idx"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 200, resp.text
    rj = resp.json()
    expected = _expected_read_response(
        seeded,
        rj=rj,
        owner_idx=ctx["wet_session"]["principal_idx"],
        created_by_idx=ctx["wet_session"]["principal_idx"],
        caller_system_role=SystemRole.USER,
        global_metadata={},
        has_metadata=False,
    )
    expected["local_metadata"] = {}
    assert rj == expected

    etag = resp.headers[ETAG_HEADER]
    assert etag.startswith('"') and etag.endswith('"')


@pytest.mark.parametrize("tier", [Tier.VIEWER, Tier.MEMBER])
async def test_get_sequenced_sample_in_study_viewer_and_member_read(ctx, tier):
    """Tests the case where a regular user's study access is viewer or member:
    the study-scoped GET is 200, since the read requires viewer. Which of the
    sequenced_sample's values each tier then sees is pinned by the metadata
    visibility route tests.
    """
    seeded = await _seed_one_sequenced_sample(ctx, f"get-{tier}")
    await _grant_study_access(
        ctx,
        study_idx=seeded["study_idx"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=tier,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 200, resp.text


async def test_get_sequenced_sample_in_study_no_access_403(ctx):
    """Tests the case where a regular user has no study_access row on the study
    (public-by-absence, below the viewer floor): the GET is 403.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-noaccess")

    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 403, resp.text


async def test_get_sequenced_sample_in_study_public_default_read(ctx):
    """Tests the case where a regular user holds no grant on a study whose
    default tier is public: the default admits a read, so the study-scoped GET
    is 200.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-public")
    await set_study_default_tier(ctx["pool"], study_idx=seeded["study_idx"], tier=Tier.PUBLIC)

    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 200, resp.text


async def test_get_sequenced_sample_by_idx_stays_wet_lab_admin_on_a_public_study(ctx):
    """Tests the case where the sequenced_sample's study has a public default:
    the global GET is a wet-lab read, gated on role rather than on study access,
    so the default does not admit a regular user there.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-global-public")
    await set_study_default_tier(ctx["pool"], study_idx=seeded["study_idx"], tier=Tier.PUBLIC)

    resp = await ctx["user"].get(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=seeded["sequenced_sample_idx"])
    )
    assert resp.status_code == 403, resp.text
    assert str(SystemRole.WET_LAB_ADMIN) in resp.json()["detail"]


async def test_get_sequenced_sample_in_study_anonymous_401(ctx):
    """Tests the case where no Authorization header is sent: require_human
    rejects with 401 before any study or sample read.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-anon")

    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(
            URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
                study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
            )
        )
    assert resp.status_code == 401


async def test_get_sequenced_sample_in_study_missing_scope_403(ctx, no_prep_sample_read_client):
    """Tests the case where the caller's PAT omits Scope.PREP_SAMPLE_READ:
    require_scope rejects with 403 before any DB read.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-noscope")

    resp = await no_prep_sample_read_client.get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 403
    assert "prep_sample:read" in resp.json()["detail"]


async def test_get_sequenced_sample_in_study_nonexistent_study_404(ctx):
    """Tests the case where study_idx does not exist: require_study_exists
    returns 404 even for the wet_lab_admin whose role bypasses the tier check.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-nostudy")
    max_study = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=max_study + 100_000, sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 404, resp.text


async def test_get_sequenced_sample_in_study_not_linked_404(ctx):
    """Tests the case where the sequenced_sample's prep_sample has no link to
    the path study: the GET is 404 with the same wording as a nonexistent
    sample so existence never leaks across the study boundary.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-unlinked")
    # A second study the sample's prep_sample is not linked to.
    other_study_idx = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="get-unlinked-other"
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=other_study_idx, sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_get_sequenced_sample_in_study_retired_link_404(ctx):
    """Tests the case where the supertype prep_sample's link to the path study
    is retired while the prep_sample itself stays active: the GET is 404, so a
    retired link withdraws read access instead of leaving the record fully
    visible.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-retlink")
    await retire_prep_sample_to_study_link(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        study_idx=seeded["study_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_get_sequenced_sample_in_study_retired_404(ctx):
    """Tests the case where the supertype prep_sample is retired while its
    study link remains: the link check passes, then the retired carve-out
    returns 404 (mirroring the sequenced-sample-level read).
    """
    seeded = await _seed_one_sequenced_sample(ctx, "get-retired")
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert resp.status_code == 404, resp.text
    assert "not found" in resp.json()["detail"]


# ===========================================================================
# PATCH /api/v1/study/{study_idx}/sequenced-sample/{sequenced_sample_idx}/metadata
# ===========================================================================


async def _patch_sequenced_metadata(
    client, study_idx, sequenced_sample_idx, metadata, *, global_internal_names=None
):
    """PATCH the study-scoped sequenced-sample metadata route with a metadata dict.

    global_internal_names None omits the flag from the body, exercising the
    route's own default rather than restating it.
    """
    body = {"metadata": metadata}
    if global_internal_names is not None:
        body["global_internal_names"] = global_internal_names
    return await client.patch(
        URL_SEQUENCED_SAMPLE_METADATA_BY_STUDY.format(
            study_idx=study_idx, sequenced_sample_idx=sequenced_sample_idx
        ),
        json=body,
    )


async def _seed_prep_global_field(ctx, *, data_type=FieldDataType.TEXT):
    """Seed one prep_sample global field; track it.

    Returns (global_field_idx, display_name, internal_name). The two names are
    deliberately distinct spellings, matching every global field the migrations
    seed.
    """
    token = secrets.token_hex(4)
    display_name = f"Field {token}"
    internal_name = f"field_{token}"
    global_idx = await seed_prep_sample_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["prep_sample_global_field"].append(global_idx)
    return global_idx, display_name, internal_name


async def test_patch_sequenced_sample_metadata_inserts_global_and_local(ctx):
    """Tests the case where a wet_lab_admin upserts one globally-linked value and
    one purely-local value on a sequenced_sample's prep_sample: both are
    INSERTED, reported per field in input order with scope, stored value, and the
    internal_name each reads back under -- populated for the global field, None
    for the local one.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-ins")
    _global_idx, global_name, global_internal = await _seed_prep_global_field(ctx)
    local_name = f"Local {secrets.token_hex(4)}"
    await seed_local_study_field(
        ctx["pool"],
        spec=PREP_SAMPLE_METADATA_SPEC,
        study_idx=seeded["study_idx"],
        display_name=local_name,
        created_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_sequenced_metadata(
        ctx["wet"],
        seeded["study_idx"],
        seeded["sequenced_sample_idx"],
        {global_name: "GVAL", local_name: "LVAL"},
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


async def test_patch_sequenced_sample_metadata_updates_existing_value(ctx):
    """Tests the case where a second write to the same field with a new value
    overwrites in place: the outcome is UPDATED and the new value is stored.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-upd")
    _global_idx, name, internal_name = await _seed_prep_global_field(ctx)
    first = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "V1"}
    )
    assert first.status_code == 200, first.text

    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "V2"}
    )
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


async def test_patch_sequenced_sample_metadata_unchanged_on_identical_value(ctx):
    """Tests the case where a field is rewritten with its current value: the
    outcome is UNCHANGED and nothing is modified.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-unch")
    _global_idx, name, internal_name = await _seed_prep_global_field(ctx)
    first = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "SAME"}
    )
    assert first.status_code == 200, first.text

    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "SAME"}
    )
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


async def test_patch_sequenced_sample_metadata_internal_name_is_the_read_key(ctx):
    """Tests the case where a caller writes a global field by display_name and
    then reads the sequenced_sample back: the reported internal_name is the key
    global_metadata carries, while the display_name the caller sent appears in
    neither metadata map.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-roundtrip")
    _global_idx, global_name, global_internal = await _seed_prep_global_field(ctx)

    written = await _patch_sequenced_metadata(
        ctx["wet"],
        seeded["study_idx"],
        seeded["sequenced_sample_idx"],
        {global_name: "GVAL"},
    )
    assert written.status_code == 200, written.text

    read = await ctx["wet"].get(
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert read.status_code == 200, read.text

    read_body = read.json()
    assert written.json()["results"][global_name]["internal_name"] == global_internal
    assert read_body["global_metadata"][global_internal]["value"] == "GVAL"
    assert global_name not in read_body["global_metadata"]
    assert global_name not in read_body["local_metadata"]


async def test_patch_sequenced_sample_metadata_internal_name_keying_round_trips(ctx):
    """Tests the case where the body sets global_internal_names and keys a global
    prep_sample field on its internal_name: the key the caller sent is the key
    global_metadata carries, so the sent and read keys match.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-intname")
    _global_idx, global_name, global_internal = await _seed_prep_global_field(ctx)

    written = await _patch_sequenced_metadata(
        ctx["wet"],
        seeded["study_idx"],
        seeded["sequenced_sample_idx"],
        {global_internal: "IVAL"},
        global_internal_names=True,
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
        URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX.format(
            study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
        )
    )
    assert read.status_code == 200, read.text
    read_body = read.json()
    assert read_body["global_metadata"][global_internal]["value"] == "IVAL"
    assert global_name not in read_body["global_metadata"]


async def test_patch_sequenced_sample_metadata_unknown_field_422(ctx):
    """Tests the case where a metadata key resolves to no field on the study:
    the write is rejected 422 rather than creating a field.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-unk")
    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"No Such Field": "x"}
    )
    assert resp.status_code == 422, resp.text
    assert "unknown metadata fields" in resp.json()["detail"]


async def test_patch_sequenced_sample_metadata_parse_422(ctx):
    """Tests the case where a value cannot be parsed as the field's data_type:
    a non-numeric text for a NUMERIC field is a 422.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-parse")
    _global_idx, name, _internal_name = await _seed_prep_global_field(
        ctx, data_type=FieldDataType.NUMERIC
    )
    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "not-a-number"}
    )
    assert resp.status_code == 422, resp.text
    assert "could not parse" in resp.json()["detail"]


async def test_patch_sequenced_sample_metadata_foreign_study_409(ctx):
    """Tests the case where a global slot already carries another study's value:
    writing a different value from a second study is a cross-study slot
    collision (409), not an in-place overwrite.
    """
    wet_idx = ctx["wet_session"]["principal_idx"]
    study_a = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-fs-a")
    study_b = await _seed_study(ctx, owner_idx=wet_idx, suffix="patch-fs-b")
    bs_idx = await _seed_biosample_linked_to_study(ctx, owner_idx=wet_idx, study_idx=study_a)
    await seed_biosample_to_study_link(
        ctx["pool"], biosample_idx=bs_idx, study_idx=study_b, created_by_idx=wet_idx
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "patch-fs")
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    post = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=wet_idx,
        sequenced_pool_item_id=_unique_item_id("PATCHFS"),
        primary_study_idx=study_a,
        secondary_study_idxs=[study_b],
    )
    assert post.status_code == 201, post.text
    ss_idx = post.json()["sequenced_sample_idx"]
    _global_idx, name, internal_name = await _seed_prep_global_field(ctx)

    # Study A writes the global value first (contributing study = A).
    first = await _patch_sequenced_metadata(ctx["wet"], study_a, ss_idx, {name: "VAL-A"})
    assert first.status_code == 200, first.text

    # Study B writing a different value to the same global slot collides.
    resp = await _patch_sequenced_metadata(ctx["wet"], study_b, ss_idx, {name: "VAL-B"})
    assert resp.status_code == 409, resp.text


async def test_patch_sequenced_sample_metadata_empty_body_422(ctx):
    """Tests the case where the metadata dict is empty: rejected at the wire
    boundary (min_length=1).
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-empty")
    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {}
    )
    assert resp.status_code == 422, resp.text


async def test_patch_sequenced_sample_metadata_not_linked_404(ctx):
    """Tests the case where the sequenced_sample's prep_sample is not linked to
    the path study: 404, the same wording as a nonexistent sample.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-nolink")
    other_study = await _seed_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="patch-nolink-other"
    )
    resp = await _patch_sequenced_metadata(
        ctx["wet"], other_study, seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


async def test_patch_sequenced_sample_metadata_retired_link_404(ctx):
    """Tests the case where the supertype prep_sample's link to the path study
    is retired while the prep_sample itself stays active: the metadata write is
    404, so a retired link withdraws write access rather than only read access.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-retlink")
    await retire_prep_sample_to_study_link(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        study_idx=seeded["study_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 404, resp.text
    assert "not linked" in resp.json()["detail"]


@pytest.mark.parametrize("value_exists", [False, True], ids=["insert", "overwrite"])
async def test_patch_sequenced_sample_metadata_link_retired_mid_write_404(
    ctx, study_link_gate_reports_live, value_exists
):
    """Tests the case where the prep_sample's study link is retired after the
    route's gate cleared it: the database refuses the write and the route answers
    the same 404 the gate would have, naming the requested sequenced_sample_idx
    rather than the supertype idx the metadata keys on.
    """
    suffix = "patch-race-over" if value_exists else "patch-race-ins"
    seeded = await _seed_one_sequenced_sample(ctx, suffix)
    global_idx, global_name, _global_internal = await _seed_prep_global_field(ctx)
    if value_exists:
        seed_resp = await _patch_sequenced_metadata(
            ctx["wet"],
            seeded["study_idx"],
            seeded["sequenced_sample_idx"],
            {global_name: "BEFORE"},
        )
        assert seed_resp.status_code == 200, seed_resp.text
    await retire_prep_sample_to_study_link(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        study_idx=seeded["study_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )

    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {global_name: "AFTER"}
    )
    assert resp.status_code == 404, resp.text
    expected_detail = (
        f"sequenced_sample {seeded['sequenced_sample_idx']} is not linked"
        f" to study {seeded['study_idx']}"
    )
    assert resp.json()["detail"] == expected_detail

    # The refused write left the slot as it was.
    stored_value = await ctx["pool"].fetchval(
        "SELECT value_text FROM qiita.prep_sample_metadata"
        " WHERE prep_sample_idx = $1 AND global_field_idx = $2",
        seeded["prep_sample_idx"],
        global_idx,
    )
    assert stored_value == ("BEFORE" if value_exists else None)


async def test_patch_sequenced_sample_metadata_retired_409(ctx):
    """Tests the case where the supertype prep_sample is retired: its metadata
    cannot be written (409), checked after the link passes.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-ret")
    await _retire_prep_sample(
        ctx["pool"],
        prep_sample_idx=seeded["prep_sample_idx"],
        retired_by_idx=ctx["wet_session"]["principal_idx"],
    )
    resp = await _patch_sequenced_metadata(
        ctx["wet"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 409, resp.text
    assert "retired" in resp.json()["detail"]


async def test_patch_sequenced_sample_metadata_anonymous_401(ctx):
    """Tests the case where no Authorization header is sent: 401 before any read."""
    seeded = await _seed_one_sequenced_sample(ctx, "patch-anon")
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.patch(
            URL_SEQUENCED_SAMPLE_METADATA_BY_STUDY.format(
                study_idx=seeded["study_idx"], sequenced_sample_idx=seeded["sequenced_sample_idx"]
            ),
            json={"metadata": {"F": "x"}},
        )
    assert resp.status_code == 401


async def test_patch_sequenced_sample_metadata_missing_scope_403(ctx, no_prep_sample_write_client):
    """Tests the case where the caller's PAT omits Scope.PREP_SAMPLE_WRITE: 403
    before any DB read.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-noscope")
    resp = await _patch_sequenced_metadata(
        no_prep_sample_write_client, seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 403
    assert "prep_sample:write" in resp.json()["detail"]


async def test_patch_sequenced_sample_metadata_viewer_tier_403(ctx):
    """Tests the case where a regular user's study access is viewer, below the
    MEMBER minimum: the write is 403.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-viewer")
    await _grant_study_access(
        ctx,
        study_idx=seeded["study_idx"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    resp = await _patch_sequenced_metadata(
        ctx["user"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 403, resp.text


async def test_patch_sequenced_sample_metadata_member_tier_writes(ctx):
    """Tests the case where a regular user with MEMBER study access writes a
    public-tier global field: the MEMBER minimum is satisfied and the value is
    INSERTED.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-member")
    _global_idx, name, internal_name = await _seed_prep_global_field(ctx)
    await _grant_study_access(
        ctx,
        study_idx=seeded["study_idx"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.MEMBER,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    resp = await _patch_sequenced_metadata(
        ctx["user"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "MVAL"}
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["results"][name]["outcome"] == "inserted"


async def test_patch_sequenced_sample_metadata_no_access_403(ctx):
    """Tests the case where a regular user has no study_access row on the study:
    the write is 403.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-noaccess")
    resp = await _patch_sequenced_metadata(
        ctx["user"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 403, resp.text


async def test_patch_sequenced_sample_metadata_public_default_403(ctx):
    """Tests the case where the study's default tier is public and the regular
    user holds no grant: the default admits a read and no write, so the write
    is 403.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-public")
    await set_study_default_tier(ctx["pool"], study_idx=seeded["study_idx"], tier=Tier.PUBLIC)
    resp = await _patch_sequenced_metadata(
        ctx["user"], seeded["study_idx"], seeded["sequenced_sample_idx"], {"F": "x"}
    )
    assert resp.status_code == 403, resp.text


async def test_patch_sequenced_sample_metadata_admin_tier_writes(ctx):
    """Tests the case where a regular user with ADMIN study access (not the role
    bypass) writes metadata: the value is INSERTED.
    """
    seeded = await _seed_one_sequenced_sample(ctx, "patch-admin")
    _global_idx, name, internal_name = await _seed_prep_global_field(ctx)
    await _grant_study_access(
        ctx,
        study_idx=seeded["study_idx"],
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
        granted_by_idx=ctx["wet_session"]["principal_idx"],
    )
    resp = await _patch_sequenced_metadata(
        ctx["user"], seeded["study_idx"], seeded["sequenced_sample_idx"], {name: "AVAL"}
    )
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
# Sequencing-run lock + staged-roster reject on the native import
# ===========================================================================


async def _seed_roster_case(ctx, suffix: str) -> tuple[int, int, int, int, int]:
    """Seed one roster test's precondition chain: run, pool, study, a
    biosample linked to the study, and the prep-protocol idx. The wet_lab_admin
    principal owns every row, so the default POST passes the route's ownership
    and study-admin gates."""
    run_idx, pool_idx = await _seed_run_and_pool(ctx, suffix)
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix=suffix)
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    return run_idx, pool_idx, study_idx, bs_idx, protocol_idx


def _roster_case_body(
    ctx,
    *,
    study_idx: int,
    bs_idx: int,
    protocol_idx: int,
    suffix: str,
    accession: str | None = None,
) -> dict:
    """The happy-path POST body for one roster case; `accession` sets
    ena_run_accession when the case needs one (roster staging refuses a pool
    row without it)."""
    body = {
        "biosample_idx": bs_idx,
        "prep_protocol_idx": protocol_idx,
        "owner_idx": ctx["wet_session"]["principal_idx"],
        "sequenced_pool_item_id": _unique_item_id(suffix),
        "primary_study_idx": study_idx,
    }
    if accession is not None:
        body["ena_run_accession"] = accession
    return body


async def _seed_download_ticket(ctx, *, pool_idx: int, state: str) -> int:
    """Direct-INSERT one download-ena-study work_ticket on the pool; track it
    for teardown (its sequenced_pool_idx FK is RESTRICT). A failed ticket
    carries the failure surface work_ticket_failure_consistent demands; every
    other state keeps those columns NULL."""
    failed = state == WorkTicketState.FAILED.value
    ticket_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  sequenced_pool_idx, state, failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, $4::qiita.scope_target_kind, $5,"
        "         $6::qiita.work_ticket_state, $7::qiita.failure_type,"
        "         $8::qiita.work_ticket_failure_stage, $9)"
        " RETURNING work_ticket_idx",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        ctx["wet_session"]["principal_idx"],
        ScopeTargetKind.SEQUENCED_POOL.value,
        pool_idx,
        state,
        FailureType.PERMANENT.value if failed else None,
        WorkTicketFailureStage.SUBMISSION.value if failed else None,
        "seeded failure" if failed else None,
    )
    ctx["created"]["work_ticket"].append(ticket_idx)
    return ticket_idx


async def _observed_waiter_on_run_lock(pool, run_idx: int, task: asyncio.Task) -> None:
    """Wait until `task` is queued on the run's (POOL_RESOLVE_LOCK_CLASS, run_idx)
    advisory lock in this database, failing if it ended first."""
    await asyncio.wait_for(
        until_advisory_lock_awaited(
            pool, lock_class=POOL_RESOLVE_LOCK_CLASS, key=run_idx & INT4_MASK, task=task
        ),
        timeout=10,
    )
    assert not task.done(), "the task ended without waiting on the run lock"


@pytest.mark.parametrize(
    "state",
    [
        WorkTicketState.PROCESSING.value,
        WorkTicketState.COMPLETED.value,
        WorkTicketState.NO_DATA.value,
        WorkTicketState.QUEUED.value,
    ],
)
async def test_import_rejects_when_pool_roster_already_staged(ctx, state):
    """The pool's latest download ticket in a roster-read state refuses the
    POST with 409 whose detail names the pool idx, the ticket idx, and the
    state; the transaction rolls back, so no prep_sample or sequenced_sample
    row survives the refusal."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "roster-rej")
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=pool_idx, state=state)
    prep_before = await ctx["pool"].fetchval("SELECT count(*) FROM qiita.prep_sample")

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="ROSTER-REJ",
            accession=unique_ena_accession("ERR"),
        ),
    )

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert f"sequenced_pool {pool_idx}" in detail
    assert str(ticket_idx) in detail
    assert f"'{state}'" in detail
    assert f"sequencing_run {run_idx}" in detail
    assert (
        await ctx["pool"].fetchval(
            "SELECT count(*) FROM qiita.sequenced_sample WHERE sequenced_pool_idx = $1",
            pool_idx,
        )
        == 0
    )
    assert await ctx["pool"].fetchval("SELECT count(*) FROM qiita.prep_sample") == prep_before


@pytest.mark.parametrize(
    "state",
    [
        WorkTicketState.PENDING.value,
        WorkTicketState.FAILED.value,
        WorkTicketState.CANCELLED.value,
        None,
    ],
    ids=[
        WorkTicketState.PENDING.value,
        WorkTicketState.FAILED.value,
        WorkTicketState.CANCELLED.value,
        "no-ticket",
    ],
)
async def test_import_allowed_states(ctx, state):
    """States that do not mean the roster was read stay open: pending (the
    read has not run yet; the shared lock closes that window), failed or
    cancelled (the next dispatch re-reads the roster live), and a pool with no
    download ticket at all each accept the sample with 201."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(
        ctx, "roster-allow"
    )
    if state is not None:
        await _seed_download_ticket(ctx, pool_idx=pool_idx, state=state)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="ROSTER-ALLOW",
            accession=unique_ena_accession("ERR"),
        ),
    )
    assert resp.status_code == 201, resp.text


@pytest.mark.parametrize(
    "older, newer, expected",
    [
        (WorkTicketState.PROCESSING.value, WorkTicketState.FAILED.value, 201),
        (WorkTicketState.FAILED.value, WorkTicketState.COMPLETED.value, 409),
    ],
    ids=["staged-then-failed", "failed-then-staged"],
)
async def test_import_latest_download_ticket_wins(ctx, older, newer, expected):
    """Only the pool's newest download ticket judges the roster: a processing
    ticket superseded by a newer failed one leaves the pool open (201), while
    a failed ticket superseded by a newer completed one refuses it (409)."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(
        ctx, "roster-latest"
    )
    await _seed_download_ticket(ctx, pool_idx=pool_idx, state=older)
    await _seed_download_ticket(ctx, pool_idx=pool_idx, state=newer)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="ROSTER-LATEST",
            accession=unique_ena_accession("ERR"),
        ),
    )
    assert resp.status_code == expected, resp.text


async def test_import_waits_out_held_sequencing_run_lock(ctx):
    """The route takes its sequencing_run advisory key before inserting: a raw
    connection holds (POOL_RESOLVE_LOCK_CLASS, run_idx) open, the POST fires
    as a task, and the test waits until the route's backend is queued on that
    key (bounded wait). The raw
    transaction then exits (commit or rollback), releasing the lock, and the
    POST must complete 201."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "roster-lock")
    body = _roster_case_body(
        ctx,
        study_idx=study_idx,
        bs_idx=bs_idx,
        protocol_idx=protocol_idx,
        suffix="ROSTER-LOCK",
        accession=unique_ena_accession("ERR"),
    )
    conn = await ctx["pool"].acquire()
    post_task = None
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                run_idx & INT4_MASK,
            )
            post_task = asyncio.create_task(
                _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **body)
            )
            await _observed_waiter_on_run_lock(ctx["pool"], run_idx, post_task)
    finally:
        await ctx["pool"].release(conn)
        if post_task is not None:
            resp = await asyncio.wait_for(post_task, timeout=30)
    assert resp.status_code == 201, resp.text


async def test_import_staged_check_reads_under_the_run_lock(ctx):
    """The staged-roster check must read the ticket's state AFTER the route
    takes the run lock, not before: a ticket flipped to `processing` while
    the POST is parked waiting for a held lock is still caught once the lock
    is granted, 409, not a stale pre-lock read that would have let it
    through."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(
        ctx, "roster-under"
    )
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=pool_idx, state="pending")
    body = _roster_case_body(
        ctx,
        study_idx=study_idx,
        bs_idx=bs_idx,
        protocol_idx=protocol_idx,
        suffix="ROSTER-UNDER",
        accession=unique_ena_accession("ERR"),
    )
    conn = await ctx["pool"].acquire()
    post_task = None
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                run_idx & INT4_MASK,
            )
            post_task = asyncio.create_task(
                _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **body)
            )
            await _observed_waiter_on_run_lock(ctx["pool"], run_idx, post_task)
            await conn.execute(
                "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
                ticket_idx,
                WorkTicketState.PROCESSING.value,
            )
    finally:
        await ctx["pool"].release(conn)
        if post_task is not None:
            resp = await asyncio.wait_for(post_task, timeout=30)
    assert resp.status_code == 409, resp.text


async def test_native_insert_lands_in_staged_roster(ctx, monkeypatch, tmp_path):
    """A native insert racing the download roster read lands in the staged
    roster. One sample is registered and committed first; a second POST is
    then parked inside the composer (gated) while it holds the run's advisory
    lock, and _stage_ena_run_roster is launched alongside. The test waits
    until staging is queued on the route's key (bounded wait), releases the
    gate, and asserts the POST answered 201 and the staged ena_run_map.parquet
    carries the new sample's ena_run_accession next to the
    pre-existing one."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "roster-race")
    pre_accession = unique_ena_accession("ERR")
    pre_resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="ROSTER-PRE",
            accession=pre_accession,
        ),
    )
    assert pre_resp.status_code == 201, pre_resp.text

    gate_reached = asyncio.Event()
    release_gate = asyncio.Event()
    orig_import = sequenced_sample_routes.import_sequenced_prep_sample

    async def gated_import(*args, **kwargs):
        gate_reached.set()
        await release_gate.wait()
        return await orig_import(*args, **kwargs)

    monkeypatch.setattr(sequenced_sample_routes, "import_sequenced_prep_sample", gated_import)

    new_accession = unique_ena_accession("ERR")
    post_task = asyncio.create_task(
        _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            **_roster_case_body(
                ctx,
                study_idx=study_idx,
                bs_idx=bs_idx,
                protocol_idx=protocol_idx,
                suffix="ROSTER-NEW",
                accession=new_accession,
            ),
        )
    )
    stage_task = None
    try:
        await asyncio.wait_for(gate_reached.wait(), timeout=10)
        stage_task = asyncio.create_task(
            _stage_ena_run_roster(
                ctx["pool"],
                pool_idx,
                sequencing_run_idx=run_idx,
                workspace=tmp_path / "ws",
            )
        )
        await _observed_waiter_on_run_lock(ctx["pool"], run_idx, stage_task)
    finally:
        release_gate.set()
        tasks = [post_task] + ([stage_task] if stage_task is not None else [])
        results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=30)
    assert not any(isinstance(result, BaseException) for result in results), results
    post_resp, bindings = results
    assert post_resp.status_code == 201, post_resp.text

    import pyarrow.parquet as pq

    staged_path = tmp_path / "ws" / "ena_run_map.parquet"
    assert bindings == {ENA_RUN_MAP_BINDING: staged_path}
    staged_accessions = pq.read_table(staged_path).column("ena_run_accession").to_pylist()
    assert pre_accession in staged_accessions
    assert new_accession in staged_accessions


def test_study_and_roster_lock_waits_are_bounded_below_the_cli_http_timeout():
    """The create may wait for its studies and then for the run. Together the waits
    must stay under the CLI's own HTTP timeout, or a caller times out its own socket
    read before this route's 503 arrives."""
    waits = LOCK_WAIT_TIMEOUT_MS / 1000 + sequenced_sample_routes._ROSTER_LOCK_WAIT_TIMEOUT_S
    assert waits < CLI_HTTP_TIMEOUT_SECONDS


@pytest.mark.parametrize(
    "module, lock, take",
    [
        (sequenced_sample_routes, "lock_sequencing_run", "_lock_run_or_503"),
        (route_helpers, "hold_studies", "hold_studies_or_503"),
    ],
    ids=["run", "studies"],
)
@pytest.mark.parametrize(
    "exc, timed_out",
    [
        (TimeoutError, True),
        (asyncpg.QueryCanceledError, True),
        (asyncpg.DeadlockDetectedError, False),
    ],
)
async def test_only_a_lock_timeout_is_a_503(monkeypatch, module, lock, take, exc, timed_out):
    async def fail(*args, **kwargs):
        raise exc("probe")

    monkeypatch.setattr(module, lock, fail)
    with pytest.raises(HTTPException if timed_out else exc) as raised:
        await getattr(module, take)(None, 1)
    if timed_out:
        assert raised.value.status_code == 503


async def test_import_lock_timeout_maps_to_503(ctx, monkeypatch):
    """A real, held advisory lock exhausts the route's (shrunk for the test)
    wait: 503 names the sequencing_run and carries Retry-After at the
    module's real constant, no row is written, and the lock's release lets a
    follow-up POST succeed."""
    monkeypatch.setattr(sequenced_sample_routes, "_ROSTER_LOCK_WAIT_TIMEOUT_S", 0.3)
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "roster-busy")
    body = _roster_case_body(
        ctx,
        study_idx=study_idx,
        bs_idx=bs_idx,
        protocol_idx=protocol_idx,
        suffix="ROSTER-BUSY",
        accession=unique_ena_accession("ERR"),
    )
    conn = await ctx["pool"].acquire()
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                run_idx & INT4_MASK,
            )
            resp = await asyncio.wait_for(
                _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **body), timeout=10
            )
    finally:
        await ctx["pool"].release(conn)

    assert resp.status_code == 503, resp.text
    assert f"sequencing_run {run_idx}" in resp.json()["detail"]
    assert resp.headers.get("retry-after") == sequenced_sample_routes._ROSTER_LOCK_RETRY_AFTER_S
    assert (
        await ctx["pool"].fetchval(
            "SELECT count(*) FROM qiita.sequenced_sample WHERE sequenced_pool_idx = $1",
            pool_idx,
        )
        == 0
    )

    body["sequenced_pool_item_id"] = body["sequenced_pool_item_id"] + "-retry"
    resp2 = await _post_sequenced_sample(ctx["wet"], ctx, run_idx, pool_idx, **body)
    assert resp2.status_code == 201, resp2.text


# same-pattern-ok: the sibling of the biosample import deadlock case in
# test_biosample.py, differing only in which route is driven and which call is
# made to deadlock; this repo marks route twins rather than factoring them.
async def test_import_sequenced_sample_deadlock_503(ctx, monkeypatch):
    """Tests the case where the database aborts the import to break a lock
    tie: the caller is told the condition is transient rather than receiving an
    unclassified failure.
    """
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "deadlock")
    study_idx = await _seed_study(ctx, owner_idx=ctx["wet_session"]["principal_idx"], suffix="dead")
    bs_idx = await _seed_biosample_linked_to_study(
        ctx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        study_idx=study_idx,
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)

    async def _deadlock(conn, **kwargs):
        raise asyncpg.DeadlockDetectedError("deadlock detected")

    monkeypatch.setattr(sequenced_sample_routes, "import_sequenced_prep_sample", _deadlock)

    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id("DEADLOCK"),
        primary_study_idx=study_idx,
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


# ===========================================================================
# GET /study/{study_idx}/sequenced-pool — the study-first pool listing
# ===========================================================================


async def _seed_ss_in_pool(ctx, *, study_idx, run_idx, pool_idx, suffix):
    """Land one sequenced_sample for `study_idx` in a GIVEN (run, pool), so a
    test can place several samples in the same pool. Returns the composer JSON.
    """
    bs_idx = await _seed_biosample_linked_to_study(
        ctx, owner_idx=ctx["wet_session"]["principal_idx"], study_idx=study_idx
    )
    protocol_idx = await _fetch_prep_protocol_idx(ctx)
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        biosample_idx=bs_idx,
        prep_protocol_idx=protocol_idx,
        owner_idx=ctx["wet_session"]["principal_idx"],
        sequenced_pool_item_id=_unique_item_id(suffix.upper()),
        primary_study_idx=study_idx,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_list_sequenced_pools_in_study_groups_samples_to_distinct_pools(ctx):
    # Three samples in one pool collapse to a single row whose sample_count is 3.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-one"
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pools-one")
    for n in range(3):
        await _seed_ss_in_pool(
            ctx, study_idx=study_idx, run_idx=run_idx, pool_idx=pool_idx, suffix=f"p1-{n}"
        )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["study_idx"] == study_idx
    assert body["count"] == 1
    assert body["truncated"] is False
    assert len(body["sequenced_pool"]) == 1
    row = body["sequenced_pool"][0]
    assert row["sequenced_pool_idx"] == pool_idx
    assert row["sequencing_run_idx"] == run_idx
    assert row["sample_count"] == 3
    # run_preflight_filename is run-level operator metadata and is withheld from
    # this viewer-tier study surface.
    assert "run_preflight_filename" not in row
    # _seed_run_and_pool leaves instrument_model unset.
    assert row["instrument_model"] is None


async def test_list_sequenced_pools_in_study_sample_count_excludes_other_studies(ctx):
    # One pool holds this study's sample AND another study's two samples; the
    # row's sample_count counts only this study's. Fails if the COUNT loses its
    # pts.study_idx = $1 scope (it would report 3).
    study_a = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-xsa"
    )
    study_b = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-xsb"
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pools-xs")
    await _seed_ss_in_pool(ctx, study_idx=study_a, run_idx=run_idx, pool_idx=pool_idx, suffix="xsa")
    await _seed_ss_in_pool(
        ctx, study_idx=study_b, run_idx=run_idx, pool_idx=pool_idx, suffix="xsb1"
    )
    await _seed_ss_in_pool(
        ctx, study_idx=study_b, run_idx=run_idx, pool_idx=pool_idx, suffix="xsb2"
    )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_a))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    row = body["sequenced_pool"][0]
    assert row["sequenced_pool_idx"] == pool_idx
    # Only study_a's one sample, not the three the pool holds across studies.
    assert row["sample_count"] == 1


async def test_list_sequenced_pools_in_study_excludes_not_yet_pooled_samples(ctx):
    # A sequenced_sample not yet in a pool (sequenced_pool_idx IS NULL) contributes
    # no row: the INNER JOIN on sequenced_pool drops it, while a pooled sample stays.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-null"
    )
    run_keep, pool_keep = await _seed_run_and_pool(ctx, "null-keep")
    run_drop, pool_drop = await _seed_run_and_pool(ctx, "null-drop")
    await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_keep, pool_idx=pool_keep, suffix="nk"
    )
    dropped = await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_drop, pool_idx=pool_drop, suffix="nd"
    )
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET sequenced_pool_idx = NULL,"
        " sequenced_pool_item_id = NULL WHERE idx = $1",
        dropped["sequenced_sample_idx"],
    )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    assert body["sequenced_pool"][0]["sequenced_pool_idx"] == pool_keep


async def test_list_sequenced_pools_in_study_spans_multiple_pools_and_runs_newest_first(ctx):
    # Two runs, with two pools on the first run; ordering is run DESC then pool
    # DESC, and each pool reports only this study's sample it holds.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-multi"
    )
    run_a, pool_a1 = await _seed_run_and_pool(ctx, "multi-a")
    pool_a2 = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequenced_pool"
        " (sequencing_run_idx, run_preflight_blob, run_preflight_filename, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        run_a,
        b"\x03\x04\x05",  # distinct blob: one pool per (run, preflight hash)
        "preflight-multi-a2.sqlite",
        ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["sequenced_pool"].append(pool_a2)
    run_b, pool_b1 = await _seed_run_and_pool(ctx, "multi-b")
    # Give run_b a non-null instrument_model to prove it surfaces.
    await ctx["pool"].execute(
        "UPDATE qiita.sequencing_run SET instrument_model = 'Illumina MiSeq' WHERE idx = $1",
        run_b,
    )

    await _seed_ss_in_pool(ctx, study_idx=study_idx, run_idx=run_a, pool_idx=pool_a1, suffix="ma1")
    await _seed_ss_in_pool(ctx, study_idx=study_idx, run_idx=run_a, pool_idx=pool_a2, suffix="ma2")
    await _seed_ss_in_pool(ctx, study_idx=study_idx, run_idx=run_b, pool_idx=pool_b1, suffix="mb1")

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 3
    pairs = [(p["sequencing_run_idx"], p["sequenced_pool_idx"]) for p in body["sequenced_pool"]]
    # run DESC, then pool DESC within a run.
    assert pairs == sorted(pairs, reverse=True)
    assert (run_b, pool_b1) == pairs[0]
    by_pool = {p["sequenced_pool_idx"]: p for p in body["sequenced_pool"]}
    assert by_pool[pool_b1]["instrument_model"] == "Illumina MiSeq"
    assert all(p["sample_count"] == 1 for p in body["sequenced_pool"])


async def test_list_sequenced_pools_in_study_excludes_retired_and_flagged(ctx):
    # A pool is listed only while it holds a qualifying sample: retiring the
    # link, retiring the prep_sample, or flagging ena_status each drops the pool.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-excl"
    )
    owner_idx = ctx["user_session"]["principal_idx"]
    _run_keep, pool_keep = await _seed_run_and_pool(ctx, "excl-keep")
    run_link, pool_link = await _seed_run_and_pool(ctx, "excl-link")
    run_prep, pool_prep = await _seed_run_and_pool(ctx, "excl-prep")
    run_ena, pool_ena = await _seed_run_and_pool(ctx, "excl-ena")

    keep = await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=_run_keep, pool_idx=pool_keep, suffix="keep"
    )
    link = await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_link, pool_idx=pool_link, suffix="link"
    )
    prep = await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_prep, pool_idx=pool_prep, suffix="prep"
    )
    ena = await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_ena, pool_idx=pool_ena, suffix="ena"
    )

    await retire_prep_sample_to_study_link(
        ctx["pool"],
        prep_sample_idx=link["prep_sample_idx"],
        study_idx=study_idx,
        retired_by_idx=owner_idx,
    )
    await _retire_prep_sample(
        ctx["pool"], prep_sample_idx=prep["prep_sample_idx"], retired_by_idx=owner_idx
    )
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed' WHERE idx = $1",
        ena["sequenced_sample_idx"],
    )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    assert [p["sequenced_pool_idx"] for p in body["sequenced_pool"]] == [pool_keep]
    assert keep["sequenced_sample_idx"]  # the kept sample is the one still linked


async def test_list_sequenced_pools_in_study_viewer_access_allowed(ctx):
    # The whole point: a plain viewer (not wet_lab_admin) can read the pools.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="pools-viewer"
    )
    await _grant_study_access(
        ctx,
        study_idx=study_idx,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=ctx["admin_session"]["principal_idx"],
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pv")
    await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_idx, pool_idx=pool_idx, suffix="pv"
    )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    assert resp.json()["count"] == 1


async def test_list_sequenced_pools_in_study_empty_study_returns_zero(ctx):
    # A study with no sequenced samples returns an empty list, not an error.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-empty"
    )
    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "study_idx": study_idx,
        "sequenced_pool": [],
        "count": 0,
        "truncated": False,
    }


async def test_list_sequenced_pools_in_study_no_access_403(ctx):
    # Regular user with no grant is below the viewer minimum → 403.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["admin_session"]["principal_idx"], suffix="pools-noaccess"
    )
    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 403


async def test_list_sequenced_pools_in_study_public_default_reads(ctx):
    # Regular user with no grant on a study whose default tier is public: the
    # default admits a read, so the pool listing is 200.
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["admin_session"]["principal_idx"],
        suffix="pools-public",
        default_tier=Tier.PUBLIC,
    )
    run_idx, pool_idx = await _seed_run_and_pool(ctx, "pp")
    await _seed_ss_in_pool(
        ctx, study_idx=study_idx, run_idx=run_idx, pool_idx=pool_idx, suffix="pp"
    )

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    assert resp.json()["count"] == 1


async def test_list_sequenced_pools_in_study_missing_scope_403(ctx, no_study_read_client):
    # A PAT without Scope.STUDY_READ is rejected before the tier check.
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-noscope"
    )
    resp = await no_study_read_client.get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 403
    assert "study:read" in resp.json()["detail"]


async def test_list_sequenced_pools_in_study_nonexistent_study_404(ctx):
    # require_study_exists fires before the empty-list read.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=max_idx + 1))
    assert resp.status_code == 404


async def test_list_sequenced_pools_in_study_anonymous_401(ctx):
    app.state.pool = ctx["pool"]
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-anon"
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 401


async def test_list_sequenced_pools_in_study_truncates_over_cap(ctx, monkeypatch):
    # With the cap lowered to 1, a study spanning two pools reports the first and
    # flags truncation.
    monkeypatch.setattr("qiita_control_plane.routes.sequenced_sample._SEQUENCED_POOL_HARD_CAP", 1)
    study_idx = await _seed_study(
        ctx, owner_idx=ctx["user_session"]["principal_idx"], suffix="pools-trunc"
    )
    run_a, pool_a = await _seed_run_and_pool(ctx, "trunc-a")
    run_b, pool_b = await _seed_run_and_pool(ctx, "trunc-b")
    await _seed_ss_in_pool(ctx, study_idx=study_idx, run_idx=run_a, pool_idx=pool_a, suffix="ta")
    await _seed_ss_in_pool(ctx, study_idx=study_idx, run_idx=run_b, pool_idx=pool_b, suffix="tb")

    resp = await ctx["user"].get(URL_SEQUENCED_POOL_BY_STUDY.format(study_idx=study_idx))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 1
    assert body["truncated"] is True


# ===========================================================================
# /run redrive of a download-ena-study ticket
# ===========================================================================

_DOWNLOAD_STEPS = [
    {
        "kind": "step",
        "name": "ingest_ena_reads",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.ingest_ena_reads",
        "inputs": ["ena_run_map", "reads_staging_root"],
        "outputs": ["read_staging_dir"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {"kind": "action", "name": "register-files", "inputs": ["read_staging_dir"], "outputs": []},
]


@pytest_asyncio.fixture
async def redrive_ctx(ctx, monkeypatch):
    """`ctx` with the download action carrying its real steps and audience, the
    compute client set, and dispatch stubbed; the shared action row is restored."""
    pool = ctx["pool"]
    where = (DOWNLOAD_ENA_STUDY_ACTION_ID, DOWNLOAD_ENA_STUDY_ACTION_VERSION)
    saved = await pool.fetchrow(
        "SELECT steps::text AS steps, audience::text AS audience FROM qiita.action"
        " WHERE action_id = $1 AND version = $2",
        *where,
    )
    await pool.execute(
        "UPDATE qiita.action SET steps = $3::jsonb, audience = $4::jsonb"
        " WHERE action_id = $1 AND version = $2",
        *where,
        json.dumps(_DOWNLOAD_STEPS),
        json.dumps({"service": False, "human_roles": ["wet_lab_admin", "system_admin"]}),
    )
    saved_client = getattr(app.state, "compute_backend_client", None)
    app.state.compute_backend_client = object()
    monkeypatch.setattr("qiita_control_plane.routes.work_ticket.schedule_dispatch", lambda *_: None)
    monkeypatch.setattr("qiita_control_plane.work_ticket_submit.schedule_dispatch", lambda *_: None)
    try:
        yield ctx
    finally:
        app.state.compute_backend_client = saved_client
        await pool.execute(
            "UPDATE qiita.action SET steps = $3::jsonb, audience = $4::jsonb"
            " WHERE action_id = $1 AND version = $2",
            *where,
            saved["steps"],
            saved["audience"],
        )


async def _seed_slurm_step(pool, ticket_idx, *, step_index, name, state) -> None:
    kw = {"work_ticket_idx": ticket_idx, "step_index": step_index, "attempt": 0}
    await step_progress.record_submitting(
        pool,
        **kw,
        step_name=name,
        compute_target=ComputeTarget.SLURM,
        job_name=f"qiita-wt{ticket_idx}-{name}-a0",
    )
    await step_progress.record_submitted(pool, **kw, slurm_job_id=4242)
    if state is StepProgressState.RUNNING:
        await step_progress.record_running(pool, **kw)
    elif state is StepProgressState.COMPLETED:
        await step_progress.record_completed(pool, **kw)


async def _step_rows(pool, ticket_idx) -> list[tuple[int, str]]:
    rows = await pool.fetch(
        "SELECT step_index, state FROM qiita.work_ticket_step"
        " WHERE work_ticket_idx = $1 ORDER BY step_index, attempt",
        ticket_idx,
    )
    return [(r["step_index"], r["state"]) for r in rows]


class _RosterRecordingBackend:
    """SLURM-shaped fake: records each submit and the roster file it was given."""

    def __init__(self) -> None:
        self.submitted: list[str] = []
        self.attempts: list[int] = []
        self.roster_at_submit: list[str] = []
        self.result_calls = 0

    async def submit_step(self, *, step_name, inputs, workspace, work_ticket_idx, attempt=0, **_):
        import pyarrow.parquet as pq

        self.submitted.append(step_name)
        self.attempts.append(attempt)
        self.roster_at_submit = (
            pq.read_table(inputs["ena_run_map"]).column("ena_run_accession").to_pylist()
        )
        return StepHandleWire(
            compute_target=ComputeTarget.SLURM,
            step_name=step_name,
            slurm_job_id=4243,
            job_name=f"qiita-wt{work_ticket_idx}-{step_name}-a{attempt}",
            output_path=str(workspace / "output"),
            logs_path=str(workspace / "logs"),
        )

    async def status_step(self, handle):
        return StepStatusWire(status=StepStatus.COMPLETED, raw_state="COMPLETED")

    async def result_step(self, handle, status):
        self.result_calls += 1
        out = Path(handle.output_path) / "read_staging_dir"
        out.mkdir(parents=True, exist_ok=True)
        return {"read_staging_dir": out}


async def _run_ticket(client, ticket_idx):
    return await client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=ticket_idx))


async def test_redrive_of_failed_download_ticket_downloads_a_natively_added_run(
    redrive_ctx, tmp_path
):
    """A redrive re-runs a completed ingest: a run added while the ticket was
    failed is in the roster the job is given, instead of the step being
    fast-forwarded over it. The finished attempt's read-only dir is left behind,
    so the job lands in a fresh attempt dir."""
    ctx = redrive_ctx
    pool = ctx["pool"]
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "redrive")
    accessions = [unique_ena_accession("ERR"), unique_ena_accession("ERR")]
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="REDRIVE-A",
            accession=accessions[0],
        ),
    )
    assert resp.status_code == 201, resp.text
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=pool_idx, state="failed")
    await _seed_slurm_step(
        pool, ticket_idx, step_index=0, name="ingest_ena_reads", state=StepProgressState.COMPLETED
    )
    stale = step_attempt_dir(ticket_workspace(tmp_path / "ws", ticket_idx), "ingest_ena_reads", 0)
    stale_output = step_output_dir(stale)
    stale_output.mkdir(parents=True)
    (stale_output / STEP_MANIFEST_FILENAME).write_text("{}")
    (stale_output / "reads.fastq").write_text("")
    for f in stale_output.iterdir():
        f.chmod(0o440)
    stale_output.chmod(0o550)
    await step_progress.record_submitting(
        pool,
        work_ticket_idx=ticket_idx,
        step_index=1,
        attempt=0,
        step_name="register-files",
        compute_target=ComputeTarget.CONTROL_PLANE,
    )
    await step_progress.record_failed(
        pool,
        work_ticket_idx=ticket_idx,
        step_index=1,
        attempt=0,
        failure_kind="unknown_permanent",
        failure_reason="seeded",
    )
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix="REDRIVE-B",
            accession=accessions[1],
        ),
    )
    assert resp.status_code == 201, resp.text

    resp = await _run_ticket(ctx["wet"], ticket_idx)
    assert resp.status_code == 202, resp.text
    assert await _step_rows(pool, ticket_idx) == []

    backend = _RosterRecordingBackend()
    with pytest.raises(RuntimeError, match="register-files: .* contains no Parquet"):
        await run_workflow(
            ticket_idx,
            pool,
            backend,  # type: ignore[arg-type]
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://unused:0",
            work_ticket_workspace_root=tmp_path / "ws",
            upload_staging_root=tmp_path / "uploads",
            poll_interval_seconds=0,
        )
    assert backend.submitted == ["ingest_ena_reads"]
    assert sorted(backend.roster_at_submit) == sorted(accessions)
    assert backend.attempts == [1]
    assert await pool.fetchval(
        "SELECT failure_step_name FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    ) == ("register-files")


async def test_run_on_failed_download_ticket_with_live_job_returns_409(redrive_ctx):
    """A failed ticket can keep a live in-flight attempt (the redrive adopts
    it); it holds the roster read before the failure, so /run refuses."""
    ctx = redrive_ctx
    pool = ctx["pool"]
    _, pool_idx = await _seed_run_and_pool(ctx, "redrive-live")
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=pool_idx, state="failed")
    await _seed_slurm_step(
        pool, ticket_idx, step_index=0, name="ingest_ena_reads", state=StepProgressState.RUNNING
    )

    resp = await _run_ticket(ctx["wet"], ticket_idx)

    assert resp.status_code == 409, resp.text
    assert "cancel" in resp.text and "re-import" in resp.text
    assert await pool.fetchval(
        "SELECT state::text FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    ) == (WorkTicketState.FAILED.value)
    assert await _step_rows(pool, ticket_idx) == [(0, StepProgressState.RUNNING.value)]


@pytest.mark.parametrize("state", [WorkTicketState.FAILED.value, WorkTicketState.CANCELLED.value])
async def test_run_on_superseded_download_ticket_returns_409(redrive_ctx, state):
    """Only the pool's latest download ticket may be redriven: an older one
    would register runs a newer ticket already owns."""
    ctx = redrive_ctx
    pool = ctx["pool"]
    _, pool_idx = await _seed_run_and_pool(ctx, "redrive-old")
    older = await _seed_download_ticket(ctx, pool_idx=pool_idx, state=state)
    newer = await _seed_download_ticket(ctx, pool_idx=pool_idx, state="completed")
    await _seed_slurm_step(
        pool, older, step_index=0, name="ingest_ena_reads", state=StepProgressState.COMPLETED
    )

    resp = await _run_ticket(ctx["wet"], older)

    assert resp.status_code == 409, resp.text
    assert f"{newer} (completed)" in resp.text
    assert await pool.fetchval(
        "SELECT state::text FROM qiita.work_ticket WHERE work_ticket_idx = $1", older
    ) == (state)
    assert await _step_rows(pool, older) == [(0, StepProgressState.COMPLETED.value)]


# ===========================================================================
# PATCH ena_run_accession vs. the pool's staged download roster
# ===========================================================================


async def _seed_accessioned_sample(ctx, suffix: str) -> dict:
    """One ENA-style sequenced_sample (with a run accession) in a fresh pool."""
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, suffix)
    accession = unique_ena_accession("ERR")
    resp = await _post_sequenced_sample(
        ctx["wet"],
        ctx,
        run_idx,
        pool_idx,
        **_roster_case_body(
            ctx,
            study_idx=study_idx,
            bs_idx=bs_idx,
            protocol_idx=protocol_idx,
            suffix=suffix.upper(),
            accession=accession,
        ),
    )
    assert resp.status_code == 201, resp.text
    return {
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "accession": accession,
        "prep_sample_idx": resp.json()["prep_sample_idx"],
        "sequenced_sample_idx": resp.json()["sequenced_sample_idx"],
    }


async def _patch_sample(ctx, sample: dict, body: dict, *, etag: str | None = None):
    etag = etag or await _get_etag(ctx["wet"], sample["sequenced_sample_idx"])
    return await ctx["wet"].patch(
        URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=sample["sequenced_sample_idx"]),
        json=body,
        headers={IF_MATCH_HEADER: etag},
    )


async def _stored_accession(ctx, sample: dict) -> str | None:
    return await ctx["pool"].fetchval(
        "SELECT ena_run_accession FROM qiita.sequenced_sample WHERE idx = $1",
        sample["sequenced_sample_idx"],
    )


async def test_create_and_patch_refuse_a_non_run_accession_422(ctx):
    """Create and PATCH answer 422 to an ena_run_accession of another kind, or of
    no accession form, and PATCH leaves the stored run accession as it was."""
    not_runs = ["ERX9000001", "ERS9000001", "PRJEB9000001", "ERR_DUP"]
    run_idx, pool_idx, study_idx, bs_idx, protocol_idx = await _seed_roster_case(ctx, "nonrun")
    for value in not_runs:
        resp = await _post_sequenced_sample(
            ctx["wet"],
            ctx,
            run_idx,
            pool_idx,
            **_roster_case_body(
                ctx,
                study_idx=study_idx,
                bs_idx=bs_idx,
                protocol_idx=protocol_idx,
                suffix="NONRUN",
                accession=value,
            ),
        )
        assert resp.status_code == 422, (value, resp.text)
        assert "is not a run accession" in resp.text, value

    sample = await _seed_accessioned_sample(ctx, "nonrun-patch")
    for value in not_runs:
        resp = await _patch_sample(ctx, sample, {"ena_run_accession": value})
        assert resp.status_code == 422, (value, resp.text)
        assert "is not a run accession" in resp.text, value
    assert await _stored_accession(ctx, sample) == sample["accession"]


async def _seed_stored_reads(ctx, sample: dict, ticket_idx: int | None) -> None:
    """Mint the sequence_range `ingest_ena_reads` writes before it stores a
    sequenced_sample's reads; the control plane cannot see the read file itself."""
    async with ctx["pool"].acquire() as conn:
        await mint_sequence_range(
            conn,
            prep_sample_idx=sample["prep_sample_idx"],
            count=10,
            principal_idx=ctx["wet_session"]["principal_idx"],
            work_ticket_idx=ticket_idx,
        )


@pytest.mark.parametrize(
    "state",
    [
        WorkTicketState.PROCESSING.value,
        WorkTicketState.COMPLETED.value,
        WorkTicketState.NO_DATA.value,
        WorkTicketState.QUEUED.value,
    ],
)
async def test_patch_run_accession_rejects_when_roster_staged(ctx, state):
    """A run-accession change after the pool's download read its roster would
    leave the download on the old run: 409 naming the remedy, nothing written."""
    sample = await _seed_accessioned_sample(ctx, "pra-staged")
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=sample["pool_idx"], state=state)
    etag = await _get_etag(ctx["wet"], sample["sequenced_sample_idx"])

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": unique_ena_accession("ERR")})

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    for named in (
        f"sequenced_sample {sample['sequenced_sample_idx']}",
        f"sequenced_pool {sample['pool_idx']}",
        f"ticket {ticket_idx}",
        f"'{state}'",
        sample["accession"],
        f"Retire prep_sample {sample['prep_sample_idx']}",
        "new sequenced_pool",
    ):
        assert named in detail
    assert await _stored_accession(ctx, sample) == sample["accession"]
    assert await _get_etag(ctx["wet"], sample["sequenced_sample_idx"]) == etag


async def test_patch_null_run_accession_rejects_when_roster_staged(ctx):
    """Setting a NULL accession is a change too: refused once staged, and the
    detail names the old run as "(none)"."""
    sample = await _seed_accessioned_sample(ctx, "pra-null")
    await ctx["pool"].execute(
        "UPDATE qiita.sequenced_sample SET ena_run_accession = NULL WHERE idx = $1",
        sample["sequenced_sample_idx"],
    )
    await _seed_download_ticket(
        ctx, pool_idx=sample["pool_idx"], state=WorkTicketState.COMPLETED.value
    )

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": unique_ena_accession("ERR")})

    assert resp.status_code == 409, resp.text
    assert "keep run (none)" in resp.json()["detail"]
    assert await _stored_accession(ctx, sample) is None


@pytest.mark.parametrize(
    "state",
    [
        WorkTicketState.PENDING.value,
        WorkTicketState.CANCELLED.value,
        WorkTicketState.FAILED.value,
        None,
    ],
)
async def test_patch_run_accession_allowed_states(ctx, state):
    """Before the roster read, or when the next dispatch re-reads it live (a
    failed ticket with no live job), the PATCH lands: this is the repair for a
    NULL or wrong accession on a failed pool."""
    sample = await _seed_accessioned_sample(ctx, "pra-allowed")
    if state is not None:
        await _seed_download_ticket(ctx, pool_idx=sample["pool_idx"], state=state)
    new = unique_ena_accession("ERR")

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": new})

    assert resp.status_code == 200, resp.text
    assert await _stored_accession(ctx, sample) == new


@pytest.mark.parametrize(
    ("step", "expected"),
    [("running", 409), ("submitted", 409), ("completed", 200), ("submitting", 200)],
)
async def test_patch_run_accession_failed_ticket_live_job(ctx, step, expected):
    """A failed ticket's live job (a SUBMITTED/RUNNING step with a slurm job)
    already holds the old run, exactly what `/run` refuses to adopt; a finished
    step or one with no job yet holds nothing."""
    sample = await _seed_accessioned_sample(ctx, "pra-live")
    ticket_idx = await _seed_download_ticket(
        ctx, pool_idx=sample["pool_idx"], state=WorkTicketState.FAILED.value
    )
    if step == "submitting":
        await step_progress.record_submitting(
            ctx["pool"],
            work_ticket_idx=ticket_idx,
            step_index=0,
            attempt=0,
            step_name="ingest_ena_reads",
            compute_target=ComputeTarget.SLURM,
            job_name=f"qiita-wt{ticket_idx}-ingest_ena_reads-a0",
        )
    else:
        await _seed_slurm_step(
            ctx["pool"],
            ticket_idx,
            step_index=0,
            name="ingest_ena_reads",
            state={
                "running": StepProgressState.RUNNING,
                "submitted": StepProgressState.SUBMITTED,
                "completed": StepProgressState.COMPLETED,
            }[step],
        )
    new = unique_ena_accession("ERR")

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": new})

    assert resp.status_code == expected, resp.text
    assert await _stored_accession(ctx, sample) == (new if expected == 200 else sample["accession"])
    if expected == 409:
        assert "live download job" in resp.json()["detail"]


@pytest.mark.parametrize(
    "state",
    [WorkTicketState.PENDING.value, WorkTicketState.FAILED.value, WorkTicketState.CANCELLED.value],
)
async def test_patch_run_accession_rejects_stored_reads_on_reread_ticket(ctx, state):
    """`ingest_ena_reads` reuses a sequenced_sample's stored reads by prep_sample_idx
    whatever its accession says, so a redrive or re-import would keep the old
    run: refused even on a ticket that will re-read the roster. The check keys
    on the sample's sequence_range, minted just before the read file is
    written, as the control plane's view of that file."""
    sample = await _seed_accessioned_sample(ctx, "pra-stored")
    ticket_idx = await _seed_download_ticket(ctx, pool_idx=sample["pool_idx"], state=state)
    await _seed_stored_reads(ctx, sample, ticket_idx)

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": unique_ena_accession("ERR")})

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    for named in (
        f"sequenced_sample {sample['sequenced_sample_idx']}",
        f"sequenced_pool {sample['pool_idx']}",
        f"ticket {ticket_idx}",
        f"'{state}'",
        sample["accession"],
        "already have a sequence_range",
        f"Retire prep_sample {sample['prep_sample_idx']}",
    ):
        assert named in detail
    assert await _stored_accession(ctx, sample) == sample["accession"]


async def test_patch_run_accession_stored_reads_without_download_ticket_allowed(ctx):
    """A native pool (no download ticket) keeps accepting an accession
    write-back for ENA submission even though its reads are stored."""
    sample = await _seed_accessioned_sample(ctx, "pra-native")
    await _seed_stored_reads(ctx, sample, None)
    new = unique_ena_accession("ERR")

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": new})

    assert resp.status_code == 200, resp.text
    assert await _stored_accession(ctx, sample) == new


async def test_patch_unchanged_run_accession_on_staged_pool_ok(ctx):
    """Re-sending the current accession changes nothing the download holds, so
    it is a 200 on a staged pool. The compare runs under the run lock on
    purpose: an unlocked compare would be a check-then-act race."""
    sample = await _seed_accessioned_sample(ctx, "pra-same")
    await _seed_download_ticket(
        ctx, pool_idx=sample["pool_idx"], state=WorkTicketState.COMPLETED.value
    )

    resp = await _patch_sample(ctx, sample, {"ena_run_accession": sample["accession"]})

    assert resp.status_code == 200, resp.text
    assert await _stored_accession(ctx, sample) == sample["accession"]


async def test_patch_non_accession_fields_on_staged_pool_ok(ctx):
    """A body without ena_run_accession neither takes the run lock nor is
    refused: submission write-backs never wait on an import."""
    sample = await _seed_accessioned_sample(ctx, "pra-other")
    await _seed_download_ticket(
        ctx, pool_idx=sample["pool_idx"], state=WorkTicketState.COMPLETED.value
    )
    conn = await ctx["pool"].acquire()
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                sample["run_idx"] & INT4_MASK,
            )
            for body in (
                {"submission_error": "transient ENA outage"},
                {"ena_experiment_accession": unique_accession("ERX")},
                {"last_submission_at": "2026-01-15T12:00:00+00:00"},
            ):
                resp = await asyncio.wait_for(_patch_sample(ctx, sample, body), timeout=5)
                assert resp.status_code == 200, resp.text
    finally:
        await ctx["pool"].release(conn)


async def test_patch_run_accession_staged_check_reads_under_the_run_lock(ctx):
    """The ticket is read after the run lock is granted: one flipped to
    `processing` while the PATCH waits is still caught, 409."""
    sample = await _seed_accessioned_sample(ctx, "pra-under")
    ticket_idx = await _seed_download_ticket(
        ctx, pool_idx=sample["pool_idx"], state=WorkTicketState.PENDING.value
    )
    etag = await _get_etag(ctx["wet"], sample["sequenced_sample_idx"])
    conn = await ctx["pool"].acquire()
    patch_task = None
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                sample["run_idx"] & INT4_MASK,
            )
            patch_task = asyncio.create_task(
                _patch_sample(
                    ctx, sample, {"ena_run_accession": unique_ena_accession("ERR")}, etag=etag
                )
            )
            await _observed_waiter_on_run_lock(ctx["pool"], sample["run_idx"], patch_task)
            await conn.execute(
                "UPDATE qiita.work_ticket SET state = $1 WHERE work_ticket_idx = $2",
                WorkTicketState.PROCESSING.value,
                ticket_idx,
            )
    finally:
        await ctx["pool"].release(conn)
        if patch_task is not None:
            resp = await asyncio.wait_for(patch_task, timeout=30)
    assert resp.status_code == 409, resp.text
    assert await _stored_accession(ctx, sample) == sample["accession"]


async def test_patch_run_accession_takes_run_lock_before_row_lock(ctx):
    """Registration takes the run lock and then writes rows, so the PATCH must
    wait on the run lock before locking the sample row; the reverse order can
    deadlock against a registration inserting the same accession."""
    sample = await _seed_accessioned_sample(ctx, "pra-order")
    etag = await _get_etag(ctx["wet"], sample["sequenced_sample_idx"])
    conn = await ctx["pool"].acquire()
    patch_task = None
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                sample["run_idx"] & INT4_MASK,
            )
            patch_task = asyncio.create_task(
                _patch_sample(
                    ctx, sample, {"ena_run_accession": unique_ena_accession("ERR")}, etag=etag
                )
            )
            await _observed_waiter_on_run_lock(ctx["pool"], sample["run_idx"], patch_task)
            await conn.execute(
                "SELECT 1 FROM qiita.sequenced_sample ss"
                " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
                " WHERE ss.idx = $1 FOR UPDATE OF ss, ps NOWAIT",
                sample["sequenced_sample_idx"],
            )
    finally:
        await ctx["pool"].release(conn)
        if patch_task is not None:
            resp = await asyncio.wait_for(patch_task, timeout=30)
    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize("same_value", [False, True])
async def test_patch_run_accession_lock_timeout_maps_to_503(ctx, monkeypatch, same_value):
    """A run lock held past the route's (shrunk) wait answers 503 with
    Retry-After instead of a 500, and writes nothing; the same-value PATCH
    waits too, since its compare happens under the lock."""
    monkeypatch.setattr(sequenced_sample_routes, "_ROSTER_LOCK_WAIT_TIMEOUT_S", 0.3)
    sample = await _seed_accessioned_sample(ctx, "pra-busy")
    new = sample["accession"] if same_value else unique_ena_accession("ERR")
    etag = await _get_etag(ctx["wet"], sample["sequenced_sample_idx"])
    conn = await ctx["pool"].acquire()
    try:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1, $2)",
                POOL_RESOLVE_LOCK_CLASS,
                sample["run_idx"] & INT4_MASK,
            )
            resp = await asyncio.wait_for(
                _patch_sample(ctx, sample, {"ena_run_accession": new}, etag=etag), timeout=10
            )
    finally:
        await ctx["pool"].release(conn)

    assert resp.status_code == 503, resp.text
    assert resp.headers.get("retry-after") == sequenced_sample_routes._ROSTER_LOCK_RETRY_AFTER_S
    assert await _stored_accession(ctx, sample) == sample["accession"]

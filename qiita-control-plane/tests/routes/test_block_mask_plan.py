"""Route tests for POST /sequencing-run/{R}/sequenced-pool/{P}/block-mask-plan —
the bulk-block read-masking entrypoint.

Covers the HTTP wiring (request → planner → response model), the auth gate
(wet_lab_admin + prep_sample:write), the 503 when the block workflow isn't yet
synced, and the model-level minimap2⇒rype validation. The tiling / persistence
logic itself is exercised by the planner unit tests; here the wiring + gates.

schedule_dispatch is monkeypatched to a recorder (no orchestrator hop) and the
shared app is given a stub compute_backend_client + Settings (adapter reference
unset, so no data-plane adapter DoGet). App state is saved/restored so the
mutation doesn't leak to other route tests sharing the module-global app.
"""

import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_MASK_DEFINITION_STATUS, URL_SEQUENCED_POOL_BLOCK_MASK_PLAN
from qiita_common.models import (
    BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    HOST_FILTER_INDEX_TYPE_RYPE,
    MISSING_REASON_NOT_APPLICABLE,
)

from qiita_control_plane import block_planner
from qiita_control_plane.repositories._sample_helpers import (
    _get_or_create_globally_linked_study_field,
    insert_entity_to_study,
)
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.sequence_range import mint_sequence_range
from qiita_control_plane.testing.db_seeds import (
    fetch_missing_value_reason_idx,
    seed_biosample_with_sequenced_prep_sample,
    seed_host_reference,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

pytestmark = pytest.mark.db


@pytest.fixture
def ctx(role_keyed_clients):
    return role_keyed_clients


async def _seed_block_action(db, *, enabled: bool = True):
    """Seed the read-mask-block action so the block ticket FK resolves. Audience
    wet_lab_admin+ (matches read-mask); scope prep_sample:write."""
    await db.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status, enabled)"
        " VALUES ($1, $2, 'block'::qiita.scope_target_kind, ARRAY['prep_sample:write']::text[],"
        "         $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed', $4)",
        block_planner.BLOCK_MASK_ACTION_ID,
        block_planner.BLOCK_MASK_ACTION_VERSION,
        '{"service": false, "human_roles": ["wet_lab_admin", "system_admin"]}',
        enabled,
    )


@pytest_asyncio.fixture
async def planned(ctx, monkeypatch):
    """Configure the shared app for dispatch, seed a run + pool + two samples with
    reads, and yield the ids + a dispatch recorder. Restores app state + cleans up."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    db = ctx["pool"]
    owner = ctx["wet_session"]["principal_idx"]

    # App wiring: stub compute client + Settings (no adapter ref → no DP hop), and
    # a schedule_dispatch recorder so no real orchestrator work fires.
    saved = {
        "settings": getattr(app.state, "settings", None),
        "cbc": getattr(app.state, "compute_backend_client", None),
        "rd": getattr(app.state, "running_dispatches", None),
    }
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )
    app.state.compute_backend_client = object()
    app.state.running_dispatches = set()
    dispatched: list[int] = []
    monkeypatch.setattr(
        block_planner, "schedule_dispatch", lambda app, wt, **kw: dispatched.append(wt)
    )

    suffix = secrets.token_hex(4)
    run_idx = await db.fetchval(
        "INSERT INTO qiita.sequencing_run"
        "  (instrument_run_id, platform, instrument_model, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, 'NovaSeq 6000', $2) RETURNING idx",
        f"blkplan-run-{suffix}",
        owner,
    )
    pool_idx = await db.fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        owner,
    )

    # Host-filter resolution infra: the happy-path POST carries no host ref, so the
    # planner resolves each sample per its host_taxon_id metadata. Seed a study with
    # a globally-linked host_taxon_id field and tag every sample `not applicable`
    # (→ PASS_THROUGH, no profile needed) so resolution succeeds with host filtering
    # off. A ready host reference is seeded for the `force` test.
    study_idx = await db.fetchval(
        "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
        " VALUES ($1, $2, $1) RETURNING idx",
        owner,
        f"blkplan-study-{suffix}",
    )
    host_gf_idx = await db.fetchval(
        "SELECT idx FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_HOST_TAXON_ID,
    )
    async with db.acquire() as conn, conn.transaction():
        field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=host_gf_idx,
            display_name=BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
            created_by_idx=owner,
        )
    not_applicable_idx = await fetch_missing_value_reason_idx(db, MISSING_REASON_NOT_APPLICABLE)
    ready_reference_idx = await seed_host_reference(
        db, name=f"blkplan-rype-{suffix}", created_by_idx=owner
    )
    await db.execute(
        "UPDATE qiita.reference SET status = 'active' WHERE reference_idx = $1", ready_reference_idx
    )
    await db.execute(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params, shard_id)"
        " VALUES ($1, $2, $3, '{}'::jsonb, NULL)",
        ready_reference_idx,
        HOST_FILTER_INDEX_TYPE_RYPE,
        f"/derived/references/{ready_reference_idx}/rype.ryxdi",
    )

    prep_samples: list[int] = []
    biosamples: list[int] = []
    for _ in range(2):
        bs, ps = await seed_biosample_with_sequenced_prep_sample(db, owner_idx=owner)
        biosamples.append(bs)
        prep_samples.append(ps)
        await db.execute(
            "INSERT INTO qiita.sequenced_sample"
            "  (prep_sample_idx, sequenced_pool_idx, sequenced_pool_item_id, created_by_idx)"
            " VALUES ($1, $2, $3, $4)",
            ps,
            pool_idx,
            f"blk-item-{ps}",
            owner,
        )
        async with db.acquire() as conn, conn.transaction():
            await mint_sequence_range(
                conn,
                prep_sample_idx=ps,
                count=150,
                principal_idx=owner,
                work_ticket_idx=None,
            )
        async with db.acquire() as conn, conn.transaction():
            await insert_entity_to_study(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=bs,
                study_idx=study_idx,
                created_by_idx=owner,
            )
        await db.execute(
            "INSERT INTO qiita.biosample_metadata"
            " (biosample_idx, biosample_study_field_idx, value_missing_reason_idx, created_by_idx)"
            " VALUES ($1, $2, $3, $4)",
            bs,
            field_idx,
            not_applicable_idx,
            owner,
        )

    yield {
        "db": db,
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "prep_samples": prep_samples,
        "ready_reference_idx": ready_reference_idx,
        "dispatched": dispatched,
        "owner": owner,
    }

    await db.execute(
        "DELETE FROM qiita.work_ticket WHERE block_idx IN"
        " (SELECT bm.block_idx FROM qiita.block_member bm"
        "   WHERE bm.prep_sample_idx = ANY($1::bigint[]))",
        prep_samples,
    )
    # Resolved through block_member, which the sweep clears, and deleted after it.
    blocks = await db.fetch(
        "SELECT DISTINCT block_idx FROM qiita.block_member"
        " WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_samples,
    )
    await teardown_entity_graph(
        db, study_idxs=[study_idx], biosample_idxs=biosamples, prep_sample_idxs=prep_samples
    )
    await db.execute(
        "DELETE FROM qiita.block WHERE block_idx = ANY($1::bigint[])",
        [row["block_idx"] for row in blocks],
    )
    await db.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await db.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
    await db.execute(
        "DELETE FROM qiita.reference_index WHERE reference_idx = $1", ready_reference_idx
    )
    await db.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", ready_reference_idx)
    await db.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        block_planner.BLOCK_MASK_ACTION_ID,
        block_planner.BLOCK_MASK_ACTION_VERSION,
    )
    # NOTE: intentionally do NOT delete mask_definition here. `owner` is the
    # session-shared wet_lab_admin principal, so `WHERE created_by_idx = owner`
    # would cascade-delete masks (and their mask_sample rows) minted by OTHER
    # route tests under the same principal. mask_definition rows are idempotent
    # (deduped by params_hash), so leaving this test's masks is harmless.
    # Restore shared app state.
    app.state.settings = saved["settings"]
    app.state.compute_backend_client = saved["cbc"]
    app.state.running_dispatches = saved["rd"]


def _url(planned):
    return URL_SEQUENCED_POOL_BLOCK_MASK_PLAN.format(
        sequencing_run_idx=planned["run_idx"], sequenced_pool_idx=planned["pool_idx"]
    )


async def test_block_mask_plan_happy_path(ctx, planned):
    await _seed_block_action(planned["db"])
    resp = await ctx["wet"].post(_url(planned), json={})
    assert resp.status_code == 202, resp.text
    body = resp.json()
    # Two 150-read samples, default target 10M → one block covering all 300 reads.
    assert body["sequenced_pool_idx"] == planned["pool_idx"]
    assert body["samples_planned"] == 2
    assert body["blocks_created"] == 1
    assert body["instrument_model"] == "NovaSeq 6000"
    assert len(body["partitions"]) == 1
    # host_filter_enabled is now PER PARTITION (the top-level field was removed);
    # both samples are `not applicable` → PASS_THROUGH → host filtering disabled.
    assert body["partitions"][0]["host_filter_enabled"] is False
    assert body["partitions"][0]["host_rype_reference_idx"] is None
    assert len(body["blocks"]) == 1
    assert body["blocks"][0]["read_count"] == 300
    # The block's ticket was dispatched.
    assert planned["dispatched"] == [body["blocks"][0]["work_ticket_idx"]]

    # DB reflects the plan: a block-scoped ticket + a PENDING gate per sample.
    tickets = await planned["db"].fetch(
        "SELECT scope_target_kind, block_idx, mask_idx FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        body["blocks"][0]["work_ticket_idx"],
    )
    assert tickets[0]["scope_target_kind"] == "block"
    gate = await planned["db"].fetchval(
        "SELECT count(*) FROM qiita.mask_sample WHERE prep_sample_idx = ANY($1::bigint[])"
        "   AND state = 'pending'",
        planned["prep_samples"],
    )
    assert gate == 2


async def test_block_mask_plan_takes_advisory_lock_per_sample(ctx, planned, monkeypatch):
    """NB1: the planner takes the (mask_idx, prep_sample) advisory gate lock for
    every planned sample — held inside the persist txn across the
    disallow-without-delete check and create_mask_sample_pending — so it serializes
    against the per-sample finalize writer. Spies on the helper, calling through."""
    await _seed_block_action(planned["db"])
    real = block_planner.lock_mask_sample_gate_advisory
    locked: list[int] = []

    async def spy(conn, *, mask_idx, prep_sample_idx):
        locked.append(prep_sample_idx)
        await real(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)

    monkeypatch.setattr(block_planner, "lock_mask_sample_gate_advisory", spy)
    resp = await ctx["wet"].post(_url(planned), json={})
    assert resp.status_code == 202, resp.text
    # One lock acquired per planned sample.
    assert sorted(locked) == sorted(planned["prep_samples"])


async def test_block_mask_plan_host_filter_context(ctx, planned):
    """A `force` override applies the given (ready) rype reference pool-wide,
    bypassing resolution; the per-partition summary carries that ref (the removed
    top-level host_filter_enabled / host_rype_reference_idx now live per
    partition)."""
    await _seed_block_action(planned["db"])
    rype = planned["ready_reference_idx"]
    resp = await ctx["wet"].post(
        _url(planned), json={"host_rype_reference_idx": rype, "force": True}
    )
    assert resp.status_code == 202, resp.text
    body = resp.json()
    assert len(body["partitions"]) == 1
    assert body["partitions"][0]["host_filter_enabled"] is True
    assert body["partitions"][0]["host_rype_reference_idx"] == rype


async def test_block_mask_plan_host_ref_without_force_422(ctx, planned):
    """A host reference without `force` is a rejected override (an override that
    silently did nothing is the worst outcome) — 422 at the model validator."""
    await _seed_block_action(planned["db"])
    resp = await ctx["wet"].post(_url(planned), json={"host_rype_reference_idx": 7})
    assert resp.status_code == 422, resp.text


async def test_block_mask_plan_resubmit_over_completed_409(ctx, planned):
    """Re-planning a pool whose samples are already COMPLETED for the resolved
    mask is a 409 (mirrors the sequenced_pool COMPLETED-resubmit rule); a resume
    passes only_missing=true. only_missing then skips
    the completed samples and returns 202 with nothing new planned."""
    await _seed_block_action(planned["db"])
    first = await ctx["wet"].post(_url(planned), json={})
    assert first.status_code == 202, first.text
    mask_idx = first.json()["partitions"][0]["mask_idx"]
    # Reconcile would flip these to completed; do it directly.
    await planned["db"].execute(
        "UPDATE qiita.mask_sample SET state = 'completed' WHERE mask_idx = $1", mask_idx
    )

    resp = await ctx["wet"].post(_url(planned), json={})
    assert resp.status_code == 409, resp.text
    conflicting = resp.json()["detail"]["conflicting_prep_sample_idxs"]
    assert set(conflicting) == set(planned["prep_samples"])
    assert resp.json()["detail"]["mask_idxs"] == [mask_idx]
    assert URL_MASK_DEFINITION_STATUS in resp.json()["detail"]["reason"]

    ok = await ctx["wet"].post(_url(planned), json={"only_missing": True})
    assert ok.status_code == 202, ok.text
    assert ok.json()["samples_planned"] == 0
    assert ok.json()["blocks_created"] == 0


async def test_block_mask_plan_prep_sample_gaining_reads_mid_plan_409(ctx, planned, monkeypatch):
    """A prep_sample whose range landed while the plan ran rolls the plan back; the
    operator is told to plan again rather than handed an unmapped 500."""
    await _seed_block_action(planned["db"])
    gained = planned["prep_samples"][0]

    async def _raise(*_args, **_kwargs):
        raise block_planner.BlockPlanSampleGainedReads(
            prep_sample_idx=gained, sequenced_pool_idx=planned["pool_idx"]
        )

    monkeypatch.setattr(block_planner, "plan_and_submit_blocks", _raise)
    resp = await ctx["wet"].post(_url(planned), json={})
    assert resp.status_code == 409, resp.text
    assert "plan the pool again" in resp.json()["detail"]


async def test_block_mask_plan_missing_action_503(ctx, planned):
    # No block action seeded → the endpoint refuses with 503 (sync actions first)
    # rather than 500ing at the ticket FK.
    resp = await ctx["wet"].post(_url(planned), json={})
    assert resp.status_code == 503, resp.text
    assert "actions sync" in resp.json()["detail"]


async def test_block_mask_plan_requires_wet_lab_admin(ctx, planned):
    await _seed_block_action(planned["db"])
    resp = await ctx["user"].post(_url(planned), json={})
    assert resp.status_code == 403, resp.text


async def test_block_mask_plan_minimap2_requires_rype_422(ctx, planned):
    await _seed_block_action(planned["db"])
    resp = await ctx["wet"].post(_url(planned), json={"host_minimap2_reference_idx": 9})
    assert resp.status_code == 422, resp.text


async def test_block_mask_plan_whose_mask_was_edited_before_its_hold_409(ctx, planned, monkeypatch):
    """The real plan path: an admin edit of a mask the plan resolved commits before
    the plan's transaction holds it, so the plan refuses (409) and writes no ticket.
    The mask's settings are edited back afterwards, since block-mask masks are shared
    by every plan of the same protocol and instrument in this database."""
    import json

    from qiita_common.models import DefinitionKind

    from qiita_control_plane.definition_settings import edit_definition_settings

    await _seed_block_action(planned["db"])
    db = planned["db"]
    real_lock = block_planner.lock_active_mask
    edited: dict[int, dict] = {}

    async def edit(mask_idx, params):
        async with db.acquire() as other, other.transaction():
            await edit_definition_settings(
                other,
                kind=DefinitionKind.MASK,
                idx=mask_idx,
                params=params,
                workflow=None,
                version=None,
                reason="corrected in a test",
                principal_idx=ctx["admin_session"]["principal_idx"],
            )

    async def edit_then_lock(conn, mask_idx):
        if not edited:
            stored = json.loads(
                await db.fetchval(
                    "SELECT params FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
                )
            )
            await edit(mask_idx, {**stored, "edited": True})
            edited[mask_idx] = stored
        return await real_lock(conn, mask_idx)

    monkeypatch.setattr(block_planner, "lock_active_mask", edit_then_lock)
    try:
        resp = await ctx["wet"].post(_url(planned), json={})
        assert resp.status_code == 409, resp.text
        assert "plan the pool again" in resp.json()["detail"]
        assert (
            await db.fetchval(
                "SELECT count(*) FROM qiita.block_member WHERE prep_sample_idx = ANY($1::bigint[])",
                planned["prep_samples"],
            )
            == 0
        )
    finally:
        for mask_idx, stored in edited.items():
            await edit(mask_idx, stored)

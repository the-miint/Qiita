"""DB tests for DELETE /sequencing-run/{run}/sequenced-pool/{pool} — full
sequenced_pool purge.

Exercises the Postgres-teardown + gating half of the delete flow against a
real Postgres. The delete also issues a `delete_pool_reads` DoAction to the data
plane (DuckLake `read`/`read_mask` purge) and reaps the durable on-disk staged
read copies; no data plane runs in this DB-only tier, so the data-plane call is
stubbed by the autouse `stub_data_plane_purge` fixture. These tests cover what
the control plane owns: authorization, FK-ordered cascade, biosample/run
retention, work-ticket / publication / ENA gating, that the DuckLake purge is
issued for the pool's prep_sample set before the Postgres teardown (502 on a
data-plane failure leaves Postgres intact), and that the staged read copies are
reaped. The DuckLake delete itself is covered by the Rust tests.
"""

import hashlib
import secrets
import uuid

import pyarrow.flight as _flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_SEQUENCED_POOL_BY_IDX, compute_reads_staging_path
from qiita_common.assembly_constants import KIND_MAG
from qiita_common.models import GenomeSource

from qiita_control_plane.repositories.mask_definition import mint_mask_definition
from qiita_control_plane.routes import sequencing_run as _sr_routes
from qiita_control_plane.testing.db_seeds import (
    seed_bare_feature,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_feature_genome,
    seed_genome,
    seed_sequenced_sample_subtype,
    seed_study,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph
from qiita_control_plane.testing.flight import real_refusal

pytestmark = pytest.mark.db


@pytest.fixture(autouse=True)
def stub_data_plane_purge(monkeypatch):
    """Stub the data-plane `delete_pool_reads` call (no data plane in this tier).

    Returns the list of recorded `prep_sample_idxs` arg lists so a test can
    assert the route handed the data plane the pool's prep_sample set. Default
    return is zero counts; a test wanting a specific count or a FlightError
    re-patches `_sr_routes.delete_pool_reads_data` itself."""
    calls: list[list[int]] = []

    async def _fake(*, prep_sample_idxs, signing_key, data_plane_url):
        calls.append(list(prep_sample_idxs))
        return {
            "read_rows_deleted": 0,
            "read_mask_rows_deleted": 0,
            "prep_sample_count": len(prep_sample_idxs),
        }

    monkeypatch.setattr(_sr_routes, "delete_pool_reads_data", _fake)
    return calls


def _install_settings(app):
    from qiita_control_plane.config import Settings

    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
    )


async def _seed_pool_with_sample(pool, owner_idx):
    """Seed a full study → biosample → prep_sample → run → pool →
    sequenced_sample chain plus the two study links the triggers need.

    Returns a dict of every idx so the cascade's per-table effects can be
    asserted and a blocked delete can still be torn down."""
    study_idx = await seed_study(
        pool, owner_idx=owner_idx, title=f"pool-del-{secrets.token_hex(4)}"
    )
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=owner_idx
    )
    # biosample_to_study is required for the prep_sample_to_study
    # reject_without_biosample_link trigger to pass.
    await seed_biosample_to_study_link(
        pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
    )
    run_idx, pool_idx, sequenced_sample_idx = await seed_sequenced_sample_subtype(
        pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=owner_idx,
        sequenced_pool_item_id="1",
    )
    await pool.execute(
        "INSERT INTO qiita.prep_sample_to_study"
        " (prep_sample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
        prep_sample_idx,
        study_idx,
        owner_idx,
    )
    return {
        "study_idx": study_idx,
        "biosample_idx": biosample_idx,
        "prep_sample_idx": prep_sample_idx,
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "sequenced_sample_idx": sequenced_sample_idx,
    }


async def _cleanup(pool, ids):
    """Teardown tolerant of rows a successful delete already removed."""
    ps = ids["prep_sample_idx"]
    await pool.execute(
        "DELETE FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", ids["pool_idx"]
    )
    await pool.execute("DELETE FROM qiita.work_ticket WHERE prep_sample_idx = $1", ps)
    await teardown_entity_graph(
        pool,
        study_idxs=[ids["study_idx"]],
        biosample_idxs=[ids["biosample_idx"]],
        prep_sample_idxs=[ps],
    )
    await pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"])
    await pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", ids["run_idx"])


async def _seed_pool_work_ticket(pool, pool_idx, state):
    """Insert a minimal action + sequenced_pool-scoped work_ticket in `state`."""
    action_id = "pool-delete-test-action"
    version = f"v-{uuid.uuid4()}"
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'sequenced_pool', $3::text[], $4::jsonb, $5::jsonb,"
        "          1, 1, '1 minute')",
        action_id,
        version,
        ["prep_sample:write"],
        '{"service": false, "human_roles": ["system_admin"]}',
        "[]",
    )
    if state == "failed":
        # work_ticket_failure_consistent: a FAILED ticket must carry the failure
        # surface. (NO_DATA is the opposite — it must carry NULL failure_*, which
        # the plain insert below already satisfies.)
        await pool.execute(
            "INSERT INTO qiita.work_ticket"
            " (action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, sequenced_pool_idx, state,"
            "  failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, (SELECT MIN(idx) FROM qiita.principal),"
            "         'sequenced_pool', $3, 'failed'::qiita.work_ticket_state,"
            "         'permanent'::qiita.failure_type,"
            "         'finalize'::qiita.work_ticket_failure_stage, 'boom')",
            action_id,
            version,
            pool_idx,
        )
        return
    await pool.execute(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, sequenced_pool_idx, state)"
        " VALUES ($1, $2, (SELECT MIN(idx) FROM qiita.principal),"
        "         'sequenced_pool', $3, $4::qiita.work_ticket_state)",
        action_id,
        version,
        pool_idx,
        state,
    )


@pytest.fixture
async def admin_client(postgres_pool, human_admin_session):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    ) as ac:
        yield ac


def _url(ids):
    return URL_SEQUENCED_POOL_BY_IDX.format(
        sequencing_run_idx=ids["run_idx"], sequenced_pool_idx=ids["pool_idx"]
    )


async def test_delete_pool_happy_path(admin_client, postgres_pool, human_admin_session):
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["sequenced_pool_idx"] == ids["pool_idx"]
        assert body["sequenced_sample_deleted"] == 1
        assert body["prep_sample_deleted"] == 1
        assert body["study_link_deleted"] == 1
        assert body["work_ticket_deleted"] == 0

        # Pool + samples gone.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.prep_sample WHERE idx = $1", ids["prep_sample_idx"]
            )
            is None
        )
        # Parent run survives.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequencing_run WHERE idx = $1", ids["run_idx"]
            )
            == 1
        )
        # Biosample survives — not pool-owned, never GC'd.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.biosample WHERE idx = $1", ids["biosample_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_retires_its_published_identifiers(
    admin_client, postgres_pool, human_admin_session
):
    """A prep_sample with public handles (both kinds) is deleted with its pool, and
    each handle stays, retired, with the biosample's accession and its kind."""
    owner = human_admin_session["principal_idx"]
    ids = await _seed_pool_with_sample(postgres_pool, owner)
    accession = f"SAMEA{secrets.randbelow(10**9)}"
    await postgres_pool.execute(
        "UPDATE qiita.biosample SET biosample_accession = $2 WHERE idx = $1",
        ids["biosample_idx"],
        accession,
    )
    alignment_idx = await postgres_pool.fetchval(
        "SELECT (qiita.mint_alignment_definition($1, $2, $3)).alignment_idx",
        hashlib.sha256(f"pool-delete-handles-{uuid.uuid4()}".encode()).digest(),
        '{"probe": "pool-delete-handles"}',
        owner,
    )
    async with postgres_pool.acquire() as conn:
        mask_idx = (
            await mint_mask_definition(
                conn,
                filter_workflow="read-mask",
                filter_version="1.0.0",
                params={"filter_workflow": "read-mask", "probe": str(uuid.uuid4())},
                principal_idx=owner,
            )
        )["mask_idx"]
    handles = await postgres_pool.fetch(
        "INSERT INTO qiita.exported_identifier"
        "       (alignment_idx, mask_idx, prep_sample_idx, created_by_idx)"
        " VALUES ($1, NULL, $3, $4), (NULL, $2, $3, $4)"
        " RETURNING idx, export_id",
        alignment_idx,
        mask_idx,
        ids["prep_sample_idx"],
        owner,
    )
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        assert resp.json()["prep_sample_deleted"] == 1

        rows = await postgres_pool.fetch(
            "SELECT export_id, retired, retire_reason, prep_sample_idx, alignment_idx,"
            "       mask_idx, named_biosample_accession"
            "  FROM qiita.exported_identifier WHERE export_id = ANY($1::text[])"
            " ORDER BY idx",
            [h["export_id"] for h in handles],
        )
        assert [r["export_id"] for r in rows] == [h["export_id"] for h in handles]
        for r in rows:
            assert r["retired"] and r["prep_sample_idx"] is None
            assert "prep_sample this identifier named was deleted" in r["retire_reason"]
            assert r["named_biosample_accession"] == accession
        assert [(r["alignment_idx"], r["mask_idx"]) for r in rows] == [
            (alignment_idx, None),
            (None, mask_idx),
        ]
    finally:
        # The retired row's prep_sample_idx is NULL, so the prep_sample-keyed sweep cannot reach it.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_identifier WHERE idx = ANY($1::bigint[])",
            [h["idx"] for h in handles],
        )
        await _cleanup(postgres_pool, ids)
        await postgres_pool.execute(
            "DELETE FROM qiita.alignment_definition WHERE alignment_idx = $1", alignment_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
        )


async def test_delete_pool_retires_its_prep_sample_handles(
    admin_client, postgres_pool, human_admin_session
):
    """A prep_sample deleted with its pool keeps its `QL`, retired, with its
    biosample's accession and `QB`."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    accession = f"SAMEA{secrets.randbelow(10**9)}"
    await postgres_pool.execute(
        "UPDATE qiita.biosample SET biosample_accession = $2 WHERE idx = $1",
        ids["biosample_idx"],
        accession,
    )
    entity = await postgres_pool.fetchval(
        "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
        ids["biosample_idx"],
    )
    handle = await postgres_pool.fetchrow(
        "SELECT idx, export_prep_sample_id FROM qiita.exported_prep_sample"
        " WHERE prep_sample_idx = $1 AND NOT retired",
        ids["prep_sample_idx"],
    )
    assert handle is not None
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        assert resp.json()["prep_sample_deleted"] == 1

        row = await postgres_pool.fetchrow(
            "SELECT export_prep_sample_id, retired, prep_sample_idx,"
            "       named_biosample_accession, named_biosample_export_entity_id"
            "  FROM qiita.exported_prep_sample WHERE idx = $1",
            handle["idx"],
        )
        assert row["export_prep_sample_id"] == handle["export_prep_sample_id"]
        assert row["retired"] and row["prep_sample_idx"] is None
        assert (row["named_biosample_accession"], row["named_biosample_export_entity_id"]) == (
            accession,
            entity,
        )
    finally:
        # The retired row's prep_sample_idx is NULL, so the prep_sample-keyed sweep cannot reach it.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_prep_sample WHERE idx = $1", handle["idx"]
        )
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_clears_completion_gate_rows(
    admin_client, postgres_pool, human_admin_session
):
    """Regression: a completion-gate row for one of the pool's prep_samples must
    not block the cascade. `qiita.mask_sample`, `qiita.alignment_sample` and
    `qiita.assembly_sample` all reference `prep_sample` ON DELETE RESTRICT, so a
    gate row the cascade does not clear makes the prep_sample delete raise
    ForeignKeyViolationError — an unhandled 500 out of a force-delete that has
    already purged the pool's DuckLake rows. The cascade must clear all three
    before deleting prep_sample."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    prep = ids["prep_sample_idx"]
    mask_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.mask_definition"
        " (params_hash, filter_workflow, filter_version, params, created_by_idx)"
        " VALUES ($1, 'read-mask', '1.0.0', '{}'::jsonb,"
        "         (SELECT MIN(idx) FROM qiita.principal))"
        " RETURNING mask_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    alignment_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.alignment_definition (params_hash, params, created_by_idx)"
        " VALUES ($1, '{}'::jsonb, (SELECT MIN(idx) FROM qiita.principal))"
        " RETURNING alignment_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.mask_sample (mask_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        mask_idx,
        prep,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.alignment_sample (alignment_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        alignment_idx,
        prep,
    )
    processing_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.processing (params_hash, workflow, version, params)"
        " VALUES ($1, 'long-read-assembly', '1.0.0', '{}'::jsonb)"
        " RETURNING processing_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        processing_idx,
        prep,
    )
    amplicon_processing_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.processing (params_hash, workflow, version, params)"
        " VALUES ($1, 'amplicon', '1.1.0', '{}'::jsonb)"
        " RETURNING processing_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.amplicon_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        amplicon_processing_idx,
        prep,
    )
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        # prep_sample gone — the FK RESTRICT would otherwise have 500'd the cascade.
        assert (
            await postgres_pool.fetchval("SELECT 1 FROM qiita.prep_sample WHERE idx = $1", prep)
            is None
        )
        # All three gate rows gone.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.mask_sample WHERE prep_sample_idx = $1", prep
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.alignment_sample WHERE prep_sample_idx = $1", prep
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.assembly_sample WHERE prep_sample_idx = $1", prep
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.amplicon_sample WHERE prep_sample_idx = $1", prep
            )
            is None
        )
        # The mask / alignment / processing *definition* rows survive — not pool-owned.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
            )
            == 1
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.alignment_definition WHERE alignment_idx = $1",
                alignment_idx,
            )
            == 1
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.processing WHERE processing_idx = $1", processing_idx
            )
            == 1
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_sample WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.alignment_sample WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.assembly_sample WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.amplicon_sample WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", amplicon_processing_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.alignment_definition WHERE alignment_idx = $1", alignment_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", processing_idx
        )
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_tears_down_block_cover_map(
    admin_client, postgres_pool, human_admin_session
):
    """Regression: a bulk-block cover-map (`qiita.block_member`, ON DELETE RESTRICT
    on prep_sample) for one of the pool's samples must not block the cascade.
    Block-scoped work_tickets carry NULL pool/sample idxs (a CHECK), so the pool-/
    sample-scoped work_ticket delete cannot reach them — the cascade must tear down
    the block work_ticket + block (→ block_member CASCADEs) explicitly, else the
    prep_sample delete 500s. This branch's flagship feature (bulk-block masking /
    alignment) populates block_member on every plan."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    prep = ids["prep_sample_idx"]
    block_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.block (state) VALUES ('completed') RETURNING block_idx"
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.block_member"
        " (block_idx, prep_sample_idx, min_sequence_idx, max_sequence_idx)"
        " VALUES ($1, $2, 0, 999)",
        block_idx,
        prep,
    )
    action_id = "pool-del-block-action"
    version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'block', $3::text[], $4::jsonb, $5::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        ["prep_sample:write"],
        '{"service": false, "human_roles": ["system_admin"]}',
        "[]",
    )
    # Block-scoped ticket: block_idx set, pool/sample idxs NULL (the CHECK the
    # pool-/sample-scoped work_ticket delete relies on to NOT reach block tickets).
    wt_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  block_idx, state)"
        " VALUES ($1, $2, (SELECT MIN(idx) FROM qiita.principal), 'block', $3,"
        "         'completed'::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        block_idx,
    )
    await postgres_pool.execute(
        "UPDATE qiita.block SET work_ticket_idx = $1 WHERE block_idx = $2", wt_idx, block_idx
    )
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        # prep_sample gone — block_member RESTRICT would otherwise have 500'd it.
        assert (
            await postgres_pool.fetchval("SELECT 1 FROM qiita.prep_sample WHERE idx = $1", prep)
            is None
        )
        # Cover-map, block, and the block ticket all torn down.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.block_member WHERE block_idx = $1", block_idx
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.block WHERE block_idx = $1", block_idx
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
            )
            is None
        )
    finally:
        # Tolerant of rows a successful delete already removed.
        await postgres_pool.execute(
            "UPDATE qiita.block SET work_ticket_idx = NULL WHERE block_idx = $1", block_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE block_idx = $1", block_idx)
        await postgres_pool.execute("DELETE FROM qiita.block WHERE block_idx = $1", block_idx)
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
        )
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_not_found(admin_client):
    resp = await admin_client.delete(
        URL_SEQUENCED_POOL_BY_IDX.format(sequencing_run_idx=1, sequenced_pool_idx=99_999_999)
    )
    assert resp.status_code == 404


async def test_delete_pool_wrong_run_422(admin_client, postgres_pool, human_admin_session):
    """The require_sequenced_pool_in_run guard 422s when the pool exists but
    belongs to a different run."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    # A second, real sequencing_run the pool does NOT belong to — so the
    # require_sequencing_run_exists guard passes and require_sequenced_pool_in_run
    # is the one that fires (422), not a 404 on a missing run.
    other_run_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        f"other-run-{secrets.token_hex(4)}",
        human_admin_session["principal_idx"],
    )
    try:
        resp = await admin_client.delete(
            URL_SEQUENCED_POOL_BY_IDX.format(
                sequencing_run_idx=other_run_idx, sequenced_pool_idx=ids["pool_idx"]
            )
        )
        assert resp.status_code == 422
        # Untouched.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)
        await postgres_pool.execute(
            "DELETE FROM qiita.sequencing_run WHERE idx = $1", other_run_idx
        )


async def test_delete_pool_requires_delete_scope(
    postgres_pool, wet_lab_admin_session, human_admin_session
):
    """wet_lab_admin holds prep_sample:write but NOT sequenced_pool:delete → 403."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app)
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {wet_lab_admin_session['token']}"},
        ) as ac:
            resp = await ac.delete(_url(ids))
        assert resp.status_code == 403
        assert "sequenced_pool:delete" in resp.json()["detail"]
        # 403 fired before any teardown.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_blocked_by_inflight_ticket(
    admin_client, postgres_pool, human_admin_session
):
    """An in-flight work ticket blocks the delete even with force=true."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await _seed_pool_work_ticket(postgres_pool, ids["pool_idx"], "processing")
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 409
        assert "in-flight" in resp.json()["detail"]

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 409, "in-flight blocks even when forced"
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_assert_deletable_force_does_not_override_inflight(
    postgres_pool, human_admin_session
):
    """Action-level invariant behind the in-tx re-gate: even with force=True,
    an in-flight ticket still raises SequencedPoolDeleteBlocked. This is what
    makes the route's re-gate (which passes force=True) abort a teardown when a
    ticket goes in-flight between precheck and cascade, rather than silently
    deleting it."""
    from qiita_control_plane.actions.sequenced_pool import (
        SequencedPoolDeleteBlocked,
        assert_sequenced_pool_deletable,
    )

    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await _seed_pool_work_ticket(postgres_pool, ids["pool_idx"], "queued")
    try:
        with pytest.raises(SequencedPoolDeleteBlocked):
            await assert_sequenced_pool_deletable(postgres_pool, ids["pool_idx"], force=True)
        # Nothing was torn down — the precheck raised before any DELETE.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_terminal_ticket_requires_force(
    admin_client, postgres_pool, human_admin_session
):
    """A completed work ticket blocks delete without force, allows it with."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await _seed_pool_work_ticket(postgres_pool, ids["pool_idx"], "completed")
    try:
        blocked = await admin_client.delete(_url(ids))
        assert blocked.status_code == 409
        assert "force=true" in blocked.json()["detail"]

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert forced.json()["work_ticket_deleted"] == 1
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            is None
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_no_data_ticket_requires_force(
    admin_client, postgres_pool, human_admin_session
):
    """A no_data work ticket is TERMINAL and must gate the delete like any other.

    It used to be invisible to the gate — counted as neither in-flight nor
    terminal — so an all-blank plate (or a pool whose reads were entirely masked
    out) deleted with no 409 and no force, and the state-blind cascade purged the
    tickets anyway. no_data is the *expected* outcome for an empty well, so this
    was the common case, not a corner one.
    """
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await _seed_pool_work_ticket(postgres_pool, ids["pool_idx"], "no_data")
    try:
        blocked = await admin_client.delete(_url(ids))
        assert blocked.status_code == 409
        detail = blocked.json()["detail"]
        assert "force=true" in detail
        # The message names the terminal states rather than the stale
        # "completed/failed" pair, which would have been a lie here.
        assert "no_data" in detail

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert forced.json()["work_ticket_deleted"] == 1
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            is None
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_failed_ticket_requires_force(
    admin_client, postgres_pool, human_admin_session
):
    """The third terminal state gates too — `completed` was the only one covered."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await _seed_pool_work_ticket(postgres_pool, ids["pool_idx"], "failed")
    try:
        blocked = await admin_client.delete(_url(ids))
        assert blocked.status_code == 409
        assert "force=true" in blocked.json()["detail"]

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 200, forced.text
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_published_requires_force(
    admin_client, postgres_pool, human_admin_session
):
    """A prep_sample published into a study blocks delete without force."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await postgres_pool.execute(
        "UPDATE qiita.prep_sample_to_study SET is_published = true WHERE prep_sample_idx = $1",
        ids["prep_sample_idx"],
    )
    try:
        blocked = await admin_client.delete(_url(ids))
        assert blocked.status_code == 409
        assert "published" in blocked.json()["detail"]

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            is None
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_ena_submitted_requires_force(
    admin_client, postgres_pool, human_admin_session
):
    """A sample carrying an ENA accession blocks delete without force."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_run_accession = 'ERR0001' WHERE idx = $1",
        ids["sequenced_sample_idx"],
    )
    try:
        blocked = await admin_client.delete(_url(ids))
        assert blocked.status_code == 409
        assert "ENA" in blocked.json()["detail"]

        forced = await admin_client.delete(_url(ids), params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            is None
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_issues_ducklake_purge(
    admin_client, postgres_pool, human_admin_session, stub_data_plane_purge, monkeypatch
):
    """The delete hands the data plane exactly the pool's prep_sample set and
    surfaces the returned DuckLake counts in the response."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])

    async def _fake(*, prep_sample_idxs, signing_key, data_plane_url):
        stub_data_plane_purge.append(list(prep_sample_idxs))
        return {"read_rows_deleted": 7, "read_mask_rows_deleted": 3, "prep_sample_count": 1}

    monkeypatch.setattr(_sr_routes, "delete_pool_reads_data", _fake)
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["read_rows_deleted"] == 7
        assert body["read_mask_rows_deleted"] == 3
        # The data plane was handed the pool's (single) prep_sample.
        assert stub_data_plane_purge == [[ids["prep_sample_idx"]]]
    finally:
        await _cleanup(postgres_pool, ids)


@pytest.mark.parametrize("error", ["refusal", "flight"], ids=["refused", "flight-error-control"])
async def test_delete_pool_dataplane_refusal_is_502(
    admin_client, postgres_pool, human_admin_session, monkeypatch, error
):
    """A data-plane refusal reaches pyarrow as `ArrowInvalid`, not a `FlightError`;
    the route answers it 502 as it does a `FlightError` (the control), and the pool
    survives for a retry."""
    import pyarrow as pa

    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    raised = (
        pa.ArrowInvalid(real_refusal("refused"))
        if error == "refusal"
        else _flight.FlightUnavailableError("data plane down")
    )

    def _do_action(action_type, data_plane_url, token, timeout_seconds=None):
        raise raised

    from qiita_control_plane.actions import library

    # The real primitive, which this file's autouse fixture stubs: the refusal is
    # converted inside it.
    monkeypatch.setattr(_sr_routes, "delete_pool_reads_data", library.delete_pool_reads_data)
    monkeypatch.setattr(library, "_do_action", _do_action)
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 502, resp.text
        assert "nothing removed yet" in resp.json()["detail"]
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_dataplane_failure_502_leaves_postgres_intact(
    admin_client, postgres_pool, human_admin_session, monkeypatch
):
    """A data-plane FlightError 502s with nothing removed — the purge precedes
    the Postgres teardown, so the pool and its rows survive for a retry."""
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])

    async def _boom(*, prep_sample_idxs, signing_key, data_plane_url):
        raise _flight.FlightError("data plane unreachable")

    monkeypatch.setattr(_sr_routes, "delete_pool_reads_data", _boom)
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 502, resp.text
        assert "nothing removed yet" in resp.json()["detail"]
        # Postgres teardown never ran.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", ids["pool_idx"]
            )
            == 1
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.prep_sample WHERE idx = $1", ids["prep_sample_idx"]
            )
            == 1
        )
    finally:
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_reaps_staged_reads(
    admin_client, postgres_pool, human_admin_session, tmp_path
):
    """The delete reaps the durable per-sample staged read copy on disk and
    reports the count."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    # Point the staging root at a tmp dir and drop a fake durable read copy.
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_scratch_staging=tmp_path,
    )
    staged = compute_reads_staging_path(tmp_path, ids["prep_sample_idx"])
    staged.parent.mkdir(parents=True, exist_ok=True)
    staged.write_bytes(b"PAR1-fake")
    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        assert resp.json()["staged_reads_reaped"] == 1
        assert not staged.exists()
        assert not staged.parent.exists()  # empty per-sample dir removed too
    finally:
        _install_settings(app)  # restore the no-staging default for other tests
        await _cleanup(postgres_pool, ids)


async def test_delete_pool_removes_the_assembly_genomes_its_samples_minted(
    admin_client, postgres_pool, human_admin_session
):
    """Regression, the assembly twin of the gate-row case above.

    An assembled prep_sample's subjects mint qiita-origin `qiita.genome` rows, and
    `genome.prep_sample_idx` is ON DELETE RESTRICT — so a genome the cascade does not
    remove makes the prep_sample delete raise ForeignKeyViolationError, an unhandled
    500 out of a delete that has already purged the pool's DuckLake rows. The
    `assembly_membership.genome_idx` FK is bare (NO ACTION), so the cascade must
    detach before it deletes; doing only one of the two fails.
    """
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    prep = ids["prep_sample_idx"]
    processing_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.processing (params_hash, workflow, version, params)"
        " VALUES ($1, 'long-read-assembly', '1.0.0', '{}'::jsonb)"
        " RETURNING processing_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    genome_idx, _source_id = await seed_genome(
        postgres_pool, source=GenomeSource.QIITA, prep_sample_idx=prep
    )
    feature_idx = await seed_bare_feature(postgres_pool)
    await postgres_pool.execute(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, $5, 'bin.1', $3, $4)",
        prep,
        processing_idx,
        feature_idx,
        genome_idx,
        KIND_MAG,
    )

    try:
        resp = await admin_client.delete(_url(ids))
        assert resp.status_code == 200, resp.text
        # The prep_sample is gone: the RESTRICT on genome.prep_sample_idx would
        # otherwise have 500'd the cascade after the DuckLake purge.
        assert (
            await postgres_pool.fetchval("SELECT 1 FROM qiita.prep_sample WHERE idx = $1", prep)
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.genome WHERE genome_idx = $1", genome_idx
            )
            is None
        ), "the assembly genome goes with its prep_sample"
        # The membership row rides prep_sample's CASCADE.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.assembly_membership WHERE prep_sample_idx = $1", prep
            )
            is None
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.assembly_membership WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature_idx)


async def test_delete_pool_refuses_when_a_reference_claims_an_assembly_genome(
    admin_client, postgres_pool, human_admin_session
):
    """The other half: a qiita-origin genome a reference also claims through
    `feature_genome` is one the cascade deliberately will not remove, so the delete
    has to be refused UP FRONT rather than aborting mid-cascade — after the DuckLake
    purge, which the Postgres rollback does not restore. `force` does not override
    it, because force cannot make the genome deletable.
    """
    ids = await _seed_pool_with_sample(postgres_pool, human_admin_session["principal_idx"])
    prep = ids["prep_sample_idx"]
    processing_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.processing (params_hash, workflow, version, params)"
        " VALUES ($1, 'long-read-assembly', '1.0.0', '{}'::jsonb)"
        " RETURNING processing_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
    )
    genome_idx, _source_id = await seed_genome(
        postgres_pool, source=GenomeSource.QIITA, prep_sample_idx=prep
    )
    feature_idx = await seed_bare_feature(postgres_pool)
    await postgres_pool.execute(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, $5, 'bin.1', $3, $4)",
        prep,
        processing_idx,
        feature_idx,
        genome_idx,
        KIND_MAG,
    )
    await seed_feature_genome(postgres_pool, feature_idx=feature_idx, genome_idx=genome_idx)

    try:
        resp = await admin_client.delete(_url(ids) + "?force=true")
        assert resp.status_code == 409, resp.text
        assert "claimed by a reference" in resp.text
        # Refused before anything was touched.
        assert (
            await postgres_pool.fetchval("SELECT 1 FROM qiita.prep_sample WHERE idx = $1", prep)
            == 1
        )
        # Releasing the claim releases the gate — the other half of the refusal.
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE genome_idx = $1", genome_idx
        )
        resp = await admin_client.delete(_url(ids) + "?force=true")
        assert resp.status_code == 200, resp.text
    finally:
        # The successful delete above CASCADEs the membership row and takes the
        # genome; this covers the path where the body failed before that.
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE genome_idx = $1", genome_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.assembly_membership WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature_idx)

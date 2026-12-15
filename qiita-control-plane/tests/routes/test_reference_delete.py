"""DB tests for DELETE /reference/{idx} — full reference purge.

Exercises the Postgres-teardown + gating half of the delete flow against a
real Postgres. The data-plane DoAction (DuckLake cleanup) is stubbed — this
tier has no data plane — so these tests focus on what the control plane owns:
authorization, work-ticket gating, and orphan-vs-shared genome and term GC.
"""

import asyncio
import json
import uuid

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_DEFINITION_SETTINGS,
    URL_HOST_FILTER_PROFILE_BY_IDX,
    URL_MASK_DEFINITION_STATUS,
    URL_PROCESSING_STATUS,
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_PREFIX,
)
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    DefinitionKind,
    DefinitionSettingsRefusal,
    MaskDefinitionStatus,
    Platform,
    ProcessingStatus,
    WorkTicketState,
)
from qiita_common.models.reference import GenomeSource, ReferenceStatus
from qiita_common.sylph_constants import SYLPH_REFERENCE_IDX_BINDING

from qiita_control_plane.actions.reference import assert_reference_deletable
from qiita_control_plane.backfill.wol_genome_repair import DERIVATION_METHOD
from qiita_control_plane.repositories.host_contig_flag import unflag_contigs
from qiita_control_plane.repositories.host_filter_profile import (
    lock_host_filter_profile,
    repoint_host_filter_profile,
)
from qiita_control_plane.repositories.reference_derivation import (
    create_derived_reference,
    create_genome_subset_derived_reference,
)
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    delete_host_filter_profile,
    flag_contigs_committed,
    seed_genome,
    seed_host_filter_profile,
    seed_host_reference_with_members,
    seed_ready_host_reference,
    seed_reference_with_genomes,
    seed_unclaimed_host_term,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph
from qiita_control_plane.testing.flight import real_refusal
from qiita_control_plane.testing.postgres import (
    cancel_unfinished,
    until_any_blocked,
    until_blocked_by,
)

pytestmark = pytest.mark.db

_INSERT_DERIVATION = (
    "INSERT INTO qiita.genome_derivation"
    " (genome_idx, parent_source, parent_source_id, method, asserted_by_reference_idx)"
    " VALUES ($1, $4, 'GCF_000005825.2', $3, $2)"
)


@pytest.fixture(autouse=True)
def _stub_data_plane(monkeypatch):
    """Neutralize the data-plane DoAction: the DB tier has no Flight server.

    Patches the name bound in the route module so the route's own
    `delete_reference_data(...)` call is the no-op, leaving the Postgres
    teardown (the thing under test) intact."""

    async def _noop(*, reference_idx, signing_key, data_plane_url):
        return {"reference_idx": reference_idx}

    monkeypatch.setattr("qiita_control_plane.routes.reference.delete_reference_data", _noop)


def _install_settings(app):
    """Minimal Settings so get_flight_signing_key / get_data_plane_url resolve. The
    data-plane URL is never dialed — `delete_reference_data` is stubbed."""
    from qiita_control_plane.config import Settings

    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
    )


@pytest.fixture
async def client(postgres_pool, human_admin_session):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app)
    # No backend client: the orchestrator purge branch in `delete_reference` is
    # skipped, so these tests cover the Postgres teardown alone.
    saved_compute_backend_client = getattr(app.state, "compute_backend_client", None)
    app.state.compute_backend_client = None
    created_refs: list[int] = []

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    ) as ac:
        ac._created_refs = created_refs
        yield ac

    app.state.compute_backend_client = saved_compute_backend_client
    if created_refs:
        for table in ("reference_index", "reference_membership", "work_ticket"):
            await postgres_pool.execute(
                f"DELETE FROM qiita.{table} WHERE reference_idx = ANY($1::bigint[])",
                created_refs,
            )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
            created_refs,
        )


async def _create_ref(client, name, version="1.0"):
    resp = await client.post(
        URL_REFERENCE_PREFIX,
        json={"name": name, "version": version, "kind": "sequence_reference"},
    )
    if resp.status_code == 201:
        client._created_refs.append(resp.json()["reference_idx"])
    return resp.json()["reference_idx"]


async def _seed_work_ticket(pool, ref_idx, state):
    """Insert a minimal action + work_ticket in `state` scoped to ref_idx."""
    action_id = "ref-delete-test-action"
    version = f"v-{uuid.uuid4()}"
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb, $5::jsonb,"
        "          1, 1, '1 minute')",
        action_id,
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["system_admin"]}),
        json.dumps([]),
    )
    wt_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state)"
        " VALUES ($1, $2, (SELECT MIN(idx) FROM qiita.principal),"
        "         'reference', $3, $4::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        ref_idx,
        state,
    )
    return wt_idx, action_id, version


async def test_delete_reference_happy_path(client, postgres_pool):
    ref_idx = await _create_ref(client, f"del-happy-{uuid.uuid4()}")

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["reference_idx"] == ref_idx
    assert body["orphan_feature_count"] == 0
    # Gone from Postgres.
    assert (
        await postgres_pool.fetchval(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
        )
        is None
    )
    # A second GET 404s.
    follow = await client.get(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert follow.status_code == 404


async def test_delete_reference_not_found(client):
    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=99_999_999))
    assert resp.status_code == 404


async def test_delete_reference_requires_delete_scope(postgres_pool, wet_lab_admin_session):
    """wet_lab_admin holds reference:write but NOT reference:delete → 403."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app)
    ref_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', (SELECT MIN(idx) FROM qiita.principal))"
        " RETURNING reference_idx",
        f"del-scope-{uuid.uuid4()}",
    )
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {wet_lab_admin_session['token']}"},
        ) as ac:
            resp = await ac.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 403
        assert "reference:delete" in resp.json()["detail"]
        # Still present — the 403 fired before any teardown.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
            )
            == 1
        )
    finally:
        await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", ref_idx)


async def test_delete_reference_orphan_vs_shared_features(client, postgres_pool):
    """Only a feature no other reference claims counts as an orphan, and neither
    feature's qiita.feature row is deleted."""
    ref_a = await _create_ref(client, f"del-orphan-a-{uuid.uuid4()}")
    ref_b = await _create_ref(client, f"del-orphan-b-{uuid.uuid4()}")

    shared = await postgres_pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )
    orphan = await postgres_pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )
    await postgres_pool.executemany(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        [(ref_a, shared), (ref_a, orphan), (ref_b, shared)],
    )

    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_a))
        assert resp.status_code == 200, resp.text
        assert resp.json()["orphan_feature_count"] == 1
        assert resp.json()["membership_deleted"] == 2

        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
                [shared, orphan],
            )
            == 2
        )
        # ref_b still claims the shared feature.
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.reference_membership WHERE reference_idx = $1",
                ref_b,
            )
            == 1
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = ANY($1::bigint[])",
            [shared, orphan],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
            [shared, orphan],
        )


async def test_delete_reference_keeps_an_asv_feature_and_its_handle(
    client, postgres_pool, human_admin_session
):
    """An amplicon ASV byte-identical to a reference sequence shares its feature_idx
    (one canonical hash), and only the lake records the ASV's use. Deleting the
    reference leaves the feature and the ASV's published QF handle live."""
    from qiita_control_plane.repositories.exported_feature import mint_observed_features

    ref_idx = await _create_ref(client, f"del-asv-{uuid.uuid4()}")
    feature = await postgres_pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )
    handle = (
        await mint_observed_features(
            postgres_pool,
            feature_idx=[feature],
            created_by_idx=human_admin_session["principal_idx"],
        )
    )[feature]
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        ref_idx,
        feature,
    )

    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 200, resp.text
        assert resp.json()["orphan_feature_count"] == 1
        row = await postgres_pool.fetchrow(
            "SELECT feature_idx, retired FROM qiita.exported_feature WHERE export_feature_id = $1",
            handle,
        )
        assert (row["feature_idx"], row["retired"]) == (feature, False)
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE export_feature_id = $1", handle
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = $1", feature
        )
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature)


async def test_delete_reference_keeps_a_feature_an_assembly_claims(
    client, postgres_pool, human_admin_session
):
    """A feature an assembly also claims is no orphan, so its link to the bin's
    genome, which the assembly row also names, survives the delete. A cascade that
    released it would delete that genome and hit `assembly_membership.genome_idx`'s
    FK, taking the whole delete down with it (`delete_reference_cascade` says why).
    """
    from qiita_control_plane.repositories.processing import mint_processing
    from qiita_control_plane.testing.db_seeds import seed_biosample_with_sequenced_prep_sample

    ref_idx = await _create_ref(client, f"del-assembly-{uuid.uuid4()}")

    async def _feature():
        return await postgres_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )

    contig, orphan = await _feature(), await _feature()
    await postgres_pool.executemany(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        [(ref_idx, contig), (ref_idx, orphan)],
    )

    biosample, prep_sample = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=human_admin_session["principal_idx"]
    )
    version = f"v-{uuid.uuid4()}"
    async with postgres_pool.acquire() as conn:
        processing = await mint_processing(
            conn,
            workflow="long-read-assembly",
            version=version,
            params={"workflow": "long-read-assembly", "version": version, "assembler": "flye"},
        )
    genome, _ = await seed_genome(
        postgres_pool, source=GenomeSource.QIITA, prep_sample_idx=prep_sample
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
        contig,
        genome,
    )
    await postgres_pool.execute(
        # kind/bin_id as assembly_hash emits them for a refined bin: the bin_id is
        # the bin FASTA's filename stem. (An LCG's bin_id is its contig read_id.)
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, 'MAG', 'bin.1', $3, $4)",
        prep_sample,
        processing["processing_idx"],
        contig,
        genome,
    )

    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 200, resp.text
        assert resp.json()["orphan_feature_count"] == 1
        assert resp.json()["membership_deleted"] == 2

        # The contig's genome link and the assembly row naming it are untouched.
        assert (
            await postgres_pool.fetchval(
                "SELECT genome_idx FROM qiita.feature_genome WHERE feature_idx = $1", contig
            )
            == genome
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.assembly_membership WHERE feature_idx = $1", contig
            )
            == 1
        )
    finally:
        await teardown_entity_graph(
            postgres_pool,
            study_idxs=[],
            biosample_idxs=[biosample],
            prep_sample_idxs=[prep_sample],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1",
            processing["processing_idx"],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = ANY($1::bigint[])",
            [contig, orphan],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", [contig, orphan]
        )


async def test_delete_reference_counts_annotated_features(client, postgres_pool):
    """An ANNOTATED interval's feature is an orphan on delete, exactly like a member's.

    Annotated features are deliberately kept OUT of `reference_membership` (membership
    is what gets indexed, and an insert is quantified rather than aligned against), so
    an orphan computation that read only membership would disagree with the data
    plane's, which purges the lake rows of annotated features too.

    Both directions are counted: the annotated feature of the deleted reference is an
    orphan, and a feature another reference still ANNOTATES is not — the latter is what
    a naive "every annotation feature is an orphan" rule would get wrong.
    """
    ref_a = await _create_ref(client, f"del-annot-a-{uuid.uuid4()}")
    ref_b = await _create_ref(client, f"del-annot-b-{uuid.uuid4()}")

    async def _feature():
        return await postgres_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )

    # Modeled on what mint_annotation_features actually writes: a plasmid is a
    # MEMBER (it is what reads align to) and its insert is an ANNOTATION whose parent
    # is that same reference's member. An annotation whose parent the reference does
    # NOT own is unreachable through the ingest path, and `reference_annotation`'s
    # ON DELETE RESTRICT FK on parent_feature_idx is the backstop that keeps it that
    # way — it turns any such corruption into a loud error rather than a silent
    # dangling parent.
    plasmid_a, insert_a = await _feature(), await _feature()  # ref_a only
    plasmid_shared, insert_shared = await _feature(), await _feature()  # both refs

    await postgres_pool.executemany(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        [(ref_a, plasmid_a), (ref_a, plasmid_shared), (ref_b, plasmid_shared)],
    )
    await postgres_pool.executemany(
        "INSERT INTO qiita.reference_annotation"
        " (reference_idx, annotation_id, feature_idx, parent_feature_idx,"
        "  annotation_type, position, stop_position, strand)"
        " VALUES ($1, $2, $3, $4, 'CDS', $5, $6, '+')",
        [
            (ref_a, "insert_a", insert_a, plasmid_a, 1, 101),
            (ref_a, "insert_shared", insert_shared, plasmid_shared, 1, 101),
            # A SECOND occurrence of the SAME feature in the SAME reference, at a
            # different place — the 16S case (identical bases → one feature_idx, many
            # occurrences). It is representable only because identity is the minted
            # annotation_idx keyed on the natural key (parent + WINDOW + type + strand);
            # under a (reference_idx, feature_idx) key this row is a constraint
            # violation, and no real bacterial genome could be ingested.
            (ref_a, "insert_shared_copy2", insert_shared, plasmid_shared, 201, 301),
            (ref_b, "insert_shared", insert_shared, plasmid_shared, 1, 101),
        ],
    )

    # Terms: a SHARED one (both references cite it — must survive ref_a's delete) and one
    # only ref_a cites (must be GC'd). A term is global, so this is the same orphan rule
    # the features get, and the same both-directions trap.
    shared_term = await postgres_pool.fetchval(
        "INSERT INTO qiita.annotation_term (system, system_id, definition)"
        " VALUES ('RFAM', $1, '16S ribosomal RNA') RETURNING annotation_term_idx",
        f"RF-shared-{uuid.uuid4()}",
    )
    only_a_term = await postgres_pool.fetchval(
        "INSERT INTO qiita.annotation_term (system, system_id) VALUES ('KEGG', $1)"
        " RETURNING annotation_term_idx",
        f"K-only-a-{uuid.uuid4()}",
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.annotation_to_term (annotation_idx, annotation_term_idx)"
        " SELECT ra.annotation_idx, t.term FROM qiita.reference_annotation ra"
        " CROSS JOIN (VALUES ($2::bigint), ($3::bigint)) AS t(term)"
        " WHERE ra.reference_idx = $1 AND ra.annotation_id = 'insert_a'",
        ref_a,
        shared_term,
        only_a_term,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.annotation_to_term (annotation_idx, annotation_term_idx)"
        " SELECT ra.annotation_idx, $2 FROM qiita.reference_annotation ra"
        " WHERE ra.reference_idx = $1",
        ref_b,
        shared_term,
    )

    everything = [plasmid_a, insert_a, plasmid_shared, insert_shared]
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_a))
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["annotation_deleted"] == 3  # two occurrences of one feature + one more
        # plasmid_a + insert_a are orphans. insert_shared is still ANNOTATED by ref_b
        # (it is in no membership row at all — which is exactly the case a
        # membership-only orphan query gets wrong, in both directions).
        assert body["orphan_feature_count"] == 2
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.reference_annotation WHERE reference_idx = $1", ref_b
            )
            == 1
        )

        # The term GC, in both directions — the half that matters is the second.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.annotation_term WHERE annotation_term_idx = $1", only_a_term
            )
            is None
        ), "a term no surviving annotation cites must be GC'd"
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.annotation_term WHERE annotation_term_idx = $1", shared_term
            )
            == 1
        ), "a term another reference still cites must SURVIVE"
    finally:
        # FK order: the junction FKs annotation_idx, which FKs feature_idx.
        await postgres_pool.execute(
            "DELETE FROM qiita.annotation_to_term l USING qiita.reference_annotation ra"
            " WHERE l.annotation_idx = ra.annotation_idx"
            "   AND ra.feature_idx = ANY($1::bigint[])",
            everything,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_annotation WHERE feature_idx = ANY($1::bigint[])",
            everything,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.annotation_term t WHERE NOT EXISTS ("
            " SELECT 1 FROM qiita.annotation_to_term l"
            " WHERE l.annotation_term_idx = t.annotation_term_idx)"
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = ANY($1::bigint[])",
            everything,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", everything
        )


async def test_delete_reference_blocked_by_alignment_definition_even_with_force(
    client, postgres_pool
):
    """An alignment definition that aligns against the reference blocks its delete
    UNCONDITIONALLY — even with force. Align-block tickets leave work_ticket.
    reference_idx NULL, so the work-ticket gate cannot see them; the reference↔
    alignment link lives only in alignment_definition.params. Force must not bypass
    it: the DuckLake `alignment` rows are keyed on feature_idx this delete would
    orphan, and no route deletes a completed alignment's rows. A deprecated
    alignment blocks it the same way."""
    ref_idx = await _create_ref(client, f"del-align-{uuid.uuid4()}")
    align_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.alignment_definition (params_hash, params, created_by_idx)"
        " VALUES ($1, $2::jsonb, (SELECT MIN(idx) FROM qiita.principal))"
        " RETURNING alignment_idx",
        b"\x00" * 32,
        json.dumps(
            {"reference_idx": ref_idx, "aligner": "bowtie2", "mask_idx": 1, "shard_ids": [0]}
        ),
    )
    try:
        # Blocked without force.
        r1 = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert r1.status_code == 409, r1.text
        assert "alignment definition" in r1.json()["detail"]
        # Blocked EVEN WITH force.
        r2 = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert r2.status_code == 409, r2.text
        assert "alignment definition" in r2.json()["detail"]
        assert "no route deletes a completed alignment's rows" in r2.json()["detail"]
        # Deprecating the alignment does not release the reference.
        await postgres_pool.execute(
            "UPDATE qiita.alignment_definition SET status = 'deprecated',"
            "       deprecated_at = now(), deprecation_reason = 'bad build',"
            "       deprecated_by_idx = (SELECT MIN(idx) FROM qiita.principal)"
            " WHERE alignment_idx = $1",
            align_idx,
        )
        r3 = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert r3.status_code == 409, r3.text
        # The reference survives untouched.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
            )
            == 1
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.alignment_definition WHERE alignment_idx = $1", align_idx
        )


async def test_delete_reference_blocked_by_genome_derivation_even_with_force(client, postgres_pool):
    """A reference that asserts a genome's derivation cannot be deleted, with or
    without force (the FK's COMMENT says why). The gate refuses before any destructive
    step, with a 409 that names the reason, rather than failing on the foreign key at
    the end."""
    ref_idx = await _create_ref(client, f"del-derivation-{uuid.uuid4()}")
    genome_idx = await _derivation_genome(postgres_pool)
    await postgres_pool.execute(
        _INSERT_DERIVATION, genome_idx, ref_idx, DERIVATION_METHOD, GenomeSource.REFSEQ
    )
    try:
        for params in ({}, {"force": "true"}):
            resp = await client.delete(
                URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params=params
            )
            assert resp.status_code == 409, resp.text
            assert "1 genome derivation(s)" in resp.json()["detail"]
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.genome_derivation WHERE asserted_by_reference_idx = $1",
                ref_idx,
            )
            == 1
        )
    finally:
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)


async def _derivation_genome(postgres_pool) -> int:
    return await postgres_pool.fetchval(
        "INSERT INTO qiita.genome (source, source_id) VALUES ($1, $2) RETURNING genome_idx",
        GenomeSource.GENBANK,
        f"G{uuid.uuid4().int % 10**9:09d}",
    )


async def test_delete_reference_not_blocked_by_another_references_derivation(client, postgres_pool):
    """The derivation gate counts the derivations this reference asserts, not any."""
    asserting = await _create_ref(client, f"del-asserting-{uuid.uuid4()}")
    other = await _create_ref(client, f"del-other-{uuid.uuid4()}")
    genome_idx = await _derivation_genome(postgres_pool)
    await postgres_pool.execute(
        _INSERT_DERIVATION, genome_idx, asserting, DERIVATION_METHOD, GenomeSource.REFSEQ
    )
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=other))
        assert resp.status_code == 200, resp.text
    finally:
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)


async def test_delete_reference_waits_for_an_uncommitted_derivation_and_refuses(
    client, postgres_pool
):
    """A derivation not yet committed when the delete starts (the WoL repair records
    them in one long transaction) is invisible to a count. The gate must wait for that
    writer and then refuse, not tear down a reference the derivation's foreign key
    holds."""
    ref_idx = await _create_ref(client, f"del-racing-derivation-{uuid.uuid4()}")
    genome_idx = await _derivation_genome(postgres_pool)
    delete = None
    try:
        async with postgres_pool.acquire() as writer:
            pending = writer.transaction()
            await pending.start()
            try:
                await writer.execute(
                    _INSERT_DERIVATION, genome_idx, ref_idx, DERIVATION_METHOD, GenomeSource.REFSEQ
                )
                delete = asyncio.create_task(
                    client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
                )
                await asyncio.wait_for(until_blocked_by(postgres_pool, writer, delete), 10)
                assert not delete.done(), "the delete must wait for the uncommitted derivation"
            except BaseException:
                await cancel_unfinished(delete)
                await pending.rollback()
                raise
            await pending.commit()
            resp = await delete
        assert resp.status_code == 409, resp.text
        assert "1 genome derivation(s)" in resp.json()["detail"]
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.genome_derivation WHERE asserted_by_reference_idx = $1",
                ref_idx,
            )
            == 1
        )
    finally:
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)


async def test_holding_the_reference_needs_a_transaction(client, postgres_pool):
    """A row lock taken on a pool, or outside a transaction, ends with its statement, so
    the hold would hold nothing."""
    ref_idx = await _create_ref(client, f"del-hold-{uuid.uuid4()}")
    with pytest.raises(RuntimeError, match="transaction"):
        await assert_reference_deletable(postgres_pool, ref_idx, force=False, hold=True)
    async with postgres_pool.acquire() as conn:
        with pytest.raises(RuntimeError, match="transaction"):
            await assert_reference_deletable(conn, ref_idx, force=False, hold=True)


async def test_delete_reference_blocked_by_inflight_ticket(client, postgres_pool):
    """An in-flight work ticket blocks the delete even with force=true."""
    ref_idx = await _create_ref(client, f"del-inflight-{uuid.uuid4()}")
    await _seed_work_ticket(postgres_pool, ref_idx, "processing")

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert resp.status_code == 409
    assert "in-flight" in resp.json()["detail"]

    forced = await client.delete(
        URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
    )
    assert forced.status_code == 409, "in-flight blocks even when forced"
    # Untouched.
    assert (
        await postgres_pool.fetchval(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
        )
        == 1
    )


async def test_delete_reference_terminal_ticket_requires_force(client, postgres_pool):
    """A completed work ticket blocks delete without force, allows it with."""
    ref_idx = await _create_ref(client, f"del-terminal-{uuid.uuid4()}")
    await _seed_work_ticket(postgres_pool, ref_idx, "completed")

    blocked = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert blocked.status_code == 409
    assert "force=true" in blocked.json()["detail"]

    forced = await client.delete(
        URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
    )
    assert forced.status_code == 200, forced.text
    assert forced.json()["work_ticket_deleted"] == 1
    assert (
        await postgres_pool.fetchval(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
        )
        is None
    )


async def test_delete_reference_no_data_ticket_requires_force(client, postgres_pool):
    """no_data is TERMINAL and must gate the delete like completed/failed.

    The gate's terminal set used to be a hand-written ("completed", "failed"),
    so a no_data ticket matched neither arm and was invisible: the delete went
    through unforced and the state-blind cascade purged the ticket anyway. No
    reference workflow can produce no_data today — this pins the gate for the
    day one can, and matches the live twin in the sequenced-pool delete.
    """
    ref_idx = await _create_ref(client, f"del-nodata-{uuid.uuid4()}")
    await _seed_work_ticket(postgres_pool, ref_idx, "no_data")

    blocked = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert blocked.status_code == 409
    detail = blocked.json()["detail"]
    assert "force=true" in detail
    assert "no_data" in detail

    forced = await client.delete(
        URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
    )
    assert forced.status_code == 200, forced.text
    assert forced.json()["work_ticket_deleted"] == 1


async def test_delete_reference_gcs_orphan_genome_keeps_shared(client, postgres_pool):
    """The genome-GC branch: a genome mapped only by orphaned features is
    deleted; a genome still mapped by a surviving reference's feature stays."""
    ref_a = await _create_ref(client, f"del-genome-a-{uuid.uuid4()}")
    ref_b = await _create_ref(client, f"del-genome-b-{uuid.uuid4()}")

    async def _feature():
        return await postgres_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )

    async def _genome(suffix):
        return await postgres_pool.fetchval(
            "INSERT INTO qiita.genome (source, source_id) VALUES ($1, $2) RETURNING genome_idx",
            GenomeSource.GENBANK,
            f"{suffix}-{uuid.uuid4()}",
        )

    orphan_feat = await _feature()  # ref_a only → orphaned
    orphan_feat2 = await _feature()  # ref_a only → orphaned
    survivor_feat = await _feature()  # ref_b → survives
    genome_shared = await _genome("shared")  # mapped by orphan_feat AND survivor
    genome_orphan = await _genome("orphan")  # mapped by orphan_feat2 only

    await postgres_pool.executemany(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        [(ref_a, orphan_feat), (ref_a, orphan_feat2), (ref_b, survivor_feat)],
    )
    await postgres_pool.executemany(
        "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
        [
            (orphan_feat, genome_shared),
            (orphan_feat2, genome_orphan),
            (survivor_feat, genome_shared),
        ],
    )

    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_a))
        assert resp.status_code == 200, resp.text
        assert resp.json()["orphan_feature_count"] == 2

        # Orphan genome GC'd; shared genome retained (survivor_feat still maps it).
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.genome WHERE genome_idx = $1", genome_orphan
            )
            is None
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.genome WHERE genome_idx = $1", genome_shared
            )
            == 1
        )
        # Survivor feature + its feature_genome mapping intact.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.feature_genome WHERE feature_idx = $1", survivor_feat
            )
            == 1
        )
    finally:
        features = [orphan_feat, orphan_feat2, survivor_feat]
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE feature_idx = $1", survivor_feat
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = $1", survivor_feat
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", features
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_shared)


async def test_delete_reference_data_plane_failure_returns_502(client, postgres_pool, monkeypatch):
    """A data-plane FlightError surfaces as 502 and leaves Postgres untouched
    (the teardown runs only after the DuckLake delete succeeds)."""
    import pyarrow.flight as flight

    ref_idx = await _create_ref(client, f"del-502-{uuid.uuid4()}")

    async def _boom(*, reference_idx, signing_key, data_plane_url):
        raise flight.FlightUnavailableError("data plane down")

    monkeypatch.setattr("qiita_control_plane.routes.reference.delete_reference_data", _boom)

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert resp.status_code == 502
    # Reference row survives — safe to retry once the data plane is back.
    assert (
        await postgres_pool.fetchval(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
        )
        == 1
    )


@pytest.mark.parametrize(
    "error",
    ["refusal", "flight"],
    ids=["refused", "flight-error-control"],
)
async def test_delete_reference_data_plane_refusal_returns_502(
    client, postgres_pool, monkeypatch, error
):
    """A data-plane refusal reaches pyarrow as `ArrowInvalid`, not a `FlightError`; the
    route answers it 502 as it does a `FlightError` (the control), and the reference
    row survives."""
    import pyarrow as pa
    import pyarrow.flight as flight

    ref_idx = await _create_ref(client, f"del-refused-{uuid.uuid4()}")
    raised = (
        pa.ArrowInvalid(real_refusal("lake busy elsewhere"))
        if error == "refusal"
        else flight.FlightUnavailableError("data plane down")
    )

    def _do_action(action_type, data_plane_url, token, timeout_seconds=None):
        raise raised

    from qiita_control_plane.actions import library

    # The real primitive, which this file's autouse fixture stubs: the refusal is
    # converted inside it.
    monkeypatch.setattr(
        "qiita_control_plane.routes.reference.delete_reference_data",
        library.delete_reference_data,
    )
    monkeypatch.setattr(library, "_do_action", _do_action)

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert resp.status_code == 502, resp.text
    assert "nothing removed yet" in resp.json()["detail"]
    assert (
        await postgres_pool.fetchval(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", ref_idx
        )
        == 1
    )


async def test_delete_host_reference_removes_its_contig_flags(client, postgres_pool):
    """A flag's composite FK names a member, so the cascade must clear flags (active
    and unflagged alike) before membership, or the delete fails after the data-plane
    purge has already run."""
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    ref_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"del-flagged-{uuid.uuid4()}",
        created_by_idx=principal_idx,
        accessions=["chr1", "chrEBV"],
        status=ReferenceStatus.ACTIVE,
    )
    client._created_refs.append(ref_idx)
    await flag_contigs_committed(
        postgres_pool,
        reference_idx=ref_idx,
        feature_idxs=[features["chr1"], features["chrEBV"]],
        reason="EBV",
        flagged_by_idx=principal_idx,
    )
    await unflag_contigs(
        postgres_pool,
        reference_idx=ref_idx,
        feature_idxs=[features["chr1"]],
        unflagged_by_idx=principal_idx,
    )

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))

    assert resp.status_code == 200, resp.text
    assert resp.json()["host_contig_flag_deleted"] == 2
    assert resp.json()["orphan_feature_count"] == 2
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.host_contig_flag WHERE reference_idx = $1", ref_idx
        )
        == 0
    )


async def _derive_from_flagged_source(postgres_pool) -> tuple[int, int]:
    """An active host source with one flagged contig, and a reference derived from it."""
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"del-derive-src-{uuid.uuid4()}",
        created_by_idx=principal_idx,
        accessions=["chr1", "chrEBV"],
        status=ReferenceStatus.ACTIVE,
    )
    await flag_contigs_committed(
        postgres_pool,
        reference_idx=source_idx,
        feature_idxs=[features["chrEBV"]],
        reason="EBV",
        flagged_by_idx=principal_idx,
    )
    async with postgres_pool.acquire() as conn, conn.transaction():
        derived_idx = await create_derived_reference(
            conn,
            source_reference_idx=source_idx,
            name=f"del-derived-{uuid.uuid4()}",
            version="1.1",
            created_by_idx=principal_idx,
        )
    return source_idx, derived_idx


async def test_delete_reference_blocked_by_its_derived_reference_even_with_force(
    client, postgres_pool
):
    """A derived reference's snapshot names the source's flags, and its provenance names
    the source: the source goes only after every reference derived from it."""
    source_idx, derived_idx = await _derive_from_flagged_source(postgres_pool)
    try:
        for params in ({}, {"force": "true"}):
            resp = await client.delete(
                URL_REFERENCE_BY_IDX.format(reference_idx=source_idx), params=params
            )
            assert resp.status_code == 409, resp.text
            assert "1 reference(s) derived from it" in resp.json()["detail"]
    finally:
        await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


async def test_delete_derived_reference_removes_its_derivation_and_snapshot(client, postgres_pool):
    """Deleting the derived reference takes its provenance and snapshot rows with it and
    leaves the source's flags; the source is then deletable."""
    source_idx, derived_idx = await _derive_from_flagged_source(postgres_pool)
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=derived_idx))
        assert resp.status_code == 200, resp.text
        for table in ("reference_derivation", "reference_derivation_to_host_contig_flag"):
            assert (
                await postgres_pool.fetchval(
                    f"SELECT count(*) FROM qiita.{table} WHERE source_reference_idx = $1",
                    source_idx,
                )
                == 0
            )
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.host_contig_flag WHERE reference_idx = $1",
                source_idx,
            )
            == 1
        )
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=source_idx))
        assert resp.status_code == 200, resp.text
    finally:
        await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


async def test_a_genome_subset_blocks_its_source_and_its_delete_takes_its_snapshot(
    client, postgres_pool
):
    """A genome-subset derived reference blocks its source's delete, as a host
    derivation does; deleting it takes its derivation and genome snapshot with it."""
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, _, genomes = await seed_reference_with_genomes(
        postgres_pool,
        label=f"del-subset-src-{uuid.uuid4()}",
        created_by_idx=principal_idx,
        genomes={"a": ["a1"], "b": ["b1"]},
    )
    async with postgres_pool.acquire() as conn, conn.transaction():
        derived_idx = await create_genome_subset_derived_reference(
            conn,
            source_reference_idx=source_idx,
            name=f"del-subset-{uuid.uuid4()}",
            version="1.0",
            genome_source=GenomeSource.GENBANK,
            genome_source_ids=[genomes["a"][1]],
            created_by_idx=principal_idx,
        )
    try:
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=source_idx), params={"force": "true"}
        )
        assert resp.status_code == 409, resp.text
        assert "1 reference(s) derived from it" in resp.json()["detail"]
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=derived_idx))
        assert resp.status_code == 200, resp.text
        for table in ("reference_derivation", "reference_derivation_to_genome"):
            assert (
                await postgres_pool.fetchval(
                    f"SELECT count(*) FROM qiita.{table} WHERE source_reference_idx = $1",
                    source_idx,
                )
                == 0
            )
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=source_idx))
        assert resp.status_code == 200, resp.text
    finally:
        await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


async def test_delete_reference_blocked_by_a_host_filter_profile_or_its_history(
    client, postgres_pool, human_admin_session, monkeypatch
):
    """A profile names its builds and a profile change names both sides of a repoint,
    each by RESTRICT foreign key. The gate refuses both, even with force, before the
    data plane is asked to remove anything, rather than failing on the final DELETE
    with the reference's data already gone."""
    data_plane_calls = []

    async def _record(*, reference_idx, signing_key, data_plane_url):
        data_plane_calls.append(reference_idx)
        return {"reference_idx": reference_idx}

    monkeypatch.setattr("qiita_control_plane.routes.reference.delete_reference_data", _record)
    principal_idx = human_admin_session["principal_idx"]
    old, new = [
        await seed_ready_host_reference(
            postgres_pool,
            name=f"del-profile-{label}-{uuid.uuid4()}",
            created_by_idx=principal_idx,
            index_types=(HOST_FILTER_INDEX_TYPE_RYPE,),
        )
        for label in ("old", "new")
    ]
    profile_idx = await seed_host_filter_profile(
        postgres_pool,
        host_term_idx=await seed_unclaimed_host_term(postgres_pool),
        platform=Platform.ILLUMINA,
        rype_reference_idx=old,
        created_by_idx=principal_idx,
    )
    try:
        async with postgres_pool.acquire() as conn, conn.transaction():
            current = await lock_host_filter_profile(conn, profile_idx)
            await repoint_host_filter_profile(
                conn,
                current=current,
                rype_reference_idx=new,
                minimap2_reference_idx=None,
                reason="EBV-clean rebuild",
                changed_by_idx=principal_idx,
            )
        # `old` is named only by the change row; `new` by the profile as well.
        for reference_idx in (old, new):
            for params in ({}, {"force": "true"}):
                resp = await client.delete(
                    URL_REFERENCE_BY_IDX.format(reference_idx=reference_idx), params=params
                )
                assert resp.status_code == 409, resp.text
                assert (
                    "1 host-filter profile(s) name it or have named it" in (resp.json()["detail"])
                )
        assert data_plane_calls == []
    finally:
        await delete_host_filter_profile(postgres_pool, profile_idx)
        await delete_derived_reference_graph(postgres_pool, [old, new])


async def test_delete_reference_blocked_by_a_profile_second_stage_or_its_history(
    client, postgres_pool, human_admin_session, monkeypatch
):
    """The same gate for the second stage: a reference named only as a profile's
    `minimap2_reference_idx`, and one named only as a change's
    `previous_minimap2_reference_idx`, are each refused before the data plane is asked
    to remove anything."""
    data_plane_calls = []

    async def _record(*, reference_idx, signing_key, data_plane_url):
        data_plane_calls.append(reference_idx)
        return {"reference_idx": reference_idx}

    monkeypatch.setattr("qiita_control_plane.routes.reference.delete_reference_data", _record)
    principal_idx = human_admin_session["principal_idx"]

    async def ready(label, index_type):
        return await seed_ready_host_reference(
            postgres_pool,
            name=f"del-stage2-{label}-{uuid.uuid4()}",
            created_by_idx=principal_idx,
            index_types=(index_type,),
        )

    rype = await ready("rype", HOST_FILTER_INDEX_TYPE_RYPE)
    current, replaced, replacement = [
        await ready(label, HOST_FILTER_INDEX_TYPE_MINIMAP2)
        for label in ("current", "replaced", "replacement")
    ]
    # `current` is a second stage that no repoint has touched; `replaced` was one, and
    # is named only by the change that moved the profile off it.
    profile_idxs = [
        await seed_host_filter_profile(
            postgres_pool,
            host_term_idx=await seed_unclaimed_host_term(postgres_pool),
            platform=Platform.ILLUMINA,
            rype_reference_idx=rype,
            minimap2_reference_idx=minimap2,
            created_by_idx=principal_idx,
        )
        for minimap2 in (current, replaced)
    ]
    try:
        async with postgres_pool.acquire() as conn, conn.transaction():
            await repoint_host_filter_profile(
                conn,
                current=await lock_host_filter_profile(conn, profile_idxs[1]),
                rype_reference_idx=rype,
                minimap2_reference_idx=replacement,
                reason="EBV-clean rebuild",
                changed_by_idx=principal_idx,
            )
        for reference_idx in (current, replaced):
            for params in ({}, {"force": "true"}):
                resp = await client.delete(
                    URL_REFERENCE_BY_IDX.format(reference_idx=reference_idx), params=params
                )
                assert resp.status_code == 409, resp.text
                assert (
                    "1 host-filter profile(s) name it or have named it" in (resp.json()["detail"])
                )
        assert data_plane_calls == []
    finally:
        for profile_idx in profile_idxs:
            await delete_host_filter_profile(postgres_pool, profile_idx)
        await delete_derived_reference_graph(postgres_pool, [rype, current, replaced, replacement])


async def test_a_repoint_during_the_data_removal_waits_and_is_refused(
    client, postgres_pool, human_admin_session, monkeypatch
):
    """A write naming the reference that arrives while the data plane removes its data
    must wait for the delete and then be refused. Landing first would leave the
    reference active, its data gone, and the delete refused by the late re-gate."""
    principal_idx = human_admin_session["principal_idx"]
    kept, doomed = [
        await seed_ready_host_reference(
            postgres_pool,
            name=f"del-race-{label}-{uuid.uuid4()}",
            created_by_idx=principal_idx,
            index_types=(HOST_FILTER_INDEX_TYPE_RYPE,),
        )
        for label in ("kept", "doomed")
    ]
    profile_idx = await seed_host_filter_profile(
        postgres_pool,
        host_term_idx=await seed_unclaimed_host_term(postgres_pool),
        platform=Platform.ILLUMINA,
        rype_reference_idx=kept,
        created_by_idx=principal_idx,
    )
    repoint = None

    async def _repoint_while_removing(*, reference_idx, signing_key, data_plane_url):
        nonlocal repoint
        repoint = asyncio.create_task(
            client.patch(
                URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=profile_idx),
                json={"rype_reference_idx": doomed, "reason": "lands during the delete"},
            )
        )
        await asyncio.wait_for(until_any_blocked(postgres_pool, repoint), 10)
        return {"reference_idx": reference_idx}

    monkeypatch.setattr(
        "qiita_control_plane.routes.reference.delete_reference_data", _repoint_while_removing
    )
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=doomed))
        assert resp.status_code == 200, resp.text
        refused = await repoint
        assert refused.status_code == 422, refused.text
        assert (
            await postgres_pool.fetchval(
                "SELECT rype_reference_idx FROM qiita.host_filter_profile WHERE idx = $1",
                profile_idx,
            )
            == kept
        )
    finally:
        await cancel_unfinished(repoint)
        await delete_host_filter_profile(postgres_pool, profile_idx)
        await delete_derived_reference_graph(postgres_pool, [kept, doomed])


async def _mint_run_naming(pool, ref_idx):
    """An amplicon run whose settings name `ref_idx` as its SortMeRNA reference."""
    from qiita_control_plane.repositories.processing import mint_processing

    version = f"v-{uuid.uuid4()}"
    params = {"workflow": "amplicon", "version": version, "sortmerna_reference_idx": ref_idx}
    async with pool.acquire() as conn:
        return await mint_processing(conn, workflow="amplicon", version=version, params=params)


async def test_delete_reference_blocked_by_a_run_naming_it_even_with_force(client, postgres_pool):
    """A run's settings name its reference only as JSON, with no foreign key, so the
    gate reads them: deleted, the reference would leave the run naming nothing and a
    re-run of the same settings refused. A run naming another reference does not block."""
    ref_idx = await _create_ref(client, f"del-run-{uuid.uuid4()}")
    unrelated = await _create_ref(client, f"del-run-unrelated-{uuid.uuid4()}")
    run = await _mint_run_naming(postgres_pool, ref_idx)
    try:
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert resp.status_code == 409, resp.text
        assert "1 processing run(s) and 0 read mask(s)" in resp.json()["detail"]
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=unrelated))
        assert resp.status_code == 200, resp.text
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


_MASK_BLOCK = "0 processing run(s) and 1 read mask(s) name it"
_SYNDNA_BLOCK = "1 read mask(s) name it as their SynDNA reference"


@pytest.mark.parametrize(
    ("names_reference", "block"),
    [
        (lambda idx: {"host_rype_reference_idx": idx}, _MASK_BLOCK),
        (lambda idx: {"host_minimap2_reference_idx": idx}, _MASK_BLOCK),
        (lambda idx: {"resolved_syndna": {"reference_idx": idx}}, _SYNDNA_BLOCK),
    ],
    ids=["host-rype", "host-minimap2", "syndna"],
)
async def test_delete_reference_blocked_by_a_read_mask_naming_it(
    client, postgres_pool, human_admin_session, names_reference, block
):
    """A read mask naming the reference blocks its delete, even with force; one naming
    another reference does not."""
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition

    ref_idx = await _create_ref(client, f"del-mask-{uuid.uuid4()}")
    unrelated = await _create_ref(client, f"del-mask-unrelated-{uuid.uuid4()}")
    version = f"v-{uuid.uuid4()}"
    async with postgres_pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="ref-delete-test",
            filter_version=version,
            params={"filter_version": version, **names_reference(ref_idx)},
            principal_idx=human_admin_session["principal_idx"],
        )
    try:
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert block in detail
        assert (_MASK_BLOCK in detail, _SYNDNA_BLOCK in detail) == (
            block == _MASK_BLOCK,
            block == _SYNDNA_BLOCK,
        )
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=unrelated))
        assert resp.status_code == 200, resp.text
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask["mask_idx"]
        )


_NAMES_REFERENCE_AS = pytest.mark.parametrize(
    ("names_reference", "block"),
    [
        (lambda value: {"resolved_syndna": {"reference_idx": value}}, _SYNDNA_BLOCK),
        (lambda value: {"host_rype_reference_idx": value}, _MASK_BLOCK),
    ],
    ids=["syndna", "host-rype"],
)


async def _delete_with_mask_storing(client, postgres_pool, human_admin_session, params_for):
    """Mint a mask whose settings `params_for(ref_idx)` builds, DELETE the reference, and
    return the response."""
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition

    ref_idx = await _create_ref(client, f"del-stored-ref-{uuid.uuid4()}")
    version = f"v-{uuid.uuid4()}"
    async with postgres_pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="ref-delete-test",
            filter_version=version,
            params={"filter_version": version, **params_for(ref_idx)},
            principal_idx=human_admin_session["principal_idx"],
        )
    try:
        return await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask["mask_idx"]
        )


# Values that do not read as the reference_idx: skipped, or another number.
_NOT_THE_REFERENCE = pytest.mark.parametrize(
    "spell",
    [
        lambda idx: "abc",
        lambda idx: f"\u2003{idx}",
        lambda idx: "\u0661\u0667",
        lambda idx: f"{idx}.5",
        lambda idx: "9" * 140000,
    ],
    ids=["word", "non-ascii-space", "non-ascii-digits", "other-number", "overflow"],
)
# Spellings of the reference_idx the gate counts.
_SPELLED_AS_THE_REFERENCE = pytest.mark.parametrize(
    "spell",
    [
        str,
        lambda idx: f"0{idx}",
        lambda idx: f"{'0' * 30}{idx}",
        lambda idx: f" {idx}",
        lambda idx: f"+{idx}",
        lambda idx: f"{idx} ",
        hex,
        oct,
        bin,
        lambda idx: f"0_{idx}",
        lambda idx: f"{idx}e0",
        float,
    ],
    ids=[
        "string",
        "leading-zero",
        "many-leading-zeros",
        "leading-space",
        "plus",
        "trailing-space",
        "hex",
        "octal",
        "binary",
        "underscore",
        "exponent",
        "float",
    ],
)


@_NOT_THE_REFERENCE
@_NAMES_REFERENCE_AS
async def test_a_value_that_is_not_the_reference_as_a_number_does_not_block_a_delete(
    client, postgres_pool, human_admin_session, names_reference, block, spell
):
    """A value that does not read as a number is skipped rather than a cast error, and a
    number that is not the reference_idx does not match; neither blocks the delete."""
    resp = await _delete_with_mask_storing(
        client, postgres_pool, human_admin_session, lambda idx: names_reference(spell(idx))
    )
    assert resp.status_code == 200, resp.text


@_SPELLED_AS_THE_REFERENCE
@_NAMES_REFERENCE_AS
async def test_a_reference_stored_as_another_spelling_still_blocks_a_delete(
    client, postgres_pool, human_admin_session, names_reference, block, spell
):
    """The gate counts a reference_idx stored in any spelling the readers' `::bigint`
    accepts, or as any other number equal to it."""
    resp = await _delete_with_mask_storing(
        client, postgres_pool, human_admin_session, lambda idx: names_reference(spell(idx))
    )
    assert resp.status_code == 409, resp.text
    assert block in resp.json()["detail"]


async def _mint_sylph_run(pool, stored):
    """A sylph profile run whose settings store `stored` as its reference."""
    from qiita_control_plane.repositories.processing import mint_processing

    version = f"v-{uuid.uuid4()}"
    params = {"workflow": "sylph-profile", "version": version, SYLPH_REFERENCE_IDX_BINDING: stored}
    async with pool.acquire() as conn:
        return await mint_processing(conn, workflow="sylph-profile", version=version, params=params)


@_SPELLED_AS_THE_REFERENCE
async def test_a_sylph_reference_stored_as_another_spelling_still_blocks_a_delete(
    client, postgres_pool, spell
):
    ref_idx = await _create_ref(client, f"del-sylph-spelled-{uuid.uuid4()}")
    run = await _mint_sylph_run(postgres_pool, spell(ref_idx))
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 409, resp.text
        assert "1 sylph profile run(s)" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


@_NOT_THE_REFERENCE
async def test_a_sylph_value_that_is_not_the_reference_does_not_block_a_delete(
    client, postgres_pool, spell
):
    ref_idx = await _create_ref(client, f"del-sylph-other-{uuid.uuid4()}")
    run = await _mint_sylph_run(postgres_pool, spell(ref_idx))
    try:
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 200, resp.text
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


async def _set_status(client, url, status, reason=None):
    body = (
        {"status": status.value} if reason is None else {"status": status.value, "reason": reason}
    )
    return await client.patch(url, json=body)


async def test_a_deprecated_run_does_not_block_and_cannot_return_to_active(client, postgres_pool):
    """The run's one ticket has finished, so it does not hold the reference either; the
    ticket is scoped to another reference, as an amplicon ticket names none."""
    ref_idx = await _create_ref(client, f"del-deprecated-run-{uuid.uuid4()}")
    carrier = await _create_ref(client, f"del-deprecated-run-carrier-{uuid.uuid4()}")
    run = await _mint_run_naming(postgres_pool, ref_idx)
    wt_idx, _, _ = await _seed_work_ticket(postgres_pool, carrier, WorkTicketState.COMPLETED)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET processing_idx = $2 WHERE work_ticket_idx = $1",
        wt_idx,
        run["processing_idx"],
    )
    status_url = URL_PROCESSING_STATUS.format(processing_idx=run["processing_idx"])
    try:
        assert (
            await _set_status(client, status_url, ProcessingStatus.DEPRECATED, "test")
        ).status_code == 200
        resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
        assert resp.status_code == 200, resp.text

        resp = await _set_status(client, status_url, ProcessingStatus.ACTIVE)
        assert resp.status_code == 409, resp.text
        assert f"references [{ref_idx}], which do not exist" in resp.json()["detail"]
        assert (
            await postgres_pool.fetchval(
                "SELECT status FROM qiita.processing WHERE processing_idx = $1",
                run["processing_idx"],
            )
            == ProcessingStatus.DEPRECATED
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


async def test_a_deprecated_run_with_an_unfinished_ticket_blocks(client, postgres_pool):
    """The ticket is scoped to another reference, as an amplicon ticket names none."""
    ref_idx = await _create_ref(client, f"del-deprecated-running-{uuid.uuid4()}")
    carrier = await _create_ref(client, f"del-deprecated-carrier-{uuid.uuid4()}")
    run = await _mint_run_naming(postgres_pool, ref_idx)
    wt_idx, _, _ = await _seed_work_ticket(postgres_pool, carrier, WorkTicketState.PROCESSING)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET processing_idx = $2 WHERE work_ticket_idx = $1",
        wt_idx,
        run["processing_idx"],
    )
    status_url = URL_PROCESSING_STATUS.format(processing_idx=run["processing_idx"])
    try:
        assert (
            await _set_status(client, status_url, ProcessingStatus.DEPRECATED, "test")
        ).status_code == 200
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert resp.status_code == 409, resp.text
        assert "1 processing run(s) and 0 read mask(s)" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


async def test_a_deprecated_sylph_run_still_blocks(client, postgres_pool):
    """Unlike another run, deprecating a sylph run does not lift its block: its lake rows
    are keyed on the reference's genomes."""
    ref_idx = await _create_ref(client, f"del-sylph-deprecated-{uuid.uuid4()}")
    run = await _mint_sylph_run(postgres_pool, ref_idx)
    status_url = URL_PROCESSING_STATUS.format(processing_idx=run["processing_idx"])
    try:
        assert (
            await _set_status(client, status_url, ProcessingStatus.DEPRECATED, "test")
        ).status_code == 200
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        assert resp.status_code == 409, resp.text
        assert "1 sylph profile run(s)" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


async def test_a_return_to_active_waits_for_a_delete_and_is_refused(client, postgres_pool):
    """The status route holds the references a run names, so a return to active during a
    delete waits for it and then finds the reference gone."""
    ref_idx = await _create_ref(client, f"del-racing-reactivate-{uuid.uuid4()}")
    run = await _mint_run_naming(postgres_pool, ref_idx)
    status_url = URL_PROCESSING_STATUS.format(processing_idx=run["processing_idx"])
    patch = None
    try:
        resp = await _set_status(client, status_url, ProcessingStatus.DEPRECATED, "test")
        assert resp.status_code == 200, resp.text
        async with postgres_pool.acquire() as deleter:
            pending = deleter.transaction()
            await pending.start()
            try:
                await assert_reference_deletable(deleter, ref_idx, force=False, hold=True)
                await deleter.execute(
                    "DELETE FROM qiita.reference WHERE reference_idx = $1", ref_idx
                )
                patch = asyncio.create_task(
                    _set_status(client, status_url, ProcessingStatus.ACTIVE)
                )
                await asyncio.wait_for(until_blocked_by(postgres_pool, deleter, patch), 10)
                assert not patch.done(), "the return to active must wait for the delete"
            except BaseException:
                await cancel_unfinished(patch)
                await pending.rollback()
                raise
            await pending.commit()
        resp = await patch
        assert resp.status_code == 409, resp.text
        assert f"references [{ref_idx}], which do not exist" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = $1", run["processing_idx"]
        )


@pytest.mark.parametrize(
    ("names_reference", "deletable"),
    [
        (lambda idx: {"host_rype_reference_idx": idx}, True),
        (lambda idx: {"resolved_syndna": {"reference_idx": idx}}, False),
    ],
    ids=["host-rype", "syndna"],
)
async def test_a_deprecated_read_mask_blocks_only_by_its_syndna_reference(
    client, postgres_pool, human_admin_session, names_reference, deletable
):
    """The syndna export reads a deprecated mask's SynDNA reference, so that one keeps
    blocking. A mask whose reference is gone cannot return to active."""
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition

    ref_idx = await _create_ref(client, f"del-deprecated-mask-{uuid.uuid4()}")
    version = f"v-{uuid.uuid4()}"
    async with postgres_pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="ref-delete-test",
            filter_version=version,
            params={"filter_version": version, **names_reference(ref_idx)},
            principal_idx=human_admin_session["principal_idx"],
        )
    status_url = URL_MASK_DEFINITION_STATUS.format(mask_idx=mask["mask_idx"])
    try:
        assert (
            await _set_status(client, status_url, MaskDefinitionStatus.DEPRECATED, "test")
        ).status_code == 200
        resp = await client.delete(
            URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx), params={"force": "true"}
        )
        if not deletable:
            assert resp.status_code == 409, resp.text
            detail = resp.json()["detail"]
            assert (_SYNDNA_BLOCK in detail, "stops blocking once" in detail) == (True, False)
            return
        assert resp.status_code == 200, resp.text
        resp = await _set_status(client, status_url, MaskDefinitionStatus.ACTIVE)
        assert resp.status_code == 409, resp.text
        assert f"references [{ref_idx}], which do not exist" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask["mask_idx"]
        )


async def test_delete_reference_waits_for_a_run_being_minted_and_refuses(client, postgres_pool):
    """A run not yet committed when the delete starts is invisible to the count; the
    mint's hold makes the delete wait for it and then refuse. A mint that starts after
    the delete finds the reference gone."""
    from qiita_control_plane.actions.reference import (
        NamedReferenceMissing,
        hold_named_references,
    )
    from qiita_control_plane.repositories.processing import mint_processing

    ref_idx = await _create_ref(client, f"del-racing-run-{uuid.uuid4()}")
    version = f"v-{uuid.uuid4()}"
    params = {"workflow": "amplicon", "version": version, "sortmerna_reference_idx": ref_idx}
    delete = None
    try:
        async with postgres_pool.acquire() as writer:
            pending = writer.transaction()
            await pending.start()
            try:
                await hold_named_references(writer, params)
                await mint_processing(writer, workflow="amplicon", version=version, params=params)
                delete = asyncio.create_task(
                    client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
                )
                await asyncio.wait_for(until_blocked_by(postgres_pool, writer, delete), 10)
                assert not delete.done(), "the delete must wait for the run being minted"
            except BaseException:
                await cancel_unfinished(delete)
                await pending.rollback()
                raise
            await pending.commit()
        resp = await delete
        assert resp.status_code == 409, resp.text
        assert "1 processing run(s)" in resp.json()["detail"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE params->>'version' = $1", version
        )

    resp = await client.delete(URL_REFERENCE_BY_IDX.format(reference_idx=ref_idx))
    assert resp.status_code == 200, resp.text
    async with postgres_pool.acquire() as conn, conn.transaction():
        with pytest.raises(NamedReferenceMissing):
            await hold_named_references(conn, params)


async def test_minting_a_run_refuses_a_reference_that_does_not_exist(postgres_pool):
    """The run mint holds the references that its params name, so one deleted since the
    ticket named it is bad input, not a run naming nothing."""
    from qiita_common.backend_failure import BackendFailure, FailureKind
    from qiita_common.models import WorkTicketFailureStage

    from qiita_control_plane.runner._processing import _mint_processing_row

    missing = await postgres_pool.fetchval(
        "SELECT coalesce(max(reference_idx), 0) + 1000 FROM qiita.reference"
    )
    version = f"v-{uuid.uuid4()}"
    params = {"workflow": "amplicon", "version": version, "sortmerna_reference_idx": missing}
    with pytest.raises(
        BackendFailure, match=rf"references \[{missing}\], which do not exist"
    ) as ei:
        await _mint_processing_row(
            postgres_pool, workflow="amplicon", version=version, params=params
        )
    assert ei.value.kind is FailureKind.BAD_INPUT
    assert ei.value.stage is WorkTicketFailureStage.SUBMISSION
    assert not await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.processing WHERE params->>'version' = $1", version
    )


def _settings_url(kind: DefinitionKind, idx: int) -> str:
    return URL_ADMIN_DEFINITION_SETTINGS.format(definition_kind=kind.value, definition_idx=idx)


async def test_a_settings_edit_waits_for_a_delete_and_is_refused(client, postgres_pool):
    """The edit holds the references the new settings name, so one made during a delete
    waits for it and then finds the reference gone. It waits before taking the group
    lock, so a deprecation meanwhile is not held up behind it."""
    kept = await _create_ref(client, f"del-racing-edit-kept-{uuid.uuid4()}")
    doomed = await _create_ref(client, f"del-racing-edit-doomed-{uuid.uuid4()}")
    run = await _mint_run_naming(postgres_pool, kept)
    bystander = await _mint_run_naming(postgres_pool, kept)
    url = _settings_url(DefinitionKind.PROCESSING, run["processing_idx"])
    params = {**json.loads(run["params"]), "sortmerna_reference_idx": doomed}
    patch = None
    try:
        async with postgres_pool.acquire() as deleter:
            pending = deleter.transaction()
            await pending.start()
            try:
                await assert_reference_deletable(deleter, doomed, force=False, hold=True)
                await deleter.execute(
                    "DELETE FROM qiita.reference WHERE reference_idx = $1", doomed
                )
                patch = asyncio.create_task(
                    client.patch(url, json={"params": params, "reason": "test"})
                )
                await asyncio.wait_for(until_blocked_by(postgres_pool, deleter, patch), 10)
                assert not patch.done(), "the edit must wait for the delete"
                deprecated = await asyncio.wait_for(
                    _set_status(
                        client,
                        URL_PROCESSING_STATUS.format(processing_idx=bystander["processing_idx"]),
                        ProcessingStatus.DEPRECATED,
                        "test",
                    ),
                    10,
                )
                assert deprecated.status_code == 200, deprecated.text
            except BaseException:
                await cancel_unfinished(patch)
                await pending.rollback()
                raise
            await pending.commit()
        resp = await patch
        assert resp.status_code == 409, resp.text
        assert resp.json()["detail"]["reason"] == DefinitionSettingsRefusal.REFERENCE_MISSING
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])",
            [run["processing_idx"], bystander["processing_idx"]],
        )

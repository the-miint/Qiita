"""One cohort, built both ways: `qiita feature-table build` on the client and the
`estimate-feature-table` workflow through the runner must produce the same table.

The build is COMBINED — a reference arm and a de novo arm — so both drivers have to
agree on the de novo arm's CheckM gate as well as on the analytic. The client streams
each run's genome map and `bin_quality` rows from the live data plane, on the tickets
`POST /assembly/{prep_sample_idx}/{processing_idx}/genome-map/doget` signs; the runner
stages them in `_stage_denovo_genome_quality` through `fetch_denovo_genome_quality`.
Both match scores to genomes with `qiita_common.analytic`'s genome-quality SQL, and both stage
the map through `analytic.denovo_map_statements`.

The two tables are named differently: the server's by `(prep_sample_idx, genome_idx)`,
the client's by public handles. The server's rows are translated through the rows the
client's relabel published — the bundle's identifier map for samples and
`qiita.exported_feature` for genomes — and the two row sets compared.

The cohort, two prep_samples on one pool, one assembly run, both default bounds
(completeness >= 50, contamination <= 10):

  * reference genome RA (10 kb) is covered 5% in each sample: present in both.
  * reference genome RB (1 kb) carries one read per sample, and each of those reads
    is also placed by the de novo arm, on a genome the gate excludes. Gated, the read
    keeps its reference placement (`denovo_map_statements` says why) and RB is present
    in both samples; ungated, both reads move to the excluded genomes and RB is gone.
  * sample 0 assembled PASS_0 (MAG, 95 / 1) and LOW_COMPLETENESS (LCG, 40 / 1).
  * sample 1 assembled PASS_1 (MAG, 90 / 5) and HIGH_CONTAMINATION (MAG, 90 / 20).

Requires the built data-plane debug binary and real miint, like every other test here.
"""

import json
import uuid
from contextlib import asynccontextmanager

import duckdb
import pytest
from qiita_common.analytic import DEFAULT_MAX_CONTAMINATION, DEFAULT_MIN_COMPLETENESS
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.assembly_constants import KIND_LCG, KIND_MAG
from qiita_common.models import ScopeTargetKind, WorkTicketState
from qiita_common.models.reference import Tier
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.repositories.alignment_definition import mint_alignment_definition
from qiita_control_plane.repositories.block import (
    create_alignment_sample_pending,
    finalize_alignment_sample,
)
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_to_study_link,
    seed_sequenced_sample_subtype,
    seed_study_access,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

from _runner_helpers import LocalComputeBackendClient
from conftest import ducklake_connect, sync_feature_genome_mirror
from test_estimate_feature_table import (
    _fake_lengths_stream,
    synced_estimate_feature_table_action,  # noqa: F401  (a fixture, used by name)
)
from test_feature_table_build_e2e import _masked

_THRESHOLD = 0.01

# Reference contigs, one per genome: name -> length in bp.
_REFERENCE = {"RA": 10_000, "RB": 1_000}

# Assembled subjects: name -> (sample index, kind, bin_id, contig length,
# (completeness, contamination)).
_ASSEMBLED = {
    "PASS_0": (0, KIND_MAG, "bin.1", 1_000, (95.0, 1.0)),
    "LOW_COMPLETENESS": (0, KIND_LCG, "u7ctg", 1_000, (40.0, 1.0)),
    "PASS_1": (1, KIND_MAG, "bin.1", 1_000, (90.0, 5.0)),
    "HIGH_CONTAMINATION": (1, KIND_MAG, "bin.2", 1_000, (90.0, 20.0)),
}
_PASSING = {"PASS_0", "PASS_1"}
_FAILING = {"LOW_COMPLETENESS", "HIGH_CONTAMINATION"}


def test_the_seeded_scores_straddle_the_default_gate():
    """The scenario is about the default bounds: each genome named passing clears both,
    and each named failing misses one of them (completeness for one, contamination for
    the other)."""
    for name, (*_, (completeness, contamination)) in _ASSEMBLED.items():
        passes = (
            completeness >= DEFAULT_MIN_COMPLETENESS and contamination <= DEFAULT_MAX_CONTAMINATION
        )
        assert passes == (name in _PASSING), name


@pytest.fixture
async def combined_cohort(postgres_pool, human_admin_session, regular_user_session, data_plane):
    """Seed both arms across both stores, in one study the calling user holds
    `Tier.VIEWER` on.

    Postgres: the reference's feature->genome map, the mask, both alignment definitions
    and their `completed` gates, the assembly run with its `completed` gates, and its
    memberships with their minted qiita genomes. DuckLake: the reference lengths, the
    assembled-contig lengths and memberships the run-scoped stream resolves through,
    `bin_quality`, and both alignments' rows.
    """
    db = postgres_pool
    owner = human_admin_session["principal_idx"]
    reader = regular_user_session["principal_idx"]
    tag = uuid.uuid4().hex[:8]

    study_idx = await db.fetchval(
        "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
        " VALUES ($1, $2, $1) RETURNING idx",
        owner,
        f"ft-parity-{tag}",
    )
    await seed_study_access(
        db,
        study_idx=study_idx,
        principal_idx=reader,
        access_tier=Tier.VIEWER,
        granted_by_idx=owner,
    )
    reference_idx = await db.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, is_host, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', false, 'active', $2) RETURNING reference_idx",
        f"ft-parity-{tag}",
        owner,
    )
    features: dict[str, int] = {}
    genomes: dict[str, int] = {}
    for name in _REFERENCE:
        genomes[name] = await db.fetchval(
            "INSERT INTO qiita.genome (source, source_id) VALUES ('refseq', $1)"
            " RETURNING genome_idx",
            f"GCF_{tag}_{name}",
        )
        features[name] = await db.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        await db.execute(
            "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
            features[name],
            genomes[name],
        )
        await db.execute(
            "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
            reference_idx,
            features[name],
        )

    samples: list[tuple[int, int]] = []
    run_idx = pool_idx = None
    for i in range(2):
        biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
            db, owner_idx=owner
        )
        run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
            db,
            prep_sample_idx=prep_sample_idx,
            owner_idx=owner,
            sequenced_pool_item_id=f"ft-parity-{tag}-{i}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
        samples.append((biosample_idx, prep_sample_idx))
        await seed_biosample_to_study_link(
            db, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner
        )
        await seed_prep_sample_to_study_link(
            db, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=owner
        )
    prep_sample_idxs = [ps for _, ps in samples]
    mask_idx = await _masked(db, owner=owner, tag=tag, prep_sample_idxs=prep_sample_idxs)

    # The assembly run, at the mask both alignments are aligned at.
    async with db.acquire() as conn:
        version = f"v-{tag}"
        processing_idx = (
            await mint_processing(
                conn,
                workflow="long-read-assembly",
                version=version,
                params={
                    "workflow": "long-read-assembly",
                    "version": version,
                    "mask_idx": mask_idx,
                },
            )
        )["processing_idx"]
    await db.executemany(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        [(processing_idx, ps) for ps in prep_sample_idxs],
    )
    for name, (sample, kind, bin_id, _, _) in _ASSEMBLED.items():
        genomes[name] = await db.fetchval(
            "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
            " VALUES ('qiita', $1, $2) RETURNING genome_idx",
            f"qiita-{tag}-{name}",
            prep_sample_idxs[sample],
        )
        features[name] = await db.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        await db.execute(
            "INSERT INTO qiita.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
            " VALUES ($1, $2, $3, $4, $5, $6)",
            prep_sample_idxs[sample],
            processing_idx,
            kind,
            bin_id,
            features[name],
            genomes[name],
        )

    alignments: dict[str, int] = {}
    for arm, params in (
        (
            "reference",
            {
                "reference_idx": reference_idx,
                "aligner": "minimap2",
                "mask_idx": mask_idx,
                "shard_ids": [0],
            },
        ),
        (
            "denovo",
            {
                "subject": "assembly",
                "aligner": "minimap2",
                "mask_idx": mask_idx,
                "processing_idx": processing_idx,
            },
        ),
    ):
        async with db.acquire() as conn:
            alignments[arm] = (
                await mint_alignment_definition(conn, params=params, principal_idx=owner)
            )["alignment_idx"]
        async with db.acquire() as conn, conn.transaction():
            await create_alignment_sample_pending(
                conn, alignment_idx=alignments[arm], prep_sample_idxs=prep_sample_idxs
            )
            for prep_sample_idx in prep_sample_idxs:
                await finalize_alignment_sample(
                    conn, alignment_idx=alignments[arm], prep_sample_idx=prep_sample_idx
                )

    ps0, ps1 = prep_sample_idxs
    f = features
    lake = ducklake_connect(data_plane["data_path"])
    try:
        lake.execute(
            "INSERT INTO qiita_lake.reference_sequences"
            " (feature_idx, sequence_hash, sequence_length_bp) VALUES "
            + ", ".join(f"({f[n]}, gen_random_uuid(), {bp})" for n, bp in _REFERENCE.items())
        )
        lake.execute(
            "INSERT INTO qiita_lake.reference_membership VALUES "
            + ", ".join(f"({reference_idx}, {f[n]})" for n in _REFERENCE)
        )
        lake.execute(
            "INSERT INTO qiita_lake.assembled_sequence VALUES "
            + ", ".join(
                f"({f[n]}, gen_random_uuid(), {bp})" for n, (_, _, _, bp, _) in _ASSEMBLED.items()
            )
        )
        lake.execute(
            "INSERT INTO qiita_lake.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx) VALUES "
            + ", ".join(
                f"({prep_sample_idxs[s]}, {processing_idx}, '{kind}', '{bin_id}', {f[n]},"
                f" {genomes[n]})"
                for n, (s, kind, bin_id, _, _) in _ASSEMBLED.items()
            )
        )
        lake.execute(
            "INSERT INTO qiita_lake.bin_quality"
            " (prep_sample_idx, processing_idx, kind, bin_id, completeness, contamination,"
            " genome_idx) VALUES "
            + ", ".join(
                f"({prep_sample_idxs[s]}, {processing_idx}, '{kind}', '{bin_id}', {c}, {x},"
                f" {genomes[n]})"
                for n, (s, kind, bin_id, _, (c, x)) in _ASSEMBLED.items()
            )
        )
        # (alignment_idx, prep_sample_idx, sequence_idx, feature_idx, flags, position,
        #  stop_position).
        ref, dn = alignments["reference"], alignments["denovo"]
        lake.execute(
            "INSERT INTO qiita_lake.alignment"
            " (alignment_idx, prep_sample_idx, sequence_idx, feature_idx, flags,"
            " position, stop_position) VALUES"
            # Reference arm. RA: 500 bp in each sample. RB: reads 2 and 12, each also
            # placed by the de novo arm on a genome the gate excludes.
            f" ({ref}, {ps0}, 1, {f['RA']}, 0, 0, 500),"
            f" ({ref}, {ps1}, 11, {f['RA']}, 0, 500, 1000),"
            f" ({ref}, {ps0}, 2, {f['RB']}, 0, 0, 500),"
            f" ({ref}, {ps1}, 12, {f['RB']}, 0, 400, 900),"
            # De novo arm.
            f" ({dn}, {ps0}, 3, {f['PASS_0']}, 0, 0, 500),"
            f" ({dn}, {ps0}, 2, {f['LOW_COMPLETENESS']}, 0, 0, 500),"
            f" ({dn}, {ps0}, 4, {f['LOW_COMPLETENESS']}, 0, 200, 700),"
            f" ({dn}, {ps1}, 13, {f['PASS_1']}, 0, 0, 500),"
            f" ({dn}, {ps1}, 12, {f['HIGH_CONTAMINATION']}, 0, 0, 400),"
            f" ({dn}, {ps1}, 14, {f['HIGH_CONTAMINATION']}, 0, 300, 800)"
        )
    finally:
        lake.close()

    # The reference genome map streams from the lake's feature_genome mirror.
    await sync_feature_genome_mirror(db, data_plane)

    yield {
        "owner": owner,
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "reference_idx": reference_idx,
        "alignments": alignments,
        "processing_idx": processing_idx,
        "prep_sample_idxs": prep_sample_idxs,
        "genomes": genomes,
    }

    # DuckLake rows stay: the catalog is reset by the next module's data_plane.
    await db.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx)
    # The sweep takes the qiita genomes, their memberships, gates and exported rows.
    await teardown_entity_graph(
        db,
        study_idxs=[study_idx],
        biosample_idxs=[bs for bs, _ in samples],
        prep_sample_idxs=prep_sample_idxs,
    )
    await db.execute(
        "DELETE FROM qiita.alignment_definition WHERE alignment_idx = ANY($1::bigint[])",
        list(alignments.values()),
    )
    await db.execute("DELETE FROM qiita.processing WHERE processing_idx = $1", processing_idx)
    await db.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)
    await db.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await db.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
    await db.execute(
        "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
    )
    reference_features = [features[n] for n in _REFERENCE]
    await db.execute(
        "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])",
        reference_features,
    )
    await db.execute(
        "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
        list(features.values()),
    )
    await db.execute(
        "DELETE FROM qiita.genome WHERE genome_idx = ANY($1::bigint[])",
        [genomes[n] for n in _REFERENCE],
    )
    await db.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


def _fake_alignment_stream(data_plane, *, alignments, prep_sample_idx):
    """Drop-in `open_alignment_stream` that signs the `alignment_visible` DoGet ticket
    for the arm the job asks for directly with the fixture DP secret, with the filter
    the CP's work-ticket mint signs (`routes/alignment.py`): the arm's alignment and the
    cohort. Every cohort sample here assembled, so the de novo arm's cohort is the whole
    cohort."""
    from qiita_compute_orchestrator.data_plane_client import open_doget_stream
    from qiita_control_plane.auth.tickets import sign_ticket

    @asynccontextmanager
    async def fake(conn, *, work_ticket_idx, columns, relation="alignment", denovo=False):
        ticket = sign_ticket(
            table="alignment_visible",
            filter={
                "alignment_idx": [alignments["denovo" if denovo else "reference"]],
                "prep_sample_idx": prep_sample_idx,
            },
            columns=list(columns),
            secret=data_plane["secret"],
        )
        url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"
        with open_doget_stream(
            conn, data_plane_url=url, ticket_bytes=ticket, relation=relation
        ) as rel:
            yield rel

    return fake


def _fake_assembled_stream(data_plane):
    """Drop-in `open_assembled_sequence_stream` that signs the run-scoped
    `assembled_sequence` DoGet ticket directly with the fixture DP secret, with the
    filter `routes/assembly.py` signs."""
    from qiita_common.assembly_constants import ASSEMBLED_SEQUENCE_TABLE
    from qiita_compute_orchestrator.data_plane_client import open_doget_stream
    from qiita_control_plane.auth.tickets import sign_ticket

    @asynccontextmanager
    async def fake(conn, *, prep_sample_idx, processing_idx, relation="assembled_lengths"):
        ticket = sign_ticket(
            table=ASSEMBLED_SEQUENCE_TABLE,
            filter={"prep_sample_idx": [prep_sample_idx], "processing_idx": [processing_idx]},
            secret=data_plane["secret"],
        )
        url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"
        with open_doget_stream(
            conn, data_plane_url=url, ticket_bytes=ticket, relation=relation
        ) as rel:
            yield rel

    return fake


@pytest.fixture
def cp_server_on_data_plane(data_plane, monkeypatch, request):
    """`cp_server`, started with `DATA_PLANE_URL` at the fixture data plane, for the
    routes that read the data plane themselves."""
    monkeypatch.setenv("DATA_PLANE_URL", f"grpc://{LOOPBACK_HOST}:{data_plane['port']}")
    return request.getfixturevalue("cp_server")


def _read_rows(path, columns: str) -> set[tuple]:
    with duckdb.connect(":memory:") as conn:
        return set(conn.execute(f"SELECT {columns} FROM read_parquet('{path}')").fetchall())


async def test_client_and_server_builds_agree_on_a_combined_table(
    cp_server_on_data_plane,
    data_plane,
    postgres_pool,
    regular_user_session,
    synced_estimate_feature_table_action,  # noqa: F811
    combined_cohort,
    tmp_path,
    monkeypatch,
    capsys,
):
    """The same cohort, alignments and default CheckM bounds through both drivers: the
    same `(sample, genome, value)` rows, with each passing genome present in both tables
    and each failing genome in neither."""
    from qiita_compute_orchestrator.jobs import estimate_feature_table
    from qiita_control_plane.cli import user as cli
    from qiita_control_plane.runner import run_workflow

    seed = combined_cohort
    genomes = seed["genomes"]
    ps0, ps1 = seed["prep_sample_idxs"]
    dp_url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"

    # --- Client: `qiita feature-table build`, as a VIEWER. ---
    monkeypatch.setenv(QIITA_TOKEN_ENV, regular_user_session["token"])
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    client_table = out_dir / "combined.parquet"
    status = cli.main(
        [
            "--base-url",
            cp_server_on_data_plane,
            "feature-table",
            "build",
            "--sequencing-run-idx",
            str(seed["run_idx"]),
            "--sequenced-pool-idx",
            str(seed["pool_idx"]),
            "--alignment-idx",
            str(seed["alignments"]["reference"]),
            "--denovo-alignment-idx",
            str(seed["alignments"]["denovo"]),
            "--coverage-threshold",
            str(_THRESHOLD),
            "--output",
            str(client_table),
            "--data-plane-url",
            dp_url,
        ]
    )
    assert status == 0, capsys.readouterr().err
    identifiers = json.loads((out_dir / "combined.exported-identifier.json").read_text())
    sample_handle = {e["prep_sample_idx"]: e["export_id"] for e in identifiers["identifiers"]}
    assert sorted(sample_handle) == [ps0, ps1]
    client_rows = _read_rows(client_table, "sample_id, feature_id, value")

    # --- Server: estimate-feature-table through the runner. ---
    monkeypatch.setattr(
        estimate_feature_table,
        "open_alignment_stream",
        _fake_alignment_stream(
            data_plane, alignments=seed["alignments"], prep_sample_idx=seed["prep_sample_idxs"]
        ),
    )
    monkeypatch.setattr(
        estimate_feature_table, "open_reference_sequences_stream", _fake_lengths_stream(data_plane)
    )
    monkeypatch.setattr(
        estimate_feature_table, "open_assembled_sequence_stream", _fake_assembled_stream(data_plane)
    )
    action_id, action_version = synced_estimate_feature_table_action
    work_ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, $3, $4, $5, $6::jsonb) RETURNING work_ticket_idx",
        action_id,
        action_version,
        seed["owner"],
        ScopeTargetKind.REFERENCE.value,
        seed["reference_idx"],
        json.dumps(
            {
                "alignment_idx": seed["alignments"]["reference"],
                "denovo_alignment_idx": seed["alignments"]["denovo"],
                "prep_sample_idx": seed["prep_sample_idxs"],
                "coverage_threshold": _THRESHOLD,
            }
        ),
    )
    workspace_root = tmp_path / "workspace"
    await run_workflow(
        work_ticket_idx,
        postgres_pool,
        LocalComputeBackendClient(),  # type: ignore[arg-type]  # protocol-shaped duck
        signing_key=data_plane["secret"],
        data_plane_url=dp_url,
        work_ticket_workspace_root=workspace_root,
        upload_staging_root=tmp_path / "upload-staging",
    )
    state, failure = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == WorkTicketState.COMPLETED, failure
    (server_table,) = workspace_root.rglob("ogu_table.parquet")
    server_rows = _read_rows(server_table, "prep_sample_idx, genome_idx, value")

    # --- Compare, through the handles the client's relabel published. ---
    feature_handle = dict(
        await postgres_pool.fetch(
            "SELECT genome_idx, export_feature_id FROM qiita.exported_feature"
            " WHERE NOT retired AND genome_idx = ANY($1::bigint[])",
            list(genomes.values()),
        )
    )
    by_handle = {
        handle: name for name, idx in genomes.items() if (handle := feature_handle.get(idx))
    }
    by_genome_idx = {idx: name for name, idx in genomes.items()}
    sample_name = {sample_handle[ps0]: 0, sample_handle[ps1]: 1}

    client_named = {(sample_name[s], by_handle[g], v) for s, g, v in client_rows}
    server_named = {({ps0: 0, ps1: 1}[s], by_genome_idx[g], v) for s, g, v in server_rows}
    assert client_named == server_named

    # Not vacuous: the expected table, in which RB keeps the reads the excluded
    # genomes would otherwise have taken, and neither excluded genome appears.
    assert server_named == {
        (0, "RA", 1.0),
        (1, "RA", 1.0),
        (0, "RB", 1.0),
        (1, "RB", 1.0),
        (0, "PASS_0", 1.0),
        (1, "PASS_1", 1.0),
    }
    for rows in (client_named, server_named):
        present = {genome for _, genome, _ in rows}
        assert _PASSING <= present
        assert not (_FAILING & present)

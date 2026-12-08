"""`qiita-admin backfill lake-genome`'s two halves against the live data plane: the
runs whose lake `assembly_membership` or `bin_quality` rows carry a NULL `genome_idx`
(`lake_genome_unfilled`), and the fill from the Postgres subjects the control plane
stages (`fill_lake_genome_idx`).

One run whose Postgres rows are stamped and whose lake rows are not (a two-contig MAG
and an LCG, with their CheckM rows), plus a lake row already stamped, and a Postgres
subject the lake no longer holds (Postgres keeps superseded rows, the lake replaces a
run's rows). Then a run with NULL lake rows and no Postgres row, which the plan
leaves out and the data plane refuses when asked for it anyway.
"""

import secrets
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.data_plane_errors import is_data_plane_status
from qiita_control_plane.actions.library import fill_lake_genome_idx_data
from qiita_control_plane.backfill.lake_genome import (
    LAKE_GENOME_STAGING_SUBDIR,
    apply_backfill,
    plan_backfill,
)
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import seed_biosample_with_sequenced_prep_sample
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

from conftest import ducklake_connect

# name -> (kind, bin_id, in the lake)
_SUBJECTS = {
    "mag_a": ("MAG", "bin.1", True),
    "mag_b": ("MAG", "bin.1", True),
    "lcg": ("LCG", "c1", True),
    "stamped": ("LCG", "c2", True),
    "superseded": ("MAG", "bin.9", False),
}
# The (kind, bin_id) of the subjects the lake holds, one `bin_quality` row each.
_LAKE_SCORED = sorted({(k, b) for k, b, in_lake in _SUBJECTS.values() if in_lake})


@pytest.fixture
async def seeded(postgres_pool, human_admin_session, data_plane):
    db = postgres_pool
    owner = human_admin_session["principal_idx"]
    tag = secrets.token_hex(4)
    biosample_idx, ps = await seed_biosample_with_sequenced_prep_sample(db, owner_idx=owner)
    async with db.acquire() as conn:
        version = f"v-{uuid.uuid4()}"
        run = (
            await mint_processing(
                conn,
                workflow="long-read-assembly",
                version=version,
                params={"workflow": "long-read-assembly", "version": version},
            )
        )["processing_idx"]
    features = {
        name: await db.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        for name in _SUBJECTS
    }
    genomes = {}
    for kind, bin_id, _ in _SUBJECTS.values():
        if (kind, bin_id) not in genomes:
            genomes[(kind, bin_id)] = await db.fetchval(
                "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
                " VALUES ('qiita', $1, $2) RETURNING genome_idx",
                f"{tag}-{kind}-{bin_id}",
                ps,
            )
    await db.executemany(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, $3, $4, $5, $6)",
        [
            (ps, run, kind, bin_id, features[name], genomes[(kind, bin_id)])
            for name, (kind, bin_id, _) in _SUBJECTS.items()
        ],
    )
    lake = ducklake_connect(data_plane["data_path"])
    try:
        lake.execute(
            "INSERT INTO qiita_lake.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx) VALUES "
            + ", ".join(
                f"({ps}, {run}, '{kind}', '{bin_id}', {features[name]},"
                f" {genomes[(kind, bin_id)] if name == 'stamped' else 'NULL'})"
                for name, (kind, bin_id, in_lake) in _SUBJECTS.items()
                if in_lake
            )
        )
        # One CheckM row per subject the lake holds, the stamped LCG's stamped.
        lake.execute(
            "INSERT INTO qiita_lake.bin_quality"
            " (prep_sample_idx, processing_idx, kind, bin_id, genome_idx) VALUES "
            + ", ".join(
                f"({ps}, {run}, '{kind}', '{bin_id}',"
                f" {genomes[(kind, bin_id)] if (kind, bin_id) == ('LCG', 'c2') else 'NULL'})"
                for kind, bin_id in _LAKE_SCORED
            )
        )
    finally:
        lake.close()

    yield {"ps": ps, "run": run, "features": features, "genomes": genomes}

    lake = ducklake_connect(data_plane["data_path"])
    try:
        lake.execute(f"DELETE FROM qiita_lake.bin_quality WHERE prep_sample_idx = {ps}")
    finally:
        lake.close()

    await teardown_entity_graph(
        db, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[ps]
    )
    await db.execute("DELETE FROM qiita.processing WHERE processing_idx = $1", run)
    await db.execute(
        "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
        list(features.values()),
    )


def _lake_genomes(data_plane, ps) -> dict[int, int | None]:
    lake = ducklake_connect(data_plane["data_path"])
    try:
        return dict(
            lake.execute(
                "SELECT feature_idx, genome_idx FROM qiita_lake.assembly_membership"
                f" WHERE prep_sample_idx = {ps}"
            ).fetchall()
        )
    finally:
        lake.close()


def _lake_scores(data_plane, ps) -> dict[str, int | None]:
    lake = ducklake_connect(data_plane["data_path"])
    try:
        return dict(
            lake.execute(
                "SELECT bin_id, genome_idx FROM qiita_lake.bin_quality"
                f" WHERE prep_sample_idx = {ps}"
            ).fetchall()
        )
    finally:
        lake.close()


async def test_the_backfill_fills_the_lakes_null_genome_idx_from_postgres(
    postgres_pool, data_plane, signing_key, seeded
):
    url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"
    ps, run, features, genomes = (seeded[k] for k in ("ps", "run", "features", "genomes"))
    staging = Path(data_plane["upload_staging_root"])

    keys = {"signing_key": signing_key, "data_plane_url": url}
    counts = {"prep_sample_idx": ps, "processing_idx": run}
    counts |= {"membership_rows": 3, "bin_quality_rows": 2}
    plan = await plan_backfill(postgres_pool, **keys)
    assert plan.runs == [counts | {"bin_quality_without_subject": 0}]
    assert plan.uncovered == []

    filled = await apply_backfill(postgres_pool, plan, staging_root=staging, **keys)
    assert filled == {"filled": [counts], "membership_rows": 3, "bin_quality_rows": 2}
    assert _lake_genomes(data_plane, ps) == {
        features[name]: genomes[(kind, bin_id)]
        for name, (kind, bin_id, in_lake) in _SUBJECTS.items()
        if in_lake
    }
    assert _lake_scores(data_plane, ps) == {
        bin_id: genomes[(kind, bin_id)] for kind, bin_id in _LAKE_SCORED
    }
    assert list((staging / LAKE_GENOME_STAGING_SUBDIR).iterdir()) == []

    assert (await plan_backfill(postgres_pool, **keys)).runs == []

    # A run with a NULL lake row and no Postgres row: the plan leaves it out,
    # and the data plane, asked to fill it anyway, refuses, names it and writes nothing.
    unstamped_run = run + 10**9
    lake = ducklake_connect(data_plane["data_path"])
    try:
        lake.execute(
            "INSERT INTO qiita_lake.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
            f" VALUES ({ps}, {unstamped_run}, 'LCG', 'c9', {features['lcg']}, NULL)"
        )
    finally:
        lake.close()
    try:
        plan = await plan_backfill(postgres_pool, **keys)
        assert plan.runs == [
            {
                "prep_sample_idx": ps,
                "processing_idx": unstamped_run,
                "membership_rows": 1,
                "bin_quality_rows": 0,
                "bin_quality_without_subject": 0,
            }
        ]
        assert [(u.prep_sample_idx, u.processing_idx) for u in plan.uncovered] == [
            (ps, unstamped_run)
        ]
        assert plan.uncovered[0].reason.startswith("absent from Postgres")
        assert plan.covered == []
        staging.joinpath(LAKE_GENOME_STAGING_SUBDIR).mkdir(parents=True, exist_ok=True)
        with pytest.raises(pa.ArrowInvalid, match="1 lake assembly_membership row") as refused:
            await fill_lake_genome_idx_data(
                postgres_pool,
                runs=[(ps, unstamped_run)],
                dest=staging / LAKE_GENOME_STAGING_SUBDIR / "refused.parquet",
                **keys,
            )
        assert f"({ps}, {unstamped_run})" in str(refused.value)
        # The data plane's own rendering of a refusal, which `data_plane_refusal` keys
        # on to tell it from an Arrow error the client raised.
        assert is_data_plane_status(refused.value), str(refused.value)
        assert (await plan_backfill(postgres_pool, **keys)).runs == plan.runs
    finally:
        (staging / LAKE_GENOME_STAGING_SUBDIR / "refused.parquet").unlink(missing_ok=True)
        lake = ducklake_connect(data_plane["data_path"])
        try:
            lake.execute(
                f"DELETE FROM qiita_lake.assembly_membership WHERE processing_idx = {unstamped_run}"
            )
        finally:
            lake.close()

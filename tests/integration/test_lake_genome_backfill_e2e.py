"""`qiita-admin backfill lake-genome`'s two halves against the live data plane: the
runs whose lake `assembly_membership` rows carry a NULL `genome_idx`
(`lake_genome_unfilled`), and the fill from the Postgres subjects the control plane
stages (`fill_lake_genome_idx`).

One run whose Postgres rows are stamped and whose lake rows are not (a two-contig MAG
and an LCG), plus a lake row already stamped, and a Postgres subject the lake no
longer holds (Postgres keeps superseded rows, the lake replaces a run's rows). Then a
run with NULL lake rows and no stamped Postgres row, which the fill refuses.
"""

import secrets
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.data_plane_errors import is_data_plane_status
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
    finally:
        lake.close()

    yield {"ps": ps, "run": run, "features": features, "genomes": genomes}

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


async def test_the_backfill_fills_the_lakes_null_genome_idx_from_postgres(
    postgres_pool, data_plane, signing_key, seeded
):
    url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"
    ps, run, features, genomes = (seeded[k] for k in ("ps", "run", "features", "genomes"))
    staging = Path(data_plane["upload_staging_root"])

    plan = await plan_backfill(signing_key=signing_key, data_plane_url=url)
    assert plan.runs == [{"prep_sample_idx": ps, "processing_idx": run, "rows": 3}]

    filled = await apply_backfill(
        postgres_pool, plan, staging_root=staging, signing_key=signing_key, data_plane_url=url
    )
    assert filled == {
        "filled": [{"prep_sample_idx": ps, "processing_idx": run, "rows": 3}],
        "rows": 3,
    }
    assert _lake_genomes(data_plane, ps) == {
        features[name]: genomes[(kind, bin_id)]
        for name, (kind, bin_id, in_lake) in _SUBJECTS.items()
        if in_lake
    }
    assert list((staging / LAKE_GENOME_STAGING_SUBDIR).iterdir()) == []

    assert (await plan_backfill(signing_key=signing_key, data_plane_url=url)).runs == []

    # A run with a NULL lake row and no stamped Postgres row: the fill refuses it and
    # writes nothing.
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
        plan = await plan_backfill(signing_key=signing_key, data_plane_url=url)
        assert plan.runs == [{"prep_sample_idx": ps, "processing_idx": unstamped_run, "rows": 1}]
        with pytest.raises(pa.ArrowInvalid, match="1 lake assembly_membership row") as refused:
            await apply_backfill(
                postgres_pool,
                plan,
                staging_root=staging,
                signing_key=signing_key,
                data_plane_url=url,
            )
        # The data plane's own rendering of a refusal, which `data_plane_refusal` keys
        # on to tell it from an Arrow error the client raised.
        assert is_data_plane_status(refused.value), str(refused.value)
        assert (await plan_backfill(signing_key=signing_key, data_plane_url=url)).runs == plan.runs
    finally:
        lake = ducklake_connect(data_plane["data_path"])
        try:
            lake.execute(
                f"DELETE FROM qiita_lake.assembly_membership WHERE processing_idx = {unstamped_run}"
            )
        finally:
            lake.close()

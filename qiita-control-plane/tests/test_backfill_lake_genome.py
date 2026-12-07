"""`backfill/lake_genome.py`'s plan against Postgres: which runs with NULL lake rows
Postgres can fill whole. The data plane's half is replaced; the lake side runs in
`tests/integration/test_lake_genome_backfill_e2e.py`."""

from secrets import token_hex

import pytest

from qiita_control_plane.backfill import lake_genome
from qiita_control_plane.backfill.lake_genome import plan_backfill
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

pytestmark = pytest.mark.db


async def test_a_run_with_an_unstamped_or_no_stamped_row_is_left_out(postgres_pool, monkeypatch):
    db_pool = postgres_pool
    tag = token_hex(4)
    owner = await seed_user_principal(db_pool, prefix="lake-genome-plan", suffix=token_hex(4))
    biosample_idx, ps = await seed_biosample_with_sequenced_prep_sample(db_pool, owner_idx=owner)
    async with db_pool.acquire() as conn:
        runs = [
            (
                await mint_processing(
                    conn,
                    workflow="long-read-assembly",
                    version=f"v-plan-{tag}-{i}",
                    params={"workflow": "long-read-assembly", "version": f"v-plan-{tag}-{i}"},
                )
            )["processing_idx"]
            for i in range(3)
        ]
    stamped, unstamped, absent = runs
    features = [
        await db_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        for _ in range(3)
    ]
    genome = await db_pool.fetchval(
        "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
        " VALUES ('qiita', $1, $2) RETURNING genome_idx",
        f"plan-test-{token_hex(4)}",
        ps,
    )
    await db_pool.executemany(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, $3, $4, $5, $6)",
        [
            (ps, stamped, "MAG", "bin.1", features[0], genome),
            (ps, unstamped, "MAG", "bin.1", features[1], genome),
            (ps, unstamped, "LCG", "c1", features[2], None),
        ],
    )
    lake_runs = [
        {"prep_sample_idx": ps, "processing_idx": r, "membership_rows": 1, "bin_quality_rows": 0}
        for r in runs
    ]

    async def _unfilled(*, signing_key, data_plane_url):
        return lake_runs

    monkeypatch.setattr(lake_genome, "lake_genome_unfilled_runs", _unfilled)
    try:
        plan = await plan_backfill(db_pool, signing_key=b"k" * 32, data_plane_url="grpc://x:1")
        assert plan.covered == [lake_runs[0]]
        assert [u.processing_idx for u in plan.uncovered] == sorted([unstamped, absent])
        reasons = {u.processing_idx: u.reason for u in plan.uncovered}
        assert reasons[unstamped].startswith("1 Postgres assembly_membership row(s) have no")
        assert "no assembly_membership row of this run with a genome_idx" in reasons[absent]
    finally:
        await db_pool.execute(
            "DELETE FROM qiita.assembly_membership WHERE processing_idx = ANY($1::bigint[])", runs
        )
        await db_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome)
        await teardown_entity_graph(
            db_pool, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[ps]
        )
        await db_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", runs
        )
        await db_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", features
        )

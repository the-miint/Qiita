"""`backfill/lake_genome.py`'s plan against Postgres: which runs with NULL lake rows
Postgres can fill whole. The data plane's listing is replaced here; the integration
tier runs it against the live data plane."""

from secrets import token_hex

import pytest
from qiita_common.models.ena import EnaStatus

from qiita_control_plane.backfill import lake_genome
from qiita_control_plane.backfill.lake_genome import plan_backfill
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

pytestmark = pytest.mark.db


async def test_a_run_postgres_cannot_fill_whole_is_left_out(postgres_pool, monkeypatch):
    """Left out, each with its reason: a run with an unstamped Postgres row, one whose
    unstamped row's sequenced_sample is ENA-flagged, one Postgres holds no row of, and
    one whose lake bin_quality holds a NULL score matching no membership subject; a run
    whose rows Postgres stamped is planned."""
    db_pool = postgres_pool
    tag = token_hex(4)
    owner = await seed_user_principal(db_pool, prefix="lake-genome-plan", suffix=token_hex(4))
    biosample_idx, ps = await seed_biosample_with_sequenced_prep_sample(db_pool, owner_idx=owner)
    flagged_biosample_idx, flagged_ps = await seed_biosample_with_sequenced_prep_sample(
        db_pool, owner_idx=owner
    )
    seq_run_idx, seq_pool_idx, _ = await seed_sequenced_sample_subtype(
        db_pool,
        prep_sample_idx=flagged_ps,
        owner_idx=owner,
        sequenced_pool_item_id=f"item-{token_hex(4)}",
    )
    await db_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = $2 WHERE prep_sample_idx = $1",
        flagged_ps,
        EnaStatus.SUPPRESSED,
    )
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
            for i in range(5)
        ]
    stamped, unstamped, absent, orphan_scores, flagged = runs
    features = [
        await db_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        for _ in range(5)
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
            (ps, orphan_scores, "MAG", "bin.1", features[3], genome),
            (flagged_ps, flagged, "LCG", "c1", features[4], None),
        ],
    )
    lake_runs = [
        {
            "prep_sample_idx": flagged_ps if r == flagged else ps,
            "processing_idx": r,
            "membership_rows": 1,
            "bin_quality_rows": 1 if r == orphan_scores else 0,
            "bin_quality_without_subject": 1 if r == orphan_scores else 0,
        }
        for r in runs
    ]

    async def _unfilled(*, signing_key, data_plane_url):
        return lake_runs

    monkeypatch.setattr(lake_genome, "lake_genome_unfilled_runs", _unfilled)
    try:
        plan = await plan_backfill(db_pool, signing_key=b"k" * 32, data_plane_url="grpc://x:1")
        assert plan.covered == [lake_runs[0]]
        assert sorted(u.processing_idx for u in plan.uncovered) == sorted(
            [unstamped, absent, orphan_scores, flagged]
        )
        reasons = {u.processing_idx: u.reason for u in plan.uncovered}
        assert reasons[unstamped].startswith("unstamped: 1 Postgres")
        assert "ENA-flagged" not in reasons[unstamped]
        assert reasons[flagged].startswith("unstamped, ENA-flagged: 1 Postgres")
        assert reasons[absent].startswith("absent from Postgres")
        assert reasons[orphan_scores].startswith("scores without a subject: 1 lake")
    finally:
        await teardown_entity_graph(
            db_pool,
            study_idxs=[],
            biosample_idxs=[biosample_idx, flagged_biosample_idx],
            prep_sample_idxs=[ps, flagged_ps],
        )
        await db_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", seq_pool_idx)
        await db_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", seq_run_idx)
        await db_pool.execute(
            "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", runs
        )
        await db_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", features
        )

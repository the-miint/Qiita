"""The amplicon completion gate, `qiita.amplicon_sample`.

The runner materializes 'pending' for the pool's population at the run-identity
mint; `finalize-amplicon-sample` closes it from denoise's `asv_counts` —
'completed' with an ASV count for each counted sample, 'no_data' for the rest.
"""

import uuid
from pathlib import Path

import duckdb
import pytest
from qiita_common.actions import AMPLICON_SAMPLE_TABLE

from qiita_control_plane.actions.library import finalize_amplicon_sample
from qiita_control_plane.repositories.amplicon import (
    close_amplicon_samples,
    create_amplicon_samples_pending,
)
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.runner._processing import (
    _create_amplicon_gate_pending,
    _record_amplicon_gate_no_data,
)
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db


@pytest.fixture
async def run(postgres_pool):
    """Three sequenced prep_samples on one pool, and an amplicon processing run."""
    owner = await seed_user_principal(
        postgres_pool, prefix="amp-gate", suffix=str(uuid.uuid4())[:8]
    )
    samples, run_idx, pool_idx = [], None, None
    for i in range(3):
        bs, ps = await seed_biosample_with_sequenced_prep_sample(postgres_pool, owner_idx=owner)
        run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
            postgres_pool,
            prep_sample_idx=ps,
            owner_idx=owner,
            sequenced_pool_item_id=f"amp-gate-{i}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
        samples.append((bs, ps))
    async with postgres_pool.acquire() as conn:
        processing = await mint_processing(
            conn,
            workflow="amplicon",
            version="1.1.0",
            params={"workflow": "amplicon", "version": "1.1.0", "probe": str(uuid.uuid4())},
        )
    yield {
        "processing_idx": processing["processing_idx"],
        "pool_idx": pool_idx,
        "prep_sample_idxs": sorted(ps for _, ps in samples),
        "owner_idx": owner,
    }
    await postgres_pool.execute(
        f"DELETE FROM {AMPLICON_SAMPLE_TABLE} WHERE processing_idx = $1",
        processing["processing_idx"],
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = $1", processing["processing_idx"]
    )
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[b for b, _ in samples],
        prep_sample_idxs=[ps for _, ps in samples],
    )
    await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
    await delete_principal(postgres_pool, [owner])


async def _states(pool, processing_idx):
    rows = await pool.fetch(
        f"SELECT prep_sample_idx, state FROM {AMPLICON_SAMPLE_TABLE}"
        " WHERE processing_idx = $1 ORDER BY prep_sample_idx",
        processing_idx,
    )
    return {r["prep_sample_idx"]: r["state"] for r in rows}


def _write_asv_counts(dir_: Path, asvs_per_sample: dict[int, int]) -> Path:
    """The asv_counts parquet denoise writes: one row per (sample, ASV)."""
    out = dir_ / "asv_counts.parquet"
    rows = ", ".join(
        f"({ps}::BIGINT, uuid(), 3::BIGINT)"
        for ps, n in sorted(asvs_per_sample.items())
        for _ in range(n)
    )
    duckdb.sql(
        f"COPY (SELECT * FROM (VALUES {rows}) t(prep_sample_idx, sequence_hash, count))"
        f" TO '{out}' (FORMAT parquet)"
    )
    return out


async def test_the_runner_marks_the_pools_population_pending(postgres_pool, run):
    await _create_amplicon_gate_pending(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    assert await _states(postgres_pool, run["processing_idx"]) == {
        ps: "pending" for ps in run["prep_sample_idxs"]
    }


async def test_finalize_completes_counted_samples_and_closes_the_rest(postgres_pool, run, tmp_path):
    a, b, c = run["prep_sample_idxs"]
    await _create_amplicon_gate_pending(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    written = await finalize_amplicon_sample(
        postgres_pool,
        processing_idx=run["processing_idx"],
        prep_sample_idxs=run["prep_sample_idxs"],
        asv_counts_path=_write_asv_counts(tmp_path, {a: 2, c: 5}),
    )
    assert written == (2, 1)
    assert await _states(postgres_pool, run["processing_idx"]) == {
        a: "completed",
        b: "no_data",
        c: "completed",
    }


async def test_a_rerun_reopens_no_data_but_keeps_completed(postgres_pool, run):
    a, b, _ = run["prep_sample_idxs"]
    async with postgres_pool.acquire() as conn, conn.transaction():
        await create_amplicon_samples_pending(
            conn, processing_idx=run["processing_idx"], prep_sample_idxs=[a, b]
        )
        await close_amplicon_samples(
            conn,
            processing_idx=run["processing_idx"],
            prep_sample_idxs=[a, b],
            completed_prep_sample_idxs=[a],
        )
        await create_amplicon_samples_pending(
            conn, processing_idx=run["processing_idx"], prep_sample_idxs=[a, b]
        )
    assert await _states(postgres_pool, run["processing_idx"]) == {
        a: "completed",
        b: "pending",
    }


async def test_a_sample_denoise_counted_no_asvs_for_is_closed_no_data(postgres_pool, run, tmp_path):
    """A sample in the pool that produced no ASVs (an empty parquet of its rows) is
    closed 'no_data', not refused — a sample can have reads and still yield no ASVs."""
    a, b, _ = run["prep_sample_idxs"]
    await _create_amplicon_gate_pending(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    written = await finalize_amplicon_sample(
        postgres_pool,
        processing_idx=run["processing_idx"],
        prep_sample_idxs=run["prep_sample_idxs"],
        asv_counts_path=_write_asv_counts(tmp_path, {a: 2}),
    )
    # a counted ASVs; b and the third sample counted none.
    assert written == (1, 2)
    states = await _states(postgres_pool, run["processing_idx"])
    assert states[a] == "completed"
    assert states[b] == "no_data"


async def test_closing_leaves_another_pools_pending_rows_alone(postgres_pool, run):
    """Two pools denoised alike share the processing_idx; one ticket's close must
    not mark the other pool's still-running samples 'no_data'."""
    a, b, other = run["prep_sample_idxs"]
    async with postgres_pool.acquire() as conn, conn.transaction():
        await create_amplicon_samples_pending(
            conn, processing_idx=run["processing_idx"], prep_sample_idxs=[a, b, other]
        )
        written = await close_amplicon_samples(
            conn,
            processing_idx=run["processing_idx"],
            prep_sample_idxs=[a, b],
            completed_prep_sample_idxs=[a],
        )
    assert written == (1, 1)
    assert await _states(postgres_pool, run["processing_idx"]) == {
        a: "completed",
        b: "no_data",
        other: "pending",
    }


async def test_the_no_data_handler_closes_the_whole_pool(postgres_pool, run):
    # amplicon_deblur raised StepNoData — the pool produced no ASV for any sample, so
    # finalize never runs. The handler's close takes every pending row to no_data.
    await _create_amplicon_gate_pending(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    await _record_amplicon_gate_no_data(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    assert await _states(postgres_pool, run["processing_idx"]) == {
        ps: "no_data" for ps in run["prep_sample_idxs"]
    }


async def test_a_sample_retired_mid_run_is_still_closed(postgres_pool, run):
    # The row is created at submit; retiring the sample drops it from the filtered
    # population, but the close scopes to the pool's raw membership, so its pending row
    # is reached and closed rather than stranded forever.
    a, b, c = run["prep_sample_idxs"]
    await _create_amplicon_gate_pending(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    await postgres_pool.execute(
        "UPDATE qiita.prep_sample"
        " SET retired = true, retired_at = now(), retired_by_idx = $2,"
        "     retire_reason = 'retired mid-run'"
        " WHERE idx = $1",
        a,
        run["owner_idx"],
    )
    await _record_amplicon_gate_no_data(
        postgres_pool, processing_idx=run["processing_idx"], sequenced_pool_idx=run["pool_idx"]
    )
    assert await _states(postgres_pool, run["processing_idx"]) == {
        a: "no_data",
        b: "no_data",
        c: "no_data",
    }

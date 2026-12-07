"""The de novo genome-quality join: what it matches on and what it counts, and that it
and the server build's write of its result run on worker threads."""

import threading

import pyarrow as pa
from qiita_common.denovo_genome_quality import unscored_genome_detail

from qiita_control_plane import denovo_genome_quality
from qiita_control_plane.problem_list import MAX_REPORTED_IDS
from qiita_control_plane.runner import _feature_table
from qiita_control_plane.testing.flight import fake_bin_quality


def _quality(rows):
    """A `bin_quality` stream of `(prep_sample_idx, kind, bin_id, genome_idx,
    completeness, contamination)` rows."""
    cols = ("prep_sample_idx", "kind", "bin_id", "genome_idx", "completeness", "contamination")
    types = (pa.int64(), pa.string(), pa.string(), pa.int64(), pa.float64(), pa.float64())
    return pa.table(
        {c: pa.array([r[i] for r in rows], t) for i, (c, t) in enumerate(zip(cols, types))}
    )


def _genomes(pairs):
    return [{"prep_sample_idx": ps, "genome_idx": g} for ps, g in pairs]


def test_scores_are_matched_by_genome_idx_alone():
    """Two prep_samples each have a `bin.1`; each genome gets the row carrying its own
    `genome_idx`, and an UNBINNED row (a genome the map does not admit) matches none."""
    quality = _quality(
        [
            (1, "MAG", "bin.1", 10, 90.0, 1.0),
            (2, "MAG", "bin.1", 20, 60.0, 5.0),
            (2, "UNBINNED", "unbinned", 30, None, None),
        ]
    )
    got = denovo_genome_quality.join_denovo_genome_quality(_genomes([(1, 10), (2, 20)]), quality)
    assert sorted(got.table.to_pylist(), key=lambda r: r["genome_idx"]) == [
        {"prep_sample_idx": 1, "genome_idx": 10, "completeness": 90.0, "contamination": 1.0},
        {"prep_sample_idx": 2, "genome_idx": 20, "completeness": 60.0, "contamination": 5.0},
    ]
    assert got.unscored == {} and got.keyless_rows == 0


def test_a_row_without_genome_idx_leaves_its_genome_unscored_and_is_counted():
    quality = _quality([(1, "MAG", "bin.1", 10, 90.0, 1.0), (2, "MAG", "bin.1", None, 60.0, 5.0)])
    got = denovo_genome_quality.join_denovo_genome_quality(_genomes([(1, 10), (2, 20)]), quality)
    assert got.unscored == {2: 1}
    assert got.keyless_rows == 1
    detail = unscored_genome_detail(
        got.unscored, got.keyless_rows, processing_idx=7, max_reported=MAX_REPORTED_IDS
    )
    assert "1 of the run's CheckM rows were loaded before each row recorded its genome" in detail
    assert "assembly-gene-call backfill on the host" in detail
    assert "[(2, 1)]" in detail
    # One run can carry both causes, so the rerun stays in the message.
    assert "assemble again" in detail


def test_a_genome_with_no_row_names_the_rerun_not_the_backfill():
    quality = _quality([(1, "MAG", "bin.1", 10, 90.0, 1.0)])
    got = denovo_genome_quality.join_denovo_genome_quality(_genomes([(1, 10), (1, 11)]), quality)
    assert got.unscored == {1: 1} and got.keyless_rows == 0
    detail = unscored_genome_detail(
        got.unscored, got.keyless_rows, processing_idx=7, max_reported=MAX_REPORTED_IDS
    )
    assert "assemble again" in detail and "backfill" not in detail


async def test_the_join_runs_off_the_event_loop(monkeypatch):
    fake_bin_quality(monkeypatch)
    loop_thread = threading.get_ident()
    seen: list[int] = []
    real_join = denovo_genome_quality.join_denovo_genome_quality

    async def no_genomes(pool, *, prep_sample_idx, processing_idx):
        return []

    def recording_join(genomes, quality):
        seen.append(threading.get_ident())
        return real_join(genomes, quality)

    monkeypatch.setattr(denovo_genome_quality, "fetch_assembly_run_genome", no_genomes)
    monkeypatch.setattr(denovo_genome_quality, "join_denovo_genome_quality", recording_join)
    table, unscored, _ = await denovo_genome_quality.fetch_denovo_genome_quality(
        None,
        prep_sample_idx=[1],
        processing_idx=2,
        data_plane_url="grpc://stub:0",
        signing_key=b"\x00" * 32,
    )

    assert table.num_rows == 0 and unscored == {}
    assert seen and loop_thread not in seen


async def test_the_server_build_writes_its_quality_parquet_off_the_event_loop(
    monkeypatch, tmp_path
):
    loop_thread = threading.get_ident()
    seen: list[int] = []
    real_write = _feature_table._write_denovo_genome_quality
    table = pa.table(
        {
            "prep_sample_idx": pa.array([1], pa.int64()),
            "genome_idx": pa.array([7], pa.int64()),
            "completeness": pa.array([90.0], pa.float64()),
            "contamination": pa.array([1.0], pa.float64()),
        }
    )

    async def fetched(pool, **_):
        return denovo_genome_quality.DenovoGenomeQuality(table, {}, 0)

    def recording_write(t, out_path):
        seen.append(threading.get_ident())
        return real_write(t, out_path)

    monkeypatch.setattr(_feature_table, "fetch_denovo_genome_quality", fetched)
    monkeypatch.setattr(_feature_table, "_write_denovo_genome_quality", recording_write)
    path = await _feature_table._stage_denovo_genome_quality(
        None,
        prep_sample_idx=[1],
        processing_idx=2,
        workspace=tmp_path,
        data_plane_url="grpc://stub:0",
        signing_key=b"\x00" * 32,
    )

    assert path.exists()
    assert seen and loop_thread not in seen

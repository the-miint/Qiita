"""The de novo genome-quality join, and the server build's write of its result, run on
worker threads."""

import threading

import pyarrow as pa

from qiita_control_plane import denovo_genome_quality
from qiita_control_plane.runner import _feature_table
from qiita_control_plane.testing.flight import fake_bin_quality


async def test_the_join_runs_off_the_event_loop(monkeypatch):
    fake_bin_quality(monkeypatch)
    loop_thread = threading.get_ident()
    seen: list[int] = []
    real_join = denovo_genome_quality.join_denovo_genome_quality

    async def no_subjects(pool, *, prep_sample_idx, processing_idx):
        return []

    def recording_join(subjects, quality):
        seen.append(threading.get_ident())
        return real_join(subjects, quality)

    monkeypatch.setattr(denovo_genome_quality, "fetch_assembly_genome_subject", no_subjects)
    monkeypatch.setattr(denovo_genome_quality, "join_denovo_genome_quality", recording_join)
    table, unscored = await denovo_genome_quality.fetch_denovo_genome_quality(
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
        return table, {}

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

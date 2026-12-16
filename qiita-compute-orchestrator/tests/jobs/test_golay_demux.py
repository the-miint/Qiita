"""golay_demux's ingest half: a prep_sample's durable copy is written once."""

from __future__ import annotations

import asyncio
import contextlib

import duckdb
import pytest
from qiita_common.api_paths import compute_reads_staging_path

import qiita_compute_orchestrator.jobs.golay_demux as golay
from qiita_compute_orchestrator.jobs.golay_demux import Inputs, _UndeterminedReads


def _run_with_an_earlier_copy(monkeypatch, tmp_path, *, copy_start: int):
    """Run golay_demux over prep_samples 7 and 8, where 7 already has a durable copy
    whose reads start at `copy_start` and the mint answers 1 for each."""
    fastq = tmp_path / "Undetermined_S0_L001_R1_001.fastq.gz"
    fastq.write_bytes(b"")
    barcode_map = tmp_path / "barcode_map.parquet"
    barcode_map.write_bytes(b"")
    staging = tmp_path / "staging"
    written = compute_reads_staging_path(staging, 7)
    written.mkdir(parents=True)
    duckdb.sql(f"SELECT {copy_start}::BIGINT AS sequence_idx").write_parquet(
        str(written / "part_00000.parquet")
    )
    mints: list[int] = []
    writes: list[int] = []

    async def _mint(_http, prep_sample_idx, _count, **_kw):
        mints.append(prep_sample_idx)
        return 1

    monkeypatch.setattr(
        golay,
        "_find_undetermined",
        lambda _d: _UndeterminedReads(index_reads_path=fastq, forward_reads_path=fastq),
    )
    monkeypatch.setattr(golay, "_run_demux", lambda *a, **k: None)
    monkeypatch.setattr(golay, "_sample_counts", lambda *a, **k: [(7, 1), (8, 1)])
    monkeypatch.setattr(golay, "make_cp_client", contextlib.nullcontext)
    monkeypatch.setattr(golay, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(
        golay,
        "write_read_parts",
        lambda _src, *, prep_sample_idx, out_dir, **_kw: (
            writes.append(prep_sample_idx),
            out_dir.mkdir(),
            (out_dir / "part_00000.parquet").write_bytes(b"new"),
        ),
    )
    inputs = Inputs(
        convert_dir=tmp_path,
        barcode_map=barcode_map,
        reads_staging_root=staging,
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        work_ticket_idx=1,
    )

    out = asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    return out, mints, writes


def test_a_retry_keeps_a_durable_copy_an_earlier_attempt_wrote(monkeypatch, tmp_path):
    """The mint still runs (another ticket's range is refused there), but an existing
    copy is linked, not rewritten, so a mask reading it is never swapped out."""
    out, mints, writes = _run_with_an_earlier_copy(monkeypatch, tmp_path, copy_start=1)

    assert mints == [7, 8]
    assert writes == [8]
    linked = sorted(p.name for p in (out["read_staging_dir"] / "read").iterdir())
    assert linked == ["7_part_00000.parquet", "8_part_00000.parquet"]


def test_a_durable_copy_from_another_range_is_refused(monkeypatch, tmp_path):
    """A copy that outlived its range (a failed reap, then the prep_sample created
    again at the same idx) does not start at the range just minted."""
    with pytest.raises(ValueError, match="start at sequence_idx 100, not at the range start 1"):
        _run_with_an_earlier_copy(monkeypatch, tmp_path, copy_start=100)

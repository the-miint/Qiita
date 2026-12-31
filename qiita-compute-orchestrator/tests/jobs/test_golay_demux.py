"""golay_demux's ingest half: a prep_sample's durable copy is written once."""

from __future__ import annotations

import asyncio
import contextlib
import os
from pathlib import Path

import duckdb
import pytest
from qiita_common.api_paths import compute_reads_staging_path

import qiita_compute_orchestrator.jobs.golay_demux as golay
from qiita_compute_orchestrator.jobs.golay_demux import Inputs, _MultiplexedReads
from qiita_compute_orchestrator.miint import duckdb_headroom_gb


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
        lambda _d: _MultiplexedReads(index_reads_path=fastq, forward_reads_path=fastq),
    )

    def _demux(_inputs, _reads, demuxed, *_a, **_k):
        demuxed.mkdir()
        return [(7, 1), (8, 1)]

    monkeypatch.setattr(golay, "_run_demux", _demux)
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


# ---------------------------------------------------------------------------
# Read source: convert_dir or the three paths named directly
# ---------------------------------------------------------------------------


def _inputs(tmp_path, **reads):
    return Inputs(
        barcode_map=tmp_path / "barcode_map.parquet",
        reads_staging_root=tmp_path / "staging",
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        work_ticket_idx=1,
        **reads,
    )


def test_inputs_accepts_named_read_paths(tmp_path):
    """Index + forward (reverse optional) stand in for convert_dir."""
    inputs = _inputs(
        tmp_path, index_reads_path=tmp_path / "I1.fastq", forward_reads_path=tmp_path / "R1.fastq"
    )
    assert inputs.convert_dir is None
    assert inputs.reverse_reads_path is None


@pytest.mark.parametrize(
    "reads",
    [
        {},
        {"index_reads_path": "I1.fastq"},
        {"forward_reads_path": "R1.fastq"},
        {"convert_dir": ".", "index_reads_path": "I1.fastq", "forward_reads_path": "R1.fastq"},
        {"convert_dir": ".", "reverse_reads_path": "R2.fastq"},
    ],
)
def test_inputs_refuses_anything_but_one_read_source(tmp_path, reads):
    """Neither source, a partial set of paths, or both sources at once is refused."""
    with pytest.raises(ValueError):
        _inputs(tmp_path, **reads)


def test_execute_reads_the_named_paths(monkeypatch, tmp_path):
    """With named paths, execute demuxes exactly those files and never looks for a
    bcl_convert output dir."""
    i1, r1, r2 = (tmp_path / n for n in ("idx.fastq", "fwd.fastq.gz", "rev.fastq.gz"))
    for p in (i1, r1, r2):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    seen: list[_MultiplexedReads] = []

    def _no_dir(_d):
        raise AssertionError("_find_undetermined must not run when paths are named")

    monkeypatch.setattr(golay, "_find_undetermined", _no_dir)
    monkeypatch.setattr(golay, "_run_demux", lambda _i, reads, *a, **k: seen.append(reads) or [])
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1, reverse_reads_path=r2)

    with pytest.raises(golay.StepNoData):
        asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    assert [(r.index_reads_path, r.forward_reads_path, r.reverse_reads_path) for r in seen] == [
        (i1.resolve(), r1.resolve(), r2.resolve())
    ]


def test_execute_names_a_missing_read_file(tmp_path):
    """A named FASTQ that does not exist fails as not found, naming the path."""
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    r1 = tmp_path / "fwd.fastq.gz"
    r1.write_bytes(b"")
    inputs = _inputs(tmp_path, index_reads_path=tmp_path / "absent.fastq", forward_reads_path=r1)
    with pytest.raises(FileNotFoundError, match="absent.fastq"):
        asyncio.run(golay.execute(inputs, tmp_path / "ws"))


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through mode 000")
def test_execute_reports_a_file_under_an_unsearchable_directory_as_a_permission_error(
    tmp_path,
):
    """A FASTQ under a directory the job may not search is a PermissionError, not
    "not found"."""
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    locked = tmp_path / "locked"
    locked.mkdir()
    i1, r1 = locked / "idx.fastq", locked / "fwd.fastq.gz"
    i1.write_bytes(b"")
    r1.write_bytes(b"")
    locked.chmod(0)
    try:
        inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)
        with pytest.raises(PermissionError):
            asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    finally:
        locked.chmod(0o700)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through mode 000")
def test_execute_reports_a_convert_dir_under_an_unsearchable_directory_as_a_permission_error(
    tmp_path,
):
    """A convert_dir whose parent may not be searched is a PermissionError, not
    "not found"."""
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    locked = tmp_path / "locked"
    (locked / "convert").mkdir(parents=True)
    locked.chmod(0)
    try:
        inputs = _inputs(tmp_path, convert_dir=locked / "convert")
        with pytest.raises(PermissionError):
            asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    finally:
        locked.chmod(0o700)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through mode 000")
@pytest.mark.parametrize("unreadable", ["index", "forward", "reverse"])
def test_execute_reports_an_unreadable_read_file_as_a_permission_error(tmp_path, unreadable):
    """A named FASTQ the job may not read is a PermissionError naming it, before
    miint's read would raise it as the class it raises for refused input."""
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    reads = {
        "index": tmp_path / "idx.fastq",
        "forward": tmp_path / "fwd.fastq.gz",
        "reverse": tmp_path / "rev.fastq.gz",
    }
    for path in reads.values():
        path.write_bytes(b"")
    reads[unreadable].chmod(0)
    try:
        inputs = _inputs(
            tmp_path,
            index_reads_path=reads["index"],
            forward_reads_path=reads["forward"],
            reverse_reads_path=reads["reverse"],
        )
        with pytest.raises(PermissionError, match=f"not readable: {reads[unreadable]}"):
            asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    finally:
        reads[unreadable].chmod(0o600)


def test_execute_names_a_convert_dir_that_is_a_file(tmp_path):
    """A convert_dir that is a regular file is refused as bad input (ValueError)."""
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    not_a_dir = tmp_path / "convert"
    not_a_dir.write_bytes(b"")
    inputs = _inputs(tmp_path, convert_dir=not_a_dir)
    with pytest.raises(ValueError, match="not a directory"):
        asyncio.run(golay.execute(inputs, tmp_path / "ws"))


def test_execute_writes_each_prep_sample_from_its_own_file(monkeypatch, tmp_path):
    """Each prep_sample's durable copy is written from its own file, and the
    intermediate is removed afterwards. Under a 32 GB SLURM allocation the demux's
    DuckDB gets the allocation less its headroom and the split's reserve, and the
    writes, which run after the split, the allocation less its headroom."""
    i1, r1 = tmp_path / "I1.fastq", tmp_path / "R1.fastq"
    for p in (i1, r1):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    ws = tmp_path / "ws"
    monkeypatch.setenv("SLURM_MEM_PER_NODE", str(32 * 1024))
    demux_targets: list[tuple[Path, int]] = []
    sources: list[tuple[int, Path, int]] = []

    def _demux(_inputs, _reads, demuxed, *_a, memory_gb, **_k):
        demux_targets.append((demuxed, memory_gb))
        demuxed.mkdir()
        return [(7, 3), (8, 5)]

    async def _mint(_http, prep_sample_idx, _count, **_kw):
        return 1

    def _write(
        src,
        *,
        prep_sample_idx,
        out_dir,
        memory_gb,
        minted_count,
        numbered_across_prep_samples,
        **_kw,
    ):
        # a prep_sample's file keeps the lane's numbering, so it is renumbered.
        assert numbered_across_prep_samples is True
        sources.append((prep_sample_idx, src, memory_gb, minted_count))
        out_dir.mkdir()
        (out_dir / "part_00000.parquet").write_bytes(b"new")

    monkeypatch.setattr(golay, "_run_demux", _demux)
    monkeypatch.setattr(golay, "make_cp_client", contextlib.nullcontext)
    monkeypatch.setattr(golay, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(golay, "write_read_parts", _write)
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)

    asyncio.run(golay.execute(inputs, ws))

    demuxed = ws.resolve() / "_demuxed"
    headroom = duckdb_headroom_gb(golay._DUCKDB_THREADS)
    assert demux_targets == [(demuxed, 32 - headroom - golay._SPLIT_RESERVE_GB)]
    # each write is told the count that its prep_sample's range was minted for.
    assert sources == [
        (7, demuxed / "7.parquet", 32 - headroom, 3),
        (8, demuxed / "8.parquet", 32 - headroom, 5),
    ]
    assert not demuxed.exists()


def test_execute_removes_the_intermediate_when_a_write_fails(monkeypatch, tmp_path):
    """A prep_sample's write that raises still leaves no intermediate behind."""
    i1, r1 = tmp_path / "I1.fastq", tmp_path / "R1.fastq"
    for p in (i1, r1):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    ws = tmp_path / "ws"

    def _demux(_inputs, _reads, demuxed, *_a, **_k):
        demuxed.mkdir()
        (demuxed / "7.parquet").write_bytes(b"reads")
        return [(7, 1)]

    async def _mint(_http, prep_sample_idx, _count, **_kw):
        return 1

    def _write(*_a, **_kw):
        raise OSError("disk full")

    monkeypatch.setattr(golay, "_run_demux", _demux)
    monkeypatch.setattr(golay, "make_cp_client", contextlib.nullcontext)
    monkeypatch.setattr(golay, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(golay, "write_read_parts", _write)
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)

    with pytest.raises(OSError, match="disk full"):
        asyncio.run(golay.execute(inputs, ws))
    assert not (ws / "_demuxed").exists()


def test_a_failed_removal_of_the_intermediate_is_logged_not_raised(monkeypatch, tmp_path, caplog):
    """When the intermediate cannot be removed, the job's own error is still the one
    raised, and the path left behind is logged."""
    i1, r1 = tmp_path / "I1.fastq", tmp_path / "R1.fastq"
    for p in (i1, r1):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    ws = tmp_path / "ws"

    def _demux(_inputs, _reads, demuxed, *_a, **_k):
        demuxed.mkdir()
        (demuxed / "7.parquet").write_bytes(b"reads")
        demuxed.chmod(0o555)
        return [(7, 1)]

    async def _mint(_http, prep_sample_idx, _count, **_kw):
        return 1

    def _write(*_a, **_kw):
        raise OSError("disk full")

    monkeypatch.setattr(golay, "_run_demux", _demux)
    monkeypatch.setattr(golay, "make_cp_client", contextlib.nullcontext)
    monkeypatch.setattr(golay, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(golay, "write_read_parts", _write)
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)

    try:
        with caplog.at_level("WARNING"), pytest.raises(OSError, match="disk full"):
            asyncio.run(golay.execute(inputs, ws))
        assert (ws / "_demuxed" / "7.parquet").exists()
        assert "could not remove the demux intermediate" in caplog.text
    finally:
        (ws / "_demuxed").chmod(0o755)


def test_a_demux_that_fails_before_writing_raises_its_own_error(monkeypatch, tmp_path, caplog):
    """A demux that fails before it creates the intermediate raises its own error, and
    the missing intermediate is not logged as a failed removal."""
    i1, r1 = tmp_path / "I1.fastq", tmp_path / "R1.fastq"
    for p in (i1, r1):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")

    def _demux(*_a, **_k):
        raise ValueError("barcodes decode to no Golay codeword")

    monkeypatch.setattr(golay, "_run_demux", _demux)
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)

    with caplog.at_level("WARNING"), pytest.raises(ValueError, match="no Golay codeword"):
        asyncio.run(golay.execute(inputs, tmp_path / "ws"))
    assert "could not remove" not in caplog.text


def test_a_successful_step_that_cannot_remove_the_intermediate_fails(monkeypatch, tmp_path):
    """The intermediate sits in the workspace register-files stages from, so a step
    whose writes all succeeded but whose intermediate cannot be removed raises rather
    than return a workspace holding `_demuxed/`."""
    i1, r1 = tmp_path / "I1.fastq", tmp_path / "R1.fastq"
    for p in (i1, r1):
        p.write_bytes(b"")
    (tmp_path / "barcode_map.parquet").write_bytes(b"")
    ws = tmp_path / "ws"

    def _demux(_inputs, _reads, demuxed, *_a, **_k):
        demuxed.mkdir()
        (demuxed / "7.parquet").write_bytes(b"reads")
        demuxed.chmod(0o555)
        return [(7, 1)]

    async def _mint(_http, prep_sample_idx, _count, **_kw):
        return 1

    def _write(src, *, out_dir, **_kw):
        out_dir.mkdir()
        (out_dir / "part_00000.parquet").write_bytes(b"new")

    monkeypatch.setattr(golay, "_run_demux", _demux)
    monkeypatch.setattr(golay, "make_cp_client", contextlib.nullcontext)
    monkeypatch.setattr(golay, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(golay, "write_read_parts", _write)
    inputs = _inputs(tmp_path, index_reads_path=i1, forward_reads_path=r1)

    try:
        with pytest.raises(PermissionError):
            asyncio.run(golay.execute(inputs, ws))
    finally:
        (ws / "_demuxed").chmod(0o755)

"""read_subsample_fasta: a real-miint run that writes the md5-ordered read subsample as FASTA."""

from __future__ import annotations

import asyncio
import hashlib
import re
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest
from qiita_common.backend_failure import StepNoData
from qiita_common.qc_metrics import DATA_TYPE_THRESHOLD_KINDS

from qiita_compute_orchestrator.jobs import marker_gene_check, read_subsample_fasta
from qiita_compute_orchestrator.miint import open_miint_conn


def _inputs(reads: Path, protocol: str = "short_read_amplicon") -> read_subsample_fasta.Inputs:
    return read_subsample_fasta.Inputs(reads=reads, prep_protocol=protocol, work_ticket_idx=9)


def _run(reads: Path, workspace: Path, protocol: str = "short_read_amplicon") -> Path:
    out = asyncio.run(read_subsample_fasta.execute(_inputs(reads, protocol), workspace))
    assert set(out) == {"marker_sample_fasta"}
    return out["marker_sample_fasta"]


def _records(fasta: Path) -> list[tuple[str, str]]:
    with open_miint_conn() as conn:
        return conn.execute(
            "SELECT read_id, sequence1 FROM read_fastx(?) ORDER BY sequence_index", [str(fasta)]
        ).fetchall()


def _rows(n: int, start: int = 1) -> list[tuple[int, str, str, None]]:
    return [(i, f"r{i}", "ACGT" * 10, None) for i in range(start, start + n)]


def _md5_order(idxs: list[int]) -> list[int]:
    return sorted(idxs, key=lambda i: hashlib.md5(str(i).encode()).hexdigest())


def test_sample_sizes_cover_exactly_the_protocols_with_a_threshold():
    assert set(read_subsample_fasta.SAMPLE_SIZE) == set(DATA_TYPE_THRESHOLD_KINDS)


def test_the_smallest_sample_still_meets_the_verdicts_minimum():
    """A cap under MIN_SAMPLED_READS would grade every such prep_sample insufficient_reads."""
    assert min(read_subsample_fasta.SAMPLE_SIZE.values()) >= marker_gene_check.MIN_SAMPLED_READS


@pytest.mark.parametrize(
    ("protocol", "size"),
    [
        ("short_read_amplicon", 10_000),
        ("short_read_metagenomics", 10_000),
        ("short_read_transcriptomics", 10_000),
        ("long_read_amplicon", 1_000),
        ("long_read_metagenomics", 1_000),
    ],
)
def test_sample_size_by_protocol(protocol, size):
    assert read_subsample_fasta.SAMPLE_SIZE[protocol] == size


def test_header_is_the_sequence_idx_and_order_is_md5_of_it(tmp_path, write_reads):
    reads = write_reads(tmp_path / "reads.parquet", _rows(100, start=7000))
    got = [int(read_id) for read_id, _ in _records(_run(reads, tmp_path))]
    assert got == _md5_order(list(range(7000, 7100)))


def _write_numbered_reads(path: Path, n: int) -> Path:
    """`n` reads with sequence_idx 1..n, in the export's 7-column shape (as `write_reads`)."""
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "COPY (SELECT 5::BIGINT AS prep_sample_idx, i AS sequence_idx, 'r' || i AS read_id,"
            " 'ACGT' AS sequence1, NULL::UTINYINT[] AS qual1, NULL::VARCHAR AS sequence2,"
            " NULL::UTINYINT[] AS qual2 FROM range(1, ? + 1) t(i))"
            f" TO '{path}' (FORMAT PARQUET)",
            [n],
        )
    return path


def test_md5_order_holds_for_a_large_sample(tmp_path, monkeypatch):
    """Without an ORDER BY on the COPY, this 150,000-read cap of 300,000 reads on 2 threads
    wrote the FASTA out of md5 order (the connection sets preserve_insertion_order=false); a
    10,000-read cap kept it."""
    n, cap = 300_000, 150_000
    monkeypatch.setitem(read_subsample_fasta.SAMPLE_SIZE, "short_read_amplicon", cap)
    reads = _write_numbered_reads(tmp_path / "reads.parquet", n)
    got = [int(read_id) for read_id, _ in _records(_run(reads, tmp_path))]
    assert got == _md5_order(list(range(1, n + 1)))[:cap]


def test_the_sample_is_capped_by_protocol(tmp_path, write_reads, monkeypatch):
    monkeypatch.setitem(read_subsample_fasta.SAMPLE_SIZE, "long_read_amplicon", 30)
    reads = write_reads(tmp_path / "reads.parquet", _rows(50))
    assert len(_records(_run(reads, tmp_path, "long_read_amplicon"))) == 30
    assert len(_records(_run(reads, tmp_path / "b"))) == 50


def test_the_second_mate_is_ignored(tmp_path, write_reads):
    rows = [(i, f"r{i}", "ACGT" * 10, "TTTT" * 10) for i in range(1, 21)]
    records = _records(_run(write_reads(tmp_path / "reads.parquet", rows), tmp_path))
    assert {seq for _, seq in records} == {"ACGT" * 10}


def test_empty_sequences_are_skipped(tmp_path, write_reads):
    rows = [(1, "r1", "ACGT", None), (2, "r2", "", None), (3, "r3", "GGCC", None)]
    records = _records(_run(write_reads(tmp_path / "reads.parquet", rows), tmp_path))
    assert sorted(int(read_id) for read_id, _ in records) == [1, 3]


def test_two_runs_write_identical_bytes(tmp_path, write_reads):
    reads = write_reads(tmp_path / "reads.parquet", _rows(60))
    assert _run(reads, tmp_path / "a").read_bytes() == _run(reads, tmp_path / "b").read_bytes()


def test_a_sample_with_no_reads_ends_as_no_data(tmp_path):
    reads = _write_numbered_reads(tmp_path / "reads.parquet", 0)
    with pytest.raises(StepNoData):
        _run(reads, tmp_path)
    assert not (tmp_path / "marker_sample.fasta").exists()


def test_an_unregistered_protocol_fails_before_any_input_is_read(tmp_path):
    with pytest.raises(ValueError, match="made_up_protocol"):
        _run(tmp_path / "absent.parquet", tmp_path, protocol="made_up_protocol")


class _CopyFailsAfterWriting:
    """A connection whose FASTA COPY leaves half a file behind and raises."""

    def __init__(self, conn):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def execute(self, sql, *args):
        if sql.startswith("COPY"):
            Path(re.search(r"TO '([^']+)'", sql).group(1)).write_text(">1\nAC")
            raise duckdb.IOException("disk full")
        return self._conn.execute(sql, *args)


def test_a_failed_copy_leaves_no_partial_fasta(tmp_path, write_reads, monkeypatch):
    real = read_subsample_fasta.open_miint_conn

    @contextmanager
    def failing():
        with real() as conn:
            yield _CopyFailsAfterWriting(conn)

    monkeypatch.setattr(read_subsample_fasta, "open_miint_conn", failing)
    reads = write_reads(tmp_path / "reads.parquet", _rows(10))
    with pytest.raises(duckdb.IOException):
        _run(reads, tmp_path)
    assert not (tmp_path / "marker_sample.fasta").exists()

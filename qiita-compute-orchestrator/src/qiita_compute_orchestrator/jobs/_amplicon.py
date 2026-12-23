"""What the amplicon denoise jobs share: DuckDB's resources around miint's in-process
tools, the pool's reads, the UCHIME settings, each stage's log line, and the three
outputs the steps after denoise read.

A private helper, not a native job: it exports neither `Inputs` nor `execute`.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
from qiita_common.parquet import validate_parquet_path
from qiita_common.step_log import listed

from ..miint import PARQUET_OPTS_TRANSFER, resolve_duckdb_memory_gb
from ..node_cache import default_threads
from ..publish import published
from ..read_source import bind_step_reads

_LOG = logging.getLogger(__name__)

_DUCKDB_FALLBACK_MEMORY_GB = 8

# The shortest `trim` amplicon 1.2.0's denoise step takes; each amplicon workflow's
# context_schema `trim.minimum` matches it.
TRIM_MIN = 6

# The 16S filter keeps a dereplicated sequence that SortMeRNA aligns over at least this
# percent of its length (`align_sortmerna_rrna`'s `coverage`, 0..100).
RRNA_MIN_COVERAGE_PCT = 50
RRNA_HIT_SQL = f"aligned = 1 AND coverage >= {RRNA_MIN_COVERAGE_PCT}"
# A prep_sample's trimmed sequence is kept when the prep_sample holds at least this
# many copies of it.
MIN_COPIES = 2
# A prep_sample is kept only while at least this many distinct sequences survive each
# filter: MAFFT (`amplicon_deblur`) aligns no fewer, and 1.2.0 keeps the floor so the
# same prep_samples survive as under 1.0.0 and 1.1.0.
MIN_SEQUENCES_PER_PREP_SAMPLE = 2

# UCHIME de novo settings of the biocore/deblur port (deblur/workflow.py): 1 mismatch
# in the A/B region cancels a chimera call, ~3 unique reads per region without
# mismatches makes one.
UCHIME_DENOVO_SETTINGS = "dn := 0.000001, xn := 1000, minh := 10000000, mindiffs := 5"


def duckdb_resources(reserve_gb: int) -> tuple[int, int]:
    """(threads, memory_gb) for amplicon 1.2.0's denoise DuckDB. Every allocated CPU:
    SortMeRNA's thread pool and deblur's per-sample workers are sized from DuckDB's
    thread count (duckdb-miint docs: `align_sortmerna` `num_threads`, `deblur`
    `sample_id`). `reserve_gb` is kept for the tools miint runs inside this process
    (docs/duckdb-miint.md, "GPL boundary"), whose memory DuckDB's limit does not cover."""
    threads = default_threads()
    return threads, resolve_duckdb_memory_gb(
        _DUCKDB_FALLBACK_MEMORY_GB, threads=threads, reserve_gb=reserve_gb
    )


def set_session_vars(conn: duckdb.DuckDBPyConnection, *, trim: int, **paths: Path) -> None:
    """`trim`, and each of `paths` under its keyword, as session variables."""
    conn.execute(f"SET VARIABLE trim = {int(trim)};")
    for name, path in paths.items():
        conn.execute(f"SET VARIABLE {name} = '{validate_parquet_path(path)}';")


@asynccontextmanager
async def pool_reads(
    conn: duckdb.DuckDBPyConnection,
    *,
    reads: Path | None,
    work_ticket_idx: int,
    workspace: Path,
    columns: str,
) -> AsyncIterator[tuple[int, list[int]]]:
    """Stream the pool's reads from the data plane (the runner stages nothing; the
    stream spills transiently to `workspace`) as the view `_inputs` of the read
    projection's `columns`. Yields how many reads it holds, and its prep_samples."""
    async with bind_step_reads(
        conn, reads=reads, work_ticket_idx=work_ticket_idx, workspace=workspace
    ) as reads_rel:
        conn.execute(f"CREATE OR REPLACE VIEW _inputs AS SELECT {columns} FROM {reads_rel}")
        reads_in, prep_samples = conn.execute(
            f"SELECT count(*), list(DISTINCT prep_sample_idx) FROM {reads_rel}"
        ).fetchone()
        prep_samples = prep_samples or []
        _LOG.info("input: %d reads over %d prep samples", reads_in, len(prep_samples))
        yield reads_in, prep_samples


def kept(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    stage: str,
    before: list[int],
    *,
    sample_col: str,
    sequence_col: str = "sequence1",
) -> list[int]:
    """Log what a stage left in `table` (`sample_col`, `sequence_col`, abundance), warn
    on the prep samples it dropped from `before`, and return the prep samples it kept."""
    per_sample = conn.execute(
        f"SELECT {sample_col}, sum(abundance)::BIGINT FROM {table} GROUP BY 1 ORDER BY 1"
    ).fetchall()
    unique = conn.execute(f"SELECT count(DISTINCT {sequence_col}) FROM {table}").fetchone()[0]
    samples = [sample for sample, _ in per_sample]
    _LOG.info(
        "%s: %d unique sequences, %d reads, %d of %d prep samples",
        stage,
        unique,
        sum(reads for _, reads in per_sample),
        len(samples),
        len(before),
    )
    dropped = sorted(set(before) - set(samples))
    if dropped:
        _LOG.warning("%s dropped %d prep samples: %s", stage, len(dropped), listed(dropped))
    return samples


def write_outputs(conn, *, counts_out: Path, manifest_out: Path, sequences_out: Path) -> None:
    """publish the three outputs atomically: per-prep_sample counts (from `asv`), the
    mint-features manifest (read_id, sequence_hash, sequence_length_bp), and
    `asv_sequences` — one row per ASV, `(sequence_hash, sequence)`, the bytes inline
    (both from `asv_seq`). An ASV is shorter than one chunk, so it is stored whole
    rather than split and reassembled. write each to `.partial`, then rename in.
    Unordered: no reader depends on their row order, and amplicon_load sorts what it
    writes from them."""
    with published(counts_out, manifest_out, sequences_out) as partials:
        safe_counts, safe_manifest, safe_sequences = map(validate_parquet_path, partials)
        conn.execute(
            f"COPY (SELECT prep_sample_idx, sequence_hash, count FROM asv)"
            f" TO '{safe_counts}' ({PARQUET_OPTS_TRANSFER})"
        )
        conn.execute(
            f"COPY (SELECT sequence_hash AS read_id, sequence_hash, sequence_length_bp"
            f" FROM asv_seq) TO '{safe_manifest}' ({PARQUET_OPTS_TRANSFER})"
        )
        conn.execute(
            f"COPY (SELECT sequence_hash, sequence FROM asv_seq)"
            f" TO '{safe_sequences}' ({PARQUET_OPTS_TRANSFER})"
        )

"""Shared read-storage helpers for native jobs that store a prep_sample's
reads into the DuckLake `read` table, once.

Lives at the sibling level (NOT inside `jobs/`) for the same reason
`miint.py` does — every non-dunder file under `jobs/` must export an
`Inputs` model and an `execute` coroutine (enforced by `scan_native_jobs`),
so shared helpers go alongside, not inside (see `docs/writing-a-job.md`).

`ingest_reads` (the bcl-convert workflow's read-storage step) and
`ingest_ena_reads` (the download-ena-study workflow's read-storage step)
both write the durable `read.parquet` via the same
mint-then-sort-and-assign-sequence_idx pipeline and the same
hardlink-into-the-register-dir tail; this module is the one place that
logic lives so the two jobs cannot silently diverge.
"""

from __future__ import annotations

import os
import shutil
from enum import StrEnum
from pathlib import Path

import duckdb
from qiita_common.parquet import validate_parquet_path

from .miint import (
    PARQUET_OPTS_AT_REST,
    apply_duckdb_settings,
    detected_ram_gb,
    duckdb_headroom_gb,
    open_conn,
    slurm_alloc_gb,
)
from .publish import published


def per_slot_caps(concurrency: int, *, threads: int, fallback_memory_gb: int) -> tuple[int, int]:
    """Per-slot DuckDB ``(memory_gb, threads)`` for `concurrency` samples/runs in
    flight at once. `threads` is the fixed per-slot DuckDB thread count the
    caller wants (kept the sort's parallelism reasonable without starving other
    slots). Under SLURM the memory is the cgroup allocation minus headroom for
    all ``concurrency * threads`` threads, split evenly across slots — so a
    per-run ``--mem-gb`` override reaches each slot. Off SLURM
    (`slurm_alloc_gb()` is None — tests / local backend) the pool total is
    bounded the way `resolve_duckdb_memory_gb` bounds a single job: each slot
    gets at most `fallback_memory_gb` (the caller's YAML-baseline literal) and
    at most an even share of ``detected_ram_gb() - headroom``. Detection
    failure keeps the literal."""
    alloc = slurm_alloc_gb()
    if alloc is None:
        ram = detected_ram_gb()
        if ram is None:
            return fallback_memory_gb, threads
        usable = ram - duckdb_headroom_gb(concurrency * threads)
        return max(1, min(fallback_memory_gb, usable // concurrency)), threads
    usable = alloc - duckdb_headroom_gb(concurrency * threads)
    return max(1, usable // concurrency), threads


class Mates(StrEnum):
    """Which mates `write_sorted_reads` keeps. `KEEP`: every row as staged.
    `PAIRS_ONLY`: only rows with a `sequence2`, renumbered densely in
    `sequence_index` order. `DROP`: every row, with `sequence2`/`qual2` NULL."""

    KEEP = "keep"
    PAIRS_ONLY = "pairs_only"
    DROP = "drop"


def write_sorted_reads(
    intermediate_path: Path,
    prep_sample_idx: int,
    sequence_idx_start: int,
    out_path: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
    local_index_sql: str = "sequence_index",
    where_sql: str | None = None,
    mates: Mates = Mates.KEEP,
) -> None:
    """Second pass: read the staged intermediate, assign the minted
    `sequence_idx`, and write the durable `read.parquet` at `out_path` sorted by
    `sequence_idx`. No FASTQ/ENA re-fetch — the heavy fetch already happened
    when the caller staged `intermediate_path`. `sequence_idx_start` is the
    inclusive mint start; `sequence_index` is the staged intermediate's
    1-based per-run/per-file row index.

    `local_index_sql` is the per-sample 1-based row index expression: the default
    `sequence_index` for an intermediate numbered per sample with every row kept, or
    `ROW_NUMBER() OVER (ORDER BY sequence_index)` to renumber densely the rows that
    `where_sql` keeps (one sample's slice of a pooled intermediate, say). Both
    are trusted, caller-built SQL fragments (not user input); a caller interpolating
    a value must cast it. `mates` narrows further (`Mates`).

    Sorts by `sequence_idx` alone: `prep_sample_idx` is a constant literal for
    the whole sample (cardinality 1), so adding it to the sort key orders
    nothing — the output is identical to sorting by `(prep_sample_idx,
    sequence_idx)`. The explicit ORDER BY is needed: the read happens
    with `preserve_insertion_order=false`, which lets DuckDB write rows out of
    order, so only the sort guarantees `sequence_idx` is ordered at rest (for
    DuckLake pruning / row-group pushdown).

    **Atomic publish** (``publish.published``). The sorted COPY lands in a `.partial`
    sibling, renamed into `out_path` once complete. `out_path` is also the retry sentinel (the
    caller skips a sample/run whose durable copy already exists), so it must
    only ever appear complete — DuckDB `COPY ... TO` is not atomic, and an
    OOM-kill / walltime cut mid-COPY would otherwise leave a truncated
    `read.parquet` that the next attempt skips and registers as the full read
    set."""
    conditions = [where_sql] if where_sql else []
    mate_columns = "sequence2, qual2"
    if mates is Mates.PAIRS_ONLY:
        conditions.append("sequence2 IS NOT NULL")
        local_index_sql = "ROW_NUMBER() OVER (ORDER BY sequence_index)"
    elif mates is Mates.DROP:
        mate_columns = "NULL::VARCHAR AS sequence2, NULL::UTINYINT[] AS qual2"
    where_clause = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    with published(out_path) as (partial_path,):
        partial = validate_parquet_path(partial_path)
        with open_conn() as conn:
            apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
            conn.execute(
                "COPY ( SELECT "
                "  ?::BIGINT AS prep_sample_idx,"
                f"  {local_index_sql} + ? - 1 AS sequence_idx,"
                f"  read_id, sequence1, qual1, {mate_columns} "
                f"FROM read_parquet(?){where_clause} "
                "ORDER BY sequence_idx ) "
                f"TO '{partial}' ({PARQUET_OPTS_AT_REST})",
                [prep_sample_idx, sequence_idx_start, str(intermediate_path)],
            )


def hardlink(src: Path, dst: Path) -> None:
    """Hardlink `src` -> `dst` (same scratch filesystem), replacing an
    existing dst. Falls back to a copy across filesystems (defensive — the
    durable copy and the workspace are both under PATH_SCRATCH)."""
    dst.unlink(missing_ok=True)
    try:
        os.link(src, dst)
    except OSError:
        shutil.copyfile(src, dst)


def read_roster_parquet(
    path: Path, *, value_column: str, roster_name: str
) -> list[tuple[int, str]]:
    """Read a two-column `(prep_sample_idx, <value_column>)` roster Parquet,
    ordered by prep_sample_idx for deterministic processing / error reporting;
    returns `(int, str)` tuples. Raises ValueError (BAD_INPUT via the dispatcher)
    on an empty or unreadable roster.

    The one place the roster-reading shape lives, so `ingest_reads`
    (`sample_map` / `pool_item_id`) and `ingest_ena_reads` (`ena_run_map` /
    `ena_run_accession`) cannot silently diverge. `value_column` and
    `roster_name` are trusted internal literals from the two callers, never user
    input (DuckDB can't bind an identifier, hence the interpolation)."""
    try:
        with open_conn() as conn:
            rows = conn.execute(
                f"SELECT prep_sample_idx, {value_column} FROM read_parquet(?) "
                "ORDER BY prep_sample_idx",
                [str(path)],
            ).fetchall()
    except duckdb.Error as exc:
        raise ValueError(f"{roster_name} could not be read: {path}: {exc}") from exc
    if not rows:
        raise ValueError(f"{roster_name} is empty: {path}")
    return [(int(r[0]), str(r[1])) for r in rows]

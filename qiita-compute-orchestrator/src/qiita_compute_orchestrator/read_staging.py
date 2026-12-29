"""Shared read-storage helpers for native jobs that store a prep_sample's
reads into the DuckLake `read` table, once.

Lives at the sibling level (NOT inside `jobs/`) for the same reason
`miint.py` does — every non-dunder file under `jobs/` must export an
`Inputs` model and an `execute` coroutine (enforced by `scan_native_jobs`),
so shared helpers go alongside, not inside (see `docs/writing-a-job.md`).

It holds the one writer of a prep_sample's durable reads (`write_read_parts`) and the
linking of them into a register dir (`link_read_parts`), so the jobs that store reads
cannot silently diverge.
"""

from __future__ import annotations

import os
import shutil
from enum import StrEnum
from pathlib import Path

import duckdb
from qiita_common.parquet import parquet_source, validate_parquet_path

from .miint import (
    PARQUET_OPTS_AT_REST,
    apply_duckdb_settings,
    detected_ram_gb,
    duckdb_headroom_gb,
    open_conn,
    parquet_bytes_per_row,
    slurm_alloc_gb,
)
from .publish import published

# Target uncompressed payload per read part (see `write_read_parts`). The per-part
# ORDER BY sorts at most this much, so a part's sort is bounded by it rather than by
# the prep_sample, while it stays far above `ROW_GROUP_SIZE_BYTES` so each part still
# holds many row groups. Measured at the fastq step's settings (7 GB, 8 threads) on
# DuckDB 2.0.0, one 14-core workstation, over intermediates whose payload is 1.6 GB
# (Illumina) and 2.4 GB (PacBio HiFi): 2 GiB and 4 GiB parts, or one part whenever
# the payload fits half the memory limit, were no faster, and the larger sorts spilled
# up to 0.8 GB where 1 GiB parts spilled nothing.
READ_PART_TARGET_BYTES = 1024**3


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
    """Which mates `write_read_parts` keeps. `KEEP`: every row as staged.
    `PAIRS_ONLY`: only rows with a `sequence2`, renumbered densely in
    `sequence_index` order. `DROP`: every row, with `sequence2`/`qual2` NULL.

    A source that gives pairs and unpaired reads together is stored as one kind,
    because the rest of the system assumes a prep_sample is all single-end or all
    paired (a sharded alignment refuses a mixed batch)."""

    KEEP = "keep"
    PAIRS_ONLY = "pairs_only"
    DROP = "drop"


def write_read_parts(
    intermediate_path: Path,
    prep_sample_idx: int,
    sequence_idx_start: int,
    out_dir: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
    *,
    numbered_across_prep_samples: bool = False,
    mates: Mates = Mates.KEEP,
) -> int:
    """Second pass: read the staged intermediate, assign the minted `sequence_idx`,
    and write the durable reads as `out_dir/part_*.parquet`, each part sorted by
    `sequence_idx` and every part's range below the next one's. Returns the number of
    parts.

    `sequence_idx_start` is the inclusive mint start. The prep_sample's 1-based row
    index is the intermediate's own per-file `sequence_index`, unless rows are
    filtered out or its numbering is not dense per prep_sample:
    `numbered_across_prep_samples` says the intermediate's `sequence_index` runs across
    several prep_samples (golay_demux's per-prep_sample files keep the lane's
    numbering), and the writer then keeps only the rows whose `prep_sample_idx` column
    is this one; `mates` (`Mates`) can drop the unpaired rows. The rows kept are
    counted and renumbered with `ROW_NUMBER() OVER (ORDER BY sequence_index)`. The
    window is computed again for each part, over `sequence_index` alone, and joined
    back to the rows, so it never carries the reads' payload.

    Why parts rather than one sorted COPY: `COPY (... ORDER BY sequence_idx)` over the
    whole read set is a blocking sort of the full sequence+quality payload, tens of GB
    for a long-read prep_sample. Pruning needs each row group's min/max on the key, not
    a global order, and `sequence_idx` is already monotone in the local index, so the
    reads are sliced on it and each slice written as its own part: part N's range sits
    wholly below part N+1's, and the sort inside a part covers at most
    `READ_PART_TARGET_BYTES` of payload. Each part still needs its ORDER BY: with
    `preserve_insertion_order=false` DuckDB may write a slice out of order.

    The slicing assumes the local index is dense 1..count. If that ever stopped
    holding, a slice would silently drop rows, so the parts' row count is checked
    against the source's before anything is published.

    **Publish whole** (``publish.published``). The parts land in a `.partial` sibling
    directory, renamed onto `out_dir` once complete; if a copy already exists at
    `out_dir`, the rename fails and the copy is left as it is (see `publish`). `out_dir`
    is also the caller's retry sentinel (a prep_sample whose durable copy exists is
    skipped), so it must only ever appear whole."""
    source = str(intermediate_path)
    conditions: list[str] = []
    filter_params: list[object] = []
    if numbered_across_prep_samples:
        conditions.append("prep_sample_idx = ?")
        filter_params.append(prep_sample_idx)
    mate_columns = "sequence2, qual2"
    match mates:
        case Mates.KEEP:
            pass
        case Mates.PAIRS_ONLY:
            conditions.append("sequence2 IS NOT NULL")
        case Mates.DROP:
            mate_columns = "NULL::VARCHAR AS sequence2, NULL::UTINYINT[] AS qual2"
        case _:
            raise ValueError(f"unknown mates {mates!r}")
    if conditions:
        where = " AND ".join(conditions)
        counted = f"(SELECT * FROM read_parquet(?) WHERE {where})"
        counted_params = [source, *filter_params]
        # Both sides of the join carry the same conditions, so the window numbers exactly
        # the rows that the part writes, whichever prep_samples the intermediate holds.
        relation = (
            f"(SELECT r.*, k.local_index FROM {counted} r JOIN (SELECT sequence_index, "
            "ROW_NUMBER() OVER (ORDER BY sequence_index) AS local_index "
            f"FROM {counted}) k USING (sequence_index))"
        )
        relation_params = [*counted_params, *counted_params]
    else:
        counted, counted_params = "read_parquet(?)", [source]
        relation = "(SELECT *, sequence_index AS local_index FROM read_parquet(?))"
        relation_params = [source]
    with published(out_dir) as (partial_dir,):
        with open_conn() as conn:
            apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
            (count,) = conn.execute(f"SELECT count(*) FROM {counted}", counted_params).fetchone()
            if count == 0:
                raise ValueError(f"no reads to write for prep_sample {prep_sample_idx}: {source}")
            rows_per_part = max(1, READ_PART_TARGET_BYTES // parquet_bytes_per_row(conn, source))
            partial_dir.mkdir(parents=True)
            parts = 0
            for lo in range(1, count + 1, rows_per_part):
                part = validate_parquet_path(partial_dir / f"part_{parts:05d}.parquet")
                conn.execute(
                    "COPY ( SELECT "
                    "  ?::BIGINT AS prep_sample_idx,"
                    "  local_index + ? - 1 AS sequence_idx,"
                    f"  read_id, sequence1, qual1, {mate_columns} "
                    f"FROM {relation} "
                    "WHERE local_index BETWEEN ? AND ? "
                    "ORDER BY sequence_idx ) "
                    f"TO '{part}' ({PARQUET_OPTS_AT_REST})",
                    [
                        prep_sample_idx,
                        sequence_idx_start,
                        *relation_params,
                        lo,
                        min(lo + rows_per_part - 1, count),
                    ],
                )
                parts += 1
            (written,) = conn.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(partial_dir / "part_*.parquet")]
            ).fetchone()
        if written != count:
            raise ValueError(
                f"wrote {written} reads across {parts} part(s) from a source of {count}: "
                "the local-index slicing dropped rows (is the index still dense?)"
            )
    return parts


def check_durable_start(durable: Path, start: int) -> None:
    """Raise unless the durable copy's lowest `sequence_idx` is `start`, the range
    start just minted or reused for its prep_sample. A copy can outlive its range: a
    reap that failed leaves it behind, and a prep_sample created again at the same
    explicit idx gets a new range."""
    with open_conn() as conn:
        (first,) = conn.execute(
            "SELECT min(sequence_idx) FROM read_parquet(?)", [parquet_source(durable)]
        ).fetchone()
    if first != start:
        raise ValueError(
            f"durable reads {durable} start at sequence_idx {first}, not at the range "
            f"start {start}: the copy is from another range; remove it and retry"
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


def link_read_parts(durable: Path, register_dir: Path, prep_sample_idx: int) -> None:
    """Hardlink a prep_sample's durable reads (`write_read_parts`) into `register_dir`,
    each part as `<prep_sample_idx>_<part>.parquet`. A durable copy written before
    reads were stored as parts is one file, linked as `<prep_sample_idx>.parquet`."""
    if durable.is_dir():
        for part in sorted(durable.glob("*.parquet")):
            hardlink(part, register_dir / f"{prep_sample_idx}_{part.name}")
    else:
        hardlink(durable, register_dir / f"{prep_sample_idx}.parquet")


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

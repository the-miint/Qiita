"""Shared Parquet helpers used across qiita services."""

import shutil
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow as pa
    import pyarrow.parquet as pq

# DuckDB COPY option sets for the Parquet qiita writes, one per kind of file. A writer
# picks the set for where its file ends up; there is no unqualified set to reach for.
#
#   PARQUET_OPTS_AT_REST       a file the data plane registers into DuckLake. Registration
#                              moves the writer's bytes into the lake without rewriting
#                              them, so the writer is the only place their compression is
#                              decided.
#   PARQUET_OPTS_TRANSFER      a file that leaves the job but not into the lake: an input a
#                              later workflow step reads, a file the CLI leaves on the
#                              user's disk.
#   PARQUET_OPTS_INTERMEDIATE  a file a later phase of the same job reads once and deletes.
#
# Single-sourced here because qiita-common is the one module both the compute orchestrator
# and the control plane depend on. The orchestrator (`qiita_compute_orchestrator.miint`)
# re-exports these and derives the chunked variants.
#
# ROW_GROUP_SIZE_BYTES '64MB' (all three sets) caps each row group by encoded size (on top
# of DuckDB's default row-count threshold) so a wide-row result flushes row groups at
# ~64 MB instead of buffering one giant group — sharper row-group predicate pushdown
# (tighter per-group min/max) and lower peak write memory. It requires
# `SET preserve_insertion_order=false` on the writing connection (DuckDB errors at bind
# time otherwise). It bounds a COPY whose query ends in ORDER BY as well, and that is what
# spreads an at-rest write across the connection's threads: the writer compresses each
# row group on one thread, so one oversized group would run a level-16 write on one core.


def _copy_options(codec: str, level: int | None = None) -> str:
    level_option = "" if level is None else f", COMPRESSION_LEVEL {level}"
    return (
        "FORMAT PARQUET, PARQUET_VERSION 'v2',"
        f" COMPRESSION '{codec}'{level_option}, ROW_GROUP_SIZE_BYTES '64MB'"
    )


# The codec, as its own constant rather than a literal inside the sets: a pyarrow
# `ParquetWriter` takes it directly, so the writers that bypass DuckDB name this instead of
# spelling it again. `ROW_GROUP_SIZE_BYTES` below exists for the same reason.
PARQUET_COMPRESSION: str = "zstd"

# The zstd level for data at rest, measured on DuckDB 1.5.5's Parquet writer. On one
# production long-read prep_sample it took sequence1 from 1.314 to 1.123 bits/base on disk
# (-14.6%); level 19 compressed the same at about half the write speed, and levels 4-12
# found fewer repeats in DNA than level 3. The cost is write CPU: ~6 MB/s per thread on DNA
# against ~350 MB/s at level 3. Decompression speed does not depend on the level.
PARQUET_COMPRESSION_LEVEL_AT_REST: int = 16
PARQUET_OPTS_AT_REST: str = _copy_options(PARQUET_COMPRESSION, PARQUET_COMPRESSION_LEVEL_AT_REST)

# zstd at DuckDB's default level: these files are read again but never kept, so the
# at-rest level's write cost buys nothing that lasts.
PARQUET_OPTS_TRANSFER: str = _copy_options(PARQUET_COMPRESSION)

# snappy decompresses faster than zstd at the cost of a larger file, which suits a file
# whose lifetime is "until the next phase reads it".
PARQUET_COMPRESSION_INTERMEDIATE: str = "snappy"
PARQUET_OPTS_INTERMEDIATE: str = _copy_options(PARQUET_COMPRESSION_INTERMEDIATE)

# The `ROW_GROUP_SIZE_BYTES '64MB'` cap above, as an int, for writers that size row
# groups themselves. DuckDB's MB is decimal (its MiB is binary), so this is 64,000,000;
# a test pins the two equal. Sizing by bytes (not a fixed row count) is what
# keeps row groups sane across qiita's varying row widths — a fixed row count large
# enough for narrow reads is far too big for wide rows.
ROW_GROUP_SIZE_BYTES: int = 64_000_000


class RowGroupBuffer:
    """Feeds a `pyarrow.parquet.ParquetWriter` one row group per `threshold` bytes of
    buffered Arrow data (default `ROW_GROUP_SIZE_BYTES`), rather than one per batch.

    A writer fed each incoming batch as it arrives writes one row group per batch. The
    data plane streams ~2048-row DuckDB chunks and a cursor yields fetch-sized ones, so
    that fragments a file into many small row groups: worse compression and worse
    row-group pruning. Buffering to the threshold writes fewer, larger groups, at a peak
    memory bounded by it. The size counted is the batches' in-memory `nbytes`;
    `ROW_GROUP_SIZE_BYTES` says why bytes rather than rows.

    The caller owns the writer: it is created before the first batch, so an empty input
    still produces a valid, typed Parquet, and the caller closes it after `flush()`.
    """

    def __init__(self, writer: pq.ParquetWriter, *, threshold: int = ROW_GROUP_SIZE_BYTES):
        self._writer = writer
        self._threshold = threshold
        self._buffered: list[pa.Table] = []
        self._buffered_bytes = 0

    def add(self, data: pa.Table | pa.RecordBatch) -> None:
        """Buffer `data`, writing the buffer as one row group once it reaches the
        threshold."""
        import pyarrow as pa  # noqa: PLC0415

        table = data if isinstance(data, pa.Table) else pa.Table.from_batches([data])
        self._buffered.append(table)
        self._buffered_bytes += table.nbytes
        if self._buffered_bytes >= self._threshold:
            self.flush()

    def flush(self) -> None:
        """Write whatever is buffered as one row group."""
        import pyarrow as pa  # noqa: PLC0415

        if self._buffered:
            self._writer.write_table(pa.concat_tables(self._buffered))
            self._buffered = []
            self._buffered_bytes = 0


def validate_parquet_path(path: Path) -> str:
    """Reject paths with characters that can't be safely string-interpolated
    into a DuckDB COPY statement. The COPY target is a SQL string literal
    so we can't bind it as a parameter; sanitize instead."""
    text = str(path)
    if "'" in text or "\\" in text or any(ord(c) < 0x20 for c in text):
        raise ValueError(f"Output path contains unsafe characters: {text}")
    return text


def parquet_source(path: Path) -> str:
    """The `read_parquet` argument for `path`: a Parquet file, or a directory whose
    `*.parquet` files are one data set's parts. Checked by `validate_parquet_path`, for
    the same SQL-literal reason."""
    return validate_parquet_path(path / "*.parquet" if path.is_dir() else path)


def remove_parquet_source(path: Path) -> None:
    """Remove `path`, a data set `parquet_source` reads: one Parquet file or a directory
    of parts. Raises FileNotFoundError when there is neither."""
    if path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink()

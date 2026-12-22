"""Split a stream of Arrow record batches into one Parquet file per value of an integer
key column, at a memory bounded by a byte budget rather than by the stream.

Lives at the sibling level (not inside `jobs/`) for the reason `read_staging` does: every
non-dunder file under `jobs/` must export an `Inputs` model and an `execute` coroutine.

A job uses it where one `ORDER BY <key>` (or DuckDB's `COPY … (PARTITION_BY (<key>))`)
over the whole input would cluster rows by key: each job's module says what those ran
out of memory on.
"""

from __future__ import annotations

import resource
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from qiita_common.parquet import PARQUET_COMPRESSION_INTERMEDIATE, RowGroupBuffer

# Open files beyond the split's own, for what else the process holds while they are
# open: DuckDB's spill files, a data-plane stream, logs. Not measured.
OPEN_FILE_HEADROOM = 256


def raise_open_file_limit(needed: int) -> None:
    """Raise this process's soft open-file limit to `needed`; raise when the hard limit
    is below it."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= needed:
        return
    if hard != resource.RLIM_INFINITY and hard < needed:
        raise RuntimeError(f"the split needs {needed} open files; the hard limit is {hard}")
    resource.setrlimit(resource.RLIMIT_NOFILE, (needed, hard))


def split_by_key(
    reader: pa.RecordBatchReader,
    key: str,
    path_for: Callable[[int], Path],
    *,
    max_keys: int,
    buffer_bytes: int,
    keep_key: bool,
) -> dict[int, tuple[Path, int]]:
    """Append each batch's rows to the Parquet file `path_for(value)` of their `key`
    value, and return `{value: (path, rows)}` for every value seen. A file holds its
    value's rows in stream order; `keep_key` says whether the `key` column is written.

    Each value's rows are buffered (`RowGroupBuffer`) up to `buffer_bytes // max_keys`
    before they are written as a row group, so the buffers hold at most `buffer_bytes`
    when no more than `max_keys` values occur, plus the batch being split. The files are
    snappy (`PARQUET_COMPRESSION_INTERMEDIATE`). The open-file limit is raised to
    `max_keys + OPEN_FILE_HEADROOM` first. A stream with no rows writes no file.

    The caller closes `reader` after this returns or raises."""
    raise_open_file_limit(max_keys + OPEN_FILE_HEADROOM)
    columns = [name for name in reader.schema.names if keep_key or name != key]
    schema = pa.schema([reader.schema.field(name) for name in columns])
    threshold = max(1, buffer_bytes // max_keys)
    writers: dict[int, tuple[Path, pq.ParquetWriter, RowGroupBuffer]] = {}
    rows: dict[int, int] = {}
    try:
        for batch in reader:
            order = pc.sort_indices(batch.column(key))
            runs = pc.run_end_encode(batch.column(key).take(order))
            kept = batch.select(columns)
            start = 0
            for value, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist(), strict=True):
                if value not in writers:
                    path = path_for(value)
                    writer = pq.ParquetWriter(
                        path, schema, compression=PARQUET_COMPRESSION_INTERMEDIATE
                    )
                    writers[value] = (path, writer, RowGroupBuffer(writer, threshold=threshold))
                    rows[value] = 0
                # `take` copies, so a buffered value does not hold the whole batch.
                writers[value][2].add(kept.take(order.slice(start, end - start)))
                rows[value] += end - start
                start = end
        for _, _, buffer in writers.values():
            buffer.flush()
    finally:
        for _, writer, _ in writers.values():
            writer.close()
    return {value: (path, rows[value]) for value, (path, _, _) in writers.items()}

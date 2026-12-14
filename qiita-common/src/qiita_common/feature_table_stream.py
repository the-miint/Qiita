"""The `POST /feature-table` answer on the wire: one Arrow IPC stream, written by the
control plane and read by its clients.

A row per stored value carries, for a method whose features are sequences (an ASV), its
feature's sequence, length and md5 (`SEQUENCE_FIELDS`), and, when the request named a
reference, its lineage under it: one column per rank (`RANK_COLUMNS`), with its
`d__`/`p__`/… prefix, NULL where the reference does not classify it. A method whose
features are reference genomes (sylph) has no sequence columns. The table's
columns (`FeatureTableSamples`) and its row count ride as JSON in the schema's metadata,
so they arrive before the first row and include a processed sample with no values.

**A short answer is caught by the row count.** A stream cut between two batches still
parses, as a shorter table, so `read_feature_table` checks the rows it got against
`ROWS_METADATA_KEY`.
"""

from __future__ import annotations

import io
from collections.abc import Iterator

import pyarrow as pa

from qiita_common.models.feature_table import FeatureTableSamples
from qiita_common.taxonomy import RANK_COLUMNS

FEATURE_TABLE_MEDIA_TYPE = "application/vnd.apache.arrow.stream"
SAMPLES_METADATA_KEY = b"qiita:feature-table"
ROWS_METADATA_KEY = b"qiita:rows"

# Dictionary-encoded names: each sample and feature id, and each feature's sequence and
# md5, is sent once, and each row carries small integer codes and its value. Plain
# strings would repeat them per observation, making the stream larger than a dense TSV.
_NAME = pa.dictionary(pa.int32(), pa.string())
STREAM_SCHEMA = pa.schema(
    [
        ("sample", _NAME),
        ("feature", _NAME),
        ("value", pa.float64()),
    ]
)
# Each feature's sequence, for a method whose features are sequences.
SEQUENCE_FIELDS = (
    pa.field("sequence", _NAME),
    pa.field("length", pa.int32()),
    pa.field("md5", _NAME),
)


class FeatureTableCutShort(ValueError):
    """A feature-table answer that ended before the rows it states."""


def stream_schema(samples: FeatureTableSamples, rows: int, *, carries_sequences: bool) -> pa.Schema:
    """`STREAM_SCHEMA`, with `SEQUENCE_FIELDS` when it `carries_sequences` and a
    column per rank when `samples` names a reference, carrying the table's columns and
    its row count."""
    schema = STREAM_SCHEMA
    if carries_sequences:
        schema = pa.schema([*schema, *SEQUENCE_FIELDS])
    if samples.taxonomy is not None:
        schema = pa.schema([*schema, *(pa.field(rank, _NAME) for rank in RANK_COLUMNS)])
    return schema.with_metadata(
        {SAMPLES_METADATA_KEY: samples.model_dump_json(), ROWS_METADATA_KEY: str(rows)}
    )


class _Pending(io.RawIOBase):
    """A write-only sink that hands back what was written since the last `take`."""

    def __init__(self) -> None:
        self._parts: list[bytes] = []

    def writable(self) -> bool:
        return True

    def write(self, b) -> int:
        self._parts.append(bytes(b))
        return len(b)

    def take(self) -> bytes:
        out = b"".join(self._parts)
        self._parts.clear()
        return out


def ipc_chunks(schema: pa.Schema, batches: Iterator[pa.RecordBatch]) -> Iterator[bytes]:
    """`batches` as an Arrow IPC stream, yielded as it is written. A failure part-way
    raises out of here and ends the response early."""
    sink = _Pending()
    writer = pa.ipc.new_stream(sink, schema)
    yield sink.take()
    for batch in batches:
        writer.write_batch(batch)
        yield sink.take()
    writer.close()
    yield sink.take()


def read_feature_table(body: bytes) -> tuple[FeatureTableSamples, pa.Table]:
    """A feature-table answer's columns and rows, refused when it holds a different
    number of rows than it states."""
    reader = pa.ipc.open_stream(body)
    metadata = reader.schema.metadata or {}
    if SAMPLES_METADATA_KEY not in metadata or ROWS_METADATA_KEY not in metadata:
        raise ValueError("the answer's schema carries no feature-table columns")
    samples = FeatureTableSamples.model_validate_json(metadata[SAMPLES_METADATA_KEY])
    stated = int(metadata[ROWS_METADATA_KEY])
    rows = reader.read_all()
    if rows.num_rows < stated:
        raise FeatureTableCutShort(
            f"the feature table answer ended after {rows.num_rows} of the {stated} rows it"
            " states; it was cut short in transit, so request it again"
        )
    if rows.num_rows > stated:
        raise ValueError(f"the feature table answer holds {rows.num_rows} rows but states {stated}")
    return samples, rows

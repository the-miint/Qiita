"""The feature-table answer's wire format: what it carries, and how a reader knows it is
whole."""

import hashlib
from typing import get_args

import pyarrow as pa
import pytest

from qiita_common.feature_table_stream import (
    STREAM_SCHEMA,
    FeatureTableCutShort,
    ipc_chunks,
    read_feature_table,
    stream_schema,
)
from qiita_common.models.feature_table import (
    FEATURE_TABLE_VALUE_UNIT,
    FeatureTableSamples,
    FeatureTableValueKind,
)

_SAMPLES = FeatureTableSamples(
    method="amplicon",
    value_kind="count",
    parameters={"trim": 150},
    samples=[{"export_id": "QM1", "biosample": "QB1"}, {"export_id": "QM2", "biosample": "QB2"}],
)
_SEQUENCES = pa.array(["ACGT", "TTTTT"])


def _batch(schema, codes):
    """Rows coded against dictionaries shared by every batch, as the server writes them."""
    samples = pa.array([c % 2 for c in codes], pa.int32())
    features = pa.array(codes, pa.int32())
    return pa.RecordBatch.from_arrays(
        [
            pa.DictionaryArray.from_arrays(samples, pa.array(["QM1", "QM2"])),
            pa.DictionaryArray.from_arrays(features, pa.array(["QF1", "QF2"])),
            pa.array([1.0] * len(codes)),
            pa.DictionaryArray.from_arrays(features, _SEQUENCES),
            pa.array([4, 5], pa.int32()).take(features),
            pa.DictionaryArray.from_arrays(
                features, pa.array([hashlib.md5(s.encode()).hexdigest() for s in ("ACGT", "TTTTT")])
            ),
        ],
        schema=schema,
    )


def test_the_columns_and_rows_round_trip():
    schema = stream_schema(_SAMPLES, rows=2, carries_sequences=True)
    samples, rows = read_feature_table(b"".join(ipc_chunks(schema, iter([_batch(schema, [0, 1])]))))
    assert samples == _SAMPLES
    assert rows.column("sequence").to_pylist() == ["ACGT", "TTTTT"]


def test_each_dictionary_is_written_once_across_batches():
    """Batches that share a dictionary carry codes only after the first: the stream for
    three batches is the stream for one plus two batches of codes, not three copies of
    every sequence."""
    schema = stream_schema(_SAMPLES, rows=6, carries_sequences=True)
    one = b"".join(ipc_chunks(schema, iter([_batch(schema, [0, 1])])))
    three = b"".join(ipc_chunks(schema, iter([_batch(schema, [0, 1])] * 3)))
    reader = pa.ipc.open_stream(three)
    reader.read_all()
    assert reader.stats.num_dictionary_batches == 4  # sample, feature, sequence, md5
    assert reader.stats.num_dictionary_deltas == 0
    assert reader.stats.num_replaced_dictionaries == 0
    assert len(three) < 2 * len(one)


def test_a_stream_cut_part_way_is_refused_not_read_short():
    """A failure while streaming raises out of the writer; what had arrived still parses
    as a table, so the stated row count is what refuses it."""
    schema = stream_schema(_SAMPLES, rows=4, carries_sequences=True)

    def failing():
        yield _batch(schema, [0, 1])
        raise RuntimeError("the lake read failed")

    arrived = []
    with pytest.raises(RuntimeError, match="lake read failed"):
        for chunk in ipc_chunks(schema, failing()):
            arrived.append(chunk)
    with pytest.raises(FeatureTableCutShort, match="ended after 2 of the 4 rows"):
        read_feature_table(b"".join(arrived))


def test_a_stream_without_the_columns_is_refused():
    with pytest.raises(ValueError, match="carries no feature-table columns"):
        read_feature_table(b"".join(ipc_chunks(STREAM_SCHEMA, iter(()))))


def test_a_stream_holding_more_rows_than_it_states_is_refused():
    schema = stream_schema(_SAMPLES, rows=1, carries_sequences=True)
    with pytest.raises(ValueError, match="holds 2 rows but states 1"):
        read_feature_table(b"".join(ipc_chunks(schema, iter([_batch(schema, [0, 1])]))))


def test_a_named_reference_adds_a_column_per_rank():
    from qiita_common.models.reference import ReferenceHandle
    from qiita_common.taxonomy import RANK_COLUMNS

    plain = stream_schema(_SAMPLES, rows=0, carries_sequences=True)
    classified = stream_schema(
        _SAMPLES.model_copy(update={"taxonomy": ReferenceHandle(name="silva", version="1")}),
        rows=0,
        carries_sequences=True,
    )
    assert classified.names == [*plain.names, *RANK_COLUMNS]
    assert all(pa.types.is_dictionary(classified.field(r).type) for r in RANK_COLUMNS)


def test_every_value_kind_has_a_unit():
    assert set(FEATURE_TABLE_VALUE_UNIT) == set(get_args(FeatureTableValueKind))

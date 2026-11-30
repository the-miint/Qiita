"""The stored-value feature table's COO: public names only, nothing densified. The
fixture runs are amplicon."""

import hashlib

import pyarrow as pa
import pytest
from qiita_common.flight_stream import StreamRowCountMismatch
from qiita_common.models.feature_table import FeatureTableSample

from qiita_control_plane.stored_feature_table import (
    SOURCES,
    STREAM_SCHEMA,
    Cohort,
    ProcessedSample,
    ReadSkewError,
    StagedTable,
    ipc_chunks,
    open_feature_table,
    stream_schema,
)


def _reader(table: pa.Table) -> pa.RecordBatchReader:
    return pa.RecordBatchReader.from_batches(table.schema, table.to_batches())


def stream(cohort, values, sequences, labels) -> bytes:
    """The answer's bytes, as the route streams them."""
    staged = StagedTable(cohort)
    try:
        staged.read(_reader(values), _reader(sequences))
        staged.relabel(labels)
    except BaseException:
        staged.close()
        raise
    return b"".join(staged.chunks())


def build_coo(cohort, values, sequences, labels):
    """The stream's values `(sample, feature, value)` and its distinct features."""
    with open_feature_table(stream(cohort, values, sequences, labels)) as (_, reader):
        rows = reader.read_all()
    features = rows.select(["feature", "sequence", "length", "md5"]).cast(
        pa.schema(
            [
                ("feature", pa.string()),
                ("sequence", pa.string()),
                ("length", pa.int32()),
                ("md5", pa.string()),
            ]
        )
    )
    distinct = {tuple(r.values()): r for r in features.to_pylist()}.values()
    return rows.select(["sample", "feature", "value"]), pa.Table.from_pylist(
        list(distinct), schema=features.schema
    )


def _cohort(*names):
    """Processed samples (run 7, prep_sample i) named `names` in order."""
    return Cohort(
        source=SOURCES["amplicon"],
        runs=[7],
        parameters={"trim": 150, "orient_primer": False},
        samples=[
            ProcessedSample(
                processing_idx=7,
                prep_sample_idx=i,
                column=FeatureTableSample(export_id=n, biosample=f"QB{i}"),
            )
            for i, n in enumerate(names, start=1)
        ],
    )


def _membership(rows):
    return pa.table(
        {
            "prep_sample_idx": pa.array([r[0] for r in rows], pa.int64()),
            "processing_idx": pa.array([7] * len(rows), pa.int64()),
            "feature_idx": pa.array([r[1] for r in rows], pa.int64()),
            "count": pa.array([r[2] for r in rows], pa.int64()),
        }
    )


def _sequences(rows):
    """amplicon_sequence: one row per feature_idx, its bytes stored inline."""
    return pa.table(
        {
            "feature_idx": pa.array([r[0] for r in rows], pa.int64()),
            "sequence_length_bp": pa.array([len(r[1]) for r in rows], pa.int64()),
            "sequence": pa.array([r[1] for r in rows], pa.string()),
        }
    )


def _labels(rows):
    """exported-feature mint response: (feature_idx, export_feature_id)."""
    return pa.table(
        {
            "feature_idx": pa.array([r[0] for r in rows], pa.int64()),
            "export_feature_id": pa.array([r[1] for r in rows], pa.string()),
        }
    )


def md5(s):
    return hashlib.md5(s.encode()).hexdigest()


def test_counts_are_sparse_and_named_by_column_and_handle():
    values, features = build_coo(
        _cohort("QM1", "QM2"),
        _membership([(1, 10, 5), (2, 20, 3)]),
        _sequences([(10, "ACGTACGT"), (20, "TTTT")]),
        _labels([(10, "QF10"), (20, "QF20")]),
    )
    # One row per observation: no zero for QM1 x TTTT or QM2 x ACGTACGT.
    assert sorted(values.to_pylist(), key=lambda r: r["sample"]) == [
        {"sample": "QM1", "feature": "QF10", "value": 5.0},
        {"sample": "QM2", "feature": "QF20", "value": 3.0},
    ]
    # The feature companion maps the handle to its sequence and reproducible md5.
    assert sorted(features.to_pylist(), key=lambda r: r["sequence"]) == [
        {"feature": "QF10", "sequence": "ACGTACGT", "length": 8, "md5": md5("ACGTACGT")},
        {"feature": "QF20", "sequence": "TTTT", "length": 4, "md5": md5("TTTT")},
    ]


def test_no_internal_identifier_reaches_the_output():
    table, features = build_coo(
        _cohort("QM1"),
        _membership([(1, 10, 5)]),
        _sequences([(10, "ACGT")]),
        _labels([(10, "QF10")]),
    )
    with open_feature_table(
        stream(
            _cohort("QM1"),
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
        )
    ) as (_, reader):
        reader.read_all()
    assert reader.schema.names == ["sample", "feature", "value", "sequence", "length", "md5"]
    # Names, sequences and md5s travel once, as dictionaries; rows carry codes.
    assert all(
        pa.types.is_dictionary(reader.schema.field(c).type)
        for c in ("sample", "feature", "sequence", "md5")
    )


def test_a_value_of_a_prep_sample_outside_the_cohort_is_dropped():
    # The data plane filters runs and prep_samples as independent lists, so a row for a
    # pair the cohort does not hold can arrive; it is dropped before the relabel, and the
    # cohort's own values are kept.
    values, _ = build_coo(
        _cohort("QM1"),
        _membership([(1, 10, 3), (2, 10, 5)]),
        _sequences([(10, "ACGT")]),
        _labels([(10, "QF10")]),
    )
    assert values.column("sample").to_pylist() == ["QM1"]
    assert values.column("value").to_pylist() == [3.0]


def test_a_repeated_value_is_refused_not_summed():
    # One value per (processed sample, feature): a repeat would double a count silently.
    with pytest.raises(ValueError, match="repeat a processed sample and feature"):
        build_coo(
            _cohort("QM1"),
            _membership([(1, 10, 3), (1, 10, 3)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
        )


def test_a_feature_without_a_handle_is_refused():
    # A counted feature the mint did not name carries a NULL feature_id — the same relabel
    # check as the OGU table, now that the handle is minted rather than the sequence md5.
    with pytest.raises(ValueError, match="NULL feature_id"):
        build_coo(
            _cohort("QM1"),
            _membership([(1, 99, 5)]),
            _sequences([(99, "ACGT")]),
            _labels([(10, "QF10")]),
        )


def test_the_columns_ride_in_the_schema_metadata():
    """The table's columns arrive before the first row, and a processed sample with no
    values (QM2) is still a column."""
    with open_feature_table(
        stream(
            _cohort("QM1", "QM2"),
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
        )
    ) as (samples, reader):
        rows = reader.read_all()
    assert samples.method == "amplicon"
    assert samples.parameters == {"trim": 150, "orient_primer": False}
    assert [s.export_id for s in samples.samples] == ["QM1", "QM2"]
    assert rows.column("sample").to_pylist() == ["QM1"]


def test_a_stream_without_the_columns_is_refused():
    with (
        pytest.raises(ValueError, match="carries no feature-table columns"),
        open_feature_table(b"".join(ipc_chunks(STREAM_SCHEMA, iter(())))),
    ):
        pass


def test_a_value_whose_feature_the_sequences_read_missed_is_a_read_skew():
    # The values and sequences are two reads; a feature in one and not the other means
    # the lake changed between them, which a retry reads again.
    with pytest.raises(ReadSkewError, match="no sequence row"):
        stream(
            _cohort("QM1"),
            _membership([(1, 10, 5)]),
            _sequences([]),
            _labels([(10, "QF10")]),
        )


def _row(schema, sample, feature):
    def coded(name):
        return pa.DictionaryArray.from_arrays(pa.array([0], pa.int32()), pa.array([name]))

    return pa.RecordBatch.from_arrays(
        [
            coded(sample),
            coded(feature),
            pa.array([1.0]),
            coded("ACGT"),
            pa.array([4], pa.int32()),
            coded(md5("ACGT")),
        ],
        schema=schema,
    )


def test_a_stream_cut_part_way_is_a_failed_read_not_a_short_table():
    """A failure while streaming raises out of the writer; what had arrived still parses,
    so the reader's row check against the stated count is what refuses it."""
    schema = stream_schema(_cohort("QM1", "QM2"), rows=2)

    def failing():
        yield _row(schema, "QM1", "QF10")
        raise RuntimeError("the lake read failed")

    arrived = []
    with pytest.raises(RuntimeError, match="lake read failed"):
        for chunk in ipc_chunks(schema, failing()):
            arrived.append(chunk)
    with (
        pytest.raises(StreamRowCountMismatch),
        open_feature_table(b"".join(arrived)) as (_, reader),
    ):
        reader.read_all()
    whole = b"".join(
        ipc_chunks(schema, iter([_row(schema, "QM1", "QF10"), _row(schema, "QM2", "QF10")]))
    )
    with open_feature_table(whole) as (_, reader):
        assert reader.read_all().num_rows == 2


async def test_features_are_named_by_the_methods_own_mint():
    """Which kind of handle names a method's features is the method's: the relabel mints
    through `Source.mint`, not a mint of its own choosing."""
    import dataclasses

    from qiita_control_plane.stored_feature_table import mint_feature_labels

    asked = []

    async def mint(pool, *, feature_idx, created_by_idx):
        asked.append((feature_idx, created_by_idx))
        return {f: f"QF{f}" for f in feature_idx}

    source = dataclasses.replace(SOURCES["amplicon"], mint=mint)
    labels = await mint_feature_labels(None, source=source, created_by_idx=5, feature_idx=[3, 9])
    assert asked == [([3, 9], 5)]
    assert labels.to_pylist() == [
        {"feature_idx": 3, "export_feature_id": "QF3"},
        {"feature_idx": 9, "export_feature_id": "QF9"},
    ]

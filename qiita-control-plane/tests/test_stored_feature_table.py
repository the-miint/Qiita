"""The stored-value feature table's COO: public names only, nothing densified. The
fixture runs are amplicon."""

import contextlib
import dataclasses
import hashlib

import pyarrow as pa
import pytest
from qiita_common.auth_constants import MAX_NAME_LENGTH, MAX_VERSION_LENGTH
from qiita_common.feature_table_stream import read_feature_table
from qiita_common.models.feature_table import FeatureTableSample
from qiita_common.models.reference import ReferenceHandle
from qiita_common.taxonomy import RANK_COLUMNS

from qiita_control_plane.stored_feature_table import (
    SOURCES,
    Cohort,
    ProcessedSample,
    ReadSkewError,
    ReferenceTaxonomyError,
    StagedTable,
    StoredDataError,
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
    _, rows = read_feature_table(stream(cohort, values, sequences, labels))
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
    _, rows = read_feature_table(
        stream(
            _cohort("QM1"),
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
        )
    )
    assert rows.schema.names == ["sample", "feature", "value", "sequence", "length", "md5"]
    # Names, sequences and md5s travel as dictionaries; rows carry codes.
    assert all(
        pa.types.is_dictionary(rows.schema.field(c).type)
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
    samples, rows = read_feature_table(
        stream(
            _cohort("QM1", "QM2"),
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
        )
    )
    assert samples.method == "amplicon"
    assert samples.parameters == {"trim": 150, "orient_primer": False}
    assert [s.export_id for s in samples.samples] == ["QM1", "QM2"]
    assert rows.column("sample").to_pylist() == ["QM1"]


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


def test_a_feature_with_two_sequence_rows_is_a_stored_data_fault_not_a_read_skew():
    # A retry would fail the same way, so it is not answered as one.
    with pytest.raises(StoredDataError, match="more than one sequence row"):
        stream(
            _cohort("QM1"),
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT"), (10, "ACGT")]),
            _labels([(10, "QF10")]),
        )


@pytest.mark.parametrize("sequence", [None, ""])
def test_a_feature_whose_stored_row_has_no_sequence_is_refused_before_the_mint(sequence):
    # A retry reads the same row, so it is a stored-data fault, not a read skew.
    sequences = _sequences([(10, "ACGT")]).set_column(
        2, "sequence", pa.array([sequence], pa.string())
    )
    staged = StagedTable(_cohort("QM1"))
    try:
        with pytest.raises(StoredDataError, match="with no sequence"):
            staged.read(_reader(_membership([(1, 10, 5)])), _reader(sequences))
    finally:
        staged.close()


def test_only_the_tables_features_are_named_and_carried():
    """The sequences read is scoped by runs and prep_samples as independent lists, so it
    can return a feature no cohort value names (20, held by a pair outside the cohort).
    That feature is neither minted nor carried in the stream's dictionaries."""
    staged = StagedTable(_cohort("QM1"))
    try:
        to_name = staged.read(
            _reader(_membership([(1, 10, 5), (2, 20, 7)])),
            _reader(_sequences([(10, "ACGT"), (20, "TTTT")])),
        )
        assert to_name == [10]
        staged.relabel(_labels([(10, "QF10")]))
        body = b"".join(staged.chunks())
    except BaseException:
        staged.close()
        raise
    _, rows = read_feature_table(body)
    assert rows.column("sequence").chunk(0).dictionary.to_pylist() == ["ACGT"]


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


def _taxonomy(rows):
    """A reference_taxonomy answer: (feature_idx, <unprefixed ranks>)."""
    cols = {"feature_idx": pa.array([r[0] for r in rows], pa.int64())}
    for i, rank in enumerate(RANK_COLUMNS, start=1):
        cols[rank] = pa.array([r[i] for r in rows], pa.string())
    return pa.table(cols)


def classified(membership, sequences, labels, taxonomy, *names):
    """The stream for a cohort named `names`, under a reference whose lineage is
    `taxonomy` (a table, or a list of them read as successive chunks), as the route
    streams it."""
    taxonomy = taxonomy if isinstance(taxonomy, list) else [taxonomy]
    cohort = dataclasses.replace(
        _cohort(*names), taxonomy=ReferenceHandle(name="a-reference", version="1.0")
    )
    staged = StagedTable(cohort)
    try:
        staged.read(_reader(membership), _reader(sequences))
        staged.read_taxonomy(contextlib.nullcontext(_reader(t)) for t in taxonomy)
        staged.relabel(labels)
    except BaseException:
        staged.close()
        raise
    return read_feature_table(b"".join(staged.chunks()))


def test_each_row_carries_its_features_lineage_with_rank_prefixes_restored():
    samples, rows = classified(
        _membership([(1, 10, 5)]),
        _sequences([(10, "ACGT")]),
        _labels([(10, "QF10")]),
        _taxonomy([(10, "Bacteria", "Bacillota", None, None, None, None, None, None)]),
        "QM1",
    )
    assert samples.taxonomy == ReferenceHandle(name="a-reference", version="1.0")
    row = rows.to_pylist()[0]
    assert row["feature"] == "QF10"
    # Prefixes restored; an unresolved rank stays NULL, not a bare "c__".
    assert row["domain"] == "d__Bacteria"
    assert row["phylum"] == "p__Bacillota"
    assert row["class"] is None


def test_a_feature_the_reference_does_not_classify_keeps_its_rows():
    # A feature (20) with no taxonomy row survives with all-NULL ranks: the lineage is
    # joined to the table's features, never used to filter them.
    _, rows = classified(
        _membership([(1, 10, 5), (1, 20, 2)]),
        _sequences([(10, "ACGT"), (20, "TTTT")]),
        _labels([(10, "QF10"), (20, "QF20")]),
        _taxonomy([(10, "Bacteria", None, None, None, None, None, None, None)]),
        "QM1",
    )
    by_feature = {r["feature"]: r for r in rows.to_pylist()}
    assert by_feature["QF20"]["domain"] is None
    assert by_feature["QF10"]["domain"] == "d__Bacteria"


def test_a_reference_with_two_rows_for_one_feature_is_refused():
    # Two rows would fan the feature into disagreeing lineages, so it fails loud, as the
    # genome axis does, and before anything is minted.
    with pytest.raises(ReferenceTaxonomyError, match="more than one row"):
        classified(
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
            _taxonomy(
                [
                    (10, "Bacteria", None, None, None, None, None, None, None),
                    (10, "Archaea", None, None, None, None, None, None, None),
                ]
            ),
            "QM1",
        )


@pytest.mark.parametrize(
    ("field", "cap"), [("name", MAX_NAME_LENGTH), ("version", MAX_VERSION_LENGTH)]
)
def test_a_reference_handle_is_bounded_like_the_reference_it_names(field, cap):
    from pydantic import ValidationError

    handle = {"name": "a-reference", "version": "1"}
    assert getattr(ReferenceHandle(**{**handle, field: "x" * cap}), field) == "x" * cap
    with pytest.raises(ValidationError):
        ReferenceHandle(**{**handle, field: "x" * (cap + 1)})


def test_a_lineage_read_in_chunks_is_one_lineage():
    _, rows = classified(
        _membership([(1, 10, 5), (1, 20, 2)]),
        _sequences([(10, "ACGT"), (20, "TTTT")]),
        _labels([(10, "QF10"), (20, "QF20")]),
        [
            _taxonomy([(10, "Bacteria", None, None, None, None, None, None, None)]),
            _taxonomy([(20, "Archaea", None, None, None, None, None, None, None)]),
        ],
        "QM1",
    )
    assert {r["feature"]: r["domain"] for r in rows.to_pylist()} == {
        "QF10": "d__Bacteria",
        "QF20": "d__Archaea",
    }


def test_a_feature_repeated_across_chunks_is_refused():
    row = (10, "Bacteria", None, None, None, None, None, None, None)
    with pytest.raises(ReferenceTaxonomyError, match="more than one row"):
        classified(
            _membership([(1, 10, 5)]),
            _sequences([(10, "ACGT")]),
            _labels([(10, "QF10")]),
            [_taxonomy([row]), _taxonomy([row])],
            "QM1",
        )

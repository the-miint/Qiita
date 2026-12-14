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
        value_kind="count",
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


# ---------------------------------------------------------------------------
# sylph-profile: rows are reference genomes, values are abundances, no sequences
# ---------------------------------------------------------------------------


def _sylph_cohort(*names, value_kind="taxonomic_abundance", taxonomy=None):
    """Processed samples (sylph run 8, prep_sample i) named `names` in order."""
    return Cohort(
        source=SOURCES["sylph-profile"],
        value_kind=value_kind,
        runs=[8],
        parameters={"sylph_reference": ReferenceHandle(name="wol", version="3")},
        samples=[
            ProcessedSample(
                processing_idx=8,
                prep_sample_idx=i,
                column=FeatureTableSample(export_id=n, biosample=f"QB{i}"),
            )
            for i, n in enumerate(names, start=1)
        ],
        taxonomy=taxonomy,
    )


def _profile(rows):
    """sylph_profile rows: (prep_sample_idx, genome_idx, taxonomic, sequence)."""
    n = len(rows)
    return pa.table(
        {
            "prep_sample_idx": pa.array([r[0] for r in rows], pa.int64()),
            "processing_idx": pa.array([8] * n, pa.int64()),
            "genome_idx": pa.array([r[1] for r in rows], pa.int64()),
            "sequence_abundance": pa.array([r[3] for r in rows], pa.float64()),
            "taxonomic_abundance": pa.array([r[2] for r in rows], pa.float64()),
            "adjusted_ani": pa.array([99.0] * n, pa.float64()),
            "naive_ani": pa.array([98.0] * n, pa.float64()),
            "eff_cov": pa.array([1.5] * n, pa.float64()),
            "kmers_reassigned": pa.array([None] * n, pa.int64()),
        }
    )


def _genome_labels(rows):
    """mint_genome_features response: (genome_idx, export_feature_id)."""
    return pa.table(
        {
            "genome_idx": pa.array([r[0] for r in rows], pa.int64()),
            "export_feature_id": pa.array([r[1] for r in rows], pa.string()),
        }
    )


def _members(rows):
    """fetch_genome_members rows: (feature_idx, genome_idx)."""
    return [{"feature_idx": f, "genome_idx": g} for f, g in rows]


def sylph_stream(cohort, profile, labels, members=None, taxonomy=None):
    """The answer for a sylph cohort, as the route stages it: values, then (under a
    reference) the genomes' members and their lineage, then the relabel."""
    staged = StagedTable(cohort)
    try:
        genomes = staged.read(_reader(profile), None)
        if members is not None:
            features = staged.stage_members(members)
            staged.read_taxonomy([contextlib.nullcontext(_reader(taxonomy))] if features else [])
        staged.relabel(labels)
    except BaseException:
        staged.close()
        raise
    return genomes, read_feature_table(b"".join(staged.chunks()))


def test_sylph_rows_are_genomes_named_by_their_handle_with_no_sequence():
    genomes, (samples, rows) = sylph_stream(
        _sylph_cohort("QM1", "QM2"),
        _profile([(1, 100, 60.0, 30.0), (1, 200, 40.0, 26.0), (2, 100, 100.0, 56.0)]),
        _genome_labels([(100, "GCF_000001.1"), (200, "QF200")]),
    )
    # The mint is asked for the genomes, the keys of a sylph row.
    assert sorted(genomes) == [100, 200]
    assert samples.method == "sylph-profile"
    assert samples.value_kind == "taxonomic_abundance"
    assert rows.schema.names == ["sample", "feature", "value"]
    assert sorted(rows.to_pylist(), key=lambda r: (r["sample"], r["feature"])) == [
        {"sample": "QM1", "feature": "GCF_000001.1", "value": 60.0},
        {"sample": "QM1", "feature": "QF200", "value": 40.0},
        {"sample": "QM2", "feature": "GCF_000001.1", "value": 100.0},
    ]


def test_sylph_value_kind_picks_the_column():
    _, (samples, rows) = sylph_stream(
        _sylph_cohort("QM1", value_kind="sequence_abundance"),
        _profile([(1, 100, 60.0, 30.0)]),
        _genome_labels([(100, "QF100")]),
    )
    assert samples.value_kind == "sequence_abundance"
    assert rows.column("value").to_pylist() == [30.0]


def test_sylph_values_are_read_without_sequences():
    staged = StagedTable(_sylph_cohort("QM1"))
    try:
        with pytest.raises(RuntimeError, match="read without their features' sequences"):
            staged.read(_reader(_profile([(1, 100, 60.0, 30.0)])), _reader(_sequences([])))
    finally:
        staged.close()


def test_amplicon_values_are_not_read_without_sequences():
    staged = StagedTable(_cohort("QM1"))
    try:
        with pytest.raises(RuntimeError, match="read with their features' sequences"):
            staged.read(_reader(_membership([(1, 10, 5)])), None)
    finally:
        staged.close()


def test_a_genome_without_a_handle_is_refused():
    with pytest.raises(ValueError, match="name a genome with no public handle"):
        sylph_stream(
            _sylph_cohort("QM1"),
            _profile([(1, 100, 60.0, 30.0), (1, 200, 40.0, 26.0)]),
            _genome_labels([(100, "QF100")]),
        )


def test_a_genomes_lineage_is_its_representative_members():
    # Genome 100's members are features 10 and 11; the lowest classified member (10)
    # speaks for it. Genome 200 has no member in the reference: it keeps its row, with
    # NULL ranks.
    _, (_, rows) = sylph_stream(
        _sylph_cohort("QM1", taxonomy=ReferenceHandle(name="wol", version="3")),
        _profile([(1, 100, 60.0, 30.0), (1, 200, 40.0, 26.0)]),
        _genome_labels([(100, "QF100"), (200, "QF200")]),
        members=_members([(10, 100), (11, 100)]),
        taxonomy=_taxonomy(
            [
                (10, "Bacteria", "Bacillota", None, None, None, None, None, None),
                (11, "Archaea", None, None, None, None, None, None, None),
            ]
        ),
    )
    by_genome = {r["feature"]: r for r in rows.to_pylist()}
    assert by_genome["QF100"]["domain"] == "d__Bacteria"
    assert by_genome["QF100"]["phylum"] == "p__Bacillota"
    assert by_genome["QF200"]["domain"] is None


def test_a_lineage_with_no_member_in_the_reference_is_null_ranks():
    _, (_, rows) = sylph_stream(
        _sylph_cohort("QM1", taxonomy=ReferenceHandle(name="wol", version="3")),
        _profile([(1, 100, 60.0, 30.0)]),
        _genome_labels([(100, "QF100")]),
        members=_members([]),
    )
    [row] = rows.to_pylist()
    assert row["feature"] == "QF100"
    assert all(row[r] is None for r in RANK_COLUMNS)


async def test_genomes_are_named_by_the_genome_mint():
    from qiita_control_plane.stored_feature_table import mint_feature_labels

    asked = []

    async def mint(pool, *, genome_idx, created_by_idx):
        asked.append((genome_idx, created_by_idx))
        return {g: f"QF{g}" for g in genome_idx}

    source = dataclasses.replace(SOURCES["sylph-profile"], mint=mint)
    labels = await mint_feature_labels(None, source=source, created_by_idx=5, feature_idx=[3])
    assert asked == [([3], 5)]
    assert labels.to_pylist() == [{"genome_idx": 3, "export_feature_id": "QF3"}]


def _request(**fields):
    from qiita_common.models.feature_table import FeatureTableRequest

    return FeatureTableRequest(study={"value": "QS1"}, **fields)


@pytest.mark.parametrize(
    ("fields", "detail"),
    [
        ({"method": "sylph-profile"}, "name one in the request's `value` field"),
        ({"method": "sylph-profile", "value": "count"}, "not 'count'"),
        ({"method": "amplicon", "value": "taxonomic_abundance"}, "not 'taxonomic_abundance'"),
        (
            {"method": "sylph-profile", "value": "sequence_abundance", "parameters": {"trim": 1}},
            "takes the parameters sylph_reference_idx;",
        ),
        (
            # The answer's name for the setting is not a parameter a request takes.
            {
                "method": "sylph-profile",
                "value": "sequence_abundance",
                "parameters": {"sylph_reference": 18},
            },
            "takes the parameters sylph_reference_idx; not sylph_reference",
        ),
        (
            {
                "method": "sylph-profile",
                "value": "sequence_abundance",
                "parameters": {"sylph_reference_idx": True},
            },
            "sylph_reference_idx takes a reference_idx, not True",
        ),
        (
            {
                "method": "sylph-profile",
                "value": "sequence_abundance",
                "parameters": {"sylph_reference_idx": "18"},
            },
            "sylph_reference_idx takes a reference_idx, not '18'",
        ),
        (
            {"method": "amplicon", "parameters": {"sylph_reference_idx": 18}},
            "amplicon takes the parameters",
        ),
    ],
)
def test_a_value_or_parameter_the_method_does_not_store_is_refused(fields, detail):
    from qiita_control_plane.stored_feature_table import CohortError, source_of

    with pytest.raises(CohortError, match=detail) as exc:
        source_of(_request(**fields))
    assert exc.value.status == 422


def test_a_request_parameter_does_not_take_a_reference_handle():
    """A request names a reference by its reference_idx; the handle is the answer's."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        _request(
            method="sylph-profile",
            value="sequence_abundance",
            parameters={"sylph_reference_idx": {"name": "wol", "version": "3"}},
        )


@pytest.mark.parametrize(
    ("fields", "kind"),
    [
        ({"method": "amplicon"}, "count"),
        ({"method": "amplicon", "value": "count"}, "count"),
        ({"method": "sylph-profile", "value": "sequence_abundance"}, "sequence_abundance"),
    ],
)
def test_the_value_defaults_only_when_the_method_stores_one(fields, kind):
    from qiita_control_plane.stored_feature_table import source_of, value_of

    request = _request(**fields)
    assert value_of(source_of(request), request) == kind


def _run_row(reference_idx):
    return {"params": {"workflow": "sylph-profile", "sylph_reference_idx": reference_idx}}


def test_runs_against_one_reference_share_its_handle():
    from qiita_control_plane.stored_feature_table import _shared_settings

    wol = ReferenceHandle(name="wol", version="3")
    shared = _shared_settings(SOURCES["sylph-profile"], [_run_row(18), _run_row(18)], {18: wol})
    assert shared == {"sylph_reference": wol}


def test_runs_against_two_references_are_refused_naming_each_handle():
    from qiita_control_plane.stored_feature_table import CohortError, _shared_settings

    handles = {
        18: ReferenceHandle(name="wol", version="3"),
        19: ReferenceHandle(name="gtdb", version="220"),
    }
    with pytest.raises(CohortError) as exc:
        _shared_settings(SOURCES["sylph-profile"], [_run_row(18), _run_row(19)], handles)
    assert exc.value.status == 409
    assert '"name":"wol"' in exc.value.detail and '"name":"gtdb"' in exc.value.detail
    assert "18" not in exc.value.detail and "19" not in exc.value.detail
    assert "named by its reference_idx (sylph_reference_idx)" in exc.value.detail

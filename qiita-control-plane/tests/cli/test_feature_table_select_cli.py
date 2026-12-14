"""`qiita feature-table select`: the bundle written from the `/feature-table` answer —
an amplicon table's values, columns, and each feature's sequence and md5."""

import hashlib
import json

import duckdb
import httpx
import pyarrow as pa
import pytest
from qiita_common.api_paths import PATH_FEATURE_TABLE_PREFIX, PATH_FEATURE_TABLE_ROOT
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER
from qiita_common.feature_table_stream import FEATURE_TABLE_MEDIA_TYPE, ipc_chunks, stream_schema
from qiita_common.models.feature_table import FeatureTableSamples
from qiita_common.models.reference import ReferenceHandle
from qiita_common.taxonomy import RANK_COLUMNS

from qiita_control_plane.cli.user.stored_feature_table import MAP_NOTE

_SAMPLES = [
    {"export_id": "QM1", "biosample": "QB1"},
    {"export_id": "QM2", "biosample": "QB2"},
]
_PARAMETERS = {"trim": 150, "orient_primer": False}


def _body(values, features, taxonomy=None):
    """The answer's stream; `taxonomy` is `(reference, {feature: {rank: lineage}})`."""
    samples = FeatureTableSamples(
        method="amplicon",
        value_kind="count",
        parameters=_PARAMETERS,
        samples=_SAMPLES,
        taxonomy=None if taxonomy is None else taxonomy[0],
    )
    # The stream's rows: each value with its feature's sequence, length and md5.
    by_feature = {f["feature"]: f for f in features.to_pylist()}
    lineage = {} if taxonomy is None else taxonomy[1]
    rows = [
        {
            **v,
            **{k: by_feature.get(v["feature"], {}).get(k) for k in ("sequence", "length", "md5")},
            **lineage.get(v["feature"], {}),
        }
        for v in values.to_pylist()
    ]
    schema = stream_schema(samples, len(rows), carries_sequences=True)
    plain = pa.schema(
        [f.with_type(f.type.value_type) if pa.types.is_dictionary(f.type) else f for f in schema]
    )
    batch = pa.RecordBatch.from_pylist(rows, schema=plain).cast(schema)
    return b"".join(ipc_chunks(schema, iter([batch])))


def _run(
    monkeypatch,
    tmp_path,
    values,
    features,
    extra=(),
    *,
    cohort=None,
    taxonomy=None,
    fetch_binary=None,
    rc=0,
):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user._parser import _build_parser

    sent = []

    def answer(base_url, token, path, *, accept, json=None, **_):
        assert path == f"{PATH_FEATURE_TABLE_PREFIX}{PATH_FEATURE_TABLE_ROOT}"
        assert accept == FEATURE_TABLE_MEDIA_TYPE
        sent.append(json)
        return _body(values, features, taxonomy), FEATURE_TABLE_MEDIA_TYPE

    monkeypatch.setattr(_common, "read_token", lambda *a, **k: "qk_tok")
    monkeypatch.setattr(_common, "fetch_binary", fetch_binary or answer)
    out = tmp_path / "table.parquet"
    parser = _build_parser()
    args = parser.parse_args(
        [
            "--base-url",
            "http://cp",
            "feature-table",
            "select",
            "--method",
            "amplicon",
            *(cohort or ["--study", "QS3"]),
            "--format",
            "parquet",
            "--output",
            str(out),
            *extra,
        ]
    )
    assert args.handler(args, parser) == rc
    return out, sent


def _values(rows):
    return pa.table(
        {
            "sample": [r[0] for r in rows],
            "feature": [r[1] for r in rows],
            "value": pa.array([r[2] for r in rows], pa.float64()),
        }
    )


def _features(rows):
    def _md5(s):
        return hashlib.md5(s.encode()).hexdigest() if s else None

    return pa.table(
        {
            "feature": [r[0] for r in rows],
            "sequence": pa.array([r[1] for r in rows], pa.string()),
            "length": pa.array([len(r[1]) if r[1] else None for r in rows], pa.int32()),
            "md5": pa.array([_md5(r[1]) for r in rows], pa.string()),
        }
    )


def test_an_amplicon_bundle_maps_each_handle_to_sequence_and_md5(monkeypatch, tmp_path):
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0)]),
        _features([("QF1", "ACGT"), ("QF2", "TTTT")]),
    )
    with duckdb.connect() as con:
        mapping = con.execute(
            "SELECT feature_id, sequence, md5 FROM read_parquet(?)",
            [str(out.with_name("table.sequences.parquet"))],
        ).fetchall()
    # Only the features the table names, handle -> (sequence, md5).
    assert mapping == [("QF1", "ACGT", hashlib.md5(b"ACGT").hexdigest())]
    assert not out.with_name("table.taxonomy.parquet").exists()


def test_parameters_are_sent_typed_and_recorded(monkeypatch, tmp_path):
    """`--parameter KEY=VALUE` reads VALUE as JSON where it parses (150, false) and as a
    string otherwise; the manifest records the settings the table's runs share."""
    out, sent = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0)]),
        _features([("QF1", "ACGT")]),
        extra=["--parameter", "trim=150", "--parameter", "orient_primer=false"],
    )
    assert sent == [
        {
            "method": "amplicon",
            "parameters": {"trim": 150, "orient_primer": False},
            "study": {"value": "QS3"},
        }
    ]
    manifest = json.loads(out.with_name("table.manifest.json").read_text())
    assert manifest["kind"] == "amplicon"
    assert manifest["parameters"] == _PARAMETERS


def test_a_key_of_the_other_cohort_form_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys
):
    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a key the study cannot take")

    _run(
        monkeypatch,
        tmp_path,
        None,
        None,
        cohort=["--study", "QS3", "--key", "matrix_tube_id"],
        fetch_binary=fetch_binary,
        rc=1,
    )
    assert "study.key" in capsys.readouterr().err


def test_biosamples_are_named_by_the_key_the_lookups_take(monkeypatch, tmp_path):
    """`--key` names the identifier kind, as `qiita biosample bulk-link` does, with a
    biosample's idx spelled biosample_idx."""
    sent = []
    for key, sent_key in (("biosample_accession", "biosample_accession"), ("biosample_idx", "idx")):
        (tmp_path / key).mkdir()
        _, request = _run(
            monkeypatch,
            tmp_path / key,
            _values([("QM1", "QF1", 5.0)]),
            _features([("QF1", "ACGT")]),
            cohort=["--biosample", "1", "2", "--key", key],
        )
        sent += request
        assert request[0]["biosample"] == {"key": sent_key, "values": ["1", "2"]}
    assert len(sent) == 2


def test_a_parameter_without_a_value_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys
):
    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a malformed parameter")

    _run(
        monkeypatch, tmp_path, None, None, ["--parameter", "trim"], fetch_binary=fetch_binary, rc=1
    )
    assert "KEY=VALUE" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("content_type", "rc"),
    [
        ("Application/Vnd.Apache.Arrow.Stream; charset=binary", 0),
        ("application/vnd.apache.arrow.streamx", 1),
        ("application/zip", 1),
    ],
)
def test_the_answer_is_read_by_its_bare_media_type(monkeypatch, tmp_path, content_type, rc):
    body = _body(_values([("QM1", "QF1", 5.0)]), _features([("QF1", "ACGT")]))
    _run(
        monkeypatch,
        tmp_path,
        None,
        None,
        fetch_binary=lambda *_, **__: (body, content_type),
        rc=rc,
    )


def test_a_repeated_parameter_is_refused_before_anything_is_read(monkeypatch, tmp_path, capsys):
    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a repeated parameter")

    _run(
        monkeypatch,
        tmp_path,
        None,
        None,
        ["--parameter", "trim=100", "--parameter", "trim=150"],
        fetch_binary=fetch_binary,
        rc=1,
    )
    assert "names trim more than once" in capsys.readouterr().err


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_a_non_finite_parameter_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys, value
):
    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a non-finite parameter")

    _run(
        monkeypatch,
        tmp_path,
        None,
        None,
        ["--parameter", f"trim={value}"],
        fetch_binary=fetch_binary,
        rc=1,
    )
    assert "finite" in capsys.readouterr().err


def test_the_identifier_map_says_what_it_carries(monkeypatch, tmp_path):
    """The map holds each column's QM and biosample name, no internal idx, so its note
    describes those rather than warning of one."""
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0)]),
        _features([("QF1", "ACGT")]),
    )
    payload = json.loads(out.with_name("table.exported-identifier.json").read_text())
    assert payload["identifiers"] == _SAMPLES
    assert payload["note"] == MAP_NOTE


def test_a_stale_scope_403_asks_for_a_fresh_login(monkeypatch, tmp_path, capsys):
    def fetch_binary(base_url, token, path, **_):
        request = httpx.Request("POST", f"http://cp{path}")
        response = httpx.Response(403, headers={STALE_TOKEN_SCOPE_HEADER: "1"}, request=request)
        raise httpx.HTTPStatusError("forbidden", request=request, response=response)

    _run(monkeypatch, tmp_path, None, None, fetch_binary=fetch_binary, rc=1)
    assert "qiita login" in capsys.readouterr().err


def test_an_occupied_sequences_file_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys
):
    """The sequences file is part of every bundle, so its name is checked with the rest
    before the route is asked for anything (and before the mint names a feature)."""
    (tmp_path / "table.sequences.parquet").write_bytes(b"theirs")

    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a bundle that cannot be written")

    _run(monkeypatch, tmp_path, None, None, fetch_binary=fetch_binary, rc=1)
    assert "table.sequences.parquet" in capsys.readouterr().err


def _lineage(rows):
    """Each feature's lineage from (feature, domain[, genus]) rows, every other rank NULL."""
    out = {}
    for r in rows:
        genus = r[2] if len(r) > 2 else None
        out[r[0]] = {
            rank: (
                r[1] and f"d__{r[1]}"
                if rank == "domain"
                else genus and f"g__{genus}"
                if rank == "genus"
                else None
            )
            for rank in RANK_COLUMNS
        }
    return out


def _read(path, columns):
    with duckdb.connect() as con:
        return con.execute(
            f"SELECT {columns} FROM read_parquet(?) ORDER BY 1", [str(path)]
        ).fetchall()


_GG2 = ReferenceHandle(name="greengenes2", version="2024.09")


def test_a_named_reference_writes_each_features_lineage_beside_the_table(monkeypatch, tmp_path):
    """`--taxonomy NAME VERSION` asks the one request to classify the features, writes
    the lineage as `<stem>.taxonomy.parquet`, and records the reference in the manifest."""
    out, sent = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0)]),
        _features([("QF1", "ACGT")]),
        ["--taxonomy", "greengenes2", "2024.09"],
        taxonomy=(_GG2, _lineage([("QF1", None)])),
    )
    assert sent[0]["taxonomy"] == {"name": "greengenes2", "version": "2024.09"}
    assert _read(out.with_name("table.taxonomy.parquet"), "feature_id, domain") == [("QF1", None)]
    # The same columns `feature-table build --taxonomy` writes.
    with duckdb.connect() as con:
        described = con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [str(out.with_name("table.taxonomy.parquet"))],
        ).fetchall()
    assert [r[0] for r in described] == ["feature_id", *RANK_COLUMNS]
    manifest = json.loads(out.with_name("table.manifest.json").read_text())
    assert manifest["taxonomy"] == {"name": "greengenes2", "version": "2024.09"}
    assert manifest["classified_only"] is None


def test_an_occupied_taxonomy_file_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys
):
    (tmp_path / "table.taxonomy.parquet").write_bytes(b"theirs")

    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a bundle that cannot be written")

    _run(
        monkeypatch,
        tmp_path,
        None,
        None,
        ["--taxonomy", "greengenes2", "2024.09"],
        fetch_binary=fetch_binary,
        rc=1,
    )
    assert "table.taxonomy.parquet" in capsys.readouterr().err


def test_classified_only_keeps_the_features_the_reference_classifies(monkeypatch, tmp_path):
    """Narrowed on this machine, over the answer: the table, its sequences and its lineage
    lose the unclassified feature; every column stays, and the manifest says how many
    features went."""
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values(
            [("QM1", "QF1", 5.0), ("QM1", "QF2", 1.0), ("QM2", "QF2", 3.0), ("QM2", "QF3", 2.0)]
        ),
        _features([("QF1", "ACGT"), ("QF2", "TTTT"), ("QF3", "GGGG")]),
        ["--taxonomy", "greengenes2", "2024.09", "--classified-only"],
        # QF3 is classified at genus alone: any rank keeps a feature.
        taxonomy=(
            _GG2,
            _lineage([("QF1", "Bacteria"), ("QF2", None), ("QF3", None, "Bacillus")]),
        ),
    )
    assert _read(out, "feature_id, sample_id, value") == [("QF1", "QM1", 5.0), ("QF3", "QM2", 2.0)]
    assert _read(out.with_name("table.sequences.parquet"), "feature_id") == [("QF1",), ("QF3",)]
    assert _read(out.with_name("table.taxonomy.parquet"), "feature_id, domain") == [
        ("QF1", "d__Bacteria"),
        ("QF3", None),
    ]
    manifest = json.loads(out.with_name("table.manifest.json").read_text())
    assert manifest["classified_only"] == {"dropped_features": 1}
    identifiers = json.loads(out.with_name("table.exported-identifier.json").read_text())
    assert identifiers["identifiers"] == _SAMPLES


def test_classified_only_without_a_reference_is_refused_before_anything_is_read(
    monkeypatch, tmp_path, capsys
):
    def fetch_binary(*_, **__):
        raise AssertionError("nothing should be read for a request that cannot be filtered")

    _run(monkeypatch, tmp_path, None, None, ["--classified-only"], fetch_binary=fetch_binary, rc=1)
    assert "--taxonomy" in capsys.readouterr().err


def test_a_table_feature_with_no_sequence_is_refused(monkeypatch, tmp_path, capsys):
    """Whether or not a reference is named, a feature the table counts but the answer
    gives no sequence for is refused, not dropped."""
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0), ("QM1", "QF2", 1.0)]),
        _features([("QF1", "ACGT")]),
        rc=1,
    )
    assert "error:" in capsys.readouterr().err
    assert not out.exists()


def test_classified_only_refuses_a_reference_that_classifies_nothing(monkeypatch, tmp_path, capsys):
    """An unloaded taxonomy classifies nothing; narrowing by it would write an empty
    table, so it is refused instead."""
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0)]),
        _features([("QF1", "ACGT")]),
        ["--taxonomy", "greengenes2", "2024.09", "--classified-only"],
        taxonomy=(_GG2, _lineage([("QF1", None)])),
        rc=1,
    )
    assert "classifies none of this table's 1 feature(s)" in capsys.readouterr().err
    assert not out.exists()


def test_an_unsequenced_feature_is_refused_even_where_classified_only_would_drop_it(
    monkeypatch, tmp_path, capsys
):
    """QF2 has no sequence and no lineage: --classified-only would drop it, but the
    sequence check runs first, so the answer is refused rather than quietly narrowed."""
    out, _ = _run(
        monkeypatch,
        tmp_path,
        _values([("QM1", "QF1", 5.0), ("QM1", "QF2", 1.0)]),
        _features([("QF1", "ACGT")]),
        ["--taxonomy", "greengenes2", "2024.09", "--classified-only"],
        taxonomy=(_GG2, _lineage([("QF1", "Bacteria"), ("QF2", None)])),
        rc=1,
    )
    assert "no sequence row" in capsys.readouterr().err
    assert not out.exists()


def _sylph_body(values, value_kind="taxonomic_abundance", taxonomy=None, carries_sequences=False):
    """A sylph-profile answer: values only, with no sequence columns unless it
    `carries_sequences` (an answer the client must refuse)."""
    samples = FeatureTableSamples(
        method="sylph-profile",
        value_kind=value_kind,
        parameters={"sylph_reference": {"name": "wol", "version": "3"}},
        samples=_SAMPLES,
        taxonomy=None if taxonomy is None else taxonomy[0],
    )
    lineage = {} if taxonomy is None else taxonomy[1]
    sequence = {"sequence": "ACGT", "length": 4, "md5": "x"} if carries_sequences else {}
    rows = [{**v, **sequence, **lineage.get(v["feature"], {})} for v in values.to_pylist()]
    schema = stream_schema(samples, len(rows), carries_sequences=carries_sequences)
    plain = pa.schema(
        [f.with_type(f.type.value_type) if pa.types.is_dictionary(f.type) else f for f in schema]
    )
    batch = pa.RecordBatch.from_pylist(rows, schema=plain).cast(schema)
    return b"".join(ipc_chunks(schema, iter([batch])))


def _run_sylph(monkeypatch, tmp_path, body, extra=(), rc=0):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user._parser import _build_parser

    sent = []

    def answer(base_url, token, path, *, accept, json=None, **_):
        sent.append(json)
        return body, FEATURE_TABLE_MEDIA_TYPE

    monkeypatch.setattr(_common, "read_token", lambda *a, **k: "qk_tok")
    monkeypatch.setattr(_common, "fetch_binary", answer)
    out = tmp_path / "table.parquet"
    parser = _build_parser()
    args = parser.parse_args(
        [
            "--base-url",
            "http://cp",
            "feature-table",
            "select",
            "--method",
            "sylph-profile",
            "--study",
            "QS3",
            "--output",
            str(out),
            "--format",
            "parquet",
            *extra,
        ]
    )
    assert args.handler(args, parser) == rc
    return out, sent


def test_a_sylph_bundle_has_no_sequence_companion_and_records_its_value(monkeypatch, tmp_path):
    out, sent = _run_sylph(
        monkeypatch,
        tmp_path,
        _sylph_body(_values([("QM1", "GCF_1", 60.0), ("QM2", "GCF_1", 100.0)])),
        extra=["--value", "taxonomic_abundance"],
    )
    assert sent == [
        {"method": "sylph-profile", "value": "taxonomic_abundance", "study": {"value": "QS3"}}
    ]
    with duckdb.connect() as con:
        table = con.execute(
            "SELECT feature_id, sample_id, value FROM read_parquet(?) ORDER BY sample_id",
            [str(out)],
        ).fetchall()
    assert table == [("GCF_1", "QM1", 60.0), ("GCF_1", "QM2", 100.0)]
    assert not out.with_name("table.sequences.parquet").exists()
    manifest = json.loads(out.with_name("table.manifest.json").read_text())
    assert manifest["kind"] == "sylph-profile"
    assert manifest["value_kind"] == "taxonomic_abundance"
    assert "reference genome" in manifest["feature_id"]
    assert "table.sequences.parquet" not in manifest["files"]


def test_sylph_reference_idx_is_sent_as_the_parameter_and_answered_by_handle(monkeypatch, tmp_path):
    out, sent = _run_sylph(
        monkeypatch,
        tmp_path,
        _sylph_body(_values([("QM1", "GCF_1", 60.0)])),
        extra=["--value", "taxonomic_abundance", "--sylph-reference-idx", "18"],
    )
    assert sent[0]["parameters"] == {"sylph_reference_idx": 18}
    manifest = json.loads(out.with_name("table.manifest.json").read_text())
    assert manifest["parameters"] == {"sylph_reference": {"name": "wol", "version": "3"}}
    assert "18" not in json.dumps(manifest)


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (
            ["--sylph-reference-idx", "18", "--parameter", "sylph_reference_idx=19"],
            "--parameter names sylph_reference_idx more than once",
        ),
    ],
)
def test_sylph_reference_idx_named_twice_is_refused(monkeypatch, tmp_path, capsys, extra, message):
    _, sent = _run_sylph(
        monkeypatch,
        tmp_path,
        _sylph_body(_values([])),
        extra=["--value", "taxonomic_abundance", *extra],
        rc=1,
    )
    assert sent == []
    assert message in capsys.readouterr().err


def test_sylph_reference_idx_is_refused_for_another_method(monkeypatch, tmp_path, capsys):
    _, sent = _run(monkeypatch, tmp_path, None, None, ["--sylph-reference-idx", "18"], rc=1)
    assert sent == []
    assert (
        "--sylph-reference-idx is for --method sylph-profile, not amplicon"
        in capsys.readouterr().err
    )


def test_a_sylph_bundle_carries_each_genomes_lineage(monkeypatch, tmp_path):
    from qiita_common.models.reference import ReferenceHandle

    lineage = {
        "GCF_1": {"domain": "d__Bacteria", "phylum": "p__Bacillota"},
        "GCF_2": {},
    }
    out, _ = _run_sylph(
        monkeypatch,
        tmp_path,
        _sylph_body(
            _values([("QM1", "GCF_1", 60.0), ("QM1", "GCF_2", 40.0)]),
            taxonomy=(ReferenceHandle(name="wol", version="3"), lineage),
        ),
        extra=["--value", "taxonomic_abundance", "--taxonomy", "wol", "3", "--classified-only"],
    )
    with duckdb.connect() as con:
        kept = con.execute("SELECT DISTINCT feature_id FROM read_parquet(?)", [str(out)]).fetchall()
        ranks = con.execute(
            "SELECT feature_id, domain FROM read_parquet(?)",
            [str(out.with_name("table.taxonomy.parquet"))],
        ).fetchall()
    # --classified-only drops the genome the reference does not classify.
    assert kept == [("GCF_1",)]
    assert ranks == [("GCF_1", "d__Bacteria")]


def test_an_answer_whose_sequences_disagree_with_the_method_is_refused(
    monkeypatch, tmp_path, capsys
):
    """A sylph answer carrying sequence columns is not one this client knows how to
    write, so it is refused rather than written without its companion."""
    body = _sylph_body(_values([("QM1", "GCF_1", 5.0)]), carries_sequences=True)
    _run_sylph(monkeypatch, tmp_path, body, extra=["--value", "taxonomic_abundance"], rc=1)
    assert "sylph-profile rows with sequences" in capsys.readouterr().err
    assert not (tmp_path / "table.parquet").exists()


def test_an_answer_for_another_method_is_refused(monkeypatch, tmp_path, capsys):
    body = _body(_values([("QM1", "QF1", 5.0)]), _features([("QF1", "ACGT")]))
    _run_sylph(monkeypatch, tmp_path, body, extra=["--value", "taxonomic_abundance"], rc=1)
    assert "answered amplicon, not sylph-profile" in capsys.readouterr().err

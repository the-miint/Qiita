"""Tests for `MiintEnaResolver`, driving DuckDB + the miint
`read_ena` / `read_ena_attributes` table functions.

Network-free: the study/run query functions (`_query_ena_*`) are monkeypatched by
fully-qualified name; the attribute query runs its own SQL on plain DuckDB behind a
`read_ena_attributes` stand-in. Fixtures under `fixtures/` are real rows from public
study PRJNA48739 and BioSample SAMN45806981."""

import asyncio
import json
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest
from pydantic import ValidationError
from qiita_common.insdc_accession import InvalidInsdcAccessionError
from qiita_common.models.ena import EnaRunRecord, EnaSampleAttributes, EnaStatus, EnaStudyHeader

from qiita_control_plane.ena_import import miint_resolver
from qiita_control_plane.ena_import.resolver import EnaAccessionNotFoundError

from .conftest import _http_error

FIXTURES = Path(__file__).parent / "fixtures"

_QUERY_STUDY = "qiita_control_plane.ena_import.miint_resolver._query_ena_study_header"
_QUERY_RUNS = "qiita_control_plane.ena_import.miint_resolver._query_ena_runs"
_QUERY_ATTRS = "qiita_control_plane.ena_import.miint_resolver._query_ena_sample_attributes"


def _load_fixture(name: str) -> tuple[list[str], list[list[str]]]:
    data = json.loads((FIXTURES / name).read_text())
    return data["columns"], data["rows"]


# Field-by-field assertions against the PRJNA48739 fixture data, pinning the
# resolver's contract. Inlined here (miint is the sole resolver, so the old
# cross-resolver "shared contract" module had a single importer).
def assert_prjna48739_study_header(header: EnaStudyHeader) -> None:
    assert header.study_accession == "PRJNA48739"
    assert header.secondary_study_accession == "SRP005461"
    assert header.study_title == "Streptococcus pneumoniae GA17570 genome sequencing project"
    assert header.center_name == "Institute for Genome Sciences"
    assert header.scientific_name == "Streptococcus pneumoniae GA17570"
    assert header.tax_id == 760791
    assert header.status is EnaStatus.PUBLIC


def assert_prjna48739_runs(runs: list[EnaRunRecord]) -> None:
    assert len(runs) == 2
    by_accession = {run.run_accession: run for run in runs}

    single = by_accession["SRR096342"]
    assert single.experiment_accession == "SRX039368"
    assert single.sample_accession == "SAMN00199006"
    assert single.study_accession == "PRJNA48739"
    assert single.library_layout == "SINGLE"
    assert single.library_strategy == "WGS"
    assert single.library_source == "GENOMIC"
    assert single.library_selection == "RANDOM"
    assert single.instrument_platform == "LS454"
    assert single.fastq_ftp == ["ftp.sra.ebi.ac.uk/vol1/fastq/SRR096/SRR096342/SRR096342.fastq.gz"]
    assert single.fastq_bytes == [89054035]
    assert single.fastq_md5 == ["791595268ae7a965664652bde3444a2b"]
    assert single.read_count == 298966
    assert single.base_count == 158722947
    assert single.status is EnaStatus.PUBLIC

    paired = by_accession["SRR096343"]
    assert paired.library_layout == "PAIRED"
    assert paired.instrument_platform == "LS454"
    assert paired.fastq_ftp == [
        "ftp.sra.ebi.ac.uk/vol1/fastq/SRR096/SRR096343/SRR096343.fastq.gz",
        "ftp.sra.ebi.ac.uk/vol1/fastq/SRR096/SRR096343/SRR096343_1.fastq.gz",
        "ftp.sra.ebi.ac.uk/vol1/fastq/SRR096/SRR096343/SRR096343_2.fastq.gz",
    ]
    assert paired.fastq_bytes == [5686490, 22054785, 24627105]
    assert paired.read_count == 238252
    assert paired.base_count == 87391853


@contextmanager
def _duckdb_attributes(monkeypatch, rows, study="PRJNA1"):
    """Serve `rows` as `read_ena_attributes(study)` from plain DuckDB so the resolver's own
    SQL runs; the stand-in filters on its argument like the real function."""
    con = duckdb.connect()
    con.execute(
        "CREATE TEMP TABLE attrs"
        " (study_accession VARCHAR, sample_accession VARCHAR, tag VARCHAR, value VARCHAR)"
    )
    con.executemany("INSERT INTO attrs VALUES (?, ?, ?, ?)", [(study, *row) for row in rows])
    con.execute(
        "CREATE TEMP MACRO read_ena_attributes(accession) AS TABLE"
        " SELECT sample_accession, tag, value FROM attrs WHERE study_accession = accession"
    )
    monkeypatch.setattr(miint_resolver, "connect_with_miint_staged", lambda: con)
    try:
        yield
    finally:
        con.close()


def assert_prjna48739_sample_attributes(attrs: list[EnaSampleAttributes]) -> None:
    assert len(attrs) == 1
    sample = attrs[0]
    assert sample.sample_accession == "SAMN00199006"
    assert sample.attributes["strain"] == ["GA17570"]
    assert sample.attributes["organism"] == ["Streptococcus pneumoniae GA17570"]
    assert sample.attributes["ENA-FIRST-PUBLIC"] == ["2011-01-25"]
    assert len(sample.attributes) == 7


def test_resolve_study_header_maps_fields(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("study_header.json")
    monkeypatch.setattr(_QUERY_STUDY, lambda accession: (columns, rows))

    header = MiintEnaResolver().resolve_study_header("PRJNA48739")

    assert_prjna48739_study_header(header)
    assert header.first_public == "2013-05-31"


def test_resolve_study_header_zero_rows_is_not_found(monkeypatch):
    """PRJEB99999999 is a genuine zero-row Portal response (see the fixture's
    `_source`), not a synthetic one -- proving the not-found path against a
    real "doesn't exist" shape, including the `status` column now always
    requested."""
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("study_header_not_found.json")
    monkeypatch.setattr(_QUERY_STUDY, lambda accession: (columns, rows))

    with pytest.raises(EnaAccessionNotFoundError, match="PRJEB99999999"):
        MiintEnaResolver().resolve_study_header("PRJEB99999999")


def test_resolve_study_header_rejects_non_study_accession(monkeypatch):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_STUDY, lambda accession: pytest.fail("must not query"))

    with pytest.raises(InvalidInsdcAccessionError):
        MiintEnaResolver().resolve_study_header("SAMEA3610311")


def test_resolve_runs_maps_field_by_field(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("ena_runs.json")
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (columns, rows))

    runs = MiintEnaResolver().resolve_ena_runs("PRJNA48739")

    assert_prjna48739_runs(runs)


def test_resolve_runs_zero_rows_is_not_found(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (["run_accession"], []))

    with pytest.raises(EnaAccessionNotFoundError, match="PRJEB00000000"):
        MiintEnaResolver().resolve_ena_runs("PRJEB00000000")


def test_resolve_runs_includes_a_suppressed_run(monkeypatch):
    """A non-public run is not filtered here -- the resolver's job is to report
    ENA's status faithfully; refusing/excluding it is the batch driver's and
    registration's job."""
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("ena_runs_suppressed.json")
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (columns, rows))

    runs = MiintEnaResolver().resolve_ena_runs("PRJNA48739")

    assert len(runs) == 1
    assert runs[0].status is EnaStatus.SUPPRESSED


def test_resolve_runs_rejects_an_unrecognized_status(monkeypatch):
    """A status value outside EnaStatus's recognized vocabulary must fail loud
    via Pydantic, not silently pass through as public."""
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("ena_runs_unknown_status.json")
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (columns, rows))

    with pytest.raises(ValidationError):
        MiintEnaResolver().resolve_ena_runs("PRJNA48739")


@pytest.mark.parametrize(
    ("fixture", "expected"),
    [
        ("ena_runs_human_gut.json", ("408170", "9606", "Homo sapiens")),
        ("ena_runs_seawater.json", ("1561972", None, None)),
        ("ena_runs_host_text_only.json", ("749906", None, "insect5")),
        ("ena_runs_unseeded_host.json", ("749906", "9823", "Sus scrofa")),
        ("ena_runs_missing_sample_record.json", (None, None, None)),
    ],
)
def test_resolve_runs_carries_sample_taxon_and_host_fields(monkeypatch, fixture, expected):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture(fixture)
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (columns, rows))

    run = MiintEnaResolver().resolve_ena_runs("PRJNA48739")[0]

    assert (run.tax_id, run.host_tax_id, run.host) == expected


def test_run_record_accepts_the_integer_tax_id_miint_returns():
    run = EnaRunRecord(
        run_accession="SRR1",
        experiment_accession="SRX1",
        sample_accession="SAMN1",
        study_accession="PRJNA1",
        status="public",
        tax_id=408170,
        host_tax_id=9606,
    )

    assert (run.tax_id, run.host_tax_id) == ("408170", "9606")


def test_run_record_normalizes_blank_taxon_and_host_to_none():
    base = {
        "run_accession": "SRR1",
        "experiment_accession": "SRX1",
        "sample_accession": "SAMN1",
        "study_accession": "PRJNA1",
        "status": "public",
    }

    run = EnaRunRecord(**base, tax_id="", host_tax_id=" ", host="")

    assert (run.tax_id, run.host_tax_id, run.host) == (None, None, None)


class _FakeCapturingConnection:
    """Fakes `connect_with_miint_staged()`'s context-manager + `execute` shape,
    capturing the last call's SQL params so a test can assert on what fields
    were requested without a live DuckDB+miint session."""

    def __init__(self) -> None:
        self.captured_params: dict | None = None

    def __enter__(self) -> _FakeCapturingConnection:
        return self

    def __exit__(self, *exc_info: object) -> bool:
        return False

    def execute(self, _sql: str, params: dict) -> _FakeCapturingConnection:
        self.captured_params = params
        return self

    @property
    def description(self) -> list[tuple[str]]:
        return [("study_accession",)]

    def fetchall(self) -> list[tuple]:
        return []


def test_query_ena_study_header_requests_exactly_the_model_fields(monkeypatch):
    fake = _FakeCapturingConnection()
    monkeypatch.setattr(miint_resolver, "connect_with_miint_staged", lambda: fake)

    miint_resolver._query_ena_study_header("PRJNA48739")

    assert fake.captured_params["fields"].split(",") == list(EnaStudyHeader.model_fields)


def test_query_ena_runs_requests_exactly_the_model_fields(monkeypatch):
    fake = _FakeCapturingConnection()
    monkeypatch.setattr(miint_resolver, "connect_with_miint_staged", lambda: fake)

    miint_resolver._query_ena_runs("PRJNA48739")

    assert fake.captured_params["fields"].split(",") == list(EnaRunRecord.model_fields)


def test_resolve_sample_attributes_pivots_by_sample(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    _, rows = _load_fixture("sample_attributes.json")

    with _duckdb_attributes(monkeypatch, rows):
        attrs = MiintEnaResolver().resolve_sample_attributes("PRJNA1")

    assert_prjna48739_sample_attributes(attrs)


@pytest.mark.parametrize("reverse", [False, True], ids=["recorded", "reversed"])
def test_resolve_sample_attributes_keeps_repeated_tag_values_as_sorted_lists(monkeypatch, reverse):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    _, rows = _load_fixture("sample_attributes_repeated_tags.json")
    if reverse:
        rows = rows[::-1]

    with _duckdb_attributes(monkeypatch, rows, study="PRJNA1197483"):
        (sample,) = MiintEnaResolver().resolve_sample_attributes("PRJNA1197483")

    assert sample.sample_accession == "SAMN45806981"
    assert len(sample.attributes) == 13
    assert sample.attributes["BioSampleModel"] == [
        "MIGS/MIMS/MIMARKS.human-associated",
        "MIMARKS.survey",
    ]
    assert sample.attributes["ENA-FIRST-PUBLIC"] == ["2024-12-13", "2024-12-13T01:09:31Z"]
    assert sample.attributes["ENA-LAST-UPDATE"] == ["2024-12-13", "2024-12-13T01:09:31Z"]
    assert sample.attributes["organism"] == ["human metagenome"]


def test_resolve_sample_attributes_dedupes_values(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    rows = [("SAMN1", "tag", "y"), ("SAMN1", "tag", "x"), ("SAMN1", "tag", "y")]

    with _duckdb_attributes(monkeypatch, rows):
        (sample,) = MiintEnaResolver().resolve_sample_attributes("PRJNA1")

    assert sample.attributes == {"tag": ["x", "y"]}


def test_resolve_sample_attributes_drops_null_values(monkeypatch):
    """miint returns an empty `<VALUE>` as NULL: it is dropped, and a tag with no value left
    is absent rather than failing the sample."""
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    rows = [
        ("SAMN1", "tag", "x"),
        ("SAMN1", "tag", None),
        ("SAMN1", "only_null", None),
        ("SAMN2", "only_null", None),
    ]

    with _duckdb_attributes(monkeypatch, rows):
        samples = MiintEnaResolver().resolve_sample_attributes("PRJNA1")

    assert [(s.sample_accession, s.attributes) for s in samples] == [("SAMN1", {"tag": ["x"]})]


@pytest.mark.parametrize("reverse", [False, True], ids=["recorded", "reversed"])
def test_resolve_sample_attributes_orders_tags_so_normalized_collisions_resolve_stably(
    monkeypatch, reverse
):
    """`map_ena_attributes` lets the later of two tags that normalize alike win, so the
    map entries must arrive in a fixed (tag-sorted) order."""
    from qiita_control_plane.ena_import.attribute_mapping import map_ena_attributes
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    rows = [
        ("SAMN1", "collection_date", "2017"),
        ("SAMN1", "collection date", "2019-06-01"),
        ("SAMN1", "Collection_Date", "2020"),
    ]
    if reverse:
        rows = rows[::-1]

    with _duckdb_attributes(monkeypatch, rows):
        (sample,) = MiintEnaResolver().resolve_sample_attributes("PRJNA1")

    assert list(sample.attributes) == ["Collection_Date", "collection date", "collection_date"]
    mapped, _ = map_ena_attributes({tag: v for tag, (v,) in sample.attributes.items()})
    assert mapped["collection date"] == "2017"


@pytest.mark.parametrize("requested, expected", [("PRJNA1", ["SAMN1"]), ("PRJNA2", [])])
def test_resolve_sample_attributes_queries_the_requested_study(monkeypatch, requested, expected):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    with _duckdb_attributes(monkeypatch, [("SAMN1", "tag", "a")], study="PRJNA1"):
        samples = MiintEnaResolver().resolve_sample_attributes(requested)

    assert [s.sample_accession for s in samples] == expected


def test_resolve_sample_attributes_zero_rows_returns_empty_list(monkeypatch):
    """Real DDBJ shape (PRJDB40364's SAMD01818724 has zero attributes): a 0-row
    read_ena_attributes result is "no attributes", not "nonexistent" -- must NOT raise."""
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_ATTRS, lambda accession: [])

    attrs = MiintEnaResolver().resolve_sample_attributes("PRJDB40364")

    assert attrs == []


def test_resolve_runs_rejects_empty_accession(monkeypatch):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_RUNS, lambda accession: pytest.fail("must not query"))

    with pytest.raises(InvalidInsdcAccessionError):
        MiintEnaResolver().resolve_ena_runs("")


# ---------------------------------------------------------------------------
# Service-side connect contract: LOAD-only, never INSTALL. The resolver runs
# inside the CP service (qiita-api, whose $HOME is /dev/null), so it must use the
# staged LOAD-only helper and never reach an INSTALL path (see
# qiita_control_plane.miint; the analog test is tests/test_miint_connect.py).
# ---------------------------------------------------------------------------


def test_resolver_binds_the_staged_helper_not_the_client_installer():
    """The resolver must bind `connect_with_miint_staged` (LOAD-only) and not the
    client-side `connect_with_miint` (INSTALL): a service-side INSTALL resolves
    `$HOME/.duckdb` and dies on qiita-api's `/dev/null` home. httpfs rides along
    via `miint_load_sql` (pinned in qiita-common), so there is nothing extra to
    load here."""
    from qiita_control_plane import miint as miint_module
    from qiita_control_plane.ena_import import miint_resolver

    assert miint_resolver.connect_with_miint_staged is miint_module.connect_with_miint_staged
    assert not hasattr(miint_resolver, "connect_with_miint")


def test_resolve_listed_runs_makes_one_seam_call_with_the_list(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("ena_runs.json")
    calls = []
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: calls.append(accession) or (columns, rows))

    runs = MiintEnaResolver().resolve_runs(["SRR096342", "SRR096343"])

    assert calls == [["SRR096342", "SRR096343"]]
    assert_prjna48739_runs(runs)


def test_resolve_listed_runs_returns_a_partial_result_without_raising(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    columns, rows = _load_fixture("ena_runs.json")
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (columns, rows[:1]))

    runs = MiintEnaResolver().resolve_runs(["SRR096342", "SRR000000"])

    assert [r.run_accession for r in runs] == ["SRR096342"]


def test_resolve_listed_runs_zero_rows_is_not_found(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_RUNS, lambda accession: (["run_accession"], []))

    with pytest.raises(EnaAccessionNotFoundError, match="SRR000000"):
        MiintEnaResolver().resolve_runs(["SRR000000"])


@pytest.mark.parametrize("bad", ["PRJNA48739", "SAMN00199006", "nonsense"])
def test_resolve_listed_runs_rejects_a_non_run_accession(monkeypatch, bad):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_RUNS, lambda accession: pytest.fail("must not query"))

    with pytest.raises(InvalidInsdcAccessionError):
        MiintEnaResolver().resolve_runs(["SRR096342", bad])


def test_query_ena_runs_binds_a_list_as_given(monkeypatch):
    fake = _FakeCapturingConnection()
    monkeypatch.setattr(miint_resolver, "connect_with_miint_staged", lambda: fake)

    miint_resolver._query_ena_runs(["SRR1", "SRR2"])

    assert fake.captured_params["accession"] == ["SRR1", "SRR2"]


def test_resolve_sample_attributes_for_samples_makes_one_seam_call_with_the_list(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    calls = []
    monkeypatch.setattr(
        _QUERY_ATTRS, lambda accession: calls.append(accession) or [("SAMN1", {"tag": ["x"]})]
    )

    attrs = MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SAMEA2"])

    assert calls == [["SAMN1", "SAMEA2"]]
    assert [(a.sample_accession, a.attributes) for a in attrs] == [("SAMN1", {"tag": ["x"]})]


# ENA's body for an all-missing three-biosample request, captured 2026-11-12.
_ENA_NOT_FOUND_BODY = """<?xml version="1.0" encoding="UTF-8"?>
<ErrorDetails>
  <timestamp>1794513496573</timestamp>
  <status>404</status>
  <error>Not Found</error>
  <message>SAMN42375043,SAMN42375086,SAMN42375062 not found.</message>
  <path>/ena/browser/api/xml/SAMN42375043,SAMN42375086,SAMN42375062</path>
</ErrorDetails>
"""
_NO_ENDPOINT_BODY = (
    '{"timestamp":"2026-11-12","status":404,"error":"Not Found",'
    '"message":"No endpoint found for /ena/browser/api/xmlX/SAMN1","path":"/x"}'
)


def _not_found_body(names: list[str]) -> str:
    joined = ",".join(names)
    return _ENA_NOT_FOUND_BODY.replace("SAMN42375043,SAMN42375086,SAMN42375062", joined)


class _FakeBrowserXml:
    """ENA's batched sample XML: a request omits missing biosamples and 404s, naming them,
    when every biosample in one batch of `chunk` is missing. Counts the queries it serves."""

    def __init__(self, present: dict[str, dict[str, list[str]]], chunk: int = 200):
        self.present = present
        self.chunk = chunk
        self.calls = 0

    def __call__(self, accessions):
        self.calls += 1
        for start in range(0, len(accessions), self.chunk):
            batch = accessions[start : start + self.chunk]
            if not any(a in self.present for a in batch):
                raise _http_error(404, _not_found_body(batch))
        return [(a, self.present[a]) for a in accessions if a in self.present]


def test_resolve_sample_attributes_for_samples_returns_empty_when_ena_has_no_biosample(
    monkeypatch,
):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_ATTRS, _FakeBrowserXml({}))

    assert (
        MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SAMN2", "SAMN3"]) == []
    )


def test_all_missing_request_is_one_query_per_not_found_and_logs_every_biosample(
    monkeypatch, caplog
):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    accessions = [f"SAMN{i}" for i in range(200)]
    fake = _FakeBrowserXml({})
    monkeypatch.setattr(_QUERY_ATTRS, fake)

    with caplog.at_level("WARNING"):
        assert MiintEnaResolver().resolve_sample_attributes_for_samples(accessions) == []

    assert fake.calls == 1
    assert set(caplog.messages) == {
        f"ENA returned no sample attributes for biosample {a}" for a in accessions
    }
    assert len(caplog.messages) == len(accessions)


@pytest.mark.parametrize("present_first", [True, False])
def test_a_present_biosample_beside_many_missing_returns_it_and_logs_each_missing_once(
    monkeypatch, caplog, present_first
):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    missing = [f"SAMN{i}" for i in range(1, 250)]
    accessions = ["SAMN0", *missing] if present_first else [*missing, "SAMN0"]
    monkeypatch.setattr(_QUERY_ATTRS, _FakeBrowserXml({"SAMN0": {"depth": ["5"]}}))

    with caplog.at_level("WARNING"):
        attrs = MiintEnaResolver().resolve_sample_attributes_for_samples(accessions)

    assert [(a.sample_accession, a.attributes) for a in attrs] == [("SAMN0", {"depth": ["5"]})]
    assert len(caplog.messages) == len(missing)
    assert set(caplog.messages) == {
        f"ENA returned no sample attributes for biosample {a}" for a in missing
    }


def test_200_missing_beside_one_present_logs_each_missing_once(monkeypatch, caplog):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    missing = [f"SAMN{i}" for i in range(1, 201)]
    monkeypatch.setattr(_QUERY_ATTRS, _FakeBrowserXml({"SAMN0": {"depth": ["5"]}}))

    with caplog.at_level("WARNING"):
        attrs = MiintEnaResolver().resolve_sample_attributes_for_samples([*missing, "SAMN0"])

    assert [a.sample_accession for a in attrs] == ["SAMN0"]
    assert len(caplog.messages) == len(missing)
    assert set(caplog.messages) == {
        f"ENA returned no sample attributes for biosample {a}" for a in missing
    }


def test_resolve_sample_attributes_for_samples_keeps_biosamples_beside_all_missing_batches(
    monkeypatch,
):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    accessions = [f"SAMN{i}" for i in range(800)]
    present = {"SAMN250": {"depth": ["5"]}, "SAMN640": {"depth": ["10"]}}
    fake = _FakeBrowserXml(present)
    monkeypatch.setattr(_QUERY_ATTRS, fake)

    attrs = MiintEnaResolver().resolve_sample_attributes_for_samples(accessions)

    assert [(a.sample_accession, a.attributes) for a in attrs] == [
        ("SAMN250", {"depth": ["5"]}),
        ("SAMN640", {"depth": ["10"]}),
    ]
    assert fake.calls == 3


def test_a_not_found_404_naming_no_requested_accession_raises(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    calls = []

    def query(accessions):
        calls.append(accessions)
        raise _http_error(404, _not_found_body(["SAMN999"]))

    monkeypatch.setattr(_QUERY_ATTRS, query)

    with pytest.raises(duckdb.HTTPException):
        MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SAMN2"])
    assert len(calls) == 1


def test_the_captured_ena_404_body_names_the_accessions_to_drop(monkeypatch):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    calls = []

    def query(accessions):
        calls.append(list(accessions))
        if len(calls) == 1:
            raise _http_error(404, _ENA_NOT_FOUND_BODY)
        return [("SAMN1", {"tag": ["x"]})]

    monkeypatch.setattr(_QUERY_ATTRS, query)

    attrs = MiintEnaResolver().resolve_sample_attributes_for_samples(
        ["SAMN42375043", "SAMN1", "SAMN42375086", "SAMN42375062"]
    )

    assert calls == [["SAMN42375043", "SAMN1", "SAMN42375086", "SAMN42375062"], ["SAMN1"]]
    assert [a.sample_accession for a in attrs] == ["SAMN1"]


@pytest.mark.parametrize("body", [_NO_ENDPOINT_BODY, None, "", "<html>Not Found</html>"])
def test_a_404_that_is_not_enas_missing_biosample_error_raises(monkeypatch, body):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    def query(accessions):
        raise _http_error(404, body)

    monkeypatch.setattr(_QUERY_ATTRS, query)

    with pytest.raises(duckdb.HTTPException):
        MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SAMN2"])


@pytest.mark.parametrize("status", [400, 500])
def test_resolve_sample_attributes_for_samples_raises_any_other_http_error(monkeypatch, status):
    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    def query(accessions):
        raise _http_error(status, _ENA_NOT_FOUND_BODY)

    monkeypatch.setattr(_QUERY_ATTRS, query)

    with pytest.raises(duckdb.HTTPException):
        MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SAMN2"])


def test_resolve_sample_attributes_for_samples_rejects_a_non_sample_accession(monkeypatch):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    from qiita_control_plane.ena_import.miint_resolver import MiintEnaResolver

    monkeypatch.setattr(_QUERY_ATTRS, lambda accession: pytest.fail("must not query"))

    with pytest.raises(InvalidInsdcAccessionError):
        MiintEnaResolver().resolve_sample_attributes_for_samples(["SAMN1", "SRR1"])


# ---------------------------------------------------------------------------
# call_with_ena_retry
# ---------------------------------------------------------------------------


class _Flaky:
    """Raises each exception in `failures` in turn, then returns `"ok"`."""

    __name__ = "flaky"

    def __init__(self, *failures: Exception):
        self.failures = list(failures)
        self.calls = 0

    def __call__(self, arg):
        self.calls += 1
        if self.failures:
            raise self.failures.pop(0)
        return "ok"


@pytest.mark.parametrize(
    "error",
    [
        _http_error(500),
        _http_error(503),
        _http_error(408),
        _http_error(429),
        _http_error(0),
        duckdb.IOException("read_ena failed: Connection reset by peer (URL: https://ena)"),
        duckdb.IOException("read_ena failed: Connection refused (URL: https://ena)"),
    ],
)
async def test_call_with_ena_retry_recovers_from_an_outage(no_backoff, error):
    flaky = _Flaky(error)

    assert await miint_resolver.call_with_ena_retry(flaky, "PRJNA1") == "ok"
    assert flaky.calls == 2


@pytest.mark.parametrize(
    "error",
    [
        _http_error(400),
        _http_error(401),
        _http_error(404),
        duckdb.IOException("read_ena: could not resolve 'SRR1' to a study accession"),
        EnaAccessionNotFoundError("none"),
        InvalidInsdcAccessionError("bad"),
    ],
)
async def test_call_with_ena_retry_raises_anything_else_on_the_first_attempt(no_backoff, error):
    flaky = _Flaky(error)

    with pytest.raises(type(error)) as raised:
        await miint_resolver.call_with_ena_retry(flaky, "PRJNA1")

    assert raised.value is error
    assert flaky.calls == 1


async def test_call_with_ena_retry_gives_up_at_the_deadline_naming_the_outage(
    no_backoff, monkeypatch
):
    deadline = miint_resolver._RESOLVE_DEADLINE_S
    ticks = iter([0, 0, deadline])
    monkeypatch.setattr(miint_resolver, "monotonic", lambda: next(ticks))
    last = _http_error(503)
    flaky = _Flaky(_http_error(500), last)

    with pytest.raises(RuntimeError, match=r"ENA .*unavailable.*HTTP 503") as raised:
        await miint_resolver.call_with_ena_retry(flaky, "PRJNA1")

    assert flaky.calls == 2
    assert raised.value.__cause__ is last


async def test_call_with_ena_retry_gives_up_naming_a_connection_failure(no_backoff, monkeypatch):
    ticks = iter([0, miint_resolver._RESOLVE_DEADLINE_S])
    monkeypatch.setattr(miint_resolver, "monotonic", lambda: next(ticks))
    flaky = _Flaky(*[duckdb.IOException("read_ena failed: Connection refused")] * 2)

    with pytest.raises(RuntimeError, match=r"ENA unavailable: a connection failure") as raised:
        await miint_resolver.call_with_ena_retry(flaky, "PRJNA1")

    assert "HTTP" not in str(raised.value)


async def test_call_with_ena_retry_backs_off_exponentially_to_the_cap(monkeypatch):
    sleeps = []

    async def record(delay):
        sleeps.append(delay)

    monkeypatch.setattr(miint_resolver.asyncio, "sleep", record)
    flaky = _Flaky(*[_http_error(503)] * 6)

    assert await miint_resolver.call_with_ena_retry(flaky, "PRJNA1") == "ok"
    assert sleeps == [30, 60, 120, 240, 300, 300]


async def test_call_with_ena_retry_is_cancellable_while_backing_off(monkeypatch):
    monkeypatch.setattr(miint_resolver, "_RESOLVE_BACKOFF_BASE_S", 3600)
    flaky = _Flaky(*[_http_error(500)] * 5)
    task = asyncio.create_task(miint_resolver.call_with_ena_retry(flaky, "PRJNA1"))
    while flaky.calls == 0:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert flaky.calls == 1

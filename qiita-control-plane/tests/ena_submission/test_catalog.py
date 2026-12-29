"""Unit tests for `ena_submission.catalog`, and for how the submits in
`ena_submission.deposit` run it.

Network-free and DuckDB-free: `connect_with_miint_staged` is replaced with a
recording connection, and the module-level `_open_ena_submission_session` is
replaced by fully-qualified name.
"""

import asyncio
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import pytest
from pydantic import ValidationError

from qiita_control_plane import miint as miint_module
from qiita_control_plane.ena_submission import catalog as catalog_module
from qiita_control_plane.ena_submission import deposit as deposit_module
from qiita_control_plane.ena_submission.catalog import (
    EnaAliasCheckBlockedError,
    EnaAlreadySubmittedError,
    EnaChecklistValidationError,
    EnaExistingAccession,
    EnaObjectKind,
    EnaObjectSpec,
    EnaSubmissionCatalog,
    EnaSubmissionError,
)
from qiita_control_plane.ena_submission.deposit import (
    EnaDepositRefused,
    submit_project,
    submit_samples,
)
from qiita_control_plane.ena_submission.mapping import (
    EnaDepositStudy,
    EnaMappingError,
    EnaProjectRow,
    EnaSampleRow,
    EnaSampleSource,
)

from .conftest import (
    _CHECKLIST,
    _CHECKLIST_VALIDATION_DETAIL,
    _ENDPOINT,
    _INSERT,
    _OPEN_SESSION,
    _WEBIN_USER,
    _already_exists_error,
    _catalog_over,
    _last_insert_parameters,
    _project_row,
    _RecordingConn,
    _sample_row,
    _sample_source,
    _valid_kwargs,
)

# A statement prefix a recording connection can be told to fail on.
_ATTACH = "ATTACH "
_CLOSE_FAILURE = "close refused"

_INVALID_ENDPOINTS = ["", "https://wwwdev.ebi.ac.uk/ena/submit/webin-v2/", "Production"]

# Every spec the module defines, paired with the model whose fields its columns
# bind from. A spec missing from here fails its own registration test.
_SPEC_ROW_MODELS = [
    (catalog_module._PROJECT_SPEC, EnaProjectRow),
    (catalog_module._SAMPLE_SPEC, EnaSampleRow),
]

# The statements the two submit paths are pinned to, written out rather than
# rebuilt from the specs so a change to the builder has to be restated here.
_PROJECT_INSERT_SQL = (
    "INSERT INTO ena.projects (alias, title, description, project_type)"
    " VALUES (?, ?, ?, ?)"
    " RETURNING prjeb_accession, erp_accession"
)
_TWO_SAMPLE_INSERT_SQL = (
    "INSERT INTO ena.samples (alias, taxon_id, checklist, attributes, attribute_units)"
    " VALUES (?, ?, ?, ?, ?), (?, ?, ?, ?, ?)"
    " RETURNING alias, ers_accession, samea_accession"
)

_RECEIPT_ALREADY_SUBMITTED = (
    f"INSERT INTO ena.projects failed: {_already_exists_error('project', 'QS7', 'PRJEB77')}"
)
_MIINT_ALIAS_CHECK_BLOCKED = (
    "INSERT INTO ena.samples: aliases already exist in submission account: 'QB11', 'QB12'"
)
_MIINT_CHECKLIST_VALIDATION = (
    f"INSERT INTO ena.samples: checklist validation failed:\n  {_CHECKLIST_VALIDATION_DETAIL}"
)


def _open(
    monkeypatch, password_file: Path, *, dry_run: bool = False, endpoint_url: str | None = None
) -> _RecordingConn:
    """Open a session against a recording connection and return the recorder."""
    conn = _RecordingConn()
    monkeypatch.setattr(catalog_module, "connect_with_miint_staged", lambda: conn)
    catalog_module._open_ena_submission_session(
        **_valid_kwargs(password_file, dry_run=dry_run, endpoint_url=endpoint_url)
    )
    return conn


def test__open_ena_submission_session_creates_secret(monkeypatch, password_file: Path):
    """Tests the case where a session is opened: the Webin secret is registered
    with the user, the password file, and the endpoint, as a TYPE ENA secret."""
    conn = _open(monkeypatch, password_file)
    secret = next(s for s in conn.statements if "CREATE SECRET" in s)
    assert catalog_module._SECRET_NAME in secret
    assert "TYPE ENA" in secret
    assert f"'{_WEBIN_USER}'" in secret
    assert f"'{password_file}'" in secret
    assert f"ENDPOINT '{_ENDPOINT}'" in secret


@pytest.mark.parametrize(
    ("endpoint_url", "url_option"),
    [
        (None, ""),
        ("http://127.0.0.1:8080", ", ENDPOINT_URL 'http://127.0.0.1:8080'"),
    ],
)
def test__open_ena_submission_session_attaches_catalog(
    monkeypatch, password_file: Path, endpoint_url: str | None, url_option: str
):
    """Tests the case where a session is opened without a URL and the case where
    it is opened with one: the catalog is attached at the endpoint, under the
    module's alias, bound to the registered secret, and points at the URL only
    when one is given."""
    conn = _open(monkeypatch, password_file, endpoint_url=endpoint_url)
    attach = next(s for s in conn.statements if s.startswith("ATTACH "))
    expected = (
        f"ATTACH '{_ENDPOINT}' AS {catalog_module._CATALOG_ALIAS}"
        f" (TYPE ENA, SECRET {catalog_module._SECRET_NAME}{url_option})"
    )
    assert attach == expected


@pytest.mark.parametrize(
    ("setting", "expected_value"),
    [
        ("threads", str(catalog_module._SESSION_THREADS)),
        ("memory_limit", catalog_module._SESSION_MEMORY_LIMIT),
    ],
)
def test__open_ena_submission_session_applies_resource_bounds(
    monkeypatch, password_file: Path, setting: str, expected_value: str
):
    """Tests the case where a session is opened: each resource bound is set to
    the module constant's value, and set before the catalog is attached."""
    conn = _open(monkeypatch, password_file)
    bound = next(s for s in conn.statements if s.startswith(f"SET {setting}"))
    assert expected_value in bound
    attach_at = next(i for i, s in enumerate(conn.statements) if s.startswith("ATTACH "))
    assert conn.statements.index(bound) < attach_at


@pytest.mark.parametrize("dry_run", [True, False])
def test__open_ena_submission_session_validate_only(
    monkeypatch, password_file: Path, dry_run: bool
):
    """Tests the case where dry-run is requested and the case where it is not:
    validate-only is set only under dry-run."""
    conn = _open(monkeypatch, password_file, dry_run=dry_run)
    emitted = any("miint_ena_validate_only" in s for s in conn.statements)
    assert emitted is dry_run


def test__open_ena_submission_session_setup_failure_closes(monkeypatch, password_file: Path):
    """Tests the case where a setup statement fails: the error propagates and
    the connection is closed rather than leaked."""
    conn = _RecordingConn(failures={_ATTACH: "attach refused"})
    monkeypatch.setattr(catalog_module, "connect_with_miint_staged", lambda: conn)

    with pytest.raises(duckdb.Error, match="attach refused"):
        catalog_module._open_ena_submission_session(**_valid_kwargs(password_file, dry_run=False))

    assert conn.closed is True


def test__open_ena_submission_session_interrupted_setup_closes(monkeypatch, password_file: Path):
    """Tests the case where setup is interrupted by an exception outside
    `Exception` (here `KeyboardInterrupt`, after the secret is created): it
    propagates, and the connection holding the secret is closed."""

    class _InterruptedConn(_RecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_ATTACH):
                raise KeyboardInterrupt
            return super().execute(sql, params)

    conn = _InterruptedConn()
    monkeypatch.setattr(catalog_module, "connect_with_miint_staged", lambda: conn)

    with pytest.raises(KeyboardInterrupt):
        catalog_module._open_ena_submission_session(**_valid_kwargs(password_file, dry_run=False))

    assert any(sql.startswith("CREATE SECRET") for sql in conn.statements)
    assert conn.close_count == 1


def test__open_ena_submission_session_failed_setup_keeps_its_error_when_close_fails(
    monkeypatch, password_file: Path, caplog
):
    """Tests the case where setup fails and the close then fails too: the setup's
    error is the one that propagates, and the close failure is logged."""

    class _FailingConn(_RecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_ATTACH):
                raise duckdb.Error("attach refused")
            return super().execute(sql, params)

    conn = _FailingConn(close_failure=_CLOSE_FAILURE)
    monkeypatch.setattr(catalog_module, "connect_with_miint_staged", lambda: conn)

    with caplog.at_level("WARNING", logger=catalog_module.__name__):
        with pytest.raises(duckdb.Error, match="attach refused"):
            catalog_module._open_ena_submission_session(
                **_valid_kwargs(password_file, dry_run=False)
            )

    assert conn.close_count == 1
    assert [
        record.getMessage() for record in caplog.records if record.name == catalog_module.__name__
    ] == [f"ENA submission session failed to close: Error: {_CLOSE_FAILURE}"]


def test__open_ena_submission_session_emits_no_install(monkeypatch, password_file: Path):
    """Tests the case where a session is opened: no extension statement is
    issued, since the staged connect helper already loads miint and httpfs."""
    conn = _open(monkeypatch, password_file)
    for statement in conn.statements:
        assert "INSTALL" not in statement.upper(), statement
        assert "LOAD " not in statement.upper(), statement


@pytest.mark.parametrize("endpoint", _INVALID_ENDPOINTS)
def test__open_ena_submission_session_invalid_endpoint_raises(
    monkeypatch, password_file: Path, endpoint: str
):
    """Tests the case where the session is opened directly with an endpoint
    outside ENA's two environments: it fails naming the endpoint, and no
    connection is opened."""
    monkeypatch.setattr(
        catalog_module,
        "connect_with_miint_staged",
        lambda: pytest.fail("no connection may be opened"),
    )
    with pytest.raises(EnaSubmissionError, match="endpoint"):
        catalog_module._open_ena_submission_session(
            **_valid_kwargs(password_file, endpoint=endpoint, dry_run=False)
        )


@pytest.mark.parametrize(
    ("field", "overrides"),
    [
        ("webin_user", {"webin_user": ""}),
        ("webin_user", {"webin_user": "   "}),
        *[("endpoint", {"endpoint": endpoint}) for endpoint in _INVALID_ENDPOINTS],
        ("password", {"webin_password_file": Path("/nonexistent/webin_password.txt")}),
    ],
)
def test_EnaSubmissionCatalog_invalid_configuration_raises(
    monkeypatch, password_file: Path, field: str, overrides: dict
):
    """Tests the case where a required parameter is blank or absent: construction
    fails loud naming the field, and no session is opened."""
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: pytest.fail("no session may be opened"))
    with pytest.raises(EnaSubmissionError, match=field):
        EnaSubmissionCatalog(**_valid_kwargs(password_file, **overrides))


@pytest.mark.parametrize("insert_raises", [False, True])
def test__run_session_closes(monkeypatch, password_file: Path, insert_raises: bool):
    """Tests the case where the insert returns and the case where it raises: the
    connection is closed once either way, with no statement after the insert's,
    and an error from the insert is not swallowed."""
    conn = _RecordingConn()
    catalog = _catalog_over(monkeypatch, password_file, conn)

    def insert(con):
        if insert_raises:
            raise ValueError("from the insert")
        return "inserted"

    if insert_raises:
        with pytest.raises(ValueError, match="from the insert"):
            catalog._run_session(insert)
    else:
        assert catalog._run_session(insert) == "inserted"

    assert conn.statements == []
    assert conn.close_count == 1


@pytest.mark.parametrize("insert_raises", [False, True], ids=["clean insert", "raising insert"])
def test__run_session_close_failure(monkeypatch, caplog, password_file: Path, insert_raises: bool):
    """Tests the case where the close fails after an insert that returned and the
    case where it fails after an insert that raised: the insert's result or error
    is the one that leaves, the close is attempted once, and its failure is logged."""
    conn = _RecordingConn(close_failure=_CLOSE_FAILURE)
    catalog = _catalog_over(monkeypatch, password_file, conn)

    def insert(con):
        if insert_raises:
            raise ValueError("from the insert")
        return "inserted"

    with caplog.at_level("WARNING", logger=catalog_module.__name__):
        if insert_raises:
            with pytest.raises(ValueError, match="from the insert"):
                catalog._run_session(insert)
        else:
            assert catalog._run_session(insert) == "inserted"

    assert conn.close_count == 1
    assert [
        record.getMessage() for record in caplog.records if record.name == catalog_module.__name__
    ] == [f"ENA submission session failed to close: Error: {_CLOSE_FAILURE}"]


def test_each_submit_opens_and_closes_a_session_of_its_own(monkeypatch, password_file: Path):
    """Tests the case where one catalog submits twice: each submit opens its own
    session and closes it before returning, and the catalog holds none between."""
    first_conn = _RecordingConn([("PRJEB1", "ERP1")])
    second_conn = _RecordingConn([("PRJEB2", "ERP2")])
    handed = iter((first_conn, second_conn))
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: next(handed))
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file))

    assert catalog._submit_project_row(_project_row()) == ("PRJEB1", "ERP1")
    assert (first_conn.close_count, second_conn.close_count) == (1, 0)
    assert catalog._submit_project_row(_project_row()) == ("PRJEB2", "ERP2")
    assert (first_conn.close_count, second_conn.close_count) == (1, 1)
    assert not any(isinstance(value, _RecordingConn) for value in vars(catalog).values())


def test_catalog_uses_staged_connect():
    """Tests the case where the module's connect helper is inspected: it is the
    LOAD-only staged form, with the INSTALL-based client helper absent."""
    assert catalog_module.connect_with_miint_staged is miint_module.connect_with_miint_staged
    assert not hasattr(catalog_module, "connect_with_miint")


@pytest.mark.parametrize(("spec", "row_model"), _SPEC_ROW_MODELS)
def test_EnaObjectSpec_columns_bind_from_model_fields(spec: EnaObjectSpec, row_model: type):
    """Tests the case where a spec's columns are checked against its row model:
    the two name exactly the same set, so every column has a field to bind from
    and a field added without its column cannot go silently unsent."""
    assert set(spec.columns) == set(row_model.model_fields)


def test_EnaObjectSpec_every_spec_is_registered():
    """Tests the case where a spec is added to the module but not paired with a
    row model: the omission fails here rather than leaving the new object
    silently unchecked."""
    defined_specs = {
        value for value in vars(catalog_module).values() if isinstance(value, EnaObjectSpec)
    }
    registered_specs = {spec for spec, _ in _SPEC_ROW_MODELS}
    assert defined_specs == registered_specs


def test_EnaObjectSpec_returning_batch_leads_with_alias():
    """Tests the case where a batch insert's RETURNING list is built: the alias
    leads, ahead of the single-row form's columns unchanged."""
    spec = EnaObjectSpec(
        object_kind=EnaObjectKind.SAMPLE,
        table="ena.widgets",
        columns=("alias", "size"),
        returning=("first_accession", "second_accession"),
    )
    assert spec.returning_batch == ("alias", "first_accession", "second_accession")


def test__submit_project_row(monkeypatch, password_file: Path):
    """Tests the case where a project is submitted: one INSERT carries the
    spec's columns with a placeholder each, the row's values bind in column
    order, and ENA's assigned accessions come back as the spec's tuple."""
    conn = _RecordingConn([("PRJEB77", "ERP77")])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    assigned = catalog._submit_project_row(_project_row())
    assert [sql for sql in conn.statements if sql.startswith(_INSERT)] == [_PROJECT_INSERT_SQL]
    assert _last_insert_parameters(conn) == ["QS7", "A study", None, "other"]
    assert assigned == ("PRJEB77", "ERP77")


def test__submit_project_row_dry_run_returns_none(monkeypatch, password_file: Path):
    """Tests the case where a validate-only session returns no row: the project
    submit reports no accession rather than failing on an empty result."""
    conn = _RecordingConn([])
    catalog = _catalog_over(monkeypatch, password_file, conn, dry_run=True)
    assert catalog._submit_project_row(_project_row()) is None


def test__submit_project_row_no_result_raises(monkeypatch, password_file: Path):
    """Tests the case where a session that is not validate-only returns no row:
    the submit fails rather than reporting an accepted project as unassigned."""
    conn = _RecordingConn([])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaSubmissionError, match="QS7"):
        catalog._submit_project_row(_project_row())


def test__submit_sample_rows(monkeypatch, password_file: Path):
    """Tests the case where several samples are submitted: a single INSERT
    carries one placeholder group per row, every row's values bind in column
    order, and the batch RETURNING asks for the alias alongside."""
    conn = _RecordingConn([("QB11", "ERS11", "SAMEA11"), ("QB12", "ERS12", "SAMEA12")])
    rows = [_sample_row("QB11"), _sample_row("QB12")]
    catalog = _catalog_over(monkeypatch, password_file, conn)
    catalog._submit_sample_rows(rows)
    assert [sql for sql in conn.statements if sql.startswith(_INSERT)] == [_TWO_SAMPLE_INSERT_SQL]
    assert _last_insert_parameters(conn) == [
        "QB11",
        408170,
        _CHECKLIST,
        {"collection date": "2026-01-15"},
        {},
        "QB12",
        408170,
        _CHECKLIST,
        {"collection date": "2026-01-15"},
        {},
    ]


def test__submit_sample_rows_maps_results_by_alias(monkeypatch, password_file: Path):
    """Tests the case where the returned rows arrive in an order other than the
    one submitted: each row's accessions are matched to it by alias."""
    conn = _RecordingConn([("QB12", "ERS12", "SAMEA12"), ("QB11", "ERS11", "SAMEA11")])
    rows = [_sample_row("QB11"), _sample_row("QB12")]
    catalog = _catalog_over(monkeypatch, password_file, conn)
    assigned = catalog._submit_sample_rows(rows)
    assert assigned == [("ERS11", "SAMEA11"), ("ERS12", "SAMEA12")]


def test__submit_sample_rows_missing_alias_raises(monkeypatch, password_file: Path):
    """Tests the case where a session that is not validate-only returns no row
    for one submitted alias: the submit fails naming it, rather than reporting
    an accepted sample as unassigned."""
    conn = _RecordingConn([("QB11", "ERS11", "SAMEA11")])
    rows = [_sample_row("QB11"), _sample_row("QB13")]
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaSubmissionError, match="QB13"):
        catalog._submit_sample_rows(rows)


def test__submit_sample_rows_dry_run_returns_none_per_row(monkeypatch, password_file: Path):
    """Tests the case where a validate-only session returns no rows: every
    submitted sample reports no accession, one entry per input row."""
    conn = _RecordingConn([])
    rows = [_sample_row("QB11"), _sample_row("QB12")]
    catalog = _catalog_over(monkeypatch, password_file, conn, dry_run=True)
    assert catalog._submit_sample_rows(rows) == [None, None]


def test__submit_sample_rows_empty_opens_no_session(monkeypatch, password_file: Path):
    """Tests the case where an empty list is submitted: no session is opened and
    no statement sent, since an INSERT with no VALUES group is not valid SQL."""
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: pytest.fail("no session may be opened"))
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file))
    assert catalog._submit_sample_rows([]) == []


def test__insert_returning_rows_already_submitted(monkeypatch, password_file: Path):
    """Tests the case where ENA's receipt reports the alias already deposited:
    the alias and the accession it names ride together on a distinguishable
    error, so a caller can record it rather than treat the submission as lost."""
    conn = _RecordingConn(failures={_INSERT: _RECEIPT_ALREADY_SUBMITTED})
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaAlreadySubmittedError) as raised:
        catalog._submit_project_row(_project_row())
    assert (raised.value.object_kind, raised.value.existing) == (
        EnaObjectKind.PROJECT,
        (EnaExistingAccession("QS7", "PRJEB77"),),
    )


def test__insert_returning_rows_alias_check_blocked(monkeypatch, password_file: Path):
    """Tests the case where miint's own pre-POST alias check refuses the insert:
    every colliding alias is carried, and the error says no accession is
    available from this path."""
    conn = _RecordingConn(failures={_INSERT: _MIINT_ALIAS_CHECK_BLOCKED})
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaAliasCheckBlockedError) as raised:
        catalog._submit_sample_rows([_sample_row("QB11"), _sample_row("QB12")])
    assert (raised.value.object_kind, raised.value.aliases) == (
        EnaObjectKind.SAMPLE,
        ("QB11", "QB12"),
    )
    assert "no accession" in str(raised.value)


def test__insert_returning_rows_checklist_validation(monkeypatch, password_file: Path):
    """Tests the case where miint's checklist validator refuses the insert: the
    per-attribute detail is carried on its own error, since it means incomplete
    data rather than an object already deposited."""
    conn = _RecordingConn(failures={_INSERT: _MIINT_CHECKLIST_VALIDATION})
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaChecklistValidationError) as raised:
        catalog._submit_sample_rows([_sample_row("QB11")])
    assert (raised.value.object_kind, raised.value.detail) == (
        EnaObjectKind.SAMPLE,
        _CHECKLIST_VALIDATION_DETAIL,
    )


def test__insert_returning_rows_unclassified_failure(monkeypatch, password_file: Path):
    """Tests the case where a failure matches none of the three known shapes:
    the base error carries the exception's text, so an unrecognized rejection
    is reported as itself rather than reshaped into one of them."""
    suspended = "INSERT INTO ena.samples failed: Webin account is suspended"
    conn = _RecordingConn(failures={_INSERT: suspended})
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaSubmissionError, match="Webin account is suspended") as raised:
        catalog._submit_sample_rows([_sample_row("QB11")])
    assert type(raised.value) is EnaSubmissionError


def test__insert_returning_rows_already_submitted_names_every_collision(
    monkeypatch, password_file: Path
):
    """Tests the case where one envelope collides on several of its rows: every
    alias ENA's receipt names is carried, since a caller recording only the
    first would lose the rest with nothing saying so."""
    # miint joins ENA's messages with "; "
    rejections = [
        _already_exists_error("sample", "QB11", "ERS11"),
        _already_exists_error("sample", "QB12", "ERS12"),
    ]
    receipt = f"INSERT INTO ena.samples failed: {'; '.join(rejections)}"
    conn = _RecordingConn(failures={_INSERT: receipt})
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaAlreadySubmittedError) as raised:
        catalog._submit_sample_rows([_sample_row("QB11"), _sample_row("QB12")])
    assert raised.value.existing == (
        EnaExistingAccession("QB11", "ERS11"),
        EnaExistingAccession("QB12", "ERS12"),
    )


def test__classify_submission_failure_accession_without_its_alias():
    """Tests the case where a receipt names an accession but not the alias it
    belongs to: the accession is still carried, marked as unattributable rather
    than dropped or paired with a guess."""
    message = 'INSERT INTO ena.projects failed: The object being added already exists in the submission account with accession: "PRJEB77".'  # noqa: E501
    classified = catalog_module._classify_submission_failure(catalog_module._PROJECT_SPEC, message)
    assert isinstance(classified, EnaAlreadySubmittedError)
    assert classified.existing == (EnaExistingAccession(None, "PRJEB77"),)


def test__classify_submission_failure_alias_check_without_quoted_aliases():
    """Tests the case where the alias-check sentence matches but names nothing
    extractable: the base error reports the disagreement instead of an
    alias-check error carrying the empty payload it exists to deliver."""
    message = "INSERT INTO ena.samples: aliases already exist in submission account: QB11, QB12"
    classified = catalog_module._classify_submission_failure(catalog_module._SAMPLE_SPEC, message)
    assert type(classified) is EnaSubmissionError
    assert "no alias could be read" in str(classified)


def test__bind_values_orders_to_spec_columns():
    """Tests the case where a spec's column order differs from its model's field
    order: values are selected by name, so each lands under its own column
    rather than following the model's declaration order."""
    spec = EnaObjectSpec(
        object_kind=EnaObjectKind.PROJECT,
        table="ena.projects",
        columns=("project_type", "alias"),
        returning=("prjeb_accession",),
    )
    values = catalog_module._bind_values(spec, _project_row())
    assert values == ("other", "QS7")


def test__submit_sample_rows_duplicate_alias_raises(monkeypatch, password_file: Path):
    """Tests the case where two rows share an alias: the submission is refused
    before any session is opened, since results are keyed by alias and the two
    would otherwise both be handed the same accessions."""
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: pytest.fail("no session may be opened"))
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file))
    with pytest.raises(EnaSubmissionError, match="distinct alias"):
        catalog._submit_sample_rows([_sample_row("QB11"), _sample_row("QB11")])


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
@pytest.mark.parametrize("field", ["alias", "checklist"])
def test_EnaSampleRow_blank_text_is_refused(field: str, blank: str):
    """Tests the case where a sample's alias or checklist carries no content: it
    is refused at construction."""
    overrides = {"alias": "QB11", "checklist": _CHECKLIST, field: blank}
    with pytest.raises(ValidationError):
        EnaSampleRow(taxon_id=408170, **overrides)


@pytest.mark.parametrize("blank", ["", "   "])
def test_EnaProjectRow_blank_alias_is_refused(blank: str):
    """Tests the case where a project's alias carries no content: it is refused
    at construction rather than reaching miint, whose own guard passes
    whitespace through."""
    with pytest.raises(ValidationError):
        EnaProjectRow(alias=blank, title="A study", project_type="other")


@pytest.mark.parametrize(
    ("model", "overrides"),
    [
        (EnaSampleRow, {"taxon_id": 408170, "checklist": _CHECKLIST}),
        (EnaProjectRow, {}),
    ],
    ids=["sample", "project"],
)
def test_ena_row_alias_is_stripped(model: type, overrides: dict):
    """Tests the case where an alias arrives with stray padding: it is stored
    stripped, so one alias written two ways keys to the same result."""
    row = model(alias="  QB11  ", **overrides)
    assert row.alias == "QB11"


class _ThreadRecordingConn(_RecordingConn):
    """A recording connection that also records, per statement keyword and for
    `close`, the first thread that ran it."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.threads: dict[str, int] = {}

    def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
        self.threads.setdefault(sql.split()[0], threading.get_ident())
        return super().execute(sql, params)

    def close(self) -> None:
        self.threads.setdefault("close", threading.get_ident())
        super().close()


async def _passing_check(app, *, study_idx, biosample_export_ids=()):
    """Stands in for the deposit check, passing every study."""
    return EnaDepositStudy(export_entity_id=f"QS{study_idx}", title="A study", description=None)


@pytest.mark.parametrize("path", ["project", "samples"])
async def test_a_submit_maps_opens_inserts_and_closes_in_one_worker_thread(
    monkeypatch, password_file: Path, path: str
):
    """The mapping, the open (extension LOAD, secret, ATTACH), the insert (a round
    trip to ENA) and the close all run in one worker-thread call,
    none of them on the loop's thread."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    ran_on: dict[str, int] = {}
    mapper = (
        "map_study_to_ena_project_row" if path == "project" else "map_biosample_to_ena_sample_row"
    )
    real_mapper = getattr(deposit_module, mapper)

    def recording_mapper(*args, **kwargs):
        ran_on.setdefault("map", threading.get_ident())
        return real_mapper(*args, **kwargs)

    monkeypatch.setattr(deposit_module, mapper, recording_mapper)
    conn = _ThreadRecordingConn()

    def open_session(**kwargs) -> _RecordingConn:
        ran_on["open"] = threading.get_ident()
        return conn

    monkeypatch.setattr(_OPEN_SESSION, open_session)
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file, dry_run=True))
    if path == "project":
        await submit_project(catalog, None, study_idx=1)
    else:
        await submit_samples(catalog, None, study_idx=1, samples=[_sample_source("QB11")])

    ran_on.update(conn.threads)
    assert set(ran_on) == {"map", "open", "INSERT", "close"}
    assert len(set(ran_on.values())) == 1
    assert threading.get_ident() not in ran_on.values()


async def test_two_gathered_submits_each_use_a_connection_of_their_own(
    monkeypatch, password_file: Path
):
    """Two submits gathered on one catalog each open, use and close their own
    connection, and both succeed. Each insert waits, up to a bound, for the other's
    to start, so the two are in flight at once."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    both_inserting = threading.Barrier(2, timeout=5)

    class _OverlappingConn(_RecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_INSERT):
                both_inserting.wait()
            return super().execute(sql, params)

    opened: list[_OverlappingConn] = []

    def open_session(**kwargs) -> _RecordingConn:
        conn = _OverlappingConn([])
        opened.append(conn)
        return conn

    monkeypatch.setattr(_OPEN_SESSION, open_session)
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file, dry_run=True))
    project, samples = await asyncio.gather(
        submit_project(catalog, None, study_idx=1),
        submit_samples(catalog, None, study_idx=2, samples=[_sample_source("QB11")]),
    )

    assert len({id(conn) for conn in opened}) == 2
    for conn in opened:
        assert len([sql for sql in conn.statements if sql.startswith(_INSERT)]) == 1
        assert conn.close_count == 1
    assert (project, samples) == (None, [None])


async def test_a_submit_cancelled_mid_insert_still_closes_its_session(
    monkeypatch, password_file: Path
):
    """Cancelling the caller does not stop the worker thread: the insert finishes,
    and the thread then closes the session, off the loop."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    inserting, release, closed = threading.Event(), threading.Event(), threading.Event()

    class _BlockingConn(_ThreadRecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_INSERT):
                inserting.set()
                release.wait(timeout=5)
            return super().execute(sql, params)

        def close(self) -> None:
            super().close()
            closed.set()

    conn = _BlockingConn([("PRJEB1", "ERP1")])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    task = asyncio.create_task(submit_project(catalog, None, study_idx=1))
    assert await asyncio.to_thread(inserting.wait, 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert conn.close_count == 0
    release.set()

    assert await asyncio.to_thread(closed.wait, 5)
    assert conn.statements[-1].startswith(_INSERT)
    assert conn.close_count == 1
    assert conn.threads["close"] != threading.get_ident()


def _assigned_log(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == catalog_module.__name__]


@pytest.mark.parametrize("path", ["project", "samples"])
async def test_a_submit_cancelled_mid_insert_logs_what_ena_assigned(
    monkeypatch, caplog, password_file: Path, path: str
):
    """Cancel the submit while its insert is blocked, then let the insert return:
    the caller gets CancelledError, and the worker thread logs the alias with the
    accessions ENA assigned."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    inserting, release, closed = threading.Event(), threading.Event(), threading.Event()
    returned = [("PRJEB1", "ERP1")] if path == "project" else [("QB11", "ERS1", "SAMEA1")]

    class _BlockingConn(_RecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_INSERT):
                inserting.set()
                release.wait(timeout=5)
            return super().execute(sql, params)

        def close(self) -> None:
            super().close()
            closed.set()

    conn = _BlockingConn(returned)
    catalog = _catalog_over(monkeypatch, password_file, conn)
    submit = (
        submit_project(catalog, None, study_idx=1)
        if path == "project"
        else submit_samples(catalog, None, study_idx=1, samples=[_sample_source("QB11")])
    )
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        task = asyncio.create_task(submit)
        assert await asyncio.to_thread(inserting.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert _assigned_log(caplog) == []
        release.set()
        assert await asyncio.to_thread(closed.wait, 5)

    expected = (
        "ENA project submission returned: QS1: PRJEB1/ERP1"
        if path == "project"
        else "ENA sample submission returned: QB11: ERS1/SAMEA1"
    )
    assert _assigned_log(caplog) == [expected]


def _failure_log(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == deposit_module.__name__]


_SUSPENDED = "INSERT INTO ena.projects failed: Webin account is suspended"


def _submit_two(catalog: EnaSubmissionCatalog, path: str):
    """The project submit of study 1, or the sample submit of QB11 and QB12."""
    if path == "project":
        return submit_project(catalog, None, study_idx=1)
    return submit_samples(
        catalog, None, study_idx=1, samples=[_sample_source("QB11"), _sample_source("QB12")]
    )


class _EventHandler(logging.Handler):
    """Sets `event` on the first record from the logger named `name`.

    Added to the root logger after `caplog`'s handler, it runs after that handler
    has stored the record: a logger calls its handlers in the order they were
    added.
    """

    def __init__(self, event: threading.Event, name: str) -> None:
        super().__init__()
        self.event = event
        self.name_wanted = name

    def emit(self, record: logging.LogRecord) -> None:
        if record.name == self.name_wanted:
            self.event.set()


@pytest.mark.parametrize(
    ("path", "returned", "failures", "expected_returned_log", "expected_failure_log"),
    [
        pytest.param(
            "project",
            None,
            {_INSERT: _SUSPENDED},
            [],
            "ENA project submission of QS1 failed: EnaSubmissionError:"
            f" ENA project submission failed: {_SUSPENDED}",
            id="project-insert-raises",
        ),
        pytest.param(
            "samples",
            None,
            {_INSERT: _SUSPENDED},
            [],
            "ENA sample submission of QB11, QB12 failed: EnaSubmissionError:"
            f" ENA sample submission failed: {_SUSPENDED}",
            id="samples-insert-raises",
        ),
        pytest.param(
            "project",
            [("PRJEB1", "ERP1"), ("PRJEB2", "ERP2")],
            None,
            ["ENA project submission returned: QS1: PRJEB1/ERP1, QS1: PRJEB2/ERP2"],
            "ENA project submission of QS1 failed: EnaSubmissionError: ENA's answer to the"
            " submission of project 'QS1' has rows with different accessions;"
            " it returned: QS1: PRJEB1/ERP1, QS1: PRJEB2/ERP2",
            id="project-answer-refused",
        ),
        pytest.param(
            "samples",
            [("QB11", "ERS1", "SAMEA1")],
            None,
            ["ENA sample submission returned: QB11: ERS1/SAMEA1"],
            "ENA sample submission of QB11, QB12 failed: EnaSubmissionError: ENA's answer to"
            " the sample submission has no row for ENA samples ['QB12'];"
            " it returned: QB11: ERS1/SAMEA1",
            id="samples-answer-refused",
        ),
    ],
)
async def test_a_submit_cancelled_mid_insert_logs_its_failure(
    monkeypatch,
    caplog,
    password_file: Path,
    path: str,
    returned: list[tuple] | None,
    failures: dict[str, str] | None,
    expected_returned_log: list[str],
    expected_failure_log: str,
):
    """Cancel the submit while its insert is blocked, then let the insert raise, or
    return an answer the submit refuses: the caller gets CancelledError, and the
    worker thread logs the error once at WARNING, after any row ENA returned."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    inserting, release, failure_logged = threading.Event(), threading.Event(), threading.Event()

    class _BlockingConn(_RecordingConn):
        def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
            if sql.startswith(_INSERT):
                inserting.set()
                release.wait(timeout=5)
            return super().execute(sql, params)

    conn = _BlockingConn(returned, failures=failures)
    catalog = _catalog_over(monkeypatch, password_file, conn)
    handler = _EventHandler(failure_logged, deposit_module.__name__)
    logging.getLogger().addHandler(handler)
    try:
        with caplog.at_level("INFO"):
            task = asyncio.create_task(_submit_two(catalog, path))
            assert await asyncio.to_thread(inserting.wait, 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert _failure_log(caplog) == []
            release.set()
            assert await asyncio.to_thread(failure_logged.wait, 5)
    finally:
        logging.getLogger().removeHandler(handler)

    assert _assigned_log(caplog) == expected_returned_log
    assert _failure_log(caplog) == [expected_failure_log]
    ours = [
        r for r in caplog.records if r.name in {catalog_module.__name__, deposit_module.__name__}
    ]
    assert [r.name for r in ours][-1] == deposit_module.__name__
    assert ours[-1].levelname == "WARNING"


@pytest.mark.parametrize(
    ("path", "returned", "failures", "expected"),
    [
        pytest.param(
            "project",
            None,
            {_INSERT: _SUSPENDED},
            "ENA project submission of QS1 failed: EnaSubmissionError:"
            f" ENA project submission failed: {_SUSPENDED}",
            id="project-insert-raises",
        ),
        pytest.param(
            "samples",
            [("QB11", "ERS1", "SAMEA1")],
            None,
            "ENA sample submission of QB11, QB12 failed: EnaSubmissionError: ENA's answer to"
            " the sample submission has no row for ENA samples ['QB12'];"
            " it returned: QB11: ERS1/SAMEA1",
            id="samples-answer-refused",
        ),
    ],
)
async def test_a_failed_submit_logs_its_failure_once_and_raises_it(
    monkeypatch,
    caplog,
    password_file: Path,
    path: str,
    returned: list[tuple] | None,
    failures: dict[str, str] | None,
    expected: str,
):
    """A submit that is not cancelled and fails: the caller gets the error, and the
    worker thread logs it once."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned, failures=failures))
    with caplog.at_level("INFO"):
        with pytest.raises(EnaSubmissionError) as raised:
            await _submit_two(catalog, path)
    assert _failure_log(caplog) == [expected]
    assert expected.endswith(f": {raised.value}")


async def test_a_mapping_failure_is_logged_with_the_aliases(
    monkeypatch, caplog, password_file: Path
):
    """A biosample the mapper refuses fails the sample submit before any session is
    opened, and the worker thread logs the error with every alias submitted."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: pytest.fail("no session may be opened"))
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file))
    unmappable = EnaSampleSource(
        export_entity_id="QB12", checklist=None, requirements=[], metadata={}
    )
    with caplog.at_level("INFO"):
        with pytest.raises(EnaMappingError):
            await submit_samples(
                catalog, None, study_idx=1, samples=[_sample_source("QB11"), unmappable]
            )
    assert _failure_log(caplog) == [
        "ENA sample submission of QB11, QB12 failed: EnaMappingError: biosample QB12 claims"
        " no metadata checklist, which an ENA sample requires"
    ]


async def test_a_dry_run_submit_logs_that_none_was_assigned(
    monkeypatch, caplog, password_file: Path
):
    """Under dry-run the log names each alias and that ENA assigned it nothing."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn([]), dry_run=True)
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        assert await submit_project(catalog, None, study_idx=3) is None
        assert await submit_samples(
            catalog,
            None,
            study_idx=3,
            samples=[_sample_source("QB11"), _sample_source("QB12")],
        ) == [None, None]
    assert _assigned_log(caplog) == [
        "ENA project submission returned: QS3: none assigned (dry-run)",
        "ENA sample submission returned: QB11: none assigned (dry-run),"
        " QB12: none assigned (dry-run)",
    ]


async def test_a_sample_answer_missing_an_alias_logs_and_names_what_ena_returned(
    monkeypatch, caplog, password_file: Path
):
    """Three samples submitted, and ENA's answer carries rows for the first and the
    last, in the other order: the error names the missing alias and what ENA
    returned, and the log line carries each returned alias with its own
    accessions."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    conn = _RecordingConn([("QB13", "ERS3", "SAMEA3"), ("QB11", "ERS1", "SAMEA1")])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError) as raised:
            await submit_samples(
                catalog,
                None,
                study_idx=1,
                samples=[_sample_source("QB11"), _sample_source("QB12"), _sample_source("QB13")],
            )
    assert str(raised.value) == (
        "ENA's answer to the sample submission has no row for ENA samples ['QB12'];"
        " it returned: QB13: ERS3/SAMEA3, QB11: ERS1/SAMEA1"
    )
    assert _assigned_log(caplog) == [
        "ENA sample submission returned: QB13: ERS3/SAMEA3, QB11: ERS1/SAMEA1"
    ]


@pytest.mark.parametrize("path", ["project", "samples"])
async def test_an_answer_with_no_rows_outside_dry_run_logs_nothing_returned_and_raises(
    monkeypatch, caplog, password_file: Path, path: str
):
    """ENA's answer carries no row at all outside dry-run: the log line says nothing
    came back, and the error names every alias submitted."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn([]))
    submit = (
        submit_project(catalog, None, study_idx=1)
        if path == "project"
        else submit_samples(
            catalog, None, study_idx=1, samples=[_sample_source("QB11"), _sample_source("QB12")]
        )
    )
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError) as raised:
            await submit
    expected_error, expected_log = (
        (
            "ENA returned no accessions for project 'QS1'",
            "ENA project submission returned: nothing",
        )
        if path == "project"
        else (
            "ENA's answer to the sample submission has no row for ENA samples"
            " ['QB11', 'QB12']; it returned: nothing",
            "ENA sample submission returned: nothing",
        )
    )
    assert str(raised.value) == expected_error
    assert _assigned_log(caplog) == [expected_log]


@pytest.mark.parametrize(
    ("returned", "expected_problem", "expected_returned"),
    [
        pytest.param(
            [("QB11", "ERS1", "SAMEA1"), ("QB12", "ERS2", "SAMEA2"), ("QB11", "ERS9", "SAMEA9")],
            "rows with different accessions for ENA samples ['QB11']",
            "QB11: ERS1/SAMEA1, QB12: ERS2/SAMEA2, QB11: ERS9/SAMEA9",
            id="conflicting-repeat",
        ),
        pytest.param(
            [("QB11", "ERS1", "SAMEA1"), ("QB12", "ERS2", "SAMEA2"), ("QB19", "ERS9", "SAMEA9")],
            "rows for ENA sample aliases not submitted ['QB19']",
            "QB11: ERS1/SAMEA1, QB12: ERS2/SAMEA2, QB19: ERS9/SAMEA9",
            id="stray",
        ),
        pytest.param(
            [("QB11", "ERS1", "SAMEA1"), ("QB12", "ERS2", None)],
            "a NULL accession for ENA samples ['QB12']",
            "QB11: ERS1/SAMEA1, QB12: ERS2/NULL",
            id="null-last-accession",
        ),
        pytest.param(
            [("QB11", "ERS1", "SAMEA1"), ("QB12", None, "SAMEA2")],
            "a NULL accession for ENA samples ['QB12']",
            "QB11: ERS1/SAMEA1, QB12: NULL/SAMEA2",
            id="null-first-accession",
        ),
    ],
)
async def test_a_sample_answer_with_an_unexpected_row_logs_every_row_and_raises(
    monkeypatch,
    caplog,
    password_file: Path,
    returned: list[tuple],
    expected_problem: str,
    expected_returned: str,
):
    """ENA's answer repeats a submitted alias with other accessions, carries an
    alias that was not submitted, or carries a NULL accession: the submit fails
    naming the alias, and the log line carries every row as ENA returned it."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned))
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError) as raised:
            await submit_samples(
                catalog, None, study_idx=1, samples=[_sample_source("QB11"), _sample_source("QB12")]
            )
    assert str(raised.value) == (
        f"ENA's answer to the sample submission has {expected_problem};"
        f" it returned: {expected_returned}"
    )
    assert _assigned_log(caplog) == [f"ENA sample submission returned: {expected_returned}"]


async def test_a_sample_answer_repeating_an_identical_row_is_one_answer(
    monkeypatch, caplog, password_file: Path
):
    """ENA's answer repeats a submitted alias with the same accessions: the rows are
    one answer for it, the submit returns each alias's accessions, and the log line
    carries every row as ENA returned it."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    returned = [("QB11", "ERS1", "SAMEA1"), ("QB12", "ERS2", "SAMEA2"), ("QB11", "ERS1", "SAMEA1")]
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned))
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        assigned = await submit_samples(
            catalog, None, study_idx=1, samples=[_sample_source("QB11"), _sample_source("QB12")]
        )
    assert assigned == [("ERS1", "SAMEA1"), ("ERS2", "SAMEA2")]
    assert _assigned_log(caplog) == [
        "ENA sample submission returned: QB11: ERS1/SAMEA1, QB12: ERS2/SAMEA2, QB11: ERS1/SAMEA1"
    ]


@pytest.mark.parametrize(
    ("returned", "expected_problem", "expected_returned"),
    [
        pytest.param(
            [("PRJEB1", "ERP1"), ("PRJEB2", "ERP2")],
            "rows with different accessions",
            "QS1: PRJEB1/ERP1, QS1: PRJEB2/ERP2",
            id="disagreeing-rows",
        ),
        pytest.param(
            [("PRJEB1", None)],
            "a NULL accession",
            "QS1: PRJEB1/NULL",
            id="null-last-accession",
        ),
        pytest.param(
            [(None, "ERP1")],
            "a NULL accession",
            "QS1: NULL/ERP1",
            id="null-first-accession",
        ),
    ],
)
async def test_a_project_answer_with_an_unexpected_row_logs_every_row_and_raises(
    monkeypatch,
    caplog,
    password_file: Path,
    returned: list[tuple],
    expected_problem: str,
    expected_returned: str,
):
    """ENA's answer to a project carries rows with different accessions, or a NULL
    accession: the submit fails, and the log line carries every row under the
    submitted alias."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned))
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError) as raised:
            await submit_project(catalog, None, study_idx=1)
    assert str(raised.value) == (
        f"ENA's answer to the submission of project 'QS1' has {expected_problem};"
        f" it returned: {expected_returned}"
    )
    assert _assigned_log(caplog) == [f"ENA project submission returned: {expected_returned}"]


async def test_a_project_answer_repeating_an_identical_row_is_one_answer(
    monkeypatch, caplog, password_file: Path
):
    """ENA's answer to a project repeats the same accessions: the rows are one
    answer, the submit returns the accessions, and the log line carries every row
    under the submitted alias."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    returned = [("PRJEB1", "ERP1"), ("PRJEB1", "ERP1")]
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned))
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        assigned = await submit_project(catalog, None, study_idx=1)
    assert assigned == ("PRJEB1", "ERP1")
    assert _assigned_log(caplog) == [
        "ENA project submission returned: QS1: PRJEB1/ERP1, QS1: PRJEB1/ERP1"
    ]


@pytest.mark.parametrize(
    ("path", "returned", "expected_returned"),
    [
        pytest.param("project", [("PRJEB1", "ERP1")], "QS1: PRJEB1/ERP1", id="project-accessioned"),
        pytest.param("project", [("PRJEB1", None)], "QS1: PRJEB1/NULL", id="project-null-last"),
        pytest.param("project", [(None, "ERP1")], "QS1: NULL/ERP1", id="project-null-first"),
        pytest.param(
            "samples", [("QB11", "ERS1", "SAMEA1")], "QB11: ERS1/SAMEA1", id="samples-accessioned"
        ),
        pytest.param(
            "samples", [("QB11", "ERS1", None)], "QB11: ERS1/NULL", id="samples-null-last"
        ),
        pytest.param(
            "samples", [("QB11", None, "SAMEA1")], "QB11: NULL/SAMEA1", id="samples-null-first"
        ),
    ],
)
async def test_a_dry_run_answer_with_any_row_logs_and_raises(
    monkeypatch,
    caplog,
    password_file: Path,
    path: str,
    returned: list[tuple],
    expected_returned: str,
):
    """Under dry-run a returned row fails the submit, whether it carries accessions
    or a NULL, and the log line carries the row as ENA returned it. The sample
    answer covers one of the two aliases submitted."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    catalog = _catalog_over(monkeypatch, password_file, _RecordingConn(returned), dry_run=True)
    submit = (
        submit_project(catalog, None, study_idx=1)
        if path == "project"
        else submit_samples(
            catalog, None, study_idx=1, samples=[_sample_source("QB11"), _sample_source("QB12")]
        )
    )
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError) as raised:
            await submit
    kind, submission = (
        ("project", "submission of project 'QS1'")
        if path == "project"
        else ("sample", "sample submission")
    )
    assert str(raised.value) == (
        f"ENA's answer to the dry-run {submission} has rows, where a validate-only"
        f" session returns none; it returned: {expected_returned}"
    )
    assert _assigned_log(caplog) == [f"ENA {kind} submission returned: {expected_returned}"]


@pytest.mark.parametrize("path", ["project", "samples"])
async def test_a_refused_answer_is_logged_before_its_session_closes(
    monkeypatch, caplog, password_file: Path, path: str
):
    """The log line is already written when the session closes, on an answer the
    check then refuses: the log runs inside the session, before the check."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    logged_at_close: list[list[str]] = []

    class _SnapshotConn(_RecordingConn):
        def close(self) -> None:
            logged_at_close.append(_assigned_log(caplog))
            super().close()

    returned = (
        [("PRJEB1", "ERP1"), ("PRJEB2", "ERP2")]
        if path == "project"
        else [("QB11", "ERS1", "SAMEA1"), ("QB19", "ERS9", "SAMEA9")]
    )
    catalog = _catalog_over(monkeypatch, password_file, _SnapshotConn(returned))
    submit = (
        submit_project(catalog, None, study_idx=1)
        if path == "project"
        else submit_samples(catalog, None, study_idx=1, samples=[_sample_source("QB11")])
    )
    with caplog.at_level("INFO", logger=catalog_module.__name__):
        with pytest.raises(EnaSubmissionError):
            await submit
    expected = (
        "ENA project submission returned: QS1: PRJEB1/ERP1, QS1: PRJEB2/ERP2"
        if path == "project"
        else "ENA sample submission returned: QB11: ERS1/SAMEA1, QB19: ERS9/SAMEA9"
    )
    assert logged_at_close == [[expected]]


async def test_a_failed_insert_closes_its_session_and_raises_its_own_error(
    monkeypatch, password_file: Path
):
    """An insert that fails, followed by a close that fails too: the close is
    attempted once, and the insert's error is the one the caller gets."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    conn = _RecordingConn(
        failures={_INSERT: "INSERT INTO ena.projects failed: Webin account is suspended"},
        close_failure=_CLOSE_FAILURE,
    )
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaSubmissionError, match="Webin account is suspended"):
        await submit_project(catalog, None, study_idx=1)
    assert conn.close_count == 1


async def test_a_close_failure_after_an_accepted_insert_keeps_its_accessions(
    monkeypatch, caplog, password_file: Path
):
    """ENA accepts the insert and the close then fails: the caller still gets the
    accessions ENA assigned, the close is attempted once, and its failure is
    logged."""
    monkeypatch.setattr(deposit_module, "check_ena_deposit", _passing_check)
    conn = _RecordingConn([("PRJEB1", "ERP1")], close_failure=_CLOSE_FAILURE)
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with caplog.at_level("WARNING", logger=catalog_module.__name__):
        assert await submit_project(catalog, None, study_idx=1) == ("PRJEB1", "ERP1")
    assert conn.close_count == 1
    assert [
        record.getMessage() for record in caplog.records if record.name == catalog_module.__name__
    ] == [f"ENA submission session failed to close: Error: {_CLOSE_FAILURE}"]


async def test_a_refused_check_opens_no_session(monkeypatch, password_file: Path):
    """The check runs before the worker thread, so a refused deposit opens no
    session."""

    async def refusing_check(app, *, study_idx, biosample_export_ids=()):
        raise EnaDepositRefused("refused")

    monkeypatch.setattr(deposit_module, "check_ena_deposit", refusing_check)
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: pytest.fail("no session may be opened"))
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file))
    with pytest.raises(EnaDepositRefused):
        await submit_project(catalog, None, study_idx=1)
    with pytest.raises(EnaDepositRefused):
        await submit_samples(catalog, None, study_idx=1, samples=[_sample_source("QB11")])


def test_a_submit_cancelled_before_its_thread_starts_opens_no_session(
    monkeypatch, password_file: Path
):
    """A submit cancelled while its call waits for a worker never starts the call,
    so it opens no session; the same submit left to run opens one. Runs on a loop
    of its own, whose one-worker executor is held busy while the submit waits."""
    checked = threading.Event()

    async def recording_check(app, *, study_idx, biosample_export_ids=()):
        checked.set()
        return await _passing_check(app, study_idx=study_idx)

    monkeypatch.setattr(deposit_module, "check_ena_deposit", recording_check)
    opened: list[_RecordingConn] = []

    def open_session(**kwargs) -> _RecordingConn:
        conn = _RecordingConn([])
        opened.append(conn)
        return conn

    monkeypatch.setattr(_OPEN_SESSION, open_session)
    catalog = EnaSubmissionCatalog(**_valid_kwargs(password_file, dry_run=True))

    async def scenario() -> None:
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
        release = threading.Event()
        busy = asyncio.ensure_future(asyncio.to_thread(release.wait, 5))
        task = asyncio.create_task(submit_project(catalog, None, study_idx=1))
        await asyncio.sleep(0)
        assert checked.is_set()
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await busy
        assert opened == []
        assert await submit_project(catalog, None, study_idx=1) is None
        assert len(opened) == 1

    asyncio.run(scenario())

"""Fixtures and builders shared by the `ena_submission` tests."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from qiita_common.models import (
    BIOSAMPLE_FIELD_TAXON_ID,
    FieldDataType,
    MetadataChecklistRef,
    TerminologyTermRef,
)

from qiita_control_plane.ena_submission.catalog import EnaSubmissionCatalog
from qiita_control_plane.ena_submission.mapping import (
    EnaDepositStudy,
    EnaProjectRow,
    EnaSampleRow,
    EnaSampleSource,
)
from qiita_control_plane.repositories._sample_helpers import (
    ChecklistRequirementRow,
    GlobalMetadataRow,
)

_OPEN_SESSION = "qiita_control_plane.ena_submission.catalog._open_ena_submission_session"

# The prefix of every insert statement the catalog sends.
_INSERT = "INSERT INTO "

_WEBIN_USER = "Webin-00000"
_ENDPOINT = "test"
_CHECKLIST = "ERC000011"

_STUDY_TITLE = "Gut microbiome of resident penguins"
# Unrelated to any idx, so an alias composed from an idx cannot match by accident.
_STUDY_EXPORT_ENTITY_ID = "QS903"

_CHECKLIST_VALIDATION_DETAIL = f"sample alias 'QB11': checklist '{_CHECKLIST}' marks field 'collection date' as mandatory but it is missing or empty"  # noqa: E501


@pytest.fixture
def password_file(tmp_path: Path) -> Path:
    """A readable Webin password file; its contents are miint's to consume."""
    path = tmp_path / "webin_password.txt"
    path.write_text("not-a-real-password\n")
    return path


def _valid_kwargs(password_file: Path, **overrides) -> dict:
    """A configuration that passes validation, with any field replaced."""
    return {
        "webin_user": _WEBIN_USER,
        "webin_password_file": password_file,
        "endpoint": _ENDPOINT,
        **overrides,
    }


def _already_exists_error(object_noun: str, alias: str, accession: str) -> str:
    """ENA's rejection of an object already in the account, worded as its one
    documented example of it (for an analysis) shows."""
    return f'In {object_noun}, alias:"{alias}", accession:"". The object being added already exists in the submission account with accession: "{accession}".'  # noqa: E501


def _project_row() -> EnaProjectRow:
    """One project body, with the unpopulated columns left at their default."""
    return EnaProjectRow(alias="QS7", title="A study", project_type="other")


def _sample_row(alias: str) -> EnaSampleRow:
    """One sample body carrying a single checklist attribute and no units."""
    return EnaSampleRow(
        alias=alias,
        taxon_id=408170,
        checklist=_CHECKLIST,
        attributes={"collection date": "2026-01-15"},
    )


def _deposit_study(*, description: str | None = None) -> EnaDepositStudy:
    """The study columns the mappers read, as the deposit check returns them."""
    return EnaDepositStudy(
        export_entity_id=_STUDY_EXPORT_ENTITY_ID, title=_STUDY_TITLE, description=description
    )


def _sample_source(export_entity_id: str) -> EnaSampleSource:
    """A biosample that maps under `_CHECKLIST`, with the one attribute it marks
    mandatory."""
    entries = [
        (
            BIOSAMPLE_FIELD_TAXON_ID,
            TerminologyTermRef(idx=7, term_id="408170", label="human gut metagenome"),
            FieldDataType.TERMINOLOGY,
        ),
        ("collection_date", "2026-03-11", FieldDataType.TEXT),
    ]
    metadata = {
        name: GlobalMetadataRow(
            display_name=name, description=None, data_type=kind, value=value, internal_name=name
        )
        for name, value, kind in entries
    }
    return EnaSampleSource(
        export_entity_id=export_entity_id,
        checklist=MetadataChecklistRef(idx=1, name=_CHECKLIST),
        requirements=[
            ChecklistRequirementRow(
                checklist_field_name="collection date", internal_name="collection_date", unit=None
            )
        ],
        metadata=metadata,
    )


class _RecordingConn:
    """Stands in for a DuckDB connection, recording every statement executed
    and handing back a canned result set; a statement starting with a key of
    `failures` raises that key's error text instead, and `close` raises
    `close_failure` after counting the close."""

    def __init__(
        self,
        returned_rows: list[tuple] | None = None,
        *,
        failures: dict[str, str] | None = None,
        close_failure: str | None = None,
    ) -> None:
        self.statements: list[str] = []
        self.parameters: list[list | None] = []
        self.close_count = 0
        self._returned_rows = [] if returned_rows is None else returned_rows
        self._failures = failures or {}
        self._close_failure = close_failure

    def execute(self, sql: str, params: list | None = None) -> _RecordingConn:
        self.statements.append(sql)
        self.parameters.append(params)
        for prefix, error in self._failures.items():
            if sql.startswith(prefix):
                raise duckdb.Error(error)
        return self

    def fetchall(self) -> list[tuple]:
        return self._returned_rows

    @property
    def closed(self) -> bool:
        return self.close_count > 0

    def close(self) -> None:
        self.close_count += 1
        if self._close_failure is not None:
            raise duckdb.Error(self._close_failure)


def _catalog_over(
    monkeypatch, password_file: Path, conn: _RecordingConn, *, dry_run: bool = False
) -> EnaSubmissionCatalog:
    """A catalog every one of whose sessions is `conn`."""
    monkeypatch.setattr(_OPEN_SESSION, lambda **kwargs: conn)
    return EnaSubmissionCatalog(**_valid_kwargs(password_file, dry_run=dry_run))


def _last_insert_parameters(conn: _RecordingConn) -> list | None:
    """The bind values of the last INSERT `conn` ran."""
    inserts = [
        params
        for sql, params in zip(conn.statements, conn.parameters, strict=True)
        if sql.startswith(_INSERT)
    ]
    return inserts[-1]

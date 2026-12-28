"""Fixtures and builders shared by the `ena_submission` tests."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from qiita_common.models import StudyResponse, Tier, TraditionalKnowledgeAnswer

from qiita_control_plane.ena_submission import mapping
from qiita_control_plane.ena_submission.mapping import (
    EnaDepositClearance,
    EnaProjectDeposit,
    EnaProjectRow,
    EnaSampleDeposit,
    EnaSampleRow,
    clear_study_for_ena_deposit,
)
from qiita_control_plane.terms import Terms

_OPEN_SESSION = "qiita_control_plane.ena_submission.catalog._open_ena_submission_session"

_WEBIN_USER = "Webin-00000"
_ENDPOINT = "test"
_CHECKLIST = "ERC000011"

_STUDY_TITLE = "Gut microbiome of resident penguins"
# Unrelated to any idx, so an alias composed from an idx cannot match by accident.
_STUDY_EXPORT_ENTITY_ID = "QS903"

# A terms file as the control plane loads it; only its version is read here.
_TERMS = Terms(version="2026-12-01", body="", abs_statement="", data_user_notice="", path="/x")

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


# The catalog tests' subject is the catalog's I/O, so they wrap their own rows with
# the mapping module's issuing sentinel instead of clearing a study first; the
# preconditions and the refusal of a bare row are test_deposit_preconditions.py's.
def _project_deposit(row: EnaProjectRow | None = None) -> EnaProjectDeposit:
    """`row` (by default `_project_row()`) as the deposit `submit_project` takes."""
    return EnaProjectDeposit(row or _project_row(), mapping._ISSUED)


def _sample_deposits(*rows: EnaSampleRow) -> list[EnaSampleDeposit]:
    """`rows` as the deposits `submit_samples` takes."""
    return [EnaSampleDeposit(row, mapping._ISSUED) for row in rows]


def _study(
    *,
    description: str | None,
    traditional_knowledge: TraditionalKnowledgeAnswer = TraditionalKnowledgeAnswer.NOT_USED,
    owner_idx: int = 1,
) -> StudyResponse:
    """A study carrying the fields the project mapping reads; the rest are the
    model's required columns, filled flatly."""
    stamp = datetime(2026, 3, 11, tzinfo=UTC)
    answered = traditional_knowledge != TraditionalKnowledgeAnswer.UNANSWERED
    return StudyResponse(
        study_idx=25001,
        export_entity_id=_STUDY_EXPORT_ENTITY_ID,
        owner_idx=owner_idx,
        principal_investigator_idx=None,
        title=_STUDY_TITLE,
        alias=None,
        description=description,
        abstract=None,
        funding=None,
        ena_study_accession=None,
        bioproject_accession=None,
        notes=None,
        last_submission_at=None,
        submission_error=None,
        extra_metadata=None,
        default_tier=Tier.MEMBER,
        traditional_knowledge=traditional_knowledge,
        traditional_knowledge_answered_by_idx=1 if answered else None,
        traditional_knowledge_answered_at=stamp if answered else None,
        created_by_idx=1,
        created_at=stamp,
        updated_at=stamp,
    )


class _AcceptanceConnection:
    """Stands in for the database in the pure-unit tests: answers the acceptance
    lookup `terms_acceptance_state` makes with `accepted`. The lookup itself is
    tested against Postgres in test_deposit_preconditions.py."""

    def __init__(self, *, accepted: bool) -> None:
        self.accepted = accepted

    async def fetchval(self, query: str, *args: object) -> bool:
        return self.accepted


async def _clear(study: StudyResponse, *, accepted: bool = True) -> EnaDepositClearance:
    """`clear_study_for_ena_deposit` for `study`, with the owner's acceptance of the
    current terms answered by `accepted`."""
    return await clear_study_for_ena_deposit(
        _AcceptanceConnection(accepted=accepted), _TERMS, study
    )

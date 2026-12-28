"""Row bodies for the ENA objects this package submits, the mapping into them, and
the preconditions a study's deposit must meet.

One model per `ena` catalog table, each field named for the ENA column it
populates. A row reaches `EnaSubmissionCatalog` only inside a deposit
(`EnaProjectDeposit`, `EnaSampleDeposit`), which only the mappers here build, and
only from the `EnaDepositClearance` that `clear_study_for_ena_deposit` returns.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

import asyncpg
from pydantic import BaseModel, Field
from qiita_common.auth_constants import (
    STUDY_EXPORT_ID_FLAG,
    STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND,
    TERMS_ACCEPT_COMMAND,
    TRADITIONAL_KNOWLEDGE_ANSWER_FLAG,
)
from qiita_common.models import (
    ANSWERED_TRADITIONAL_KNOWLEDGE,
    BIOSAMPLE_FIELD_TAXON_ID,
    MetadataChecklistRef,
    MissingReasonRef,
    NonBlankText,
    SampleMetadataValue,
    StudyResponse,
    TerminologyTermRef,
    TermsAcceptanceState,
    TraditionalKnowledgeAnswer,
)

from qiita_control_plane.auth.terms_gate import terms_acceptance_state
from qiita_control_plane.repositories._sample_helpers import (
    ChecklistRequirementRow,
    GlobalMetadataRow,
)
from qiita_control_plane.terms import Terms, TermsUnavailable

_PROJECT_NAME_ATTRIBUTE = "project name"
_CHECKLIST_WITHOUT_PROJECT_NAME = "ERC000011"


class EnaMappingError(Exception):
    """A biosample or study could not be mapped into an ENA row body."""


class EnaDepositRefused(EnaMappingError):
    """A study does not meet the preconditions of its deposit to ENA."""


class EnaProjectRow(BaseModel):
    """One `ena.projects` row body."""

    alias: NonBlankText
    title: str | None = None
    description: str | None = None
    project_type: str | None = None


class EnaSampleRow(BaseModel):
    """One `ena.samples` row body.

    `checklist` has to carry content: an empty string disables miint's
    client-side checklist validation instead of failing.
    """

    alias: NonBlankText
    taxon_id: int
    checklist: NonBlankText
    attributes: dict[str, str] = Field(default_factory=dict)
    attribute_units: dict[str, str] = Field(default_factory=dict)


# Held by this module only. The three types below refuse to be built without it,
# so a clearance comes only from `clear_study_for_ena_deposit` and a deposit only
# from a mapper given a clearance.
_ISSUED = object()


def _require_issued(issued: object, kind: type) -> None:
    """Refuse a guarded type built outside this module."""
    if issued is not _ISSUED:
        raise TypeError(
            f"{kind.__name__} is built only by ena_submission.mapping, from a study"
            " that clear_study_for_ena_deposit cleared"
        )


@dataclass(frozen=True, slots=True)
class EnaDepositClearance:
    """A study that met the preconditions of its deposit to ENA when
    `clear_study_for_ena_deposit` checked it."""

    study: StudyResponse
    _issued: object = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        _require_issued(self._issued, type(self))


@dataclass(frozen=True, slots=True)
class EnaProjectDeposit:
    """The `ena.projects` row of a cleared study; what `submit_project` takes."""

    row: EnaProjectRow
    _issued: object = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        _require_issued(self._issued, type(self))


@dataclass(frozen=True, slots=True)
class EnaSampleDeposit:
    """The `ena.samples` row of a biosample of a cleared study; what
    `submit_samples` takes."""

    row: EnaSampleRow
    _issued: object = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        _require_issued(self._issued, type(self))


def _require_clearance(clearance: object) -> EnaDepositClearance:
    """Refuse a mapper's study argument unless it is a clearance, such as a bare
    StudyResponse."""
    if not isinstance(clearance, EnaDepositClearance):
        raise TypeError(
            "expected an EnaDepositClearance from clear_study_for_ena_deposit, got"
            f" {type(clearance).__name__}"
        )
    return clearance


async def clear_study_for_ena_deposit(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    terms: Terms | TermsUnavailable,
    study: StudyResponse,
) -> EnaDepositClearance:
    """Check the preconditions section 15(b) of the terms of use sets on depositing
    `study` to ENA: its owner, whoever asks for the deposit, has accepted the current
    terms version (`terms`), and has answered the traditional-knowledge question.

    The answer is read from `study`; the acceptance from `qiita.terms_acceptance`,
    by the rule the terms gate applies. Raises EnaDepositRefused naming every unmet
    precondition, the acceptance first: until the owner accepts, the terms gate
    refuses the request that records the answer.
    """
    export_id = study.export_entity_id
    refusals: list[str] = []
    acceptance = await terms_acceptance_state(pool_or_conn, terms, study.owner_idx)
    if acceptance is TermsAcceptanceState.TERMS_UNAVAILABLE:
        refusals.append(
            f"study {export_id} cannot be deposited to ENA while the terms of use are"
            " unavailable on this deployment, since its owner's acceptance of them"
            " cannot be checked"
        )
    elif acceptance is TermsAcceptanceState.NOT_ACCEPTED:
        refusals.append(
            f"study {export_id} cannot be deposited to ENA until its owner accepts the"
            f" current terms of use: `{TERMS_ACCEPT_COMMAND}`"
        )
    if study.traditional_knowledge == TraditionalKnowledgeAnswer.UNANSWERED:
        answers = "|".join(a.value for a in ANSWERED_TRADITIONAL_KNOWLEDGE)
        refusals.append(
            f"study {export_id} cannot be deposited to ENA until its owner answers"
            " whether traditional knowledge was used:"
            f" `{STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND} {STUDY_EXPORT_ID_FLAG}"
            f" {export_id} {TRADITIONAL_KNOWLEDGE_ANSWER_FLAG} {answers}`"
        )
    if refusals:
        raise EnaDepositRefused("; ".join(refusals))
    clearance = EnaDepositClearance(study, _ISSUED)
    return clearance


def _render_value(value: SampleMetadataValue, *, field_name: str) -> str:
    """Render one metadata value as the text ENA's attribute map carries."""
    # The reason name is already the INSDC vocabulary ENA reads.
    if isinstance(value, MissingReasonRef):
        return value.name
    if isinstance(value, str):
        return value
    # Fixed-point to prevent exponent notation for Decimal values,
    # as ENA's coordinate fields expect fixed-point notation.
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, date):
        return value.isoformat()
    # No field any seeded checklist requires is boolean or terminology-typed, so
    # reaching here means a newly required field needs a rendering decision.
    raise EnaMappingError(f"no ENA rendering for {field_name!r} of type {type(value).__name__}")


def _taxon_id_of(metadata: dict[str, GlobalMetadataRow]) -> int:
    """Extract the NCBI taxon id ena.samples requires of every biosample.

    The field is bound to the NCBI Taxonomy terminology, so the value arrives
    as a resolved term and its term_id is an id that vocabulary issued. That
    binding is what establishes the id names a real taxon.
    """
    entry = metadata.get(BIOSAMPLE_FIELD_TAXON_ID)
    if entry is None:
        raise EnaMappingError("biosample has no taxon id, which an ENA sample requires")
    if not isinstance(entry.value, TerminologyTermRef):
        raise EnaMappingError(
            f"taxon id is {type(entry.value).__name__}, not a resolved terminology term"
        )
    try:
        taxon_id = int(entry.value.term_id)
    except ValueError as exc:
        raise EnaMappingError(f"taxon id {entry.value.term_id!r} is not an integer") from exc
    return taxon_id


def map_study_to_ena_project_row(
    clearance: EnaDepositClearance, *, project_type: str | None = None
) -> EnaProjectDeposit:
    """Build the `ena.projects` row of the cleared study, aliased by its
    export_entity_id."""
    study = _require_clearance(clearance).study
    row = EnaProjectRow(
        alias=study.export_entity_id,
        title=study.title,
        description=study.description,
        project_type=project_type,
    )
    deposit = EnaProjectDeposit(row, _ISSUED)
    return deposit


def map_biosample_to_ena_sample_row(
    clearance: EnaDepositClearance,
    *,
    export_entity_id: str,
    checklist: MetadataChecklistRef | None,
    requirements: list[ChecklistRequirementRow],
    metadata: dict[str, GlobalMetadataRow],
) -> EnaSampleDeposit:
    """Build the `ena.samples` row of the biosample of the cleared study whose
    export_entity_id is `export_entity_id`, which becomes its alias.

    `requirements` fixes what is sent: every field the checklist requires and
    nothing else, so a value Qiita holds for an unrequired field is not
    submitted and a required field Qiita lacks raises here rather than being
    rejected by the whole envelope at submit. `project name` is the one
    attribute drawn from the study instead of the biosample.
    """
    study = _require_clearance(clearance).study
    if checklist is None:
        raise EnaMappingError(
            f"biosample {export_entity_id} claims no metadata checklist, which an ENA sample requires"  # noqa: E501
        )
    if not requirements:
        raise EnaMappingError(
            f"checklist {checklist.name} has no seeded requirements, so a biosample "
            "under it would be submitted carrying nothing"
        )

    attributes: dict[str, str] = {}
    attribute_units: dict[str, str] = {}
    for requirement in requirements:
        entry = metadata.get(requirement.internal_name)
        if entry is None:
            raise EnaMappingError(
                f"biosample {export_entity_id} has no {requirement.internal_name!r}, "
                f"which checklist {checklist.name} requires"
            )
        attributes[requirement.checklist_field_name] = _render_value(
            entry.value, field_name=requirement.internal_name
        )
        if requirement.unit is not None:
            attribute_units[requirement.checklist_field_name] = requirement.unit

    if checklist.name != _CHECKLIST_WITHOUT_PROJECT_NAME:
        attributes[_PROJECT_NAME_ATTRIBUTE] = study.title

    row = EnaSampleRow(
        alias=export_entity_id,
        taxon_id=_taxon_id_of(metadata),
        checklist=checklist.name,
        attributes=attributes,
        attribute_units=attribute_units,
    )
    deposit = EnaSampleDeposit(row, _ISSUED)
    return deposit

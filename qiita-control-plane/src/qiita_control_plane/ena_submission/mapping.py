"""Row bodies for the ENA objects this package submits, and the mapping into them.

One model per `ena` catalog table, each field named for the ENA column it
populates. The mappers are pure: they read only their arguments. In
`deposit.submit_project` and `deposit.submit_samples`, the study columns come from
`deposit.check_ena_deposit`, and each sample's source comes from the caller.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from pydantic import BaseModel, Field
from qiita_common.models import (
    BIOSAMPLE_FIELD_TAXON_ID,
    MetadataChecklistRef,
    MissingReasonRef,
    NonBlankText,
    SampleMetadataValue,
    TerminologyTermRef,
)

from qiita_control_plane.repositories._sample_helpers import (
    ChecklistRequirementRow,
    GlobalMetadataRow,
)

_PROJECT_NAME_ATTRIBUTE = "project name"
_CHECKLIST_WITHOUT_PROJECT_NAME = "ERC000011"


class EnaMappingError(Exception):
    """A biosample or study could not be mapped into an ENA row body."""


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


@dataclass(frozen=True, slots=True)
class EnaDepositStudy:
    """The study columns the mappers read: its public handle (the project row's
    alias), its title (the project row's title, and the `project name` attribute
    of a sample row whose checklist takes one) and its description."""

    export_entity_id: str
    title: str
    description: str | None


@dataclass(frozen=True, slots=True)
class EnaSampleSource:
    """What the sample mapper reads of one biosample besides its study: its public
    handle, which becomes the row's alias, and the checklist and metadata the row's
    attributes are drawn from."""

    export_entity_id: str
    checklist: MetadataChecklistRef | None
    requirements: list[ChecklistRequirementRow]
    metadata: dict[str, GlobalMetadataRow]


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
    study: EnaDepositStudy, *, project_type: str | None = None
) -> EnaProjectRow:
    """Build the `ena.projects` row of `study`, aliased by its export_entity_id."""
    row = EnaProjectRow(
        alias=study.export_entity_id,
        title=study.title,
        description=study.description,
        project_type=project_type,
    )
    return row


def map_biosample_to_ena_sample_row(
    study: EnaDepositStudy, sample: EnaSampleSource
) -> EnaSampleRow:
    """Build the `ena.samples` row of `sample`, a biosample of `study`, aliased by
    its export_entity_id.

    `requirements` fixes what is sent: every field the checklist requires and
    nothing else, so a value Qiita holds for an unrequired field is not
    submitted and a required field Qiita lacks raises here rather than being
    rejected by the whole envelope at submit. `project name` is the one
    attribute drawn from the study instead of the biosample.
    """
    export_entity_id = sample.export_entity_id
    checklist = sample.checklist
    requirements = sample.requirements
    metadata = sample.metadata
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
    return row

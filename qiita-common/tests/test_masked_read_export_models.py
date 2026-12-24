"""Wire-model tests for the masked-read export a signed-in caller drives
(GET /read-masked/export, POST /read-masked/export/ticket)."""

from __future__ import annotations

import typing

import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError

from qiita_common.models import (
    ExportPrepSampleId,
    MaskedReadExportLeftOut,
    MaskedReadExportRoster,
    MaskedReadExportRosterSample,
    MaskedReadExportTicketRequest,
    SampleResolutionReason,
    SampleResolutionState,
)

# The internal idxs that name study data. A mask's idx names a global config, so
# `mask_idx` is not among them.
_STUDY_DATA_IDX_FIELDS = frozenset(
    {
        "prep_sample_idx",
        "work_ticket_idx",
        "study_idx",
        "biosample_idx",
        "sequenced_pool_idx",
        "sequencing_run_idx",
    }
)


def test_the_ticket_request_takes_a_qm():
    assert MaskedReadExportTicketRequest(export_id="QM12").export_id == "QM12"


@pytest.mark.parametrize("bad", ["QS12", "QB12", "QP12", "QM", "QM-1", "qm12", "12", " QM12"])
def test_the_ticket_request_refuses_anything_but_a_qm(bad):
    with pytest.raises(ValidationError):
        MaskedReadExportTicketRequest(export_id=bad)


def test_the_ticket_request_forbids_extra_fields():
    """The `QM` alone names the pair that a ticket signs: a body that also carries an
    idx is refused, so an idx can never name the pair."""
    with pytest.raises(ValidationError):
        MaskedReadExportTicketRequest(export_id="QM12", prep_sample_idx=3)


def _field_names(model: type[BaseModel], seen: set[type] | None = None) -> set[str]:
    """Every field name of `model` and of the models nested in it."""
    seen = seen if seen is not None else set()
    if model in seen:
        return set()
    seen.add(model)
    names = set(model.model_fields)
    for field in model.model_fields.values():
        stack = [field.annotation]
        while stack:
            annotation = stack.pop()
            if isinstance(annotation, type) and issubclass(annotation, BaseModel):
                names |= _field_names(annotation, seen)
            stack.extend(typing.get_args(annotation))
    return names


def test_the_roster_carries_no_study_data_idx():
    names = _field_names(MaskedReadExportRoster)
    assert {"export_prep_sample_id", "biosample_accession"} <= names  # reaches nested
    assert not names & _STUDY_DATA_IDX_FIELDS


_PREP_SAMPLE_HANDLE = TypeAdapter(ExportPrepSampleId)


def test_a_prep_sample_handle_is_a_ql():
    assert _PREP_SAMPLE_HANDLE.validate_python("QL12") == "QL12"


@pytest.mark.parametrize("bad", ["QM12", "QB12", "QS12", "QL", "QL-1", "ql12", "12", " QL12"])
def test_a_prep_sample_handle_refuses_anything_but_a_ql(bad):
    with pytest.raises(ValidationError):
        _PREP_SAMPLE_HANDLE.validate_python(bad)


@pytest.mark.parametrize("accession", [None, "", "../x", "a/b", "a'b", "SAMN1\n", "SAMN 1"])
def test_a_roster_entry_refuses_an_accession_that_cannot_name_a_file(accession):
    with pytest.raises(ValidationError):
        MaskedReadExportRosterSample(
            export_id="QM1",
            export_processing_id="QP2",
            export_prep_sample_id="QL3",
            biosample_export_entity_id="QB4",
            biosample_accession=accession,
        )


def test_a_roster_entry_names_its_prep_sample_by_its_ql():
    """A biosample can have several prep_samples, so each entry carries the
    prep_sample's own handle beside its biosample's."""
    sample = MaskedReadExportRosterSample(
        export_id="QM1",
        export_processing_id="QP2",
        export_prep_sample_id="QL3",
        biosample_export_entity_id="QB4",
        biosample_accession="SAMN_A",
    )
    left_out = MaskedReadExportLeftOut(
        export_prep_sample_id="QL5",
        biosample_export_entity_id="QB4",
        biosample_accession="SAMN_A",
        state=SampleResolutionState.NOT_PROCESSED,
        reason=SampleResolutionReason.NO_RUN,
    )
    assert (sample.export_prep_sample_id, left_out.export_prep_sample_id) == ("QL3", "QL5")


@pytest.mark.parametrize("model", [MaskedReadExportRosterSample, MaskedReadExportLeftOut])
def test_a_roster_entry_requires_a_ql(model):
    assert model.model_fields["export_prep_sample_id"].is_required()

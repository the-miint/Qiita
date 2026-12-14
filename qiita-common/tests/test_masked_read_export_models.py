"""Wire-model tests for the masked-read export a signed-in caller drives
(GET /read-masked/export, POST /read-masked/export/ticket)."""

from __future__ import annotations

import typing

import pytest
from pydantic import BaseModel, ValidationError

from qiita_common.models import MaskedReadDoGetTicketRequest, MaskedReadExportRoster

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
    assert MaskedReadDoGetTicketRequest(export_id="QM12").export_id == "QM12"


@pytest.mark.parametrize("bad", ["QS12", "QB12", "QP12", "QM", "QM-1", "qm12", "12", " QM12"])
def test_the_ticket_request_refuses_anything_but_a_qm(bad):
    with pytest.raises(ValidationError):
        MaskedReadDoGetTicketRequest(export_id=bad)


def test_the_ticket_request_forbids_extra_fields():
    """The `QM` alone names the pair a ticket signs; an idx in the body is a client
    error, not a second way in."""
    with pytest.raises(ValidationError):
        MaskedReadDoGetTicketRequest(export_id="QM12", prep_sample_idx=3)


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
    assert not _field_names(MaskedReadExportRoster) & _STUDY_DATA_IDX_FIELDS

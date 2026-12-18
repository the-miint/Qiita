"""Prep-sample wire models.

prep_sample is the processing-kind supertype — a sequenced_sample is one
subtype of it — so these shapes are not specific to any single processing
kind.
"""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator

from qiita_common.models._base import PrepSampleCohort
from qiita_common.models.sample_field import (
    SampleGlobalFieldResponse,
    SampleStudyFieldCreateRequest,
    SampleStudyFieldResponse,
)

# The wire spellings of the idx fields the prep-sample field shapes re-declare
# with an entity-qualified alias. Named so a caller writing or reading one of
# those payload keys resolves it here instead of retyping it.
PREP_SAMPLE_STUDY_FIELD_IDX_WIRE = "prep_sample_study_field_idx"
PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE = "prep_sample_global_field_idx"


class PrepSampleStudyFieldCreateRequest(SampleStudyFieldCreateRequest):
    """Body for POST /api/v1/study/{study_idx}/prep-sample-field."""

    global_field_idx: Annotated[int, Field(gt=0)] | None = Field(
        default=None, alias=PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE
    )


class PrepSampleStudyFieldResponse(SampleStudyFieldResponse):
    """Returned by POST /api/v1/study/{study_idx}/prep-sample-field (201 body is
    the created resource), carrying every qiita.prep_sample_study_field column.
    """

    study_field_idx: Annotated[int, Field(gt=0)] = Field(alias=PREP_SAMPLE_STUDY_FIELD_IDX_WIRE)
    global_field_idx: Annotated[int, Field(gt=0)] | None = Field(
        alias=PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE
    )


class PrepSampleGlobalFieldResponse(SampleGlobalFieldResponse):
    """One row of GET /api/v1/prep-sample-global-field, carrying every
    qiita.prep_sample_global_field column.
    """

    global_field_idx: Annotated[int, Field(gt=0)] = Field(alias=PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE)


class PrepSampleBulkLinkRequest(BaseModel):
    """Body for POST /api/v1/study/{study_idx}/prep-sample/bulk-link: the existing
    prep_samples to link into the study, named either as a list or as a pool.

    Exactly one of the two. `prep_sample_idx` names each prep_sample, and the
    request is refused whole when any of them cannot be linked. `sequenced_pool_idx`
    selects the pool's non-retired prep_samples whose biosample is linked to the
    study, so a pool that holds several studies' prep_samples links only this
    study's.
    """

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: PrepSampleCohort | None = None
    sequenced_pool_idx: Annotated[int, Field(gt=0)] | None = None

    @model_validator(mode="after")
    def _exactly_one_selector(self) -> PrepSampleBulkLinkRequest:
        if (self.prep_sample_idx is None) == (self.sequenced_pool_idx is None):
            raise ValueError("give exactly one of prep_sample_idx and sequenced_pool_idx")
        if self.prep_sample_idx is not None and len(set(self.prep_sample_idx)) != len(
            self.prep_sample_idx
        ):
            raise ValueError("prep_sample_idx must not repeat a value")
        return self


class PrepSampleBulkLinkResponse(BaseModel):
    """The prep_samples of a bulk link, by outcome, each list ascending: `linked`
    were linked by this request, `already_linked` were linked before it. Under
    `sequenced_pool_idx`, `not_in_study` lists the pool's non-retired prep_samples,
    of those the caller may link, left out because their biosample is not linked to
    the study, and `not_shareable` counts the pool's non-retired prep_samples the
    caller may not link, which are left out unnamed. For a request that names its
    prep_samples, `not_in_study` is empty and `not_shareable` is 0; a prep_sample
    it may not link is refused by name."""

    model_config = ConfigDict(extra="forbid")

    linked: list[int]
    already_linked: list[int]
    not_in_study: list[int]
    not_shareable: Annotated[int, Field(ge=0)]

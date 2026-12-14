"""A feature table request: a method's stored values over a cohort, and the processed
samples that become its columns."""

from typing import Annotated, Literal, Self

from pydantic import (
    AllowInfNan,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    model_validator,
)

from qiita_common.models._base import (
    EXPORT_ENTITY_ID,
    MAX_COHORT_PREP_SAMPLE_IDX,
    NonBlankText,
    check_no_repeats,
)
from qiita_common.models.biosample import (
    BiosampleIdentifierKey,
    check_lookup_value_pattern,
)
from qiita_common.models.reference import ReferenceHandle
from qiita_common.models.study import StudyLookupKey

# What a table's values are: a method stores one or more of these per (sample, feature),
# and a request names which one when its method stores more than one.
FeatureTableValueKind = Literal["count", "taxonomic_abundance", "sequence_abundance"]

# A method parameter's value in a request. Strict, because a parameter matches a run's
# stored setting as JSON compares them: "150" is not 150, and true is not 1. Finite,
# because Postgres JSON has no NaN or Infinity to compare against. A parameter naming a
# reference takes its reference_idx, as the run stores it.
FeatureTableParameter = (
    StrictBool | StrictInt | Annotated[StrictFloat, AllowInfNan(False)] | StrictStr
)
# A setting the runs share, as an answer names it: a reference by its public handle.
FeatureTableSetting = FeatureTableParameter | ReferenceHandle


class FeatureTableStudy(BaseModel):
    """A study, named by one value of the identifier kind that `key` names, as a study
    lookup takes it."""

    model_config = ConfigDict(extra="forbid")

    key: StudyLookupKey = EXPORT_ENTITY_ID
    value: NonBlankText


class FeatureTableBiosamples(BaseModel):
    """Biosamples, named by values of the identifier kind that `key` names, as a biosample
    lookup takes them. No value may repeat."""

    model_config = ConfigDict(extra="forbid")

    key: BiosampleIdentifierKey = EXPORT_ENTITY_ID
    values: list[NonBlankText] = Field(min_length=1, max_length=MAX_COHORT_PREP_SAMPLE_IDX)

    @model_validator(mode="after")
    def _check_values(self) -> Self:
        check_lookup_value_pattern(self.key, self.values)
        check_no_repeats(self.values, field="values")
        return self


class FeatureTableRequest(BaseModel):
    """A method's stored values over a cohort: a study's prep_samples, or the
    prep_samples of named biosamples.

    The server draws on the method's active runs that processed the cohort, narrowed to
    those whose settings match `parameters`, and refuses runs that would not compare.
    """

    model_config = ConfigDict(extra="forbid")

    method: NonBlankText
    parameters: dict[str, FeatureTableParameter] = Field(default_factory=dict)
    # Which of the method's stored values the table carries; may be omitted when the
    # method stores only one.
    value: FeatureTableValueKind | None = None
    study: FeatureTableStudy | None = None
    biosample: FeatureTableBiosamples | None = None
    # The reference to classify the table's features against, when the caller wants
    # each feature's taxonomic lineage with the table.
    taxonomy: ReferenceHandle | None = None

    @model_validator(mode="after")
    def _one_cohort(self) -> Self:
        if (self.study is None) == (self.biosample is None):
            raise ValueError("name the cohort by exactly one of study or biosample")
        return self


class FeatureTableSample(BaseModel):
    """One column of the table: a processed sample (one run's view of one
    prep_sample)."""

    model_config = ConfigDict(extra="forbid")

    # The processed sample's QM: the column's name in the values.
    export_id: str
    # The biosample's public name as the study's sample listing shows it
    # (accession, else QB): the key for joining the column to its metadata.
    biosample: str


class FeatureTableSamples(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # The runs' method (`qiita.processing.workflow`) and what its values are.
    method: str
    value_kind: FeatureTableValueKind
    # The settings the runs share, one per setting the method merges on, whether or not
    # the request named it; None where the runs store none. A reference is keyed by the
    # answer's name for it (`sylph_reference`), not the request's (`sylph_reference_idx`),
    # and valued by its handle.
    parameters: dict[str, FeatureTableSetting | None]
    # The reference that classified the features, when the request named one.
    taxonomy: ReferenceHandle | None = None
    samples: list[FeatureTableSample]

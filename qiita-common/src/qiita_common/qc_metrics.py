"""The `data_type` check's metrics model (the wire shape of `qc_checks.json` and of the
`data_type_metric` object GET /qc-check returns), the marker classes and each
prep_protocol's threshold kind."""

from enum import StrEnum
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator


class MarkerClass(StrEnum):
    """An rRNA marker class; each names a `<class>_n` column of
    `prep_sample_data_type_metric`."""

    MARKER_16S = "marker_16s"
    MARKER_18S = "marker_18s"
    MARKER_23S_28S = "marker_23s_28s"
    MARKER_5S_5_8S = "marker_5s_5_8s"


class DataTypeThresholdKind(StrEnum):
    """How a prep_protocol's `data_type` check is graded."""

    AMPLICON = "amplicon"
    METAGENOMIC = "metagenomic"
    TRANSCRIPTOMIC = "transcriptomic"


DATA_TYPE_THRESHOLD_KINDS = {
    "short_read_amplicon": DataTypeThresholdKind.AMPLICON,
    "long_read_amplicon": DataTypeThresholdKind.AMPLICON,
    "short_read_metagenomics": DataTypeThresholdKind.METAGENOMIC,
    "long_read_metagenomics": DataTypeThresholdKind.METAGENOMIC,
    "short_read_transcriptomics": DataTypeThresholdKind.TRANSCRIPTOMIC,
}

# Twins of the CHECKs on `prep_sample_data_type_metric.rfam_release` and `.model_sha256`.
RFAM_RELEASE_PATTERN = r"^[0-9]+\.[0-9]+$"
MODEL_SHA256_PATTERN = r"^[0-9a-f]{64}$"

_Count = Annotated[int, Field(ge=0, strict=True)]
_PositiveInt = Annotated[int, Field(gt=0, strict=True)]


class MarkerCounts(BaseModel):
    model_config = ConfigDict(extra="forbid")

    marker_16s: _Count
    marker_18s: _Count
    marker_23s_28s: _Count
    marker_5s_5_8s: _Count
    unclassified: _Count


class DataTypeMetrics(BaseModel):
    """A `data_type` check's metrics: how many sampled reads fell in each marker class or
    none, and the Rfam release and model checksum they were classified with. Counts rather
    than shares, because the verdict is computed on the counts; a reader divides by
    `n_sampled`."""

    model_config = ConfigDict(extra="forbid")

    n_sampled: _PositiveInt
    counts: MarkerCounts
    rfam_release: Annotated[str, Field(strict=True, pattern=RFAM_RELEASE_PATTERN)]
    model_sha256: Annotated[str, Field(strict=True, pattern=MODEL_SHA256_PATTERN)]

    @model_validator(mode="after")
    def _counts_sum_to_n_sampled(self) -> Self:
        total = sum(self.counts.model_dump().values())
        if total != self.n_sampled:
            raise ValueError(f"counts sum to {total}, expected n_sampled {self.n_sampled}")
        return self

"""The `data_type` check's metrics model (the wire shape of `qc_checks.json` and of the
`data_type_metric` object GET /qc-check returns), the marker classes and each
prep_protocol's threshold kind."""

import math
from enum import StrEnum
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator


class MarkerClass(StrEnum):
    """An rRNA marker class; mirrors the `dominant_class` CHECK on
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

_Fraction = Annotated[float, Field(ge=0, le=1, strict=True, allow_inf_nan=False)]
_PositiveInt = Annotated[int, Field(gt=0, strict=True)]
_FRACTION_SUM_TOLERANCE = 1e-6


class MarkerFractions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    marker_16s: _Fraction
    marker_18s: _Fraction
    marker_23s_28s: _Fraction
    marker_5s_5_8s: _Fraction
    unclassified: _Fraction


class DataTypeMetrics(BaseModel):
    """A `data_type` check's metrics: the share of sampled reads per marker class, and the
    Rfam release and model checksum they were classified with."""

    model_config = ConfigDict(extra="forbid")

    n_sampled: _PositiveInt
    fractions: MarkerFractions
    dominant_class: MarkerClass | None
    rfam_release: Annotated[str, Field(strict=True, pattern=RFAM_RELEASE_PATTERN)]
    model_sha256: Annotated[str, Field(strict=True, pattern=MODEL_SHA256_PATTERN)]

    @model_validator(mode="after")
    def _fractions_are_consistent(self) -> Self:
        total = sum(self.fractions.model_dump().values())
        if not math.isclose(total, 1.0, abs_tol=_FRACTION_SUM_TOLERANCE):
            raise ValueError(f"fractions sum to {total}, expected 1")
        marker = {c: getattr(self.fractions, c) for c in MarkerClass}
        top = max(marker.values())
        if self.dominant_class is None:
            if top > 0:
                raise ValueError("dominant_class is null but a marker fraction is above 0")
        elif marker[self.dominant_class] != top or top == 0:
            raise ValueError(f"dominant_class {self.dominant_class} is not the largest fraction")
        return self

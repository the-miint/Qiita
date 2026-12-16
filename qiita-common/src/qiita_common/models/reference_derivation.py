"""A reference derived from another: a host reference minus the source's active host
contig flags, or a reference holding only some of the source's genomes.

Mirrors `qiita.reference_derivation` and its snapshots
(`qiita.reference_derivation_to_host_contig_flag`, `qiita.reference_derivation_to_genome`).
"""

from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from qiita_common.auth_constants import MAX_VERSION_LENGTH
from qiita_common.models._base import NonBlankName, NonBlankText, check_no_repeats
from qiita_common.models.host_contig_flag import HostContigFlag
from qiita_common.models.reference import GenomeSource

# The values the CHECK on qiita.reference_derivation.method admits.
DerivationMethod = Literal["host_contig_exclusion", "genome_subset"]

HOST_CONTIG_EXCLUSION: DerivationMethod = "host_contig_exclusion"
GENOME_SUBSET: DerivationMethod = "genome_subset"

# The most genomes one genome-subset derivation names. Not measured: above the 95,255
# representatives of web-of-life 3-rc4's 95% ANI set, the list this was written for.
# The route's nginx body limit (`deploy/nginx/qiita.conf`) is sized from it; a change
# here may need that limit changed.
MAX_DERIVATION_GENOMES = 500_000


class ReferenceDeriveRequest(BaseModel):
    """The derived reference's identity. Everything else (`is_host`, `kind`, which
    contigs it leaves out) follows from the source and its active flags."""

    model_config = ConfigDict(extra="forbid")

    name: NonBlankName
    version: Annotated[NonBlankText, Field(max_length=MAX_VERSION_LENGTH)]


class ReferenceGenomeSubsetDeriveRequest(BaseModel):
    """The derived reference's identity and the genomes it keeps, each named by its
    `(source, source_id)` as `qiita.genome` holds it. Everything else (`is_host`,
    `kind`, which features it holds) follows from the source."""

    model_config = ConfigDict(extra="forbid")

    name: NonBlankName
    version: Annotated[NonBlankText, Field(max_length=MAX_VERSION_LENGTH)]
    genome_source: GenomeSource
    genome_source_ids: list[NonBlankText] = Field(min_length=1, max_length=MAX_DERIVATION_GENOMES)

    @model_validator(mode="after")
    def _check_ids(self) -> Self:
        check_no_repeats(self.genome_source_ids, field="genome_source_ids")
        return self


class ReferenceDerivation(BaseModel):
    """Where a derived reference came from and what its snapshot holds, taken when it
    was derived, not from the source's current state: the flags a host derivation
    excluded, or how many genomes a genome-subset derivation kept. When it was derived
    is the derived reference's own `created_at`."""

    reference_idx: int
    source_reference_idx: int
    method: DerivationMethod
    # A host derivation's excluded flags; empty for a genome subset.
    excluded: list[HostContigFlag]
    # A genome-subset derivation's genome count; None for a host derivation.
    kept_genome_count: int | None = None

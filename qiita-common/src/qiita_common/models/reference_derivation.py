"""A host reference derived from another, minus the source's active host contig flags.

Mirrors `qiita.reference_derivation` and its flag snapshot
(`qiita.reference_derivation_to_host_contig_flag`).
"""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from qiita_common.auth_constants import MAX_VERSION_LENGTH
from qiita_common.models._base import NonBlankName, NonBlankText
from qiita_common.models.host_contig_flag import HostContigFlag

DerivationMethod = Literal["host_contig_exclusion"]

# The only method today; the CHECK on qiita.reference_derivation.method names it.
HOST_CONTIG_EXCLUSION: DerivationMethod = "host_contig_exclusion"


class ReferenceDeriveRequest(BaseModel):
    """The derived reference's identity. Everything else (`is_host`, `kind`, which
    contigs it leaves out) follows from the source and its active flags."""

    model_config = ConfigDict(extra="forbid")

    name: NonBlankName
    version: Annotated[NonBlankText, Field(max_length=MAX_VERSION_LENGTH)]


class ReferenceDerivation(BaseModel):
    """Where a derived reference came from, and the flags it excluded (the snapshot
    taken when it was derived, not the source's current flags). When it was derived
    is the derived reference's own `created_at`."""

    reference_idx: int
    source_reference_idx: int
    method: DerivationMethod
    excluded: list[HostContigFlag]

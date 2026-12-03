"""Host contig flags: contigs of a host reference curated as not-host.

Mirrors `qiita.host_contig_flag`. A flag is scoped to one host reference; see the
migration that creates the table for why it is not a `qiita.reference_exclusion`.
`models.reference_derivation` holds the derivation that builds a host reference
without them.
"""

from typing import Annotated

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models._base import NonBlankText, check_no_repeats

# A request flags a curated handful of contigs, not a reference's worth; the cap
# bounds the request, and with it the all-or-nothing transaction behind it.
MAX_HOST_CONTIG_FLAG_TARGETS = 10_000

# A FASTA header's first token, as `reference_membership.accession` stores it.
# Whitespace ends the token, so an accession containing any can match no member.
# The column is unbounded TEXT; the length cap only bounds the request.
ContigAccession = Annotated[NonBlankText, Field(max_length=1000, pattern=r"^\S+$")]


class HostContigTargets(BaseModel):
    """Contigs of one host reference (the reference is the path's), named by exactly
    one of `accessions` (the reference's own FASTA-header ids) or `feature_idxs`. The
    second exists because byte-identical contigs collapse to one member under the
    lexicographically smallest header, so a contig's own header can be absent from
    the reference. All-or-nothing: one unresolved target changes nothing."""

    model_config = ConfigDict(extra="forbid")

    accessions: (
        Annotated[
            list[ContigAccession], Field(min_length=1, max_length=MAX_HOST_CONTIG_FLAG_TARGETS)
        ]
        | None
    ) = None
    feature_idxs: (
        Annotated[
            list[Annotated[int, Field(gt=0)]],
            Field(min_length=1, max_length=MAX_HOST_CONTIG_FLAG_TARGETS),
        ]
        | None
    ) = None

    @model_validator(mode="after")
    def _exactly_one_target_kind(self):
        if (self.accessions is None) == (self.feature_idxs is None):
            raise ValueError("exactly one of accessions / feature_idxs must be given")
        if self.accessions is not None:
            check_no_repeats(self.accessions, field="accessions")
        else:
            check_no_repeats([str(i) for i in self.feature_idxs], field="feature_idxs")
        return self


class HostContigFlagCreateRequest(HostContigTargets):
    """Flag the targets as not-host, with why."""

    reason: Annotated[NonBlankText, Field(max_length=MAX_REASON_LENGTH)]


class HostContigFlag(BaseModel):
    """One `qiita.host_contig_flag` row, with the member's accession joined in."""

    host_contig_flag_idx: int
    reference_idx: int
    feature_idx: int
    accession: str | None = None
    reason: str
    flagged_by_idx: int
    flagged_at: AwareDatetime
    unflagged_at: AwareDatetime | None = None
    unflagged_by_idx: int | None = None


class HostContigFlagMutationResponse(BaseModel):
    """Result of a flag or an unflag (both POST). `changed` lists the flags the call
    created or unflagged; `unchanged_feature_idxs` names targets that were already in
    the requested state (an already-active flag, or nothing active to unflag)."""

    reference_idx: int
    changed: list[HostContigFlag]
    unchanged_feature_idxs: list[int]

"""Host contig flags: contigs of a host reference curated as not-host.

Mirrors `qiita.host_contig_flag`. A flag is scoped to one host reference; see the
migration that creates the table for why it is not a `qiita.reference_exclusion`.
`models.reference_derivation` holds the derivation that builds a host reference
without them.
"""

from typing import Annotated, ClassVar
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models._base import NonBlankText, check_no_repeats

# A request flags a curated handful of contigs, not a reference's worth; the cap
# bounds the request, and with it the all-or-nothing transaction behind it.
MAX_HOST_CONTIG_FLAG_TARGETS = 10_000

# Bounds the mask intervals one request may carry, summed over its contigs, and with
# them the all-or-nothing transaction behind it.
MAX_HOST_CONTIG_MASK_INTERVALS = 10_000

# A FASTA header's first token, as `reference_membership.accession` stores it.
# Whitespace ends the token, so an accession containing any can match no member.
# `accession` is unbounded TEXT, so there the length cap only bounds the request;
# `host_contig_flag.contig_name` holds the same bound in a CHECK.
ContigAccession = Annotated[NonBlankText, Field(max_length=1000, pattern=r"^\S+$")]


class HostContigTargets(BaseModel):
    """Contigs of one host reference (the reference is the path's), named by exactly
    one of `accessions` (the reference's own FASTA-header ids) or `feature_idxs`. The
    second exists because byte-identical contigs collapse to one member under the
    lexicographically smallest header, so a contig's own header can be absent from
    the reference. All-or-nothing: one unresolved target changes nothing."""

    model_config = ConfigDict(extra="forbid")

    # The target kinds a body names exactly one of; a subclass that adds a kind
    # extends this rather than the validator.
    _TARGET_KINDS: ClassVar[tuple[str, ...]] = ("accessions", "feature_idxs")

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
        given = [kind for kind in self._TARGET_KINDS if getattr(self, kind) is not None]
        if len(given) != 1:
            raise ValueError(f"exactly one of {' / '.join(self._TARGET_KINDS)} must be given")
        self._check_targets(given[0])
        return self

    def _check_targets(self, kind: str) -> None:
        """Refuse repeats among the targets of `kind`."""
        check_no_repeats([str(t) for t in getattr(self, kind)], field=kind)


class MaskInterval(BaseModel):
    """A region of a contig, 0-based and half-open, as in BED: `start_bp` is the
    first base masked and `stop_bp` the first base after the region."""

    model_config = ConfigDict(extra="forbid")

    start_bp: Annotated[int, Field(ge=0)]
    stop_bp: Annotated[int, Field(gt=0)]

    @model_validator(mode="after")
    def _not_empty(self):
        if self.stop_bp <= self.start_bp:
            raise ValueError(
                f"interval [{self.start_bp}, {self.stop_bp}) is empty: stop_bp must exceed start_bp"
            )
        return self


class HostContigSequence(BaseModel):
    """A contig named by its own sequence, as the client hashed it from a FASTA: the
    way to flag a member of a reference loaded before its members carried accessions.

    `sequence_hash` is the canonical, strand-folded hash the member's feature was
    minted under (`qiita_common.chunking.canonical_sequence_hash_expr`), and resolves
    the member. `oriented_sequence_hash` is the md5 of the upper-cased sequence as the
    FASTA holds it, as a UUID (`qiita_common.chunking.oriented_sequence_hash_expr`),
    and `sequence_length_bp` its length: together they fix the strand `mask_intervals`
    are counted on (`qiita_compute_orchestrator.jobs.reference_mask` places them).
    `mask_intervals` masks those regions and keeps the contig; without them the contig
    is left out. They are sorted here, and must not overlap, pass the end of the
    contig, or cover all of it (leave it out instead)."""

    model_config = ConfigDict(extra="forbid")

    contig_name: ContigAccession
    sequence_hash: UUID
    oriented_sequence_hash: UUID
    sequence_length_bp: Annotated[int, Field(gt=0)]
    mask_intervals: (
        Annotated[
            list[MaskInterval], Field(min_length=1, max_length=MAX_HOST_CONTIG_MASK_INTERVALS)
        ]
        | None
    ) = None

    @model_validator(mode="after")
    def _intervals_fit_the_contig(self):
        if self.mask_intervals is None:
            return self
        intervals = sorted(self.mask_intervals, key=lambda i: i.start_bp)
        where = f"contig {self.contig_name!r}"
        for before, after in zip(intervals, intervals[1:]):
            if after.start_bp < before.stop_bp:
                raise ValueError(
                    f"{where}: intervals [{before.start_bp}, {before.stop_bp}) and"
                    f" [{after.start_bp}, {after.stop_bp}) overlap"
                )
        if intervals[-1].stop_bp > self.sequence_length_bp:
            raise ValueError(
                f"{where}: interval stop {intervals[-1].stop_bp} passes its end"
                f" ({self.sequence_length_bp} bp)"
            )
        if sum(i.stop_bp - i.start_bp for i in intervals) == self.sequence_length_bp:
            raise ValueError(
                f"{where}: the intervals cover the whole contig; flag it without intervals"
                " to leave it out"
            )
        self.mask_intervals = intervals
        return self


class HostContigFlagCreateRequest(HostContigTargets):
    """Flag the targets as not-host, with why. A third target kind, `sequences`,
    names contigs by their sequence and alone can mask regions rather than leave
    contigs out (`HostContigSequence`)."""

    _TARGET_KINDS: ClassVar[tuple[str, ...]] = (*HostContigTargets._TARGET_KINDS, "sequences")

    sequences: (
        Annotated[
            list[HostContigSequence], Field(min_length=1, max_length=MAX_HOST_CONTIG_FLAG_TARGETS)
        ]
        | None
    ) = None
    reason: Annotated[NonBlankText, Field(max_length=MAX_REASON_LENGTH)]

    def _check_targets(self, kind: str) -> None:
        if kind != "sequences":
            super()._check_targets(kind)
            return
        check_no_repeats([s.contig_name for s in self.sequences], field="sequence contig_names")
        check_no_repeats([str(s.sequence_hash) for s in self.sequences], field="sequence hashes")
        total = sum(len(s.mask_intervals or ()) for s in self.sequences)
        if total > MAX_HOST_CONTIG_MASK_INTERVALS:
            raise ValueError(
                f"{total} mask intervals in one request; at most"
                f" {MAX_HOST_CONTIG_MASK_INTERVALS} (split it)"
            )


class HostContigFlag(BaseModel):
    """One `qiita.host_contig_flag` row, with the member's accession joined in and its
    mask intervals (`qiita.host_contig_flag_mask_interval`) in order; None when the
    flag leaves its contig out."""

    host_contig_flag_idx: int
    reference_idx: int
    feature_idx: int
    accession: str | None = None
    contig_name: str | None = None
    oriented_sequence_hash: UUID | None = None
    sequence_length_bp: int | None = None
    mask_intervals: list[MaskInterval] | None = None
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

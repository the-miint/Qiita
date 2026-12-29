"""Cross-route helpers shared by sibling route modules.

Centralizing them keeps response wording consistent across parallel
endpoints — same input shape, same on-the-wire output.
"""

import base64
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, NoReturn, get_args

import asyncpg
from fastapi import HTTPException
from qiita_common.auth_constants import SystemRole
from qiita_common.models import (
    EXPORT_ENTITY_ID,
    GLOBAL_FIELD_IDX_ATTR,
    IDX_KEY,
    NOT_SETTABLE_ON_LINKED_FIELD,
    STUDY_FIELD_IDX_ATTR,
    AlignmentDefinitionStatus,
    AllOrNothingFailure,
    DecisionProvenance,
    DefinitionGroupRefusal,
    DefinitionKind,
    DeprecatedUpstream,
    DeprecationRefusal,
    DoGetTicketResponse,
    GlobalFieldTermsRefusal,
    IdxsListResponse,
    LookupReturnKey,
    MaskDefinitionStatus,
    MetadataEntry,
    MetadataFieldWriteResult,
    MissingReasonRef,
    NaturalKeyLookupResponse,
    ReferenceStatus,
    RequestItemProblem,
    SampleGlobalFieldResponse,
    SampleMetadataWriteResponse,
    SampleResolution,
    SampleStudyFieldCreateRequest,
    SampleStudyFieldPatchRequest,
    SampleStudyFieldResponse,
    StudyListItem,
    StudyListPublicItem,
    StudyListResponse,
    StudyRecordView,
    TerminologyTermRef,
    TerminologyTermResponse,
    Tier,
    admitted_deprecated_upstream_kinds,
    deprecated_read_refusal,
    deprecated_upstream_read_refusal,
    field_wire_name,
    unique_in_study_rejection_reason,
)
from qiita_common.models.reference import SERVABLE_REFERENCE_STATUSES
from qiita_common.placement_constants import PLACEMENT_PROCESSING_WORKFLOW

from ..auth.guards import (
    COHORT_MIN_TIER,
    PrepSampleReadAccess,
    caller_metadata_tiers,
    filter_prep_samples_caller_can_read,
    require_caller_has_admin_on_all_studies,
    resource_not_found_detail,
    resource_retired_detail,
    tier_at_least,
)
from ..auth.principal import HumanUser, Principal
from ..auth.tickets import DEFAULT_TTL_SECONDS, sign_read_masked
from ..decision_set import DecisionSetUnknown, load_decision_set
from ..definition_similarity import (
    EquivalenceRefused,
    Groups,
    deprecated_upstreams,
    load_groups,
)
from ..deps import TxConnFactory
from ..error_responses import error_response, error_responses, raises
from ..repositories._sample_helpers import (
    ConflictingValueDifferentStudyError,
    ConflictingValueSameStudyError,
    DuplicateGlobalFieldTargetError,
    DuplicateValueDifferentStudyError,
    DuplicateValueSameStudyError,
    EntityMetadataSpec,
    GlobalFieldTermsRefused,
    MetadataChecklistUnknownError,
    MetadataFieldTierError,
    MetadataParseError,
    MetadataRow,
    MetadataUnknownFieldsError,
    MetadataValueTierError,
    MissingValueOnUniqueFieldError,
    OwnerSampleIdMetadataWriteError,
    SampleEntityKind,
    SlotOccupiedByMissingReasonError,
    SlotOccupiedByTypedValueError,
    SlotOccupiedError,
    StudyFieldAlreadyExistsError,
    StudyFieldConflictError,
    StudyFieldNotUniqueInStudyError,
    StudyUniqueValueConflictError,
    TerminologyGlobalFieldNotFoundError,
    TransientWriteRaceError,
    UniqueInStudyViolation,
    ValueRewriteOnUniqueFieldError,
    classify_unique_in_study_violation,
    create_study_field_and_read_back,
    fetch_entity_is_linked_to_study,
    fetch_global_field_terms,
    fetch_global_metadata,
    fetch_local_metadata,
    fetch_metadata_checklist_idx_by_name,
    fetch_owner_sample_id_study_field_idxs,
    fetch_study_field,
    fetch_study_field_has_exceptions,
    fetch_study_field_tier,
    resolve_unique_field_values,
    update_study_field,
    widen_study_field_to_text,
    write_sample_metadata,
)
from ..repositories.alignment_definition import (
    AlignmentHasLiveWork,
    fetch_alignment_definition_by_idx,
)
from ..repositories.block import list_incomplete_alignment_samples
from ..repositories.exported_entity import (
    EntityKind,
    fetch_export_entity_ids_by_idx,
    require_export_entity_id,
)
from ..repositories.exported_processing import mint_exported_mask_processing
from ..repositories.mask_definition import (
    MaskDefinitionDeprecated,
    MaskDefinitionNotFound,
    MaskHasLiveWork,
)
from ..repositories.processing import fetch_processing_by_idx
from ..repositories.study import hold_studies
from ..repositories.study_access import CallerMetadataTiers
from ..runner._reference import _resolve_reference_index_path

REFERENCE_NOT_FOUND_DETAIL = "Reference not found"

# Bounds every lock wait in a PATCH that locks the metadata table -- declaring
# a field unique, or widening one. Both operations refuse to run at all with no
# bound in force, so this is also what keeps the API path out of that refusal.
METADATA_LOCK_TIMEOUT_MS = 3_000

# Study-field edit keys whose handling can lock the metadata table against
# concurrent writers -- tightening unique_in_study, and widening a field --
# and which therefore need the bound above in force before the edit takes its
# first lock. Neither waits on how much data the field carries: a widen of a
# field holding no values takes the table lock just the same. Membership is
# judged on the key the body names rather than on what it asks for, the bound
# having to be set before the row is read and so ahead of knowing which way
# the key goes. A locking key left out of this set reaches its table lock with
# no bound in force and is refused there.
_METADATA_LOCKING_PATCH_FIELDS = frozenset({"unique_in_study", "data_type"})

# The `widen` DETAIL values qiita.widen_study_field_to_text tags its raises
# with. Two name a shape that can never be widened; the third names an idx that
# is on no row, which is a broken precondition rather than an answer. Also
# spelled in the migration that raises them, which cannot import these; the
# widen tests assert the raised DETAIL against these names, so a rename on
# either side fails there rather than degrading to the unclassified arm.
_WIDEN_REFUSAL_UNWIDENABLE_TYPE = "unwidenable_type"
_WIDEN_REFUSAL_GLOBALLY_LINKED = "globally_linked"
_WIDEN_REFUSAL_NOT_FOUND = "not_found"


def require_servable_reference(status: str | None) -> None:
    """404 for a reference that does not exist (`status` None), 409 for one whose data
    is not servable over Flight (`SERVABLE_REFERENCE_STATUSES`)."""
    if status is None:
        raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
    if status not in SERVABLE_REFERENCE_STATUSES:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Reference status is {status!r}, must be one of "
                f"{[s.value for s in SERVABLE_REFERENCE_STATUSES]}"
            ),
        )


async def require_reference_exists(pool: asyncpg.Pool, reference_idx: int) -> None:
    """404 unless the reference exists. Every reference-scoped route needs this so a
    typo'd idx is distinguishable from a genuinely empty answer — or, on a route that
    resolves the reference's contents, from contents that are genuinely absent."""
    exists = await pool.fetchval(
        "SELECT 1 FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    if exists is None:
        raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)


# Below the pool's `command_timeout` (`db.get_pool`), so that a write waiting on a
# reference that a delete holds gives up with a 409 to retry, not with the pool's
# timeout, which would be a 500.
REFERENCE_SHARE_LOCK_TIMEOUT = "5s"


async def share_reference_row(
    conn: asyncpg.Connection, reference_idx: int, columns: str
) -> asyncpg.Record | None:
    """Read `columns` of the reference row FOR SHARE, in the caller's transaction, or
    None when there is no such row. FOR SHARE conflicts with the FOR UPDATE that a
    reference delete holds from its gate to its teardown (`delete_reference`): a delete
    cannot run between this read and the caller's write, and one already running makes
    this wait and then find no row. A wait past `REFERENCE_SHARE_LOCK_TIMEOUT` is a
    409."""
    await conn.execute(f"SET LOCAL lock_timeout = '{REFERENCE_SHARE_LOCK_TIMEOUT}'")
    try:
        row = await conn.fetchrow(
            f"SELECT {columns} FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
            reference_idx,
        )
    except asyncpg.LockNotAvailableError as exc:
        raise HTTPException(
            status_code=409,
            detail=(
                f"reference {reference_idx} is held by another operation, such as a"
                " delete in progress; retry once it ends"
            ),
        ) from exc
    await conn.execute("SET LOCAL lock_timeout TO DEFAULT")
    return row


async def lock_active_host_reference(
    conn: asyncpg.Connection, reference_idx: int, *, action: str
) -> None:
    """Refuse unless `reference_idx` is an active host reference: 404 unknown, 422 not
    a host reference, 409 not active (the detail ends "only an active host reference
    can {action}") or held past the lock timeout. Must run in the caller's
    transaction; `share_reference_row` says what the lock holds out."""
    ref = await share_reference_row(conn, reference_idx, "is_host, status")
    if ref is None:
        raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
    if not ref["is_host"]:
        raise HTTPException(
            status_code=422, detail=f"reference {reference_idx} is not a host reference"
        )
    if ref["status"] != ReferenceStatus.ACTIVE:
        raise HTTPException(
            status_code=409,
            detail=(
                f"reference {reference_idx} is {ref['status']!r};"
                f" only an active host reference can {action}"
            ),
        )


async def require_filterable_host_reference(
    conn: asyncpg.Connection, reference_idx: int, index_type: str
) -> None:
    """Refuse a build that could not filter as a host: the reference must be a host
    reference (`422`, as for an unknown one), active, with that stage's whole-reference
    index built (`409`). The last two are the submit-time check,
    `_resolve_reference_index_path`, which the block planner also applies. Submit does
    not look at `is_host`, so this is what keeps a non-host reference out of a host
    filter. Must run in the caller's transaction; `share_reference_row` says what the
    lock holds out until the caller's write."""
    ref = await share_reference_row(conn, reference_idx, "is_host")
    if ref is None:
        raise HTTPException(
            status_code=422, detail=resource_not_found_detail("reference", reference_idx)
        )
    if not ref["is_host"]:
        raise HTTPException(
            status_code=422, detail=f"reference {reference_idx} is not a host reference"
        )
    try:
        await _resolve_reference_index_path(conn, reference_idx, index_type)
    except ValueError as exc:
        # A non-active reference, or one with no such index built.
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# The one wording for "no such alignment", shared by every route that keys on an
# alignment_idx. Two spellings of one condition is a difference a client can
# accidentally depend on.
ALIGNMENT_NOT_FOUND_DETAIL = "alignment not found"


# Hard cap on a genome map, where exceeding the cap is a refusal rather than a
# truncation — see `get_reference_genome_map`. Sized from
# a response-body budget rather than by borrowing another route's number: an entry
# serializes to roughly 90 bytes of JSON, so this is a ~22 MB worst case — large
# but deliverable in one body.
#
# **It does not bound the data, and both genome-bearing references on the deploy
# are past it** (421,717 and 392,122 pairs). Raising it is not the answer: the
# uncapped form of each map is a DoGet ticket for its data-plane surface
# (`POST .../genome-map/doget`). This number therefore stays where it is, bounding
# the JSON representation alone.
#
# Shared by the reference map and the assembly-run map, which are the same read over
# two feature spaces: two numbers here would let one route refuse what the other
# serves for no reason a caller could see.
GENOME_MAP_HARD_CAP = 250_000

# Hard cap on a study roster (the studies that a biosample or a prep_sample
# is actively linked to) for one bio-or-prep sample. Sized to comfortably cover
# any single sample's roster while bounding per-response payload size; both
# entities' rosters are the same kind of list, so they share it.
SAMPLE_STUDIES_HARD_CAP = 500_000

# The exceptions a lookup by a field's values raises for an unusable field
UNIQUE_FIELD_LOOKUP_ERRORS = (MetadataUnknownFieldsError, StudyFieldNotUniqueInStudyError)


def alignment_exact_read(alignment: asyncpg.Record, *, include_deprecated: bool) -> bool:
    """`deprecated_read` for an `alignment_definition` row: True when a read naming it
    reads its own results in exact mode, 409 naming the flag when it is deprecated and
    `include_deprecated` is not set."""
    return deprecated_read(
        kind=DefinitionKind.ALIGNMENT,
        idx=alignment["alignment_idx"],
        deprecated=alignment["status"] == AlignmentDefinitionStatus.DEPRECATED.value,
        deprecation_reason=alignment["deprecation_reason"],
        include_deprecated=include_deprecated,
    )


def mask_exact_read(mask: asyncpg.Record, *, include_deprecated: bool) -> bool:
    """`deprecated_read` for a `mask_definition` row: `alignment_exact_read`'s mask
    twin."""
    return deprecated_read(
        kind=DefinitionKind.MASK,
        idx=mask["mask_idx"],
        deprecated=mask["status"] == MaskDefinitionStatus.DEPRECATED.value,
        deprecation_reason=mask["deprecation_reason"],
        include_deprecated=include_deprecated,
    )


def deprecated_read(
    *,
    kind: DefinitionKind,
    idx: int,
    deprecated: bool,
    deprecation_reason: str | None,
    include_deprecated: bool,
) -> bool:
    """Whether a read naming `kind` `idx` reads that definition's own results in exact
    mode (`definition_resolver.resolve_exact`): only when it is deprecated and the
    caller set `include_deprecated`. Deprecation stops new processing; it does not
    forbid reading existing results on purpose, so a deprecated definition named
    without the flag is a 409 that names the flag. A definition that is not
    deprecated reads its group whatever the flag."""
    if not deprecated:
        return False
    if include_deprecated:
        return True
    raise HTTPException(
        status_code=409,
        detail={
            "detail": deprecated_read_refusal(kind.value, idx, deprecation_reason),
            "reason": DefinitionGroupRefusal.DEPRECATED.value,
            "deprecation_reason": deprecation_reason,
        },
    )


def deprecated_upstream_read(
    *,
    kind: DefinitionKind,
    idx: int,
    upstreams: list[DeprecatedUpstream],
    include_deprecated: bool,
    include_deprecated_upstream: bool,
) -> frozenset[DefinitionKind]:
    """The deprecated upstream kinds a read naming active `kind` `idx` reads past
    (`definition_resolver`, "Deprecated upstreams"): empty when `upstreams` is empty,
    the flags' `admitted_deprecated_upstream_kinds` when they admit every one, 409
    naming `include_deprecated_upstream` otherwise."""
    if not upstreams:
        return frozenset()
    admitted = admitted_deprecated_upstream_kinds(
        include_deprecated=include_deprecated,
        include_deprecated_upstream=include_deprecated_upstream,
    )
    if all(u.definition_kind in admitted for u in upstreams):
        return admitted
    raise HTTPException(
        status_code=409,
        detail={
            "detail": deprecated_upstream_read_refusal(kind.value, idx, upstreams),
            "reason": DefinitionGroupRefusal.DEPRECATED_UPSTREAM.value,
            "deprecated_upstreams": [u.model_dump(mode="json") for u in upstreams],
        },
    )


@dataclass(frozen=True)
class AlignmentCohortRead:
    """What `authorize_completed_alignment_cohort` admitted: the cohort; `exact`, a
    deprecated alignment read alone; `admitted_upstream_kinds`, the deprecated
    upstream kinds an active alignment is read past (`deprecated_upstream_read`, for
    `resolve_group`); and the deprecated upstreams it reads, for the response."""

    cohort: list[int]
    exact: bool
    admitted_upstream_kinds: frozenset[DefinitionKind]
    deprecated_upstreams: list[DeprecatedUpstream]


async def authorize_completed_alignment_cohort(
    pool: asyncpg.Pool,
    *,
    caller: Principal,
    alignment_idx: int,
    prep_sample_idx: list[int],
    nothing_to: str,
    include_deprecated: bool = False,
    include_deprecated_upstream: bool = False,
) -> AlignmentCohortRead:
    """The gate every route that names a cohort of one alignment runs, and the single
    copy of the order it runs in. Returns the authorized cohort, whether the read
    is exact (`alignment_exact_read`: a deprecated alignment under
    `include_deprecated`), and the deprecated upstreams it reads.

    **The order is a disclosure decision, not a style.** Four checks:

    1. **The alignment exists** → 404, before anything discloses cohort state.
    2. **Access** → 403, all-or-nothing. A partially-served cohort would answer for some
       of a caller's samples and silently omit the rest.
    2a. **The alignment is active, or `include_deprecated` names it** → 409 naming
       the flag otherwise (`alignment_exact_read`); after access so its status is told
       only to a caller who may read it. An active alignment whose upstream is
       deprecated is admitted by `deprecated_upstream_read`, 409 otherwise.
    3. **Completeness** → 422, only once access has passed. Reversed, the 422's sample
       list would tell a caller which samples are in an alignment they have no right to
       read at all. It also subsumes an unknown identifier: a prep_sample that is not
       part of this alignment has no `qiita.alignment_sample` row and is reported here
       rather than vanishing from an answer claiming to cover the whole cohort.
       `alignment_sample.state` is first-class because alignment rows are NOT 1:1 with
       reads, so the presence of rows never means done.

    `nothing_to` completes the 422 — "an identifier names processed data, so there is
    nothing yet to name" — and is the one thing the callers legitimately differ in. It is
    a parameter rather than three copies of the whole ladder precisely because the order
    above is what must not drift between them: three routes hand-writing a
    security-relevant sequence is three chances for one to be reordered alone.
    """
    alignment = await fetch_alignment_definition_by_idx(pool, alignment_idx)
    if alignment is None:
        raise HTTPException(status_code=404, detail=ALIGNMENT_NOT_FOUND_DETAIL)

    cohort = await authorize_prep_sample_cohort(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, min_tier=COHORT_MIN_TIER
    )

    exact = alignment_exact_read(alignment, include_deprecated=include_deprecated)
    upstreams = await deprecated_upstreams(pool, alignment)
    past = (
        frozenset()
        if exact
        else deprecated_upstream_read(
            kind=DefinitionKind.ALIGNMENT,
            idx=alignment_idx,
            upstreams=upstreams,
            include_deprecated=include_deprecated,
            include_deprecated_upstream=include_deprecated_upstream,
        )
    )

    incomplete = await list_incomplete_alignment_samples(pool, alignment_idx, cohort)
    if incomplete:
        detail = (
            f"{len(incomplete)} prep_sample(s) not completed for alignment"
            f" {alignment_idx} (e.g. {first_few(incomplete)})"
        )
        raise HTTPException(status_code=422, detail=f"{detail}{nothing_to}")
    return AlignmentCohortRead(cohort, exact, past, upstreams)


def first_few(idxs: list[int], limit: int = 5) -> str:
    """Render at most `limit` identifiers, eliding the rest with an ellipsis.

    Any message built from identifiers the CALLER supplied must truncate: a
    refusal that echoes the whole cohort back, annotated, answers "which of these
    exist?" for the entire request body in one round trip — and the cohort caps
    run to 10 000.

    Used by every refusal on the prep_sample cohort routes. The host-filter
    refusals in routes/sequencing_run.py truncate for the same reason but predate
    this and render a bare `[:5]` list repr; converting them would change two
    live messages' wording, so they are deliberately left alone rather than
    quietly reworded here.
    """
    head = ", ".join(str(idx) for idx in idxs[:limit])
    return f"{head}, …" if len(idxs) > limit else head


async def authorize_prep_sample_cohort(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    prep_sample_idx: Iterable[int],
    min_tier: Tier,
) -> list[int]:
    """Resolve a caller-named prep_sample cohort to the sorted, deduped list the
    route may act on, or 403 naming what would have to change.

    **All-or-nothing, never narrowed.** Every route that takes a cohort in a
    request body produces something whose meaning depends on the whole cohort — a
    signed ticket, a label map shipped beside a feature table — so quietly
    trimming it answers a different question under the name of the one that was
    asked. The paired *discovery* reads narrow instead, because a listing carries
    no result.

    Sorted and deduped because a cohort is a set: two spellings of one request
    should sign the same bytes and return the same rows.

    One function rather than eight copied lines per route, because what is being
    shared is a security decision — which samples a caller may act on, and how
    much a refusal is allowed to say — and the second copy is where those start to
    disagree.
    """
    cohort = sorted(set(prep_sample_idx))
    access = await filter_prep_samples_caller_can_read(
        pool_or_conn, caller=caller, prep_sample_idxs=cohort, min_tier=min_tier
    )
    if access.unlinked or access.blocked_by:
        raise HTTPException(
            status_code=403, detail=prep_sample_access_denied_detail(access, min_tier=min_tier)
        )
    return cohort


def prep_sample_access_denied_detail(access: PrepSampleReadAccess, *, min_tier: Tier) -> str:
    """The 403 body for a cohort read the caller may not fully perform: what the
    caller would have to change to be allowed.

    Both denial modes are reported, and separately — an unreadable study is
    something to go ask for, an unlinked sample is a data anomaly to report.

    **Deliberately truncated, and deliberately NOT correlated.** The caller
    chooses the cohort, so a message that named every blocked sample alongside
    the study that blocked it would answer, in one request, "which of these
    identifiers exist and which studies are they in?" for the whole body — an
    enumeration oracle over `prep_sample_to_study` handed to the lowest role we
    have. Naming a few of each is enough to act on and does not scale into a
    dump. Same reason and same shape as the host-filter refusal's `[:5]` in
    routes/sequencing_run.py.

    Shared by every all-or-nothing prep_sample cohort route, so the wording of a
    refusal — and its disclosure ceiling — has one definition.
    """
    parts = []
    if access.blocked_by:
        studies = sorted({s for denied in access.blocked_by.values() for s in denied})
        parts.append(
            f"requires study access at tier {str(min_tier)!r} or higher on at least one"
            f" study each refused prep_sample is linked to, and none of the"
            f" {len(studies)} study/studies those prep_samples are linked to grants it"
            f" (e.g. {first_few(studies)})"
        )
    if access.unlinked:
        parts.append(
            f"{len(access.unlinked)} prep_sample(s) have no active study link and"
            f" cannot be authorized (e.g. {first_few(access.unlinked)})"
        )
    return "; ".join(parts)


def _attempted_label(value: object) -> str:
    """Render the 'what was attempted' noun for a slot-collision message.

    Returns "missing-reason marker" for MissingReasonRef, "terminology
    term" for TerminologyTermRef, and "value" for bare typed scalars.
    """
    if isinstance(value, MissingReasonRef):
        return "missing-reason marker"
    if isinstance(value, TerminologyTermRef):
        return "terminology term"
    return "value"


# Shared 422-detail string for a foreign-key violation whose constraint
# is not in a route's specific message map. Lifted here so the wording
# stays identical across every route that falls back to it.
GENERIC_FK_VIOLATION = "references a row that does not exist"
# Fallback for a CHECK the wire models should have preempted. Both study-field
# write surfaces fall back to it, so the wording lives here rather than at each.
GENERIC_CHECK_VIOLATION = "violates a database constraint on"


def metadata_entries_from_rows(rows: Mapping[str, MetadataRow]) -> dict[str, MetadataEntry]:
    """Map a metadata-row dict to MetadataEntry, preserving the input keys.

    Each input key is reused unchanged as the output key, so whatever the rows
    were keyed on carries through. Only the four MetadataEntry fields are read
    from each row; a row's internal_name, when it has one, rides along as the
    key rather than as an entry field.
    """
    return {
        key: MetadataEntry(
            display_name=row.display_name,
            description=row.description,
            data_type=row.data_type,
            value=row.value,
        )
        for key, row in rows.items()
    }


async def read_global_and_local_entries(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    tiers: CallerMetadataTiers,
) -> tuple[dict[str, MetadataEntry], dict[str, MetadataEntry]]:
    """Read an entity's globally-linked and study-local metadata visible at
    `tiers` and shape both into MetadataEntry dicts.

    Spec-driven. The caller owns the connection/snapshot and the
    link/existence/retired gating. Returns (global_metadata keyed by
    internal_name, local_metadata keyed by display_name).
    """
    global_rows = await fetch_global_metadata(conn, spec=spec, entity_idx=entity_idx, tiers=tiers)
    local_rows = await fetch_local_metadata(
        conn, spec=spec, entity_idx=entity_idx, study_idx=study_idx, tiers=tiers
    )
    global_metadata = metadata_entries_from_rows(global_rows)
    local_metadata = metadata_entries_from_rows(local_rows)
    return global_metadata, local_metadata


def detail_for_unlinked_entity(*, noun: str, entity_idx: int, study_idx: int) -> str:
    """Build the HTTP-404 detail for an entity with no writable study link.

    One wording for every route and every layer that reports it, so a link
    rejected by the pre-write gate and one rejected mid-write by the database
    are indistinguishable on the wire. Returns the bare string; the caller
    wraps it in HTTPException with status 404.
    """
    return f"{noun} {entity_idx} is not linked to study {study_idx}"


def detail_for_retired_link(*, subject: str, study_idx: int) -> str:
    """Build the detail for a link write refused because the entity's link to
    the study exists and is retired.

    `subject` names the entity the way the caller named it: by its idx when the
    caller sent the idx, otherwise by the identifier the caller sent, so the
    detail never reports an idx the caller did not send. Returns the bare string.
    """
    return f"{subject} has a retired link to study {study_idx}"


def _unique_field_pair_clause(*, noun: str, study_idx: int, display_name: str, value: str) -> str:
    """The clause naming a sample by the study's own name for it.

    Shared by every answer that addresses a sample this way, so the outcomes
    differ only in what they say about the sample, never in how they identify
    it.
    """
    return f"{noun} on study {study_idx} carrying {value!r} through field {display_name!r}"


def detail_for_unique_field_miss(
    *, noun: str, study_idx: int, display_name: str, value: str
) -> str:
    """Build the HTTP-404 detail for an identifying pair that reaches no sample
    the caller may act on.

    One wording for every such outcome -- no sample carries the value, or the
    one that does has a retired study link -- so the answer never distinguishes
    them and never reports an idx the caller did not send. A read folds a
    retired sample in here as well; a write answers 409 instead. Returns the
    bare string; the caller wraps it in HTTPException with status 404.
    """
    clause = _unique_field_pair_clause(
        noun=noun, study_idx=study_idx, display_name=display_name, value=value
    )
    return f"there is no {clause}"


def detail_for_retired_unique_field_entity(
    *, noun: str, study_idx: int, display_name: str, value: str
) -> str:
    """Build the HTTP-409 detail for an identifying pair whose sample is retired.

    A write separates a retired sample from one it cannot reach, where a read
    does not, so this says what the miss wording deliberately will not -- still
    without reporting an idx the caller did not send. Returns the bare string;
    the caller wraps it in HTTPException with status 409.
    """
    clause = _unique_field_pair_clause(
        noun=noun, study_idx=study_idx, display_name=display_name, value=value
    )
    return f"the {clause} is retired"


RetiredStatus = Literal[404, 409]
RETIRED_STATUSES = get_args(RetiredStatus)


@raises(*RETIRED_STATUSES)
async def resolve_linked_study_entity(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    fetch_row: Callable[[asyncpg.Connection, int], Awaitable[asyncpg.Record | None]],
    entity_idx: int,
    metadata_idx_column: str,
    study_idx: int,
    noun: str,
    retired_status: RetiredStatus,
    retired_detail: str,
    unlinked_detail: str,
) -> tuple[asyncpg.Record, int]:
    """Fetch a study-scoped entity and gate it on its study link + retirement.

    metadata_idx_column names the row column that keys metadata and the study
    link -- the entity's own idx for a direct entity, a supertype idx for a
    subtype (prep_sample_idx on a sequenced_sample). A nonexistent row and an
    unlinked one share the "not linked" 404 so existence never leaks across the
    study boundary; retirement is checked only after the link passes and raises
    retired_status/retired_detail (a read passes 404, a write passes 409).
    Both details are the caller's to word, since only the caller knows what it
    named the entity by: an idx-keyed route reports that idx, where one that
    resolved the entity from something else must not report an idx its caller
    never sent. Returns the (non-None) row plus its metadata/link idx.
    """
    if retired_status not in RETIRED_STATUSES:
        raise ValueError(f"retired_status {retired_status} not in {RETIRED_STATUSES}")
    row = await fetch_row(conn, entity_idx)
    metadata_entity_idx = None if row is None else row[metadata_idx_column]
    linked = metadata_entity_idx is not None and await fetch_entity_is_linked_to_study(
        conn, spec=spec, entity_idx=metadata_entity_idx, study_idx=study_idx
    )
    if not linked:
        raise HTTPException(status_code=404, detail=unlinked_detail)
    if row["retired"]:
        raise HTTPException(status_code=retired_status, detail=retired_detail)
    return row, metadata_entity_idx


@raises(404)
async def read_study_scoped_entity(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    fetch_row: Callable[[asyncpg.Connection, int], Awaitable[asyncpg.Record | None]],
    entity_idx: int,
    metadata_idx_column: str,
    study_idx: int,
    noun: str,
    tiers: CallerMetadataTiers,
    not_found_detail: str | None = None,
) -> tuple[asyncpg.Record, dict[str, MetadataEntry], dict[str, MetadataEntry]]:
    """Fetch a study-scoped entity for reading and return its metadata.

    Gates via resolve_linked_study_entity with a read's 404-on-retired, then
    reads the entity's global and study-local metadata visible at `tiers`.
    not_found_detail is the detail of both 404s, since a read answers unlinked
    and retired alike, for a caller that named the entity by something other
    than its idx. Returns the (non-None) row plus the two
    MetadataEntry dicts.
    """
    retired_detail = (
        resource_not_found_detail(noun, entity_idx)
        if not_found_detail is None
        else not_found_detail
    )
    unlinked_detail = (
        detail_for_unlinked_entity(noun=noun, entity_idx=entity_idx, study_idx=study_idx)
        if not_found_detail is None
        else not_found_detail
    )
    row, metadata_entity_idx = await resolve_linked_study_entity(
        conn,
        spec=spec,
        fetch_row=fetch_row,
        entity_idx=entity_idx,
        metadata_idx_column=metadata_idx_column,
        study_idx=study_idx,
        noun=noun,
        retired_status=404,
        retired_detail=retired_detail,
        unlinked_detail=unlinked_detail,
    )
    global_metadata, local_metadata = await read_global_and_local_entries(
        conn, spec=spec, entity_idx=metadata_entity_idx, study_idx=study_idx, tiers=tiers
    )
    return row, global_metadata, local_metadata


async def resolve_and_write_study_scoped_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    fetch_row: Callable[[asyncpg.Connection, int], Awaitable[asyncpg.Record | None]],
    entity_idx: int,
    metadata_idx_column: str,
    study_idx: int,
    noun: str,
    metadata: Mapping[str, str],
    caller_idx: int,
    tiers: CallerMetadataTiers,
    global_internal_names: bool = False,
    unlinked_detail: str | None = None,
    retired_detail: str | None = None,
) -> SampleMetadataWriteResponse:
    """Gate a study-scoped sample for writing, then upsert this study's
    metadata on it.

    The entity must be linked to the study: a nonexistent entity_idx and one
    with no non-retired link share a 404, so a caller never learns the state of
    an entity outside their study. A retired entity is 409 -- its metadata
    cannot be written -- checked only once the link passes. A link retired
    between that check and the write is refused by the database and answers the
    same 404, so the status does not depend on which of the two noticed.

    entity_idx is the idx the caller named and is what every message reports,
    unless unlinked_detail and retired_detail word the 404 and the 409 instead
    -- which a caller that named the entity by something other than its idx
    passes, the defaults naming an idx it never sent. Metadata keys on the
    metadata_idx_column value instead: the entity's own idx for a direct
    entity, a supertype idx for a subtype.
    """
    reported_retired_detail = (
        resource_retired_detail(noun, entity_idx) if retired_detail is None else retired_detail
    )
    reported_unlinked_detail = (
        detail_for_unlinked_entity(noun=noun, entity_idx=entity_idx, study_idx=study_idx)
        if unlinked_detail is None
        else unlinked_detail
    )
    _row, metadata_entity_idx = await resolve_linked_study_entity(
        conn,
        spec=spec,
        fetch_row=fetch_row,
        entity_idx=entity_idx,
        metadata_idx_column=metadata_idx_column,
        study_idx=study_idx,
        noun=noun,
        retired_status=409,
        retired_detail=reported_retired_detail,
        unlinked_detail=reported_unlinked_detail,
    )
    return await write_and_map_sample_metadata(
        conn,
        spec=spec,
        entity_idx=metadata_entity_idx,
        study_idx=study_idx,
        metadata=metadata,
        caller_idx=caller_idx,
        tiers=tiers,
        unlinked_detail=reported_unlinked_detail,
        global_internal_names=global_internal_names,
    )


async def resolve_study_entity_by_unique_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    value: str,
    noun: str,
    tiers: CallerMetadataTiers,
) -> int:
    """Resolve the study's own name for a sample to that sample's idx.

    display_name names one of the study's fields and value is what that field
    carries on the wanted sample. The field must declare unique_in_study; one
    that does not is refused (422), as is a name the study does not use. A
    well-formed pair matching no sample is 404, and so is one whose matching
    value is hidden from `tiers`, in the same words.

    Resolution ignores retirement, so a retired sample or a retired study link
    still resolves; the caller applies its own gate afterwards and decides what
    retirement means for the operation it is performing.
    """
    try:
        entity_idxs = await resolve_unique_field_values(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=display_name,
            values=[value],
            tiers=tiers,
        )
    except UNIQUE_FIELD_LOOKUP_ERRORS as exc:
        raise_http_for_unique_field_lookup_error(exc, noun=noun, study_idx=study_idx)
    entity_idx = entity_idxs.get(value)
    if entity_idx is None:
        raise HTTPException(
            status_code=404,
            detail=detail_for_unique_field_miss(
                noun=noun, study_idx=study_idx, display_name=display_name, value=value
            ),
        )
    return entity_idx


def raise_http_for_unique_field_lookup_error(
    exc: MetadataUnknownFieldsError | StudyFieldNotUniqueInStudyError,
    *,
    noun: str,
    study_idx: int,
) -> NoReturn:
    """Raise a 422 that names the field when a lookup by a field's values
    names a field the study does not have, or a field that does not declare
    unique_in_study."""
    if isinstance(exc, MetadataUnknownFieldsError):
        names = ", ".join(repr(key) for key in exc.field_keys)
        raise HTTPException(
            status_code=422,
            detail=f"{noun} field {names} does not exist on study {study_idx}",
        )
    if isinstance(exc, StudyFieldNotUniqueInStudyError):
        raise HTTPException(
            status_code=422,
            detail=(
                f"{noun} field {exc.display_name!r} is not unique within the study,"
                f" so its values cannot identify a single {noun}"
            ),
        )
    raise exc


# Sample-family metadata-write exceptions carrying one shared HTTP mapping.
# Entity-specific errors (owner-id-field-collision, required-field, asyncpg) are
# excluded — they are mapped per entity, not here.
SAMPLE_METADATA_WRITE_ERRORS = (
    MetadataUnknownFieldsError,
    MetadataFieldTierError,
    MetadataValueTierError,
    MetadataParseError,
    StudyFieldConflictError,
    DuplicateGlobalFieldTargetError,
    OwnerSampleIdMetadataWriteError,
    StudyUniqueValueConflictError,
    MissingValueOnUniqueFieldError,
    ValueRewriteOnUniqueFieldError,
    SlotOccupiedError,
    TransientWriteRaceError,
)


def _raise_value_above_tier(*, spec: EntityMetadataSpec, field_keys: list[str]) -> NoReturn:
    """The 403 for a write that would touch a value that the caller may not
    read. It names field keys only: no value, no missing reason, no study, and
    nothing that differs with what the hidden value holds."""
    raise HTTPException(
        status_code=403,
        detail=(
            f"{spec.entity_kind} metadata {', '.join(repr(k) for k in field_keys)}:"
            " restricted to a tier above yours"
        ),
    )


async def raise_http_for_sample_metadata_write_error(
    conn: asyncpg.Connection,
    exc: Exception,
    *,
    spec: EntityMetadataSpec,
) -> NoReturn:
    """Map a sample-family metadata-write exception to its HTTPException.

    Each exception type has one branch here, so the mapping cannot drift.
    Parse, unknown-field, study-field-conflict, duplicate-global-target,
    owner-sample-id, missing-value-on-a-unique-field, and
    value-rewrite-on-a-unique-field errors map to 422; a slot collision and a
    study-local uniqueness collision to 409 (the former diagnosed against
    conn); a transient write race to 503; a field or a value above the
    caller's tier to 403. Always raises.
    """
    if isinstance(exc, MetadataUnknownFieldsError):
        raise HTTPException(
            status_code=422,
            detail=f"unknown metadata fields: {', '.join(exc.field_keys)}",
        )
    if isinstance(exc, MetadataFieldTierError):
        refused = ", ".join(f"{key!r} requires {tier.value!r}" for key, tier in exc.refused.items())
        raise HTTPException(
            status_code=403,
            detail=(
                f"metadata fields above your tier {exc.caller_tier.value!r}"
                f" on study {exc.study_idx}: {refused}"
            ),
        )
    if isinstance(exc, MetadataValueTierError):
        _raise_value_above_tier(spec=spec, field_keys=exc.field_keys)
    if isinstance(exc, MetadataParseError):
        raise HTTPException(
            status_code=422,
            detail=(
                f"could not parse metadata field {exc.field_key!r}"
                f" value {exc.text_value!r} as {exc.data_type}: {exc.reason}"
            ),
        )
    if isinstance(exc, StudyFieldConflictError):
        # found_global_field_idx None means the shadowing study field is
        # purely-local; otherwise it is bound to a different global field.
        if exc.found_global_field_idx is None:
            conflict = "a purely-local field of that name"
        else:
            conflict = "a field of that name bound to a different global field"
        # The write path does not know the caller's key; the display_name stands in.
        field_key = exc.caller_key if exc.caller_key is not None else exc.display_name
        raise HTTPException(
            status_code=422,
            detail=(
                f"metadata field {field_key!r} fills global field {exc.display_name!r},"
                f" but this study already has {conflict}"
            ),
        )
    if isinstance(exc, DuplicateGlobalFieldTargetError):
        raise HTTPException(
            status_code=422,
            detail=f"metadata fields {exc.field_keys!r} all resolve to the same global field",
        )
    if isinstance(exc, OwnerSampleIdMetadataWriteError):
        raise HTTPException(
            status_code=422,
            detail=(
                f"metadata field {exc.display_name!r} is an owner-sample-id field"
                " and cannot be written as ordinary metadata"
            ),
        )
    if isinstance(exc, StudyUniqueValueConflictError):
        raise HTTPException(
            status_code=409,
            detail=(
                f"metadata field {exc.display_name!r} is unique within this study"
                f" and another sample already holds value {exc.attempted_value!r}"
            ),
        )
    if isinstance(exc, MissingValueOnUniqueFieldError):
        raise HTTPException(
            status_code=422,
            detail=(
                f"metadata field {exc.display_name!r} is unique within this study"
                " and cannot be given a missing-value marker"
            ),
        )
    if isinstance(exc, ValueRewriteOnUniqueFieldError):
        # Deliberately not phrased like the uniqueness collision above: that
        # one reports another sample holding the value, where this refuses the
        # change whoever holds what.
        raise HTTPException(
            status_code=422,
            detail=(
                f"metadata field {exc.display_name!r} declares unique_in_study;"
                f" the value {exc.stored_value!r} already stored through it"
                " cannot be changed"
            ),
        )
    if isinstance(exc, SlotOccupiedError):
        detail = await detail_for_slot_collision(conn, exc)
        raise HTTPException(status_code=409, detail=detail)
    if isinstance(exc, TransientWriteRaceError):
        raise_for_transient_write_race(exc)
    # Reached only if SAMPLE_METADATA_WRITE_ERRORS above gained a member with no
    # branch here; a parity test pins the two together. Fail loud rather than
    # swallow the exception or answer with a status picked for a different error.
    raise exc


async def write_and_map_sample_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    metadata: Mapping[str, str],
    caller_idx: int,
    tiers: CallerMetadataTiers,
    unlinked_detail: str,
    global_internal_names: bool = False,
) -> SampleMetadataWriteResponse:
    """Upsert a metadata dict for a sample-family entity and shape the result.

    Writes each field (allow_local=True), maps the metadata-write exceptions to
    their HTTP responses, and returns the per-field results keyed by the key the
    caller sent, in its input order. global_internal_names keys global fields on
    internal_name rather than display_name; study-local fields are display-name-
    keyed either way. Each result carries the resolved field's internal_name,
    which is the key a globally-linked value reads back under; it equals the key
    the caller sent only when that key was the global's own internal_name, so a
    value resolved through a study-local alias reads back under a different key
    whatever the flag says. A cross-study slot collision still 409s, unless
    its stored value is one a caller at `tiers` may not read; a same-study,
    same-field, different-value rewrite is a last-writer-wins overwrite --
    there is no If-Match on this path, so the caller accepts lost-update
    semantics. tiers bounds the fields and values written (see
    `write_sample_metadata`), and every refusal it causes is a 403.

    unlinked_detail is the 404 body for a study link the database refuses at
    write time; the caller supplies it because only the caller knows which idx
    it named the entity by (an entity keying its metadata on a supertype idx
    still answers under the idx the request carried).
    """
    try:
        # on_conflict="upsert" overwrites the caller's own study's value in
        # place. No If-Match guards this, so a concurrent same-study rewrite of
        # the same field is last-writer-wins (lost update); a foreign study's
        # value still raises (409) rather than being overwritten.
        results = await write_sample_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=study_idx,
            metadata=metadata,
            caller_idx=caller_idx,
            allow_local=True,
            tiers=tiers,
            on_conflict="upsert",
            global_internal_names=global_internal_names,
        )
    except SAMPLE_METADATA_WRITE_ERRORS as exc:
        await raise_http_for_sample_metadata_write_error(conn, exc, spec=spec)
    except asyncpg.RaiseError as exc:
        # The retired-link trigger tags its error DETAIL with a `trigger` key
        # naming the raising DB function. Dispatch on that key (never on message
        # prose) and re-raise every other RaiseError: several other guards on
        # these tables share this SQLSTATE, and answering 404 for one of those
        # would name the wrong cause. The link was writable when the caller was
        # gated and is not now, so the answer is the gate's own 404 -- what a
        # retry returns, and one status for one condition.
        detail_fields = parse_kv_detail(exc.detail)
        if detail_fields.get("trigger") == spec.metadata_retired_link_trigger:
            raise HTTPException(status_code=404, detail=unlinked_detail)
        # The field's declared type changed between this write's preflight,
        # which chose the value column, and the write itself. 409 rather than
        # 503: the field is not momentarily busy, it is a different shape than
        # the request was built against, and a resubmission is parsed against
        # the new one rather than repeating this outcome.
        if detail_fields.get("trigger") == spec.metadata_field_contract_trigger:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"a {spec.entity_kind} field named in this request was redeclared"
                    " while it was in flight; nothing was stored — resubmit to write"
                    " the values against the field's current type"
                ),
            ) from exc
        raise
    except asyncpg.DeadlockDetectedError:
        raise_transient_retry(
            "a concurrent edit of one of these fields interrupted the write;"
            " nothing was stored — resubmit the identical request"
        )
    return SampleMetadataWriteResponse(
        results={
            # scope is derived from internal_name on the wire model, so it is
            # not passed here (extra="forbid" would reject it).
            r.field_key: MetadataFieldWriteResult(
                internal_name=r.internal_name, outcome=r.outcome, value=r.value
            )
            for r in results
        }
    )


# The field attributes that only an admin on the study may set, in the order in
# which a refusal names them. tier_override decides which tier the field's
# values require, which is a study admin's decision whatever tier it sets.
# unique_in_study and data_type are judged against every value that the field
# holds: values that already repeat, a missing-value marker, a value on a
# published sample. Each answer would tell a caller below admin about values
# hidden from them, and an admin on the study can read every value. The
# refusal turns on the keys that a body names, never on what the field holds,
# so it says nothing about the field's values either.
_ADMIN_ONLY_FIELD_ATTRIBUTES = ("tier_override", "unique_in_study", "data_type")


def _require_admin_to_set_field_attributes(
    *, tiers: CallerMetadataTiers, study_idx: int, noun: str, attributes: list[str]
) -> None:
    """403 unless the caller is admin on the study, naming the attributes that
    require it (see _ADMIN_ONLY_FIELD_ATTRIBUTES)."""
    caller_tier = tiers.tier_on(study_idx)
    if not tier_at_least(caller_tier, Tier.ADMIN):
        raise HTTPException(
            status_code=403,
            detail=(
                f"setting {', '.join(attributes)} on a {noun} field requires"
                f" {Tier.ADMIN.value!r} on study {study_idx}; you hold {caller_tier.value!r}"
            ),
        )


async def _require_field_within_caller_tier(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    study_field_idx: int,
    display_name: str,
    tiers: CallerMetadataTiers,
) -> None:
    """403 unless the field's tier is within the caller's tier on the study. A
    caller may create, link, or edit only a field whose values they could read,
    so that a field's definition cannot reach values above their tier."""
    caller_tier = tiers.tier_on(study_idx)
    field_tier = await fetch_study_field_tier(conn, spec=spec, study_field_idx=study_field_idx)
    if not tier_at_least(caller_tier, field_tier):
        raise HTTPException(
            status_code=403,
            detail=(
                f"{spec.entity_kind} field {display_name!r} requires {field_tier.value!r} on"
                f" study {study_idx}, above your tier {caller_tier.value!r}"
            ),
        )


async def _require_admin_to_edit_owner_sample_id_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    study_field_idx: int,
    display_name: str,
    tiers: CallerMetadataTiers,
) -> None:
    """403 unless the caller is admin on the study, when the field holds the
    study's owner sample ids. An import finds that field by its display_name,
    and the field keeps one owner id per sample. Renaming it, or loosening it,
    lets a later import mint a second owner-id field, so that two samples hold
    the same owner id. Editing it stays with a study admin."""
    caller_tier = tiers.tier_on(study_idx)
    if tier_at_least(caller_tier, Tier.ADMIN):
        return
    if await fetch_owner_sample_id_study_field_idxs(
        conn, spec=spec, study_field_idxs=[study_field_idx]
    ):
        raise HTTPException(
            status_code=403,
            detail=(
                f"{spec.entity_kind} field {display_name!r} holds owner sample ids;"
                f" editing it requires {Tier.ADMIN.value!r} on study {study_idx};"
                f" you hold {caller_tier.value!r}"
            ),
        )


async def create_and_map_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    body: SampleStudyFieldCreateRequest,
    caller_idx: int,
    tiers: CallerMetadataTiers,
    response_model: type[SampleStudyFieldResponse],
) -> SampleStudyFieldResponse:
    """Create one study-local field for a sample-family entity and shape the
    stored row into response_model.

    Create-side conflicts map to 409 and DB-level violations to 422 (the
    Pydantic body should preempt the CHECK, but it is the last defense). A body
    that sets tier_override is 403 before anything is written unless the caller
    is admin on the study. A field whose tier is above the caller's at `tiers`
    is 403 as well; that is checked once the row exists, so the caller's
    transaction rolls the row back. The caller owns the transaction.

    unique_in_study and data_type need no admin here, unlike on an edit. A
    local field is new, so it holds no values for either to be judged against;
    a linked field cannot carry either one (NOT_SETTABLE_ON_LINKED_FIELD).
    """
    noun = spec.entity_kind
    if body.tier_override is not None:
        _require_admin_to_set_field_attributes(
            tiers=tiers, study_idx=study_idx, noun=noun, attributes=["tier_override"]
        )
    try:
        row = await create_study_field_and_read_back(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=body.display_name,
            created_by_idx=caller_idx,
            description=body.description,
            global_field_idx=body.global_field_idx,
            data_type=body.data_type,
            required=body.required,
            terminology_idx=body.terminology_idx,
            tier_override=body.tier_override,
            unique_in_study=body.unique_in_study,
        )
    except StudyFieldAlreadyExistsError:
        raise HTTPException(
            status_code=409,
            detail=f"a {noun} field named {body.display_name!r} already exists on this study",
        )
    except StudyFieldConflictError:
        raise HTTPException(
            status_code=409,
            detail=(
                f"a {noun} field named {body.display_name!r} already exists"
                " on this study bound to a different global field"
            ),
        )
    except TransientWriteRaceError as exc:
        raise_for_transient_write_race(exc)
    except asyncpg.ForeignKeyViolationError:
        raise HTTPException(status_code=422, detail=GENERIC_FK_VIOLATION)
    except asyncpg.CheckViolationError:
        raise_generic_check_violation(noun)

    await _require_field_within_caller_tier(
        conn,
        spec=spec,
        study_idx=study_idx,
        study_field_idx=row["idx"],
        display_name=body.display_name,
        tiers=tiers,
    )
    return map_study_field_row(row, spec=spec, response_model=response_model)


def raise_generic_check_violation(noun: str) -> NoReturn:
    """Raise the 422 for a CHECK the wire models were meant to preempt.

    The last line of defense on a study-field write: reaching it means a body
    passed validation and the database still refused the row.
    """
    raise HTTPException(status_code=422, detail=f"{GENERIC_CHECK_VIOLATION} {noun}")


async def fetch_study_field_in_study(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    study_field_idx: int,
    for_update: bool = False,
) -> asyncpg.Record | None:
    """Return one study-local field addressed under study_idx, or None.

    A field that exists but belongs to another study answers None, the same as
    one that does not exist: it is not where this path addresses it, and
    answering differently would confirm it to a caller with no access to the
    study holding it. for_update locks the row for the rest of the caller's
    transaction.
    """
    row = await fetch_study_field(conn, spec=spec, idx=study_field_idx, for_update=for_update)
    if row is not None and row["study_idx"] != study_idx:
        return None
    return row


async def read_and_map_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    study_field_idx: int,
    response_model: type[SampleStudyFieldResponse],
) -> tuple[SampleStudyFieldResponse, datetime]:
    """Read one study-local field and shape it into response_model.

    Returns the response alongside the row's updated_at, which the caller turns
    into the ETag its If-Match on a later edit must carry. Absent, and belonging
    to another study, are both 404.
    """
    row = await fetch_study_field_in_study(
        conn, spec=spec, study_idx=study_idx, study_field_idx=study_field_idx
    )
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=resource_not_found_detail(f"{spec.entity_kind} field", study_field_idx),
        )
    mapped = map_study_field_row(row, spec=spec, response_model=response_model)
    return mapped, row["updated_at"]


async def _widen_study_field_or_raise(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_field_idx: int,
    display_name: str,
    noun: SampleEntityKind,
) -> None:
    """Redeclare one study-local field as text, carrying its stored values with
    it, and translate the refusals that raises into answers.

    A type with no text form is 422: the shape can never be widened, so the
    request is wrong rather than early. A globally linked field is 422 for the
    same reason the linked-attribute rule gives, and is translated here so the
    answer stays the reason rather than an unclassified failure if that rule
    ever stops running first. Values the move is not allowed to rewrite are
    409, naming whichever of publication or a retired study link refused them,
    and contention for the metadata table is 503. An idx that is on no row is a
    broken precondition rather than an answer, and raises.
    """
    try:
        await widen_study_field_to_text(conn, spec=spec, study_field_idx=study_field_idx)
    except asyncpg.RaiseError as exc:
        detail_fields = parse_kv_detail(exc.detail)
        widen_reason = detail_fields.get("widen")
        if widen_reason == _WIDEN_REFUSAL_NOT_FOUND:
            raise RuntimeError(
                f"{spec.study_field_table} idx={study_field_idx} vanished between"
                " its own lock and the widen"
            ) from exc
        if widen_reason == _WIDEN_REFUSAL_UNWIDENABLE_TYPE:
            # The type comes from the DETAIL rather than being named here, so
            # the answer stays true of whichever type the refusal was for.
            raise HTTPException(
                status_code=422,
                detail=(
                    f"{noun} field {display_name!r} cannot be widened to text:"
                    f" values of type {detail_fields.get('data_type')!r} have no"
                    " text form"
                ),
            ) from exc
        if widen_reason == _WIDEN_REFUSAL_GLOBALLY_LINKED:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"{noun} field {study_field_idx} is linked to a global field;"
                    " data_type cannot be set on it"
                ),
            ) from exc
        if detail_fields.get("trigger") == spec.metadata_retired_link_trigger:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{noun} field {display_name!r} cannot be widened to text:"
                    f" one or more of its {noun}s is no longer linked to this study"
                ),
            ) from exc
        # The move renders each value into the column the new declaration
        # names, so the contract rejecting one means a value had no renderable
        # form -- a defect in this function, not an answer for the caller.
        # Raising keeps it that way rather than dressing it as a refusal.
        if detail_fields.get("trigger") == spec.metadata_field_contract_trigger:
            raise RuntimeError(
                f"{spec.study_field_table} idx={study_field_idx} moved a value the"
                " field contract then rejected"
            ) from exc
        # No `widen` tag and no trigger this code knows: on these rows a P0001
        # carrying no DETAIL is the publication lock.
        raise HTTPException(
            status_code=409,
            detail=(
                f"{noun} field {display_name!r} cannot be widened to text:"
                f" one or more of its {noun}s has been published"
            ),
        ) from exc
    except asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError:
        # Two shapes of the same contention: the move either waited out its
        # bound for the metadata table, or was picked by the database to
        # break a tie with a write already holding it.
        raise_transient_retry(
            f"{noun} field {display_name!r} could not be widened to text:"
            " metadata writes are in flight; re-issue the request to retry"
        )


async def patch_and_map_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    study_field_idx: int,
    body: SampleStudyFieldPatchRequest,
    if_match: str | None,
    tiers: CallerMetadataTiers,
    response_model: type[SampleStudyFieldResponse],
) -> SampleStudyFieldResponse:
    """Edit one study-local field and shape the stored row into response_model.

    Requires If-Match (428 without). Reads the row under a lock held to commit,
    so a concurrent edit of the same field serializes here rather than racing
    past the ETag check: absent is 404, a field belonging to another study is
    also 404 (it exists, but not where this path addresses, and saying so
    differently would confirm it), and a stale tag is 412.

    Three tier rules, all 403. Only an admin on the study may name
    tier_override, unique_in_study or data_type (_ADMIN_ONLY_FIELD_ATTRIBUTES
    says why); that turns on the body alone, so it is checked before the row
    is read or locked. Once the row is read, a field whose tier is above the
    caller's at `tiers` cannot be edited at all, and neither can a field that
    holds the study's owner sample ids unless the caller is admin
    (_require_admin_to_edit_owner_sample_id_field says why).

    Then the two shape rules, both 422. A linked row refuses the attributes it
    inherits, judged against the stored row because the body carries no link to
    judge from. unique_in_study refuses a shape it cannot govern, judged against
    the type the field ends this request at: a widen in the same body runs
    first, so a field that becomes text is weighed as text.

    A rule of a different kind, also 422: unique_in_study is declared here but
    never withdrawn, so a body clearing it on a field that carries it is
    refused. Only the transition is refused -- a body re-sending the stored
    value has nothing to withdraw and lands.

    Write rejections: a display_name already used in the study is 409; enabling
    uniqueness over values that already repeat is 409; over a value that is a
    missing-value marker, 422. The last two are the field's existing data
    refusing the new policy, so they name the field, not one value. A widen of
    a type with no text form is 422; of a field whose values sit on samples
    that are published, or whose link to this study is retired, 409, either
    freezing them against the move.

    A change of uniqueness policy propagates to every value stored through the
    field and touches each value's parent sample, so it locks up to two rows
    per value the field carries until the caller's transaction commits -- the
    metadata row and that sample, which several of the field's values may
    share. Tightening, and a widen, each also lock the metadata table against
    concurrent writers for that span. Every lock this path waits on is bounded
    once either is asked for, the field's own row included, and every wait that
    runs out answers 503 with nothing written.

    The caller owns the transaction.
    """
    noun = spec.entity_kind
    if_match = require_if_match(if_match)
    named = body.model_fields_set
    admin_only = [name for name in _ADMIN_ONLY_FIELD_ATTRIBUTES if name in named]
    if admin_only:
        _require_admin_to_set_field_attributes(
            tiers=tiers, study_idx=study_idx, noun=noun, attributes=admin_only
        )

    # Bound the waits before taking the first of the locks these keys cause.
    if named & _METADATA_LOCKING_PATCH_FIELDS:
        await conn.execute(f"SET LOCAL lock_timeout = '{METADATA_LOCK_TIMEOUT_MS}ms'")

    try:
        row = await fetch_study_field_in_study(
            conn, spec=spec, study_idx=study_idx, study_field_idx=study_field_idx, for_update=True
        )
    except asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError:
        # The bound set above covers this read too, and a concurrent edit of
        # the same field holds its row to that edit's commit -- long enough to
        # outlast the bound when the other side is moving values. Same class of
        # contention as the two below, so the same answer.
        raise_transient_retry(
            f"{noun} field {study_field_idx} could not be read for editing:"
            " another edit of it is in flight; re-issue the request to retry"
        )
    require_etag_match(row, if_match=if_match, label=f"{noun} field", row_idx=study_field_idx)

    await _require_field_within_caller_tier(
        conn,
        spec=spec,
        study_idx=study_idx,
        study_field_idx=study_field_idx,
        display_name=row["display_name"],
        tiers=tiers,
    )
    await _require_admin_to_edit_owner_sample_id_field(
        conn,
        spec=spec,
        study_idx=study_idx,
        study_field_idx=study_field_idx,
        display_name=row["display_name"],
        tiers=tiers,
    )

    if row[spec.study_field_global_fk_column] is not None:
        inherited = [name for name in NOT_SETTABLE_ON_LINKED_FIELD if name in named]
        if inherited:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"{noun} field {study_field_idx} is linked to a global field;"
                    f" {', '.join(inherited)} cannot be set on it"
                ),
            )

    # A field that exceptions key on cannot become unique_in_study; the
    # migration that enforces it says why. The field row is held FOR NO KEY
    # UPDATE from the read above, which the exception trigger's FOR SHARE waits
    # behind, so no exception can land between this check and the write. It
    # depends on no type, so it runs ahead of the widen and its table lock.
    if (
        body.unique_in_study
        and not row["unique_in_study"]
        and await fetch_study_field_has_exceptions(conn, spec=spec, study_field_idx=study_field_idx)
    ):
        raise HTTPException(
            status_code=409,
            detail=(
                f"{noun} field {row['display_name']!r} cannot be made unique within this"
                " study: field exceptions are set on its values"
            ),
        )

    # The widen runs ahead of the uniqueness rule below so that rule is judged
    # against the type the field ends at. Anything raised past this point
    # unwinds it with the rest of the caller's transaction.
    effective_data_type = row["data_type"]
    if body.data_type is not None:
        await _widen_study_field_or_raise(
            conn,
            spec=spec,
            study_field_idx=study_field_idx,
            display_name=row["display_name"],
            noun=noun,
        )
        effective_data_type = body.data_type

    # Declared through this API but never withdrawn: clearing the policy would
    # let the values it protects be rewritten freely, which is the one way a
    # stored unique value could still move from one sample to another.
    if body.unique_in_study is False and row["unique_in_study"]:
        stored_display_name = row["display_name"]
        raise HTTPException(
            status_code=422,
            detail=(
                f"{noun} field {stored_display_name!r} declares unique_in_study;"
                " the policy cannot be withdrawn"
            ),
        )

    if body.unique_in_study:
        reason = unique_in_study_rejection_reason(
            data_type=effective_data_type,
            is_globally_linked=row[spec.study_field_global_fk_column] is not None,
        )
        if reason is not None:
            raise HTTPException(status_code=422, detail=reason)

    # data_type is carried by the widen above, never by the column write: the
    # study-field update allowlist omits it.
    fields = {name: getattr(body, name) for name in named - {"data_type"}}
    if not fields:
        reread_row = await fetch_study_field(conn, spec=spec, idx=study_field_idx)
        updated_row = require_locked_study_field_row(
            reread_row, spec=spec, study_field_idx=study_field_idx
        )
        return map_study_field_row(updated_row, spec=spec, response_model=response_model)

    try:
        updated_row = await update_study_field(conn, spec=spec, idx=study_field_idx, fields=fields)
    except asyncpg.UniqueViolationError as exc:
        if classify_unique_in_study_violation(exc, spec=spec) is (
            UniqueInStudyViolation.DUPLICATE_VALUE
        ):
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{noun} field {row['display_name']!r} cannot be made unique within"
                    f" this study: two or more of its {noun}s already share a value"
                ),
            )
        raise_for_unique_violation(
            exc,
            constraint_messages={
                spec.study_field_display_name_unique_constraint: (
                    f"a {noun} field of that name already exists on this study"
                )
            },
            generic=f"violates a uniqueness constraint on {noun} field",
        )
    except asyncpg.CheckViolationError as exc:
        if classify_unique_in_study_violation(exc, spec=spec) is (
            UniqueInStudyViolation.MISSING_VALUE_MARKER
        ):
            raise HTTPException(
                status_code=422,
                detail=(
                    f"{noun} field {row['display_name']!r} cannot be made unique within"
                    f" this study: one of its {noun}s carries a missing-value marker"
                ),
            )
        raise_generic_check_violation(noun)
    except asyncpg.RaiseError:
        # Publication freezes a field's uniqueness policy, in both directions:
        # the conservative default while nothing publishes yet; see associated
        # issue for details. Every other P0001 raiser on these metadata tables
        # is scoped to the key and value columns, so a RaiseError on this
        # policy-only write is the publication lock and nothing else. A widen's
        # own refusals never reach here, being answered where the widen runs,
        # and the propagation trigger's refusal carries SQLSTATE 55000 to stay
        # out of this branch.
        raise HTTPException(
            status_code=409,
            detail=(
                f"{noun} field {row['display_name']!r} cannot change its uniqueness"
                f" policy: one or more of its {noun}s has been published"
            ),
        )
    except asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError:
        # The propagation either could not get the metadata table quiet within
        # the bound, or was picked by the database to break a tie with a write
        # already holding it.
        raise_transient_retry(
            f"{noun} field {row['display_name']!r} could not change its uniqueness"
            " policy: metadata writes are in flight; re-issue the request to retry"
        )

    updated_row = require_locked_study_field_row(
        updated_row, spec=spec, study_field_idx=study_field_idx
    )
    return map_study_field_row(updated_row, spec=spec, response_model=response_model)


def map_study_field_row[T: SampleStudyFieldResponse](
    row: asyncpg.Record,
    *,
    spec: EntityMetadataSpec,
    response_model: type[T],
) -> T:
    """Shape one {entity}_study_field row into response_model.

    Every column but the two idx fields is named identically on the wire and
    passes straight through. The two idx fields — the row's own, which arrives
    as `idx`, and the global link, which arrives under its entity-specific SQL
    column — are each moved to whichever entity-qualified spelling
    response_model declares, whether or not that differs from the column name.
    """
    payload = dict(row)
    payload[field_wire_name(response_model, STUDY_FIELD_IDX_ATTR)] = payload.pop("idx")
    payload[field_wire_name(response_model, GLOBAL_FIELD_IDX_ATTR)] = payload.pop(
        spec.study_field_global_fk_column
    )
    validated = response_model.model_validate(payload)
    return validated


# same-pattern-ok: registry sibling of map_study_field_row; kept separate so each
# response model is bound to the idx field it actually declares, which a shared
# idx-attr parameter would stop enforcing
def map_global_field_row[T: SampleGlobalFieldResponse](
    row: asyncpg.Record,
    *,
    response_model: type[T],
) -> T:
    """Shape one {entity}_global_field row into response_model.

    Every column but the row's own idx is named identically on the wire, so
    only that one key is renamed — to whichever entity-qualified spelling
    response_model declares for it.
    """
    payload = dict(row)
    payload[field_wire_name(response_model, GLOBAL_FIELD_IDX_ATTR)] = payload.pop("idx")
    validated = response_model.model_validate(payload)
    return validated


GLOBAL_FIELD_TERMS_RESPONSES = error_responses(404, 409) | {
    409: error_response(409)
    | {
        "description": (
            "The field's terms cannot be listed; detail is {detail, reason}, reason"
            f" one of {', '.join(r.value for r in GlobalFieldTermsRefusal)}"
        )
    }
}


async def read_global_field_terms(
    snapshot: TxConnFactory, *, spec: EntityMetadataSpec, internal_name: str
) -> list[TerminologyTermResponse]:
    """Read a global field's terms in one snapshot; map not-found to 404 and a
    refusal to 409 `{detail, reason}`. A field that is not terminology-typed gets
    the unknown-field 404, so the 404 does not tell an anonymous caller whether a
    field exists with another data type."""
    try:
        async with snapshot() as conn:
            rows = await fetch_global_field_terms(conn, spec=spec, internal_name=internal_name)
    except TerminologyGlobalFieldNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except GlobalFieldTermsRefused as exc:
        raise HTTPException(
            status_code=409, detail={"detail": str(exc), "reason": exc.reason.value}
        ) from exc
    return [TerminologyTermResponse.model_validate(dict(r)) for r in rows]


def raise_for_unique_violation(
    exc: asyncpg.UniqueViolationError,
    *,
    constraint_messages: dict[str, str],
    generic: str,
) -> None:
    """Translate a UNIQUE-constraint violation into a 409 response.

    Looks up `exc.constraint_name` against `constraint_messages`; an
    unknown name yields `generic` as the detail. Never returns; always
    raises HTTPException.
    """
    detail = constraint_messages.get(exc.constraint_name, generic)
    raise HTTPException(status_code=409, detail=detail)


async def resolve_metadata_checklist_idx(
    conn: asyncpg.Connection,
    name: str | None,
) -> int | None:
    """Resolve a caller-supplied checklist name to its idx for a write.

    None passes through as None. An unknown name is mapped to a 422 so
    every create/patch surface reports it identically rather than letting
    it surface as a downstream FK violation.
    """
    try:
        return await fetch_metadata_checklist_idx_by_name(conn, name)
    except MetadataChecklistUnknownError as exc:
        # The identifier is a name because this resolves by name; the detail
        # says so. A lookup that raises with an idx needs its own message.
        raise HTTPException(
            status_code=422,
            detail=f"metadata_checklist_name {exc.identifier!r} does not reference an existing checklist",  # noqa: E501
        )


def etag_for_updated_at(updated_at: datetime) -> str:
    """Build the quoted ETag header value from a row's updated_at timestamp.

    The surrounding double-quotes are required by RFC 7232's entity-tag
    grammar — the on-the-wire value is `"<iso8601>"`, not `<iso8601>`.
    The inner ISO 8601 timestamp is opaque to clients; only its
    byte-for-byte equality with a subsequent If-Match header matters.
    """
    return f'"{updated_at.isoformat()}"'


def representation_etag(updated_at: datetime, metadata_last_change: datetime | None) -> str:
    """The ETag of a sample read: the later of its record's own updated_at
    and `metadata_last_change`, the latest updated_at among the metadata
    values the read returns (`_sample_helpers.fetch_visible_metadata_last_change`).

    What moves it, and what does not, is in docs/architecture/data-model.md,
    "Metadata visibility tiers".
    """
    if metadata_last_change is None:
        return etag_for_updated_at(updated_at)
    return etag_for_updated_at(max(updated_at, metadata_last_change))


def require_if_match(if_match: str | None) -> str:
    """Raise 428 when the caller did not send an If-Match header.

    All patching requires optimistic-concurrency control; routing
    the 428 through this helper keeps the wording identical."""
    if if_match is None:
        raise HTTPException(status_code=428, detail="If-Match header required")
    return if_match


def require_etag_match(
    row: asyncpg.Record | None,
    *,
    if_match: str,
    label: str,
    row_idx: int,
    metadata_last_change: datetime | None = None,
) -> None:
    """Run the post-FOR-UPDATE-preflight 404 / 412 checks for a PATCH route.

    Called after `fetch_<entity>(conn, idx, lock="update")` to fold
    "row absent (404)" and "ETag stale (412)" into one site so every
    PATCH endpoint emits the same wording. `label` is the entity noun
    embedded in the 404 detail (e.g. "study", "biosample"). The row's ETag is
    `representation_etag` over its updated_at and `metadata_last_change`,
    which is None when the GET returns no metadata.
    """
    if row is None:
        raise HTTPException(status_code=404, detail=resource_not_found_detail(label, row_idx))
    if if_match != representation_etag(row["updated_at"], metadata_last_change):
        raise HTTPException(status_code=412, detail="If-Match did not match")


def require_locked_study_field_row(
    row: asyncpg.Record | None,
    *,
    spec: EntityMetadataSpec,
    study_field_idx: int,
) -> asyncpg.Record:
    """Return the row, refusing the None a row held under a lock cannot be.

    A re-read of a row locked to commit earlier in the same transaction comes
    back None only under corruption, so it is raised on by name here rather
    than mapped to an answer or left to fail shapelessly further down.
    """
    if row is None:
        raise RuntimeError(
            f"{spec.study_field_table} idx={study_field_idx} vanished under its own lock"
        )
    return row


async def detail_for_slot_collision(
    conn: asyncpg.Connection,
    exc: SlotOccupiedError,
) -> str:
    """Build the HTTP-409 detail string for a metadata slot collision.

    Dispatches on the SlotOccupiedError subclass to produce a sub-case-
    specific message; both metadata-writing routes (biosample import,
    sequenced-sample create) call this so wording stays consistent
    across endpoints. Both the global-write and local-write paths route
    through this dispatcher: exc.global_field_idx is non-None for the
    global path and None for the local path, selecting the slot
    identifier embedded in the message. For the missing-reason sub-case
    the helper resolves the missing_value_reason row's name with one
    extra SELECT against the spec-known table — actionability over
    terseness, so the caller learns what reason occupies the slot.

    Returns the bare string; the caller wraps it in HTTPException with
    status 409. Per the project decision, all six sub-cases return 409
    (Conflict). Contributing study idx is surfaced so callers can
    correlate; study name is intentionally not joined (caller may not
    have read access to that study).
    """
    # The same/different subclasses cover typed-vs-typed,
    # missing-vs-missing, and terminology-vs-terminology equality; the
    # attempted_value's kind selects the wording noun per branch via
    # _attempted_label.
    what = _attempted_label(exc.attempted_value)
    # Slot identifier: global path is keyed by global_field_idx, local
    # path by the entity-scoped study_field_idx. The non-None-ness of
    # exc.global_field_idx discriminates without a separate flag.
    slot_id = (
        f"global_field_idx={exc.global_field_idx}"
        if exc.global_field_idx is not None
        else f"{exc.entity_kind}_study_field_idx={exc.study_field_idx}"
    )
    # Where the occupied slot sits — field, entity, and slot identifier. Every
    # branch below names it, so it is rendered once here.
    slot_location = (
        f"field {exc.display_name!r} on {exc.entity_kind}_idx={exc.entity_idx} ({slot_id})"
    )
    # Match on the concrete subclass to pick the right wording. The
    # generic SlotOccupiedError fallback covers any future subclass
    # added without a wording branch here; reading the catch-all
    # message in production points the maintainer at this dispatch.
    if isinstance(exc, DuplicateValueSameStudyError):
        return (
            f"your study already wrote this same {what} for {slot_location}; no new row was created"
        )
    if isinstance(exc, ConflictingValueSameStudyError):
        return (
            f"your study previously wrote a different {what} for {slot_location};"
            f" correct it via PATCH or DELETE+INSERT, not INSERT"
        )
    if isinstance(exc, DuplicateValueDifferentStudyError):
        return (
            f"the {what} you attempted is already present for {slot_location},"
            f" contributed by study_idx={exc.contributing_study_idx}; your study does"
            f" not own the row"
        )
    if isinstance(exc, ConflictingValueDifferentStudyError):
        return (
            f"another study (study_idx={exc.contributing_study_idx}) has"
            f" written a different {what} for {slot_location};"
            f" the global field's canonical value is in dispute"
        )
    if isinstance(exc, SlotOccupiedByMissingReasonError):
        # One extra SELECT to resolve the human-readable reason name so the
        # caller knows what reason occupies the slot; the missing_value_reason
        # table is shared across all entity kinds (no spec dispatch needed).
        # existing_missing_reason_idx is non-None whenever this subclass fires
        # (the diagnose path only constructs it when the missing-reason FK is
        # populated); the assert documents the invariant for asyncpg's binder.
        assert exc.existing_missing_reason_idx is not None
        reason_name = await conn.fetchval(
            "SELECT name FROM qiita.missing_value_reason WHERE idx = $1",
            exc.existing_missing_reason_idx,
        )
        return (
            f"the value for {slot_location} is"
            f" recorded as intentionally missing (reason: {reason_name});"
            f" the missing-reason row must be deleted before a typed"
            f" value can be written"
        )
    if isinstance(exc, SlotOccupiedByTypedValueError):
        # Existing typed value travels on the exception payload — no DB
        # roundtrip needed for str/Decimal/date. A terminology-term slot
        # carries an int FK (qiita.terminology_term.idx); resolve it to
        # the human-readable term_id + label with one extra SELECT so the
        # caller sees what term occupies the slot rather than a bare idx.
        # str values render via repr() (quoting distinguishes "123" from 123);
        # Decimal / date render via str() so the body shows "1.5" / "2024-01-02"
        # instead of "Decimal('1.5')" / "datetime.date(2024, 1, 2)".
        if isinstance(exc.existing_value, int) and not isinstance(exc.existing_value, bool):
            term_row = await conn.fetchrow(
                "SELECT term_id, label FROM qiita.terminology_term WHERE idx = $1",
                exc.existing_value,
            )
            rendered_existing = (
                f"terminology term {term_row['term_id']!r} ({term_row['label']!r})"
                if term_row is not None
                else f"terminology_term_idx={exc.existing_value}"
            )
        elif isinstance(exc.existing_value, str):
            rendered_existing = repr(exc.existing_value)
        else:
            rendered_existing = str(exc.existing_value)
        return (
            f"the value for {slot_location} is"
            f" already recorded as a typed value ({rendered_existing});"
            f" the typed row must be deleted before a missing-reason"
            f" marker can be written"
        )
    # Fallback: an unrecognized subclass means the exception hierarchy
    # grew without the dispatch above being extended. Surface a generic
    # message rather than crashing the route; the maintainer can find
    # the missing branch via this string.
    return (
        f"{exc.entity_kind}_metadata slot for {exc.display_name!r} is"
        f" already occupied (entity_idx={exc.entity_idx}, {slot_id})"
    )


def parse_kv_detail(detail: str | None) -> dict[str, str]:
    """Parse a Postgres error ``DETAIL`` of comma-separated ``key=value`` pairs.

    A trigger that needs to hand structured data to a route puts it in
    the error's DETAIL field as ``k1=v1, k2=v2`` rather than embedding it
    in the human-readable MESSAGE: regex-parsing MESSAGE for data couples
    route code to migration string literals and breaks silently when the
    wording is edited. Chunks without an ``=`` are skipped; a None or
    empty detail yields an empty dict.

    Splitting is on a bare ``,`` — values must be comma-free (the current
    callers emit integers and schema identifiers, both safe). A value
    that can contain a comma needs a different encoding.
    """
    fields: dict[str, str] = {}
    if not detail:
        return fields
    for chunk in detail.split(","):
        key, sep, value = chunk.partition("=")
        if sep:
            fields[key.strip()] = value.strip()
    return fields


def detail_for_biosample_link_rejection(detail_fields: dict[str, str]) -> str:
    """Build the HTTP-422 detail for a rejected prep_sample_to_study link.

    Takes the already-parsed DETAIL fields (see parse_kv_detail) emitted
    by the prep_sample_to_study_reject_without_biosample_link trigger in
    db/migrations/20260501000011_prep_sample.sql. That trigger fires once
    per link row the sequenced-sample composer inserts — a primary study
    plus zero or more secondaries — so "the requested study" is ambiguous
    when a body lists several; this helper names the exact study that
    lacks a biosample link. Missing keys degrade to ``?`` so a trigger
    that ever stops emitting DETAIL produces a vague message instead of
    crashing the route.
    """
    study_idx = detail_fields.get("study_idx", "?")
    biosample_idx = detail_fields.get("biosample_idx", "?")
    return (
        f"prep_sample cannot be linked to study_idx={study_idx}:"
        f" biosample_idx={biosample_idx} is not linked to that study"
        " (or the link is retired)"
    )


# Retry-After is advisory, and this is a floor rather than an estimate: it
# says the caller may come straight back, not that the way will be clear when
# they do. Some conditions answered through raise_transient_retry are already
# over by the time the answer is written; a wait that ran out against a bulk
# import is not, and that caller pays for a further attempt or two rather than
# being held here. Sent as a string because that is the on-the-wire header
# value.
_TRANSIENT_RETRY_AFTER = "1"

# A lock wait past a statement's timeout, or the pool's, surfaces as either of these.
LOCK_WAIT_ERRORS = (TimeoutError, asyncpg.QueryCanceledError)

# `sequenced_sample._ROSTER_LOCK_WAIT_TIMEOUT_S` says what bounds it.
_STUDY_HOLD_TIMEOUT_S = 3.0


def raise_transient_retry(detail: str) -> NoReturn:
    """Answer a transient condition the identical request can retry.

    Every caller states its own cause in `detail`; the status and the
    Retry-After hint are decided here so they cannot drift between the
    endpoints that answer for the same class of condition. 503 (transient),
    not 409 (the state is not actually in conflict) and not 500 (the request
    was not wrong and will likely succeed as sent).

    A deadlock reaching here is one the database chose to break, from whatever
    lock ordering produced it; nothing the losing transaction attempted was
    written, and the tie does not recur on its own.

    Never returns; always raises HTTPException.
    """
    raise HTTPException(
        status_code=503,
        detail=detail,
        headers={"Retry-After": _TRANSIENT_RETRY_AFTER},
    )


async def hold_studies_or_503(conn: asyncpg.Connection, study_idxs: Collection[int]) -> set[int]:
    """`hold_studies`, answering a wait that runs out with a retryable 503."""
    try:
        return await hold_studies(conn, study_idxs, timeout=_STUDY_HOLD_TIMEOUT_S)
    except LOCK_WAIT_ERRORS:
        raise_transient_retry(
            "another request is changing a study that this one uses; nothing was stored —"
            " resubmit the identical request"
        )


async def hold_study_as_admin(
    conn: asyncpg.Connection,
    study_idx: int,
    *,
    caller: Principal,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> CallerMetadataTiers:
    """Hold the study and check that the caller has admin on it, for a transaction that
    goes on to create something in it. Returns the caller's tiers.

    The route's dependencies check both before the transaction, and a transfer or a
    delete of the study may have committed since. Taken first, it leaves two orders:
    a transfer waits for this transaction, or this waits for the transfer and checks the
    access that it left. 404 when the study is gone, 403 when the caller no longer has
    admin.

    A revoke or a tier change by another admin is not held off. The tiers are read
    before the check, so that one committing between the two is a 403, not tiers below
    the admin that an import requires (`require_tiers_read_every_value`)."""
    if not await hold_studies_or_503(conn, [study_idx]):
        raise HTTPException(status_code=404, detail=resource_not_found_detail("study", study_idx))
    tiers = await caller_metadata_tiers(conn, caller)
    await require_caller_has_admin_on_all_studies(
        conn, caller=caller, study_idxs=[study_idx], bypass_role=bypass_role
    )
    return tiers


def raise_all_or_nothing_failure(
    problems: list[RequestItemProblem], *, item_count: int, outcome: str
) -> NoReturn:
    """Refuse the whole request with a 422 whose `detail` is an
    `AllOrNothingFailure` listing every one of `problems`, summarized as
    "<items with a problem> of <item_count> <outcome>".

    `problems` must not be empty; an item with several problems is counted once.
    """
    failing_item_count = len({problem.item_id for problem in problems})
    failure = AllOrNothingFailure(
        message=f"{failing_item_count} of {item_count} {outcome}", problems=problems
    )
    raise HTTPException(status_code=422, detail=failure.model_dump(mode="json"))


# `refuse_placement_processing`'s `why`, for the routes that read or write the
# per-sample gate (`qiita.assembly_sample`), which a placement has none of.
PLACEMENT_HAS_NO_GATE = "it has no per-sample gate"


async def refuse_placement_processing(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, processing_idx: int, *, why: str
) -> asyncpg.Record | None:
    """`processing_idx`'s qiita.processing row, or None when no row exists. 422 when
    the row is a placement's (`PLACEMENT_PROCESSING_WORKFLOW`); `why` says what the
    route cannot do with one."""
    row = await fetch_processing_by_idx(pool_or_conn, processing_idx)
    if row is not None and row["workflow"] == PLACEMENT_PROCESSING_WORKFLOW:
        raise HTTPException(
            status_code=422, detail=f"processing {processing_idx} is a placement; {why}"
        )
    return row


async def refuse_grouping_a_placement(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    kind: DefinitionKind,
    definition_idxs: Iterable[int],
) -> None:
    """422 when a processing among `definition_idxs` is a placement's
    (`PLACEMENT_PROCESSING_WORKFLOW`). Placements are not grouped by output equivalence:
    the definition-similarity rules and comparison scopes are written for assembly and
    amplicon runs."""
    if kind is not DefinitionKind.PROCESSING:
        return
    for idx in definition_idxs:
        await refuse_placement_processing(
            pool_or_conn, idx, why="placements are not grouped by output equivalence"
        )


def equivalence_refused_http(exc: EquivalenceRefused) -> HTTPException:
    """409 for a refusal by the definition-similarity rules: the message, the
    `OutputEquivalenceRefusal` code, and the output equivalences the refusal names."""
    return HTTPException(
        status_code=409,
        detail={
            "detail": str(exc),
            "reason": exc.reason.value,
            "output_equivalence_idx": exc.output_equivalence_idx,
        },
    )


def live_work_http(exc: AlignmentHasLiveWork | MaskHasLiveWork) -> HTTPException:
    """409 for a deprecation refused while work tickets under the definition are
    unfinished, shaped as `equivalence_refused_http`'s is: the message, the
    `DeprecationRefusal` code, and the tickets."""
    return HTTPException(
        status_code=409,
        detail={
            "detail": str(exc),
            "reason": DeprecationRefusal.LIVE_WORK.value,
            "work_ticket_idx": exc.work_ticket_idxs,
        },
    )


def raise_for_transient_write_race(exc: TransientWriteRaceError) -> None:
    """Translate a lost write race into a 503 retry response.

    The occupant that triggered the unique violation was concurrently
    deleted before it could be diagnosed, so the slot is free again and the
    same request will succeed on resubmission.

    Never returns; always raises HTTPException.
    """
    raise_transient_retry(
        f"a concurrent delete raced your {exc.row_label} write"
        f" ({exc.slot_summary}); the slot is now free —"
        f" resubmit the identical request"
    )


async def resolve_natural_keys(
    *,
    values: list[str],
    fetcher: Callable[..., Awaitable[dict[str, int]]],
    return_key: LookupReturnKey,
    export_ids_from: tuple[asyncpg.Connection, EntityKind] | None = None,
) -> NaturalKeyLookupResponse:
    """Dedup `values` in input order and resolve survivors via
    `fetcher(values=...)`.

    The caller supplies `fetcher` already bound to its pool or connection and
    any per-key SQL details so this helper stays table-agnostic. `missing` is
    the input-order deduped list of values that did not resolve.

    `return_key` names what each resolved value maps to. Under
    `export_entity_id`, `export_ids_from` must give the connection that `fetcher`
    reads through and the kind of entity that it returns idxs of, and each idx is
    replaced by that entity's `export_entity_id`.
    """
    # Dedup while preserving input order so `missing` is deterministic.
    dedup_ordered: list[str] = []
    seen: set[str] = set()
    for v in values:
        if v in seen:
            continue
        seen.add(v)
        dedup_ordered.append(v)

    resolved_idxs = await fetcher(values=dedup_ordered)
    missing = [v for v in dedup_ordered if v not in resolved_idxs]

    # Map each resolved value to the identifier that return_key names
    resolved: dict[str, int | str]
    if return_key == IDX_KEY:
        resolved = dict(resolved_idxs)
    elif return_key == EXPORT_ENTITY_ID:
        if export_ids_from is None:
            raise ValueError("return_key export_entity_id needs export_ids_from")
        # Swap each idx for its export_entity_id in one read of the resolved idxs
        conn, kind = export_ids_from
        export_id_by_idx = await fetch_export_entity_ids_by_idx(
            conn, kind=kind, idxs=list(resolved_idxs.values())
        )
        resolved = {value: export_id_by_idx[idx] for value, idx in resolved_idxs.items()}
    else:
        raise ValueError(f"unknown return_key {return_key!r}")

    lookup_response = NaturalKeyLookupResponse(resolved=resolved, missing=missing)
    return lookup_response


def gate_roster_narrowing_idx(caller: HumanUser) -> int | None:
    """The principal_idx a gate-roster read narrows its sample set to, or None for
    a caller who sees every sample.

    wet_lab_admin and above bypass the per-study check on the submission side
    (`_check_prep_sample_study_access`), and bypass it here on the same threshold,
    so a caller who can submit against a sample can also discover the mask that
    filtered it and the run that assembled it.

    Shared by every roster over a per-(identity, prep_sample) gate — the mask
    reads and the processing reads — because two thresholds over the same sample
    set would be two answers to "may I see this sample".
    """
    if caller.has_role_at_least(SystemRole.WET_LAB_ADMIN):
        return None
    return caller.principal_idx


# Hard cap on a per-(identity, prep_sample) gate roster: the /mask-definition and
# /processing rosters and the /assembly export roster, each bounded by the number of
# prep_samples one mask config or one assembly run was applied to. The first two return
# `truncated` above it; the export roster refuses instead, because its caller writes one
# file set from the whole roster.
GATE_ROSTER_HARD_CAP = 100_000


MSG_MASK_NOT_FOUND = "Mask definition not found"


async def mint_mask_handles(
    pool: asyncpg.Pool,
    mask_idxs: Iterable[int],
    *,
    caller: HumanUser,
    include_deprecated: bool,
    while_reading: str,
) -> dict[int, str]:
    """mask_idx -> its public handle (`QP<n>`), minted (idempotently) for each mask
    that a read came from, for a read that hands out no `QM` under them. Each mint
    is its own short transaction (`mint_exported_mask_processing`); a mask deprecated
    or deleted since the read's snapshot is a 409 naming `while_reading`. A 409 on a
    later mask leaves the earlier masks' handles minted, and a retry reuses them.
    Each caller states where it runs this relative to its own refusals."""
    handles: dict[int, str] = {}
    for m in sorted(set(mask_idxs)):
        try:
            async with pool.acquire() as conn, conn.transaction():
                row = await mint_exported_mask_processing(
                    conn,
                    mask_idx=m,
                    created_by_idx=caller.principal_idx,
                    include_deprecated=include_deprecated,
                )
        except (MaskDefinitionNotFound, MaskDefinitionDeprecated) as exc:
            raise HTTPException(
                status_code=409,
                detail=f"mask {m} changed while {while_reading}; retry: {exc}",
            ) from exc
        handles[m] = row["export_processing_id"]
    return handles


def sign_read_masked_ticket(
    *,
    prep_sample_idx: int,
    mask_idx: int,
    signing_key: bytes,
    columns: list[str] | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    decisions: DecisionProvenance | None = None,
) -> DoGetTicketResponse:
    """A route's `read_masked` DoGet ticket (`auth.tickets.sign_read_masked`), at the
    route's own TTL. What the signer refuses, a non-positive idx or an unknown or
    repeated column, is a 422."""
    try:
        ticket_bytes = sign_read_masked(
            prep_sample_idx=prep_sample_idx,
            mask_idx=mask_idx,
            columns=columns,
            secret=signing_key,
            ttl_seconds=ttl_seconds,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return DoGetTicketResponse(ticket=base64.b64encode(ticket_bytes).decode(), decisions=decisions)


def cap_rows[T](rows: list[T], cap: int) -> tuple[list[T], bool]:
    """Split a `cap + 1` fetch into `(rows, truncated)`.

    A capped route over-fetches by one row, so a length strictly greater than
    `cap` means the underlying set is larger than the page. Returns the rows
    sliced back to `cap` and whether the slice dropped anything. Read one row
    short of `cap + 1` and `truncated` is False on a set that is in fact larger.

    **This is the posture for a LISTING**, where a short answer is still a usable
    answer and `truncated` tells the caller to narrow. A read whose result is
    consumed as a JOIN key — a lookup table — must not use it: a silently short
    lookup makes the caller's derived artifact *wrong* rather than partial, and
    nobody checks `truncated` on a map. Those refuse instead (413 naming the real
    size); `routes/reference.py`'s genome map is the worked example.
    """
    if len(rows) > cap:
        return rows[:cap], True
    return rows, False


def build_idxs_list_response(
    idxs: list[int], *, cap: int, caller_system_role: str
) -> IdxsListResponse:
    """Build the capped IdxsListResponse envelope.

    `idxs` is the already-fetched list; callers fetch `cap + 1` rows so a
    length strictly greater than `cap` signals the underlying set overflowed.
    Slices back to `cap` and sets `truncated` accordingly, centralizing the
    fetch-cap-plus-one / slice / envelope shaping in one place.
    """
    kept, truncated = cap_rows(idxs, cap)
    return IdxsListResponse(
        idxs=kept,
        count=len(kept),
        truncated=truncated,
        caller_system_role=caller_system_role,
    )


def build_study_list_response(
    rows: list[asyncpg.Record],
    *,
    caller_system_role: SystemRole,
    record_views: Mapping[int, StudyRecordView] | None,
) -> StudyListResponse:
    """Build a sample's capped StudyListResponse from
    `fetch_active_studies_for_entity` rows, fetched with
    `limit=SAMPLE_STUDIES_HARD_CAP + 1`. `record_views` gives each study's
    `study_record_view`, or is None when the caller reads every study in full.
    A study at the public view is a `StudyListPublicItem`, without its study_idx."""
    kept, truncated = cap_rows(rows, SAMPLE_STUDIES_HARD_CAP)
    studies: list[StudyListItem | StudyListPublicItem] = []
    for row in kept:
        view = StudyRecordView.FULL if record_views is None else record_views[row["idx"]]
        fields = {
            **dict(row),
            "export_entity_id": require_export_entity_id(row, kind=EntityKind.STUDY),
            "record_view": view,
        }
        if view is StudyRecordView.PUBLIC:
            studies.append(StudyListPublicItem.model_validate(fields))
        else:
            studies.append(StudyListItem.model_validate({**fields, "study_idx": row["idx"]}))
    return StudyListResponse(
        studies=studies,
        count=len(studies),
        truncated=truncated,
        caller_system_role=caller_system_role,
    )


def sees_resolution_tickets(caller: HumanUser) -> bool:
    """Whether a route returns `SampleResolution.work_ticket_idx` to this caller: a
    system_admin only. The ticket a prep_sample waits on may be another principal's
    block ticket, covering other studies' prep_samples, so it is not the caller's to see
    even when every prep_sample it names is."""
    return caller.has_role(SystemRole.SYSTEM_ADMIN)


def resolution_body(resolution: SampleResolution, caller: HumanUser) -> dict:
    """A resolution's JSON body for this caller: without `work_ticket_idx` unless
    `sees_resolution_tickets`."""
    exclude = None if sees_resolution_tickets(caller) else {"work_ticket_idx"}
    return resolution.model_dump(mode="json", exclude=exclude)


async def load_groups_as_of(conn: asyncpg.Connection, as_of_event: str | None) -> Groups:
    """`load_groups` for a route that takes `as_of_event`: 422 when the token names no
    decision set (`decision_set.DecisionSetUnknown`)."""
    try:
        return await load_groups(conn, as_of_event=as_of_event)
    except DecisionSetUnknown as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def require_known_decision_set(pool: asyncpg.Pool, as_of_event: str | None) -> None:
    """422 when `as_of_event` names no decision set, for a route whose read may form
    no group, so an unknown token is refused whichever read runs."""
    if as_of_event is None:
        return
    async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        try:
            await load_decision_set(conn, as_of_event)
        except DecisionSetUnknown as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

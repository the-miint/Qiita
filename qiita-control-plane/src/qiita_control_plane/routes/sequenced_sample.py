"""Sequenced-sample routes.

Three routers live here: a run-scoped one (prefix=/sequencing-run) for the
per-item import composer and the list reads scoped to a run or one of its
pools, a study-scoped one (prefix=/study) for operations authorized on a
study, and a sequenced-sample-scoped one (prefix=/sequenced-sample) for
single-resource access to the combined sequenced_sample + supertype
prep_sample row.

Every write handler gates on caller scope (Scope.PREP_SAMPLE_WRITE) plus
require_complete_profile (humans-only); the import composer adds
caller-creator semantics on the path's `sequenced_pool` (via
`require_caller_owns_pool()`) and per-study ADMIN access across every study
listed in the body (via `caller_tiers_with_admin_on`), both with
a wet_lab_admin+ bypass. The run-scoped and single-resource reads gate on
Scope.PREP_SAMPLE_READ + wet_lab_admin role unconditionally; the study-scoped
reads require the study to exist and viewer access to it, or the wet_lab_admin
or system_admin role, as the biosample reads do. All handlers delegate
their DB work to the sibling repository modules.
"""

import logging
import sqlite3
from datetime import datetime
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from pydantic import Field
from qiita_common.api_paths import (
    PATH_SEQUENCED_POOL_BY_STUDY,
    PATH_SEQUENCED_SAMPLE_BY_IDX,
    PATH_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX,
    PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION,
    PATH_SEQUENCED_SAMPLE_FROM_RUN,
    PATH_SEQUENCED_SAMPLE_LIST_BY_POOL,
    PATH_SEQUENCED_SAMPLE_LIST_BY_RUN,
    PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL,
    PATH_SEQUENCED_SAMPLE_LIST_BY_STUDY,
    PATH_SEQUENCED_SAMPLE_METADATA_BY_STUDY,
    PATH_SEQUENCED_SAMPLE_PREFIX,
    PATH_SEQUENCING_RUN_PREFIX,
    PATH_STUDY_PREFIX,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    IdxsListResponse,
    MetadataChecklistRef,
    MetadataEntry,
    SampleFieldExceptionPutRequest,
    SampleFieldExceptionResponse,
    SampleMetadataWriteRequest,
    SampleMetadataWriteResponse,
    SequencedSampleCreateRequest,
    SequencedSampleCreateResponse,
    SequencedSampleListItem,
    SequencedSampleListResponse,
    SequencedSamplePatchRequest,
    SequencedSampleResponse,
    StudyScopedSequencedSampleResponse,
    StudySequencedPoolListResponse,
    StudySequencedPoolSummary,
    Tier,
    WorkTicketState,
)

from ..auth.guards import (
    METADATA_BYPASS_ROLE,
    caller_metadata_tiers,
    caller_tiers_with_admin_on,
    require_caller_owns_pool,
    require_complete_profile,
    require_eligible_owner,
    require_human,
    require_role_at_least,
    require_scope,
    require_sequenced_pool_in_run,
    require_sequencing_run_exists,
    require_study_access,
    require_study_exists,
    resource_not_found_detail,
)
from ..auth.principal import HumanUser, Principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory, get_tx_conn_factory
from ..ena_import.registration import (
    download_ticket_has_live_job,
    download_ticket_read_roster,
    fetch_pool_download_ticket,
)
from ..error_responses import error_responses
from ..host_filter_resolver import resolve_host_filter_many
from ..preflight import (
    PacbioProtocol,
    open_blob,
    pacbio_protocol_by_sample_idx,
)
from ..repositories._sample_helpers import (
    fetch_global_metadata,
    fetch_visible_metadata_last_change,
)
from ..repositories.prep_sample import RetiredBiosampleError
from ..repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from ..repositories.sequence_range import fetch_sequence_range_by_prep_sample_idx
from ..repositories.sequenced_sample import (
    fetch_sequenced_pool_samples,
    fetch_sequenced_pools_for_study,
    fetch_sequenced_sample_idxs_for_run,
    fetch_sequenced_sample_idxs_for_study,
    fetch_sequenced_sample_pool_and_run,
    fetch_sequenced_sample_with_prep_sample,
    fetch_sequenced_samples_for_run,
    import_sequenced_prep_sample,
    update_sequenced_sample,
)
from ..repositories.sequencing_run import (
    fetch_sequenced_pool_preflight,
    fetch_sequencing_run_platform,
    lock_sequencing_run,
)
from ._field_exception import (
    delete_field_exception_or_raise,
    put_and_map_field_exception,
    read_and_map_field_exception,
)
from ._helpers import (
    GENERIC_FK_VIOLATION,
    LOCK_WAIT_ERRORS,
    SAMPLE_METADATA_WRITE_ERRORS,
    build_idxs_list_response,
    cap_rows,
    detail_for_biosample_link_rejection,
    hold_studies_or_503,
    metadata_entries_from_rows,
    parse_kv_detail,
    raise_http_for_sample_metadata_write_error,
    raise_transient_retry,
    read_study_scoped_entity,
    representation_etag,
    resolve_and_write_study_scoped_metadata,
    resolve_metadata_checklist_idx,
)

router = APIRouter(prefix=PATH_SEQUENCING_RUN_PREFIX, tags=["sequenced-sample"])
study_scoped_router = APIRouter(prefix=PATH_STUDY_PREFIX, tags=["sequenced-sample"])
sequenced_sample_router = APIRouter(prefix=PATH_SEQUENCED_SAMPLE_PREFIX, tags=["sequenced-sample"])


_log = logging.getLogger(__name__)

_MSG_OWNER_NOT_ELIGIBLE = "owner is not eligible to own prep samples"

# Markers and message maps for the sequenced-sample composer's exception
# ladder. Constraint names pin to the migration; if either side changes the
# other must follow in lockstep.
#
# The biosample-link trigger tags its error DETAIL with `trigger=<this
# value>`; the route dispatches on that structured key, never on the
# human-readable message prose, so trigger wording edits cannot silently
# re-route the exception. The value is the DB function name in
# db/migrations/20260501000011_prep_sample.sql — renaming that function
# means updating both sites in lockstep.
_BIOSAMPLE_LINK_TRIGGER_NAME = "prep_sample_to_study_reject_without_biosample_link"

# The two ENA-accession rules, named because both the create and the PATCH
# constraint maps below key on them. The experiment rule is the trigger of
# this name, which raises a unique_violation naming it as the constraint.
_ENA_EXPERIMENT_ACCESSION_ONE_BIOSAMPLE = "sequenced_sample_ena_experiment_accession_one_biosample"
_ENA_RUN_ACCESSION_UNIQUE = "sequenced_sample_ena_run_accession_unique"

_SEQUENCED_SAMPLE_UNIQUE_MESSAGES: dict[str, str] = {
    "sequenced_sample_pool_item_id_unique": ("sequenced_pool_item_id already in use for this pool"),
    _ENA_EXPERIMENT_ACCESSION_ONE_BIOSAMPLE: (
        "ena_experiment_accession is held by a sequenced_sample of another biosample"
    ),
    _ENA_RUN_ACCESSION_UNIQUE: "ena_run_accession already in use",
    "prep_sample_metadata_unique_per_field": (
        "duplicate metadata entry for the same prep_sample_study_field"
    ),
}
_SEQUENCED_SAMPLE_FK_MESSAGES: dict[str, str] = {
    "prep_sample_biosample_idx_fkey": ("biosample_idx does not reference an existing biosample"),
    "prep_sample_prep_protocol_idx_fkey": (
        "prep_protocol_idx does not reference an existing prep protocol"
    ),
    "prep_sample_metadata_checklist_idx_fkey": (
        "metadata_checklist_idx does not reference an existing checklist"
    ),
    "sequenced_sample_sequenced_pool_idx_fkey": (
        "sequenced_pool_idx does not reference an existing sequenced_pool"
    ),
    "prep_sample_to_study_study_idx_fkey": ("study_idx does not reference an existing study"),
}
_GENERIC_SEQ_UNIQUE_VIOLATION = "conflicts with an existing prep_sample / sequenced_sample"

# Constraint names update_sequenced_sample can trip. Only the two ENA-accession
# rules appear because the subtype-only PATCH writes no FK column;
# their wording is selected from the create map so the two cannot drift.
# Unknown names fall back to the generic string on the matching exception path.
_SEQUENCED_SAMPLE_PATCH_UNIQUE_MESSAGES: dict[str, str] = {
    name: _SEQUENCED_SAMPLE_UNIQUE_MESSAGES[name]
    for name in (_ENA_EXPERIMENT_ACCESSION_ONE_BIOSAMPLE, _ENA_RUN_ACCESSION_UNIQUE)
}
_SEQUENCED_SAMPLE_GENERIC_UNIQUE_VIOLATION = "conflicts with an existing sequenced_sample"

# The create can wait `_helpers._STUDY_HOLD_TIMEOUT_S` for its studies and then this
# long for its run. The two together stay under the CLI's CLI_HTTP_TIMEOUT_SECONDS
# (10s), so that the 503 arrives before the client's own socket read times out.
_ROSTER_LOCK_WAIT_TIMEOUT_S = 5.0
_ROSTER_LOCK_RETRY_AFTER_S = str(int(_ROSTER_LOCK_WAIT_TIMEOUT_S))


async def _lock_run_or_503(conn: asyncpg.Connection, sequencing_run_idx: int) -> None:
    """`lock_sequencing_run` with the route wait; a timeout is a 503 with Retry-After."""
    try:
        await lock_sequencing_run(
            conn, sequencing_run_idx=sequencing_run_idx, timeout=_ROSTER_LOCK_WAIT_TIMEOUT_S
        )
    except LOCK_WAIT_ERRORS as exc:
        raise HTTPException(
            status_code=503,
            detail=(
                f"sequencing_run {sequencing_run_idx} is busy with an ENA import"
                " or roster read; retry shortly"
            ),
            headers={"Retry-After": _ROSTER_LOCK_RETRY_AFTER_S},
        ) from exc


async def _refuse_run_accession_change_once_staged(
    conn: asyncpg.Connection, *, row: asyncpg.Record, sequencing_run_idx: int
) -> None:
    """409 when changing this sequenced_sample's run accession could not reach the download:
    the roster was read, a live job holds it, or the stored reads would be reused."""
    pool_idx = row["sequenced_pool_idx"]
    ticket = await fetch_pool_download_ticket(conn, sequenced_pool_idx=pool_idx)
    if ticket is None:
        return
    state = ticket["work_ticket_state"]
    ticket_idx = ticket["work_ticket_idx"]
    old_run = row["ena_run_accession"] or "(none)"
    pool_ticket = f"sequenced_pool {pool_idx}'s latest download ticket {ticket_idx} is '{state}'"
    if download_ticket_read_roster(state):
        why = f"{pool_ticket}, so the download would keep run {old_run}"
    elif state == WorkTicketState.FAILED.value and await download_ticket_has_live_job(
        conn, work_ticket_idx=ticket_idx
    ):
        why = f"{pool_ticket} and its live download job holds run {old_run}"
    elif await fetch_sequence_range_by_prep_sample_idx(conn, row["prep_sample_idx"]) is not None:
        why = (
            f"its reads from run {old_run} already have a sequence_range, and a download"
            f" on sequenced_pool {pool_idx} (latest ticket {ticket_idx}, '{state}') reuses"
            " them rather than fetching the new run"
        )
    else:
        return
    raise HTTPException(
        status_code=409,
        detail=(
            f"sequenced_sample {row['idx']} cannot change ena_run_accession: {why}. Retire"
            f" prep_sample {row['prep_sample_idx']} and add the corrected run to a new"
            f" sequenced_pool on sequencing_run {sequencing_run_idx} with its own"
            " download-ena-study ticket."
        ),
    )


@router.post(
    PATH_SEQUENCED_SAMPLE_FROM_RUN,
    status_code=201,
    responses=error_responses(409, 503),
)
async def import_sequenced_sample_from_run(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    body: SequencedSampleCreateRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
    _owns_pool: None = Depends(require_caller_owns_pool()),
) -> SequencedSampleCreateResponse:
    """Create a sequenced prep_sample with study links and metadata, atomically.

    The composer write runs inside one connection-scoped transaction;
    composer-side validation errors and DB-level constraint / trigger
    violations are mapped to 422 / 409 with user-friendly detail
    strings; a retired biosample is a 409. Inside the transaction the route
    holds the body's studies, then checks admin access on them, so a forbidden
    study fails before the owner-eligibility lookup pulls more data.

    After the authz/state gates the route takes the sequencing_run advisory
    lock (`lock_sequencing_run`, validated against the path's run by the
    require_sequenced_pool_in_run dependency -- see its docstring for the
    other holders and the race it closes) and holds it until this
    transaction commits. Under that lock it refuses a pool whose latest
    download-ena-study ticket has read -- or is reading -- its run roster,
    with a 409 naming the pool, ticket, state, and run: a sample added after
    the roster read would be left out of the download. The proxy rationale
    for judging the read by the ticket's state lives in
    `download_ticket_read_roster`'s docstring. A wait for the studies or for
    the run that runs out answers 503 with Retry-After; the two together are
    bounded below the CLI's HTTP timeout.
    """
    async with tx() as conn:
        # As `hold_study_as_admin` does for one study, with a 422 for one that does not exist.
        study_idxs = [body.primary_study_idx, *body.secondary_study_idxs]
        held = await hold_studies_or_503(conn, study_idxs)
        tiers = await caller_tiers_with_admin_on(
            conn, caller=user, study_idxs=[idx for idx in study_idxs if idx in held]
        )
        missing_idx = next((idx for idx in study_idxs if idx not in held), None)
        if missing_idx is not None:
            raise HTTPException(
                status_code=422,
                detail=f"study_idx {missing_idx} does not reference an existing study",
            )

        # Owner eligibility pre-flight inside the transaction; collapses
        # every ineligibility case to one 422 and shares the lookup with
        # any future composers on the same connection.
        await require_eligible_owner(
            conn,
            candidate_idx=body.owner_idx,
            detail=_MSG_OWNER_NOT_ELIGIBLE,
        )

        # Resolve the checklist name to its idx before the write; an
        # unknown name surfaces as a clean 422 rather than an FK violation.
        metadata_checklist_idx = await resolve_metadata_checklist_idx(
            conn, body.metadata_checklist_name
        )

        await _lock_run_or_503(conn, sequencing_run_idx)
        pool_ticket = await fetch_pool_download_ticket(conn, sequenced_pool_idx=sequenced_pool_idx)
        roster_state = pool_ticket["work_ticket_state"] if pool_ticket is not None else None
        staged_ticket = pool_ticket if download_ticket_read_roster(roster_state) else None
        if staged_ticket is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"sequenced_pool {sequenced_pool_idx} cannot take a new sample: its"
                    f" latest download ticket {staged_ticket['work_ticket_idx']} is"
                    f" '{staged_ticket['work_ticket_state']}', so this sample would be left"
                    " out of that download. Add it to a new sequenced_pool on"
                    f" sequencing_run {sequencing_run_idx} and submit a download-ena-study"
                    " ticket for that pool."
                ),
            )

        # Map known composer-side errors and DB-level violations to user-
        # friendly responses. Typed catches first so their detail wins.
        try:
            result = await import_sequenced_prep_sample(
                conn,
                sequenced_pool_idx=sequenced_pool_idx,
                biosample_idx=body.biosample_idx,
                prep_protocol_idx=body.prep_protocol_idx,
                owner_idx=body.owner_idx,
                sequenced_pool_item_id=body.sequenced_pool_item_id,
                metadata=body.metadata,
                primary_study_idx=body.primary_study_idx,
                secondary_study_idxs=body.secondary_study_idxs,
                caller_idx=user.principal_idx,
                tiers=tiers,
                metadata_checklist_idx=metadata_checklist_idx,
                ena_experiment_accession=body.ena_experiment_accession,
                ena_run_accession=body.ena_run_accession,
                global_internal_names=body.global_internal_names,
            )
        except SAMPLE_METADATA_WRITE_ERRORS as exc:
            await raise_http_for_sample_metadata_write_error(
                conn, exc, spec=PREP_SAMPLE_METADATA_SPEC
            )
        except RetiredBiosampleError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except asyncpg.UniqueViolationError as exc:
            detail = _SEQUENCED_SAMPLE_UNIQUE_MESSAGES.get(
                exc.constraint_name, _GENERIC_SEQ_UNIQUE_VIOLATION
            )
            raise HTTPException(status_code=409, detail=detail)
        except asyncpg.ForeignKeyViolationError as exc:
            detail = _SEQUENCED_SAMPLE_FK_MESSAGES.get(exc.constraint_name, GENERIC_FK_VIOLATION)
            raise HTTPException(status_code=422, detail=detail)
        except asyncpg.RaiseError as exc:
            # The prep_sample_to_study_reject_without_biosample_link trigger
            # tags its error DETAIL with a `trigger` key plus the failing
            # study_idx / biosample_idx. Dispatch on the trigger key (never
            # on message prose); map our trigger to 422 naming the exact
            # study (a body may list a primary plus several secondaries)
            # and re-raise every other RaiseError.
            detail_fields = parse_kv_detail(exc.detail)
            if detail_fields.get("trigger") == _BIOSAMPLE_LINK_TRIGGER_NAME:
                raise HTTPException(
                    status_code=422,
                    detail=detail_for_biosample_link_rejection(detail_fields),
                )
            raise
        except asyncpg.DeadlockDetectedError:
            raise_transient_retry(
                "a concurrent edit of one of this study's fields interrupted the"
                " import; nothing was stored — resubmit the identical request"
            )

    return SequencedSampleCreateResponse(
        prep_sample_idx=result.prep_sample_idx,
        sequenced_sample_idx=result.sequenced_sample_idx,
    )


# Hard cap on the sequenced_sample roster read, shared by this module's
# idx-list and full-row list routes alike.
# The biosample roster cap happens to share this numeric value, but the
# two bound conceptually distinct rosters and are sized independently;
# they are intentionally not factored into a shared constant.
_SEQUENCED_SAMPLE_HARD_CAP = 500_000
# A study's distinct pools are far fewer than its samples; this only guards a
# pathological fan-out across runs.
_SEQUENCED_POOL_HARD_CAP = 1_000


@router.get(PATH_SEQUENCED_SAMPLE_LIST_BY_RUN)
async def list_sequenced_sample_idxs_in_run(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _run_exists: None = Depends(require_sequencing_run_exists),
) -> IdxsListResponse:
    """List sequenced_sample idxs reachable from the path's run, newest first.

    Caller must be a HumanUser with Scope.PREP_SAMPLE_READ and system_role
    at least wet_lab_admin. The require_sequencing_run_exists guard fires
    a 404 before the read runs. Walks run -> sequenced_pool ->
    sequenced_sample -> prep_sample and excludes rows whose supertype
    prep_sample is retired; sequenced_pool itself carries no retirement
    surface. The `truncated` flag indicates the underlying set exceeded
    the hard cap; callers hitting it should narrow their scope.
    """
    # Fetch cap+1 rows so a count strictly greater than the cap signals
    # truncation; build_idxs_list_response slices back to the cap.
    rows = await fetch_sequenced_sample_idxs_for_run(
        pool,
        sequencing_run_idx=sequencing_run_idx,
        limit=_SEQUENCED_SAMPLE_HARD_CAP + 1,
    )
    return build_idxs_list_response(
        rows, cap=_SEQUENCED_SAMPLE_HARD_CAP, caller_system_role=user.system_role
    )


def _pacbio_facts_by_item_id(blob: bytes) -> dict[str, PacbioProtocol]:
    """Return the PacBio protocol facts for a blob, keyed on ``str(pacbio_sample_idx)``
    — which IS the ``sequenced_pool_item_id`` the PacBio composer assigns (the barcode
    is only the BAM-locating key). ``{}`` for a non-PacBio blob, so the caller can
    probe without branching on platform.
    """
    with open_blob(blob) as conn:
        return pacbio_protocol_by_sample_idx(conn)


async def _pool_sample_facts_by_item_id(
    pool: asyncpg.Pool,
    *,
    sequencing_run_idx: int,
    sequenced_pool_idx: int,
) -> dict[str, PacbioProtocol]:
    """Return the pool's PacBio protocol facts, keyed on ``sequenced_pool_item_id``.

    The single seam where the roster sources its per-sample PRE-FLIGHT facts. The
    blob is asked only for what it is genuinely the source of — library prep — which
    is PacBio-only, so an Illumina pool simply gets ``{}``. (Host filtering is a
    separate matter: it resolves from the sample's own ``host_taxon_id`` metadata.)

    Degrades to ``{}`` on an unparseable blob: the roster must not 500 because a pool's
    pre-flight is corrupt. The submit path refuses separately when a PacBio pool's facts
    are missing (it keys on the run's ``platform`` column, not on this), so a blob that
    will not parse cannot silently mask a PacBio pool with its long-read chain off.
    """
    row = await fetch_sequenced_pool_preflight(
        pool,
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
    )
    if row is None or row["run_preflight_blob"] is None:
        return {}
    try:
        return _pacbio_facts_by_item_id(bytes(row["run_preflight_blob"]))
    except (sqlite3.DatabaseError, ValueError) as exc:
        _log.warning(
            "could not parse stored run-preflight for sequenced_pool %s (run %s);"
            " its PacBio protocol facts will be absent: %s",
            sequenced_pool_idx,
            sequencing_run_idx,
            exc,
        )
        return {}


@router.get(PATH_SEQUENCED_SAMPLE_LIST_BY_POOL)
async def list_sequenced_samples_in_pool(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> SequencedSampleListResponse:
    """List the path's pool's active sequenced_samples with their
    prep_sample_idx + sequenced_pool_item_id, ordered by pool-item id.

    Pool-scoped sibling of `list_sequenced_sample_idxs_in_run`: that route is
    run-scoped (spans every pool in the run) and returns bare idxs; this one
    is scoped to a single pool and returns the richer per-sample rows a
    fan-out needs (e.g. `qiita submit-host-filter-pool`, which keys each
    bcl-convert FASTQ on the sequenced_pool_item_id). Caller must be a
    HumanUser with Scope.PREP_SAMPLE_READ and system_role at least
    wet_lab_admin — the same gate as the run-scoped list. The
    require_sequenced_pool_in_run guard fires a 404 for an unknown pool and a
    422 when the pool does not belong to the path's run, before the read
    runs. Excludes rows whose supertype prep_sample is retired. The
    `truncated` flag indicates the underlying set exceeded the hard cap;
    callers hitting it should narrow their scope.

    Each sample carries `host_filter` — what host filtering it WOULD get, resolved
    from its own `host_taxon_id` metadata plus the run's platform. This is what the
    submit path reads (there is no intake host-filter flag any more).

    Each sample also carries its four per-stage read counts and the fraction
    surviving quality filtering, making one call the pool's per-sample read
    table; `SequencedSampleListItem` records which samples that covers and the
    work-ticket list does not.
    """
    # Over-fetch by one so cap_rows can tell a full page from a cut one.
    rows = await fetch_sequenced_pool_samples(
        pool,
        sequenced_pool_idx=sequenced_pool_idx,
        limit=_SEQUENCED_SAMPLE_HARD_CAP + 1,
    )
    rows, truncated = cap_rows(rows, _SEQUENCED_SAMPLE_HARD_CAP)
    # PacBio protocol facts from the pool's stored pre-flight, keyed by
    # sequenced_pool_item_id. Empty for an Illumina pool (it has none) and for a
    # pool whose blob cannot be parsed.
    pacbio_by_item_id = await _pool_sample_facts_by_item_id(
        pool,
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
    )
    # Resolve host filtering for the whole roster in two queries — NOT one call
    # per sample; see resolve_host_filter_many.
    #
    # The run's platform is the resolution's second input (the same host is
    # depleted with different stages depending on how it was sequenced) and is
    # constant across the pool, so it is read once here rather than per sample.
    # Not-None: require_sequenced_pool_in_run has already established that the
    # path's pool belongs to this run, so the run exists.
    platform = await fetch_sequencing_run_platform(pool, sequencing_run_idx)
    host_filter_by_biosample = await resolve_host_filter_many(
        pool,
        biosample_idxs=[r["biosample_idx"] for r in rows],
        platform=platform,
    )
    samples = []
    for r in rows:
        item = dict(r)
        item_id = item["sequenced_pool_item_id"]
        # PacBio protocol facts; absent (None) for an Illumina pool. The read-mask
        # submit derives lima_enabled / syndna_enabled from these.
        facts = pacbio_by_item_id.get(item_id)
        if facts is not None:
            item["sheet_type"] = facts.sheet_type
            item["twist_adaptor_id"] = facts.twist_adaptor_id
            item["syndna_is_twisted"] = facts.syndna_is_twisted
        item["host_filter"] = host_filter_by_biosample[item["biosample_idx"]]
        samples.append(SequencedSampleListItem.model_validate(item))
    return SequencedSampleListResponse(
        samples=samples,
        count=len(rows),
        truncated=truncated,
        caller_system_role=user.system_role,
    )


@router.get(PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL)
async def list_sequenced_samples_in_run(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _run_exists: None = Depends(require_sequencing_run_exists),
) -> SequencedSampleListResponse:
    """List a run's active sequenced_samples — across every pool in the run —
    with their biosample linkage and ENA/biosample accessions.

    Run-scoped sibling of `list_sequenced_samples_in_pool`: same richer
    per-sample shape and the same gate (HumanUser, Scope.PREP_SAMPLE_READ,
    system_role at least wet_lab_admin), but spans every pool in the path's
    run instead of one pool. require_sequencing_run_exists fires a 404 for an
    unknown run. Excludes rows whose supertype prep_sample is retired; the
    `truncated` flag indicates the underlying set exceeded the hard cap.

    Carries the same per-sample read counts as the pool-scoped list; `host_filter`
    stays None here (it needs the run's platform and is resolved per pool).
    """
    # Over-fetch by one so cap_rows can tell a full page from a cut one.
    rows = await fetch_sequenced_samples_for_run(
        pool,
        sequencing_run_idx=sequencing_run_idx,
        limit=_SEQUENCED_SAMPLE_HARD_CAP + 1,
    )
    rows, truncated = cap_rows(rows, _SEQUENCED_SAMPLE_HARD_CAP)
    # same-pattern-ok: run-scoped twin of list_sequenced_samples_in_pool's
    # envelope; the scope variants are kept as separate routes, not
    # parameterized into one shared pool/run handler
    return SequencedSampleListResponse(
        samples=[SequencedSampleListItem.model_validate(dict(r)) for r in rows],
        count=len(rows),
        truncated=truncated,
        caller_system_role=user.system_role,
    )


@study_scoped_router.get(PATH_SEQUENCED_SAMPLE_LIST_BY_STUDY)
async def list_sequenced_sample_idxs_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.STUDY_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> IdxsListResponse:
    """List sequenced_sample idxs linked to the path's study, newest-linked first.

    Caller must be a HumanUser with Scope.STUDY_READ whom the path's study
    admits at viewer (wet_lab_admin and system_admin bypass tier).
    require_study_exists composes alongside require_study_access so
    admin-bypass callers still get 404 on a non-existent study_idx rather
    than a silent empty list. Walks
    prep_sample_to_study -> prep_sample -> sequenced_sample and excludes
    retired prep_sample_to_study links and retired prep_samples
    unconditionally; the sequenced_sample subtype has no own retirement
    surface. The `truncated` flag indicates the underlying set exceeded
    the hard cap; callers hitting it should narrow their scope.
    """
    # Fetch cap+1 rows so a count strictly greater than the cap signals
    # truncation; build_idxs_list_response slices back to the cap.
    rows = await fetch_sequenced_sample_idxs_for_study(
        pool,
        study_idx=study_idx,
        limit=_SEQUENCED_SAMPLE_HARD_CAP + 1,
    )
    return build_idxs_list_response(
        rows, cap=_SEQUENCED_SAMPLE_HARD_CAP, caller_system_role=user.system_role
    )


@study_scoped_router.get(PATH_SEQUENCED_POOL_BY_STUDY)
async def list_sequenced_pools_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.STUDY_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> StudySequencedPoolListResponse:
    """List the distinct sequenced_pools a study's samples sit in, newest run/pool first.

    The study-first join the run-centric pool routes never expose: every other
    pool-scoped route takes a `sequenced_pool_idx` the caller must already know
    (obtainable only by its run). This walks prep_sample_to_study ->
    sequenced_sample -> sequenced_pool for the path's study and groups to the
    distinct pool, so the pool-scoped processing routes become reachable from a
    study.

    Same access contract as the sibling sequenced-sample listing: a HumanUser with
    Scope.STUDY_READ whom the study admits at viewer (wet_lab_admin and
    system_admin bypass tier); require_study_exists composes alongside require_study_access so
    an admin-bypass caller still gets 404 on a non-existent study rather than a
    silent empty list. Excludes retired prep_sample_to_study links, retired
    prep_samples, and ena_status-flagged samples, matching the roster the sibling
    returns. `sample_count` counts only this study's qualifying samples in each
    pool. The `truncated` flag indicates the study spans more pools than the cap.
    """
    # Fetch cap+1 rows so a count strictly greater than the cap signals truncation.
    rows = await fetch_sequenced_pools_for_study(
        pool,
        study_idx=study_idx,
        limit=_SEQUENCED_POOL_HARD_CAP + 1,
    )
    truncated = len(rows) > _SEQUENCED_POOL_HARD_CAP
    rows = rows[:_SEQUENCED_POOL_HARD_CAP]
    return StudySequencedPoolListResponse(
        study_idx=study_idx,
        sequenced_pool=[StudySequencedPoolSummary.model_validate(dict(r)) for r in rows],
        count=len(rows),
        truncated=truncated,
    )


def _sequenced_sample_core_row_dict(
    row: asyncpg.Record, *, metadata_last_change: datetime | None
) -> dict[str, object]:
    """Map a JOIN(sequenced_sample, prep_sample) row's columns to
    SequencedSampleResponse field names.

    Centralizes the column -> field mapping (ss.idx -> sequenced_sample_idx,
    GREATEST(...) -> effective_updated_at). last_metadata_change_at is
    `metadata_last_change`, as on the biosample reads. Excludes the metadata
    dicts and caller_system_role. Runs no DB queries.
    """
    return {
        "sequenced_sample_idx": row["idx"],
        "prep_sample_idx": row["prep_sample_idx"],
        "biosample_idx": row["biosample_idx"],
        "owner_idx": row["owner_idx"],
        "prep_protocol_idx": row["prep_protocol_idx"],
        "metadata_checklist": MetadataChecklistRef.from_row(
            row["metadata_checklist_idx"], row["metadata_checklist_name"]
        ),
        "sequenced_pool_idx": row["sequenced_pool_idx"],
        "sequenced_pool_item_id": row["sequenced_pool_item_id"],
        "ena_experiment_accession": row["ena_experiment_accession"],
        "ena_run_accession": row["ena_run_accession"],
        "last_submission_at": row["last_submission_at"],
        "submission_error": row["submission_error"],
        "raw_read_count_r1r2": row["raw_read_count_r1r2"],
        "biological_read_count_r1r2": row["biological_read_count_r1r2"],
        "quality_filtered_read_count_r1r2": row["quality_filtered_read_count_r1r2"],
        "spikein_read_count_r1r2": row["spikein_read_count_r1r2"],
        "last_metadata_change_at": metadata_last_change,
        "created_by_idx": row["created_by_idx"],
        "created_at": row["created_at"],
        "effective_updated_at": row["effective_updated_at"],
        "retired": row["retired"],
        "retired_by_idx": row["retired_by_idx"],
        "retired_at": row["retired_at"],
        "retire_reason": row["retire_reason"],
    }


def _sequenced_sample_response_from_row(
    row: asyncpg.Record,
    *,
    global_metadata: dict[str, MetadataEntry],
    caller_system_role: SystemRole,
    metadata_last_change: datetime | None,
) -> SequencedSampleResponse:
    """Shape a JOIN(sequenced_sample, prep_sample) row + decoded global
    metadata into SequencedSampleResponse.

    Reuses the shared core-column mapping; the global_metadata dict is supplied
    by the caller — this helper runs no DB queries.
    """
    payload = _sequenced_sample_core_row_dict(row, metadata_last_change=metadata_last_change) | {
        "global_metadata": global_metadata,
        "caller_system_role": caller_system_role,
    }
    return SequencedSampleResponse.model_validate(payload)


def _study_scoped_sequenced_sample_response_from_row(
    row: asyncpg.Record,
    *,
    global_metadata: dict[str, MetadataEntry],
    local_metadata: dict[str, MetadataEntry],
    caller_system_role: SystemRole,
    metadata_last_change: datetime | None,
) -> StudyScopedSequencedSampleResponse:
    """Shape a JOIN(sequenced_sample, prep_sample) row + its global and
    study-local prep_sample metadata into StudyScopedSequencedSampleResponse.

    Reuses the shared core-column mapping and adds this study's purely-local
    metadata (keyed by display_name) alongside the global map. Both metadata
    dicts are supplied by the caller — this helper runs no DB queries.
    """
    payload = _sequenced_sample_core_row_dict(row, metadata_last_change=metadata_last_change) | {
        "global_metadata": global_metadata,
        "local_metadata": local_metadata,
        "caller_system_role": caller_system_role,
    }
    return StudyScopedSequencedSampleResponse.model_validate(payload)


@study_scoped_router.get(PATH_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX)
async def get_sequenced_sample_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    response: Response,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> StudyScopedSequencedSampleResponse:
    """Return one study's view of a sequenced_sample: the joined
    sequenced_sample + supertype prep_sample row, its globally-linked
    prep_sample metadata, and this study's purely-local prep_sample metadata.

    Requires Tier.VIEWER on the study, or a wet_lab_admin+ role. 401 on
    Anonymous, 403 on missing scope or on a caller that the study does not admit
    at viewer, 404 on a study that does not exist.
    require_study_exists composes alongside require_study_access so a bypass
    caller still gets 404 on a non-existent study.

    Which values the metadata maps carry is defined in
    docs/architecture/data-model.md, "Metadata visibility tiers".

    The prep_sample must be linked to this study: a sequenced_sample whose
    supertype prep_sample has no non-retired prep_sample_to_study link to
    study_idx is 404, with the same wording as a nonexistent sequenced_sample so
    a caller never learns whether one exists outside their study. A retired
    sequenced_sample is likewise 404, checked only after the link passes
    (mirroring the sequenced-sample-level read's retired carve-out).

    last_metadata_change_at and the `ETag` header (`representation_etag` over
    `effective_updated_at`, the GREATEST of the prep_sample and
    sequenced_sample timestamps) come from the values this response carries,
    local ones included, so this is not the ETag to send as If-Match to
    PATCH /sequenced-sample/{sequenced_sample_idx}. The ETag is a quoted ISO
    8601 timestamp and is opaque by contract.
    """
    # One REPEATABLE READ snapshot so the row read, the link check, and both
    # metadata reads cannot disagree about a concurrent writer's commit. The
    # shared helper fetches the joined row and keys the link + metadata on the
    # supertype prep_sample_idx (nonexistent and unlinked share one 404).
    async with snapshot() as conn:
        tiers = await caller_metadata_tiers(conn, user)
        row, global_metadata, local_metadata = await read_study_scoped_entity(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            fetch_row=fetch_sequenced_sample_with_prep_sample,
            entity_idx=sequenced_sample_idx,
            metadata_idx_column="prep_sample_idx",
            study_idx=study_idx,
            noun="sequenced_sample",
            tiers=tiers,
        )
        metadata_last_change = await fetch_visible_metadata_last_change(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=row["prep_sample_idx"],
            tiers=tiers,
            study_idx=study_idx,
        )

    # Opaque by contract to clients.
    response.headers[ETAG_HEADER] = representation_etag(
        row["effective_updated_at"], metadata_last_change
    )

    return _study_scoped_sequenced_sample_response_from_row(
        row,
        global_metadata=global_metadata,
        local_metadata=local_metadata,
        caller_system_role=user.system_role,
        metadata_last_change=metadata_last_change,
    )


@study_scoped_router.patch(
    PATH_SEQUENCED_SAMPLE_METADATA_BY_STUDY, responses=error_responses(409, 503)
)
async def patch_sequenced_sample_metadata(
    study_idx: Annotated[int, Field(gt=0)],
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    body: SampleMetadataWriteRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleMetadataWriteResponse:
    """Upsert this study's metadata values on a sequenced_sample's supertype
    prep_sample.

    This route requires Tier.MEMBER on the study, or a wet_lab_admin+ role. 401
    on Anonymous, 403 on missing scope, an incomplete profile, a sub-MEMBER
    tier, or a field or value above the caller's tier, 404 on a study that does
    not exist. require_study_exists composes alongside require_study_access so
    an admin-bypass caller still gets 404 on a non-existent study.

    The prep_sample must be linked to this study: a nonexistent
    sequenced_sample_idx and one whose prep_sample has no non-retired
    prep_sample_to_study link to study_idx share the same 404 so a caller never
    learns the state of a sample outside their study; a retired sequenced_sample
    is a 409 (its metadata cannot be written), checked only after the link
    passes. A link retired between that check and the write is refused by the
    database and answers the same 404, so the status does not depend on which of
    the two noticed.

    The body maps field display_name -> text value -- or global internal_name ->
    text value when it sets global_internal_names, which leaves study-local
    fields display-name-keyed. Each key resolves against the study's existing
    global or study-local prep_sample fields and is upserted (unknown fields
    -> 422, an empty body -> 422 at the wire boundary, a cross-study global slot
    collision -> 409, or 403 when the caller cannot read the value already there).
    The response reports per field, in input order, whether it
    resolved global or local, the write outcome (inserted / updated / unchanged),
    the value now in the slot, and the internal_name a globally linked value
    reads back under.

    There is NO If-Match on this route: a concurrent same-study, same-field
    write is last-writer-wins (a silent lost update). The per-slot upsert is
    race-safe against cross-study collisions (409) but does not serialize
    same-study rewrites; callers needing lost-update protection coordinate out
    of band.
    """
    async with tx() as conn:
        # metadata_idx_column is the supertype prep_sample_idx the join carries:
        # a sequenced_sample's metadata lives on its prep_sample.
        written = await resolve_and_write_study_scoped_metadata(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            fetch_row=fetch_sequenced_sample_with_prep_sample,
            entity_idx=sequenced_sample_idx,
            metadata_idx_column="prep_sample_idx",
            study_idx=study_idx,
            noun="sequenced_sample",
            metadata=body.metadata,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
            global_internal_names=body.global_internal_names,
        )
    return written


# same-pattern-ok: cross-entity twins of the biosample field-exception routes.
# The decorators, path, scopes, spec and entity binding are the whole per-entity
# declaration; the contract lives in the shared helpers they call.
@study_scoped_router.get(PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION)
async def get_sequenced_sample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    response: Response,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleFieldExceptionResponse:
    """Read the field exception on this sequenced_sample's value of one
    of the study's fields (its metadata lives on its prep_sample).

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role;
    read_and_map_field_exception carries the rest of the contract. The response
    carries the `ETag` that a replace or clear sends as If-Match.
    """
    async with pool.acquire() as conn:
        exception, etag = await read_and_map_field_exception(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            fetch_row=fetch_sequenced_sample_with_prep_sample,
            entity_idx=sequenced_sample_idx,
            metadata_idx_column="prep_sample_idx",
            study_idx=study_idx,
            noun="sequenced_sample",
            study_field_idx=study_field_idx,
            tiers=await caller_metadata_tiers(conn, user),
        )
    response.headers[ETAG_HEADER] = etag
    return exception


@study_scoped_router.put(
    PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION, responses=error_responses(409, 412, 428)
)
async def put_sequenced_sample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    body: SampleFieldExceptionPutRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleFieldExceptionResponse:
    """Set the field exception on this sequenced_sample's value of one
    of the study's fields (its metadata lives on its prep_sample).

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role. 201 when it
    creates the exception, 200 when it replaces one; put_and_map_field_exception
    carries the rest of the contract, including when If-Match is needed. The
    response carries the new `ETag`.
    """
    async with tx() as conn:
        exception, etag, created = await put_and_map_field_exception(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            fetch_row=fetch_sequenced_sample_with_prep_sample,
            entity_idx=sequenced_sample_idx,
            metadata_idx_column="prep_sample_idx",
            study_idx=study_idx,
            noun="sequenced_sample",
            study_field_idx=study_field_idx,
            body=body,
            if_match=if_match,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
        )
    response.status_code = 201 if created else 200
    response.headers[ETAG_HEADER] = etag
    return exception


@study_scoped_router.delete(
    PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION, status_code=204, responses=error_responses(409, 412, 428)
)
async def delete_sequenced_sample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> None:
    """Clear the field exception on this sequenced_sample's value of one
    of the study's fields (its metadata lives on its prep_sample).

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role, and If-Match;
    delete_field_exception_or_raise carries the rest of the contract.
    """
    async with tx() as conn:
        await delete_field_exception_or_raise(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            fetch_row=fetch_sequenced_sample_with_prep_sample,
            entity_idx=sequenced_sample_idx,
            metadata_idx_column="prep_sample_idx",
            study_idx=study_idx,
            noun="sequenced_sample",
            study_field_idx=study_field_idx,
            if_match=if_match,
            tiers=await caller_metadata_tiers(conn, user),
        )


@sequenced_sample_router.get(PATH_SEQUENCED_SAMPLE_BY_IDX, responses=error_responses(404))
async def get_sequenced_sample(
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    response: Response,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
) -> SequencedSampleResponse:
    """Return the joined sequenced_sample + supertype prep_sample row plus
    its globally-linked prep_sample metadata.

    Auth: any wet_lab_admin or higher with Scope.PREP_SAMPLE_READ passes;
    no per-row owner / study-access fallback today. 401 on Anonymous, 403
    on missing scope or insufficient role, 404 on a missing or retired
    sequenced_sample (the retired-row carve-out mirrors the biosample
    GET surface — a future change will let wet_lab_admin+ retrieve
    retired rows so the audit-trail surface is reachable from the API).

    last_metadata_change_at and the `ETag` header (`representation_etag` over
    `effective_updated_at = GREATEST(prep_sample.updated_at,
    sequenced_sample.updated_at)`) come from the values this response carries;
    PATCH /sequenced-sample/{sequenced_sample_idx} checks If-Match against this
    ETag. The ETag is a quoted ISO 8601 timestamp; clients must treat it as
    opaque.
    """
    # All reads share one REPEATABLE READ snapshot so the supertype-join
    # row and the prep_sample metadata read cannot disagree about a
    # concurrent writer's commit.
    async with snapshot() as conn:
        # Single SELECT pulls both tables plus the GREATEST timestamp; 404 fires
        # for either missing row or retired prep_sample (same contract as the
        # biosample GET).
        row = await fetch_sequenced_sample_with_prep_sample(conn, sequenced_sample_idx)
        if row is None:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("sequenced_sample", sequenced_sample_idx),
            )

        # Retired-row carve-out (see docstring): treat as not found until the
        # planned admin retired-retrieval surface lands.
        if row["retired"]:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("sequenced_sample", sequenced_sample_idx),
            )

        # Pull globally-linked metadata for the supertype prep_sample; the
        # repo function handles the global_field_idx IS NOT NULL filter and
        # the data_type-driven value-column dispatch.
        tiers = await caller_metadata_tiers(conn, user)
        metadata_rows = await fetch_global_metadata(
            conn, spec=PREP_SAMPLE_METADATA_SPEC, entity_idx=row["prep_sample_idx"], tiers=tiers
        )
        metadata_last_change = await fetch_visible_metadata_last_change(
            conn, spec=PREP_SAMPLE_METADATA_SPEC, entity_idx=row["prep_sample_idx"], tiers=tiers
        )

    global_metadata = metadata_entries_from_rows(metadata_rows)

    # Opaque by contract to clients.
    response.headers[ETAG_HEADER] = representation_etag(
        row["effective_updated_at"], metadata_last_change
    )

    return _sequenced_sample_response_from_row(
        row,
        global_metadata=global_metadata,
        caller_system_role=user.system_role,
        metadata_last_change=metadata_last_change,
    )


@sequenced_sample_router.patch(
    PATH_SEQUENCED_SAMPLE_BY_IDX, responses=error_responses(404, 409, 412, 428, 503)
)
async def patch_sequenced_sample(
    sequenced_sample_idx: Annotated[int, Field(gt=0)],
    body: SequencedSamplePatchRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    caller: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
) -> SequencedSampleResponse:
    """Edit the four subtype-table columns of a sequenced_sample.

    Auth bar: caller holds Scope.PREP_SAMPLE_WRITE and is a Principal at
    system_role >= wet_lab_admin. The route's intended audience includes
    the ENA submission subsystem (a service account writing back
    accessions), but require_role_at_least currently rejects every
    ServiceAccount because the auth model treats service-account authz
    as scope-only and ServiceAccount carries no system_role field. A
    wider auth-model change (so ServiceAccount carries a role) is
    required before that path opens; until then the runtime caller set
    is humans-only despite the Principal type.

    If-Match is required: missing -> 428, mismatch -> 412. The body's
    editable fields are validated by SequencedSamplePatchRequest
    (extra=forbid rejects supertype prep_sample columns, identity-level
    columns, and unknown names with 422; an empty body is also 422).
    Inside one connection-scoped transaction the route runs a
    `SELECT ... FOR UPDATE` preflight on the joined row (existence ->
    404, retirement -> 409, ETag -> 412); applies the UPDATE on the
    sequenced_sample subtype; re-reads the joined row + global metadata
    for the response. The FOR UPDATE lock is held from preflight through
    commit, so concurrent PATCHes serialize at the preflight: the
    second caller blocks until the first commits, then sees the
    post-commit `effective_updated_at` and 412s on its now-stale
    If-Match header. ENA-accession uniqueness violations map to 409.

    If-Match must equal the ETag of GET /sequenced-sample/{idx}
    (`representation_etag`), and the response's `ETag` is what that GET now
    returns; it is opaque to clients. The schema trigger
    sequenced_sample_clear_submission_error_on_new_attempt nulls
    submission_error when last_submission_at changes unless the same
    UPDATE explicitly sets submission_error; callers recording a failed
    attempt should patch both fields in one request.

    A body that includes `ena_run_accession` first takes the run lock (503 on
    timeout, as the native insert) and then refuses a change the download
    could not pick up; see `_refuse_run_accession_change_once_staged`.
    """
    assert isinstance(caller, HumanUser), (
        "caller must be HumanUser pre-commit; shaper reads .system_role and "
        "would 500 after SELECT FOR UPDATE + UPDATE commits (see docstring)"
    )

    # Missing If-Match is 428 before any DB work runs.
    if if_match is None:
        raise HTTPException(status_code=428, detail="If-Match header required")

    # Build the column-keyed write set from the model's set fields so the
    # repository sees only what the caller explicitly included; explicit
    # null vs. absent is distinguished by model_fields_set.
    fields = {name: getattr(body, name) for name in body.model_fields_set}

    async with tx() as conn:
        sequencing_run_idx = None
        if "ena_run_accession" in fields:
            ids = await fetch_sequenced_sample_pool_and_run(conn, sequenced_sample_idx)
            if ids is None:
                raise HTTPException(
                    status_code=404,
                    detail=resource_not_found_detail("sequenced_sample", sequenced_sample_idx),
                )
            sequencing_run_idx = ids["sequencing_run_idx"]
            await _lock_run_or_503(conn, sequencing_run_idx)
        try:
            # Preflight: existence -> 404, retirement -> 409, ETag -> 412.
            # The update lock on both joined tables holds for the rest of the
            # transaction so a concurrent PATCH on the same sequenced_sample
            # serializes here instead of racing through the ETag check and
            # silently overwriting the first writer's update.
            row = await fetch_sequenced_sample_with_prep_sample(
                conn, sequenced_sample_idx, lock="update"
            )
            if row is None:
                raise HTTPException(
                    status_code=404,
                    detail=resource_not_found_detail("sequenced_sample", sequenced_sample_idx),
                )
            if row["retired"]:
                raise HTTPException(
                    status_code=409,
                    detail=f"sequenced_sample {sequenced_sample_idx} is retired",
                )
            # If-Match carries the ETag of GET /sequenced-sample/{idx}, which
            # also covers that GET's global metadata.
            tiers = await caller_metadata_tiers(conn, caller)
            pre_change = await fetch_visible_metadata_last_change(
                conn, spec=PREP_SAMPLE_METADATA_SPEC, entity_idx=row["prep_sample_idx"], tiers=tiers
            )
            if if_match != representation_etag(row["effective_updated_at"], pre_change):
                raise HTTPException(status_code=412, detail="If-Match did not match")
            if (
                sequencing_run_idx is not None
                and fields["ena_run_accession"] != row["ena_run_accession"]
            ):
                await _refuse_run_accession_change_once_staged(
                    conn, row=row, sequencing_run_idx=sequencing_run_idx
                )

            # Apply the UPDATE; re-fetch the joined row under the same
            # lock to pick up the bumped effective_updated_at and any
            # trigger-driven side-effects (notably the
            # submission_error-clearing trigger on the subtype).
            await update_sequenced_sample(conn, sequenced_sample_idx, fields=fields)
            updated_row = await fetch_sequenced_sample_with_prep_sample(conn, sequenced_sample_idx)
            if updated_row is None:
                # The FOR UPDATE preflight rules this out — kept as a
                # defensive backstop so an invariant violation fails
                # loudly rather than indexing into None.
                raise HTTPException(
                    status_code=404,
                    detail=resource_not_found_detail("sequenced_sample", sequenced_sample_idx),
                )

            # Re-read global metadata under the prep_sample row lock; a
            # metadata write waits on it
            # (qiita.prep_sample_metadata_touch_prep_sample), so none lands
            # between the UPDATE and these two reads.
            metadata_rows = await fetch_global_metadata(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=updated_row["prep_sample_idx"],
                tiers=tiers,
            )
            metadata_last_change = await fetch_visible_metadata_last_change(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=updated_row["prep_sample_idx"],
                tiers=tiers,
            )
        except asyncpg.UniqueViolationError as exc:
            detail = _SEQUENCED_SAMPLE_PATCH_UNIQUE_MESSAGES.get(
                exc.constraint_name, _SEQUENCED_SAMPLE_GENERIC_UNIQUE_VIOLATION
            )
            raise HTTPException(status_code=409, detail=detail)

    # The new ETag, over the updated row and the metadata just re-read.
    response.headers[ETAG_HEADER] = representation_etag(
        updated_row["effective_updated_at"], metadata_last_change
    )

    # Reuse the GET route's row -> response shaper so PATCH and GET share
    # one source of truth for the response shape.
    global_metadata = metadata_entries_from_rows(metadata_rows)
    return _sequenced_sample_response_from_row(
        updated_row,
        global_metadata=global_metadata,
        caller_system_role=caller.system_role,
        metadata_last_change=metadata_last_change,
    )

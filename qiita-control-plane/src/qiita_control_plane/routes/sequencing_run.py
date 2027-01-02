"""Sequencing-run routes.

Covers the run + sequenced-pool mint routes the bcl-convert submission
flow chains through (POST /sequencing-run, POST
/sequencing-run/{idx}/sequenced-pool), the run reads (GET
/sequencing-run/{idx} and the bulk instrument_run_id → idx lookup), and
the SA-only GET /sequencing-run/{R}/sequenced-pool/{P}/preflight the
bcl-convert prep step calls to materialize the sample sheet.

The two write handlers gate on caller scope (Scope.PREP_SAMPLE_WRITE)
plus require_complete_profile (humans-only). The run POST has no
system_role gate (any USER may stand up a run); the pool POST
additionally gates on caller-creator semantics against the path's run
via `require_caller_owns_run()` (wet_lab_admin+ bypass). Both
write handlers are find-or-create on their natural keys
(instrument_run_id for the run; (run_idx, run_preflight_sha256) for the
pool — the preflight CONTENT, not its filename) — a same-key + same-payload
retry returns HTTP 200 with the existing idx; a same-key + different-payload
retry returns 409 with a structured PayloadMismatch detail — a soft API-contract change downstream
clients should be aware of.

Read gating splits on what a response CARRIES, not on which resource it hangs
off:

  * The four AGGREGATE reads — run metadata, pool metadata, completion, work-ticket
    summary — take `Scope.PREP_SAMPLE_READ` plus `require_caller_owns_run()`, the
    guard the pool POST already used. Sums and bucket counts over a run the caller
    stood up disclose nothing per-sample, so its creator reads them; wet_lab_admin+
    bypasses ownership. The bypass returns without a DB lookup, so an admin still
    gets `require_sequenced_pool_in_run`'s 404 / 422 unchanged.
  * The two PER-SAMPLE reads — QC report and sequenced-sample exceptions — stay at a
    wet_lab_admin floor. They return a row per sequenced_sample, unnarrowed, and a
    pool spans studies, so the run's creator is not entitled to them by having
    created the run. Each carries the reasoning at its own handler.
  * The two pool-ALIGNMENT reads narrow to the caller's readable samples instead of
    gating on the pool, so they answer for any pool the caller owns part of.

Not covered by that split: `lookup-by-instrument-run-id` is a human read behind
`Scope.PREP_SAMPLE_READ` alone; and of the mutating routes only preflight
update-lane, block-mask plan and align plan carry a wet_lab_admin floor — the run
and pool POSTs and the pool DELETE gate on scope and ownership instead.

The preflight GET is SA-only via Scope.SEQUENCED_POOL_PREFLIGHT_READ,
matching the existing CO→CP precedent (routes/sequence_range.py).

Handlers delegate their DB work to the repositories layer — mostly
repositories.sequencing_run, and repositories.alignment_definition for the two
pool-alignment discovery reads, which query the alignment tables rather than the
run's own. The per-item sequenced-sample import composer, the run-scoped
sequenced_sample bulk-id read, and the single-sequenced-sample read/PATCH live in
the sibling sequenced_sample route module.
"""

import asyncio
import base64
import json
from collections.abc import Mapping
from functools import partial
from pathlib import Path
from typing import Annotated, Any

import asyncpg
import pyarrow.flight as _flight
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import Field
from qiita_common.api_paths import (
    PATH_SEQUENCED_POOL_ALIGN_PLAN,
    PATH_SEQUENCED_POOL_ALIGNMENT,
    PATH_SEQUENCED_POOL_ALIGNMENT_COHORT,
    PATH_SEQUENCED_POOL_BLOCK_MASK_PLAN,
    PATH_SEQUENCED_POOL_BY_IDX,
    PATH_SEQUENCED_POOL_COMPLETION,
    PATH_SEQUENCED_POOL_PREFLIGHT,
    PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE,
    PATH_SEQUENCED_POOL_QC_REPORT,
    PATH_SEQUENCED_POOL_WORK_TICKET_SUMMARY,
    PATH_SEQUENCED_SAMPLE_EXCEPTIONS,
    PATH_SEQUENCING_RUN_BY_IDX,
    PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID,
    PATH_SEQUENCING_RUN_PREFIX,
    PATH_SEQUENCING_RUN_ROOT,
    PATH_SEQUENCING_RUN_SEQUENCED_POOL,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.host_filter_plan import PoolPlanRefusal
from qiita_common.models import (
    AS_OF_SCOPE,
    IDX_KEY,
    AlignPlanRequest,
    AlignPlanResponse,
    BlockMaskPlanRequest,
    BlockMaskPlanResponse,
    DecisionSetToken,
    DefinitionKind,
    NaturalKeyLookupResponse,
    PoolAlignmentCohort,
    PoolAlignmentCohortLeftOut,
    PoolAlignmentList,
    PoolAlignmentSummary,
    PoolCompletionStatus,
    PoolExceptionsResponse,
    PoolQCReport,
    PoolReadMaskCoverage,
    PoolReadMetrics,
    PoolWorkTicketSummary,
    SampleQCReport,
    SampleResolution,
    SampleResolutionState,
    SequencedPoolCreateRequest,
    SequencedPoolCreateResponse,
    SequencedPoolDeleteResponse,
    SequencedPoolListResponse,
    SequencedPoolPreflightResponse,
    SequencedPoolPreflightUpdateLaneRequest,
    SequencedPoolPreflightUpdateLaneResponse,
    SequencedPoolResponse,
    SequencedPoolSummary,
    SequencedSampleException,
    SequencingRunCreateRequest,
    SequencingRunCreateResponse,
    SequencingRunLookupByInstrumentRunIdRequest,
    SequencingRunResponse,
    WorkTicketState,
    merge_qc_reports,
)
from run_preflight import dump_db_bytes, update_lane

from .. import align_planner, block_planner
from ..actions.library import DataPlaneRefused, delete_pool_reads_data
from ..actions.sequenced_pool import (
    PreflightNotEditable,
    SequencedPoolDeleteBlocked,
    SequencedPoolNotFound,
    assert_pool_preflight_editable,
    assert_sequenced_pool_deletable,
    delete_sequenced_pool_cascade,
    invalidate_completed_steps_for_sequenced_pool,
    reap_staged_reads,
)
from ..auth.guards import (
    COHORT_MIN_TIER,
    fetch_readable_biosample_handles,
    filter_prep_samples_caller_can_read,
    require_caller_owns_run,
    require_complete_profile,
    require_human,
    require_role_at_least,
    require_scope,
    require_sequenced_pool_in_run,
    require_sequencing_run_exists,
    require_service_with_scope,
    resource_not_found_detail,
)
from ..auth.principal import HumanUser, Principal, ServiceAccount
from ..definition_resolver import (
    exact_read_left_out,
    resolve_exact,
    resolve_group,
    upstream_read_left_out,
)
from ..definition_similarity import deprecated_upstreams
from ..deps import (
    TxConnFactory,
    get_data_plane_url,
    get_db_pool,
    get_flight_signing_key,
    get_scratch_staging,
    get_snapshot_conn_factory,
    get_tx_conn_factory,
)
from ..error_responses import error_responses
from ..preflight import open_blob
from ..repositories._sample_helpers import TransientWriteRaceError
from ..repositories.alignment_definition import (
    fetch_alignment_definition_by_idx,
    list_alignments_over_prep_samples,
    list_completed_alignment_samples,
    list_pool_prep_sample_idxs,
)
from ..repositories.mask_definition import MaskDefinitionDeprecated
from ..repositories.sequencing_run import (
    PayloadMismatch,
    fetch_sequenced_pool_completion,
    fetch_sequenced_pool_demux_state,
    fetch_sequenced_pool_preflight,
    fetch_sequenced_pool_read_mask_coverage,
    fetch_sequenced_pool_read_mask_ticket_state_counts,
    fetch_sequenced_pool_read_metrics,
    fetch_sequenced_pool_sample_exceptions,
    fetch_sequenced_pool_sample_qc_reports,
    fetch_sequencing_run,
    fetch_sequencing_run_idxs_by_instrument_run_id,
    fetch_sequencing_run_read_metrics,
    insert_sequenced_pool,
    insert_sequencing_run,
    list_sequenced_pools,
    update_sequenced_pool_preflight_blob,
)
from ..route_class import DeclaredMethodsRoute
from ._helpers import (
    GENERIC_FK_VIOLATION,
    alignment_exact_read,
    cap_rows,
    deprecated_upstream_read,
    load_groups_as_of,
    raise_for_transient_write_race,
    require_known_decision_set,
    resolve_natural_keys,
)

router = APIRouter(
    prefix=PATH_SEQUENCING_RUN_PREFIX, tags=["sequencing-run"], route_class=DeclaredMethodsRoute
)

# Hard cap on the pool listing. Bounded by how many pools one run carries — a
# lane count in practice — so the cap is a backstop rather than a page size;
# `truncated` says so rather than paginating.
_SEQUENCED_POOL_LIST_HARD_CAP = 1_000


def _host_filter_refusal_http(exc: block_planner.PoolHostFilterRefusal) -> HTTPException:
    """Turn a per-sample host-filter refusal into a 422 that NAMES the offending
    prep_samples — the same fail-closed abort the CLI submit path prints, now on the
    server surface both the block-mask and align plans share. UNRESOLVED lists the
    samples and the resolver's reason for the first few; MULTI_HOST names the
    prep_samples that established the competing hosts."""
    if exc.refusal is PoolPlanRefusal.UNRESOLVED_SAMPLES:
        reasons = "; ".join(f"{idx}: {why}" for idx, why in exc.reasons.items())
        detail = (
            f"{len(exc.offending)} sample(s) have no resolvable host"
            f" (e.g. {list(exc.offending[:5])}); refusing to submit — a sample whose"
            " host we cannot determine would be masked against the wrong thing, or"
            f" against nothing. {reasons}. Fix the samples' host_taxon_id metadata"
            " (qiita biosample patch-metadata-by-unique-field), or force an explicit reference."
        )
    else:  # MULTI_HOST
        detail = (
            f"pool spans more than one host (established by e.g."
            f" {list(exc.offending[:5])}); its blanks have no single reference to be"
            " depleted against, and filtering against the union of the pool's hosts"
            " is not supported yet. Submit a single-host subset, or force an explicit"
            " reference."
        )
    return HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=detail)


@router.post(PATH_SEQUENCING_RUN_ROOT, status_code=201, responses=error_responses(409, 503))
async def create_sequencing_run(
    body: SequencingRunCreateRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
) -> SequencingRunCreateResponse:
    """Create-or-reuse a sequencing_run row keyed on instrument_run_id.

    The caller must be a HumanUser with profile_complete=True and must
    hold the prep_sample:write scope. No system_role gate: a run is a
    bench-side container with no per-resource ownership constraints to
    inherit, so any USER may stand one up. Downstream pool / sample
    routes gate on caller-creator semantics against this run.

    Returns 201 on create and 200 on reuse (the bundled CLI relies on
    this idempotency to be retry-safe across the three POSTs the
    submit-bcl-convert flow chains together). 409 when an existing row
    matches the instrument_run_id but a supplied non-None field disagrees
    with the stored value — detail names the conflicting field. 503 with
    Retry-After when the run that the create collided with is deleted before it is read
    back.
    """
    async with tx() as conn:
        try:
            sequencing_run_idx, created = await insert_sequencing_run(
                conn,
                instrument_run_id=body.instrument_run_id,
                platform=body.platform,
                created_by_idx=user.principal_idx,
                instrument_model=body.instrument_model,
                instrument_serial=body.instrument_serial,
                run_performed_at=body.run_performed_at,
                extra_metadata=body.extra_metadata,
            )
        except PayloadMismatch as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "conflicting_field": exc.field,
                    "existing_value": exc.existing_value,
                    "supplied_value": exc.supplied_value,
                },
            )
        except TransientWriteRaceError as exc:
            raise_for_transient_write_race(exc)

    if not created:
        response.status_code = status.HTTP_200_OK
    return SequencingRunCreateResponse(sequencing_run_idx=sequencing_run_idx)


@router.get(PATH_SEQUENCING_RUN_BY_IDX)
async def get_sequencing_run(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _owns_run: None = Depends(require_caller_owns_run()),
) -> SequencingRunResponse:
    """Read one sequencing_run's metadata by idx.

    Returns the run's caller-visible columns (see `fetch_sequencing_run`),
    notably `instrument_model` — the field `qiita submit-host-filter-pool` reads
    to forward QC's polyG gate per sample — plus `read_metrics`, the run-level
    twin of the pool rollup (the identical PoolReadMetrics shape summed across the
    run's pools, compute-on-read). Read gate: a HumanUser with
    `Scope.PREP_SAMPLE_READ` who created the run, or any wet_lab_admin+
    (`require_caller_owns_run()`'s bypass). 404 when the run does not exist. A
    non-owner gets 403 on a run that exists and 404 on one that does not, so this
    route does distinguish the two for them — the run's existence, not its
    contents.
    """
    row = await fetch_sequencing_run(pool, sequencing_run_idx)
    if row is None:
        raise HTTPException(
            status_code=404, detail=resource_not_found_detail("sequencing_run", sequencing_run_idx)
        )
    data = dict(row)
    data["sequencing_run_idx"] = data.pop("idx")
    # asyncpg returns JSONB as text (no codec registered); decode so the response
    # carries an object, matching the study GET route's handling.
    if isinstance(data["extra_metadata"], str):
        data["extra_metadata"] = json.loads(data["extra_metadata"])
    # Run-level read-metric twin: same PoolReadMetrics shape as the pool rollup,
    # summed across the run's pools. The run existence is already established by the
    # metadata fetch above; the aggregate row is always present (a run with no
    # samples reads as NULL sums / 0 counts).
    metrics_row = await fetch_sequencing_run_read_metrics(pool, sequencing_run_idx)
    data["read_metrics"] = _pool_read_metrics(metrics_row)
    return SequencingRunResponse.model_validate(data)


_MSG_EXPLICIT_POOL_IDX_REQUIRES_SYSTEM_ADMIN = (
    "creating a sequenced_pool at an explicit sequenced_pool_idx requires system_admin"
)


@router.post(
    PATH_SEQUENCING_RUN_SEQUENCED_POOL, status_code=201, responses=error_responses(403, 409, 503)
)
async def create_sequenced_pool(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    body: SequencedPoolCreateRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _owns_run: None = Depends(require_caller_owns_run()),
) -> SequencedPoolCreateResponse:
    """Create-or-reuse a sequenced_pool attached to the path's sequencing_run.

    `require_sequencing_run_exists` fires the 404 before the transaction
    opens. `require_caller_owns_run()` then gates on the caller being
    the creator of the path's `sequencing_run` (wet_lab_admin or higher
    bypass via the guard's default `bypass_role`). The run preflight is
    optional: when present, the body's run_preflight_blob is base64-decoded
    by Pydantic and the route stores the raw bytes in the BYTEA column;
    the model rejects a half-populated (blob, filename) pair before this
    handler runs.

    Idempotency is keyed on the preflight *content* —
    ``(sequencing_run_idx, run_preflight_sha256)`` via the
    ``sequenced_pool_one_per_run_and_hash`` partial unique index — so the same
    preflight bytes re-uploaded under any filename resolve to the same pool.
    Returns 201 on create, 200 on reuse, 409 on a same-content +
    extra_metadata mismatch, and 409 on a different-content upload that reuses
    an existing filename in the run (the filename index is an independent,
    permanent uniqueness rule — distinct pools must differ in both content and
    filename). The no-preflight case (both blob and filename NULL) is outside
    both partial indexes and always returns 201.

    An explicit `body.sequenced_pool_idx` (the band reserved for legacy Qiita
    preps) is accepted only from a system_admin, 403 otherwise. With a preflight, an
    idx already in use is a 409, and so is a same-content pool that exists at a
    different idx. Without one, the idx is the key: a pool there on the same run with
    no preflight is reused (200) unless the body's extra_metadata differs from the
    stored one (a body without extra_metadata is not compared); a pool at that idx
    on another run, with a preflight, or with different extra_metadata is a 409.

    A create whose colliding pool is deleted before it is read back answers 503 with
    Retry-After: the slot is free again and the same body can be resent.
    """
    if body.sequenced_pool_idx is not None and not user.has_role_at_least(SystemRole.SYSTEM_ADMIN):
        raise HTTPException(status_code=403, detail=_MSG_EXPLICIT_POOL_IDX_REQUIRES_SYSTEM_ADMIN)

    async with tx() as conn:
        try:
            sequenced_pool_idx, created = await insert_sequenced_pool(
                conn,
                sequencing_run_idx=sequencing_run_idx,
                run_preflight_blob=body.run_preflight_blob,
                run_preflight_filename=body.run_preflight_filename,
                created_by_idx=user.principal_idx,
                extra_metadata=body.extra_metadata,
                idx=body.sequenced_pool_idx,
            )
        except asyncpg.UniqueViolationError as exc:
            if exc.constraint_name == "sequenced_pool_pkey":
                raise HTTPException(status_code=409, detail="sequenced_pool_idx already in use")
            raise
        except PayloadMismatch as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "conflicting_field": exc.field,
                    "existing_value": exc.existing_value,
                    "supplied_value": exc.supplied_value,
                },
            )
        except asyncpg.ForeignKeyViolationError:
            # The require_sequencing_run_exists guard above rules this out
            # for the sequencing_run_idx column; a TOCTOU race (run deleted
            # between the guard and the INSERT) lands here and surfaces as 422.
            raise HTTPException(status_code=422, detail=GENERIC_FK_VIOLATION)
        except TransientWriteRaceError as exc:
            raise_for_transient_write_race(exc)

    if not created:
        response.status_code = status.HTTP_200_OK
    return SequencedPoolCreateResponse(sequenced_pool_idx=sequenced_pool_idx)


@router.get(PATH_SEQUENCING_RUN_SEQUENCED_POOL)
async def list_sequenced_pools_route(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _owns_run: None = Depends(require_caller_owns_run()),
) -> SequencedPoolListResponse:
    """List the pools on one sequencing_run, ascending by `sequenced_pool_idx`.

    The read that makes a `sequenced_pool_idx` obtainable. Every other pool-scoped
    route takes one as a path segment or a query filter, and the POST on this same
    path only returns the idx of the pool it just created-or-reused, so a caller who
    did not perform the create had no way to name a pool at all.

    Gated on the RUN's creator (`require_caller_owns_run()`, wet_lab_admin+ bypass),
    as the POST on this path and the aggregate reads under it are. The two
    per-sample reads (QC report, exceptions) stay at a wet_lab_admin floor; naming
    a run's pools discloses nothing about whose samples are on them.

    `require_sequencing_run_exists` fires the 404 before the guard, so a typo'd run
    404s rather than reading as "no pools". An empty list on a real run means the run
    has no pools yet.
    """
    rows, truncated = cap_rows(
        await list_sequenced_pools(
            pool, sequencing_run_idx, limit=_SEQUENCED_POOL_LIST_HARD_CAP + 1
        ),
        _SEQUENCED_POOL_LIST_HARD_CAP,
    )
    pools = []
    for row in rows:
        # asyncpg returns JSONB as text (no codec), as the single-pool read notes.
        data = dict(row)
        if isinstance(data["extra_metadata"], str):
            data["extra_metadata"] = json.loads(data["extra_metadata"])
        pools.append(SequencedPoolSummary.model_validate(data))
    return SequencedPoolListResponse(
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool=pools,
        count=len(pools),
        truncated=truncated,
    )


@router.get(PATH_SEQUENCED_POOL_PREFLIGHT)
async def get_sequenced_pool_preflight(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _sa: ServiceAccount = Depends(require_service_with_scope(Scope.SEQUENCED_POOL_PREFLIGHT_READ)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> SequencedPoolPreflightResponse:
    """Read the (blob, filename) pair for a sequenced_pool. SA-only.

    Called by the bcl-convert prep step (qiita_compute_orchestrator/
    jobs/bcl_convert_prep.py) to materialize the sample sheet from
    the pool's run_preflight SQLite blob.

    Returns 404 when the pool exists but has no preflight populated
    (separate from 'pool not found' / 'pool not in run', which the
    guards above resolve).
    """
    row = await fetch_sequenced_pool_preflight(
        pool,
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
    )
    # The guards have already eliminated the pool-doesn't-exist / pool-
    # in-wrong-run cases; the only remaining None path is "row exists but
    # blob and filename are both NULL". Surface that as a distinct 404.
    if row is None or row["run_preflight_blob"] is None or row["run_preflight_filename"] is None:
        raise HTTPException(
            status_code=404,
            detail=(f"sequenced_pool {sequenced_pool_idx} has no preflight populated"),
        )
    # SequencedPoolPreflightResponse declares `run_preflight_blob` as
    # Pydantic's `Base64Bytes`; the validator treats input bytes as already
    # base64-encoded and decodes them on construction (the matching encoder
    # produces base64 on serialize). The DB column holds the raw blob, so
    # we base64-encode here before construction. Skipping this would either
    # raise (when the blob contains non-base64 bytes) or silently corrupt
    # the value (when the blob happens to look like valid base64).
    return SequencedPoolPreflightResponse(
        run_preflight_blob=base64.b64encode(bytes(row["run_preflight_blob"])),
        run_preflight_filename=row["run_preflight_filename"],
    )


class _LaneUpdateRejected(Exception):
    """run_preflight.update_lane rejected the request — an unsupported platform, a
    post-update NULL/non-NULL lane mix, or a unique ``(prepped_sample, lane)``
    collision. A client-error condition (the route maps it to 422), kept distinct
    from a load failure — a blob that is not a SQLite database, or one written
    against a newer preflight schema than this deployment ships — which must surface
    as 5xx rather than 422."""


def _apply_preflight_lane_update(
    blob: bytes,
    *,
    platform: str,
    from_lane: int | None,
    to_lane: int | None,
    reason: str,
) -> tuple[bytes, int]:
    """Apply ``run_preflight.update_lane`` to a preflight SQLite blob, returning
    the edited bytes and the number of sample rows reassigned.

    The edit lands in the detached copy ``open_blob`` returns; the pending schema
    patches it applies there can change the returned bytes even on a zero-row update,
    which is intended (it keeps a stored preflight current).

    Only update_lane's own ``ValueError`` (bad request) becomes
    ``_LaneUpdateRejected``. A blob that will not load raises ``ValueError`` too, so
    the load is kept outside the ``except`` — ``open_blob`` performs it on entry — and
    propagates as 5xx rather than being mislabeled a bad request."""
    with open_blob(blob) as conn:
        try:
            rows_updated = update_lane(conn, platform, from_lane, to_lane, reason)
        except ValueError as exc:
            raise _LaneUpdateRejected(str(exc)) from exc
        new_blob = dump_db_bytes(conn)
    return new_blob, rows_updated


@router.post(PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE, responses=error_responses(409))
async def update_sequenced_pool_preflight_lane(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    body: SequencedPoolPreflightUpdateLaneRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> SequencedPoolPreflightUpdateLaneResponse:
    """Bulk-reassign the lane on a pool's run-preflight SQLite blob. wet_lab_admin+.

    A POST action (not PATCH): the preflight is not human-readable, so there is no
    ETag for an If-Match optimistic-concurrency PATCH; the not-processed gate plus
    the in-transaction re-check below provide the safety instead. Delegates the
    actual SQLite edit to `run_preflight.update_lane` via `_apply_preflight_lane_update`,
    moving every platform-sample row at `from_lane` to `to_lane` and writing one
    SQLite `change_log` row per reassigned sample carrying the caller's `reason`.

    Auth mirrors the run/pool read routes: a HumanUser with `Scope.PREP_SAMPLE_WRITE`
    and system_role at least wet_lab_admin (no per-creator ownership — a wet-lab
    admin may correct any run's preflight). `require_sequencing_run_exists` /
    `require_sequenced_pool_in_run` front 404 (no such run/pool) and 422 (pool not
    under this run) before the body work.

    Everything below runs in one transaction (the delete route's
    re-gate-inside-the-txn contract): `assert_pool_preflight_editable` re-checks
    against committed state and 409s if the run has been processed (any in-flight
    or completed work ticket on the pool or its samples — a failed or unsubmitted
    run stays editable). This re-check closes the precheck→write window and rejects
    anything committed before it runs, but under the project-default READ COMMITTED
    isolation it does NOT, on its own, serialize against a bcl-convert submission
    whose work_ticket commits *after* this SELECT but before our COMMIT — that
    narrow edit-vs-submit race is the same residual one the delete path carries; a
    general fix is tracked separately. 404 when the pool carries no preflight. 422
    when update_lane rejects the request (bad platform / lane-uniformity violation /
    unique-index collision); a run_preflight schema-version error is left to surface
    as 5xx, not 422."""
    async with tx() as conn:
        try:
            await assert_pool_preflight_editable(conn, sequenced_pool_idx)
        except SequencedPoolNotFound:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx),
            )
        except PreflightNotEditable as exc:
            raise HTTPException(status_code=409, detail=str(exc))

        # Run-scoped read: re-confirms membership and pulls the blob to edit.
        row = await fetch_sequenced_pool_preflight(
            conn,
            sequencing_run_idx=sequencing_run_idx,
            sequenced_pool_idx=sequenced_pool_idx,
        )
        if row is None or row["run_preflight_blob"] is None:
            raise HTTPException(
                status_code=404,
                detail=f"sequenced_pool {sequenced_pool_idx} has no preflight populated",
            )

        try:
            new_blob, rows_updated = _apply_preflight_lane_update(
                bytes(row["run_preflight_blob"]),
                platform=body.platform,
                from_lane=body.from_lane,
                to_lane=body.to_lane,
                reason=body.reason,
            )
        except _LaneUpdateRejected as exc:
            raise HTTPException(status_code=422, detail=str(exc))

        await update_sequenced_pool_preflight_blob(
            conn, sequenced_pool_idx=sequenced_pool_idx, new_blob=new_blob
        )

        # The edit makes any samplesheet a prior bcl_convert_prep produced stale,
        # so drop the pool's COMPLETED step rows in the same transaction: a later
        # `ticket run` redrive must re-run prep against the corrected blob instead
        # of fast-forwarding it. The edit gate above guarantees no pool ticket is
        # in-flight/completed here, so this only ever touches failed-ticket rows.
        await invalidate_completed_steps_for_sequenced_pool(
            conn, sequenced_pool_idx=sequenced_pool_idx
        )

    return SequencedPoolPreflightUpdateLaneResponse(
        sequenced_pool_idx=sequenced_pool_idx, rows_updated=rows_updated
    )


# The rollup columns `PoolReadMetrics` is built from — derived from the model, not
# re-listed, so adding a metric cannot silently miss a construction site. (The model's
# `fraction_passing_quality_filter` is a computed_field, so it is not in `model_fields`
# and is correctly absent here: it is recomputed from the summed counts, never read.)
_POOL_READ_METRIC_FIELDS: tuple[str, ...] = tuple(PoolReadMetrics.model_fields)


def _pool_read_metrics(row: Mapping[str, Any]) -> PoolReadMetrics:
    """The pool read-metric rollup, from any mapping carrying its columns.

    ONE construction site, on purpose. This was hand-built field-by-field in two places
    (the pool GET and the QC-report GET) from the same `fetch_sequenced_pool_read_metrics`
    row, so every new metric had to be added twice — and a missed one is not a crash but a
    silently-null metric on one endpoint only.
    """
    return PoolReadMetrics.model_validate({f: row[f] for f in _POOL_READ_METRIC_FIELDS})


@router.get(PATH_SEQUENCED_POOL_BY_IDX)
async def get_sequenced_pool(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _owns_run: None = Depends(require_caller_owns_run()),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> SequencedPoolResponse:
    """Read one sequenced_pool's metadata plus its compute-on-read read-metric
    rollup: per-stage read-count SUMS over the pool's non-retired
    sequenced_samples, with the passing fraction recomputed from the sums (never
    a mean of per-sample fractions) and total / with-metrics sample counts.

    Nothing is stored at the pool level — the rollup is aggregated at request
    time, so it never drifts when a sample is re-processed or deleted. Same read
    gate as `get_sequencing_run`: a HumanUser with `Scope.PREP_SAMPLE_READ` who
    created the RUN, or any wet_lab_admin+.
    `require_sequenced_pool_in_run` fronts 404 (no such pool) and 422 (pool not
    under this run); the rollup is always present (an unprocessed pool reads as
    NULL sums / 0 counts). The BYTEA `run_preflight_blob` is not surfaced — only
    its filename.
    """
    row = await fetch_sequenced_pool_read_metrics(pool, sequenced_pool_idx)
    # require_sequenced_pool_in_run already 404'd a missing pool, so the fetch
    # returns the now-guaranteed row; guard belt-and-suspenders against a
    # concurrent delete between the dependency and this read.
    if row is None:
        raise HTTPException(
            status_code=404, detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx)
        )
    # Shape via model_validate(dict(row)), like get_sequencing_run: rename idx and
    # pop the aggregate columns into the nested read_metrics, leaving exactly the
    # top-level fields. asyncpg returns JSONB as text (no codec); decode it so the
    # response carries an object.
    data = dict(row)
    data["sequenced_pool_idx"] = data.pop("idx")
    if isinstance(data["extra_metadata"], str):
        data["extra_metadata"] = json.loads(data["extra_metadata"])
    # Build BEFORE popping: the metric columns are the source, and popping them is what
    # leaves `data` holding exactly SequencedPoolResponse's top-level fields.
    data["read_metrics"] = _pool_read_metrics(data)
    for field in _POOL_READ_METRIC_FIELDS:
        data.pop(field)
    return SequencedPoolResponse.model_validate(data)


@router.get(PATH_SEQUENCED_POOL_QC_REPORT)
async def get_sequenced_pool_qc_report(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> PoolQCReport:
    """Read the pool's merged (multiqc-equivalent) QC report: the read-metric
    rollup (same SUMs as the pool metadata endpoint), every non-retired sample's
    persisted raw/filtered qc_report, and the run-level `merged` aggregate over
    them (per-mate histograms summed, means base/read-weighted).

    Everything is compute-on-read — the merge runs at request time over the
    constituent sequenced_samples, so it never drifts when a sample is
    re-processed or deleted. Read gate: a HumanUser with `Scope.PREP_SAMPLE_READ`
    at system_role wet_lab_admin+ — NOT the run-creator gate the pool metadata and
    completion reads use. `samples` carries one row per sequenced_sample with no
    per-study narrowing, and a pool spans studies (the alignment reads below
    narrow for exactly this reason), so admitting the run's creator here would
    hand them QC blobs for samples in studies they hold nothing on. Narrowing this
    to the caller's readable samples would change what `merged` and `sample_count`
    aggregate over, so it is a separate decision — Qiita#529 carries it, along with
    the gate move that depends on it.
    `require_sequenced_pool_in_run` fronts 404 (no such pool) /
    422 (pool not under this run). A pool with no processed samples reads as an
    empty `samples` list and `merged.raw`/`merged.filtered` of None."""
    # Two sequential reads (rollup, then per-sample rows) on separate
    # acquisitions: a concurrent writer between them could momentarily desync the
    # rollup's sample_count from len(samples). Acceptable for a compute-on-read,
    # read-gated human-facing report — a transient count/list mismatch is
    # cosmetic and self-heals on the next read; not worth a serializable txn.
    rollup = await fetch_sequenced_pool_read_metrics(pool, sequenced_pool_idx)
    # require_sequenced_pool_in_run already 404'd a missing pool; guard
    # belt-and-suspenders against a concurrent delete.
    if rollup is None:
        raise HTTPException(
            status_code=404, detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx)
        )
    rows = await fetch_sequenced_pool_sample_qc_reports(pool, sequenced_pool_idx)

    def _report(value: Any) -> dict[str, Any] | None:
        # asyncpg returns JSONB as text (no codec); decode to an object.
        return json.loads(value) if isinstance(value, str) else value

    samples = [
        SampleQCReport(
            prep_sample_idx=row["prep_sample_idx"],
            sequenced_pool_item_id=row["sequenced_pool_item_id"],
            raw_qc_report=_report(row["raw_qc_report"]),
            filtered_qc_report=_report(row["filtered_qc_report"]),
        )
        for row in rows
    ]
    return PoolQCReport(
        sequenced_pool_idx=sequenced_pool_idx,
        sequencing_run_idx=rollup["sequencing_run_idx"],
        sample_count=rollup["sample_count"],
        samples_with_qc_report=sum(1 for s in samples if s.raw_qc_report is not None),
        read_metrics=_pool_read_metrics(rollup),
        merged=merge_qc_reports(samples),
        samples=samples,
    )


async def _readable_pool_prep_samples(
    pool: asyncpg.Pool, *, sequenced_pool_idx: int, caller: Principal
) -> list[int]:
    """The pool's non-retired prep_samples that `caller` may read.

    Pool membership, then the shared per-study read gate
    (`filter_prep_samples_caller_can_read`) — the same one the all-or-nothing
    alignment mint raises on, so a cohort discovered here is one the mint
    accepts. Everything about what "may read" means, including the orphan drop
    and the wet_lab_admin bypass, lives in that guard rather than here.
    """
    prep_sample_idxs = await list_pool_prep_sample_idxs(pool, sequenced_pool_idx)
    access = await filter_prep_samples_caller_can_read(
        pool, caller=caller, prep_sample_idxs=prep_sample_idxs, min_tier=COHORT_MIN_TIER
    )
    return access.readable


@router.get(PATH_SEQUENCED_POOL_ALIGNMENT)
async def list_sequenced_pool_alignments(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> PoolAlignmentList:
    """List the alignments over this pool's samples — the answer to "what has
    been aligned here, against which reference, and is it finished".

    **Narrowed to the caller's readable slice**, not gated on the whole pool. A
    pool spans studies, so 403ing it would make it undiscoverable to someone who
    legitimately owns part of it; narrowing is safe on a listing because no
    scientific result depends on it. The per-study `Tier.VIEWER` check is the
    boundary, which is why this is open to role `user` on ANY pool, where the
    sibling completion rollup admits role `user` only on a run they created.

    Both counts are over the caller's own samples (see `PoolAlignmentSummary`),
    so they agree with what the alignment DoGet mint will accept — that mint is
    all-or-nothing, and showing the pool's real counts here would set the caller
    up for a 403. An alignment the caller can read no sample of is absent
    entirely rather than reported with zero counts.
    """
    prep_sample_idxs = await _readable_pool_prep_samples(
        pool, sequenced_pool_idx=sequenced_pool_idx, caller=caller
    )
    rows = await list_alignments_over_prep_samples(pool, prep_sample_idxs)
    return PoolAlignmentList(
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        alignments=[
            PoolAlignmentSummary(
                alignment_idx=row["alignment_idx"],
                # asyncpg hands JSONB back as str under the default codec.
                params=json.loads(row["params"])
                if isinstance(row["params"], str)
                else row["params"],
                # Hex, not raw bytes: this is a string a client compares against its
                # own `canonical_params_hash(params).hex()` and a manifest publishes.
                params_hash=row["params_hash"].hex(),
                samples_completed=row["samples_completed"],
                samples_total=row["samples_total"],
                status=row["status"],
                deprecation_reason=row["deprecation_reason"],
                superseded_by=row["superseded_by"],
            )
            for row in rows
        ],
    )


@router.get(PATH_SEQUENCED_POOL_ALIGNMENT_COHORT, responses=error_responses(409))
async def get_sequenced_pool_alignment_cohort(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    alignment_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
    include_deprecated: bool = Query(
        default=False, description="List the cohort of a deprecated alignment."
    ),
    include_deprecated_upstream: bool = Query(
        default=False,
        description="List the cohort of an active alignment whose upstream is deprecated.",
    ),
    as_of_event: DecisionSetToken | None = Query(
        default=None,
        description=(
            "Group under this earlier decision set (a `decisions.decision_set`) when"
            f" reading past a deprecated upstream; {AS_OF_SCOPE}."
        ),
    ),
) -> PoolAlignmentCohort:
    """Resolve the cohort to mint an alignment DoGet ticket for: this pool's
    prep_samples that are both readable by the caller and `'completed'` for this
    alignment.

    Two filters. Readability means a cohort this route hands back never 403s at
    the all-or-nothing mint; the mint can still 409 a prep_sample that resolves to
    another alignment of the group (`definition_resolver`). Completion is a first-class state:
    alignment rows are NOT 1:1 with reads (cross-shard routing and paired-end
    mates both multiply rows per read), so the presence of rows says nothing
    about whether a sample is done.

    An empty cohort is a legitimate answer, not a 404 or a 403 — it means
    "nothing here you may mint", and unlike a rejection it does not confirm
    which of the pool's alignments touch data the caller lacks.

    A deprecated alignment with a non-empty cohort is 409 unless
    `include_deprecated` (`alignment_exact_read`): no mint accepts it without the
    flag, so the cohort is not a valid mint body. Checked after the cohort is
    resolved, so the status is told only to a caller who may read some of it, as in
    `authorize_completed_alignment_cohort`. An active alignment whose upstream is
    deprecated is likewise 409 unless `include_deprecated_upstream`
    (`deprecated_upstream_read`).

    For a deprecated alignment under `include_deprecated`, the cohort is the readable
    prep_samples that its exact read (`resolve_exact`) resolves `processed`, and
    `left_out` lists the readable prep_samples the exact read leaves out
    (`definition_resolver.NO_RUN_TO_READ` states the rule), with their biosample
    handles. For an active alignment read past a deprecated upstream under
    `include_deprecated_upstream`, the cohort's prep_samples whose upstream run is
    withdrawn are left out and listed the same way (the rule is stated at the same
    site). A build reading that alignment leaves them out and records them. That
    read resolves each upstream in its group, so it groups under `as_of_event`'s
    decision set when given; the exact read forms no group. An unknown `as_of_event`
    is 422 whichever read runs.
    """
    await require_known_decision_set(pool, as_of_event)
    prep_sample_idxs = await _readable_pool_prep_samples(
        pool, sequenced_pool_idx=sequenced_pool_idx, caller=caller
    )
    cohort = await list_completed_alignment_samples(pool, alignment_idx, prep_sample_idxs)
    left_out: list[PoolAlignmentCohortLeftOut] = []
    alignment = await fetch_alignment_definition_by_idx(pool, alignment_idx)
    if alignment is not None and (cohort or include_deprecated):
        exact = alignment_exact_read(alignment, include_deprecated=include_deprecated)
        admitted: frozenset[DefinitionKind] = frozenset()
        if cohort and not exact:
            admitted = deprecated_upstream_read(
                kind=DefinitionKind.ALIGNMENT,
                idx=alignment_idx,
                upstreams=await deprecated_upstreams(pool, alignment),
                include_deprecated=include_deprecated,
                include_deprecated_upstream=include_deprecated_upstream,
            )
        if exact and prep_sample_idxs:
            cohort, left_out = await _exact_cohort(
                snapshot, caller, alignment_idx, prep_sample_idxs
            )
        elif admitted:
            cohort, left_out = await _upstream_read_cohort(
                snapshot, caller, alignment_idx, cohort, admitted, as_of_event
            )
    return PoolAlignmentCohort(
        sequencing_run_idx=sequencing_run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        alignment_idx=alignment_idx,
        prep_sample_idx=cohort,
        left_out=left_out,
    )


async def _upstream_read_cohort(
    snapshot: TxConnFactory,
    caller: HumanUser,
    alignment_idx: int,
    cohort: list[int],
    admitted: frozenset[DefinitionKind],
    as_of_event: str | None,
) -> tuple[list[int], list[PoolAlignmentCohortLeftOut]]:
    """`cohort` resolved in `alignment_idx`'s group past the `admitted` deprecated
    upstream kinds, under `as_of_event`'s decision set when given: the prep_samples it
    keeps, and those it leaves out (`definition_resolver.upstream_read_left_out`) with
    their biosample handles; both ascending."""
    async with snapshot() as conn:
        resolution = await resolve_group(
            conn,
            kind=DefinitionKind.ALIGNMENT,
            definition_idx=alignment_idx,
            prep_sample_idxs=cohort,
            admitted_upstream_kinds=admitted,
            groups=await load_groups_as_of(conn, as_of_event),
        )
        left = upstream_read_left_out(resolution.samples.values())
        return await _with_handles(conn, caller, cohort, left)


async def _with_handles(
    conn: asyncpg.Connection,
    caller: HumanUser,
    cohort: list[int],
    left: list[SampleResolution],
) -> tuple[list[int], list[PoolAlignmentCohortLeftOut]]:
    """`cohort` less `left`, and `left` as listing entries with their biosample's
    accession and `QB<n>` handle, both None when the caller may not read that
    biosample (`fetch_readable_biosample_handles`)."""
    handles = await fetch_readable_biosample_handles(
        conn, caller=caller, prep_sample_idxs=[r.prep_sample_idx for r in left]
    )
    entries = [
        PoolAlignmentCohortLeftOut(
            prep_sample_idx=r.prep_sample_idx,
            biosample_accession=handle.biosample_accession if handle else None,
            biosample_export_entity_id=handle.export_entity_id if handle else None,
            state=r.state,
            reason=r.reason,
        )
        for r in left
        for handle in [handles.get(r.prep_sample_idx)]
    ]
    gone = {r.prep_sample_idx for r in left}
    return sorted(ps for ps in cohort if ps not in gone), entries


async def _exact_cohort(
    snapshot: TxConnFactory, caller: HumanUser, alignment_idx: int, prep_sample_idxs: list[int]
) -> tuple[list[int], list[PoolAlignmentCohortLeftOut]]:
    """`prep_sample_idxs` read under `alignment_idx` alone (`resolve_exact`): those it
    resolves `processed`, and those it leaves out (`definition_resolver.NO_RUN_TO_READ`
    states the rule), each with its biosample's accession and `QB<n>` handle; both ascending."""
    async with snapshot() as conn:
        resolution = await resolve_exact(
            conn,
            kind=DefinitionKind.ALIGNMENT,
            definition_idx=alignment_idx,
            prep_sample_idxs=prep_sample_idxs,
        )
        processed = [
            ps for ps, r in resolution.samples.items() if r.state is SampleResolutionState.PROCESSED
        ]
        left = exact_read_left_out(resolution.samples.values())
        _, entries = await _with_handles(conn, caller, processed, left)
    return sorted(processed), entries


@router.get(PATH_SEQUENCED_POOL_COMPLETION)
async def get_sequenced_pool_completion(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _owns_run: None = Depends(require_caller_owns_run()),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
    reference_idx: int | None = Query(
        default=None,
        ge=1,
        description=(
            "Optional host reference to scope host-masking completion to: the"
            " buckets then count only masks that used this reference, so"
            " samples_not_submitted means 'not masked against THIS reference'."
        ),
    ),
) -> PoolCompletionStatus:
    """Read the pool's end-to-end processing rollup: per-stage counts of its
    sequenced_samples and the flags derived from them, as `PoolCompletionStatus` defines
    them; no per-sample rows. The run's creator or a wet_lab_admin+ may read it
    (`require_caller_owns_run`). `require_sequenced_pool_in_run` fronts 404 (no
    such pool) / 422 (pool not under this run); a pool with no non-retired sequenced_samples
    reads as all-zero counts."""
    row = await fetch_sequenced_pool_completion(
        pool, sequenced_pool_idx, reference_idx=reference_idx
    )
    demux_state = await fetch_sequenced_pool_demux_state(pool, sequenced_pool_idx)
    return PoolCompletionStatus(
        sequenced_pool_idx=sequenced_pool_idx,
        sequencing_run_idx=sequencing_run_idx,
        reference_idx=reference_idx,
        demux_state=demux_state,
        **row,
    )


def _sequenced_sample_exception_flags(row: Mapping[str, Any]) -> list[str]:
    """Derive the ordered exception flags for one anomalous sample row. Mirrors the
    SQL WHERE in `fetch_sequenced_pool_sample_exceptions`, so every row that query
    returns yields at least one flag. `unprocessed` (no metrics) and `no_reads`
    (processed, 0 survived) are mutually exclusive; `failed_ticket` is a FAILED
    read-mask ticket with no COMPLETED one.

    That is a ticket question, so it does not track the completion rollup's
    buckets: a withdrawn run has a COMPLETED ticket and raises no flag here while
    the rollup counts it `samples_invalidated`, and a block-masked sample has no
    per-sample ticket at all. An operator reconciling the two surfaces will find
    samples the rollup reports as unusable that this drill-down does not
    list."""
    flags: list[str] = []
    if row["raw_read_count_r1r2"] is None:
        flags.append("unprocessed")
    elif (row["quality_filtered_read_count_r1r2"] or 0) == 0:
        flags.append("no_reads")
    if row["biosample_accession"] is None:
        flags.append("missing_biosample_accession")
    if row["ena_sample_accession"] is None:
        flags.append("missing_ena_sample_accession")
    if row["ena_experiment_accession"] is None:
        flags.append("missing_ena_experiment_accession")
    if row["ena_run_accession"] is None:
        flags.append("missing_ena_run_accession")
    if row["has_failed"] and not row["has_completed"]:
        flags.append("failed_ticket")
    return flags


@router.get(PATH_SEQUENCED_SAMPLE_EXCEPTIONS)
async def get_sequenced_pool_exceptions(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> PoolExceptionsResponse:
    """Read the pool's exception drill-down: only the anomalous non-retired
    sequenced_samples — no usable reads (unprocessed or zero survived), missing any
    of the four submission accessions, or a genuinely-failed read-mask ticket —
    each with the `flags` naming why. The actionable subset of the roster, so an
    operator sees what needs attention without scanning every sample.

    Compute-on-read; `count` is `len(samples)` and a clean pool returns
    `count=0, samples=[]`. Same read gate and 404/422 fronting as the pool
    metadata / completion endpoints."""
    rows = await fetch_sequenced_pool_sample_exceptions(pool, sequenced_pool_idx)
    samples = [
        SequencedSampleException(
            sequenced_sample_idx=r["sequenced_sample_idx"],
            prep_sample_idx=r["prep_sample_idx"],
            biosample_accession=r["biosample_accession"],
            quality_filtered_read_count_r1r2=r["quality_filtered_read_count_r1r2"],
            flags=_sequenced_sample_exception_flags(r),
        )
        for r in rows
    ]
    return PoolExceptionsResponse(
        sequenced_pool_idx=sequenced_pool_idx,
        sequencing_run_idx=sequencing_run_idx,
        count=len(samples),
        samples=samples,
    )


@router.get(PATH_SEQUENCED_POOL_WORK_TICKET_SUMMARY)
async def get_sequenced_pool_work_ticket_summary(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _owns_run: None = Depends(require_caller_owns_run()),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> PoolWorkTicketSummary:
    """Read the pool's read-mask work-ticket rollup: coverage (samples with vs.
    without a read-mask ticket) plus per-STATE ticket counts (tickets as the
    denominator — no per-sample precedence collapse, unlike the completion
    rollup's buckets).

    Coverage and the state counts come from the same read-mask-ticket source and
    one connection, so the two halves of one response share a denominator and a
    snapshot. Neither comes from the completion rollup, whose buckets are keyed
    on the masking gate and answer a different question — a block-masked sample
    is masked and has no read-mask ticket at all. `ticket_state_counts` carries
    every WorkTicketState (states with no tickets read 0). Compute-on-read; same
    read gate and 404/422 fronting as the pool completion endpoint."""
    # One connection for both reads: they are two halves of one response and a
    # separate acquisition each would read them from two snapshots, so a
    # concurrent writer could land between the denominator and the state counts.
    async with pool.acquire() as conn:
        coverage = await fetch_sequenced_pool_read_mask_coverage(conn, sequenced_pool_idx)
        state_counts = await fetch_sequenced_pool_read_mask_ticket_state_counts(
            conn, sequenced_pool_idx
        )
    sample_count = coverage["sample_count"]
    with_ticket = coverage["samples_with_ticket"]
    return PoolWorkTicketSummary(
        sequenced_pool_idx=sequenced_pool_idx,
        sequencing_run_idx=sequencing_run_idx,
        sample_count=sample_count,
        read_mask=PoolReadMaskCoverage(
            samples_with_read_mask_ticket=with_ticket,
            samples_without_read_mask_ticket=sample_count - with_ticket,
        ),
        # Fill every state so the map is complete regardless of which appear in the DB.
        ticket_state_counts={s.value: state_counts.get(s.value, 0) for s in WorkTicketState},
    )


@router.post(
    PATH_SEQUENCED_POOL_BLOCK_MASK_PLAN,
    status_code=status.HTTP_202_ACCEPTED,
    responses=error_responses(409, 410, 503),
)
async def submit_block_mask_plan(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    body: BlockMaskPlanRequest,
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
) -> BlockMaskPlanResponse:
    """Plan + submit the pool's bulk-block read masking in ONE call — the
    block-compute analog of the per-prep_sample submit-host-filter-pool fan-out.

    Resolves each prep_sample's `mask_idx` (shared identity with per-prep_sample read-mask),
    partitions by mask, tiles each partition into fixed ~10M-read blocks, persists
    the `block`/`block_member` cover-map + a PENDING `mask_sample` gate per prep_sample,
    creates one block work_ticket per block, held for the fan-out pump to release.
    Returns the plan (blocks + tickets + partition/prep_sample counts) with HTTP 202; a
    pool with nothing to do returns 202 with zero counts.

    Same gate as the pool read/QC endpoints — a HumanUser with
    `Scope.PREP_SAMPLE_WRITE` at system_role ≥ wet_lab_admin (host filtering / QC
    is a privileged lab operation; matches the read-mask audience).
    `require_sequenced_pool_in_run` fronts 404 (no such pool) / 422 (pool not
    under this run). Host-ref coherence (minimap2⇒rype) is validated on the model.
    """
    # Dispatch is fire-and-forget in-process; refuse if the orchestrator hop is
    # unconfigured rather than minting blocks whose tickets can never run.
    if request.app.state.compute_backend_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="compute orchestrator not configured (COMPUTE_ORCHESTRATOR_URL unset)",
        )

    # The block workflow ships out-of-tree (qiita-admin actions sync). If it is
    # not yet registered the ticket INSERT would FK-violate mid-plan; front it
    # with a clear 503 so the operator syncs actions rather than seeing a 500.
    action_enabled = await pool.fetchval(
        "SELECT enabled FROM qiita.action WHERE action_id = $1 AND version = $2",
        block_planner.BLOCK_MASK_ACTION_ID,
        block_planner.BLOCK_MASK_ACTION_VERSION,
    )
    if action_enabled is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                f"block-mask workflow "
                f"({block_planner.BLOCK_MASK_ACTION_ID}/{block_planner.BLOCK_MASK_ACTION_VERSION})"
                " is not registered; run `qiita-admin actions sync`"
            ),
        )
    if not action_enabled:
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail=(
                f"block-mask workflow "
                f"({block_planner.BLOCK_MASK_ACTION_ID}/{block_planner.BLOCK_MASK_ACTION_VERSION})"
                " is deprecated"
            ),
        )

    # The mask identity folds in a hash of the canonical adapter set to exactly
    # match the per-sample read-mask mint (so the two collapse to one mask_idx).
    # The planner helper decides inclusion the same way the runner does — gated on
    # the read-mask workflow declaring adapter_parquet AND a default reference
    # being configured — and materializes it once (a data-plane hop) only then.
    try:
        adapter_set_hashes = await block_planner.resolve_block_mask_adapter_hash(
            pool,
            default_adapter_reference_idx=request.app.state.settings.default_adapter_reference_idx,
            data_plane_url=data_plane_url,
            signing_key=signing_key,
            staging_root=staging_root,
            sequencing_run_idx=sequencing_run_idx,
            sequenced_pool_idx=sequenced_pool_idx,
        )
    except block_planner.AdapterMaterializationUnavailable as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    try:
        summary = await block_planner.plan_and_submit_blocks(
            pool,
            app=request.app,
            sequencing_run_idx=sequencing_run_idx,
            sequenced_pool_idx=sequenced_pool_idx,
            force_decision=block_planner.force_decision_from(
                force=body.force,
                host_rype_reference_idx=body.host_rype_reference_idx,
                host_minimap2_reference_idx=body.host_minimap2_reference_idx,
            ),
            only_missing=body.only_missing,
            adapter_set_hashes=adapter_set_hashes,
            originator_principal_idx=user.principal_idx,
            block_action_id=block_planner.BLOCK_MASK_ACTION_ID,
            block_action_version=block_planner.BLOCK_MASK_ACTION_VERSION,
        )
    except block_planner.PoolHostFilterRefusal as exc:
        raise _host_filter_refusal_http(exc) from exc
    except block_planner.HostReferenceNotReady as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except MaskDefinitionDeprecated as exc:
        # The config this plan would mint against is void. 409, not the
        # unmapped 500 an unhandled raise gives: the request is well-formed
        # and would have succeeded before the deprecation.
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=exc.detail) from exc
    except (block_planner.BlockPlanSampleGainedReads, block_planner.BlockPlanMaskEdited) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except block_planner.BlockMaskResubmitError as exc:
        # A sample already gated for the resolved mask would be re-masked
        # (completed → read_mask double-write) or wedged (pending → duplicate
        # covering block). Mirror the pool resubmit 409; the remedy is in
        # BlockMaskResubmitError.
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": str(exc),
                "conflicting_prep_sample_idxs": exc.conflicting_prep_sample_idxs,
                "mask_idxs": exc.mask_idxs,
            },
        ) from exc
    return BlockMaskPlanResponse(**summary)


@router.post(
    PATH_SEQUENCED_POOL_ALIGN_PLAN,
    status_code=status.HTTP_202_ACCEPTED,
    responses=error_responses(409, 410, 503),
)
async def submit_align_plan(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    body: AlignPlanRequest,
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> AlignPlanResponse:
    """Plan + submit the pool's bulk-block sharded alignment in ONE call — the
    align analog of block-mask-plan.

    Selects the pool's prep_samples masked-complete under the caller-supplied `mask_idx`
    (alignment does NOT re-derive the mask config — the caller names the mask its
    reads were produced under), mints one `alignment_idx` over the sharded reference
    + aligner + shard-set + mask, tiles them into fixed ~10M-read blocks, persists
    the `block`/`block_member` cover-map + a PENDING `alignment_sample` gate per
    prep_sample, creates one block work_ticket per block, held for the fan-out pump to
    release. Returns the plan (blocks + tickets + partition/prep_sample counts) with
    HTTP 202; a pool with nothing to align (all prep_samples still masking, or none
    masked under this mask) returns 202 with zero counts.

    Same gate as block-mask-plan — a HumanUser with `Scope.PREP_SAMPLE_WRITE` at
    system_role ≥ wet_lab_admin (alignment re-materializes host-depleted,
    human-derived reads, a privileged lab operation).
    `require_sequenced_pool_in_run` fronts 404 (no such pool) / 422 (pool not under
    this run). A nonexistent `mask_idx` is 404; a mask under which no pool prep_sample is
    masked-complete is 422.
    """
    # Dispatch is fire-and-forget in-process; refuse if the orchestrator hop is
    # unconfigured rather than minting blocks whose tickets can never run.
    if request.app.state.compute_backend_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="compute orchestrator not configured (COMPUTE_ORCHESTRATOR_URL unset)",
        )

    # The align workflow ships out-of-tree (qiita-admin actions sync). If it is not
    # yet registered the ticket INSERT would FK-violate mid-plan; front it with a
    # clear 503 so the operator syncs actions rather than seeing a 500.
    action_enabled = await pool.fetchval(
        "SELECT enabled FROM qiita.action WHERE action_id = $1 AND version = $2",
        align_planner.ALIGN_ACTION_ID,
        align_planner.ALIGN_ACTION_VERSION,
    )
    if action_enabled is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                f"align workflow "
                f"({align_planner.ALIGN_ACTION_ID}/{align_planner.ALIGN_ACTION_VERSION})"
                " is not registered; run `qiita-admin actions sync`"
            ),
        )
    if not action_enabled:
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail=(
                f"align workflow "
                f"({align_planner.ALIGN_ACTION_ID}/{align_planner.ALIGN_ACTION_VERSION})"
                " is deprecated"
            ),
        )

    # The caller names the mask_idx to align under; the planner selects the pool's
    # samples whose mask_sample gate is 'completed' under it. Alignment does not
    # re-derive the mask config, so there is no adapter-set / host resolution here.
    try:
        summary = await align_planner.plan_and_submit_alignments(
            pool,
            app=request.app,
            sequencing_run_idx=sequencing_run_idx,
            sequenced_pool_idx=sequenced_pool_idx,
            reference_idx=body.reference_idx,
            mask_idx=body.mask_idx,
            only_missing=body.only_missing,
            originator_principal_idx=user.principal_idx,
            align_action_id=align_planner.ALIGN_ACTION_ID,
            align_action_version=align_planner.ALIGN_ACTION_VERSION,
        )
    except align_planner.AlignNoMasksFound as exc:
        # No pool sample is masked under the named mask_idx — loud 422, not a silent
        # 202/0 (the caller named a mask this pool was not masked under).
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except align_planner.AlignMaskNotFound as exc:
        # The named mask_idx does not exist (a client-supplied identifier).
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except align_planner.AlignMaskDeprecated as exc:
        # The mask exists but its config is void, so new results must not be built
        # on it. 409, not 404: the request is well-formed and would have succeeded
        # before the deprecation.
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except align_planner.AlignReferenceNotFound as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except align_planner.AlignUnsupportedPlatform as exc:
        # The run's platform has no defined sharded aligner (only Illumina / PacBio
        # HiFi / Nanopore are alignable) — a request the server can't process.
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except align_planner.AlignReferenceNotReady as exc:
        # Reference exists but is not ACTIVE + sharded — the operator must build /
        # shard it (or wait for it to go active) before aligning against it.
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except (
        align_planner.AlignDefinitionDeprecated,
        align_planner.AlignPlanDefinitionEdited,
    ) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except align_planner.AlignResubmitError as exc:
        # The exception's message carries the way out for each gate state.
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": str(exc),
                "alignment_idx": exc.alignment_idx,
                "conflicting_prep_sample_idxs": exc.conflicting_prep_sample_idxs,
            },
        ) from exc
    return AlignPlanResponse(**summary)


@router.delete(PATH_SEQUENCED_POOL_BY_IDX, responses=error_responses(409, 502))
async def delete_sequenced_pool(
    sequencing_run_idx: Annotated[int, Field(gt=0)],
    sequenced_pool_idx: Annotated[int, Field(gt=0)],
    force: bool = False,
    pool: asyncpg.Pool = Depends(get_db_pool),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
    _scope: Principal = Depends(require_scope(Scope.SEQUENCED_POOL_DELETE)),
    _run_exists: None = Depends(require_sequencing_run_exists),
    _pool_in_run: None = Depends(require_sequenced_pool_in_run),
) -> SequencedPoolDeleteResponse:
    """Delete a sequenced_pool — its Postgres subtree, the DuckLake `read`/
    `read_mask` rows its prep_samples produced, and the durable staged read
    copies on disk. Other DuckLake tables keep their rows for those
    prep_samples. system_admin only (`sequenced_pool:delete`). Mirrors
    DELETE /reference.

    The Postgres cascade removes the pool row plus every sequenced_sample /
    prep_sample under it, their metadata, study links, and pool-/sample-scoped
    work tickets. What survives, by design: the parent `sequencing_run` (it may
    hold other pools) and the underlying `biosample` rows (a biosample is a
    physical sample shared across studies, not pool-owned — the cascade stops at
    prep_sample). Because sequenced_sample↔prep_sample is 1:1 and each
    sequenced_sample belongs to one pool, the deleted prep_samples are
    exclusive to this pool. They are removed outright, which severs **every**
    study link they hold — not only the run/pool the operator is thinking of. It also
    deletes the qiita-origin genomes this pool's assemblies minted, which retires any
    published `QF<n>` handle naming one (`exported_feature.genome_idx` is ON DELETE SET
    NULL behind a retire trigger), and it retires every published `QM<n>` and `QL<n>`
    handle naming one of the prep_samples (`delete_sequenced_pool_cascade` says how).

    Gating: in-flight work tickets (pending/queued/processing) block the delete
    unconditionally (409), as does a qiita-origin genome from one of these
    prep_samples that a reference claims through `qiita.feature_genome` — `force`
    does not override that one, because it cannot make the genome deletable.
    Terminal work tickets (completed/no_data/failed), prep_samples published into a
    study, and samples carrying an ENA accession each block it unless `force=true`.

    The DuckLake purge (the `read`/`read_mask` rows the pool's bcl-convert run
    wrote, keyed by prep_sample_idx) runs first, then the Postgres teardown —
    same data-plane → Postgres-last ordering as DELETE /reference, chosen so the
    op is retriable: the data-plane delete is one DuckLake transaction
    (all-or-nothing, idempotent), and the `sequenced_pool` row a retry keys off
    is removed last. A transport/data-plane failure 502s with nothing removed.

    Two ordering subtleties, both narrow (system_admin-only, sub-second):
      * The DuckLake read purge precedes the in-tx re-gate, so if a ticket goes
        in-flight in the precheck→purge window, its `read` rows are gone before
        the re-gate aborts the Postgres teardown (409). That job would then fail
        for missing reads, and the DELETE keeps 409ing until it drains; a retry
        once it's terminal completes the delete (the purge is idempotent). This
        is the same class of pre-commit-destructive window reference delete
        accepts — closing it fully would need row locking we deliberately avoid
        here.
      * The staged-read reaper, by contrast, runs only *after* the Postgres
        teardown commits — so an aborted teardown never removes the durable
        `read.parquet` inputs out from under a surviving in-flight job. On the
        rare crash between commit and reap, the staged copies leak (storage
        only) and are left for a future maintenance pass.

    Reclaiming the orphaned Parquet bytes the logical DuckLake delete leaves
    behind is likewise not yet automated (same as reference).
    """
    # `require_sequenced_pool_in_run` already fronted existence (404) and
    # parent-run consistency (422), so the SequencedPoolNotFound arm here is
    # belt-and-suspenders for the precheck — kept because the action owns its
    # own existence contract and the in-tx re-gate below CAN legitimately hit
    # it (a concurrent delete between the guard and the teardown). The precheck
    # returns the pool's prep_sample set (exclusive to this pool) — the keys the
    # DuckLake purge and staged-reads reaper below operate on.
    try:
        prep_sample_idxs = await assert_sequenced_pool_deletable(
            pool, sequenced_pool_idx, force=force
        )
    except SequencedPoolNotFound:
        raise HTTPException(
            status_code=404, detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx)
        )
    except SequencedPoolDeleteBlocked as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    # DuckLake data first (idempotent, atomic delete-by-prep_sample_idx in the
    # data plane). A FlightError or DataPlaneRefused here means nothing has been removed
    # yet, so both are a 502: after a FlightError the operator can re-run the idempotent
    # DELETE; a refusal is refused again until what it names is fixed.
    try:
        purge = await delete_pool_reads_data(
            prep_sample_idxs=prep_sample_idxs,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
    except (_flight.FlightError, DataPlaneRefused) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"data plane sequenced-pool read purge failed; nothing removed yet: {exc}",
        ) from exc

    # Re-gate inside the teardown transaction to close the precheck→cascade
    # window: a work ticket that went in-flight since the precheck must abort
    # the teardown (and 409 loudly) rather than be silently deleted. Under
    # force=True the two that still abort here are a *new in-flight* ticket and a
    # reference claim on one of these prep_samples' genomes — terminal tickets,
    # published links, and ENA samples are the cascade's to delete.
    async with tx() as conn:
        try:
            await assert_sequenced_pool_deletable(conn, sequenced_pool_idx, force=True)
        except SequencedPoolNotFound:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx),
            )
        except SequencedPoolDeleteBlocked as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        counts = await delete_sequenced_pool_cascade(conn, sequenced_pool_idx)

    # Durable per-sample staged read copies — reaped only AFTER the teardown
    # commits, so an aborted teardown (re-gate 409) never strips the staged
    # inputs from a surviving in-flight job. Best-effort; never fails the delete.
    # Off the event loop: each copy is a directory of parts to remove.
    staged_reads_reaped = await asyncio.to_thread(reap_staged_reads, staging_root, prep_sample_idxs)

    return SequencedPoolDeleteResponse(
        sequenced_pool_idx=sequenced_pool_idx,
        read_rows_deleted=purge.get("read_rows_deleted", 0),
        read_mask_rows_deleted=purge.get("read_mask_rows_deleted", 0),
        staged_reads_reaped=staged_reads_reaped,
        **counts,
    )


@router.post(PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID)
async def lookup_run_by_instrument_run_id(
    body: SequencingRunLookupByInstrumentRunIdRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> NaturalKeyLookupResponse:
    """Resolve a list of instrument_run_id values to sequencing_run_idx.

    Auth: HumanUser with Scope.PREP_SAMPLE_READ. The response is only the
    (instrument_run_id, idx) mapping — no run columns — so resolution does
    not itself disclose row contents; reading a row goes through
    GET /sequencing-run/{idx}. `missing` lists input-order-deduped ids that
    did not resolve.
    """
    # user is read only to keep the dependency chain explicit — no
    # per-caller filter runs here (see auth docstring).
    _ = user
    lookup_response = await resolve_natural_keys(
        values=body.instrument_run_ids,
        fetcher=partial(fetch_sequencing_run_idxs_by_instrument_run_id, pool),
        return_key=IDX_KEY,
    )
    return lookup_response

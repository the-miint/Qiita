"""Work-ticket lifecycle routes.

`POST /api/v1/work-ticket` — submit a new ticket. Validates the action
exists & is enabled, that the caller is in the action's audience, that
the scope_target.kind matches the action's target_kind, and that no
existing ticket for the same `(scope_target, action_id, action_version)`
is in a non-terminal state (disallow-without-delete). On success: INSERT
the row, fire `schedule_dispatch` to start the workflow in the background,
return 202 with the ticket id and state.

`GET /api/v1/work-ticket/summary` — the caller's own tickets: counts by state, the
tickets running now, and the tickets that need the caller's attention.

`GET /api/v1/work-ticket/{idx}/step` — the ticket's step attempts, with each failed
attempt's failure kind and reason. Same visibility as the single-ticket read.

`POST /api/v1/work-ticket/{idx}/dismiss` — the originator takes a ticket off "needs
your attention" (`ticket_dismissal`).

`GET /api/v1/work-ticket/{idx}` — read a single ticket. Returns the full
WorkTicket model (state, action info, scope target, action context, retry
accounting, failure surface, timestamps) so a polling CLI can render
everything in one round trip. Auth: the originator passes; wet_lab_admin+
bypasses; everyone else gets 404 (not 403 — see the route docstring for
why non-owners cannot distinguish a missing ticket from one they lack
access to).

`POST /api/v1/work-ticket/{idx}/run` — operator override. State-aware:

| Current state | Behavior                                          |
|---------------|---------------------------------------------------|
| PENDING       | Start dispatch (recovery from a lost create-task) |
| QUEUED        | 409 — already dispatching                         |
| PROCESSING    | 409 — already running                             |
| COMPLETED     | 409 — terminal                                    |
| NO_DATA       | 409 — terminal (empty-well outcome)               |
| FAILED        | Reset → PENDING and dispatch (manual restart)     |
| CANCELLED     | Reset → PENDING and dispatch (redrive after fix)  |

The caller must be the originator or wet_lab_admin+ (else 404), and must pass the submit
gates for the stored ticket.

A download-ena-study redrive re-runs every step against the live roster. It is
refused (409) when a newer download ticket exists for the pool, and when a FAILED
ticket still has a live job holding the old roster.

The claim inside `runner._claim_for_dispatch` prevents double-dispatch even if
`/run` races with the implicit dispatch fired by submission.

Auth: every route here requires the caller to be in the action's
`audience` (humans by `system_role`, or service accounts) AND to hold
all of `action.scopes`. prep_sample-scoped submissions additionally
require the caller to have `Tier.ADMIN` on every non-retired study
linked to the prep_sample (wet_lab_admin+ bypass), see
`_check_prep_sample_study_access` in `work_ticket_submit`. Reference- and study_prep-scoped
submissions carry no per-resource gate at this layer; the action's
own audience / scope choices are the policy.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import asdict
from typing import Any

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from qiita_common.actions import (
    DOWNLOAD_ENA_STUDY_ACTION_ID,
    STEP_STDERR_FILENAME,
    STEP_STDOUT_FILENAME,
)
from qiita_common.api_paths import (
    PATH_WORK_TICKET_BY_IDX,
    PATH_WORK_TICKET_CANCEL,
    PATH_WORK_TICKET_DISMISS,
    PATH_WORK_TICKET_DISPATCH_CAP,
    PATH_WORK_TICKET_FANOUT,
    PATH_WORK_TICKET_FANOUT_COHORT,
    PATH_WORK_TICKET_FANOUT_COHORT_PUMP,
    PATH_WORK_TICKET_PREFIX,
    PATH_WORK_TICKET_ROOT,
    PATH_WORK_TICKET_RUN,
    PATH_WORK_TICKET_STEP,
    PATH_WORK_TICKET_STEP_LOGS,
    PATH_WORK_TICKET_SUMMARY,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import (
    DISPATCH_MAX_INFLIGHT_CHOICES,
    LEGACY_IDX_RESERVED_CEILING,
    NON_TERMINAL_WORK_TICKET_STATES,
    REDRIVABLE_WORK_TICKET_STATES,
    RUN_APPLICABLE_WORK_TICKET_STATES,
    STUDY_EXPORT_PREFIX,
    DispatchCapOverrideRequest,
    DispatchCapStatus,
    FailureType,
    FanoutCohortKind,
    FanoutListResponse,
    FanoutOverrideRequest,
    FanoutPumpResponse,
    ScopeTargetKind,
    StepProgressState,
    WorkTicket,
    WorkTicketCancelRequest,
    WorkTicketCancelResponse,
    WorkTicketCancelResult,
    WorkTicketCreateRequest,
    WorkTicketDismissal,
    WorkTicketGroup,
    WorkTicketListResponse,
    WorkTicketReadOutcome,
    WorkTicketResponse,
    WorkTicketState,
    WorkTicketStep,
    WorkTicketStepListResponse,
    WorkTicketStepLogs,
    WorkTicketSummary,
    WorkTicketSummaryResponse,
    handle_pattern,
)
from qiita_common.models.work_ticket import (
    WORK_TICKET_LIST_DEFAULT_LIMIT,
    WORK_TICKET_LIST_MAX_LIMIT,
)

from ..auth.guards import (
    check_scope,
    require_authenticated,
    require_readable_study,
    require_scope,
    resource_not_found_detail,
)
from ..auth.principal import HumanUser, Principal, ServiceAccount, get_current_principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory
from ..dispatch import (
    dispatch_semaphore,
    schedule_dispatch,
)
from ..ena_import.registration import download_ticket_has_live_job, fetch_pool_download_ticket
from ..error_responses import error_responses
from ..fanout_dispatch import (
    COHORT_BUILDERS,
    FanoutCohort,
    active_cohorts,
    clear_override,
    cohort_status,
    overridden_cohorts,
    set_override,
    top_up_dispatch,
)
from ..repositories.alignment_definition import (
    AlignmentDefinitionDeprecated,
    lock_active_alignment,
)
from ..repositories.block import BLOCK_ABANDONED
from ..repositories.exported_entity import fetch_study_idx_by_export_entity_id
from ..repositories.mask_definition import MaskDefinitionDeprecated, lock_active_mask
from ..repositories.reference_handle import reference_label
from ..repositories.reference_index import removed_build_of_ticket
from ..runner import _fetch_action
from ..step_progress import StepProgressMismatch, check_ticket_step_progress, load_step_progress
from ..ticket_dismissal import dismiss_work_ticket, dismissed_sql
from ..ticket_redrive import (
    ReapPending,
    drop_dead_step_rows,
    reset_ticket_to_pending,
    sees_reap_note,
)
from ..work_ticket_cancel import WorkTicketNotFound, cancel_work_ticket
from ..work_ticket_submit import (
    _reset_failed_reference_scope_for_dispatch,
    authorize_redrive,
    require_compute_backend_client_dependency,
    submit_work_ticket_core,
)
from ..work_ticket_summary import SummaryGroup, summary_group
from ..workspace import read_step_log_tail, step_attempt_dir, step_logs_dir, ticket_workspace
from ._helpers import cap_rows

_log = logging.getLogger(__name__)

# Step-logs tail bounds. Defaults err small so a routine `qiita ticket logs`
# stays readable; the caller can widen `tail_lines` up to the byte ceiling
# (`STEP_LOG_TAIL_MAX_BYTES`).
_STEP_LOGS_DEFAULT_TAIL_LINES = 200
_STEP_LOGS_MAX_TAIL_LINES = 5000

# /run applies to RUN_APPLICABLE_WORK_TICKET_STATES. Everything else is refused. The
# not-applicable set is the COMPLEMENT of the applicable set, so a new
# WorkTicketState defaults to REFUSED — the safe direction; listing the refused
# states positively would silently make a new state runnable.
# FAILED and CANCELLED both redrive in place (reset → PENDING + dispatch), but they
# differ in what they leave behind. A CANCELLED ticket has no in-flight job (the
# cancel scancelled it). A FAILED one MAY still have one: an OOM-killed step
# escalates and submits attempt N+1, so a ticket that then fails leaves that attempt
# live with a real slurm_job_id. The redrive's step-row cleanup keys off exactly that
# difference — see the DELETE in the redrive branch. PENDING just (re)dispatches a
# lost create-time task.
_RUN_NOT_APPLICABLE_STATES = tuple(
    state.value for state in WorkTicketState if state.value not in RUN_APPLICABLE_WORK_TICKET_STATES
)

# /run's guarded UPDATEs bind the state they read; a concurrent change loses the race.
_RUN_STATE_CHANGED = "work_ticket state changed under /run; retry"

router = APIRouter(prefix=PATH_WORK_TICKET_PREFIX, tags=["work-ticket"])


# How a ticket's target reaches a study, per target kind, for GET /work-ticket's
# `study` filter: the `qiita.work_ticket` column that names the target, and a query
# for the targets of that kind that reach the study, with `{study}` the bound study
# idx. A study_prep ticket names its study. A prep_sample, pool or block ticket
# reaches every study that its prep_samples are linked to, retired links included, as
# the list keeps a retired prep_sample's tickets. A reference ticket reaches none.
# Each query is uncorrelated; on the measured data set (`_fetch_tickets_reaching_study`),
# EXPLAIN showed each one run once per list query. Checked
# against ScopeTargetKind below, so a new kind fails at import until it has an entry.
_STUDY_ARM_BY_TARGET_KIND: dict[ScopeTargetKind, tuple[str, str | None] | None] = {
    ScopeTargetKind.STUDY_PREP: ("study_idx", None),
    ScopeTargetKind.PREP_SAMPLE: (
        "prep_sample_idx",
        "SELECT pst.prep_sample_idx FROM qiita.prep_sample_to_study pst"
        " WHERE pst.study_idx = {study}",
    ),
    ScopeTargetKind.SEQUENCED_POOL: (
        "sequenced_pool_idx",
        "SELECT DISTINCT pss.sequenced_pool_idx FROM qiita.sequenced_sample pss"
        " JOIN qiita.prep_sample_to_study pst ON pst.prep_sample_idx = pss.prep_sample_idx"
        " WHERE pst.study_idx = {study}",
    ),
    ScopeTargetKind.BLOCK: (
        "block_idx",
        "SELECT DISTINCT bm.block_idx FROM qiita.block_member bm"
        " JOIN qiita.prep_sample_to_study pst ON pst.prep_sample_idx = bm.prep_sample_idx"
        " WHERE pst.study_idx = {study}",
    ),
    ScopeTargetKind.REFERENCE: None,
}
if set(_STUDY_ARM_BY_TARGET_KIND) != set(ScopeTargetKind):
    raise RuntimeError(
        "_STUDY_ARM_BY_TARGET_KIND does not name every ScopeTargetKind:"
        f" {sorted(set(ScopeTargetKind) ^ set(_STUDY_ARM_BY_TARGET_KIND))}"
    )

_STUDY_HANDLE_RE = re.compile(handle_pattern(STUDY_EXPORT_PREFIX))
_CLASSIC_STUDY_ID_RE = re.compile(r"[0-9]+")
# The longest `study` value either form can take. A study handle is the prefix and
# the `qiita.exported_entity.idx` BIGINT identity, at most 19 digits; a classic id is
# below LEGACY_IDX_RESERVED_CEILING and shorter.
_STUDY_FILTER_MAX_LENGTH = len(STUDY_EXPORT_PREFIX) + len(str(2**63 - 1))


def _study_arms(alias: str, placeholder: str, *, collect: bool) -> str:
    """The OR of `_STUDY_ARM_BY_TARGET_KIND`'s arms over the ticket row `alias`,
    `placeholder` binding the study idx. `collect` matches a target column against an
    array of the targets (`= ANY(ARRAY(...))`); otherwise against the subquery
    (`IN (...)`). On the measured data set (`_fetch_tickets_reaching_study`), EXPLAIN
    showed the array form read through the target columns' indexes as a bitmap scan,
    and the subquery form hashed and tested against each ticket read."""
    arms = []
    for kind, arm in _STUDY_ARM_BY_TARGET_KIND.items():
        if arm is None:
            continue
        column, targets = arm
        if targets is None:
            match = f"{alias}.{column} = {placeholder}"
        elif collect:
            match = f"{alias}.{column} = ANY(ARRAY({targets.format(study=placeholder)}))"
        else:
            match = f"{alias}.{column} IN ({targets.format(study=placeholder)})"
        arms.append(f"({alias}.scope_target_kind = '{kind.value}' AND {match})")
    return "(" + " OR ".join(arms) + ")"


def _work_ticket_list_sql(conditions: list[str], limit_placeholder: str) -> str:
    """GET /work-ticket's query: the ticket rows matching every condition, newest
    first, at most the limit that `limit_placeholder` binds."""
    where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
    return (
        f"SELECT {_WORK_TICKET_SUMMARY_COLUMNS}{_WORK_TICKET_SUMMARY_FROM_WITH_READ_OUTCOME}"
        f"{where} ORDER BY wt.work_ticket_idx DESC LIMIT {limit_placeholder}"
    )


# For a page of `limit` rows, the study filter's walk reads the tickets whose
# work_ticket_idx is at most `(limit + 1) * _STUDY_WALK_TICKETS_PER_ROW` below the
# newest ticket's (`_fetch_tickets_reaching_study` gives the measurements behind 40).
_STUDY_WALK_TICKETS_PER_ROW = 40


async def _fetch_tickets_reaching_study(
    conn: asyncpg.Connection,
    conditions: list[str],
    args: list[Any],
    *,
    limit_placeholder: str,
    study_placeholder: str,
    originator_placeholder: str | None,
    limit: int,
) -> list[asyncpg.Record]:
    """GET /work-ticket's rows under the `study` filter, `conditions` and `args`
    holding every other filter, the limit and the study idx; at most `limit + 1`
    rows, newest first. `originator_placeholder` binds the caller's principal idx when
    the list keeps to the caller's own tickets, and is then repeated inside the
    collecting query.

    Two queries answer the filter. The walk reads the tickets newest first and tests
    each against the study's targets, stopping once the page is full: fast when many
    of the newest tickets reach the study, and it reads the whole table when few do.
    The collecting query reads the tickets that reach the study through the target
    columns' indexes, then sorts them: fast when few tickets reach the study, slow
    when many do. On the measured data set, EXPLAIN showed each query with the same
    plan for every study (the collecting query estimated 865 tickets for a study
    reached by 16 and for one reached by 20,100), so neither query is fast at both
    ends. This function runs the walk over the tickets within
    `(limit + 1) * _STUDY_WALK_TICKETS_PER_ROW` of the newest one first. If it fills
    the page, those rows are the page, as every ticket outside that range is older
    than every ticket in it; otherwise the collecting query answers.

    Measured on a developer Mac (Apple silicon), Postgres 17.12 (aarch64) in the test
    container, limit 50: EXPLAIN ANALYZE execution time summed over the statements
    run, median of 7. 142,620 tickets: 20,004 study_prep, 20,004 reference and 34,204
    each of prep_sample, sequenced_pool and block, over 1,303 prep_samples in 44
    studies, originators taken in turn from 50 users. Each case gives this function at
    40, then at `_STUDY_WALK_TICKETS_PER_ROW` 0 (the walk reads no ticket and the
    collecting query answers), for `all=true` and for one user's own tickets:
      - a study reached by 16 tickets, all the user's, none among the newest:
        0.74 / 0.41 ms, and 0.69 / 0.41 ms;
      - a study reached by 20,100 tickets spread over the whole table (600 the
        user's): 0.34 / 38.4 ms, and 4.1 / 3.5 ms;
      - a study reached by 20,100 tickets, all older than every other ticket (402
        the user's): 39.0 / 37.8 ms, and 3.1 / 2.4 ms;
      - a study reached by 2,400 tickets, about 1 in 50 throughout (300 the user's):
        6.6 / 5.8 ms, and 2.9 / 2.1 ms.
    The walk filled the page only for `all=true` on the spread-out study. Where it
    did not, it added 0.3 to 1.2 ms. The walk statement alone took 0.36 to 0.79 ms
    at 40 per row, 0.68 to 1.05 ms at 80 and 1.4 to 1.7 ms at 160, where it did not
    fill the page; at 80 it also filled the page for the 2,400-ticket study.
    Repeating the originator inside the collecting query took the user's cases at 0
    (16, spread, oldest, 1 in 50) from 0.18, 9.3, 8.4 and 2.5 ms without it to 0.41,
    3.5, 2.4 and 2.1 ms; EXPLAIN showed the originator index ANDed with the target
    columns' indexes."""
    window = (limit + 1) * _STUDY_WALK_TICKETS_PER_ROW
    args = [*args, window]
    walked = await conn.fetch(
        _work_ticket_list_sql(
            [
                *conditions,
                _study_arms("wt", study_placeholder, collect=False),
                "wt.work_ticket_idx > (SELECT max(newest.work_ticket_idx)"
                f" FROM qiita.work_ticket newest) - ${len(args)}",
            ],
            limit_placeholder,
        ),
        *args,
    )
    if len(walked) > limit:
        return walked
    collected = _study_arms("t", study_placeholder, collect=True)
    if originator_placeholder is not None:
        collected += f" AND t.originator_principal_idx = {originator_placeholder}"
    return await conn.fetch(
        _work_ticket_list_sql(
            [
                *conditions,
                "wt.work_ticket_idx = ANY(ARRAY(SELECT t.work_ticket_idx FROM qiita.work_ticket t"
                f" WHERE {collected}))",
            ],
            limit_placeholder,
        ),
        *args[:-1],
    )


async def _resolve_study_filter(conn: asyncpg.Connection, principal: Principal, study: str) -> int:
    """The idx of the study that `study` names, by its handle (`QS<n>`) or a classic
    id (an integer below `LEGACY_IDX_RESERVED_CEILING`), after the readability check
    that `GET /study/{idx}` makes, so a study that the caller cannot read is refused
    before any ticket is read. An integer at or above the ceiling is an internal idx and
    answers 404, as a missing study does. 422 for any other spelling."""
    # Before the lookup, as GET /study/{idx} checks the scope before existence, so a
    # caller without it cannot tell a handle that exists from one that does not.
    check_scope(principal, Scope.STUDY_READ)
    if _STUDY_HANDLE_RE.fullmatch(study):
        study_idx = await fetch_study_idx_by_export_entity_id(conn, study)
        named_as: int | str = study
    elif _CLASSIC_STUDY_ID_RE.fullmatch(study):
        named_as = int(study)
        study_idx = named_as if 0 < named_as < LEGACY_IDX_RESERVED_CEILING else None
    else:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                f"study must be a study handle ({STUDY_EXPORT_PREFIX}<digits>) or a classic"
                f" study id below {LEGACY_IDX_RESERVED_CEILING}, got {study!r}"
            ),
        )
    if study_idx is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=resource_not_found_detail("study", named_as),
        )
    await require_readable_study(conn, principal, study_idx, named_as=named_as)
    return study_idx


def _refuse_filters_contradicting_follow_on_error(
    *,
    state: WorkTicketState | None,
    active: bool,
    failure_type: FailureType | None,
    dismissed: bool | None,
) -> None:
    """422 naming every filter that `follow_on_error=true` contradicts: it keeps only
    COMPLETED tickets that are not dismissed, so `dismissed=true`, `active=true` (the
    non-terminal states), `failure_type` (set on FAILED tickets only) and a `state`
    other than completed would each make the list empty whatever the tickets are."""
    contradicting = []
    if dismissed is True:
        contradicting.append("dismissed=true")
    if active:
        contradicting.append("active=true")
    if failure_type is not None:
        contradicting.append(f"failure_type={failure_type.value}")
    if state is not None and state is not WorkTicketState.COMPLETED:
        contradicting.append(f"state={state.value}")
    if contradicting:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                "follow_on_error=true keeps only completed tickets that are not dismissed;"
                f" it cannot be combined with {', '.join(contradicting)}"
            ),
        )


# =============================================================================
# Helpers
# =============================================================================


async def _resolve_cancel_filter(pool: asyncpg.Pool, body: WorkTicketCancelRequest) -> list[int]:
    """Resolve a cancel request's `action_id` (+ optional run/pool) filter to the
    NON-terminal work_ticket idxs it matches. A ticket's pool is either its own
    (`sequenced_pool`-scoped, e.g. bcl-convert) or its prep_sample's
    (`prep_sample`-scoped, e.g. read-mask) — COALESCE bridges both so a
    `sequenced_pool_idx` / `sequencing_run_idx` narrowing covers either shape. Only
    non-terminal tickets: the filter targets in-flight work, so a failed ticket is
    cancelled only when named by idx, and an explicit idx is reaped whatever its
    state."""
    rows = await pool.fetch(
        "SELECT DISTINCT wt.work_ticket_idx"
        " FROM qiita.work_ticket wt"
        " LEFT JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = wt.prep_sample_idx"
        " LEFT JOIN qiita.sequenced_pool sp"
        "   ON sp.idx = COALESCE(wt.sequenced_pool_idx, ss.sequenced_pool_idx)"
        " WHERE wt.action_id = $1"
        "   AND wt.state = ANY($2::qiita.work_ticket_state[])"
        "   AND ($3::bigint IS NULL OR sp.sequencing_run_idx = $3)"
        "   AND ($4::bigint IS NULL OR sp.idx = $4)"
        " ORDER BY wt.work_ticket_idx",
        body.action_id,
        list(NON_TERMINAL_WORK_TICKET_STATES),
        body.sequencing_run_idx,
        body.sequenced_pool_idx,
    )
    return [r["work_ticket_idx"] for r in rows]


# =============================================================================
# Routes
# =============================================================================


@router.post(
    PATH_WORK_TICKET_ROOT,
    response_model=WorkTicketResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses=error_responses(400, 403, 404, 409, 410, 422, 503),
)
async def submit_work_ticket(
    body: WorkTicketCreateRequest,
    request: Request,
    principal: Principal = Depends(get_current_principal),
) -> WorkTicketResponse:
    """`submit_work_ticket_core` for the requesting principal."""
    return await submit_work_ticket_core(app=request.app, principal=principal, body=body)


# Two-row-source SELECT. work_ticket carries the scope_target_kind plus
# the four nullable scope_target idx columns; for the SEQUENCED_POOL arm
# we additionally need the parent sequencing_run_idx to round-trip the
# scope_target shape Pydantic expects. The LEFT JOIN against
# qiita.sequenced_pool is a no-op for the other three kinds (the
# work_ticket's sequenced_pool_idx is NULL, the join produces NULL).
_WORK_TICKET_COLUMNS = (
    "wt.work_ticket_idx, wt.action_id, wt.action_version, wt.originator_principal_idx,"
    " wt.scope_target_kind, wt.study_idx, wt.prep_idx, wt.reference_idx,"
    " wt.prep_sample_idx, wt.sequenced_pool_idx, wt.block_idx,"
    " sp.sequencing_run_idx, wt.shard_id, wt.mask_idx,"
    " wt.action_context, wt.state, wt.retry_count, wt.max_retries,"
    " wt.failure_type, wt.failure_stage, wt.failure_step_name, wt.failure_reason,"
    " wt.transient_reason, wt.transient_since, wt.reap_pending_since, wt.reap_note,"
    " wt.on_success, wt.follow_on_work_ticket_idx, wt.follow_on_error,"
    " wt.started_at, wt.created_at, wt.updated_at"
)
_WORK_TICKET_FROM = (
    " FROM qiita.work_ticket wt LEFT JOIN qiita.sequenced_pool sp ON sp.idx = wt.sequenced_pool_idx"
)

# Summary read (GET /work-ticket): the work_ticket columns plus the ticket's
# *current* step entry — the highest (step_index, attempt) progress row —
# pulled in via a LATERAL join so the list is one query with no N+1. LEFT
# JOIN LATERAL so a ticket with no progress rows yet (PENDING before its
# first write-ahead) still returns, with the cur.* columns NULL. The compute
# columns are aliased `current_*` to stay distinct from the work_ticket
# columns; `_row_to_work_ticket_summary` re-keys them onto the model fields.
_WORK_TICKET_SUMMARY_FROM = (
    _WORK_TICKET_FROM + " LEFT JOIN LATERAL ("
    "   SELECT step_index, step_name, compute_target, slurm_job_id, state"
    "   FROM qiita.work_ticket_step wts"
    "   WHERE wts.work_ticket_idx = wt.work_ticket_idx"
    "   ORDER BY step_index DESC, attempt DESC"
    "   LIMIT 1"
    " ) cur ON true"
)
# The summary read also nests the ticket's prep_sample read outcome: a LEFT JOIN
# to the sequenced_sample of wt.prep_sample_idx (1:1 with the
# prep_sample), so a read-mask ticket is assessable without a separate lookup. The
# join is NULL for a non-prep_sample-scoped ticket (prep_sample_idx NULL) or a
# prep_sample with no sequenced_sample; `ro_present` (ss.idx) distinguishes "no
# sequenced_sample" from "processed = has no counts yet".
_WORK_TICKET_SUMMARY_FROM_WITH_READ_OUTCOME = (
    _WORK_TICKET_SUMMARY_FROM
    + " LEFT JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = wt.prep_sample_idx"
)
_WORK_TICKET_SUMMARY_COLUMNS = (
    _WORK_TICKET_COLUMNS + ","
    " cur.step_index AS current_step_index,"
    " cur.step_name AS current_step_name,"
    " cur.compute_target AS current_compute_target,"
    " cur.slurm_job_id AS current_slurm_job_id,"
    " cur.state AS current_step_state,"
    " ss.idx AS ro_present,"
    " ss.raw_read_count_r1r2 AS ro_raw_read_count_r1r2,"
    " ss.biological_read_count_r1r2 AS ro_biological_read_count_r1r2,"
    " ss.quality_filtered_read_count_r1r2 AS ro_quality_filtered_read_count_r1r2,"
    " ss.spikein_read_count_r1r2 AS ro_spikein_read_count_r1r2"
)


def _scope_target_from_columns(
    kind: str,
    *,
    study_idx: int | None,
    prep_idx: int | None,
    reference_idx: int | None,
    prep_sample_idx: int | None,
    sequenced_pool_idx: int | None,
    block_idx: int | None,
    sequencing_run_idx: int | None,
) -> dict[str, Any]:
    """Rebuild the discriminated scope_target dict from the tagged-union
    columns work_ticket stores (scope_target_kind + the six nullable idx
    columns; the SEQUENCED_POOL arm additionally needs the joined
    sequencing_run_idx). Shared by the single-ticket and list-summary row
    shapers so the union mapping lives in exactly one place."""
    if kind == ScopeTargetKind.REFERENCE.value:
        return {"kind": kind, "reference_idx": reference_idx}
    if kind == ScopeTargetKind.STUDY_PREP.value:
        return {"kind": kind, "study_idx": study_idx, "prep_idx": prep_idx}
    if kind == ScopeTargetKind.PREP_SAMPLE.value:
        return {"kind": kind, "prep_sample_idx": prep_sample_idx}
    if kind == ScopeTargetKind.BLOCK.value:
        return {"kind": kind, "block_idx": block_idx}
    # SEQUENCED_POOL — DB CHECK enforces one of the five valid kinds.
    return {
        "kind": kind,
        "sequenced_pool_idx": sequenced_pool_idx,
        "sequencing_run_idx": sequencing_run_idx,
    }


def _shape_work_ticket_columns(data: dict[str, Any]) -> dict[str, Any]:
    """In place, fold a work_ticket row's tagged-union scope columns into a
    single `scope_target` and decode the JSONB columns (`action_context`,
    `on_success`) from asyncpg's JSONB-as-string. Every other column maps 1:1
    onto a WorkTicket field and flows through unchanged — so a scalar field added
    to both the model and `_WORK_TICKET_COLUMNS` needs no edit here. Returns the
    same dict for chaining."""
    data["scope_target"] = _scope_target_from_columns(
        data.pop("scope_target_kind"),
        study_idx=data.pop("study_idx"),
        prep_idx=data.pop("prep_idx"),
        reference_idx=data.pop("reference_idx"),
        prep_sample_idx=data.pop("prep_sample_idx"),
        sequenced_pool_idx=data.pop("sequenced_pool_idx"),
        block_idx=data.pop("block_idx"),
        # Joined sequencing-run idx — only the SEQUENCED_POOL arm carries a
        # value (NULL otherwise) but the column is always selected, so pop
        # defensively with a default.
        sequencing_run_idx=data.pop("sequencing_run_idx", None),
    )
    data["action_context"] = json.loads(data["action_context"])
    if data.get("on_success") is not None:
        data["on_success"] = json.loads(data["on_success"])
    return data


def _row_to_work_ticket(row: asyncpg.Record) -> WorkTicket:
    """Assemble a WorkTicket from a work_ticket row (scope_target rebuilt
    from the tagged-union columns, action_context JSON-decoded). The
    SEQUENCED_POOL arm reads sequencing_run_idx from the joined
    sequenced_pool row — selected upstream so the assembly stays a pure
    transformation."""
    return WorkTicket.model_validate(_shape_work_ticket_columns(dict(row)))


def visible_reap_note(ticket: WorkTicket, principal: Principal) -> WorkTicket:
    """`ticket` with `reap_note` cleared unless `sees_reap_note(principal)`."""
    if ticket.reap_note is None or sees_reap_note(principal):
        return ticket
    return ticket.model_copy(update={"reap_note": None})


async def fetch_work_ticket(pool: asyncpg.Pool, work_ticket_idx: int) -> WorkTicket | None:
    """`fetch_work_ticket_row`'s ticket, for in-process callers that already own it.
    Routes gate before calling this."""
    fetched = await fetch_work_ticket_row(pool, work_ticket_idx)
    return None if fetched is None else fetched[0]


async def fetch_work_ticket_row(
    pool: asyncpg.Pool | asyncpg.Connection, work_ticket_idx: int
) -> tuple[WorkTicket, asyncpg.Record] | None:
    """The ticket, and its row for the `resource_override` that `WorkTicket` lacks.
    Checks no caller. None for a missing idx."""
    row = await pool.fetchrow(
        f"SELECT {_WORK_TICKET_COLUMNS}, wt.resource_override{_WORK_TICKET_FROM}"
        " WHERE wt.work_ticket_idx = $1",
        work_ticket_idx,
    )
    return None if row is None else (_row_to_work_ticket(row), row)


def _row_to_work_ticket_summary(row: asyncpg.Record) -> WorkTicketSummary:
    """Assemble a WorkTicketSummary from a summary-query row: the shaped
    work_ticket columns plus the five `current_*` columns the LATERAL join
    over the highest-(step_index, attempt) progress row adds. Re-key the
    aliased compute columns onto the model's field names; they are all NULL
    when the ticket has no progress rows yet (the LEFT JOIN found no match,
    so Pydantic's `| None` defaults apply)."""
    data = dict(row)
    # Pop the LATERAL-join aliases before shaping the work_ticket columns so
    # `_shape_work_ticket_columns` sees only the columns it knows about.
    summary_fields = {
        "current_step_index": data.pop("current_step_index"),
        "current_step_name": data.pop("current_step_name"),
        "compute_target": data.pop("current_compute_target"),
        "slurm_job_id": data.pop("current_slurm_job_id"),
        "step_state": data.pop("current_step_state"),
    }
    # Nest the prep_sample read outcome. `ro_present` (ss.idx) is NULL when the
    # ticket has no sequenced_sample (non-prep_sample-scoped, or a prep_sample
    # without one) → read_outcome None; otherwise build it from the counts (each
    # individually None until processed). Pop all ro_* either way so they don't
    # reach `_shape_work_ticket_columns`.
    ro_present = data.pop("ro_present")
    ro_counts = {
        "raw_read_count_r1r2": data.pop("ro_raw_read_count_r1r2"),
        "biological_read_count_r1r2": data.pop("ro_biological_read_count_r1r2"),
        "quality_filtered_read_count_r1r2": data.pop("ro_quality_filtered_read_count_r1r2"),
        "spikein_read_count_r1r2": data.pop("ro_spikein_read_count_r1r2"),
    }
    summary_fields["read_outcome"] = (
        WorkTicketReadOutcome.model_validate(ro_counts) if ro_present is not None else None
    )
    shaped = _shape_work_ticket_columns(data)
    return WorkTicketSummary.model_validate({**shaped, **summary_fields})


# =============================================================================
# Fan-out throttle control
# =============================================================================
# All three routes reuse `work_ticket:cancel` (system_admin) rather than minting a
# scope: both are operator overrides on work-ticket dispatch at the same privilege
# tier, and a separate scope would be granted to exactly the same principals.
#
# DECLARED BEFORE `GET /{work_ticket_idx}` ON PURPOSE. Starlette matches routes in
# definition order, so a later `GET /fanout` is swallowed by the int path param and
# 422s on "fanout". `POST /cancel` has no such problem only because nothing else
# claims POST on a one-segment path. Keep this block above that route.


async def _resolve_cohort(request: Request, kind: FanoutCohortKind, key: int) -> FanoutCohort:
    """Build the cohort and 404 when nothing matches it.

    An unknown `kind` never reaches here — FastAPI rejects it against the enum. A
    key with no tickets is a 404 rather than an empty success so a typo cannot
    silently record an override against a cohort that does not exist.
    """
    cohort = COHORT_BUILDERS[kind](key)
    status_ = await cohort_status(
        request.app.state.pool, cohort, max_inflight=request.app.state.settings.fanout_max_inflight
    )
    if status_.total == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"no fan-out cohort {kind.value}/{key} — it has no work tickets",
        )
    return cohort


async def _pump_and_report(request: Request, cohort: FanoutCohort) -> FanoutPumpResponse:
    """Pump `cohort`, then report what moved and where it now stands.

    Status is read after the pump, so it reflects this call's release rather than
    the state before it. Not a strict snapshot — a concurrent pump or a ticket going
    terminal in between can move it on — which matches `cohort_status` being a read
    for a human, not an input to a release decision.

    `top_up_dispatch` resolves the override itself, so the default passed here only
    applies when the cohort has none.
    """
    released = await top_up_dispatch(
        request.app.state.pool,
        cohort,
        max_inflight=request.app.state.settings.fanout_max_inflight,
        dispatch_cb=lambda idx: schedule_dispatch(request.app, idx),
    )
    return FanoutPumpResponse(
        released=released,
        status=await cohort_status(
            request.app.state.pool,
            cohort,
            max_inflight=request.app.state.settings.fanout_max_inflight,
        ),
    )


@router.get(PATH_WORK_TICKET_FANOUT, response_model=FanoutListResponse)
async def list_fanout_cohorts(
    request: Request,
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
) -> FanoutListResponse:
    """Every fan-out cohort with held or in-flight children, plus every cohort
    carrying a runtime override, with its throttle state.

    The first call an operator makes when a fan-out looks stuck: it distinguishes
    "fail-stopped", "at its cap", and "nothing held" without a DB session.

    Overrides are unioned in because nothing evicts one — a cohort that has fully
    drained drops out of `active_cohorts` while its override stays set and reapplies
    if that (kind, key) is ever re-run. Listing only active cohorts made a set
    override unenumerable at exactly the moment it became a surprise, so an operator
    could not ask "what have I set?". A drained cohort appears with zero counts and a
    non-null `override`, which reads as "set, nothing to apply it to".
    """
    pool = request.app.state.pool
    default = request.app.state.settings.fanout_max_inflight
    cohorts = await active_cohorts(pool)
    seen = {(c.kind, c.key) for c in cohorts}
    cohorts.extend(c for c in overridden_cohorts() if (c.kind, c.key) not in seen)
    return FanoutListResponse(
        cohorts=[await cohort_status(pool, cohort, max_inflight=default) for cohort in cohorts]
    )


@router.patch(
    PATH_WORK_TICKET_FANOUT_COHORT,
    response_model=FanoutPumpResponse,
    responses=error_responses(404),
)
async def set_fanout_cohort_override(
    kind: FanoutCohortKind,
    key: int,
    body: FanoutOverrideRequest,
    request: Request,
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
    # 503 without an orchestrator, like every other dispatching route. Not
    # cosmetic: `schedule_dispatch` raises when the client is unset, the pump's
    # per-ticket guard swallows it, and the release is already committed — so
    # without this the route would answer 200 with a `released` list whose tickets
    # are un-held, undispatched, and unreachable by any later pump.
    _: None = Depends(require_compute_backend_client_dependency),
) -> FanoutPumpResponse:
    """Retune one cohort's in-flight cap and pump it in the same call.

    Pumping here is the point, not a convenience: the pump is edge-triggered (a
    child's terminal transition or startup reconcile), so a route that only recorded
    the cap would appear inert until unrelated work finished — which is exactly the
    confusion this surface exists to end.

    `max_inflight: null` clears the override. Raising it releases immediately;
    lowering it releases nothing and lets the excess drain, since the pump only ever
    moves tickets held → released and never recalls one.

    The override is in-memory and process-local, so a CP restart reverts the cohort
    to the FANOUT_MAX_INFLIGHT default. That revert is conservative for a RAISED cap
    and not for a LOWERED one, which reverts upward to more in flight than was asked
    for — `set_override` WARNs on the lowering case, and the `_OVERRIDES` comment
    carries the full asymmetry.
    """
    cohort = await _resolve_cohort(request, kind, key)
    if body.max_inflight is None:
        clear_override(cohort)
    else:
        # Bounded by the request model; the registry re-checks (fail fast at both).
        # `default` is what a restart would revert to, and is what makes a lowering
        # WARN rather than being recorded silently.
        set_override(
            cohort,
            body.max_inflight,
            default=request.app.state.settings.fanout_max_inflight,
        )
    return await _pump_and_report(request, cohort)


@router.post(
    PATH_WORK_TICKET_FANOUT_COHORT_PUMP,
    response_model=FanoutPumpResponse,
    responses=error_responses(404),
)
async def pump_fanout_cohort(
    kind: FanoutCohortKind,
    key: int,
    request: Request,
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
    # Same reason as the PATCH above: pumping without a dispatch path strands
    # everything it releases.
    _: None = Depends(require_compute_backend_client_dependency),
) -> FanoutPumpResponse:
    """Re-trigger a cohort's pump without changing its cap.

    Recovery for a cohort stranded by a pump that failed on the last in-flight
    child's completion hook: with everything remaining held, no terminal transition
    is left to re-trigger it, and before this route only a CP restart would.
    """
    return await _pump_and_report(request, await _resolve_cohort(request, kind, key))


def _dispatch_cap_status(request: Request) -> DispatchCapStatus:
    semaphore = dispatch_semaphore(request.app)
    return DispatchCapStatus(
        default=semaphore.default,
        override=semaphore.override,
        max_inflight=semaphore.limit,
        running=semaphore.running,
        waiting=semaphore.waiting,
        max_settable=semaphore.ceiling,
        choices=list(DISPATCH_MAX_INFLIGHT_CHOICES),
    )


@router.get(PATH_WORK_TICKET_DISPATCH_CAP, response_model=DispatchCapStatus)
async def get_dispatch_cap(
    request: Request,
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
) -> DispatchCapStatus:
    """The process-wide dispatch cap: the cap in force, its boot default, any runtime
    override, and how many dispatches hold a slot or wait for one."""
    return _dispatch_cap_status(request)


@router.patch(
    PATH_WORK_TICKET_DISPATCH_CAP, response_model=DispatchCapStatus, responses=error_responses(422)
)
async def set_dispatch_cap(
    body: DispatchCapOverrideRequest,
    request: Request,
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
) -> DispatchCapStatus:
    """Set the dispatch cap's runtime override, or clear it with `max_inflight: null`.

    Raising it starts queued dispatches at once. Lowering it cancels nothing: running
    dispatches keep their slots and queued ones start as the excess finishes. The
    override is in-memory, so a restart reverts to DISPATCH_MAX_INFLIGHT. 422 for a
    value above `max_settable`, the ceiling fixed at boot.
    """
    semaphore = dispatch_semaphore(request.app)
    try:
        semaphore.set_override(body.max_inflight)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    return _dispatch_cap_status(request)


# The ticket summary's grouping columns, read per ticket: the inputs of
# `work_ticket_summary.summary_group`. A cast keeps its column's name.
_SUMMARY_KEY_COLUMNS = (
    "wt.state::text, wt.failure_type::text,"
    " wt.follow_on_error IS NOT NULL AS has_follow_on_error,"
    f" {dismissed_sql('wt')} AS dismissed"
)


# Declared before `GET /{work_ticket_idx}`, for the reason the fan-out block gives.
@router.get(PATH_WORK_TICKET_SUMMARY, response_model=WorkTicketSummaryResponse)
async def get_work_ticket_summary(
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
) -> WorkTicketSummaryResponse:
    """The caller's own tickets: counts by state, the tickets running now, and the
    tickets that need the caller's attention (`WorkTicketSummaryResponse`). Own tickets
    for every role, as `GET /work-ticket` answers without `all`.

    The tickets are grouped by the columns that `summary_group` reads,
    each combination is mapped by it (raising on a state that it does not name), and
    each list is fetched by the combinations that mapped to it, newest first, capped
    at the ticket list's maximum page."""
    counts_by_state = {state: 0 for state in WorkTicketState}
    keys: dict[SummaryGroup, list[asyncpg.Record]] = {group: [] for group in SummaryGroup}
    totals = dict.fromkeys(SummaryGroup, 0)
    groups: dict[SummaryGroup, WorkTicketGroup] = {}
    # One snapshot (`get_snapshot_conn_factory`), so the counts and both lists agree.
    async with snapshot() as conn:
        combinations = await conn.fetch(
            f"SELECT {_SUMMARY_KEY_COLUMNS}, count(*) AS n FROM qiita.work_ticket wt"
            " WHERE wt.originator_principal_idx = $1 GROUP BY 1, 2, 3, 4",
            principal.principal_idx,
        )
        for combination in combinations:
            group = summary_group(
                combination["state"],
                combination["failure_type"],
                has_follow_on_error=combination["has_follow_on_error"],
                dismissed=combination["dismissed"],
            )
            counts_by_state[WorkTicketState(combination["state"])] += combination["n"]
            totals[group] += combination["n"]
            keys[group].append(combination)
        for group in (SummaryGroup.RUNNING_NOW, SummaryGroup.NEEDS_ATTENTION):
            rows = await conn.fetch(
                f"SELECT {_WORK_TICKET_SUMMARY_COLUMNS}"
                f"{_WORK_TICKET_SUMMARY_FROM_WITH_READ_OUTCOME}"
                " WHERE wt.originator_principal_idx = $1"
                "   AND (wt.state::text, COALESCE(wt.failure_type::text, ''),"
                f"        wt.follow_on_error IS NOT NULL, {dismissed_sql('wt')})"
                "       IN (SELECT * FROM unnest($2::text[], $3::text[], $4::boolean[],"
                "                                $5::boolean[]))"
                " ORDER BY wt.work_ticket_idx DESC LIMIT $6",
                principal.principal_idx,
                [k["state"] for k in keys[group]],
                [k["failure_type"] or "" for k in keys[group]],
                [k["has_follow_on_error"] for k in keys[group]],
                [k["dismissed"] for k in keys[group]],
                WORK_TICKET_LIST_MAX_LIMIT,
            )
            groups[group] = WorkTicketGroup(
                tickets=[
                    visible_reap_note(_row_to_work_ticket_summary(row), principal) for row in rows
                ],
                total=totals[group],
                truncated=totals[group] > len(rows),
            )
    return WorkTicketSummaryResponse(
        counts_by_state=counts_by_state,
        running_now=groups[SummaryGroup.RUNNING_NOW],
        needs_attention=groups[SummaryGroup.NEEDS_ATTENTION],
    )


async def _fetch_visible_work_ticket(
    pool: asyncpg.Pool | asyncpg.Connection,
    principal: HumanUser | ServiceAccount,
    work_ticket_idx: int,
) -> tuple[WorkTicket, asyncpg.Record]:
    """`fetch_work_ticket_row` for the ticket's originator or a wet_lab_admin+;
    404 for anyone else, as for a missing idx. The caller's route depends on
    `require_authenticated`."""
    fetched = await fetch_work_ticket_row(pool, work_ticket_idx)
    if fetched is None or not (
        fetched[0].originator_principal_idx == principal.principal_idx
        or principal.has_role_at_least(SystemRole.WET_LAB_ADMIN)
    ):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=resource_not_found_detail("work_ticket", work_ticket_idx),
        )
    return fetched


@router.get(
    PATH_WORK_TICKET_BY_IDX,
    response_model=WorkTicket,
    responses=error_responses(404),
)
async def get_work_ticket(
    work_ticket_idx: int,
    pool: asyncpg.Pool = Depends(get_db_pool),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
) -> WorkTicket:
    """Read a single ticket. Returns the full WorkTicket record so the
    caller-side CLI can render state, retry accounting, and the failure
    surface from one call. Auth: 401 on Anonymous; the originator passes;
    wet_lab_admin+ bypasses. No per-study / per-resource access path here
    — the originator-bypass already lets the caller who submitted the
    ticket read it, and operator views are served by the role bypass.

    A caller who is neither the originator nor a bypass-role gets 404,
    not 403 — the same response a genuinely missing idx returns — so a
    caller cannot probe work_ticket_idx values to learn which tickets
    exist. Mirrors the enumeration-safe 404 the auth-token routes use
    (see docs/auth.md)."""
    ticket, _ = await _fetch_visible_work_ticket(pool, principal, work_ticket_idx)
    return visible_reap_note(ticket, principal)


@router.get(
    PATH_WORK_TICKET_STEP,
    response_model=WorkTicketStepListResponse,
    responses=error_responses(404),
)
async def list_work_ticket_steps(
    work_ticket_idx: int,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
) -> WorkTicketStepListResponse:
    """The ticket's step attempts (`qiita.work_ticket_step`), ordered by
    `(step_index, attempt)`, each with its state and, on a failed attempt, the
    failure kind and reason.

    Auth mirrors `GET /work-ticket/{idx}`: the originator or wet_lab_admin+, 404 for
    anyone else.
    `compute_target` and `slurm_job_id` go to every caller who may read the ticket,
    as `GET /work-ticket` returns them for its current step; `job_name` goes to
    wet_lab_admin+ only, as no ticket read gives it to the originator."""
    shows_job_name = principal.has_role_at_least(SystemRole.WET_LAB_ADMIN)
    # One snapshot (`get_snapshot_conn_factory`), so a ticket deleted after the check
    # still reads the step rows it had when checked.
    async with snapshot() as conn:
        await _fetch_visible_work_ticket(conn, principal, work_ticket_idx)
        rows = await load_step_progress(conn, work_ticket_idx)
    return WorkTicketStepListResponse(
        work_ticket_idx=work_ticket_idx,
        steps=[
            WorkTicketStep.model_validate(
                {**asdict(row), "job_name": row.job_name if shows_job_name else None}
            )
            for row in rows
        ],
    )


@router.post(
    PATH_WORK_TICKET_DISMISS,
    response_model=WorkTicketDismissal,
    responses=error_responses(403, 404, 409),
)
async def dismiss_work_ticket_route(
    work_ticket_idx: int,
    pool: asyncpg.Pool = Depends(get_db_pool),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
) -> WorkTicketDismissal:
    """The originator takes the ticket off "needs your attention": a FAILED ticket
    with `failure_type` retriable, or a COMPLETED ticket with a `follow_on_error`
    (`ticket_dismissal.dismiss_work_ticket` holds the refusals and the row lock).
    The ticket and its failure text stay readable. No scope is required, as for
    `/run`: being the ticket's originator is the check, so a token with no scopes
    can dismiss its own ticket."""
    async with pool.acquire() as conn, conn.transaction():
        return await dismiss_work_ticket(conn, work_ticket_idx=work_ticket_idx, principal=principal)


@router.get(
    PATH_WORK_TICKET_ROOT,
    response_model=WorkTicketListResponse,
    responses=error_responses(403, 404, 422),
)
async def list_work_tickets(
    pool: asyncpg.Pool = Depends(get_db_pool),
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
    state: WorkTicketState | None = Query(
        default=None, description="Filter to a single lifecycle state."
    ),
    active: bool = Query(
        default=False,
        description="Filter to non-terminal tickets (pending / queued / processing).",
    ),
    all_tickets: bool = Query(
        default=False,
        alias="all",
        description=(
            "Operator view: return tickets from every originator (requires "
            "wet_lab_admin or higher). Default is the caller's own tickets."
        ),
    ),
    sequenced_pool_idx: int | None = Query(
        default=None,
        gt=0,
        description=(
            "Filter to tickets that touch this sequenced_pool: pool-scoped tickets, "
            "tickets on one of the pool's samples, and block tickets whose block "
            "covers one of them."
        ),
    ),
    prep_sample_idx: int | None = Query(
        default=None, gt=0, description="Filter to tickets scoped to this prep_sample."
    ),
    action_id: str | None = Query(
        default=None,
        min_length=1,
        description="Filter to one action_id (e.g. read-mask), across every action_version.",
    ),
    failure_type: FailureType | None = Query(
        default=None, description="Filter to FAILED tickets whose failure was of this type."
    ),
    study: str | None = Query(
        default=None,
        min_length=1,
        max_length=_STUDY_FILTER_MAX_LENGTH,
        description=(
            "Filter to tickets whose target reaches this study: its handle"
            f" ({STUDY_EXPORT_PREFIX}<digits>) or a classic study id. A study that the"
            " caller cannot read is refused as GET /study/{idx} refuses it."
        ),
    ),
    follow_on_error: bool = Query(
        default=False,
        description=(
            "Filter to COMPLETED tickets whose follow-on was refused (follow_on_error"
            " set) and that their originator has not dismissed. Refused (422) with"
            " dismissed=true, active=true, failure_type, or a state other than"
            " completed."
        ),
    ),
    dismissed: bool | None = Query(
        default=None,
        description=(
            "true: only tickets that their originator dismissed in their current state;"
            " false: leave those out. Omitted: no filter."
        ),
    ),
    limit: int = Query(default=WORK_TICKET_LIST_DEFAULT_LIMIT, ge=1, le=WORK_TICKET_LIST_MAX_LIMIT),
) -> WorkTicketListResponse:
    """List work tickets, each with a snapshot of its *current* compute
    placement (target, SLURM job id, step state) from a single LATERAL join
    against work_ticket_step — no live SLURM hop, so the read is at most one
    poll-interval stale (see `WorkTicketSummary`).

    Scope: by default a caller sees only tickets they originated. `?all=true`
    widens to every originator and is gated to wet_lab_admin+ (mirrors the
    single-ticket GET's role bypass); a non-admin requesting it gets 403.
    Anonymous → 401. Ordered newest-first (work_ticket_idx DESC), capped by
    `limit`, with `truncated` True when the underlying set exceeded it — a
    pool's ticket set can run to hundreds of rows, so a caller assembling one
    can tell a complete answer from a prefix instead of inferring it from the
    row count.

    Every filter AND-composes (`?state=completed&active=true` is a valid —
    empty — intersection), so a caller can scope to "my active tickets" or
    "this pool's read-mask tickets" in one query. The exception is
    `follow_on_error=true`, which names a state of its own and refuses (422) every
    filter that contradicts it (`_refuse_filters_contradicting_follow_on_error`).
    `sequenced_pool_idx` composes with the originator scoping rather than replacing it: a caller
    without `?all=true` still sees only the tickets they originated, so the
    pool filter is not a way around that.

    `sequenced_pool_idx` matches a ticket by any of the three ways a ticket
    reaches a pool, so a pool's work is visible whichever submit path
    produced it:
      • pool-scoped   — wt.sequenced_pool_idx (bcl-convert)
      • sample-scoped — the ticket's prep_sample is one of the pool's
        sequenced_samples (read-mask; the join that also feeds read_outcome)
      • block-scoped  — the ticket's block covers one of those samples
        (read-mask-block, whose own prep_sample_idx is NULL)
    A block ticket spans many samples, so it carries no read_outcome; the
    per-sample counts for a block-masked pool come from the pool's
    sequenced-sample roster instead.

    The pool arms read the sample's CURRENT sequenced_pool_idx and do not
    exclude retired prep_samples, so this list keeps a retired sample's
    tickets while the pool roster drops the sample itself — a ticket is a
    record of work that ran, the roster is the pool's live membership.

    `study` matches a ticket whose target reaches the study (`_STUDY_ARM_BY_TARGET_KIND`
    says how each kind does). After the `all` and `follow_on_error` refusals and
    before any ticket is read, the study is checked as `GET /study/{idx}` checks a
    read: a study that the caller cannot read, or that does not exist, gets that
    route's refusal whatever the caller's tickets are, so the answer cannot tell
    whether the caller's own targets link to it.

    `follow_on_error` and `dismissed=false` leave out a ticket that its originator
    dismissed in its current state (`ticket_dismissal`); `dismissed=true` keeps only
    those.

    An idx that matches nothing (including one that does not exist) returns
    an empty list rather than 404 — these are filters on a list, and the
    route stays enumeration-safe like the single-ticket GET above."""
    if all_tickets and not principal.has_role_at_least(SystemRole.WET_LAB_ADMIN):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="listing all tickets (?all=true) requires wet_lab_admin or higher",
        )
    if follow_on_error:
        _refuse_filters_contradicting_follow_on_error(
            state=state, active=active, failure_type=failure_type, dismissed=dismissed
        )

    # Build the WHERE incrementally so each filter binds its own $n; the
    # placeholder index is always len(args) right after the append.
    conditions: list[str] = []
    args: list[Any] = []
    originator_placeholder = None
    if not all_tickets:
        args.append(principal.principal_idx)
        originator_placeholder = f"${len(args)}"
        conditions.append(f"wt.originator_principal_idx = {originator_placeholder}")
    if state is not None:
        args.append(state.value)
        conditions.append(f"wt.state = ${len(args)}::qiita.work_ticket_state")
    if active:
        args.append(list(NON_TERMINAL_WORK_TICKET_STATES))
        conditions.append(f"wt.state = ANY(${len(args)}::qiita.work_ticket_state[])")
    if prep_sample_idx is not None:
        args.append(prep_sample_idx)
        conditions.append(f"wt.prep_sample_idx = ${len(args)}")
    if action_id is not None:
        args.append(action_id)
        conditions.append(f"wt.action_id = ${len(args)}")
    if failure_type is not None:
        args.append(failure_type.value)
        conditions.append(f"wt.failure_type = ${len(args)}::qiita.failure_type")
    if follow_on_error:
        args.append(WorkTicketState.COMPLETED.value)
        conditions.append(
            f"wt.state = ${len(args)}::qiita.work_ticket_state"
            f" AND wt.follow_on_error IS NOT NULL AND NOT {dismissed_sql('wt')}"
        )
    if dismissed is not None:
        conditions.append(dismissed_sql("wt") if dismissed else f"NOT {dismissed_sql('wt')}")
    if sequenced_pool_idx is not None:
        args.append(sequenced_pool_idx)
        n = len(args)
        # The three arms of "touches this pool" (see the docstring). The
        # sample arm reads the already-joined `ss` — sequenced_sample is
        # UNIQUE on prep_sample_idx, so it cannot fan a ticket into several
        # rows. The block arm is an EXISTS because a block covers many
        # samples; a join there would.
        conditions.append(
            f"(wt.sequenced_pool_idx = ${n} OR ss.sequenced_pool_idx = ${n}"
            " OR EXISTS (SELECT 1 FROM qiita.block_member bm"
            "            JOIN qiita.sequenced_sample bss"
            "              ON bss.prep_sample_idx = bm.prep_sample_idx"
            f"            WHERE bm.block_idx = wt.block_idx AND bss.sequenced_pool_idx = ${n}))"
        )
    # Over-fetch by one so cap_rows can tell a full page from a cut one.
    args.append(limit + 1)
    limit_placeholder = f"${len(args)}"
    if study is None:
        rows = await pool.fetch(_work_ticket_list_sql(conditions, limit_placeholder), *args)
    else:
        # One snapshot (`get_snapshot_conn_factory`), so the tickets listed are those of
        # the study as it was when its readability was checked.
        async with snapshot() as conn:
            args.append(await _resolve_study_filter(conn, principal, study))
            rows = await _fetch_tickets_reaching_study(
                conn,
                conditions,
                args,
                limit_placeholder=limit_placeholder,
                study_placeholder=f"${len(args)}",
                originator_placeholder=originator_placeholder,
                limit=limit,
            )
    rows, truncated = cap_rows(rows, limit)
    return WorkTicketListResponse(
        tickets=[visible_reap_note(_row_to_work_ticket_summary(row), principal) for row in rows],
        count=len(rows),
        truncated=truncated,
    )


@router.get(
    PATH_WORK_TICKET_STEP_LOGS,
    response_model=WorkTicketStepLogs,
    responses=error_responses(404),
)
async def get_work_ticket_step_logs(
    work_ticket_idx: int,
    step_index: int,
    request: Request,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
    attempt: int | None = Query(
        default=None,
        ge=0,
        description="Step attempt to read; defaults to the latest recorded attempt.",
    ),
    tail_lines: int = Query(
        default=_STEP_LOGS_DEFAULT_TAIL_LINES,
        ge=1,
        le=_STEP_LOGS_MAX_TAIL_LINES,
        description="Max lines of each stream to return (from the end).",
    ),
) -> WorkTicketStepLogs:
    """Read a bounded tail of a step attempt's stdout/stderr.

    The logs live in the attempt's `logs/` directory (layout: `workspace.py`); once
    scratch reclaim has compressed one, the tail it kept is served instead. A
    native step's logs are written by the orchestrator (owned
    `qiita-orch:qiita-pipeline`, mode 2770), which the CP reads off shared scratch
    (its service account is in `qiita-pipeline`); an in-process `action:` step's logs
    are written by the CP process itself. Either way the CP serves the tail here —
    letting an operator diagnose an OOM / bad input / contract violation without a
    host shell or sudo.

    Auth mirrors `GET /work-ticket/{idx}` exactly: 401 on Anonymous; the
    originator passes; wet_lab_admin+ bypasses; anyone else gets 404 (not 403),
    so a caller cannot probe which tickets exist. A missing ticket, an unknown
    step index, or an unknown attempt all return the same 404.

    `attempt` defaults to the latest recorded attempt for the step — the run an
    operator most likely just watched fail. A stream the job never wrote comes
    back as an empty string, not an error."""
    not_found = HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"work_ticket {work_ticket_idx} step {step_index} logs not found",
    )
    # One snapshot (`get_snapshot_conn_factory`), so a ticket deleted after the check
    # still reads the progress rows it had when checked.
    async with snapshot() as conn:
        owner_row = await conn.fetchrow(
            "SELECT originator_principal_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        if owner_row is None:
            raise not_found
        is_originator = owner_row["originator_principal_idx"] == principal.principal_idx
        is_bypass = principal.has_role_at_least(SystemRole.WET_LAB_ADMIN)
        if not (is_originator or is_bypass):
            raise not_found
        # Resolve the (step_index, attempt) -> step_name from the write-ahead spine.
        # Without a progress row the step never reached a backend, so there is no
        # log path to read — a 404, indistinguishable from an out-of-range index.
        all_rows = await load_step_progress(conn, work_ticket_idx)
    rows = [r for r in all_rows if r.step_index == step_index]
    if not rows:
        raise not_found
    if attempt is None:
        chosen = max(rows, key=lambda r: r.attempt)
    else:
        chosen = next((r for r in rows if r.attempt == attempt), None)
        if chosen is None:
            raise not_found

    ticket_root = request.app.state.settings.path_scratch_ticket
    if ticket_root is None:
        # PATH_SCRATCH is required at production boot; a None here is a
        # misconfigured deploy, not a client error — fail loud.
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="path_scratch_ticket is not configured on this control plane",
        )
    # Defense-in-depth: step_name comes from the DB, sourced from admin-synced
    # workflow YAML (WorkflowStep.name, no character-class constraint) — not from
    # the request — and the runner already uses it verbatim to build the write
    # path. But this is the first place it's interpolated into a path on a request
    # path, so a separator / parent-ref would let a malformed entry name escape the
    # ticket root. That's a contract violation, never a client error: fail loud.
    if "/" in chosen.step_name or "\\" in chosen.step_name or chosen.step_name in (".", ".."):
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"step_name {chosen.step_name!r} is not a valid path segment",
        )
    logs_dir = step_logs_dir(
        step_attempt_dir(
            ticket_workspace(ticket_root, work_ticket_idx), chosen.step_name, chosen.attempt
        )
    )
    # Off the event loop: each read is a blocking file read on shared scratch.
    stdout, stdout_truncated = await asyncio.to_thread(
        read_step_log_tail, logs_dir / STEP_STDOUT_FILENAME, max_lines=tail_lines
    )
    stderr, stderr_truncated = await asyncio.to_thread(
        read_step_log_tail, logs_dir / STEP_STDERR_FILENAME, max_lines=tail_lines
    )
    return WorkTicketStepLogs(
        work_ticket_idx=work_ticket_idx,
        step_index=step_index,
        attempt=chosen.attempt,
        step_name=chosen.step_name,
        stdout=stdout,
        stderr=stderr,
        stdout_truncated=stdout_truncated,
        stderr_truncated=stderr_truncated,
    )


async def _refuse_unsafe_download_redrive(
    conn: asyncpg.Connection, *, work_ticket_idx: int, sequenced_pool_idx: int, current_state: str
) -> None:
    """409 when redriving this download ticket would duplicate a newer ticket's
    runs, or adopt a live job that holds a stale roster."""
    latest = await fetch_pool_download_ticket(conn, sequenced_pool_idx=sequenced_pool_idx)
    if latest is not None and latest["work_ticket_idx"] != work_ticket_idx:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"work_ticket {work_ticket_idx} is superseded by download ticket "
                f"{latest['work_ticket_idx']} ({latest['work_ticket_state']}) on the same pool"
            ),
        )
    if current_state == WorkTicketState.FAILED.value and await download_ticket_has_live_job(
        conn, work_ticket_idx=work_ticket_idx
    ):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"work_ticket {work_ticket_idx} still has a live download job that may hold "
                "an outdated run roster; cancel it by idx (work_ticket_idxs), which reaps the "
                "job and sets the ticket cancelled, then run it again or re-import the study"
            ),
        )


@router.post(
    PATH_WORK_TICKET_RUN,
    response_model=WorkTicketResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses=error_responses(403, 404, 409, 410, 422),
)
async def run_work_ticket(
    work_ticket_idx: int,
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
    _: None = Depends(require_compute_backend_client_dependency),
) -> WorkTicketResponse:
    """Operator override — restart a FAILED ticket or resume a PENDING
    one whose original create-time dispatch was lost. State-aware (see
    table at module top)."""
    ticket, row = await _fetch_visible_work_ticket(pool, principal, work_ticket_idx)
    current_state = row["state"]
    if current_state in _RUN_NOT_APPLICABLE_STATES:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": f"work_ticket is in {current_state!r}; /run not applicable",
                "current_state": current_state,
            },
        )

    # Submission tells a missing action (404) from a disabled one (410); a
    # redrive answers both with 409.
    disabled = (
        f"action {ticket.action_id!r}/{ticket.action_version!r} no longer enabled — cannot redrive"
    )
    if not await authorize_redrive(
        pool, request.app.state.settings, principal, ticket, row["resource_override"]
    ):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=disabled)

    if current_state in REDRIVABLE_WORK_TICKET_STATES:
        # Manual restart: FAILED / CANCELLED → PENDING. Per arch.md spec, resets
        # retry_count to 0 (operator override of the auto-retry budget)
        # and clears the failure_* columns so the
        # work_ticket_failure_consistent DB CHECK is honored (failure_*
        # all NULL when state != failed; a CANCELLED ticket already carries
        # NULLs, so the clear is a harmless no-op there). The ticket reset, the
        # dead step-row drop, and the scope-target reset are ONE transaction so
        # a redrive never half-applies. Atomic; refuses if state changed
        # under us between the SELECT and now (the WHERE binds the exact
        # from-state we read, so a concurrent flip loses the race cleanly).
        is_download = row["action_id"] == DOWNLOAD_ENA_STUDY_ACTION_ID
        # Read before the transaction so the request holds one connection. None
        # here means the action was disabled since the check above.
        definition = await _fetch_action(pool, row["action_id"], row["action_version"])
        if definition is None:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=disabled)
        async with pool.acquire() as conn, conn.transaction():
            # A redrive fast-forwards the completed mint, so the mint's own refusal of
            # a deprecated config never runs: the ticket would mask, align, or build on
            # a config that is void. The definitions are held `FOR SHARE` to commit,
            # like every other writer of their work (`lock_active_alignment`): a
            # deprecation either commits first and is refused here, or waits for this
            # redrive and then counts the revived ticket. Taken mask first, as the align
            # planner takes them, and before the block lock, in the order abandon-plan
            # takes its own (definition, then block).
            ids = await conn.fetchrow(
                "SELECT mask_idx, alignment_idx, block_idx FROM qiita.work_ticket"
                " WHERE work_ticket_idx = $1",
                work_ticket_idx,
            )
            if ids["mask_idx"] is not None:
                try:
                    await lock_active_mask(conn, ids["mask_idx"])
                except MaskDefinitionDeprecated as exc:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=(
                            f"work_ticket {work_ticket_idx} runs under mask_definition"
                            f" {ids['mask_idx']}, which is deprecated; it is not redriven."
                            " Submit the work under a current mask instead"
                        ),
                    ) from exc
            if ids["alignment_idx"] is not None:
                try:
                    await lock_active_alignment(conn, ids["alignment_idx"])
                except AlignmentDefinitionDeprecated as exc:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=(
                            f"work_ticket {work_ticket_idx} runs under alignment"
                            f" {ids['alignment_idx']}, which is deprecated; it is not"
                            " redriven"
                        ),
                    ) from exc
            removed_build = await removed_build_of_ticket(conn, work_ticket_idx)
            if removed_build is not None:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"work_ticket {work_ticket_idx} is fixed to a krepp build of"
                        " reference"
                        f" {await reference_label(conn, removed_build['reference_idx'])};"
                        " that build was removed, so the ticket is not redriven."
                        " Submit the work again"
                    ),
                )
            # Locked so an abandon-plan, which locks the block too, either commits
            # before this read or waits for this redrive to commit and then refuses it
            # as running. An abandoned block's prep_samples have been handed to a
            # re-plan, whose rows this block's replace step would delete.
            block_state = await conn.fetchval(
                "SELECT state FROM qiita.block WHERE block_idx = $1 FOR UPDATE",
                ids["block_idx"],
            )
            if block_state == BLOCK_ABANDONED:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"work_ticket {work_ticket_idx} runs block {ids['block_idx']},"
                        " which was abandoned; its prep_samples are re-planned with"
                        " only_missing=true instead"
                    ),
                )
            if is_download:
                await _refuse_unsafe_download_redrive(
                    conn,
                    work_ticket_idx=work_ticket_idx,
                    sequenced_pool_idx=row["sequenced_pool_idx"],
                    current_state=current_state,
                )
            try:
                reset = await reset_ticket_to_pending(
                    conn, work_ticket_idx=work_ticket_idx, from_state=current_state
                )
            except ReapPending as exc:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail={
                        "reason": exc.REASON,
                        "detail": exc.message(with_note=sees_reap_note(principal)),
                    },
                ) from exc
            if not reset:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=_RUN_STATE_CHANGED,
                )
            # Which prior progress rows survive: `drop_dead_step_rows` says why.
            await drop_dead_step_rows(
                conn,
                work_ticket_idx=work_ticket_idx,
                after_cancel=current_state == WorkTicketState.CANCELLED.value,
            )
            if is_download:
                # The roster is re-read on dispatch, so a kept completed ingest would be stale.
                await conn.execute(
                    "DELETE FROM qiita.work_ticket_step WHERE work_ticket_idx = $1 AND state = $2",
                    work_ticket_idx,
                    StepProgressState.COMPLETED.value,
                )

            # Rows that no longer match the action's steps would only fail the
            # ticket again at submission; refused here, it stays as it was.
            try:
                await check_ticket_step_progress(
                    conn,
                    work_ticket_idx,
                    row["action_id"],
                    await load_step_progress(conn, work_ticket_idx),
                    definition.steps,
                )
            except StepProgressMismatch as exc:
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

            await _reset_failed_reference_scope_for_dispatch(
                conn,
                scope_target_kind=row["scope_target_kind"],
                reference_idx=row["reference_idx"],
                context="redrive",
            )

        _log.info(
            "manual restart of work_ticket %d (FAILED → PENDING; retry_count reset)",
            work_ticket_idx,
        )
    else:
        # PENDING: no state change, but a fan-out child may still be held, and /run
        # is about to dispatch it. Cleared under the row lock abandon-plan also takes,
        # so an abandon either cancels it first (refused here) or sees it running.
        released = await pool.fetchval(
            "UPDATE qiita.work_ticket SET dispatch_held = false"
            " WHERE work_ticket_idx = $1 AND state = $2::qiita.work_ticket_state"
            " RETURNING work_ticket_idx",
            work_ticket_idx,
            WorkTicketState.PENDING.value,
        )
        if released is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=_RUN_STATE_CHANGED,
            )

    schedule_dispatch(request.app, work_ticket_idx)
    return WorkTicketResponse(work_ticket_idx=work_ticket_idx, state=WorkTicketState.PENDING)


@router.post(PATH_WORK_TICKET_CANCEL, response_model=WorkTicketCancelResponse)
async def cancel_work_tickets(
    body: WorkTicketCancelRequest,
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.WORK_TICKET_CANCEL)),
    _: None = Depends(require_compute_backend_client_dependency),
) -> WorkTicketCancelResponse:
    """Operator-cancel of in-flight or failed work (system_admin, `work_ticket:cancel`):
    for each selected ticket, flip it to `cancelled` so the runner's poll loop aborts
    and no new attempt is submitted, THEN scancel its SLURM job(s) — the
    terminal-first ordering that avoids re-submitting the job we just reaped.
    `work_ticket_cancel.CANCELLABLE_WORK_TICKET_STATES` names the states that flip.

    Selection is the explicit `work_ticket_idxs` (reaped regardless of state — a
    defensive orphan-reap; a failed one is flipped too) UNION the `action_id`
    (+ optional run/pool) filter matches (non-terminal only, so the filter never
    cancels a failed ticket). Idempotent per ticket: a ticket whose state is not in
    `CANCELLABLE_WORK_TICKET_STATES` is not flipped (`cancelled=False`) but its jobs
    are still reaped. A missing explicit idx comes back `not_found`; a reap that fails after
    the flip lands comes back with `reap_error` (the flip stands — re-run cancel to
    retry) and is recorded on the ticket, where it blocks a redrive
    (`ticket_redrive.ReapPending`) until a reap succeeds."""
    backend_client = request.app.state.compute_backend_client
    # Explicit idxs first (stable, deduped), then filter matches not already listed.
    selected = list(dict.fromkeys(body.work_ticket_idxs))
    if body.action_id is not None:
        for idx in await _resolve_cancel_filter(pool, body):
            if idx not in selected:
                selected.append(idx)

    results: list[WorkTicketCancelResult] = []
    for idx in selected:
        try:
            outcome = await cancel_work_ticket(pool, backend_client, idx)
        except WorkTicketNotFound:
            results.append(WorkTicketCancelResult(work_ticket_idx=idx, not_found=True))
            continue
        results.append(WorkTicketCancelResult(**outcome))

    return WorkTicketCancelResponse(
        requested=len(selected),
        cancelled=sum(1 for r in results if r.cancelled),
        results=results,
    )

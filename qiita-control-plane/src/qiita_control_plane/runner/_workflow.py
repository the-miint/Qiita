"""Runner top-level orchestration loop (run_workflow and per-entry retry)."""

from __future__ import annotations

import functools
import random
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
from qiita_common.actions import (
    ALIGNMENT_IDX_BINDING,
    PROCESSING_IDX_BINDING,
    ActionDefinition,
    WorkflowAction,
    WorkflowStep,
    context_schema_default,
)
from qiita_common.api_paths import LibraryPrimitive
from qiita_common.backend_failure import BackendFailure, FailureKind, StepNoData
from qiita_common.compute_backend_client import ComputeBackendClient
from qiita_common.data_plane_errors import is_data_plane_busy
from qiita_common.models import (
    FailureType,
    ScopeTargetKind,
    StepPlanResponse,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.placement_constants import CAP_FRACTION_BINDING

from .. import step_progress
from ..fanout_dispatch import DEFAULT_FANOUT_MAX_INFLIGHT
from ..repositories.definition_settings_edit import fetch_settings_edit_since_ticket
from ..repositories.mask_definition import fetch_mask_definition_by_idx
from ..workspace import step_attempt_dir, ticket_workspace
from ._alignment import (
    ALIGN_MASK_IDX_BINDING,
    ASSEMBLY_PROCESSING_IDX_BINDING,
    _create_alignment_gate_pending,
    _require_assembly_subject,
    _require_masked_query,
    _resolve_denovo_alignment_idx,
    _workflow_writes_alignment_gate,
)
from ._base import (
    _STEP_POLL_INTERVAL_SECONDS,
    WorkflowAborted,
    _clear_transient_retry,
    _infra_backoff_delay,
    _is_transient_db_error,
    _log,
    _retry_transient_db,
    _wait_in_place,
)
from ._context import RunContext
from ._db import (
    _NO_STEP_FLOOR,
    StepResourceFloor,
    _atomic_transition,
    _bump_retry_and_requeue,
    _claim_for_dispatch,
    _fetch_action,
    _fetch_work_ticket,
    _parse_escalated_floor,
    _persist_escalated_floor,
    _retry_count,
    _safe_entry_name,
    _transition_to_failed,
    _transition_to_no_data,
)
from ._dispatch import (
    _advance_completed_step_status,
    _build_scope_target,
    _ceiling_exhausted_failure,
    _current_resource_status,
    _dispatch_step,
    _escalated_mem_floor_after_oom,
    _escalated_walltime_after_timeout,
    _fetch_plan_hint,
    _patch_resource_status,
    _retries_exhausted_failure,
    _shard_fanout_owns_finalize,
    _terminal_attempts_exhausted_failure,
)
from ._feature_table import (
    GENOME_MAP_PATH_BINDING,
    _resolve_feature_table_bindings,
)
from ._mask import (
    LIMA_ARGS_BINDING,
    MASK_IDX_BINDING,
    _mint_read_mask,
    _persist_mask_idx,
    _record_mask_gate_empty,
    _resolved_lima,
    _resolved_syndna,
    _workflow_needs_mask,
    _workflow_writes_mask_gate,
)
from ._placement import (
    _mint_placement_processing,
    _resolve_cap_fraction,
    _resolve_placement_build,
    _workflow_places,
)
from ._processing import (
    ASSEMBLER_BINDING,
    _create_amplicon_gate_pending,
    _create_assembly_gate_pending,
    _mint_processing_idx,
    _record_amplicon_gate_no_data,
    _record_assembly_gate_no_data,
    _workflow_needs_processing,
    _workflow_writes_amplicon_gate,
    _workflow_writes_assembly_gate,
)
from ._read_ingest import (
    BARCODE_MAP_BINDING,
    PREP_PROTOCOL_BINDING,
    READS_STAGING_ROOT_BINDING,
    ROUTER_PENDING_BINDING,
    SAMPLE_MAP_BINDING,
    _resolve_barcode_map,
    _resolve_prep_protocol,
    _resolve_sample_map,
    _resolve_staged_masked_reads,
    _resolve_staged_reads,
    _stage_ena_run_roster_binding,
    _stage_shard_roster,
    _workflow_declares_input,
    _workflow_declares_param,
    _workflow_needs_staged_masked_reads,
    _workflow_needs_staged_reads,
)
from ._reconstruct import (
    QC_PRODUCER_BINDING,
    _attempt_is_terminal,
    _attempt_is_unowned,
    _completed_progress_row,
    _dispatch_action,
    _reconstruct_completed_outputs,
    _workflow_qc_producer,
)
from ._reference import (
    QC_ADAPTER_BINDING,
    SORTMERNA_REF_BINDING,
    SYLPH_GENOME_MAP_BINDING,
    _resolve_host_filter_indexes,
    _resolve_qc_adapters,
    _resolve_sharded_align_index_bindings,
    _resolve_sortmerna_ref,
    _resolve_syndna_index,
    _stage_sylph_build_inputs,
    _workflow_needs_adapters,
    _workflow_needs_sharded_align_indexes,
)
from ._sylph import (
    _create_sylph_gate_pending,
    _record_sylph_gate_no_data,
    _resolve_sylph_profile,
    _workflow_profiles_sylph,
)
from ._upload import (
    _consume_upload_handles,
    _resolve_upload_handles,
    _submission_bad_input,
)


def _require_sequenced_pool_scope(scope_target: dict[str, Any]) -> None:
    """golay-demux's `barcode_map` is a sequenced_pool's roster — its resolver
    joins the pool's stored pre-flight to the pool's members. Refuse the binding
    on any other scope as the submitter's bad input, before `_resolve_barcode_map`
    reads the `sequencing_run_idx` / `sequenced_pool_idx` keys a non-pool
    `scope_target` does not even carry."""
    if scope_target["kind"] != ScopeTargetKind.SEQUENCED_POOL.value:
        raise _submission_bad_input(
            "a workflow taking barcode_map must be scoped to a sequenced_pool,"
            f" not {scope_target['kind']}"
        )


async def run_workflow(
    work_ticket_idx: int,
    pool: asyncpg.Pool,
    backend_client: ComputeBackendClient,
    *,
    signing_key: bytes,
    data_plane_url: str,
    work_ticket_workspace_root: Path,
    upload_staging_root: Path,
    default_adapter_reference_idx: int | None = None,
    poll_interval_seconds: float = _STEP_POLL_INTERVAL_SECONDS,
    resume_from: datetime | None = None,
    dispatch_cb: Callable[[int], Any] | None = None,
    max_inflight: int = DEFAULT_FANOUT_MAX_INFLIGHT,
) -> bool:
    """Execute (or resume) the workflow attached to one work ticket.

    Reads the ticket and its action from the DB, transitions to PROCESSING,
    walks each entry in ``action.steps``, and finishes by transitioning
    PROCESSING → COMPLETED. Any unhandled exception transitions the ticket to
    FAILED, best-effort PATCHes the resource to ``action.failure_status``,
    and re-raises.

    **Resume (`resume_from` set).** Startup recovery re-drives an in-flight ticket
    here instead of failing it (deploys stop/start the CP without draining).
    The loop re-walks from entry 0, but any entry already marked COMPLETED in
    `qiita.work_ticket_step` is *fast-forwarded* — its outputs are rebuilt from
    the shared workspace (a SLURM step re-reads its verified manifest via
    `result_step`; an in-process `action:` rebuilds its deterministic output
    paths) and its `target_status` PATCH is skipped (the resource is already
    past it) — never re-run. The first incomplete entry resumes: an in-flight
    SLURM step re-attaches to its persisted job id (see `_adopt_or_submit`).
    This same fast-forward also makes a `/run` redrive of a FAILED ticket skip
    its already-completed entries.

    Returns False, having written nothing, when the run loses the ticket's claim
    (`_claim_for_dispatch`); every other outcome returns True or raises.

    Pre-conditions:
        * Action ``(action_id, version)`` must exist in qiita.action with
          ``enabled=true``.
    """
    work_ticket = await _fetch_work_ticket(pool, work_ticket_idx)
    # Optional per-run resource bump (gated to wet_lab_admin+ and validated
    # <= the action ceiling at submission). Ticket-wide and static: it is the
    # same floor for every step and never changes for the ticket's life.
    # `_run_entry_with_retry` composes it with the per-step floor a prior run
    # escalated to (`escalated_resource_floor`, read below) and raises the
    # result on an OOM-killed retry.
    _override = work_ticket.get("resource_override")
    mem_gb_override = _override.get("mem_gb") if isinstance(_override, dict) else None
    resume = resume_from is not None

    # Bound BEFORE the try because the except handlers below dereference these:
    # scope_target unconditionally, `action`/`index` guarded. They are reads of
    # the work_ticket, not step I/O — scope_target is the one that CAN raise (an
    # unknown scope_target_kind), so keep `_build_scope_target` exhaustive with
    # the qiita.scope_target_kind enum or a new kind strands its tickets here.
    # `action` and `index` are pre-bound so a fetch/transition that fails before
    # the loop still leaves the handlers a defined value (they guard
    # `action is not None` and attribute a None index to the SUBMISSION stage).
    bound: dict[str, Any] = dict(work_ticket["action_context"] or {})
    scope_target = _build_scope_target(work_ticket)
    max_retries: int = work_ticket["max_retries"]
    workspace = ticket_workspace(work_ticket_workspace_root, work_ticket_idx)
    action: ActionDefinition | None = None
    index: int | None = None
    uploads_to_consume: list[int] = []
    # The processing_idx this run minted — the only value either
    # qiita.assembly_sample write below is keyed on, and None until the mint runs.
    # `bound` is seeded from action_context, which is stored verbatim and passes
    # `validate_context` with unknown keys intact, so a submitter can put a
    # `processing_idx` there; before the mint overwrites it that value is another
    # run's identity, or none at all.
    minted_processing_idx: int | None = None
    # The mask_idx this run minted for a prep_sample-scoped mask, None until the mint
    # runs; the StepNoData handler's qiita.mask_sample write is keyed on it rather
    # than on `bound`, for the reason given above.
    minted_mask_idx: int | None = None

    try:
        # Everything from the claim through the step loop is INSIDE the
        # try so ANY pre-loop failure — an action disabled between submit and
        # dispatch, a DB blip on the PROCESSING transition, a filesystem error
        # on mkdir, a bad upload handle — lands in the outer FAILED-transition
        # handler instead of stranding the ticket in PENDING/PROCESSING with no
        # failure recorded (and a misleading "marked FAILED" dispatch log). A
        # pre-loop failure is attributed to the SUBMISSION stage (no step ran
        # yet), which the failure-step-name CHECK requires to carry a NULL name.
        # A lost claim returns before that handler can touch a ticket another
        # dispatch owns.
        if not await _claim_for_dispatch(pool, work_ticket_idx, resume_from=resume_from):
            _log.warning(
                "work_ticket %d not run: %s",
                work_ticket_idx,
                "the resume found it changed since startup"
                if resume
                else "the dispatch found it no longer pending",
            )
            return False
        action = await _fetch_action(pool, work_ticket["action_id"], work_ticket["action_version"])
        if action is None:
            raise RuntimeError(
                f"action ({work_ticket['action_id']!r}, "
                f"{work_ticket['action_version']!r}) not found or disabled"
            )

        workspace.mkdir(parents=True, exist_ok=True)

        # Per-entry progress from any prior run. Empty on a first dispatch; on a
        # resume (or a /run redrive) it carries the COMPLETED rows the loop
        # fast-forwards. Loaded once — this run's own writes don't feed back in.
        progress = await step_progress.load_step_progress(pool, work_ticket_idx)
        try:
            step_progress.check_step_progress(
                work_ticket_idx, action.action_id, progress, action.steps
            )
        except step_progress.StepProgressMismatch as exc:
            raise BackendFailure(
                kind=FailureKind.CONTRACT_VIOLATION,
                stage=WorkTicketFailureStage.SUBMISSION,
                reason=str(exc),
            ) from exc

        # A dispatch that keeps step rows from an earlier attempt reuses that
        # attempt's work: a completed row is fast-forwarded, a submitted one is
        # re-attached to its live job. When a definition the ticket records had its
        # settings edited after the ticket was created, that work was done under the
        # earlier settings and the remaining steps would run under the edited ones, so
        # the ticket is failed instead. A ticket dispatched with no step row (a first
        # run, or a rerun-block re-arm, which deletes every step row) is not refused
        # here: a definition it consumes or carries from its plan runs wholly under
        # the current settings, and one it mints is refused at its mint when it
        # already records another (`runner._record`). A settings edit is refused
        # while the ticket is unfinished
        # (`definition_settings`), so this is reached by a redrive of a failed or
        # cancelled ticket.
        edit = await fetch_settings_edit_since_ticket(pool, work_ticket_idx) if progress else None
        if edit is not None:
            raise _submission_bad_input(
                f"work ticket {work_ticket_idx} records {edit['definition_kind']}"
                f" {edit['definition_ref']}, whose settings were edited at"
                f" {edit['occurred_at'].isoformat()}, after the ticket was created; its"
                " earlier attempts ran under the earlier settings, so it cannot resume."
                " Submit a new ticket, which runs under the definition its own params"
                " resolve to"
            )

        # Per-step resource floors a PRIOR run's retry ladder escalated to and
        # persisted. Empty on a first dispatch. This is what makes the ladder
        # continue across a restart / redrive instead of restarting at the YAML
        # baseline: `_run_entry_with_retry` seeds its escalating floors from the
        # entry's value here. Parsed INSIDE the try (unlike `resource_override`
        # above, whose read is total) because a malformed value raises — see
        # `_parse_escalated_floor` — and that raise must land in the handler
        # below rather than stranding the ticket with no failure recorded.
        escalated_floor = _parse_escalated_floor(
            work_ticket.get("escalated_resource_floor"), work_ticket_idx=work_ticket_idx
        )

        _log.info(
            "running workflow %s/%s for work_ticket %d (max_retries=%d)",
            action.action_id,
            action.version,
            work_ticket_idx,
            max_retries,
        )

        # Resolve `*_upload_idx` keys to filesystem paths BEFORE the step
        # loop runs. A failure here (unknown / unready / wrong-owner /
        # missing-staged-file) raises a typed BackendFailure that the
        # outer `except BackendFailure` block translates into a FAILED
        # work_ticket — same path a step-level bad input would take.
        # The consume-list is held until workflow completion so a
        # mid-step failure leaves its uploads in `ready` for the
        # operator to redrive against the same handles.
        resolved_paths, uploads_to_consume = await _resolve_upload_handles(
            pool,
            action_context=bound,
            originator_principal_idx=work_ticket["originator_principal_idx"],
            upload_staging_root=upload_staging_root,
        )
        bound.update(resolved_paths)

        # Host-filter index resolution, gated by `host_filter_enabled` in
        # action_context (two-reference for 1.2.0 via host_rype_reference_idx /
        # host_minimap2_reference_idx; legacy single host_reference_idx for 1.1.0).
        # Like upload-handle resolution it runs inside this try, so a raise
        # (unknown / non-active host reference, missing index) lands in the outer
        # FAILED handler instead of leaving the ticket stuck in PROCESSING. None
        # of the host_*_reference_idx keys are `*_upload_idx`, so the walker above
        # left them untouched.
        bound.update(await _resolve_host_filter_indexes(pool, action_context=bound))
        # Syndna's minimap2 index, resolved (and validated ACTIVE) before the mask
        # mint below reads `syndna_reference_idx` into the identity hash.
        bound.update(await _resolve_syndna_index(pool, action_context=bound))
        # lima's argument string is CP-resolved from the client's `lima_preset`
        # (never client-supplied) and bound so the lima_export step's `params:`
        # can thread it into `lima_config.json` for the container. Resolving here
        # also fails a bad preset at SUBMISSION rather than mid-loop.
        _lima = _resolved_lima(bound)
        if _lima is not None:
            bound[LIMA_ARGS_BINDING] = _lima["args"]

        bound[QC_PRODUCER_BINDING] = _workflow_qc_producer(action.steps)

        # Sharded-aligner index resolution (the `align` workflow): when a step
        # lists router_index_path/shard_directory as inputs, resolve them from
        # action_context (align_reference_idx + aligner) before the loop — the
        # consumer wiring into the resolver. Same inside-try placement as the
        # host-filter resolver so a failure (unknown / non-active reference,
        # unbuilt router / per-shard index) lands in the outer FAILED handler
        # instead of leaving the ticket stuck in PROCESSING. None of these keys are
        # `*_upload_idx`, so the upload walker left them untouched.
        if _workflow_needs_sharded_align_indexes(action.steps):
            bound.update(await _resolve_sharded_align_index_bindings(pool, action_context=bound))

        # QC adapter materialization: when any step needs `adapter_parquet` (the
        # qc step) AND the mask enables QC adapter trimming, DoGet the configured
        # artifact_sequence_set reference's sequences and stage them as a local
        # Parquet in the ticket workspace. Same pre-loop, inside-try placement as
        # host-filter resolution so a failure (unconfigured / non-active / empty
        # adapter set) lands in the outer FAILED handler rather than leaving the
        # ticket stuck in PROCESSING.
        #
        # `qc_adapter_enabled` defaults True (absent ⇒ short-read, unchanged). A
        # long-read / PacBio mask sets it False: no adapter set is fetched or bound,
        # so the qc step runs the length/quality filter with no adapter trim (its
        # `adapter_parquet` is an optional input — see the read-mask workflows).
        if _workflow_needs_adapters(action.steps) and bound.get("qc_adapter_enabled", True):
            bound.update(
                await _resolve_qc_adapters(
                    pool,
                    default_adapter_reference_idx=default_adapter_reference_idx,
                    data_plane_url=data_plane_url,
                    signing_key=signing_key,
                    workspace=workspace,
                )
            )

        # Read-ingest bindings (bcl-convert workflow's `ingest_reads` step):
        # materialize the pool roster as a Parquet and hand the step the scratch
        # root it writes durable per-sample reads under. Same inside-try
        # placement as the resolvers above. `convert_dir` is NOT resolved here —
        # it is the upstream `bcl_convert` step's output, bound during the loop.
        if _workflow_declares_input(action.steps, SAMPLE_MAP_BINDING):
            bound.update(await _resolve_sample_map(bound, workspace))
        # golay-demux consumes the same shape: a barcode roster + the staging root.
        if _workflow_declares_input(action.steps, BARCODE_MAP_BINDING):
            _require_sequenced_pool_scope(scope_target)
            bound.update(
                await _resolve_barcode_map(
                    pool,
                    bound,
                    workspace,
                    sequencing_run_idx=scope_target["sequencing_run_idx"],
                    sequenced_pool_idx=scope_target["sequenced_pool_idx"],
                )
            )
        if _workflow_declares_input(action.steps, READS_STAGING_ROOT_BINDING):
            bound[READS_STAGING_ROOT_BINDING] = str(upload_staging_root)

        # amplicon's denoise: materialize the SortMeRNA reference to a FASTA.
        if _workflow_declares_input(action.steps, SORTMERNA_REF_BINDING):
            bound.update(
                await _resolve_sortmerna_ref(
                    pool,
                    bound,
                    data_plane_url=data_plane_url,
                    signing_key=signing_key,
                    workspace=workspace,
                )
            )

        if _workflow_declares_param(action.steps, PREP_PROTOCOL_BINDING):
            bound.update(await _resolve_prep_protocol(pool, scope_target))

        # ENA run-roster binding (download-ena-study workflow's
        # `ingest_ena_reads` step): see _stage_ena_run_roster_binding for the
        # live-read and declared-input-name rationale. Same inside-try
        # placement as the resolvers above.
        staged_roster = await _stage_ena_run_roster_binding(
            pool,
            action_steps=action.steps,
            scope_target=scope_target,
            action_context=bound,
            workspace=workspace,
        )
        if staged_roster is not None:
            bound.update(staged_roster)

        # amplicon declares no reads input; denoise streams them at runtime.

        # Read-mask identity: when a step threads `mask_idx` through its params
        # (the host_filter step), bind the mask_idx before the loop. Same
        # inside-try placement as the resolvers above so a failure lands in the
        # outer FAILED handler.
        #   - PREP_SAMPLE: mint the mask for this filtering config (deduped on the
        #     config hash) and persist it onto the ticket.
        #   - BLOCK: the mask was resolved AT PLAN TIME (the partition key) and
        #     stored on `work_ticket.mask_idx`; bind that value directly — never
        #     re-mint (a block spans many samples, has no single prep_sample the
        #     mint keys on, and the partition already fixed the identity).
        # Ahead of the staged-read binding below: that resolver ends a sample whose
        # ingest stored no reads at NO_DATA, and the StepNoData handler needs this
        # mask_idx to record the sample as masked (`_record_mask_gate_empty`).
        if _workflow_needs_mask(action.steps):
            if scope_target["kind"] == ScopeTargetKind.PREP_SAMPLE.value:
                adapter_path = bound.get(QC_ADAPTER_BINDING)
                # Host refs come from the SAME action_context values
                # `_resolve_host_filter_indexes` consumes for the applied filter,
                # so the minted mask_idx's params describe the filter that ran.
                # Absent → None (faithful "no host filtering").
                bound.update(
                    await _mint_read_mask(
                        pool,
                        action_id=action.action_id,
                        action_version=action.version,
                        prep_sample_idx=scope_target["prep_sample_idx"],
                        originator_principal_idx=work_ticket["originator_principal_idx"],
                        instrument_model=bound.get("instrument_model"),
                        adapter_parquet=Path(adapter_path) if adapter_path is not None else None,
                        default_adapter_reference_idx=default_adapter_reference_idx,
                        host_rype_reference_idx=bound.get("host_rype_reference_idx"),
                        host_minimap2_reference_idx=bound.get("host_minimap2_reference_idx"),
                        # What actually distinguishes the five PacBio protocols:
                        # prep_protocol_idx is uniform across them. Both are gated
                        # on their `*_enabled` flag, so a stale key cannot shift
                        # the hash of a run that did not use the feature.
                        resolved_lima=_resolved_lima(bound),
                        resolved_syndna=_resolved_syndna(bound),
                        # Recorded on the ticket in the mint's transaction (durable
                        # traceability and a cheap shared-mask guard).
                        work_ticket_idx=work_ticket_idx,
                    )
                )
                minted_mask_idx = bound[MASK_IDX_BINDING]
            elif scope_target["kind"] == ScopeTargetKind.BLOCK.value:
                block_mask_idx = work_ticket["mask_idx"]
                if block_mask_idx is None:
                    raise _submission_bad_input(
                        "a block-scoped read-mask ticket must carry a pre-resolved "
                        "mask_idx (set at plan time); found NULL on the work_ticket"
                    )
                bound[MASK_IDX_BINDING] = block_mask_idx
            else:
                raise _submission_bad_input(
                    "a workflow that masks reads (threads mask_idx) must be "
                    f"prep_sample- or block-scoped; got {scope_target['kind']!r}"
                )

        # Staged-read binding (read-mask workflows): `reads` is consumed by qc /
        # host_filter but produced by no step, so bind it from stored reads.
        # Inside-try so an un-ingested sample / empty block FAILs cleanly.
        #   - PREP_SAMPLE: one sample's durable stored reads (per-sample path).
        #   - BLOCK: the union of the block's members' `read` sub-ranges, sourced
        #     from the persistent DuckLake `read` table (the block-compute path).
        if _workflow_needs_staged_reads(action.steps):
            if scope_target["kind"] == ScopeTargetKind.PREP_SAMPLE.value:
                bound.update(
                    await _resolve_staged_reads(
                        pool,
                        scope_target,
                        upload_staging_root,
                        data_plane_url=data_plane_url,
                        signing_key=signing_key,
                        workspace=workspace,
                    )
                )
            elif scope_target["kind"] == ScopeTargetKind.BLOCK.value:
                # A block's steps STREAM their reads from the data plane at
                # runtime (POST /read/ticket/doget, keyed on work_ticket_idx), so
                # the control plane stages nothing — a block step declares NO
                # `reads` input, and that absence is the signal. Reaching here
                # means a BLOCK workflow declared one anyway, which nothing binds:
                # the step would receive an unbound input and fail obscurely
                # inside the job. Fail at submit instead.
                #
                # (The raw-vs-masked decision that used to live here moved to
                # `block_read.resolve_block_read_scope`, applied by the mint route
                # at runtime — where it also sees an alignment_definition row
                # removed after submission.)
                raise _submission_bad_input(
                    "a block-scoped workflow must not declare a `reads` input: a "
                    "block's steps stream their reads from the data plane at "
                    "runtime, so nothing binds it"
                )
            else:
                raise _submission_bad_input(
                    "a workflow that masks stored reads must be prep_sample- or "
                    f"block-scoped; got {scope_target['kind']!r}"
                )

        # Staged MASKED-read binding (assembly workflows): `masked_reads_fastq` is
        # a sample's `read_masked` pass-set for the action_context `mask_idx`,
        # STREAMED from the data plane over a `read_masked` DoGet straight to gzip
        # FASTQ (miint's native COPY FORMAT FASTQ) — no bespoke DoAction, no
        # intermediate Parquet. Distinct from `reads` (raw) above — read-mask
        # workflows consume raw reads to CREATE a mask; long-read-assembly consumes
        # an EXISTING mask's pass-set to assemble.
        if _workflow_needs_staged_masked_reads(action.steps):
            if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
                raise _submission_bad_input(
                    "a workflow that assembles masked reads must be prep_sample-"
                    f"scoped; got {scope_target['kind']!r}"
                )
            if bound.get(MASK_IDX_BINDING) is None:
                raise _submission_bad_input(
                    "a masked-reads workflow requires `mask_idx` in action_context"
                )
            mask_idx = int(bound[MASK_IDX_BINDING])
            # Persist the CONSUMED mask onto the ticket, the same column the minting
            # path writes — see the shared-mask guard in
            # qiita_control_plane.cli.admin.mask for what reads it.
            #
            # BEFORE the resolver, because the resolver has a terminal exit that is
            # not a failure: a sample with no passing reads raises StepNoData, which
            # lands the ticket in NO_DATA. Persisting afterwards would leave that
            # ticket NULL forever in a state the guard still protects. Existence is
            # checked here rather than left to the FK so a context naming no mask
            # says so instead of raising ForeignKeyViolationError.
            if await fetch_mask_definition_by_idx(pool, mask_idx) is None:
                raise _submission_bad_input(
                    f"action_context names mask_idx {mask_idx}, which does not exist"
                )
            await _persist_mask_idx(pool, work_ticket_idx, mask_idx)
            bound.update(
                await _resolve_staged_masked_reads(
                    pool,
                    scope_target,
                    mask_idx,
                    data_plane_url=data_plane_url,
                    signing_key=signing_key,
                    workspace=workspace,
                )
            )

        # Sharded-index build roster (build-shard-index workflow): a
        # reference-scoped ticket carrying a non-NULL shard_id builds ONE shard.
        # Stage its feature roster (`shard_features`) + `shard_id` before the loop
        # so the build steps' Inputs resolve. Inside-try, so a Flight failure /
        # empty shard FAILs the ticket cleanly. Keyed off the ticket's shard_id
        # (not a step-input scan) — the whole ticket is a single-shard build.
        if (
            scope_target["kind"] == ScopeTargetKind.REFERENCE.value
            and work_ticket.get("shard_id") is not None
        ):
            bound.update(
                await _stage_shard_roster(
                    pool,
                    scope_target["reference_idx"],
                    work_ticket["shard_id"],
                    data_plane_url=data_plane_url,
                    signing_key=signing_key,
                    workspace=workspace,
                )
            )

        # Feature-table (OGU) genome-map staging (estimate-feature-table workflow):
        # when a step consumes `genome_map_path`, stage the reference's
        # feature->genome map and validate the cohort's alignment_sample
        # completeness + reference/scope consistency at SUBMIT. reference_idx is the
        # scope scalar (reference-scoped ticket). Same inside-try placement as the
        # resolvers above so a bad cohort / mismatched reference FAILs the ticket
        # cleanly instead of leaving it stuck in PROCESSING.
        if scope_target["kind"] == ScopeTargetKind.REFERENCE.value and _workflow_declares_input(
            action.steps, GENOME_MAP_PATH_BINDING
        ):
            bound.update(
                await _resolve_feature_table_bindings(
                    pool,
                    action_context=bound,
                    reference_idx=scope_target["reference_idx"],
                    workspace=workspace,
                    data_plane_url=data_plane_url,
                    signing_key=signing_key,
                )
            )

        # sylph database build (build-sylph-index workflow): stage the reference's
        # genome map and the exclusion set the build leaves out, before the loop.
        if scope_target["kind"] == ScopeTargetKind.REFERENCE.value and _workflow_declares_input(
            action.steps, SYLPH_GENOME_MAP_BINDING
        ):
            bound.update(
                await _stage_sylph_build_inputs(pool, scope_target["reference_idx"], workspace)
            )

        # sylph profile (sylph-profile workflow): check the ticket's mask and fix its
        # sylph database before the processing mint, which hashes both
        # (`runner._sylph`).
        if _workflow_profiles_sylph(action.steps):
            if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
                raise _submission_bad_input(
                    "a workflow that gates sylph profiling (declares "
                    f"{LibraryPrimitive.FINALIZE_SYLPH_SAMPLE}) must be "
                    f"prep_sample-scoped; got {scope_target['kind']!r}"
                )
            bound.update(
                await _resolve_sylph_profile(
                    pool,
                    work_ticket_idx=work_ticket_idx,
                    prep_sample_idx=scope_target["prep_sample_idx"],
                    bound=bound,
                )
            )

        # Placement build: a workflow whose steps thread the krepp build's path is
        # fixed to its reference's active build on the first dispatch and reads that
        # build back on every later one (`_placement`). Resolved before the
        # processing mint so a reference without an active build fails the ticket
        # before any step runs. A placement of an existing run (its context names
        # the run) also needs that run's gate to read 'completed'.
        if _workflow_places(action.steps):
            if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
                raise _submission_bad_input(
                    f"a placement workflow must be prep_sample-scoped; got {scope_target['kind']!r}"
                )
            if bound.get(ASSEMBLY_PROCESSING_IDX_BINDING) is not None:
                await _require_assembly_subject(
                    pool,
                    processing_idx=int(bound[ASSEMBLY_PROCESSING_IDX_BINDING]),
                    prep_sample_idx=scope_target["prep_sample_idx"],
                )
            bound[CAP_FRACTION_BINDING] = _resolve_cap_fraction(bound, action.context_schema)
            bound.update(
                await _resolve_placement_build(
                    pool,
                    work_ticket_idx=work_ticket_idx,
                    prep_sample_idx=scope_target["prep_sample_idx"],
                    bound=bound,
                )
            )

        # Processing identity: when a step threads `processing_idx` (the assembly
        # membership + load steps), mint the run's processing_idx before the loop —
        # the canonical-params hash of {workflow, version, result-affecting knobs
        # like the assembler}. Same inside-try placement so a mint failure lands in
        # the FAILED handler. A re-mint on resume re-resolves the same id via the
        # params-hash upsert, unless the processing's settings were edited since the
        # first attempt, which fails the ticket (`_mint_processing_idx`).
        if _workflow_needs_processing(action.steps):
            # Single-source the assembler default from the action's context_schema
            # (the one result-affecting knob today) — the same default the hash and
            # the container use, so neither can drift from a re-declared literal.
            assembler_default = context_schema_default(action.context_schema, ASSEMBLER_BINDING)
            processing_bindings = await _mint_processing_idx(
                pool,
                action_id=action.action_id,
                action_version=action.version,
                bound=bound,
                assembler_default=assembler_default,
                work_ticket_idx=work_ticket_idx,
            )
            bound.update(processing_bindings)
            minted_processing_idx = processing_bindings[PROCESSING_IDX_BINDING]

        # Placement identity: after the assembly mint, which a long-read-assembly
        # ticket's placement names (`_placement`).
        if _workflow_places(action.steps):
            bound.update(await _mint_placement_processing(pool, bound))

        # Completion gate: a workflow declaring the terminal
        # `finalize-assembly-sample` action gets its qiita.assembly_sample row
        # materialized 'pending' here, right after the mint that gives the row its
        # key (see `_create_assembly_gate_pending`). The gate row is keyed on
        # (processing_idx, prep_sample), so the ticket must be prep_sample-scoped.
        if _workflow_writes_assembly_gate(action.steps):
            if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
                raise _submission_bad_input(
                    "a workflow that gates assembly completion (declares "
                    f"{LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE}) must be "
                    f"prep_sample-scoped; got {scope_target['kind']!r}"
                )
            if minted_processing_idx is None:
                # Per-ticket backstop for the load-time refusal on ActionDefinition
                # (`_assembly_gate_declares_a_processing_identity`), which owns the
                # argument and which `_fetch_action` applies to the qiita.action row
                # as well. `_workflow_writes_assembly_gate` and
                # `_workflow_needs_processing` are independent reads of
                # `action.steps`; this is where they would disagree.
                raise _submission_bad_input(
                    "a workflow that gates assembly completion (declares "
                    f"{LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE}) must thread "
                    f"{PROCESSING_IDX_BINDING} through a step's params so the run "
                    "identity the gate row is keyed on is minted"
                )
            await _create_assembly_gate_pending(
                pool,
                processing_idx=minted_processing_idx,
                prep_sample_idx=scope_target["prep_sample_idx"],
            )

        # Amplicon completion gate: a workflow declaring the terminal
        # `finalize-amplicon-sample` action gets the pool's qiita.amplicon_sample
        # rows materialized 'pending' here (see `_create_amplicon_gate_pending`).
        #
        # Known gap, shared with the assembly gate above: this runs on every
        # dispatch, so redriving a ticket that already completed finalize reopens
        # its 'no_data' rows to 'pending' (the reopen asymmetry in
        # `create_amplicon_samples_pending`) while the completed finalize step is
        # fast-forwarded rather than re-run, stranding them at 'pending'. The fix
        # belongs across both gates, not here.
        if _workflow_writes_amplicon_gate(action.steps):
            if scope_target["kind"] != ScopeTargetKind.SEQUENCED_POOL.value:
                raise _submission_bad_input(
                    "a workflow that gates amplicon completion (declares "
                    f"{LibraryPrimitive.FINALIZE_AMPLICON_SAMPLE}) must be "
                    f"sequenced_pool-scoped; got {scope_target['kind']!r}"
                )
            if minted_processing_idx is None:
                raise _submission_bad_input(
                    "a workflow that gates amplicon completion (declares "
                    f"{LibraryPrimitive.FINALIZE_AMPLICON_SAMPLE}) must thread "
                    f"{PROCESSING_IDX_BINDING} through a step's params so the run "
                    "identity the gate rows are keyed on is minted"
                )
            await _create_amplicon_gate_pending(
                pool,
                processing_idx=minted_processing_idx,
                sequenced_pool_idx=scope_target["sequenced_pool_idx"],
            )

        # sylph completion gate, keyed like the assembly gate above.
        if _workflow_profiles_sylph(action.steps):
            if minted_processing_idx is None:
                raise _submission_bad_input(
                    "a workflow that gates sylph profiling (declares "
                    f"{LibraryPrimitive.FINALIZE_SYLPH_SAMPLE}) must thread "
                    f"{PROCESSING_IDX_BINDING} through a step's params so the run "
                    "identity the gate row is keyed on is minted"
                )
            await _create_sylph_gate_pending(
                pool,
                processing_idx=minted_processing_idx,
                prep_sample_idx=scope_target["prep_sample_idx"],
            )

        # De novo alignment identity + completion gate: a workflow declaring the
        # terminal `finalize-alignment-sample` action aligns ONE sample against its own
        # assembly, so there is no planner to have fixed the identity — mint it here,
        # from the run's canonical params, and materialize its gate row 'pending'.
        # Same inside-try placement as the resolvers above so a failure lands in the
        # FAILED handler.
        if _workflow_writes_alignment_gate(action.steps):
            if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
                raise _submission_bad_input(
                    "a workflow that gates alignment completion (declares "
                    f"{LibraryPrimitive.FINALIZE_ALIGNMENT_SAMPLE}) must be "
                    f"prep_sample-scoped; got {scope_target['kind']!r}"
                )
            prep_sample_idx = scope_target["prep_sample_idx"]
            if bound.get(ALIGN_MASK_IDX_BINDING) is None:
                raise _submission_bad_input(
                    f"a de novo alignment workflow requires {ALIGN_MASK_IDX_BINDING!r} "
                    "in action_context: it selects which of the sample's reads are "
                    "aligned"
                )
            if bound.get(ASSEMBLY_PROCESSING_IDX_BINDING) is None:
                raise _submission_bad_input(
                    "a de novo alignment workflow requires "
                    f"{ASSEMBLY_PROCESSING_IDX_BINDING!r} in action_context: it selects "
                    "which assembly run's contigs are the subject"
                )
            denovo_mask_idx = int(bound[ALIGN_MASK_IDX_BINDING])
            if await fetch_mask_definition_by_idx(pool, denovo_mask_idx) is None:
                raise _submission_bad_input(
                    f"action_context names {ALIGN_MASK_IDX_BINDING} {denovo_mask_idx}, "
                    "which does not exist"
                )
            # The mask CONFIG existing is not the mask having RUN on this sample. Both
            # refusals come before the writes below, and before the mask column, since
            # neither has a terminal-but-not-a-failure exit to preserve a column for.
            await _require_masked_query(
                pool, mask_idx=denovo_mask_idx, prep_sample_idx=prep_sample_idx
            )
            # Persist the CONSUMED mask onto the ticket BEFORE the assembly-gate check,
            # for the reason the staged-masked-reads branch above persists before its
            # resolver: the check has a terminal exit that is not a failure (a run that
            # assembled nothing lands the ticket in NO_DATA), and persisting afterwards
            # would leave that ticket's mask column NULL forever.
            await _persist_mask_idx(pool, work_ticket_idx, denovo_mask_idx)
            # Terminal-but-not-a-failure and bad-input both live in this one call, and
            # it runs BEFORE the mint so no alignment_sample row is left at 'pending'
            # for a run that will never move it.
            await _require_assembly_subject(
                pool,
                processing_idx=int(bound[ASSEMBLY_PROCESSING_IDX_BINDING]),
                prep_sample_idx=prep_sample_idx,
            )
            bound.update(
                await _resolve_denovo_alignment_idx(
                    pool,
                    action_id=action.action_id,
                    action_version=action.version,
                    context_schema=action.context_schema,
                    bound=bound,
                    originator_principal_idx=work_ticket["originator_principal_idx"],
                    work_ticket_idx=work_ticket_idx,
                )
            )
            # `_resolve_denovo_alignment_idx` has recorded the alignment on the
            # ticket: a mint records it in its own transaction; a re-attach finds it
            # already recorded and writes nothing.
            await _create_alignment_gate_pending(
                pool,
                alignment_idx=bound[ALIGNMENT_IDX_BINDING],
                prep_sample_idx=prep_sample_idx,
            )

        # Default-OFF anchor for the whole-reference rype_router build gate. The
        # `when: router_pending` router entries (sharded reference-add) must NOT
        # run unless the plan-shards arm sets router_pending True (N > 0). Because
        # an absent `when:` key defaults ON, seed it False here so the gate is OFF
        # in every no-router case — including when plan-shards is skipped
        # (shard_index explicitly false, so it never runs and never sets the key)
        # or a no-op. plan-shards overrides this to True on a real fan-out; on a
        # resume the completed plan-shards re-derives it from the durable shard
        # assignment (see `_reconstruct_completed_outputs`). Harmless for
        # workflows with no router entries (nothing reads the key).
        bound.setdefault(ROUTER_PENDING_BINDING, False)

        ctx = RunContext(
            pool=pool,
            work_ticket_idx=work_ticket_idx,
            backend_client=backend_client,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
            scope_target=scope_target,
            action_ceiling=action.action_ceiling,
            max_retries=max_retries,
            poll_interval_seconds=poll_interval_seconds,
            resume=resume,
            dispatch_cb=dispatch_cb,
            max_inflight=max_inflight,
            mem_gb_override=mem_gb_override,
            workspace=workspace,
            prior_progress=progress,
        )
        for index, entry in enumerate(action.steps):
            # Conditional gate (WorkflowStep/WorkflowAction.when): skip this
            # entry when its named action_context key is present and falsy
            # (default-ON — an absent key RUNS the step; read-mask's
            # context_schema `required:` is what stops that being a footgun).
            # Evaluated FIRST, before the fast-forward / target_status PATCH /
            # dispatch, so a gated-off entry neither advances status nor binds
            # outputs.
            #
            # `bound` is NOT just the persisted action_context: it is seeded from
            # it, then accumulates resolved paths, mask bindings, the minted
            # processing_idx, and `bound.update(outputs)` after EVERY completed
            # step. So a later entry's gate key can in principle be shadowed by an
            # earlier step's OUTPUT binding. Nothing does that today (every shipped
            # `when:` key comes from action_context), but do not assume otherwise
            # when naming an output. Resume is unaffected: action_context is
            # persisted, and a skipped entry `continue`s rather than being filtered
            # out, so step_index stays stable.
            if entry.when is not None and not bool(bound.get(entry.when, True)):
                _log.info(
                    "workflow %d: skipping entry %d (%s) — when=%r is falsy",
                    work_ticket_idx,
                    index,
                    entry.name,
                    entry.when,
                )
                continue

            completed = _completed_progress_row(progress, index)

            if completed is not None:
                # Fast-forward an entry a prior run already finished: rebuild
                # its outputs from disk without re-running it (an in-process
                # action: is not idempotent; a SLURM step's result is
                # re-verified from its manifest).
                #
                # Its status advance must be RE-APPLIED here, not skipped: a
                # `/run` redrive of a FAILED ticket resets a `failed` reference
                # to `pending` (the FSM's only legal exit from `failed`) while
                # KEEPING the completed step rows, rewinding the resource behind
                # the transitions those steps already made. Without re-walking
                # those edges the reference sits at `pending` while the first
                # not-yet-completed step tries to advance from where it left off
                # (e.g. `minting → loading`), which is illegal and dead-ends the
                # redrive. `_advance_completed_step_status` only ever moves the
                # resource FORWARD along a legal edge; on a normal
                # startup-recovery resume (resource not rewound) it is a no-op or
                # a rejected backward edge, both benign.
                if entry.target_status:
                    await _advance_completed_step_status(pool, scope_target, entry.target_status)
                bound.update(await _reconstruct_completed_outputs(ctx, entry, completed))
                continue

            if entry.target_status:
                # Idempotent status advance, keyed off the resource's ACTUAL
                # status (single-CP-process contract makes that authoritative).
                # On a resume the PATCH may already have fired before the crash
                # — re-issuing the same transition raises IllegalStatusTransition
                # — so only PATCH when the resource isn't already there.
                if await _current_resource_status(pool, scope_target) != entry.target_status:
                    await _patch_resource_status(pool, scope_target, entry.target_status)

            outputs = await _run_entry_with_retry(
                ctx,
                index=index,
                entry=entry,
                # Only `step:` entries carry baseline_resources and escalate, so
                # only they ever WRITE a floor. `_step_entry_names_unique`
                # constrains `step:` names only, so an `action:` entry may share
                # a step's name and read that step's floor here — harmless,
                # because the floors are threaded solely into `_dispatch_step`,
                # which an `action:` entry never reaches.
                persisted_floor=escalated_floor.get(entry.name, _NO_STEP_FLOOR),
                bound=bound,
            )
            bound.update(outputs)

        # Anything below this line is "finalize" stage — failures here
        # must classify as FINALIZE (with NULL step_name) to honor the
        # `work_ticket_failure_step_name_consistent` DB CHECK. The inner
        # try wraps the success path so a BackendFailure raised by
        # `_atomic_transition` (e.g. PROCESSING → COMPLETED couldn't fire
        # because state changed under us) carries the right stage.
        #
        # Three UPDATEs fire here as ONE Postgres transaction:
        #
        #   (1) qiita.upload  : ready  → consumed (every resolved upload)
        #   (2) qiita.reference: <prev> → action.success_status (e.g. active)
        #   (3) qiita.work_ticket: processing → completed
        #
        # The transaction binds all three so a mid-finalize failure can't
        # leave the system in a partial state — uploads consumed with a
        # PROCESSING ticket, or a COMPLETED ticket whose uploads are still
        # `ready`. Either everything advances or nothing does; the inner
        # except below reclassifies any raise as a FINALIZE failure and
        # the outer handler then transitions the ticket to FAILED with
        # the rollback already applied.
        try:
            async with pool.acquire() as conn, conn.transaction():
                await _consume_upload_handles(conn, upload_idxs=uploads_to_consume)
                # Skip the success_status patch when a sharded fan-out is in
                # progress — finalize-shard owns `indexing → active` once every
                # shard registers (see `_shard_fanout_owns_finalize`). Every
                # other case (unsharded ref-add, sharded-but-N=0, host-ref-add)
                # patches inline as before.
                if action.success_status and not await _shard_fanout_owns_finalize(
                    conn, scope_target, bound
                ):
                    await _patch_resource_status(conn, scope_target, action.success_status)
                await _atomic_transition(
                    conn,
                    work_ticket_idx,
                    expected=WorkTicketState.PROCESSING,
                    new=WorkTicketState.COMPLETED,
                )
        except Exception as exc:
            raise BackendFailure(
                kind=FailureKind.UNKNOWN_PERMANENT,
                stage=WorkTicketFailureStage.FINALIZE,
                step_name=None,
                reason=f"{type(exc).__name__}: {exc!s}"[: step_progress.FAILURE_REASON_MAX_CHARS],
            ) from exc

        _log.info("workflow %d completed", work_ticket_idx)
        return True
    except WorkflowAborted as exc:
        # The ticket went terminal in the DB out from under us — an operator
        # force-fail/cancel. The terminal state + failure surface were set
        # externally; do NOT re-transition or PATCH (that would clobber the
        # operator's failure surface). Just stop. Not re-raised: this is a
        # clean, expected unwind, not a task-level error for _run_and_log.
        _log.warning(
            "workflow %d aborted: ticket went %s out from under the runner; stopping",
            work_ticket_idx,
            exc.state,
        )
        # Clear our own in-place-retry marker so the now-terminal ticket doesn't
        # carry a stale "stuck since T" reason (which a monitoring query would
        # misread). Safe: transient_* is orthogonal to state/failure_*, and the
        # write is guarded to a no-op when nothing is set.
        await _clear_transient_retry(pool, work_ticket_idx)
        return True
    except StepNoData as exc:
        # Terminal no-data outcome (an empty FASTQ well) — NOT a failure. The
        # step minted no identifiers and wrote no output; transition the ticket
        # PROCESSING → NO_DATA with NULL failure_* columns. Deliberately does
        # NOT PATCH action.failure_status (this isn't a failure) and does NOT
        # advance action.success_status (the resource didn't reach the success
        # state — no data was produced). Clear any in-place-retry marker so the
        # now-terminal ticket shows no stale "stuck retrying" reason.
        _log.info("workflow %d ended with no data: %s", work_ticket_idx, exc)
        # Close the assembly_sample gate (see `_record_assembly_gate_no_data`)
        # before the transition, not after. A raise here comes from inside an
        # `except` handler, so this try's other handlers never see it: it escapes
        # to `dispatch._run_and_log` and the ticket stays PROCESSING with NULL
        # failure_*. Two things move it from there — a startup reconcile re-drive
        # (`resume_from`), and an operator cancel followed by `/run`; `/run` alone
        # 409s on PROCESSING. Either re-drive reaches this write again, because
        # assembly_hash re-raises StepNoData deterministically. Transitioning
        # first would leave a terminal NO_DATA ticket instead — reconcile skips
        # terminal states and `/run` 409s on them — behind a 'pending' gate row
        # with nothing left to move it.
        if (
            action is not None
            and _workflow_writes_assembly_gate(action.steps)
            and minted_processing_idx is not None
        ):
            await _record_assembly_gate_no_data(
                pool,
                processing_idx=minted_processing_idx,
                prep_sample_idx=scope_target["prep_sample_idx"],
            )
        # The mask_sample gate for a sample ingest found empty, before the
        # transition for the same reason; a re-drive re-raises StepNoData from the
        # same empty input.
        if (
            action is not None
            and _workflow_writes_mask_gate(action.steps)
            and minted_mask_idx is not None
        ):
            await _record_mask_gate_empty(
                pool,
                mask_idx=minted_mask_idx,
                prep_sample_idx=scope_target["prep_sample_idx"],
                work_ticket_idx=work_ticket_idx,
            )
        # The pool's amplicon_sample gate when denoise produced no ASV for any sample,
        # before the transition for the same reason; a re-drive re-raises StepNoData
        # from the same empty pool. Pool-scoped (amplicon is sequenced_pool-scoped),
        # so every 'pending' row for the run goes 'no_data', not one sample's.
        if (
            action is not None
            and _workflow_writes_amplicon_gate(action.steps)
            and minted_processing_idx is not None
        ):
            await _record_amplicon_gate_no_data(
                pool,
                processing_idx=minted_processing_idx,
                sequenced_pool_idx=scope_target["sequenced_pool_idx"],
            )
        # The sylph_sample gate when the job found no read or no genome, before the
        # transition for the same reason; a re-drive re-raises StepNoData from the same
        # reads and database.
        if (
            action is not None
            and _workflow_profiles_sylph(action.steps)
            and minted_processing_idx is not None
        ):
            await _record_sylph_gate_no_data(
                pool,
                processing_idx=minted_processing_idx,
                prep_sample_idx=scope_target["prep_sample_idx"],
            )
        await _transition_to_no_data(pool, work_ticket_idx)
        return True
    except BackendFailure as exc:
        # Permanent (including RETRIES_EXHAUSTED); a transient failure reaches
        # here only from outside the retry loop (pre-loop resolvers, fast-forward
        # result re-reads). The retry loop has not transitioned the ticket — we
        # own that transition here so failure_status PATCH and the FAILED row
        # insert happen together.
        _log.warning("workflow %d failed: %s", work_ticket_idx, exc)
        if action is not None and action.failure_status:
            try:
                await _patch_resource_status(pool, scope_target, action.failure_status)
            except Exception:
                _log.exception(
                    "best-effort failure_status PATCH for work_ticket %d failed",
                    work_ticket_idx,
                )
        await _retry_transient_db(
            functools.partial(
                _transition_to_failed,
                pool,
                work_ticket_idx,
                failure_type=(FailureType.RETRIABLE if exc.transient else FailureType.PERMANENT),
                failure_stage=exc.stage,
                failure_step_name=exc.step_name,
                failure_reason=exc.reason,
            ),
            work_ticket_idx=work_ticket_idx,
            what="marking the ticket failed",
        )
        raise
    except Exception as exc:
        # Plain Python from inside the step loop — LIBRARY primitive
        # raising untyped, or a programming bug. Treat as
        # UNKNOWN_PERMANENT (re-running won't change a deterministic
        # Python failure) and tag with the most recent step's name so
        # ops dashboards can join back to action metadata. Re-raise the
        # original exception unchanged so callers that asserted on its
        # type keep working.
        #
        # EXCEPT a transient CP-DB error (a `command_timeout` / brief connection
        # blip on one of the runner's OWN DB calls): that is NOT a deterministic
        # failure of the step's work — the ticket's state is fully recoverable
        # once PG is reachable — so record it RETRIABLE (not PERMANENT) so a
        # `/run` redrive re-attempts instead of the ticket being abandoned (the
        # healthy, often already-submitted SLURM job orphaned). The runner's DB
        # calls around a step retry in place first (`_retry_transient_db`); this
        # is where one lands once those retries are spent, or from a call that
        # does not retry.
        transient_db = _is_transient_db_error(exc)
        _log.exception("workflow %d failed (unwrapped exception)", work_ticket_idx)
        if action is not None and action.failure_status:
            try:
                await _patch_resource_status(pool, scope_target, action.failure_status)
            except Exception:
                _log.exception(
                    "best-effort failure_status PATCH for work_ticket %d failed",
                    work_ticket_idx,
                )
        # A failure before the step loop ran (index unbound) has no step to
        # attribute to — record it as SUBMISSION with a NULL step name, which
        # the failure-step-name CHECK requires. Only a failure from inside the
        # loop is a STEP_RUN (index is the entry that raised; it stays None until
        # the loop's first iteration binds it).
        _failed_index = index
        await _retry_transient_db(
            functools.partial(
                _transition_to_failed,
                pool,
                work_ticket_idx,
                failure_type=FailureType.RETRIABLE if transient_db else FailureType.PERMANENT,
                failure_stage=(
                    WorkTicketFailureStage.STEP_RUN
                    if _failed_index is not None
                    else WorkTicketFailureStage.SUBMISSION
                ),
                failure_step_name=_safe_entry_name(action, _failed_index),
                failure_reason=(
                    ("transient control-plane DB error: " if transient_db else "")
                    + f"{type(exc).__name__}: {exc!s}"
                )[: step_progress.FAILURE_REASON_MAX_CHARS],
            ),
            work_ticket_idx=work_ticket_idx,
            what="marking the ticket failed",
        )
        raise


# A step names this in `params:` to learn that a transient failure of its attempt would exhaust
# the ticket's retries. The runner sets it on every attempt, so a submitted value is overwritten.
FINAL_ATTEMPT_BINDING = "final_attempt"


def _retries_spent(ctx: RunContext, retry_count: int) -> bool:
    return retry_count >= ctx.max_retries


# A data plane with no free DuckLake connection refuses the request
# (`qiita-data-plane/src/pool.rs`), and a connection frees only when another request ends.
# A native step's read stream holds its connection while the step works through the rows,
# so a refused entry can wait as long as the longest step ahead of it: align_denovo
# attempts on the deploy host ran up to 2 h 31 min (sacct, 2026-11-29), while each refusal
# they caused ended its attempt within seconds, and the ticket's retries, taken with no
# delay, ran out in about 30 s.
#
# So a busy refusal is retried apart from `max_retries`, with a growing delay, until
# `_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS` after the entry's first refusal; after that it is
# handled like any other transient failure. The window is longer than the longest attempt
# above. The delay doubles from the base up to the cap, and each wait is drawn from the
# upper half of that delay, so entries refused in the same second do not come back in the
# same second. A restarted control plane resuming the ticket starts the window again, and
# when the step's newest earlier attempt was busy-refused it submits a fresh attempt even
# with `max_retries` spent (`_last_attempt_was_busy`).
_DATA_PLANE_BUSY_RETRY_BASE_SECONDS = 30.0
_DATA_PLANE_BUSY_RETRY_CAP_SECONDS = 600.0
_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS = 6 * 3600.0


def _is_busy_refusal(exc: BackendFailure) -> bool:
    return exc.kind is FailureKind.DATA_PLANE_TRANSIENT and is_data_plane_busy(exc)


def _last_attempt_was_busy(
    prior_progress: list[step_progress.StepProgressRow], *, step_index: int, attempt: int
) -> bool:
    """Whether the newest attempt of this step before `attempt` that has a progress row
    ended in a busy refusal. The newest, not `attempt - 1`, because an attempt can be
    skipped as an orphaned directory with no row of its own."""
    rows = [r for r in prior_progress if r.step_index == step_index and r.attempt < attempt]
    if not rows:
        return False
    row = max(rows, key=lambda r: r.attempt)
    return row.failure_kind == FailureKind.DATA_PLANE_TRANSIENT.value and is_data_plane_busy(
        row.failure_reason or ""
    )


def _busy_retry_delay(n: int) -> float:
    delay = _infra_backoff_delay(
        n, base=_DATA_PLANE_BUSY_RETRY_BASE_SECONDS, cap=_DATA_PLANE_BUSY_RETRY_CAP_SECONDS
    )
    return delay * random.uniform(0.5, 1.0)


def _declares_final_attempt(entry: WorkflowStep | WorkflowAction) -> bool:
    return isinstance(entry, WorkflowStep) and FINAL_ATTEMPT_BINDING in entry.params


async def _run_entry_with_retry(
    ctx: RunContext,
    *,
    index: int,
    entry: WorkflowStep | WorkflowAction,
    persisted_floor: StepResourceFloor = _NO_STEP_FLOOR,
    bound: dict[str, Any],
) -> dict[str, Any]:
    """Dispatch one workflow entry, with auto-retry on transient
    `BackendFailure`. Returns the entry's output map on success; raises
    `BackendFailure` on permanent failure or once retry budget is
    exhausted.

    `ctx.resume` flows down to `_dispatch_step` → `_adopt_or_submit`: on a resumed
    run a write-ahead 'submitting' row with no persisted job id may be an
    orphan from a crashed prior process, so the adopt path does a find-by-name
    lookup before re-submitting. On a fresh run the row was just written by
    this process, so that lookup is skipped.

    Retry semantics:
      * On `BackendFailure(transient=True)` and retry_count < max_retries:
        increment retry_count, transition PROCESSING → QUEUED → PROCESSING
        atomically, retry the same step. Earlier successful entries are
        not re-run — `bound` carries their outputs forward.
      * On an `OOM_KILLED` retry specifically, grow the step's memory floor
        (×`_OOM_MEMORY_GROWTH`, clamped to `ctx.action_ceiling.mem_gb`) before the
        next attempt — a step the scheduler OOM-killed will OOM again at the
        same size. Symmetrically, on a `TIMEOUT_BEFORE_START` retry (SLURM
        marks a job TIMEOUT when it exceeds walltime) grow the step's walltime
        floor (×`_TIMEOUT_WALLTIME_GROWTH`, clamped to
        `ctx.action_ceiling.walltime`) — a step that hit the wall needs more time,
        not a re-run at the same limit. Other transient kinds retry at the same
        allocation. Both escalated floors are PERSISTED per step, on
        `qiita.work_ticket.escalated_resource_floor`, as they grow: a CP restart
        or a `/run` redrive seeds `persisted_floor` from that column and
        continues the ladder from the size the ticket had already reached,
        instead of restarting at the baseline and re-burning a failing attempt.
        Once a floor is already pinned at the ceiling, escalation can't grow it
        — a re-run would fail identically — so the OOM/TIMEOUT is reclassified
        as a permanent `RESOURCE_CEILING_EXHAUSTED` and fails the ticket
        immediately instead of consuming the remaining retry budget.
      * A busy data plane's refusal (`_is_busy_refusal`) is retried first
        without spending a retry or leaving PROCESSING, after a growing delay,
        for as long as `_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS` says; past that
        it takes the transient path above.
      * On permanent failure: re-raise so the outer handler in `run_workflow`
        writes the failure_* columns and transitions to FAILED.
      * On a transient failure with retry_count >= max_retries: raise a
        `RETRIES_EXHAUSTED` failure wrapping the last one, handled the same way.

    The state churn (PROCESSING → QUEUED → PROCESSING) is observable to
    monitoring queries: a ticket bouncing through QUEUED indicates a
    retry attempt.
    """
    # Per-attempt workspace isolates retry artifacts from each other so a
    # failed attempt's stale outputs don't leak into the verifier (gate 5:
    # "every file under $QIITA_OUTPUT_PATH must be in manifest") on the
    # retry, and prior-attempt artifacts stay on disk for postmortem. The
    # entry-name segment also isolates concurrent steps in the same
    # workflow from each other. `attempt` is local to this invocation
    # rather than the work-ticket-wide retry_count: that counter skips
    # numbers between entries that retry, which would produce confusing
    # gaps like attempt-0 → attempt-3 for an entry that itself only
    # retried once.
    attempt = 0
    # How many already-terminal attempts this invocation skipped past. Non-zero
    # only on a resume/redrive, and it means the fresh submit below was never
    # authorized by the retry budget — see the guard after the skip branches.
    skipped_terminal_attempts = 0
    # Escalating memory floor: starts at the HIGHER of the ticket's static
    # override and whatever a prior run's ladder already escalated this step to
    # (`persisted_floor`), and is raised on each OOM-killed retry (see the
    # except arm below). Threaded into every step dispatch in place of the
    # static `ctx.mem_gb_override`. Both inputs are raise-only floors, so the max is
    # the composition — and the persisted value already grew from a resolution
    # that included the static override, so it dominates in practice.
    effective_mem_override = max(
        (v for v in (ctx.mem_gb_override, persisted_floor.mem_gb) if v is not None),
        default=None,
    )
    # Escalating walltime floor: starts at the persisted floor (there is no
    # static walltime override — see `_escalated_walltime_after_timeout`), or
    # unset on a step that has never timed out, in which case dispatch uses the
    # YAML baseline. Raised on each TIMEOUT retry, clamped to the action
    # ceiling. Threaded into every step dispatch alongside the memory floor.
    effective_walltime_override: timedelta | None = persisted_floor.walltime
    # Optional plan() sizing hint, fetched ONCE (native steps only) before the
    # loop — it depends only on inputs, not the attempt, and only ever
    # down-sizes below the baseline. Advisory: None (container step, or any
    # failure) means "use the YAML baseline". Escalation still grows from the
    # baseline, so a retry overrides the hint (see _resolve_baseline_for_step).
    plan_hint: StepPlanResponse | None = None
    # Busy refusals of this entry so far, and when the first one came (monotonic clock);
    # see `_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS`.
    busy_refusals = 0
    busy_since: float | None = None
    if isinstance(entry, WorkflowStep):
        plan_bound = (
            {**bound, FINAL_ATTEMPT_BINDING: False} if _declares_final_attempt(entry) else bound
        )
        plan_hint = await _fetch_plan_hint(
            ctx.backend_client,
            entry,
            plan_bound,
            ctx.scope_target,
            work_ticket_idx=ctx.work_ticket_idx,
        )
    while True:
        attempt_workspace = step_attempt_dir(ctx.workspace, entry.name, attempt)
        # Only a LIVE attempt is adoptable. `attempt` restarts at 0 on every
        # invocation, so a restart-recovery resume of a step that failed at
        # attempt N and escalated to N+1 lands back on N first — and
        # `_attempt_is_unowned` (a row-EXISTS check) reports that dead row as
        # owned. Advancing past it is what keeps `_adopt_or_submit` from
        # re-attaching to a job that already ended. Checked before the
        # orphan-dir branch and independently of whether the dir exists: a row
        # is terminal whether or not its workspace survived.
        if _attempt_is_terminal(ctx.prior_progress, step_index=index, attempt=attempt):
            _log.info(
                "work_ticket %d entry %r attempt %d: prior attempt already terminal; "
                "advancing to the next attempt",
                ctx.work_ticket_idx,
                entry.name,
                attempt,
            )
            attempt += 1
            skipped_terminal_attempts += 1
            continue
        # Skip past a stale attempt dir to a fresh one. This fires only when an
        # attempt dir already exists on disk but NO start-of-run progress row
        # owns this (step_index, attempt) — i.e. a re-run after the row was
        # deliberately dropped (a /run redrive, or update-lane invalidating a
        # completed prep row). The orphaned dir holds the prior run's known-bad
        # output (read-only 0o440 files under 0550 dirs), which we can neither
        # reuse (it would trip the verifier or block the overwrite) nor delete —
        # a container step's output is owned by the SLURM job user, so the
        # control-plane process here can't unlink or chmod it. So advance to the
        # next attempt dir, which this process creates fresh. A row PRESENT and
        # LIVE means resume-adoption owns the dir: `_adopt_or_submit` must
        # re-attach to its job and reuse the workspace, so we leave it and
        # proceed. (A present-but-terminal row was already skipped above.)
        if attempt_workspace.exists() and _attempt_is_unowned(
            ctx.prior_progress, step_index=index, attempt=attempt
        ):
            _log.info(
                "work_ticket %d entry %r attempt %d: orphaned attempt dir from a "
                "dropped progress row; advancing to a fresh attempt dir",
                ctx.work_ticket_idx,
                entry.name,
                attempt,
            )
            attempt += 1
            continue
        # Skipping dead attempts lands us on a FRESH submit, which the retry
        # budget has not authorized: `max_retries` is enforced in the
        # `except BackendFailure` arm below, and we never went through it. The
        # gap is reachable when a prior process recorded the attempt `failed`
        # and died before transitioning the ticket — reconcile then re-drives a
        # still-PROCESSING ticket and would buy a free submit on every restart. With an owned row
        # for this attempt, escalating to it has already been charged to the budget.
        # A busy-refused last attempt is the exception: it never spent a retry
        # (see `_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS`).
        if (
            skipped_terminal_attempts
            and _attempt_is_unowned(ctx.prior_progress, step_index=index, attempt=attempt)
            and not _last_attempt_was_busy(ctx.prior_progress, step_index=index, attempt=attempt)
        ):
            current_retry = await _retry_count(ctx.pool, ctx.work_ticket_idx)
            if _retries_spent(ctx, current_retry):
                _log.warning(
                    "work_ticket %d entry %r: %d prior attempt(s) already terminal and "
                    "retry budget spent (%d/%d); not submitting a fresh attempt",
                    ctx.work_ticket_idx,
                    entry.name,
                    skipped_terminal_attempts,
                    current_retry,
                    ctx.max_retries,
                )
                raise _terminal_attempts_exhausted_failure(
                    entry, retry_count=current_retry, max_retries=ctx.max_retries
                )
        attempt_workspace.mkdir(parents=True, exist_ok=True)
        attempt_bound = bound
        if _declares_final_attempt(entry):
            spent = _retries_spent(ctx, await _retry_count(ctx.pool, ctx.work_ticket_idx))
            attempt_bound = {**bound, FINAL_ATTEMPT_BINDING: spent}
        try:
            if isinstance(entry, WorkflowStep):
                outputs = await _dispatch_step(
                    ctx,
                    entry,
                    attempt_bound,
                    attempt_workspace,
                    step_index=index,
                    attempt=attempt,
                    mem_gb_override=effective_mem_override,
                    walltime_override=effective_walltime_override,
                    plan_hint=plan_hint,
                )
            elif isinstance(entry, WorkflowAction):
                outputs = await _dispatch_action(
                    ctx, entry, bound, attempt_workspace, step_index=index, attempt=attempt
                )
            else:
                # WorkflowEntry is a closed union; the discriminator on
                # ActionDefinition guarantees one of the two arms above.
                raise TypeError(f"unexpected entry type at index {index}: {type(entry)!r}")
        except BackendFailure as exc:
            if not exc.transient:
                raise
            if _is_busy_refusal(exc):
                now = time.monotonic()
                if busy_since is None:
                    busy_since = now
                if now - busy_since < _DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS:
                    delay = _busy_retry_delay(busy_refusals)
                    busy_refusals += 1
                    _log.warning(
                        "work_ticket %d entry %r refused by a busy data plane (%d so far); "
                        "retrying in %.0f s without spending a retry",
                        ctx.work_ticket_idx,
                        entry.name,
                        busy_refusals,
                        delay,
                    )
                    await _wait_in_place(
                        ctx.pool,
                        ctx.work_ticket_idx,
                        reason=f"{entry.name}: data plane busy, refusal {busy_refusals}",
                        delay=delay,
                    )
                    attempt += 1
                    continue
                _log.warning(
                    "work_ticket %d entry %r still refused by a busy data plane %.0f s after "
                    "its first refusal; handling it as an ordinary transient failure",
                    ctx.work_ticket_idx,
                    entry.name,
                    now - busy_since,
                )
            current_retry = await _retry_count(ctx.pool, ctx.work_ticket_idx)
            if _retries_spent(ctx, current_retry):
                _log.warning(
                    "work_ticket %d step %r exhausted retries (%d/%d); failing",
                    ctx.work_ticket_idx,
                    entry.name,
                    current_retry,
                    ctx.max_retries,
                )
                raise _retries_exhausted_failure(
                    exc, retry_count=current_retry, max_retries=ctx.max_retries
                ) from exc
            # An OOM-killed step would OOM again at the same size, so grow its
            # memory floor (clamped to the action ceiling) before re-queuing.
            # Steps only — `action:` entries carry no baseline_resources and
            # never OOM-kill. Other transient kinds retry at the same size.
            if exc.kind is FailureKind.OOM_KILLED and isinstance(entry, WorkflowStep):
                grown = _escalated_mem_floor_after_oom(
                    entry=entry,
                    bound=bound,
                    action_ceiling=ctx.action_ceiling,
                    current_override=effective_mem_override,
                )
                if grown == effective_mem_override:
                    # The just-failed attempt already ran at the memory ceiling
                    # (escalation returns the floor unchanged once it is pinned
                    # there), so there is no larger size left to try — a re-run
                    # would OOM identically. Fail-fast with a permanent kind
                    # (see `_ceiling_exhausted_failure`) rather than burn the
                    # remaining retry budget on a guaranteed repeat.
                    _log.warning(
                        "work_ticket %d step %r OOM-killed at the action memory "
                        "ceiling (%d GB); escalation exhausted, failing instead "
                        "of retrying at the same size",
                        ctx.work_ticket_idx,
                        entry.name,
                        ctx.action_ceiling.mem_gb,
                    )
                    raise _ceiling_exhausted_failure(
                        exc,
                        event="OOM-killed",
                        axis="memory",
                        ceiling=f"{ctx.action_ceiling.mem_gb} GB",
                    ) from exc
                effective_mem_override = grown
                # Persist BEFORE the requeue below, so the ladder's position is
                # durable the moment it is learned: a crash between here and the
                # next dispatch resumes at `grown`, never back at the baseline.
                # `entry` is a WorkflowStep on this arm, so its name is unique
                # within the action — the key this floor is stored under.
                await _persist_escalated_floor(
                    ctx.pool, ctx.work_ticket_idx, step_name=entry.name, mem_gb=grown
                )
            # A timed-out step needs more wall to finish, not a re-run at the same
            # limit; grow its walltime floor (clamped to the action ceiling) before
            # re-queuing. Steps only — `action:` entries carry no baseline_resources.
            if exc.kind is FailureKind.TIMEOUT_BEFORE_START and isinstance(entry, WorkflowStep):
                grown_walltime = _escalated_walltime_after_timeout(
                    entry=entry,
                    bound=bound,
                    action_ceiling=ctx.action_ceiling,
                    current_override=effective_walltime_override,
                )
                if grown_walltime == effective_walltime_override:
                    # Already pinned at the walltime ceiling — a re-run would time
                    # out identically. Same fail-fast reclassification as the OOM
                    # arm above (see its comment for the rationale).
                    _log.warning(
                        "work_ticket %d step %r timed out at the action walltime "
                        "ceiling (%s); escalation exhausted, failing instead of "
                        "retrying at the same limit",
                        ctx.work_ticket_idx,
                        entry.name,
                        ctx.action_ceiling.walltime,
                    )
                    raise _ceiling_exhausted_failure(
                        exc,
                        event="timed out",
                        axis="walltime",
                        ceiling=str(ctx.action_ceiling.walltime),
                    ) from exc
                effective_walltime_override = grown_walltime
                # Same durability as the memory arm above. Merged into this
                # step's existing object, so it never clobbers a memory floor
                # the same step learned from an earlier OOM.
                await _persist_escalated_floor(
                    ctx.pool, ctx.work_ticket_idx, step_name=entry.name, walltime=grown_walltime
                )
            _log.warning(
                "work_ticket %d step %r transient failure (%s); retrying %d/%d "
                "(mem_gb floor=%s, walltime floor=%s)",
                ctx.work_ticket_idx,
                entry.name,
                exc.kind.value,
                current_retry + 1,
                ctx.max_retries,
                effective_mem_override,
                effective_walltime_override,
            )
            attempt += 1
            await _bump_retry_and_requeue(ctx.pool, ctx.work_ticket_idx)
            await _atomic_transition(
                ctx.pool,
                ctx.work_ticket_idx,
                expected=WorkTicketState.QUEUED,
                new=WorkTicketState.PROCESSING,
            )
        else:
            if busy_refusals:
                await _clear_transient_retry(ctx.pool, ctx.work_ticket_idx)
            return outputs

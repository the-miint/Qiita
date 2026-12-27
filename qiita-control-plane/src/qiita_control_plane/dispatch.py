"""Work-ticket dispatch — fires `runner.run_workflow` as a background task.

The CP itself is the dispatcher (option C in the design discussion):
the route that creates a ticket also fires an `asyncio.create_task`,
and the workflow runs in-process. No polling worker, no separate dispatch
service. Long-running steps don't block the originating HTTP request.

Failure modes:

- If the CP restarts mid-dispatch, the ticket sits in PROCESSING with no
  live owner. `reconcile_inflight_tickets` (called from lifespan startup)
  re-drives every non-terminal ticket through `run_workflow(resume_from=...)`,
  which re-attaches to a still-running SLURM job (or finalizes one that
  succeeded while the CP was down) rather than failing live work. Deploys
  stop/start the CP without draining queues, so a restart with in-flight
  tickets is routine, not a crash — failing them all would nuke running
  work on every deploy.

- If the runner raises, `run_workflow` itself transitions the ticket to
  FAILED. The done-callback installed here only handles task-level errors
  (asyncio cancellation, lost-pool, etc.) and logs them.

Every run starts by claiming its ticket (`runner._claim_for_dispatch`), so
exactly one of two racing dispatches runs it.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable
from datetime import datetime
from typing import TYPE_CHECKING

from qiita_common.compute_backend_client import ComputeBackendClient
from qiita_common.models import (
    DEFAULT_DISPATCH_MAX_INFLIGHT,
    DISPATCH_MAX_INFLIGHT_CHOICES,
    NON_TERMINAL_WORK_TICKET_STATES,
)
from qiita_common.step_log import no_step_scope

from .db import PRODUCTION_POOL_FLOOR
from .dispatch_semaphore import DispatchSemaphore
from .ena_import.batch import _STUDY_CONCURRENCY
from .fanout_dispatch import cohort_for_work_ticket, held_cohorts, top_up_dispatch
from .follow_on import submit_follow_on
from .health import wait_for_data_plane
from .pages.reference_name import REFERENCE_LOOKUP_CONCURRENCY
from .runner import (
    _clear_transient_retry,
    _infra_backoff_delay,
    _note_transient_retry,
    run_workflow,
)

if TYPE_CHECKING:
    import asyncpg
    from fastapi import FastAPI

_log = logging.getLogger(__name__)

# Process-wide bound on concurrently-running dispatch tasks, shared by every
# dispatch path (route submit, ENA batch submit, startup reconcile, fan-out pump) and
# across every fan-out cohort at once: `app.state.dispatch_semaphore`, whose limit is
# DISPATCH_MAX_INFLIGHT at boot and can be retuned at runtime through
# `PATCH /work-ticket/dispatch-cap`. Each running task acquires pool connections per
# call only (runner._base), but each is a concurrent acquirer, so the cap is what must
# stay well below the request pool's max_size. (The exception that can outlast a
# call's usual budget: the runner's `_stage_ena_run_roster`, parked on the
# registration lock, holds its connection for the whole bounded wait,
# `POOL_LOCK_WAIT_TIMEOUT_S`, rather than cycling it.) `production_pool_max_size`
# sizes the pool from the largest cap this process accepts
# (`dispatch_max_inflight_ceiling`), so that holds for every value in
# `DISPATCH_MAX_INFLIGHT_CHOICES` and for every override up to that ceiling. The
# smallest allowed cap equals fanout's DEFAULT_FANOUT_MAX_INFLIGHT, so a single cohort
# at its default cap stays reachable, and FANOUT_MAX_INFLIGHT tuned above the dispatch
# cap buys a cohort nothing — its children queue for these same shared slots. What a
# slot covers, and the workflow cap that follows from it, is documented on
# `schedule_dispatch`.


# The connections the request pool's other process-wide bounds can hold at once
# (`dispatch_cap_fits_pool` names them).
_OTHER_POOL_BOUNDS = _STUDY_CONCURRENCY + REFERENCE_LOOKUP_CONCURRENCY


def dispatch_cap_fits_pool(max_inflight: int, pool_max_size: int) -> bool:
    """Whether a dispatch cap of `max_inflight` stays well below a request pool of
    `pool_max_size`: at most half of it, and with room left for the other two
    process-wide bounds that draw on the same pool with no joint accounting anywhere
    else, the ENA study gate (`ena_import._STUDY_CONCURRENCY`) and the pages'
    reference lookups (`pages.reference_name.REFERENCE_LOOKUP_CONCURRENCY`)."""
    return max_inflight * 2 <= pool_max_size and max_inflight + _OTHER_POOL_BOUNDS <= pool_max_size


def production_pool_max_size(max_cap: int) -> int:
    """The request pool's max_size for `max_cap`, the largest dispatch cap the pool must
    carry: the smallest size at or above `PRODUCTION_POOL_FLOOR` that
    `dispatch_cap_fits_pool` accepts. Which values may reach it, and why the set is
    closed, is on `DISPATCH_MAX_INFLIGHT_CHOICES`."""
    return max(
        PRODUCTION_POOL_FLOOR,
        max_cap * 2,
        max_cap + _OTHER_POOL_BOUNDS,
    )


def dispatch_max_inflight_ceiling(dispatch_max_inflight: int, configured: int | None) -> int:
    """The largest runtime override this process accepts, which also sizes its request
    pool (`production_pool_max_size`). `configured` is DISPATCH_MAX_INFLIGHT_CEILING
    (config validates it against `dispatch_max_inflight`); when it is None, the most a
    pool sized from DISPATCH_MAX_INFLIGHT alone carries. The pool's size is fixed at
    boot, so a higher override takes a larger ceiling and a restart."""
    if configured is not None:
        return configured
    pool_max_size = production_pool_max_size(dispatch_max_inflight)
    return max(c for c in DISPATCH_MAX_INFLIGHT_CHOICES if dispatch_cap_fits_pool(c, pool_max_size))


_RESUME_RETRY_BASE_SECONDS = 1.0


def build_dispatch_semaphore(
    dispatch_max_inflight: int = DEFAULT_DISPATCH_MAX_INFLIGHT,
    ceiling: int | None = None,
) -> DispatchSemaphore:
    """The process-wide cap `schedule_dispatch` binds every dispatch task to, at the
    boot-time DISPATCH_MAX_INFLIGHT, accepting overrides up to
    `dispatch_max_inflight_ceiling(dispatch_max_inflight, ceiling)`."""
    return DispatchSemaphore(
        dispatch_max_inflight,
        ceiling=dispatch_max_inflight_ceiling(dispatch_max_inflight, ceiling),
    )


def dispatch_semaphore(app: FastAPI) -> DispatchSemaphore:
    """Resolve dispatch's cap on `app.state`, or fail naming the wiring gap.

    Read once at boot by the lifespan (so an assignment that was removed or
    reordered fails before reconcile dispatches anything, instead of a route
    failing post-commit or the fan-out pump stranding a released ticket), and
    again by `schedule_dispatch` (test fixtures build `app.state` by hand and
    never run the lifespan)."""
    semaphore = getattr(app.state, "dispatch_semaphore", None)
    if semaphore is None:
        raise RuntimeError(
            "app.state.dispatch_semaphore is not wired; the lifespan sets it via"
            " build_dispatch_semaphore(), so a fixture that builds app.state by"
            " hand must set it too"
        )
    return semaphore


async def _run_and_log(
    app: FastAPI, work_ticket_idx: int, *, resume_from: datetime | None = None
) -> None:
    """Inner task body: call `run_workflow` and log task-level errors.

    Workflow-level failures (a step raising) are already handled by
    `run_workflow` itself — it transitions the ticket to FAILED and
    re-raises. We catch the re-raise here only so the outer asyncio
    machinery doesn't see an "unhandled exception in task" warning;
    the ticket state is already correct.

    `resume_from` is forwarded to `run_workflow` — set by startup reconcile to
    re-attach an in-flight ticket instead of requiring it be PENDING.

    A dispatch that lost the ticket's claim still pumps the ticket's cohort, but
    leaves the follow-on to the dispatch that owns the ticket."""
    workspace_root = app.state.settings.path_scratch_ticket
    upload_staging_root = app.state.settings.path_scratch_staging
    if workspace_root is None or upload_staging_root is None:
        # Defensive — Settings.from_env() requires PATH_SCRATCH, so the only
        # way to reach this is a Settings(...) construction that omits these
        # (tests, programmatic boot). Raise so the symptom isn't a silent
        # /tmp/None or AttributeError downstream.
        raise RuntimeError(
            "schedule_dispatch reached _run_and_log but"
            f" path_scratch_ticket={workspace_root!r},"
            f" path_scratch_staging={upload_staging_root!r};"
            " set PATH_SCRATCH or construct Settings with both"
        )
    owned = True
    try:
        owned = await run_workflow(
            work_ticket_idx,
            app.state.pool,
            app.state.compute_backend_client,
            signing_key=app.state.settings.flight_signing_key,
            data_plane_url=app.state.settings.data_plane_url,
            work_ticket_workspace_root=workspace_root,
            upload_staging_root=upload_staging_root,
            default_adapter_reference_idx=app.state.settings.default_adapter_reference_idx,
            resume_from=resume_from,
            # A `plan-shards` action fans out one build ticket per shard; it
            # dispatches each freshly-released ticket through this callback (a
            # child `schedule_dispatch` — the same fire-and-forget path a route
            # uses). A crash between INSERT and dispatch leaves the tickets held
            # for the next startup reconcile.
            dispatch_cb=lambda child_idx: schedule_dispatch(app, child_idx),
            max_inflight=app.state.settings.fanout_max_inflight,
        )
    except Exception:
        # run_workflow transitions the ticket to FAILED for any failure inside
        # the workflow before re-raising; a pre-dispatch guard failure (an
        # unknown ticket) re-raises without a state change. Log and swallow
        # either way so the asyncio task completes cleanly.
        _log.exception("dispatch_ticket %d failed", work_ticket_idx)
    finally:
        # Completion hooks. If the ticket is a fan-out child, top up its cohort so
        # the next held ticket(s) release into any free slot. On a child FAILURE
        # the pump fail-stops the cohort (see fanout_dispatch). No-op for a
        # non-fan-out ticket.
        #
        # The pump runs after a lost claim too. A released child cancelled before
        # its dispatch claimed it is terminal with no owner to pump for it, and if
        # it was its cohort's last in flight, nothing else would release the held
        # siblings. When another dispatch owns the ticket, the pump counts that
        # ticket against the cap, so it does not release a second ticket into
        # that slot (see `top_up_dispatch`).
        await _pump_ticket_cohort(app, work_ticket_idx)
        if owned:
            await _submit_follow_on(app, work_ticket_idx)


async def _submit_follow_on(app: FastAPI, work_ticket_idx: int) -> None:
    """Submit the follow-on of a ticket that just COMPLETED (no-op otherwise).

    `follow_on` records refusals on the parent row itself; anything else reaches
    here having recorded nothing, and a later reconcile retries it — so log
    it and keep the dispatch task clean."""
    try:
        await submit_follow_on(app, work_ticket_idx)
    except Exception:
        _log.exception(
            "follow-on after work_ticket %d was not submitted; a later reconcile re-drives it",
            work_ticket_idx,
        )


async def _pump_ticket_cohort(app: FastAPI, work_ticket_idx: int) -> None:
    """Top up the fan-out cohort of a ticket whose dispatch just ended.

    Called from `_run_and_log`'s finally after every dispatch, a lost claim included. Resolves the
    ticket's cohort (shard / read-mask block / align block) from its columns and
    releases the next held ticket(s) up to the cap; a no-op if the ticket is not
    a fan-out child.

    Retried once, then swallowed. Swallowed because a pump failure must not turn a
    clean dispatch into a task-level error; retried because "the next child's
    completion will re-attempt it" does not hold at the tail of a fan-out — if the
    failing child was the last one in flight, every remaining ticket is held and no
    terminal transition is left to re-trigger the pump. The cohort would then stay
    stranded until a CP restart. When both attempts fail the ERROR names the cohort,
    which is what an operator hands to the fan-out pump route to recover.
    """
    cohort = None
    for attempt in (1, 2):
        try:
            if cohort is None:
                cohort = await cohort_for_work_ticket(app.state.pool, work_ticket_idx)
            if cohort is None:
                return
            await top_up_dispatch(
                app.state.pool,
                cohort,
                max_inflight=app.state.settings.fanout_max_inflight,
                dispatch_cb=lambda idx: schedule_dispatch(app, idx),
            )
            return
        except Exception:
            if attempt == 1:
                _log.warning("fan-out pump after work_ticket %d failed; retrying", work_ticket_idx)
                continue
            _log.exception(
                "fan-out pump for cohort %s (after work_ticket %d) failed twice; it may hold"
                " undispatched tickets — re-pump it",
                cohort.label if cohort is not None else "<unresolved>",
                work_ticket_idx,
            )


# Shown on a ticket whose dispatch waits on the data plane gate.
DATA_PLANE_GATE_REASON = "waiting for the data plane to report SERVING after a control-plane start"


def data_plane_gate(app: FastAPI) -> asyncio.Event:
    """Resolve the data plane gate on `app.state`, or fail naming the wiring gap.

    The gate holds every dispatch, fresh or resumed, until the data plane has
    reported SERVING once since this process started. A run's first data plane call
    is at submission, and a data plane that is not up yet fails it there with no
    retry. The control plane can start first on any deploy, and startup re-drives
    and API submissions all dispatch through `schedule_dispatch`, so the wait is
    here rather than on each path. `open_data_plane_gate` opens it once; it never
    closes, so a data plane lost later still fails a submission at its first call."""
    gate = getattr(app.state, "data_plane_gate", None)
    if gate is None:
        raise RuntimeError(
            "app.state.data_plane_gate is not wired; the lifespan sets it and starts"
            " open_data_plane_gate, so a fixture that builds app.state by hand must set"
            " it too"
        )
    return gate


async def open_data_plane_gate(app: FastAPI) -> None:
    """Wait for the data plane to report SERVING, then open the gate for the life of
    the process. Run by the lifespan as `app.state.data_plane_gate_task`."""
    gate = data_plane_gate(app)
    await wait_for_data_plane(app.state.settings.data_plane_url)
    gate.set()


async def _wait_for_data_plane_gate(app: FastAPI, work_ticket_idx: int) -> None:
    """Hold a dispatch until the gate opens, with the ticket's `transient_reason`
    saying why. The reason is cleared however the wait ends, shutdown included.

    Both writes only report the wait, so a DB error on either is logged and the
    dispatch goes on. Raised here, it would end the task with the ticket still
    `pending` and nothing left to run it. A reason that a failed clear leaves behind
    is cleared by the claim (`runner._claim_for_dispatch`)."""
    gate = data_plane_gate(app)
    if gate.is_set():
        return
    _log.info("work_ticket %d waits for the data plane before dispatch", work_ticket_idx)
    try:
        await _gate_reason_write(
            _note_transient_retry(app.state.pool, work_ticket_idx, DATA_PLANE_GATE_REASON),
            work_ticket_idx,
            "record",
        )
        await gate.wait()
    finally:
        await _gate_reason_write(
            _clear_transient_retry(app.state.pool, work_ticket_idx), work_ticket_idx, "clear"
        )


async def _gate_reason_write(write: Awaitable[None], work_ticket_idx: int, verb: str) -> None:
    """Await one of the gate's `transient_reason` writes, logging a failure instead
    of raising it (see `_wait_for_data_plane_gate`)."""
    try:
        await write
    except Exception:
        _log.exception(
            "work_ticket %d: could not %s its data plane wait reason; the dispatch goes on",
            work_ticket_idx,
            verb,
        )


def schedule_dispatch(
    app: FastAPI, work_ticket_idx: int, *, resume_from: datetime | None = None
) -> asyncio.Task:
    """Fire-and-forget dispatch of one work ticket.

    Caller is the route handler (fresh dispatch) or startup reconcile
    (`resume_from`, the ticket's `updated_at` as recovery read it); the task runs
    in the background and the caller returns immediately (typically with HTTP 202
    Accepted). The task is registered in `app.state.running_dispatches` so the GC
    can't drop it mid-run, and removed by a done-callback when complete.

    The task body runs under `app.state.dispatch_semaphore`, the process-wide
    cap on concurrently-running dispatches (what it is sized against is in the
    comment above `dispatch_cap_fits_pool`). A task holds its slot for
    its whole workflow, an hours-long download poll included, so the cap is
    also a process-wide cap on in-flight workflows: tasks past it queue FIFO
    and start as slots free, logging the wait when they do. Startup reconcile
    and `POST /work-ticket/{idx}/run` dispatch through this same path, so they
    queue here too. The semaphore and the data plane gate are read before the task
    exists, so a boot that never wired them raises here instead of orphaning a task.
    The task waits on `data_plane_gate` before it takes a slot.

    Pre-conditions enforced by the caller, not here:
      * `app.state.compute_backend_client` must be non-None. The route
        should 503 before reaching this if the orchestrator URL is unset.
    """
    if app.state.compute_backend_client is None:
        # Defensive — the route layer should have already 503'd. Raising
        # here surfaces the wiring bug rather than silently dropping work.
        raise RuntimeError(
            "schedule_dispatch called but compute_backend_client is not configured;"
            " set COMPUTE_ORCHESTRATOR_URL or block this route at the dependency layer"
        )

    semaphore = dispatch_semaphore(app)
    data_plane_gate(app)

    async def _bounded_run() -> None:
        # A dispatched ticket is its own unit of work even when a step scheduled it
        # (plan-shards fans out children through `dispatch_cb` → here), so it runs
        # outside the scheduling step's scope — see `no_step_scope` for why
        # create_task would otherwise leak that scope into the child.
        with no_step_scope():
            await _bounded_run_inner()

    async def _bounded_run_inner() -> None:
        await _wait_for_data_plane_gate(app, work_ticket_idx)
        # Observable queueing: without this a ticket waiting for a slot is
        # indistinguishable from one whose dispatch died (no runner has started
        # it, so no transient_reason, no dispatch_held), and the in-flight gate
        # blocks resubmission while it waits.
        queued = semaphore.locked()
        if queued:
            _log.info(
                "work_ticket %d queued behind the dispatch cap (%d running, cap %d,"
                " %d already waiting); it starts when a slot frees",
                work_ticket_idx,
                semaphore.running,
                semaphore.limit,
                semaphore.waiting,
            )
        queued_at = time.monotonic()
        async with semaphore:
            if queued:
                _log.info(
                    "work_ticket %d dispatched after waiting %.1fs for a slot",
                    work_ticket_idx,
                    time.monotonic() - queued_at,
                )
            await _run_and_log(app, work_ticket_idx, resume_from=resume_from)

    task = asyncio.create_task(
        _bounded_run(),
        name=f"dispatch_ticket_{work_ticket_idx}",
    )
    app.state.running_dispatches.add(task)
    task.add_done_callback(app.state.running_dispatches.discard)
    return task


async def _inflight_ticket_versions(pool: asyncpg.Pool) -> dict[int, datetime]:
    """Every non-terminal (PENDING / QUEUED / PROCESSING) ticket id that is NOT
    fan-out-held, ascending, mapped to its `updated_at`. These are the tickets a
    startup reconcile re-drives — at startup nothing else holds them. Held
    fan-out children (`dispatch_held`) are deliberately excluded: the pump owns
    their release (see `reconcile_inflight_tickets`), so re-dispatching them here
    would blow the throttle open on every restart."""
    rows = await pool.fetch(
        "SELECT work_ticket_idx, updated_at FROM qiita.work_ticket"
        " WHERE state = ANY($1::qiita.work_ticket_state[])"
        "   AND NOT dispatch_held"
        " ORDER BY work_ticket_idx",
        list(NON_TERMINAL_WORK_TICKET_STATES),
    )
    return {r["work_ticket_idx"]: r["updated_at"] for r in rows}


async def reconcile_inflight_tickets(app: FastAPI) -> int:
    """Re-attach every in-flight ticket at startup instead of failing it.

    Call from the lifespan startup hook *before* opening listeners. Any ticket
    in PENDING / QUEUED / PROCESSING is by definition orphaned — we just
    started; nothing else holds it. Each is re-dispatched through
    `run_workflow(resume_from=...)`, which fast-forwards already-completed entries
    (rebuilding their outputs from the shared workspace) and resumes the first
    incomplete one — re-attaching to a live SLURM job by its persisted id,
    finalizing one that succeeded while the CP was down, or deciding a purged
    job from its on-disk manifest, or from its stderr when there is none. A CO
    outage during reconcile leaves the ticket PROCESSING and keeps retrying (the
    runner's poll loop never fails on an unreachable orchestrator), so a deploy
    that stops both services is safe.

    Resume policy (vs. the old fail-all sweep): deploys stop/start the CP
    undrained, so a restart with in-flight tickets is routine, not a crash —
    failing them all would nuke running work on every deploy.

    Single-CP-process contract: assumes no other CP process is concurrently
    dispatching against the same database. With multiple CP processes, one's
    startup reconcile would re-drive tickets another is actively running. CP HA
    needs fencing (owner column or advisory lock) before that assumption can be
    lifted; see docs/architecture/processing.md "Work Ticket Lifecycle".

    The resume runs in `app.state.reconcile_resume_task`, which first waits for the
    data plane gate (`data_plane_gate`) to open. Each resume dispatch carries the
    `updated_at` read here for its claim (`runner._claim_for_dispatch`). The gate is
    open before any resume is scheduled, so the dispatch's gate wait writes nothing
    that would fail that claim.

    A failure after the wait is logged and retried with a capped backoff until it
    succeeds or the task is cancelled.

    Returns the number of in-flight tickets found, or 0 when there is nothing to
    resume or no compute backend is configured.
    """
    snapshot = await _inflight_ticket_versions(app.state.pool)
    idxs = list(snapshot)
    # Cohorts with held (undispatched) fan-out children. Re-pumped below so the
    # throttled backlog resumes after a restart, even when every non-held ticket
    # already drained (so `idxs` is empty but held tickets remain).
    cohorts = await held_cohorts(app.state.pool)
    if not idxs and not cohorts:
        return 0
    if app.state.compute_backend_client is None:
        # No orchestrator configured → nothing can run a compute step, so we
        # can't resume or pump. Leave everything in place (a CP without
        # COMPUTE_ORCHESTRATOR_URL shouldn't have in-flight compute tickets)
        # and surface it loudly rather than silently dropping work.
        _log.warning(
            "%d in-flight work_ticket(s) + %d held fan-out cohort(s) at startup"
            " but no compute_backend_client configured; cannot resume — set"
            " COMPUTE_ORCHESTRATOR_URL",
            len(idxs),
            len(cohorts),
        )
        return 0

    scheduled: set[int] = set()

    async def _resume_attempt() -> None:
        await data_plane_gate(app).wait()
        todo = [i for i in idxs if i not in scheduled]
        if todo:
            _log.warning("resuming %d in-flight work_ticket(s) at startup: %s", len(todo), todo)
            for idx in todo:
                schedule_dispatch(app, idx, resume_from=snapshot[idx])
                scheduled.add(idx)
        if cohorts:
            # Fail-stop + slot counting apply inside the pump, so this re-pump never
            # over-releases past the cap; it just refills freed slots.
            _log.warning("re-pumping %d held fan-out cohort(s) at startup", len(cohorts))
            for cohort in cohorts:
                try:
                    await top_up_dispatch(
                        app.state.pool,
                        cohort,
                        max_inflight=app.state.settings.fanout_max_inflight,
                        dispatch_cb=lambda idx: schedule_dispatch(app, idx),
                    )
                except Exception:
                    _log.exception("startup fan-out pump for cohort %s failed", cohort.label)

    async def _resume_until_done() -> None:
        attempt = 0
        while True:
            try:
                await _resume_attempt()
                return
            except Exception:
                _log.exception("startup resume of in-flight work_ticket(s) failed; retrying")
                await asyncio.sleep(_infra_backoff_delay(attempt, base=_RESUME_RETRY_BASE_SECONDS))
                attempt += 1

    app.state.reconcile_resume_task = asyncio.create_task(
        _resume_until_done(), name="reconcile_inflight_tickets"
    )
    return len(idxs)


async def drain_running_dispatches(
    running: set[asyncio.Task],
    *,
    timeout_seconds: float,
    label: str = "dispatch",
    reconcile_note: str = "reconcile_inflight_tickets",
) -> None:
    """Wait for in-flight background tasks at shutdown.

    Bounded by `timeout_seconds` so a stuck task can't block service restart.
    Anything still running after the deadline is cancelled; the cancellation
    leaves the work non-terminal (a CancelledError is not caught by an
    `except Exception`), and the next CP startup re-attaches it via
    `reconcile_note`.

    Parameterized on `label` / `reconcile_note` so it drains both dispatch.py's
    task set and ena_import.batch's own tracked set (kept separate because the
    batch driver runs register_ena_study + submit_work_ticket_core directly, not
    a work_ticket / ComputeBackendClient run).

    Snapshots `running` at call time. uvicorn closes the listener and finishes
    outstanding requests before the lifespan-exit block where this runs, so no
    request registers a task after the snapshot. An ENA batch still draining can:
    that dispatch is not waited for, and the next startup's reconcile re-drives
    its ticket like any other undrained one."""
    if not running:
        return
    pending = list(running)
    _log.info(
        "draining %d in-flight %s task(s) (timeout=%.0fs)",
        len(pending),
        label,
        timeout_seconds,
    )
    _, still_pending = await asyncio.wait(pending, timeout=timeout_seconds)
    for task in still_pending:
        task.cancel()
    if still_pending:
        _log.warning(
            "cancelled %d %s task(s) that did not drain in time; "
            "their work will be re-attached by %s on next startup",
            len(still_pending),
            label,
            reconcile_note,
        )


def build_compute_backend_client(
    *, base_url: str | None, token_path
) -> ComputeBackendClient | None:
    """Lifespan helper. Returns None when no orchestrator URL is set, so
    the rest of the app can branch on a single nullable flag."""
    if base_url is None:
        return None
    return ComputeBackendClient(base_url=base_url, api_token_path=token_path)

"""Bounded retry + failure classification for the CP sequence-range callback.

Every native job that mints a per-prep_sample sequence range calls back to the
control plane's `/sequence-range` routes over HTTP. A *transient* blip on ONE of a
pool's many per-sample callbacks (an HTTP 5xx from a proxy / a CP restart, or a pure
transport error like a connection reset / read timeout) must not discard the whole
multi-hour ingest: the mint is idempotent on retry (a minted-but-unwritten range is
read back and reused), so re-driving the call is safe.

This module is the single home for that retry + classification, shared by every
such job so they can't diverge:

  - `cp_call_with_retry` retries a transient call a few times in-job, so a blip
    self-heals without ever failing the step.
  - `cp_call_failure` maps an *exhausted* transient error to a RETRIABLE
    `CONTROL_PLANE_UNREACHABLE` BackendFailure (the runner re-dispatches the
    idempotent step) — the exact mirror of `ORCHESTRATOR_UNREACHABLE` for the
    CO→CP direction. 401/403 → CONTRACT_VIOLATION (a deploy misconfig a retry
    can't fix); any other 4xx → UNKNOWN_PERMANENT.

  - `mint_or_reuse_sequence_range` is the one mint entry point every reads job
    calls. It makes the mint idempotent across runner retries by reading an
    orphaned range back instead of dying on the one-shot mint contract.

Kept separate from `sequence_range.py`, which is deliberately transport-agnostic
(it raises typed exceptions / returns None and never reaches for BackendFailure)
— the BackendFailure mapping is a job-level concern and lives here. The typed
409 / 404 mint exceptions (`SequenceRangeAlreadyExists`,
`PrepSampleNotEligibleForSequenceRange`) are NOT httpx errors, so they pass
straight through `cp_call_with_retry` into `mint_or_reuse_sequence_range`, which
handles them uniformly for every job.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import httpx
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.http_status import is_transient_http_status
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    REDRIVABLE_WORK_TICKET_STATES,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.work_ticket_constants import POOL_REMOVAL_RECOVERY

from .sequence_range import (
    PrepSampleNotEligibleForSequenceRange,
    SequenceRangeAlreadyExists,
    get_sequence_range,
    mint_sequence_range,
)

# Attempts and exponential backoff for a transient CP sequence-range callback.
# 401/403 and any other 4xx that `is_transient_http_status` rejects are not
# retried (a token/scope misconfig or a missing prep_sample can't self-heal).
# Tests zero the backoff to avoid sleeps.
CP_RETRY_MAX_ATTEMPTS = 3
CP_RETRY_BACKOFF_BASE_S = 0.5

# The states a minting ticket may be in for its range to be REUSABLE: an ALLOWLIST,
# derived from the canonical split so it cannot drift into a hand-maintained copy of
# it. Reuse is legitimate only while the minting ticket is still IN FLIGHT — a job
# reaching the mint under a ticket that has already terminated is a stale attempt. A
# denylist ("everything except completed") would let a work_ticket_state added later
# fall through to the permissive path by default, so the default is refusal.
_REUSABLE_MINTER_STATES: frozenset[str] = frozenset(NON_TERMINAL_WORK_TICKET_STATES)


def is_transient_cp_error(exc: httpx.HTTPStatusError | httpx.TransportError) -> bool:
    """True for a CP sequence-range error a retry can self-heal: a transient HTTP
    status (5xx / 408 / 429, per `is_transient_http_status`) or a pure transport
    error (connect reset / read timeout — these raise before `raise_for_status`).
    A 401/403 or any other 4xx is a permanent client-side condition → False."""
    if isinstance(exc, httpx.HTTPStatusError):
        return is_transient_http_status(exc.response.status_code)
    return isinstance(exc, httpx.TransportError)


async def cp_call_with_retry[T](call: Callable[[], Awaitable[T]]) -> T:
    """Await `call()` (a thunk returning a *fresh* coroutine — a coroutine can't
    be re-awaited), retrying a transient 5xx / transport error up to
    `CP_RETRY_MAX_ATTEMPTS` with exponential backoff. A non-transient httpx
    error (401/403, other 4xx) — and the typed 409/404 mint exceptions, which
    aren't httpx errors — propagate on the first raise. The final transient
    error propagates after the last attempt for the caller to classify via
    `cp_call_failure` (→ CONTROL_PLANE_UNREACHABLE, retriable)."""
    last_exc: httpx.HTTPStatusError | httpx.TransportError | None = None
    for attempt in range(1, CP_RETRY_MAX_ATTEMPTS + 1):
        try:
            return await call()
        except (httpx.HTTPStatusError, httpx.TransportError) as exc:
            if not is_transient_cp_error(exc):
                raise
            last_exc = exc
            if attempt < CP_RETRY_MAX_ATTEMPTS:
                await asyncio.sleep(CP_RETRY_BACKOFF_BASE_S * 2 ** (attempt - 1))
    assert last_exc is not None  # only reached after a recorded transient failure
    raise last_exc


def cp_call_failure(
    prep_sample_idx: int,
    exc: httpx.HTTPStatusError | httpx.TransportError,
    *,
    step_name: str,
) -> BackendFailure:
    """Map a CP sequence-range call (mint or read-back) that failed *after* the
    in-job retries to a BackendFailure carrying the caller's `step_name`:

      - transport error or a transient HTTP status (5xx / 408 / 429) →
        CONTROL_PLANE_UNREACHABLE (retriable): an infra-reachability blip on one
        per-sample callback, never a statement that the step's work is broken.
        The runner re-dispatches the whole (idempotent) step. Mirrors
        ORCHESTRATOR_UNREACHABLE for the reverse hop.
      - 401/403 → CONTRACT_VIOLATION (permanent): the compute SA PAT is missing
        / wrong or its scope ceiling was lowered — a deploy misconfig a retry
        can't fix.
      - any other 4xx → UNKNOWN_PERMANENT (permanent)."""
    if isinstance(exc, httpx.TransportError):
        kind = FailureKind.CONTROL_PLANE_UNREACHABLE
        detail = f"a transport error ({type(exc).__name__})"
    else:
        status = exc.response.status_code
        if status in (401, 403):
            kind = FailureKind.CONTRACT_VIOLATION
            detail = (
                f"HTTP {status} — compute SA PAT misconfigured "
                "(see docs/runbooks/compute-service-account-provisioning.md)"
            )
        elif is_transient_http_status(status):
            kind = FailureKind.CONTROL_PLANE_UNREACHABLE
            detail = f"HTTP {status}"
        else:
            kind = FailureKind.UNKNOWN_PERMANENT
            detail = f"HTTP {status}"
    return BackendFailure(
        kind=kind,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=step_name,
        reason=f"CP sequence-range call for prep_sample {prep_sample_idx} failed with {detail}",
    )


async def range_minted_by(
    http: httpx.AsyncClient, prep_sample_idx: int, work_ticket_idx: int, *, step_name: str
) -> bool:
    """True when `prep_sample_idx` has a range and `work_ticket_idx` minted it. Read
    through `cp_call_with_retry`; a call that still fails maps as `cp_call_failure`."""
    try:
        existing = await cp_call_with_retry(
            lambda: get_sequence_range(http=http, prep_sample_idx=prep_sample_idx)
        )
    except (httpx.HTTPStatusError, httpx.TransportError) as exc:
        raise cp_call_failure(prep_sample_idx, exc, step_name=step_name) from exc
    return existing is not None and existing.minted_by_work_ticket_idx == work_ticket_idx


async def mint_or_reuse_sequence_range(
    http: httpx.AsyncClient,
    prep_sample_idx: int,
    count: int,
    *,
    work_ticket_idx: int,
    step_name: str,
) -> int:
    """Mint a sequence range for one sample, or reuse the one an earlier attempt left.

    Returns the inclusive range start.

    A reads job mints the range and THEN does its heavy durable write, so the
    window between the two is exactly where an OOM / walltime kill lands. The
    runner re-runs the whole step module on such a (transient) failure, which
    re-reaches this call — and the mint is one-shot, so a naive re-mint 409s and
    the retry dies. Worse, it dies *permanently*, masking the real failure (the
    OOM) behind a mint conflict, and it defeats the runner's OOM memory
    escalation: the escalated attempt can never get far enough to benefit.

    So a 409 is not automatically an error — but it is only SAFE to reuse the
    existing range when it belongs to a prior attempt of THIS work_ticket **and that
    ticket has not COMPLETED** (a completed ticket's reads are registered, so even its
    own stale attempt must not re-write the range). The cases the 409 conflates are:

      - a prior ATTEMPT of this ticket minted then crashed → the reads are NOT in
        the lake, the range is orphaned, reuse is correct and is what makes the
        step idempotent across runner retries;
      - a DIFFERENT ticket minted it → that ticket has registered, or may yet
        register, the sample's reads, and reusing the range would register them a
        second time. DuckLake has no
        uniqueness, so that duplication is silent and permanent.

    Nothing else in the system can separate them. The submit-time
    disallow-without-delete gate only blocks NON-terminal tickets, so a COMPLETED
    sample can be resubmitted; and the job's output lives in a per-ticket workspace
    it cannot see across tickets. So the range itself records its minting ticket
    (qiita.sequence_range.minted_by_work_ticket_idx) and we compare.

    A NULL `minted_by_work_ticket_idx` (a range the backfill could not attribute) is
    treated as NOT-mine: fail closed. That is the safe reading, and it is exactly
    disallow-without-delete.

    The ownership check does NOT subsume the caller's own precondition: WITHIN one
    ticket, ownership always matches, so a caller that can re-run after its durable
    output already landed must still check for it (`ingest_reads` guards on the
    durable read.parquet). Ownership separates tickets; it cannot separate a
    completed attempt from a crashed one inside the same ticket.

    Maps the typed mint exceptions to BackendFailures (the framework dispatcher
    only wraps bare NotImplementedError / FileNotFoundError / ValueError). Both
    CP calls go through `cp_call_with_retry`, so a transient blip on one of a
    pool's many per-sample callbacks self-heals instead of failing the step.
    """
    try:
        rng = await cp_call_with_retry(
            lambda: mint_sequence_range(
                http=http,
                prep_sample_idx=prep_sample_idx,
                count=count,
                work_ticket_idx=work_ticket_idx,
            )
        )
        return rng.sequence_idx_start
    except SequenceRangeAlreadyExists as exc:
        # Reuse the range a prior crashed attempt left. The GET is gated on the
        # same `sequence_range:mint` scope the SA already holds.
        try:
            existing = await cp_call_with_retry(
                lambda: get_sequence_range(http=http, prep_sample_idx=prep_sample_idx)
            )
        except (httpx.HTTPStatusError, httpx.TransportError) as get_exc:
            raise cp_call_failure(prep_sample_idx, get_exc, step_name=step_name) from get_exc
        if existing is None:
            # 409 on mint but 404 on read-back: the range vanished between the two
            # calls. A range goes only with its prep_sample (ON DELETE CASCADE), and
            # a prep_sample goes only with its pool, so there is nothing left for
            # this ticket to load.
            raise BackendFailure(
                kind=FailureKind.UNKNOWN_PERMANENT,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason=(
                    f"prep_sample {prep_sample_idx}'s read numbering was deleted while "
                    "this step was retrying, so the step could not finish against it — "
                    "reserving the numbering reported that it already existed (409), "
                    "then reading it back did not find it (404). The numbering is "
                    "deleted only with the prep_sample, when its pool is removed; to "
                    "load these reads, register the pool again and submit"
                ),
            ) from exc
        if existing.minted_by_work_ticket_idx != work_ticket_idx:
            # A DIFFERENT ticket minted this range (or its provenance is unknown —
            # NULL, which we read as not-mine). Its reads may already be registered
            # in the lake, so reusing the range could register them a second time.
            # DuckLake has no uniqueness: the duplication would be silent. Refuse.
            owner = existing.minted_by_work_ticket_idx
            if owner is not None and (
                existing.minted_by_work_ticket_state in REDRIVABLE_WORK_TICKET_STATES
            ):
                # The minter failed or was cancelled. Whether it registered the reads
                # depends on where it stopped, so this cannot say. Re-driving the
                # minter resumes it with its own range, which is what an interrupted
                # load needs; a deliberate re-load still means removing the pool.
                raise BackendFailure(
                    kind=FailureKind.UNKNOWN_PERMANENT,
                    stage=WorkTicketFailureStage.STEP_RUN,
                    step_name=step_name,
                    reason=(
                        f"prep_sample {prep_sample_idx}'s read numbering was reserved "
                        f"by ticket {owner}, which did not finish "
                        f"(state={existing.minted_by_work_ticket_state!r}), not by "
                        f"this one (ticket {work_ticket_idx}), so this step stopped "
                        "without writing anything; ticket "
                        f"{owner} may already have stored the reads. To finish that "
                        f"load, re-drive it with `qiita ticket run {owner}`. Loading "
                        "the reads again on purpose means removing the prep_sample's "
                        f"pool: {POOL_REMOVAL_RECOVERY}. Then submit again"
                    ),
                ) from exc
            if owner is not None and (
                existing.minted_by_work_ticket_state in _REUSABLE_MINTER_STATES
            ):
                # The minter is still in flight, so its reads may not be stored yet;
                # "already loaded" would be wrong, and so would the pool delete.
                raise BackendFailure(
                    kind=FailureKind.UNKNOWN_PERMANENT,
                    stage=WorkTicketFailureStage.STEP_RUN,
                    step_name=step_name,
                    reason=(
                        f"prep_sample {prep_sample_idx}'s read numbering was reserved "
                        f"by ticket {owner}, which is still running "
                        f"(state={existing.minted_by_work_ticket_state!r}), not by "
                        f"this one (ticket {work_ticket_idx}), so this step stopped "
                        f"without writing anything. Follow ticket {owner} with "
                        f"`qiita ticket status {owner}` rather than submitting again"
                    ),
                ) from exc
            state = existing.minted_by_work_ticket_state
            # Only a COMPLETED minter is known to have stored the reads; any other
            # minter that lands here (no_data, a ticket row that is gone, an
            # unattributed range) may have.
            if state == WorkTicketState.COMPLETED.value:
                finding = (
                    f"prep_sample {prep_sample_idx}'s reads were already loaded by ticket "
                    f"{owner}, not by this one (ticket {work_ticket_idx}). Loading them "
                    "again would store every read twice"
                )
            else:
                if owner is None:
                    minter = "a ticket Qiita cannot identify"
                elif state is None:
                    minter = f"ticket {owner}, whose record is gone"
                else:
                    minter = f"ticket {owner}, which ended as {state}"
                finding = (
                    f"prep_sample {prep_sample_idx}'s read numbering was reserved by "
                    f"{minter}, not by this one (ticket {work_ticket_idx}); its reads may "
                    "already have been loaded. Loading them again could store every read "
                    "twice"
                )
            raise BackendFailure(
                kind=FailureKind.UNKNOWN_PERMANENT,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason=(
                    f"{finding}, so this step stopped without writing anything. Loading "
                    "them again on purpose means removing the prep_sample's pool: "
                    f"{POOL_REMOVAL_RECOVERY}. Then submit again"
                ),
            ) from exc
        if existing.minted_by_work_ticket_state not in _REUSABLE_MINTER_STATES:
            # Ownership is necessary but NOT sufficient — the minting ticket must also
            # still be IN FLIGHT. A terminal minter means this attempt is stale: the
            # ticket already finished (an orphaned SLURM job outliving the attempt that
            # completed it), and if it COMPLETED then its reads are registered, so even
            # its own attempt must not re-write the range.
            state = existing.minted_by_work_ticket_state
            # The recovery differs by state, so name it rather than just refusing —
            # and only offer a redrive where the CP will actually accept one:
            # REDRIVABLE_WORK_TICKET_STATES. `/run` 409s on `no_data` and 404s on a
            # ticket row that is gone (state=None). So the three-way is not cosmetic: the
            # fall-through arm exists because a fail-closed allowlist must land an
            # UNANTICIPATED state on advice that works, not on advice that bounces.
            if state in REDRIVABLE_WORK_TICKET_STATES:
                recovery = (
                    f"Re-drive this ticket with `qiita ticket run {work_ticket_idx}`, "
                    "which returns it to flight and makes its own range reusable"
                )
            else:
                # COMPLETED (reads registered), or a state with no in-place redrive.
                recovery = (
                    "There is no way to resume from this state; starting over means "
                    f"removing the prep_sample's pool: {POOL_REMOVAL_RECOVERY}"
                )
            raise BackendFailure(
                kind=FailureKind.UNKNOWN_PERMANENT,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason=(
                    f"prep_sample {prep_sample_idx}'s read numbering was reserved by "
                    f"ticket {work_ticket_idx}, which is no longer running "
                    f"(state={state!r}), so this attempt is out of date and stopped "
                    f"without renumbering. {recovery}"
                ),
            ) from exc
        recovered_count = existing.sequence_idx_stop - existing.sequence_idx_start + 1
        if recovered_count != count:
            # The existing range was minted against a different read count than this
            # attempt's input — reusing it would write sequence_idx values that
            # mismatch qiita.sequence_range at registration. The input is immutable
            # between submit and execution (a job that can fetch its input from more
            # than one source keeps a retry on the source the reads were numbered from,
            # as `ingest_ena_reads` does), so this is unreachable in practice; fail
            # loudly if it isn't.
            raise BackendFailure(
                kind=FailureKind.BAD_INPUT,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason=(
                    f"prep_sample {prep_sample_idx} already has read numbering for "
                    f"{recovered_count} reads "
                    f"({existing.sequence_idx_start}..{existing.sequence_idx_stop}), but "
                    f"the input now has {count} — the numbering has to cover exactly "
                    "as many reads as before, so the input is not the one that was "
                    "numbered. Work out which input is the right one before destroying "
                    "anything. If the new one is right, loading it means removing the "
                    f"prep_sample's pool: {POOL_REMOVAL_RECOVERY}"
                ),
            ) from exc
        return existing.sequence_idx_start
    except PrepSampleNotEligibleForSequenceRange as exc:
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=str(exc),
        ) from exc
    except (httpx.HTTPStatusError, httpx.TransportError) as exc:
        raise cp_call_failure(prep_sample_idx, exc, step_name=step_name) from exc

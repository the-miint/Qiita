"""Bounded in-job retry for a native job's calls back to the control plane.

A CO→CP call can fail on a transient condition: an HTTP 5xx from the proxy while the
CP restarts, a 408 / 429, or a transport error (connection reset, read timeout).
`cp_call_with_retry` retries such a call a few times with backoff, so a blip does not
fail the step. The error that ends the retries propagates for the caller to classify
with `classify_cp_error`; a caller raises `ControlPlaneCallFailed` to end the step with
that classification.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import httpx
from qiita_common.backend_failure import FailureKind
from qiita_common.http_status import is_transient_http_status

# Attempts and exponential backoff for a transient CP call. 401/403 and any other 4xx
# that `is_transient_http_status` rejects are not retried. Tests zero the backoff to
# avoid sleeps.
CP_RETRY_MAX_ATTEMPTS = 3
CP_RETRY_BACKOFF_BASE_S = 0.5


class ControlPlaneCallFailed(Exception):
    """A CP call failed after `cp_call_with_retry`, as `classify_cp_error` classified
    it. `jobs.run_native_job` maps it to a BackendFailure of `kind` carrying the step's
    name."""

    def __init__(self, kind: FailureKind, reason: str):
        super().__init__(reason)
        self.kind = kind


def classify_cp_error(
    exc: httpx.HTTPStatusError | httpx.TransportError,
) -> tuple[FailureKind, str]:
    """The failure kind of a CP call that failed after the in-job retries, and a
    description of the error for the failure's reason:

      - transport error or a transient HTTP status (5xx / 408 / 429) →
        CONTROL_PLANE_UNREACHABLE (retriable): an infra-reachability blip, never a
        statement that the step's work is broken. The runner re-dispatches the step.
        Mirrors ORCHESTRATOR_UNREACHABLE for the reverse hop.
      - 401/403 → CONTRACT_VIOLATION (permanent): the compute SA PAT is missing or
        wrong, or its scope ceiling was lowered, a deploy misconfig a retry can't fix.
      - any other status → UNKNOWN_PERMANENT (permanent)."""
    if isinstance(exc, httpx.TransportError):
        return FailureKind.CONTROL_PLANE_UNREACHABLE, f"a transport error ({type(exc).__name__})"
    status = exc.response.status_code
    detail = f"HTTP {status}"
    if status in (401, 403):
        return FailureKind.CONTRACT_VIOLATION, (
            f"{detail} — compute SA PAT misconfigured "
            "(see docs/runbooks/compute-service-account-provisioning.md)"
        )
    if is_transient_http_status(status):
        return FailureKind.CONTROL_PLANE_UNREACHABLE, detail
    return FailureKind.UNKNOWN_PERMANENT, detail


def is_transient_cp_error(exc: httpx.HTTPStatusError | httpx.TransportError) -> bool:
    """True for a CP error a retry can self-heal: a transient HTTP status (5xx / 408 /
    429, per `is_transient_http_status`) or a transport error (these raise before
    `raise_for_status`). A 401/403 or any other 4xx → False."""
    if isinstance(exc, httpx.HTTPStatusError):
        return is_transient_http_status(exc.response.status_code)
    return isinstance(exc, httpx.TransportError)


async def cp_call_with_retry[T](call: Callable[[], Awaitable[T]]) -> T:
    """Await `call()` (a thunk returning a fresh coroutine, since a coroutine can't be
    re-awaited), retrying a transient error (`is_transient_cp_error`) up to
    `CP_RETRY_MAX_ATTEMPTS` times with exponential backoff. Any other exception,
    httpx or not, propagates on the first raise. The last transient error propagates
    after the last attempt."""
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

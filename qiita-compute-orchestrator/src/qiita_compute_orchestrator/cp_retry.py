"""Bounded in-job retry for a native job's calls back to the control plane.

A CO→CP call can fail on a transient condition: an HTTP 5xx from the proxy while the
CP restarts, a 408 / 429, or a transport error (connection reset, read timeout).
`cp_call_with_retry` retries such a call a few times with backoff, so a blip does not
fail the step. The last transient error propagates for the caller to classify; a
caller raises `ControlPlaneUnreachable` to end the step as CONTROL_PLANE_UNREACHABLE.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import httpx
from qiita_common.http_status import is_transient_http_status

# Attempts and exponential backoff for a transient CP call. 401/403 and any other 4xx
# that `is_transient_http_status` rejects are not retried. Tests zero the backoff to
# avoid sleeps.
CP_RETRY_MAX_ATTEMPTS = 3
CP_RETRY_BACKOFF_BASE_S = 0.5


class ControlPlaneUnreachable(Exception):
    """A CP call failed on a transient condition on every attempt of
    `cp_call_with_retry`. `jobs.run_native_job` maps it to a retriable
    CONTROL_PLANE_UNREACHABLE failure carrying the step's name."""


def describe_cp_error(exc: httpx.HTTPStatusError | httpx.TransportError) -> str:
    """`HTTP <status>` for a status error, `a transport error (<class>)` otherwise."""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return f"a transport error ({type(exc).__name__})"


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

"""The poll step the CLI's `--watch` loops share: one GET that a control-plane
restart doesn't end. Each loop keeps its own stop rule, progress report and
timeout message.
"""

from __future__ import annotations

import asyncio
import sys
import time
from typing import Any

import httpx
from qiita_common.auth_constants import BEARER_PREFIX


async def poll(http: httpx.AsyncClient, token: str, url: str) -> tuple[Any, str | None]:
    """GET `url` once. Returns `(body, None)`, or `(None, cause)` when the
    request failed in a way worth retrying: a `RequestError` or a 5xx, which is
    what a restarting control plane, or a proxy in front of it, answers. Any
    other status raises `HTTPStatusError`, because a retry won't change it.
    """
    try:
        resp = await http.get(url, headers={"Authorization": f"{BEARER_PREFIX}{token}"})
        resp.raise_for_status()
    except httpx.RequestError as exc:
        return None, repr(exc)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code < 500:
            raise
        return None, f"http error {exc.response.status_code}"
    return resp.json(), None


async def wait_to_retry(
    label: str, cause: str, *, poll_interval_seconds: float, deadline: float
) -> bool:
    """After a failed `poll`: False once `deadline` has passed, so the caller
    times out; otherwise prints one stderr line, sleeps and returns True."""
    if time.monotonic() >= deadline:
        return False
    print(f"{label}: {cause}, retrying", file=sys.stderr)
    await sleep_until_next_poll(poll_interval_seconds, deadline)
    return True


async def sleep_until_next_poll(poll_interval_seconds: float, deadline: float) -> None:
    """Sleep one interval, cut short so the last poll lands at `deadline`."""
    await asyncio.sleep(max(0.0, min(poll_interval_seconds, deadline - time.monotonic())))

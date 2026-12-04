"""The poll step that the CLI's `--watch` loops share: one GET that a
control-plane restart doesn't end.
"""

from __future__ import annotations

import asyncio
import sys
import time
from typing import Any

import httpx
from qiita_common.http_status import is_transient_http_status

from . import _common

# Default poll cadence and ceiling for every `--watch` verb. A two-second poll
# keeps the CLI responsive without hammering the control plane. The 24 h ceiling
# bounds the watch, not the ticket: a longer job keeps running, and `--timeout`
# raises it.
DEFAULT_POLL_INTERVAL_SECONDS = 2.0
DEFAULT_POLL_TIMEOUT_SECONDS = 24 * 3600

# What `poll` returns once `deadline` has passed. A JSON body can be `null`, so
# None cannot mark the deadline; nothing `resp.json()` returns is this object.
DEADLINE_PASSED: Any = object()


async def poll(
    http: httpx.AsyncClient,
    token: str,
    url: str,
    *,
    label: str,
    poll_interval_seconds: float,
    deadline: float,
) -> Any:
    """GET `url` and return the body, or `DEADLINE_PASSED` when a poll fails
    after `deadline`.

    A `RequestError` or a transient status (5xx, 408, 429), which is what a
    restarting control plane or a proxy in front of it answers, is retried with
    one stderr line each. Any other status raises `HTTPStatusError`.
    """
    while True:
        try:
            resp = await http.get(url, headers=_common._auth_headers(token))
            resp.raise_for_status()
            return resp.json()
        except httpx.RequestError as exc:
            cause = repr(exc)
        except httpx.HTTPStatusError as exc:
            if not is_transient_http_status(exc.response.status_code):
                raise
            cause = f"http error {exc.response.status_code}"
        if time.monotonic() >= deadline:
            return DEADLINE_PASSED
        print(f"{label}: {cause}, retrying", file=sys.stderr)
        await sleep_until_next_poll(poll_interval_seconds, deadline)


async def sleep_until_next_poll(poll_interval_seconds: float, deadline: float) -> None:
    """Sleep one interval, cut short so the last poll lands at `deadline`."""
    await asyncio.sleep(max(0.0, min(poll_interval_seconds, deadline - time.monotonic())))

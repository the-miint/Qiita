"""The poll step the CLI's `--watch` loops share: one GET that a control-plane
restart doesn't end.
"""

from __future__ import annotations

import asyncio
import sys
import time
from typing import Any

import httpx

from . import _common


async def poll(
    http: httpx.AsyncClient,
    token: str,
    url: str,
    *,
    label: str,
    poll_interval_seconds: float,
    deadline: float,
) -> Any | None:
    """GET `url` and return the body, or None once `deadline` has passed.

    A `RequestError` or 5xx, which is what a restarting control plane or a
    proxy in front of it answers, is retried with one stderr line each. Any
    other status raises `HTTPStatusError`, because a retry won't change it.
    """
    while True:
        try:
            resp = await http.get(url, headers=_common._auth_headers(token))
            resp.raise_for_status()
            return resp.json()
        except httpx.RequestError as exc:
            cause = repr(exc)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code < 500:
                raise
            cause = f"http error {exc.response.status_code}"
        if time.monotonic() >= deadline:
            return None
        print(f"{label}: {cause}, retrying", file=sys.stderr)
        await sleep_until_next_poll(poll_interval_seconds, deadline)


async def sleep_until_next_poll(poll_interval_seconds: float, deadline: float) -> None:
    """Sleep one interval, cut short so the last poll lands at `deadline`."""
    await asyncio.sleep(max(0.0, min(poll_interval_seconds, deadline - time.monotonic())))

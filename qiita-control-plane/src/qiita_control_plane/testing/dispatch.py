"""Dispatch wiring for tests that build `app.state` by hand instead of running the
lifespan, and for tests of the data plane gate (`dispatch.data_plane_gate`)."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from ..dispatch import DATA_PLANE_GATE_REASON


def opened_data_plane_gate() -> asyncio.Event:
    """An already-open `app.state.data_plane_gate`, for an app whose data plane a test
    treats as up."""
    gate = asyncio.Event()
    gate.set()
    return gate


@asynccontextmanager
async def closed_data_plane_gate(app) -> AsyncIterator[asyncio.Event]:
    """Swap a closed gate onto `app.state`, as at a start before the data plane is up.
    On exit the gate opens, so no dispatch is left waiting, and the original returns."""
    saved = app.state.data_plane_gate
    gate = asyncio.Event()
    app.state.data_plane_gate = gate
    try:
        yield gate
    finally:
        gate.set()
        app.state.data_plane_gate = saved


async def wait_until_gated(
    pool: asyncpg.Pool, work_ticket_idx: int, *, timeout_s: float = 5.0
) -> None:
    """Return once the ticket's dispatch is waiting on the gate, which it records in
    `transient_reason`; fail after `timeout_s`."""
    deadline = time.monotonic() + timeout_s
    while (
        await pool.fetchval(
            "SELECT transient_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        != DATA_PLANE_GATE_REASON
    ):
        if time.monotonic() > deadline:
            raise AssertionError(f"work_ticket {work_ticket_idx} never waited on the gate")
        await asyncio.sleep(0.01)

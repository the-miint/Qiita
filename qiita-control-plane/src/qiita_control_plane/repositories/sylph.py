"""The sylph profile completion gate, `qiita.sylph_sample`.

One row per (processing_idx, prep_sample): 'pending' when the runner mints the run
identity, 'completed' when the run's terminal `finalize-sylph-sample` action closes
it after register-files, 'no_data' when the runner closes it on the job's StepNoData.
What sylph reported for the prep_sample is in the lake's `sylph_profile`, not here.
"""

from __future__ import annotations

import asyncpg
from qiita_common.models import SylphSampleState

from . import gate_state_literal, require_transaction

SYLPH_SAMPLE_PENDING = gate_state_literal("pending", SylphSampleState)
SYLPH_SAMPLE_COMPLETED = gate_state_literal("completed", SylphSampleState)
SYLPH_SAMPLE_NO_DATA = gate_state_literal("no_data", SylphSampleState)


async def create_sylph_sample_pending(
    conn: asyncpg.Connection, *, processing_idx: int, prep_sample_idx: int
) -> None:
    """Materialize the run's gate row at 'pending'.

    Idempotent, and asymmetric on re-entry: a row a previous run of the same identity
    left 'no_data' reopens to 'pending' (this run has not finished), while one it left
    'completed' stays, since that run's rows are in the lake. Same rule as
    `repositories.amplicon.create_amplicon_samples_pending`."""
    require_transaction(conn)
    await conn.execute(
        "INSERT INTO qiita.sylph_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3"
        "   WHERE qiita.sylph_sample.state = $4",
        processing_idx,
        prep_sample_idx,
        SYLPH_SAMPLE_PENDING,
        SYLPH_SAMPLE_NO_DATA,
    )


async def complete_sylph_sample(
    conn: asyncpg.Connection, *, processing_idx: int, prep_sample_idx: int
) -> None:
    """Write 'completed'. The runner materialized the row before the step loop, so a
    missing row is a fault in the submit path, and this raises rather than creating it."""
    require_transaction(conn)
    updated = await conn.fetchval(
        "UPDATE qiita.sylph_sample SET state = $3"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2 RETURNING 1",
        processing_idx,
        prep_sample_idx,
        SYLPH_SAMPLE_COMPLETED,
    )
    if updated is None:
        raise RuntimeError(
            f"sylph_sample gate row missing for (processing={processing_idx},"
            f" prep_sample={prep_sample_idx}); the runner materializes it 'pending' when"
            " it mints the processing identity, before any step runs"
        )


async def close_sylph_sample_no_data(
    conn: asyncpg.Connection, *, processing_idx: int, prep_sample_idx: int
) -> str | None:
    """Write 'no_data' over a 'pending' row, or insert the row at 'no_data' when it is
    missing, returning None; return the standing state instead when the row is
    'completed', which a later run that found nothing must not overwrite, since the
    earlier run's rows are still in the lake. Unlike `complete_sylph_sample` a missing
    row is written, not refused: this runs from the runner's StepNoData handler, where
    a raise leaves the ticket in PROCESSING."""
    require_transaction(conn)
    standing = await conn.fetchval(
        "SELECT state FROM qiita.sylph_sample"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2 FOR UPDATE",
        processing_idx,
        prep_sample_idx,
    )
    if standing == SYLPH_SAMPLE_COMPLETED:
        return standing
    await conn.execute(
        "INSERT INTO qiita.sylph_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3",
        processing_idx,
        prep_sample_idx,
        SYLPH_SAMPLE_NO_DATA,
    )
    return None


async def fetch_sylph_sample_state(
    conn: asyncpg.Connection | asyncpg.Pool, *, processing_idx: int, prep_sample_idx: int
) -> str | None:
    """The gate's state for the pair, or None when no row exists."""
    return await conn.fetchval(
        "SELECT state FROM qiita.sylph_sample WHERE processing_idx = $1 AND prep_sample_idx = $2",
        processing_idx,
        prep_sample_idx,
    )

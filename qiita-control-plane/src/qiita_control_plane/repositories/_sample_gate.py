"""SQL shared by the per-prep_sample completion gates keyed on
(processing_idx, prep_sample_idx) that a run opens at 'pending' and closes at
'completed' or 'no_data': `qiita.amplicon_sample` and `qiita.sylph_sample`."""

from __future__ import annotations

import asyncpg
from qiita_common.actions import AMPLICON_SAMPLE_TABLE, SYLPH_SAMPLE_TABLE

from . import require_transaction

# The gate tables `open_gate_rows_pending` opens rows in and `lock_run_and_read_gate` reads.
OPEN_PENDING_GATE_TABLES = (AMPLICON_SAMPLE_TABLE, SYLPH_SAMPLE_TABLE)


async def open_gate_rows_pending(
    conn: asyncpg.Connection,
    *,
    table: str,
    processing_idx: int,
    prep_sample_idxs: list[int],
    pending: str,
    no_data: str,
) -> None:
    """Materialize the run's gate rows in `table` at `pending` for `prep_sample_idxs`.

    Idempotent, and asymmetric on re-entry: a row a previous run of the same identity
    left `no_data` reopens to `pending` (this run has not finished), while one it left
    'completed' stays, since that run's rows are already in the lake and a later run
    finding none for the prep_sample must not remove them. `pending` and `no_data` are
    the gate's own state constants (`gate_state_literal`)."""
    if table not in OPEN_PENDING_GATE_TABLES:
        raise ValueError(
            f"{table!r} is not a gate table this opens rows in; have {OPEN_PENDING_GATE_TABLES}"
        )
    require_transaction(conn)
    await conn.execute(
        f"INSERT INTO {table} (processing_idx, prep_sample_idx, state)"
        " SELECT $1, unnest($2::bigint[]), $3"
        " ON CONFLICT (processing_idx, prep_sample_idx) DO UPDATE SET state = $3"
        f"   WHERE {table}.state = $4",
        processing_idx,
        prep_sample_idxs,
        pending,
        no_data,
    )


async def lock_run_and_read_gate(
    conn: asyncpg.Connection, *, table: str, processing_idx: int, prep_sample_idxs: list[int]
) -> dict[int, str | None]:
    """Each of `prep_sample_idxs`' state in `table` under the run, None for a prep_sample
    with no row. First holds the run's `qiita.processing` row `FOR SHARE`: a status
    change (`processing.transition_processing_status`) UPDATEs that row, so the run's
    status cannot change before a mint the caller runs next in the same transaction."""
    if table not in OPEN_PENDING_GATE_TABLES:
        raise ValueError(f"{table!r} is not a gate table; have {OPEN_PENDING_GATE_TABLES}")
    require_transaction(conn)
    await conn.execute(
        "SELECT 1 FROM qiita.processing WHERE processing_idx = $1 FOR SHARE", processing_idx
    )
    cohort = sorted(set(prep_sample_idxs))
    rows = await conn.fetch(
        f"SELECT prep_sample_idx, state FROM {table}"
        " WHERE processing_idx = $1 AND prep_sample_idx = ANY($2::bigint[])",
        processing_idx,
        cohort,
    )
    states = {r["prep_sample_idx"]: r["state"] for r in rows}
    return {idx: states.get(idx) for idx in cohort}

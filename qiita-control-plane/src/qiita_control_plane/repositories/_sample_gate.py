"""SQL shared by the per-prep_sample completion gates keyed on
(processing_idx, prep_sample_idx) that a run opens at 'pending' and closes at
'completed' or 'no_data': `qiita.amplicon_sample` and `qiita.sylph_sample`."""

from __future__ import annotations

import asyncpg
from qiita_common.actions import AMPLICON_SAMPLE_TABLE, SYLPH_SAMPLE_TABLE

from . import require_transaction

# The gate tables `open_gate_rows_pending` opens rows in.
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

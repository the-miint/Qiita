"""A reference's sylph databases (`qiita.reference_index` rows of index_type `sylph`):
which one is current, and removing one that is not.

A sylph database has no lifecycle state: every registered build is servable, and a
new profile reads the current one. A ticket that already profiled reads the one its
processing names (`runner._sylph`), so removing any other is safe once no unfinished
ticket names it.
"""

from __future__ import annotations

import asyncpg
from qiita_common.actions import SYLPH_PROFILE_ACTION_ID
from qiita_common.models import INDEX_TYPE_SYLPH, NON_TERMINAL_WORK_TICKET_STATES
from qiita_common.sylph_constants import (
    SYLPH_BUILD_TICKET_PARAM,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from . import require_transaction

SYLPH_DATABASE_COLUMNS = (
    "reference_index_idx, reference_idx, index_type, fs_path, params, created_at, shard_id"
)


async def current_sylph_database(
    conn: asyncpg.Connection | asyncpg.Pool, reference_idx: int
) -> asyncpg.Record | None:
    """The reference's current sylph database (`SYLPH_DATABASE_COLUMNS`): the one its
    newest build ticket made (`SYLPH_BUILD_TICKET_PARAM` says why not the newest row),
    or None when it has none. A row that records no build ticket sorts first, so a
    caller sees it and refuses it rather than ranking it."""
    return await conn.fetchrow(
        f"SELECT {SYLPH_DATABASE_COLUMNS} FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NULL"
        " ORDER BY (params->>$3)::bigint DESC NULLS FIRST LIMIT 1",
        reference_idx,
        INDEX_TYPE_SYLPH,
        SYLPH_BUILD_TICKET_PARAM,
    )


class SylphDatabaseNotFound(LookupError):
    """No sylph database of the reference has this reference_index_idx."""

    def __init__(self, reference_idx: int, reference_index_idx: int) -> None:
        self.reference_index_idx = reference_index_idx
        super().__init__(f"reference {reference_idx} has no sylph database {reference_index_idx}")


class SylphDatabaseRemovalRefused(Exception):
    """The database is current, or an unfinished ticket profiles against it."""

    def __init__(self, reference_index_idx: int, reason: str) -> None:
        self.reference_index_idx = reference_index_idx
        super().__init__(f"sylph database {reference_index_idx} {reason}")


async def delete_sylph_database(
    conn: asyncpg.Connection, *, reference_idx: int, reference_index_idx: int
) -> asyncpg.Record:
    """Delete the reference's sylph database row and return it as it was, so the caller
    can remove its file in the same transaction.

    Refused for the current database (a new profile would find none, or an older one)
    and while a ticket may still read it (the query below says which). The row is held `FOR UPDATE`
    for the checks and the delete. A failed ticket that names it and is redriven after
    the delete is refused at its next dispatch, which no longer finds the row
    (`runner._sylph._resolve_sylph_database`). Finished profiles keep the
    `reference_index_idx` in their processing params, as the run's identity."""
    require_transaction(conn)
    row = await conn.fetchrow(
        f"SELECT {SYLPH_DATABASE_COLUMNS} FROM qiita.reference_index"
        " WHERE reference_index_idx = $1 AND reference_idx = $2 AND index_type = $3"
        " FOR UPDATE",
        reference_index_idx,
        reference_idx,
        INDEX_TYPE_SYLPH,
    )
    if row is None:
        raise SylphDatabaseNotFound(reference_idx, reference_index_idx)
    current = await current_sylph_database(conn, reference_idx)
    if current is not None and current["reference_index_idx"] == reference_index_idx:
        raise SylphDatabaseRemovalRefused(
            reference_index_idx,
            "is the reference's current database, which new profiles read; build another first",
        )
    # A sylph-profile ticket may still read the database while it is unfinished, or
    # cancelled with the reap of its SLURM job pending (the rule
    # `tickets_running_on_build` applies to a krepp build). Counted too: one whose
    # processing is not minted yet, which may have resolved this database while it was
    # still current and names it only once it mints. The ids are compared as jsonb, which
    # compares numbers by value, because a context may hold an integral float
    # (`runner._reference._schema_integer` says why) and a `::bigint` cast of `1.0`
    # raises.
    unfinished = [
        r["work_ticket_idx"]
        for r in await conn.fetch(
            "SELECT wt.work_ticket_idx FROM qiita.work_ticket wt"
            " LEFT JOIN qiita.processing p ON p.processing_idx = wt.processing_idx"
            " WHERE wt.action_id = $6"
            "   AND (wt.state = ANY($4::qiita.work_ticket_state[])"
            "        OR wt.reap_pending_since IS NOT NULL)"
            "   AND (p.params->$2 = to_jsonb($1::bigint)"
            "        OR (wt.processing_idx IS NULL"
            "            AND wt.action_context->$5 = to_jsonb($3::bigint)))"
            " ORDER BY wt.work_ticket_idx",
            reference_index_idx,
            SYLPH_REFERENCE_INDEX_IDX_BINDING,
            reference_idx,
            list(NON_TERMINAL_WORK_TICKET_STATES),
            SYLPH_REFERENCE_IDX_BINDING,
            SYLPH_PROFILE_ACTION_ID,
        )
    ]
    if unfinished:
        raise SylphDatabaseRemovalRefused(
            reference_index_idx,
            f"may still be read by work ticket(s) {unfinished} (unfinished, or cancelled with"
            " their SLURM jobs still being reaped); wait for them to finish",
        )
    await conn.execute(
        "DELETE FROM qiita.reference_index WHERE reference_index_idx = $1", reference_index_idx
    )
    return row

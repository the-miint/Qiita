"""Repository functions for qiita.ena_import_batch / qiita.ena_import_batch_item.

Writes take an asyncpg.Connection, never acquire their own connection, and
never open a top-level transaction -- `ena_import.batch` owns the per-batch
insert transaction and the state-rollup logic that reads these rows. Reads
take a Pool or a Connection so they compose either way.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import asyncpg
from pydantic import BaseModel
from qiita_common.models import FailureType, WorkTicketState
from qiita_common.models.ena_import import BatchItemState, DownloadSource, IntegrityCheck
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

from . import require_transaction
from .sequenced_sample import ACTIVE_ROSTER_ROW

_NO_STORED_READS = (
    "NOT EXISTS (SELECT 1 FROM qiita.sequence_range sr"
    " WHERE sr.prep_sample_idx = ss.prep_sample_idx)"
)

# A range counts only once its minting ticket completed (registering the reads) or is
# unknown: a failed or cancelled minter minted before registering, and a live one may yet.
_NO_REGISTERED_READS = (
    "NOT EXISTS (SELECT 1 FROM qiita.sequence_range sr"
    " LEFT JOIN qiita.work_ticket mt ON mt.work_ticket_idx = sr.minted_by_work_ticket_idx"
    " WHERE sr.prep_sample_idx = ss.prep_sample_idx"
    f" AND (mt.state IS NULL OR mt.state = '{WorkTicketState.COMPLETED.value}'))"
)

# NULL (not empty) when the ticket carries no run restriction.
_RUN_RESTRICTION = (
    "(SELECT array_agg(r ORDER BY r)"
    f" FROM jsonb_array_elements_text(wt.action_context -> '{ENA_RUN_ACCESSIONS_KEY}') AS r)"
)


async def insert_ena_import_batch(
    conn: asyncpg.Connection, *, submitted_by_principal_idx: int
) -> int:
    """Insert one qiita.ena_import_batch row and return its idx."""
    require_transaction(conn)
    return await conn.fetchval(
        "INSERT INTO qiita.ena_import_batch (submitted_by_principal_idx) VALUES ($1) RETURNING idx",
        submitted_by_principal_idx,
    )


async def insert_ena_import_batch_item(
    conn: asyncpg.Connection,
    *,
    batch_idx: int,
    ena_study_accession: str | None = None,
    requested_run_accessions: list[str] | None = None,
) -> int:
    """Insert one 'pending' qiita.ena_import_batch_item row and return its idx."""
    require_transaction(conn)
    return await conn.fetchval(
        "INSERT INTO qiita.ena_import_batch_item"
        " (batch_idx, ena_study_accession, requested_run_accessions)"
        " VALUES ($1, $2, $3) RETURNING idx",
        batch_idx,
        ena_study_accession,
        requested_run_accessions,
    )


async def split_run_list_item(
    conn: asyncpg.Connection, *, item_idx: int, groups: list[tuple[str, list[str]]]
) -> list[int] | None:
    """Split an ungrouped run-list item into one item per `(study accession, runs)` group.

    The original row becomes the first group; returns the item idxs in group order, or
    None if the item was already split.
    """
    require_transaction(conn)
    (first_accession, first_runs), *rest = groups
    batch_idx = await conn.fetchval(
        "UPDATE qiita.ena_import_batch_item"
        " SET ena_study_accession = $2, requested_run_accessions = $3,"
        "     state = $4, failure_reason = NULL"
        " WHERE idx = $1 AND ena_study_accession IS NULL RETURNING batch_idx",
        item_idx,
        first_accession,
        first_runs,
        BatchItemState.PENDING.value,
    )
    if batch_idx is None:
        return None
    return [item_idx] + [
        await insert_ena_import_batch_item(
            conn, batch_idx=batch_idx, ena_study_accession=accession, requested_run_accessions=runs
        )
        for accession, runs in rest
    ]


async def update_ena_import_batch_item_state(
    conn: asyncpg.Connection,
    *,
    item_idx: int,
    state: str,
    failure_reason: str | None = None,
) -> None:
    """Set an item's state and failure_reason (NULL unless passed)."""
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item SET state = $2, failure_reason = $3 WHERE idx = $1",
        item_idx,
        state,
        failure_reason,
    )


async def update_ena_import_batch_item_study_created(
    conn: asyncpg.Connection, *, item_idx: int, study_idx: int
) -> None:
    """Record that this item created `study_idx`.

    Must commit with the study INSERT: an item interrupted between the two would
    leave a study no import is recorded as creating, refused on every re-import.
    """
    require_transaction(conn)
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item SET study_idx = $2, study_created = true"
        " WHERE idx = $1",
        item_idx,
        study_idx,
    )


async def update_ena_import_batch_item_registered(
    conn: asyncpg.Connection,
    *,
    item_idx: int,
    study_idx: int,
    ena_run_outcomes: list[dict[str, Any]],
) -> None:
    """Record a study's registration on its batch item, state -> 'registered'.

    Clears `download_work_ticket_idxs`: the driver re-collects them from the
    pools, so a re-drive drops a ticket it has since replaced. asyncpg has no
    default jsonb codec, so `ena_run_outcomes` is written as a string + `::jsonb`.
    """
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $2, study_idx = $3, ena_run_outcomes = $4::jsonb, failure_reason = NULL,"
        "     download_work_ticket_idxs = '{}'"
        " WHERE idx = $1",
        item_idx,
        BatchItemState.REGISTERED.value,
        study_idx,
        json.dumps(ena_run_outcomes),
    )


async def update_ena_import_batch_item_run_outcomes(
    conn: asyncpg.Connection,
    *,
    item_idx: int,
    study_idx: int,
    ena_run_outcomes: list[dict[str, Any]],
) -> None:
    """Record per-run outcomes on an item without changing its state, so a
    flag already committed stays visible if the item later fails."""
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET study_idx = $2, ena_run_outcomes = $3::jsonb"
        " WHERE idx = $1",
        item_idx,
        study_idx,
        json.dumps(ena_run_outcomes),
    )


async def append_ena_import_batch_item_download_ticket(
    conn: asyncpg.Connection, *, item_idx: int, ticket_idx: int
) -> None:
    """Append `ticket_idx` to the item's download_work_ticket_idxs if absent.

    The CASE/ANY guard makes this idempotent -- a re-drive that reuses an
    existing ticket does not duplicate the idx.
    """
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET download_work_ticket_idxs = CASE"
        "   WHEN $2 = ANY(download_work_ticket_idxs) THEN download_work_ticket_idxs"
        "   ELSE array_append(download_work_ticket_idxs, $2) END"
        " WHERE idx = $1",
        item_idx,
        ticket_idx,
    )


async def ena_import_created_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, study_idx: int
) -> bool:
    """True iff some qiita.ena_import_batch_item created `study_idx`.

    A batch deleted after its import (CASCADE) takes its items' rows with it,
    so this reads False again for a study whose creating item no longer exists.
    """
    return await pool_or_conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.ena_import_batch_item"
        " WHERE study_idx = $1 AND study_created)",
        study_idx,
    )


async def fetch_sequenced_pool_download_states(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequencing_run_idx: int,
    action_id: str,
    action_version: str,
) -> list[asyncpg.Record]:
    """Every sequenced_pool on `sequencing_run_idx`, oldest first, with
    `has_sequenced_sample` (any active, non-ENA-flagged one) and its latest
    ticket for the action (`work_ticket_idx` / `work_ticket_state`, NULL when
    it has none; `ena_run_accessions` is its run restriction, NULL when
    unrestricted) and `has_completed_ticket` (any ticket of the action ever
    completed, not just the latest). A pool whose only runs are ENA-flagged
    reads as having none, so a re-import does not submit or reuse a download ticket against it."""
    return await pool_or_conn.fetch(
        "SELECT sp.idx AS sequenced_pool_idx,"
        "       EXISTS (SELECT 1 FROM qiita.sequenced_sample ss"
        "               JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        "               WHERE ss.sequenced_pool_idx = sp.idx"
        f"                 AND {ACTIVE_ROSTER_ROW})"
        "         AS has_sequenced_sample,"
        "       EXISTS (SELECT 1 FROM qiita.work_ticket c"
        "               WHERE c.action_id = $2 AND c.action_version = $3"
        "                 AND c.sequenced_pool_idx = sp.idx"
        "                 AND c.state = $4::qiita.work_ticket_state)"
        "         AS has_completed_ticket,"
        "       wt.work_ticket_idx, wt.state::text AS work_ticket_state,"
        f"       {_RUN_RESTRICTION} AS {ENA_RUN_ACCESSIONS_KEY}"
        " FROM qiita.sequenced_pool sp"
        " LEFT JOIN LATERAL ("
        "   SELECT work_ticket_idx, state, action_context FROM qiita.work_ticket"
        "   WHERE action_id = $2 AND action_version = $3 AND sequenced_pool_idx = sp.idx"
        "   ORDER BY work_ticket_idx DESC LIMIT 1"
        " ) wt ON true"
        " WHERE sp.sequencing_run_idx = $1"
        " ORDER BY sp.idx",
        sequencing_run_idx,
        action_id,
        action_version,
        WorkTicketState.COMPLETED.value,
    )


async def fetch_runs_needing_download(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, sequenced_sample_idxs: list[int]
) -> dict[int, list[str]]:
    """`sequenced_pool_idx -> run accessions` for the active, non-ENA-flagged
    `sequenced_sample_idxs` with no registered reads whose download failure, if any, is
    `retriable`, sorted."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.sequenced_pool_idx, ss.ena_run_accession"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.idx = ANY($1::bigint[])"
        f"   AND {ACTIVE_ROSTER_ROW}"
        "   AND (ss.download_failure_type IS NULL"
        "        OR ss.download_failure_type = $2::qiita.failure_type)"
        f"   AND {_NO_REGISTERED_READS}"
        " ORDER BY ss.ena_run_accession",
        sequenced_sample_idxs,
        FailureType.RETRIABLE.value,
    )
    needed: dict[int, list[str]] = {}
    for r in rows:
        needed.setdefault(r["sequenced_pool_idx"], []).append(r["ena_run_accession"])
    return needed


class FailedDownload(BaseModel):
    ena_run_accession: str
    reason: str
    failure_type: FailureType


async def fetch_failed_downloads(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, run_accessions: list[str]
) -> dict[str, FailedDownload]:
    """`run_accession -> FailedDownload` for the runs with a recorded download
    failure and no stored reads."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.ena_run_accession, ss.download_failure_reason AS reason,"
        "       ss.download_failure_type AS failure_type"
        " FROM qiita.sequenced_sample ss"
        " WHERE ss.ena_run_accession = ANY($1::text[])"
        "   AND ss.download_failure_type IS NOT NULL"
        f"   AND {_NO_STORED_READS}",
        run_accessions,
    )
    failed = (FailedDownload.model_validate(dict(r)) for r in rows)
    return {f.ena_run_accession: f for f in failed}


async def fetch_download_sources(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, run_accessions: list[str]
) -> dict[str, tuple[DownloadSource, IntegrityCheck]]:
    """`run_accession -> (download_source, integrity_check)` for the runs with stored
    reads whose source was recorded."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.ena_run_accession, ss.download_source, ss.download_integrity_check"
        " FROM qiita.sequenced_sample ss"
        " WHERE ss.ena_run_accession = ANY($1::text[])"
        "   AND ss.download_source IS NOT NULL"
        f"   AND NOT {_NO_STORED_READS}",
        run_accessions,
    )
    return {
        r["ena_run_accession"]: (
            DownloadSource(r["download_source"]),
            IntegrityCheck(r["download_integrity_check"]),
        )
        for r in rows
    }


async def fetch_partial_download_counts(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, ticket_idxs: list[int]
) -> dict[int, tuple[int, int | None]]:
    """`ticket_idx -> (failed runs, newest batch_idx or None)` for the tickets among
    `ticket_idxs` that are their pool's newest completed one for the action, any version,
    and whose pool has runs that failed with no stored reads."""
    rows = await pool_or_conn.fetch(
        "SELECT wt.work_ticket_idx, count(*) AS failed_runs,"
        "       (SELECT max(bi.batch_idx) FROM qiita.ena_import_batch_item bi"
        "         WHERE wt.work_ticket_idx = ANY(bi.download_work_ticket_idxs)) AS batch_idx"
        " FROM qiita.work_ticket wt"
        " JOIN qiita.sequenced_sample ss ON ss.sequenced_pool_idx = wt.sequenced_pool_idx"
        " WHERE wt.work_ticket_idx = ANY($1::bigint[])"
        "   AND wt.state = $2::qiita.work_ticket_state"
        "   AND wt.work_ticket_idx = (SELECT max(w2.work_ticket_idx) FROM qiita.work_ticket w2"
        "        WHERE w2.action_id = wt.action_id AND w2.state = wt.state"
        "          AND w2.sequenced_pool_idx = wt.sequenced_pool_idx)"
        "   AND ss.download_failure_type IS NOT NULL"
        f"   AND {_NO_STORED_READS}"
        " GROUP BY wt.work_ticket_idx",
        ticket_idxs,
        WorkTicketState.COMPLETED.value,
    )
    return {r["work_ticket_idx"]: (r["failed_runs"], r["batch_idx"]) for r in rows}


async def fetch_download_source_counts(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, ticket_idxs: list[int]
) -> dict[int, dict[DownloadSource, int]]:
    """`ticket_idx -> {download_source: stored runs}` for the tickets among
    `ticket_idxs` that are their pool's newest completed one for the action, as
    `fetch_partial_download_counts` picks them, counting the pool's stored runs whose
    source was recorded. Sources come in `DownloadSource` order."""
    rows = await pool_or_conn.fetch(
        "SELECT wt.work_ticket_idx, ss.download_source, count(*) AS runs"
        " FROM qiita.work_ticket wt"
        " JOIN qiita.sequenced_sample ss ON ss.sequenced_pool_idx = wt.sequenced_pool_idx"
        " WHERE wt.work_ticket_idx = ANY($1::bigint[])"
        "   AND wt.state = $2::qiita.work_ticket_state"
        "   AND wt.work_ticket_idx = (SELECT max(w2.work_ticket_idx) FROM qiita.work_ticket w2"
        "        WHERE w2.action_id = wt.action_id AND w2.state = wt.state"
        "          AND w2.sequenced_pool_idx = wt.sequenced_pool_idx)"
        "   AND ss.download_source IS NOT NULL"
        f"   AND NOT {_NO_STORED_READS}"
        " GROUP BY wt.work_ticket_idx, ss.download_source",
        ticket_idxs,
        WorkTicketState.COMPLETED.value,
    )
    order = list(DownloadSource)
    counts: dict[int, dict[DownloadSource, int]] = {}
    for r in sorted(rows, key=lambda r: order.index(DownloadSource(r["download_source"]))):
        counts.setdefault(r["work_ticket_idx"], {})[DownloadSource(r["download_source"])] = r[
            "runs"
        ]
    return counts


async def fetch_pool_latest_download_ticket(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    action_id: str,
    action_version: str,
) -> asyncpg.Record | None:
    """One pool's newest ticket for the action (`work_ticket_idx` /
    `work_ticket_state` / `ena_run_accessions`), or None if it has none -- the
    single-pool sibling of `fetch_sequenced_pool_download_states`'s run-wide LATERAL join."""
    return await pool_or_conn.fetchrow(
        "SELECT wt.work_ticket_idx, wt.state::text AS work_ticket_state,"
        f"      {_RUN_RESTRICTION} AS {ENA_RUN_ACCESSIONS_KEY}"
        " FROM qiita.work_ticket wt"
        " WHERE wt.action_id = $2 AND wt.action_version = $3 AND wt.sequenced_pool_idx = $1"
        " ORDER BY wt.work_ticket_idx DESC LIMIT 1",
        sequenced_pool_idx,
        action_id,
        action_version,
    )


async def fetch_inflight_ena_import_batch_items(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
) -> list[asyncpg.Record]:
    """Every ena_import_batch_item row still pending/resolving/registered, with
    its batch's submitting principal, ordered by (batch_idx, idx)."""
    return await pool_or_conn.fetch(
        "SELECT bi.idx, bi.ena_study_accession, bi.requested_run_accessions, bi.batch_idx,"
        "       b.submitted_by_principal_idx"
        " FROM qiita.ena_import_batch_item bi"
        " JOIN qiita.ena_import_batch b ON b.idx = bi.batch_idx"
        " WHERE bi.state = ANY($1::text[])"
        " ORDER BY bi.batch_idx, bi.idx",
        [
            BatchItemState.PENDING.value,
            BatchItemState.RESOLVING.value,
            BatchItemState.REGISTERED.value,
        ],
    )


async def ena_import_batch_exists(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, batch_idx: int
) -> bool:
    """True iff qiita.ena_import_batch has a row with the given idx."""
    return (
        await pool_or_conn.fetchval(
            "SELECT 1 FROM qiita.ena_import_batch WHERE idx = $1", batch_idx
        )
        is not None
    )


async def fetch_ena_import_batches(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    submitted_by_principal_idx: int | None,
    since: datetime | None,
    limit: int,
) -> list[asyncpg.Record]:
    """The newest `limit` batches by idx, optionally of one principal and created at or
    after `since`."""
    conditions: list[str] = []
    args: list[Any] = []
    if submitted_by_principal_idx is not None:
        args.append(submitted_by_principal_idx)
        conditions.append(f"submitted_by_principal_idx = ${len(args)}")
    if since is not None:
        args.append(since)
        conditions.append(f"created_at >= ${len(args)}")
    where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
    args.append(limit)
    return await pool_or_conn.fetch(
        "SELECT idx AS ena_import_batch_idx, created_at"
        " FROM qiita.ena_import_batch"
        f"{where} ORDER BY idx DESC LIMIT ${len(args)}",
        *args,
    )


async def fetch_ena_import_batch_items(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, batch_idx: int
) -> list[asyncpg.Record]:
    """All qiita.ena_import_batch_item rows for `batch_idx`, ordered by idx."""
    return await pool_or_conn.fetch(
        "SELECT idx, ena_study_accession, requested_run_accessions, state, failure_reason,"
        "       study_idx, download_work_ticket_idxs, ena_run_outcomes"
        " FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1"
        " ORDER BY idx",
        batch_idx,
    )


async def fetch_work_ticket_states_for_idxs(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, ticket_idxs: list[int]
) -> list[asyncpg.Record]:
    """(work_ticket_idx, state) rows for the given qiita.work_ticket idxs."""
    return await pool_or_conn.fetch(
        "SELECT work_ticket_idx, state FROM qiita.work_ticket"
        " WHERE work_ticket_idx = ANY($1::bigint[])",
        ticket_idxs,
    )

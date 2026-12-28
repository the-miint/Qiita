"""Repository functions for the qiita.sequencing_run and qiita.sequenced_pool tables.

Direct functions cover the run-level row and the per-pool row that attaches
to it. Subtype-level rows for individual sequenced samples, the run-scoped
sequenced_sample idx read, and the composer that ties the whole
sequencing-ingestion chain together live in the sibling sequenced_sample
module.

Write functions take an asyncpg.Connection as their first positional
argument, never acquire their own connection, and never open their own
top-level transaction; the caller controls transaction scope so multiple
calls compose atomically on one connection. Read functions accept either
a pool or a connection so they compose inside an open transaction or
stand alone.
"""

import json
from datetime import datetime
from typing import Any

import asyncpg
from qiita_common.actions import (
    BLOCK_MASK_ACTION_ID,
    PER_SAMPLE_INGEST_ACTION_IDS,
    PER_SAMPLE_MASK_ACTION_IDS,
    POOL_DEMUX_ACTION_IDS,
    POOL_MEMBERSHIP_INGEST_ACTION_IDS,
    READ_MASK_ACTION_ID,
)
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    Platform,
    WorkTicketState,
    check_legacy_idx,
)
from qiita_common.qc_metrics import DATA_TYPE_THRESHOLD_KINDS, DataTypeThresholdKind

from . import INT4_MASK, require_transaction
from ._sample_helpers import TransientWriteRaceError
from .block import MASK_SAMPLE_COMPLETED, MASK_SAMPLE_INVALIDATED, MASK_SAMPLE_PENDING
from .sequenced_sample import ACTIVE_POOL_SAMPLE, newest_ingest_record_sql

# Amplicon sequenced_samples are not expected to be host-masked (workflows/amplicon
# denoises the raw reads), so completion stops at ingest for them.
INGEST_ONLY_PREP_PROTOCOLS = frozenset(
    name
    for name, kind in DATA_TYPE_THRESHOLD_KINDS.items()
    if kind is DataTypeThresholdKind.AMPLICON
)


class PayloadMismatch(Exception):
    """Raised by a find-or-create repo function when an existing row's natural
    key matches but a supplied non-None field disagrees with the stored value.

    The route layer maps this to 409 with a structured detail carrying the
    field name, the existing value, and the supplied value so the operator
    (or the CLI) can fix the request and retry.
    """

    def __init__(self, field: str, existing_value: Any, supplied_value: Any) -> None:
        super().__init__(
            f"existing {field} differs from supplied value: "
            f"existing={existing_value!r}, supplied={supplied_value!r}"
        )
        self.field = field
        self.existing_value = existing_value
        self.supplied_value = supplied_value


# pg_advisory_xact_lock(class, key) class for sequencing_run pool writes vs the
# download-roster read; allocated in repositories/__init__'s registry, distinct
# from fanout_dispatch's.
POOL_RESOLVE_LOCK_CLASS = 0x0E4A_0001

# Default wait on POOL_RESOLVE_LOCK_CLASS for background waiters (the
# registration composer, the runner's roster read) that hold no HTTP client
# open. Deliberately chosen, not inherited: get_pool's 10s command_timeout
# would bound the wait instead, and the registration side holds the lock for
# its whole study transaction (~27ms per run measured, so 10s crosses at a
# few hundred runs) — a size at which every roster read fails on first
# attempt. A waiter that times out raises TimeoutError: the runner classifies
# that as transient (FAILED/RETRIABLE, healed by a `/run` redrive) and
# registration folds it into the accession's failure. Same reasoning as
# actions/library.py's SET LOCAL lock_timeout. 90s covers thousands of runs
# at the measured rate. A caller holding an HTTP client's own wait budget
# passes its own `timeout` instead of inheriting this one.
POOL_LOCK_WAIT_TIMEOUT_S = 90.0


async def lock_sequencing_run(
    conn: asyncpg.Connection, *, sequencing_run_idx: int, timeout: float | None = None
) -> None:
    """Take the sequencing_run pool-write advisory lock (held to transaction commit).

    Four holders take this key: `ena_import.registration` from pool
    resolution until its runs commit, `routes.sequenced_sample`'s native
    insert and run-accession PATCH around their own writes, and
    `runner._read_ingest._stage_ena_run_roster` across the roster read it
    does once at dispatch. Whichever writer lands first, the roster read
    waits behind it and so either sees a covering download ticket and is
    kept out of that pool, or commits before the read starts and is picked
    up by it: a run, a native sample or a run-accession change can no longer
    land in a pool whose ticket has already read the roster.

    Requires a wrapping transaction — in autocommit the lock is released with
    the statement, silently protecting nothing. Waits at most `timeout`
    seconds for a competing holder; `timeout=None` resolves to
    `POOL_LOCK_WAIT_TIMEOUT_S`, read here rather than defaulted on the
    signature so a caller that leaves it unset always sees the current
    value."""
    require_transaction(conn)
    wait_timeout = POOL_LOCK_WAIT_TIMEOUT_S if timeout is None else timeout
    await conn.execute(
        "SELECT pg_advisory_xact_lock($1, $2)",
        POOL_RESOLVE_LOCK_CLASS,
        sequencing_run_idx & INT4_MASK,
        timeout=wait_timeout,
    )


async def insert_sequencing_run(
    conn: asyncpg.Connection,
    *,
    instrument_run_id: str,
    platform: Platform,
    created_by_idx: int,
    instrument_model: str | None = None,
    instrument_serial: str | None = None,
    run_performed_at: datetime | None = None,
    extra_metadata: dict[str, Any] | None = None,
) -> tuple[int, bool]:
    """Find-or-create a row in qiita.sequencing_run keyed on instrument_run_id.

    Returns ``(idx, created)``. ``created=True`` means a new row was minted;
    ``created=False`` means the existing row was reused after every supplied
    non-None field matched its stored value. The route uses ``created`` to
    pick HTTP 201 vs 200.

    Exposes every column the caller may legitimately set on a fresh row: the
    instrument-assigned id, the platform enum, the optional model / serial /
    performed-at metadata, and the free-form extra_metadata JSONB. Retirement
    and audit-timestamp columns are populated by triggers, defaults, or
    schema CHECKs and are not parameters of this function.

    Raises:
      PayloadMismatch: a row with this instrument_run_id exists but a
        supplied non-None field disagrees with the stored value. Carries
        the field name and both values for the route's 409 detail.
      asyncpg.PostgresError: other constraint failures (e.g., a malformed
        platform value reaching the ENUM cast).
    """
    # INSERT ... ON CONFLICT DO NOTHING returns NULL on collision; we then
    # SELECT the existing row and compare the supplied non-None fields. A
    # null-supplied field is treated as "caller didn't override" and is not
    # compared, so retrying a previous CLI invocation with the same minimal
    # args (no instrument_model the second time) still converges on 200.
    inserted_idx = await conn.fetchval(
        "INSERT INTO qiita.sequencing_run ("
        "    instrument_run_id, platform, instrument_model, instrument_serial,"
        "    run_performed_at, extra_metadata, created_by_idx"
        ") VALUES ($1, $2::qiita.platform, $3, $4, $5, $6::jsonb, $7)"
        " ON CONFLICT (instrument_run_id) DO NOTHING"
        " RETURNING idx",
        instrument_run_id,
        platform,
        instrument_model,
        instrument_serial,
        run_performed_at,
        _encode_jsonb(extra_metadata),
        created_by_idx,
    )
    if inserted_idx is not None:
        return (inserted_idx, True)

    # Existing row matched the unique key; fetch it for payload comparison.
    existing = await conn.fetchrow(
        "SELECT idx, instrument_run_id, platform, instrument_model,"
        " instrument_serial, run_performed_at, extra_metadata"
        " FROM qiita.sequencing_run WHERE instrument_run_id = $1",
        instrument_run_id,
    )
    if existing is None:
        # The ON CONFLICT path was taken but no row is visible — a race
        # window where another transaction's row was rolled back between
        # the INSERT attempt and our SELECT, or row visibility under a
        # surprising isolation level. Re-raise as an opaque error rather
        # than silently looping; the caller can retry.
        raise asyncpg.PostgresError(
            f"find-or-create on sequencing_run({instrument_run_id!r}) collided"
            " on insert but the existing row is not visible"
        )

    _assert_field_matches(
        "platform",
        existing["platform"],
        platform,
    )
    _assert_field_matches(
        "instrument_model",
        existing["instrument_model"],
        instrument_model,
    )
    _assert_field_matches(
        "instrument_serial",
        existing["instrument_serial"],
        instrument_serial,
    )
    _assert_field_matches(
        "run_performed_at",
        existing["run_performed_at"],
        run_performed_at,
    )
    _assert_jsonb_matches(
        "extra_metadata",
        existing["extra_metadata"],
        extra_metadata,
    )
    return (existing["idx"], False)


def _assert_field_matches(field: str, existing_value: Any, supplied_value: Any) -> None:
    """Reject the find-or-create read-through when a non-None supplied value
    disagrees with what's stored. Supplied None is treated as 'caller didn't
    override' and is not compared."""
    if supplied_value is None:
        return
    if existing_value != supplied_value:
        raise PayloadMismatch(field, existing_value, supplied_value)


def _assert_jsonb_matches(
    field: str, existing_raw: str | None, supplied_value: dict[str, Any] | None
) -> None:
    """JSONB equality. Postgres returns JSONB as a string via asyncpg's
    default codec, so we json.loads the stored value back into a dict and
    compare with the supplied dict — Python dict equality is itself
    order-insensitive, so key-order differences in the stored JSON don't
    produce a spurious mismatch."""
    if supplied_value is None:
        return
    existing_value = json.loads(existing_raw) if existing_raw is not None else None
    if existing_value != supplied_value:
        raise PayloadMismatch(field, existing_value, supplied_value)


async def fetch_sequencing_run(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequencing_run_idx: int,
) -> asyncpg.Record | None:
    """Return the qiita.sequencing_run row for the given idx, or None on miss.

    Selects the caller-visible column set on the row so the route's
    row-to-response shaping has a single source of truth. Accepts either
    a pool or a connection so the helper composes inside an open
    transaction or stands alone.
    """
    # Single-row fetch of the caller-visible column set by idx.
    return await pool_or_conn.fetchrow(
        "SELECT idx, instrument_run_id, platform, instrument_model,"
        " instrument_serial, run_performed_at, extra_metadata,"
        " created_by_idx, created_at,"
        " retired, retired_by_idx, retired_at, retire_reason"
        " FROM qiita.sequencing_run WHERE idx = $1",
        sequencing_run_idx,
    )


# same-pattern-ok: per-entity guarded natural-key fetcher, matches study/biosample convention
async def fetch_sequencing_run_idxs_by_instrument_run_id(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    values: list[str],
) -> dict[str, int]:
    """Return `{instrument_run_id: sequencing_run_idx}` for every value in
    `values` that resolves to a qiita.sequencing_run row. Values absent from
    the table are omitted from the returned map.

    instrument_run_id is UNIQUE across all rows, so each key maps to at most
    one idx. Retired runs resolve too: the row's `retired` flag is disclosed
    on the by-idx read, so resolution and disclosure see the same rows.
    """
    if not values:
        return {}
    rows = await pool_or_conn.fetch(
        "SELECT idx, instrument_run_id FROM qiita.sequencing_run"
        " WHERE instrument_run_id = ANY($1::text[])",
        values,
    )
    return {r["instrument_run_id"]: r["idx"] for r in rows}


async def fetch_sequencing_run_created_by(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequencing_run_idx: int,
) -> int | None:
    """Return only `created_by_idx` for the run; None on miss. Narrow
    SELECT for the caller-ownership guard, which would otherwise pull
    every column (notably the JSONB extra_metadata) just to read one int."""
    return await pool_or_conn.fetchval(
        "SELECT created_by_idx FROM qiita.sequencing_run WHERE idx = $1",
        sequencing_run_idx,
    )


async def fetch_sequencing_run_platform(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequencing_run_idx: int,
) -> Platform | None:
    """Return only `platform` for the run; None on miss.

    Narrow SELECT, for the same reason as fetch_sequencing_run_created_by: the
    pool roster needs the run's platform to resolve host filtering, and pulling
    every column (notably the JSONB extra_metadata) to read one enum is waste on
    a route that already fans out over hundreds of samples.

    asyncpg hands the qiita.platform column back as a plain str; coerce so the
    caller gets the enum its signature asks for.
    """
    platform = await pool_or_conn.fetchval(
        "SELECT platform FROM qiita.sequencing_run WHERE idx = $1",
        sequencing_run_idx,
    )
    return Platform(platform) if platform is not None else None


async def insert_sequenced_pool(
    conn: asyncpg.Connection,
    *,
    sequencing_run_idx: int,
    run_preflight_blob: bytes | None = None,
    run_preflight_filename: str | None = None,
    created_by_idx: int,
    extra_metadata: dict[str, Any] | None = None,
    idx: int | None = None,
) -> tuple[int, bool]:
    """Find-or-create a row in qiita.sequenced_pool keyed on the preflight
    *content* — ``(sequencing_run_idx, run_preflight_sha256)`` via the partial
    unique index ``sequenced_pool_one_per_run_and_hash`` — so re-uploading the
    same preflight bytes under any filename resolves to the same pool.
    ``run_preflight_sha256`` is a STORED generated column (``sha256`` of the
    blob, computed in-DB); the caller never supplies it.

    Returns ``(idx, created)``. ``created=True`` means a new row was minted;
    ``created=False`` means the existing same-content row was reused after a
    JSON-canonical extra_metadata comparison succeeded.

    The no-preflight case (both blob and filename NULL) is outside the
    partial index's predicate, so with a minted idx the insert always succeeds and
    returns ``(new_idx, True)``. With an explicit ``idx`` and no preflight the idx
    itself is the key a retry matches on (`_find_or_create_preflightless_pool_at_idx`).
    The schema CHECK ``sequenced_pool_run_preflight_pair_consistent`` enforces that
    blob and filename are co-populated.

    The ``sequenced_pool_one_per_run_and_filename`` index is retained as an
    independent, permanent uniqueness rule: an INSERT of a *different* preflight
    that reuses an existing filename within the run trips that index (not the
    content index this ON CONFLICT targets) and is surfaced as a PayloadMismatch
    409 by design — two distinct pools in a run must differ in both content and
    filename. The server cannot tell a second pool that happens to share a filename
    from the same pool resubmitted with changed bytes, so the 409 names the remedy
    for each: rename for the first, resubmit the original bytes for the second.
    (Same content + same filename is the
    idempotent-retry case: the content ON CONFLICT reuses the row, so the
    filename collision never surfaces. This relies on Postgres evaluating the
    ON CONFLICT arbiter — the content index — before inserting into any
    non-arbiter unique index, so DO NOTHING fires before the filename index can
    raise. Keep the content index as the ON CONFLICT target if you touch this.)

    ``idx=None`` mints the idx from the identity. An explicit ``idx`` must lie in
    the band reserved below LEGACY_IDX_RESERVED_CEILING (see ``check_legacy_idx``).
    A same-content pool
    that already exists at a different idx is a PayloadMismatch, so a reuse never
    answers a different idx than the one asked for.

    Raises:
      ValueError: an explicit ``idx`` outside the reserved band.
      PayloadMismatch: a same-content row exists but extra_metadata disagrees, or
        it sits at a different idx than the explicit one, or the filename collides
        with a different-content pool; for an explicit ``idx`` with no preflight,
        the row at that idx is on another run, carries a preflight, or disagrees on
        extra_metadata.
      asyncpg.UniqueViolationError: an explicit ``idx`` already in use
        (``sequenced_pool_pkey``).
      asyncpg.ForeignKeyViolationError: bad sequencing_run_idx.
      asyncpg.CheckViolationError: half-populated preflight pair.
      TransientWriteRaceError: the row the insert collided with was deleted before
        the follow-up read found it; the identical call can be retried.
      asyncpg.PostgresError: other constraint failures.
    """
    check_legacy_idx("sequenced_pool", idx)
    columns = (
        "sequencing_run_idx, run_preflight_blob, run_preflight_filename,"
        " extra_metadata, created_by_idx"
    )
    values = "$1, $2, $3, $4::jsonb, $5"
    if idx is None:
        insert = f"INSERT INTO qiita.sequenced_pool ({columns}) VALUES ({values})"
        idx_args: tuple[int, ...] = ()
    else:
        # idx is GENERATED ALWAYS, so an explicit value needs OVERRIDING SYSTEM VALUE.
        insert = (
            f"INSERT INTO qiita.sequenced_pool (idx, {columns}) OVERRIDING SYSTEM VALUE"
            f" VALUES ($6, {values})"
        )
        idx_args = (idx,)
    if idx is not None and run_preflight_blob is None:
        return await _find_or_create_preflightless_pool_at_idx(
            conn,
            insert,
            (sequencing_run_idx, None, None, _encode_jsonb(extra_metadata), created_by_idx, idx),
            sequencing_run_idx=sequencing_run_idx,
            extra_metadata=extra_metadata,
            idx=idx,
        )
    try:
        inserted_idx = await conn.fetchval(
            insert + " ON CONFLICT (sequencing_run_idx, run_preflight_sha256)"
            "   WHERE run_preflight_sha256 IS NOT NULL"
            " DO NOTHING"
            " RETURNING idx",
            sequencing_run_idx,
            run_preflight_blob,
            run_preflight_filename,
            _encode_jsonb(extra_metadata),
            created_by_idx,
            *idx_args,
        )
    except asyncpg.UniqueViolationError as exc:
        # The content index this ON CONFLICT targets did not fire, but the
        # (permanent) filename index did — same run + same filename + different
        # content. By design that is a 409, not a new pool: distinct pools must
        # differ in both content and filename. Map it to a clear PayloadMismatch
        # 409 instead of a raw 500.
        if exc.constraint_name == "sequenced_pool_one_per_run_and_filename":
            raise PayloadMismatch(
                "run_preflight_filename",
                f"<a pool in this run already uses filename "
                f"{run_preflight_filename!r} with different contents. Resubmitting "
                f"that same pool: submit the file exactly as it was first submitted. "
                f"A separate pool: give this pre-flight file a different name>",
                run_preflight_filename,
            ) from exc
        raise
    if inserted_idx is not None:
        return (inserted_idx, True)

    # Content collision: a pool with byte-identical preflight already exists in
    # this run. Fetch it to reconcile extra_metadata (a same-content re-POST may
    # still disagree on the JSON sidecar).
    existing = await conn.fetchrow(
        "SELECT idx, extra_metadata"
        " FROM qiita.sequenced_pool"
        " WHERE sequencing_run_idx = $1 AND run_preflight_sha256 = sha256($2)",
        sequencing_run_idx,
        run_preflight_blob,
    )
    if existing is None:
        raise TransientWriteRaceError(
            row_label="sequenced_pool",
            slot_summary=f"sequencing_run_idx={sequencing_run_idx}, <pre-flight content hash>",
        )

    _assert_jsonb_matches(
        "extra_metadata",
        existing["extra_metadata"],
        extra_metadata,
    )
    if idx is not None and existing["idx"] != idx:
        raise PayloadMismatch("sequenced_pool_idx", existing["idx"], idx)
    return (existing["idx"], False)


async def _find_or_create_preflightless_pool_at_idx(
    conn: asyncpg.Connection,
    insert: str,
    args: tuple[Any, ...],
    *,
    sequencing_run_idx: int,
    extra_metadata: dict[str, Any] | None,
    idx: int,
) -> tuple[int, bool]:
    """Find-or-create a pool with no preflight at an explicit legacy idx, keyed on the
    idx. A retry of the same create reuses the row: same run, no preflight, and
    extra_metadata that matches when the retry sends one. A row at the idx that is
    on another run or carries a preflight is a different pool, a PayloadMismatch."""
    inserted_idx = await conn.fetchval(
        insert + " ON CONFLICT (idx) DO NOTHING RETURNING idx", *args
    )
    if inserted_idx is not None:
        return (inserted_idx, True)
    existing = await conn.fetchrow(
        "SELECT sequencing_run_idx, run_preflight_sha256 IS NOT NULL AS has_preflight,"
        " extra_metadata FROM qiita.sequenced_pool WHERE idx = $1",
        idx,
    )
    if existing is None:
        raise TransientWriteRaceError(
            row_label="sequenced_pool", slot_summary=f"sequenced_pool_idx={idx}"
        )
    if existing["sequencing_run_idx"] != sequencing_run_idx:
        raise PayloadMismatch(
            "sequencing_run_idx", existing["sequencing_run_idx"], sequencing_run_idx
        )
    if existing["has_preflight"]:
        raise PayloadMismatch("run_preflight_blob", "<a pre-flight>", None)
    _assert_jsonb_matches("extra_metadata", existing["extra_metadata"], extra_metadata)
    return (idx, False)


async def fetch_sequenced_pool(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> asyncpg.Record | None:
    """Return the qiita.sequenced_pool row for the given idx, or None on miss.

    The guard / byte-compare fetch: it pulls the BYTEA `run_preflight_blob` so
    callers can round-trip it, and backs `require_sequenced_pool_in_run`. The
    GET read surface (SequencedPoolResponse) shapes from
    `fetch_sequenced_pool_read_metrics` instead — that one omits the blob and
    adds the read-metric rollup. Accepts either a pool or a connection so the
    helper composes inside an open transaction or stands alone.
    """
    # The BYTEA blob is returned as-is so callers can byte-compare round-trips.
    return await pool_or_conn.fetchrow(
        "SELECT idx, sequencing_run_idx, run_preflight_blob, run_preflight_filename,"
        " extra_metadata, created_by_idx, created_at"
        " FROM qiita.sequenced_pool WHERE idx = $1",
        sequenced_pool_idx,
    )


async def list_sequenced_pools(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequencing_run_idx: int,
    *,
    limit: int,
) -> list[asyncpg.Record]:
    """The pools of one run, ascending by idx, at most `limit` rows.

    Stored columns only — no read-metric rollup. `fetch_sequenced_pool_read_metrics`
    aggregates over every constituent sequenced_sample, so running it per row would
    make a list of a run's pools cost a scan of the run's samples; the single-pool
    read carries it for the one pool a caller picks out of this list.

    The BYTEA `run_preflight_blob` is excluded, matching the single-pool read: only
    the filename crosses the wire.

    Unfiltered by caller — the route gates on the RUN (a caller who may see the run
    may see which pools are on it), so there is no per-pool narrowing to apply here.
    """
    return await pool_or_conn.fetch(
        "SELECT idx AS sequenced_pool_idx, sequencing_run_idx, run_preflight_filename,"
        " extra_metadata, created_by_idx, created_at"
        " FROM qiita.sequenced_pool WHERE sequencing_run_idx = $1"
        " ORDER BY idx LIMIT $2",
        sequencing_run_idx,
        limit,
    )


# The compute-on-read read-metric aggregate column list — the SAME expressions
# for the pool rollup and the run-level rollup, factored here so the two report an
# IDENTICAL PoolReadMetrics shape and can never drift. Every aggregate references
# only the `ss`/`ps`/`bs` aliases (sequenced_sample / prep_sample / biosample),
# which both callers provide by the same LEFT-JOIN chain; the callers differ only
# in where the chain is rooted (a single pool vs. every pool in a run) and in the
# non-aggregate metadata columns the pool caller also selects. No leading/trailing
# comma so a caller splices it between its own SELECT list and FROM.
#
# Each aggregate carries `FILTER (WHERE ACTIVE_POOL_SAMPLE)`. The SUMs cast
# `::bigint` (SUM of BIGINT is NUMERIC in Postgres) so asyncpg hands back plain ints.
# The read-outcome breakdown partitions sample_count — count(ss.idx) (not count(*))
# so a zero-sample scope's LEFT-JOIN'd all-NULL phantom row contributes 0 to every
# bucket; "processed" = raw IS NOT NULL (the indicator samples_with_metrics counts),
# and among processed the split keys on quality_filtered (COALESCE NULL->0 so a
# processed-but-null count lands in zero_reads, keeping the three buckets summing to
# sample_count).
_READ_METRIC_AGGREGATE_COLUMNS = (
    f" SUM(ss.raw_read_count_r1r2) FILTER (WHERE {ACTIVE_POOL_SAMPLE})::bigint"
    "   AS raw_read_count_r1r2,"
    f" SUM(ss.biological_read_count_r1r2) FILTER (WHERE {ACTIVE_POOL_SAMPLE})::bigint"
    "   AS biological_read_count_r1r2,"
    f" SUM(ss.quality_filtered_read_count_r1r2) FILTER (WHERE {ACTIVE_POOL_SAMPLE})::bigint"
    "   AS quality_filtered_read_count_r1r2,"
    f" SUM(ss.spikein_read_count_r1r2) FILTER (WHERE {ACTIVE_POOL_SAMPLE})::bigint"
    "   AS spikein_read_count_r1r2,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}) AS sample_count,"
    f" count(ss.raw_read_count_r1r2) FILTER (WHERE {ACTIVE_POOL_SAMPLE})"
    "   AS samples_with_metrics,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND ss.raw_read_count_r1r2 IS NULL) AS samples_unprocessed,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND ss.raw_read_count_r1r2 IS NOT NULL"
    "   AND COALESCE(ss.quality_filtered_read_count_r1r2, 0) = 0) AS samples_zero_reads,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND ss.raw_read_count_r1r2 IS NOT NULL"
    "   AND COALESCE(ss.quality_filtered_read_count_r1r2, 0) > 0) AS samples_with_reads,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND bs.biosample_accession IS NOT NULL) AS samples_with_biosample_accession,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND bs.ena_sample_accession IS NOT NULL) AS samples_with_ena_sample_accession,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND ss.ena_experiment_accession IS NOT NULL) AS samples_with_ena_experiment_accession,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND ss.ena_run_accession IS NOT NULL) AS samples_with_ena_run_accession,"
    f" count(ss.idx) FILTER (WHERE {ACTIVE_POOL_SAMPLE}"
    "   AND bs.biosample_accession IS NOT NULL AND bs.ena_sample_accession IS NOT NULL"
    "   AND ss.ena_experiment_accession IS NOT NULL AND ss.ena_run_accession IS NOT NULL)"
    "   AS samples_fully_submitted_to_ena"
)

# The LEFT-JOIN chain sequenced_sample -> prep_sample -> biosample the aggregates
# above resolve their `ss`/`ps`/`bs` aliases against. LEFT joins so a scope with no
# samples keeps its anchor row (all-NULL ss/ps/bs -> NULL sums, 0 counts).
_READ_METRIC_SAMPLE_JOINS = (
    " LEFT JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
    " LEFT JOIN qiita.biosample bs ON bs.idx = ps.biosample_idx"
)


async def fetch_sequenced_pool_read_metrics(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> asyncpg.Record | None:
    """Return the pool's caller-visible metadata (minus the BYTEA preflight
    blob) plus the compute-on-read read-metric rollup, or None on a missing pool.

    The aggregate columns are the shared `_READ_METRIC_AGGREGATE_COLUMNS` (the same
    expressions the run-level rollup uses, so the two report an identical
    PoolReadMetrics shape). The passing fraction is recomputed from these sums in
    PoolReadMetrics — never a mean of per-sample fractions."""
    return await pool_or_conn.fetchrow(
        "SELECT sp.idx, sp.sequencing_run_idx, sp.run_preflight_filename,"
        " sp.extra_metadata, sp.created_by_idx, sp.created_at,"
        + _READ_METRIC_AGGREGATE_COLUMNS
        + " FROM qiita.sequenced_pool sp"
        " LEFT JOIN qiita.sequenced_sample ss ON ss.sequenced_pool_idx = sp.idx"
        + _READ_METRIC_SAMPLE_JOINS
        + " WHERE sp.idx = $1"
        " GROUP BY sp.idx, sp.sequencing_run_idx, sp.run_preflight_filename,"
        " sp.extra_metadata, sp.created_by_idx, sp.created_at",
        sequenced_pool_idx,
    )


async def fetch_sequencing_run_read_metrics(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequencing_run_idx: int,
) -> asyncpg.Record | None:
    """Return the run-level compute-on-read read-metric rollup — the same
    PoolReadMetrics shape as `fetch_sequenced_pool_read_metrics`, summed across
    every pool in the run — or None on a missing run.

    Same aggregate expressions (`_READ_METRIC_AGGREGATE_COLUMNS`), rooted at the
    run and walking run -> sequenced_pool -> sequenced_sample -> prep_sample ->
    biosample by LEFT joins, so a run with no samples reads as NULL sums / 0
    counts (its row is kept by the LEFT joins) rather than None. None is returned
    only for a run idx that does not exist. No pool metadata columns — the caller
    reads run metadata via `fetch_sequencing_run` and nests this under
    `read_metrics`."""
    return await pool_or_conn.fetchrow(
        "SELECT" + _READ_METRIC_AGGREGATE_COLUMNS + " FROM qiita.sequencing_run sr"
        " LEFT JOIN qiita.sequenced_pool sp ON sp.sequencing_run_idx = sr.idx"
        " LEFT JOIN qiita.sequenced_sample ss ON ss.sequenced_pool_idx = sp.idx"
        + _READ_METRIC_SAMPLE_JOINS
        + " WHERE sr.idx = $1"
        " GROUP BY sr.idx",
        sequencing_run_idx,
    )


async def fetch_sequenced_pool_sample_qc_reports(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> list[asyncpg.Record]:
    """Return one row per `ACTIVE_POOL_SAMPLE` sequenced_sample in the pool,
    carrying the two persisted QC-report JSONBs (raw / filtered), the
    prep_sample_idx, and the per-pool item id — the per-sample detail the merged
    pool QC report aggregates. The read-metric rollup counts the same set, so its
    `sample_count` and the length of this list agree on a fully-processed pool.
    Ordered by prep_sample_idx for a stable response. Returns `[]` for a pool with
    none; the caller still 404s a
    missing pool via require_sequenced_pool_in_run + the rollup fetch. asyncpg
    returns JSONB as text, so the caller decodes each blob."""
    return await pool_or_conn.fetch(
        "SELECT ss.prep_sample_idx, ss.sequenced_pool_item_id,"
        " ss.raw_qc_report, ss.filtered_qc_report"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        f" WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.prep_sample_idx",
        sequenced_pool_idx,
    )


async def fetch_sequenced_pool_completion(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
    *,
    reference_idx: int | None = None,
) -> asyncpg.Record:
    """Return the pool's completion rollup: counts of its non-retired
    sequenced_samples bucketed by ingest outcome and by masking outcome, and how
    many closed their last expected stage. Always returns one row (aggregate over
    zero rows is a single all-zero row), so a zero-sample / missing pool reads as
    all-zero counts — the caller still 404s a missing pool via
    require_sequenced_pool_in_run. (The demux stage is reported separately by
    fetch_sequenced_pool_demux_state.)

    Per-sample classification mirrors qiita_common.models.PoolCompletionStatus,
    which carries the bucket definitions and their precedence. The ingest buckets
    read each sample's newest ingest record (`newest_ingest_record_sql`); the rest
    of this docstring is about the masking buckets.

    **Gate and tickets are resolved by anti-join, forked from
    `mask_definition._MASKED_SAMPLE_CTE`** — read that comment for why the gate
    cannot simply replace the ticket arm. Four deliberate differences from it:

      1. `gate_covered` is a projected boolean consumed by one aggregate, not a
         WHERE that drops the ticket row. So the gate decides `completed` alone;
         a gate-covered ticket still supplies in_flight / no_data / failed /
         cancelled, which no gate row expresses.
      2. `mask_idx IS NOT NULL` gates only the uncovered-completed arm (see
         below), where the sibling applies it to its whole ticket set.
      3. No DISTINCT ON collapse — bool_or plus the bucket precedence does that
         work, over a set that spans several masks rather than one.
      4. A block arm, which the sibling has no need of.

    The sibling's measured argument for placing its anti-join before the sort
    does not transfer to a target-list EXISTS; this fork has not been measured.

    Sources:

      The gate (qiita.mask_sample) decides `completed` and `invalidated`. Only it
      can report a withdrawal — see `block.fetch_mask_sample_state`, which is
      where that contract lives.

      Work tickets supply in_flight / no_data / failed / cancelled, and
      `completed` for the (mask, sample) pairs the gate does not cover.

      A gate row still at `'pending'` marks work outstanding, but only when no
      terminal ticket state says what became of it — otherwise a permanently
      failed block would read as still coming.

    The uncovered-completed arm requires `mask_idx IS NOT NULL` (`qiita_common
    .actions` says why a maskless masking ticket is not a masking result). It is
    not applied to the other arms, where it would hide a queued re-mask that
    in_flight should report — before its step loop, the runner writes the column
    (`record_minted` for a minted mask, `_persist_mask_idx` for a consumed one) only
    at the PENDING/QUEUED → PROCESSING transition. That asymmetry only has an effect in
    the UNSCOPED form: when `reference_idx` is set, the ref_mask test drops every
    NULL-mask ticket from every arm, so the scoped form does hide a queued
    re-mask. A queued ticket names no mask and so cannot be attributed to a
    reference at all.

    Both sources span both masking paths; the block arm reaches its tickets
    through qiita.block_member, since a block ticket names no prep_sample
    (`qiita_common.actions`). Block progress is read from the ticket rather than
    from qiita.block.state because the other arms are ticket states and one
    source keeps the precedence comparable.

    `samples_not_submitted` is the residual: it counts whatever no other bucket
    claimed. That is ALMOST "no gate row and no masking ticket", and is exactly
    that for every state reachable through the current write paths — but it also
    absorbs a COMPLETED masking ticket carrying no mask_idx, the pre-mask-model
    fastq-to-parquet cohort that the per-sample gate backfill excluded for the
    same reason. A residual is used rather than a positive predicate so the
    buckets provably sum to `sample_count`.

    Counts the `ACTIVE_POOL_SAMPLE` sequenced_samples. Action ids are matched
    bare, never pinned to a version. The in-flight set is bound from
    NON_TERMINAL_WORK_TICKET_STATES; it appears only inside a bool_or in the
    target list, never in a WHERE, so no partial-index predicate depends on its
    spelling.

    `reference_idx` optionally scopes both sources to masks that used that host
    reference — as its rype OR its minimap2 reference, read from the mask's
    `params` JSONB. So a per-host-reference completion answers "masked against
    THIS reference?" instead of the reference-agnostic "masked at all?": a sample
    masked only against a DIFFERENT reference reads `not_submitted` here. None
    keeps the reference-agnostic behavior."""
    args = [
        sequenced_pool_idx,
        list(PER_SAMPLE_MASK_ACTION_IDS),
        BLOCK_MASK_ACTION_ID,
        reference_idx,
        list(NON_TERMINAL_WORK_TICKET_STATES),
        WorkTicketState.NO_DATA.value,
        WorkTicketState.FAILED.value,
        MASK_SAMPLE_COMPLETED,
        MASK_SAMPLE_INVALIDATED,
        WorkTicketState.COMPLETED.value,
        WorkTicketState.CANCELLED.value,
        MASK_SAMPLE_PENDING,
        list(INGEST_ONLY_PREP_PROTOCOLS),
    ]
    newest_ingest, newest_ingest_args = newest_ingest_record_sql(
        "SELECT prep_sample_idx FROM pool_sample",
        first_param=len(args) + 1,
        current_work_ticket_idx=None,
    )
    return await pool_or_conn.fetchrow(
        # The pool's active sample set, named once and reused to bound every CTE
        # below to this pool; without it the gate and ticket aggregates run over
        # every masking row in the database for a per-pool rollup.
        #
        # It bounds the value list, not the access path: qiita.mask_sample's PK
        # is (mask_idx, prep_sample_idx) and it carries no other index, so the
        # gate probe below is prep-sample-leading with nothing to seek on.
        # qiita.block_member has the converging index for the same PK shape
        # (block_member_prep_sample_idx); mask_sample would want the twin. Not
        # added here — this fork's plan has not been measured.
        "WITH pool_sample AS ("
        "  SELECT ss.prep_sample_idx, ss.download_failure_reason, pp.name AS prep_protocol"
        "  FROM qiita.sequenced_sample ss"
        "  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        "  JOIN qiita.prep_protocol pp ON pp.idx = ps.prep_protocol_idx"
        f"  WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}"
        "),"
        " ref_mask AS ("
        "  SELECT md.mask_idx FROM qiita.mask_definition md"
        "  WHERE (md.params->>'host_rype_reference_idx')::bigint = $4"
        "     OR (md.params->>'host_minimap2_reference_idx')::bigint = $4"
        "),"
        # One row per (sample, masking ticket), over both paths. `gate_covered`
        # is the anti-join: a pair the gate already speaks for is not re-decided
        # from its ticket. UNION ALL, not UNION — every consumer below is a
        # bool_or, so duplicate rows change nothing and a sort would cost.
        " sample_ticket AS ("
        "  SELECT wt.prep_sample_idx, wt.state, wt.mask_idx,"
        "    EXISTS (SELECT 1 FROM qiita.mask_sample ms0"
        "             WHERE ms0.mask_idx = wt.mask_idx"
        "               AND ms0.prep_sample_idx = wt.prep_sample_idx) AS gate_covered"
        "    FROM qiita.work_ticket wt"
        "   WHERE wt.prep_sample_idx IN (SELECT prep_sample_idx FROM pool_sample)"
        "     AND wt.action_id = ANY($2::text[])"
        "     AND ($4::bigint IS NULL OR wt.mask_idx IN (SELECT mask_idx FROM ref_mask))"
        "  UNION ALL"
        "  SELECT bm.prep_sample_idx, wt.state, wt.mask_idx,"
        "    EXISTS (SELECT 1 FROM qiita.mask_sample ms0"
        "             WHERE ms0.mask_idx = wt.mask_idx"
        "               AND ms0.prep_sample_idx = bm.prep_sample_idx) AS gate_covered"
        "    FROM qiita.work_ticket wt"
        "    JOIN qiita.block_member bm ON bm.block_idx = wt.block_idx"
        "   WHERE bm.prep_sample_idx IN (SELECT prep_sample_idx FROM pool_sample)"
        "     AND wt.action_id = $3"
        "     AND ($4::bigint IS NULL OR wt.mask_idx IN (SELECT mask_idx FROM ref_mask))"
        "),"
        # The gate, folded per sample across every mask in scope: a sample masked
        # under two masks is completed if EITHER produced a usable pass-set.
        " sample_gate AS ("
        "  SELECT ms.prep_sample_idx,"
        "    bool_or(ms.state = $8) AS gate_completed,"
        "    bool_or(ms.state = $9) AS gate_invalidated,"
        "    bool_or(ms.state = $12) AS gate_pending"
        "  FROM qiita.mask_sample ms"
        "  WHERE ms.prep_sample_idx IN (SELECT prep_sample_idx FROM pool_sample)"
        "    AND ($4::bigint IS NULL OR ms.mask_idx IN (SELECT mask_idx FROM ref_mask))"
        "  GROUP BY ms.prep_sample_idx"
        "),"
        # COALESCE every flag: bool_or over zero rows is NULL, and NOT NULL is
        # NULL, which no FILTER predicate below would count.
        " sample_state AS ("
        "  SELECT ss.prep_sample_idx,"
        "    COALESCE(bool_or(g.gate_completed), false)"
        "      OR COALESCE(bool_or(t.state = $10::qiita.work_ticket_state"
        "                          AND t.mask_idx IS NOT NULL"
        "                          AND NOT t.gate_covered), false) AS has_completed,"
        "    COALESCE(bool_or(g.gate_invalidated), false) AS has_invalidated,"
        "    COALESCE(bool_or(g.gate_pending), false) AS has_gate_pending,"
        "    COALESCE(bool_or(t.state = ANY($5::qiita.work_ticket_state[])), false)"
        "      AS has_inflight,"
        "    COALESCE(bool_or(t.state = $6::qiita.work_ticket_state), false) AS has_no_data,"
        "    COALESCE(bool_or(t.state = $7::qiita.work_ticket_state), false) AS has_failed,"
        "    COALESCE(bool_or(t.state = $11::qiita.work_ticket_state), false) AS has_cancelled"
        "  FROM pool_sample ss"
        "  LEFT JOIN sample_gate g ON g.prep_sample_idx = ss.prep_sample_idx"
        "  LEFT JOIN sample_ticket t ON t.prep_sample_idx = ss.prep_sample_idx"
        "  GROUP BY ss.prep_sample_idx"
        "),"
        # A gate row still at 'pending' means masking was planned and has not
        # been finalized, so the work is outstanding — but only when no terminal
        # ticket state says what became of it. Without this a pair whose covering
        # tickets have all reached COMPLETED while the gate awaits its flip
        # matches no other arm and falls to the residual, which reads as
        # never-submitted and tells the operator to re-submit; a block re-plan
        # then refuses with BlockMaskResubmitError.
        " classified AS ("
        "  SELECT *,"
        "    has_inflight OR (has_gate_pending AND NOT has_no_data"
        "                     AND NOT has_cancelled AND NOT has_failed) AS outstanding"
        "  FROM sample_state"
        "),"
        f" newest_ingest AS ({newest_ingest}),"
        # The ingest bucket per sequenced_sample, by PoolCompletionStatus's precedence.
        " ingest_classified AS ("
        "  SELECT ps.prep_sample_idx, ps.prep_protocol,"
        "    CASE"
        "      WHEN ni.state = ANY($5::qiita.work_ticket_state[]) THEN 'in_flight'"
        "      WHEN EXISTS (SELECT 1 FROM qiita.sequence_range sr"
        "                    WHERE sr.prep_sample_idx = ps.prep_sample_idx) THEN 'completed'"
        "      WHEN ni.shows_empty THEN 'no_data'"
        "      WHEN ni.state = $11::qiita.work_ticket_state THEN 'cancelled'"
        "      WHEN ni.state = $7::qiita.work_ticket_state"
        "           OR ps.download_failure_reason IS NOT NULL THEN 'failed'"
        "      ELSE 'not_submitted'"
        "    END AS ingest"
        "  FROM pool_sample ps"
        "  LEFT JOIN newest_ingest ni ON ni.prep_sample_idx = ps.prep_sample_idx"
        "),"
        # The stage each sequenced_sample's completion stops at: ingest for an
        # INGEST_ONLY_PREP_PROTOCOLS protocol, masking for every other.
        " staged AS ("
        "  SELECT c.*, i.ingest,"
        "    CASE WHEN i.prep_protocol = ANY($13::text[])"
        "      THEN i.ingest IN ('completed', 'no_data')"
        "      ELSE has_completed OR (NOT has_invalidated AND NOT outstanding AND has_no_data)"
        "    END AS processed"
        "  FROM classified c"
        "  JOIN ingest_classified i ON i.prep_sample_idx = c.prep_sample_idx"
        ")"
        " SELECT"
        "   count(*) AS sample_count,"
        "   count(*) FILTER (WHERE ingest = 'completed') AS ingest_completed,"
        "   count(*) FILTER (WHERE ingest = 'in_flight') AS ingest_in_flight,"
        "   count(*) FILTER (WHERE ingest = 'no_data') AS ingest_no_data,"
        "   count(*) FILTER (WHERE ingest = 'cancelled') AS ingest_cancelled,"
        "   count(*) FILTER (WHERE ingest = 'failed') AS ingest_failed,"
        "   count(*) FILTER (WHERE ingest = 'not_submitted') AS ingest_not_submitted,"
        "   count(*) FILTER (WHERE processed) AS samples_processed,"
        "   count(*) FILTER (WHERE has_completed) AS samples_completed,"
        "   count(*) FILTER (WHERE NOT has_completed AND has_invalidated)"
        "     AS samples_invalidated,"
        "   count(*) FILTER (WHERE NOT has_completed AND NOT has_invalidated AND outstanding)"
        "     AS samples_in_flight,"
        "   count(*) FILTER (WHERE NOT has_completed AND NOT has_invalidated"
        "     AND NOT outstanding AND has_no_data)"
        "     AS samples_no_data,"
        "   count(*) FILTER (WHERE NOT has_completed AND NOT has_invalidated"
        "     AND NOT outstanding AND NOT has_no_data AND has_cancelled)"
        "     AS samples_cancelled,"
        "   count(*) FILTER (WHERE NOT has_completed AND NOT has_invalidated"
        "     AND NOT outstanding AND NOT has_no_data AND NOT has_cancelled AND has_failed)"
        "     AS samples_failed,"
        "   count(*) FILTER (WHERE NOT has_completed AND NOT has_invalidated"
        "     AND NOT outstanding AND NOT has_no_data AND NOT has_cancelled"
        "     AND NOT has_failed)"
        "     AS samples_not_submitted"
        " FROM staged",
        *args,
        *newest_ingest_args,
    )


async def fetch_sequenced_pool_demux_state(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> str:
    """Return the pool's demux stage state, one of 'completed' / 'in_flight' /
    'no_data' / 'failed' / 'not_submitted' / 'not_applicable'.

    A demux ticket is one whose action is in `POOL_DEMUX_ACTION_IDS`, matched on
    the bare id whatever its version. A pool has one, occasionally more if a force
    re-submit landed a second, so this folds every such ticket on the pool with
    bool_or aggregates and applies the same precedence the per-sample read-mask
    rollup uses (completed > in_flight > no_data > failed). A pool with none is
    'not_applicable' when it has another ingest record (a live-membership pool
    ingest, or a per-sample ingest on a sequenced_sample that the completion rollup
    counts) and 'not_submitted' otherwise. The in-flight set is bound from
    NON_TERMINAL_WORK_TICKET_STATES; it appears only inside a bool_or in the target
    list, never in a WHERE, so no partial-index predicate depends on its spelling."""
    row = await pool_or_conn.fetchrow(
        "SELECT"
        "  bool_or(state = $4::qiita.work_ticket_state) AS has_completed,"
        "  bool_or(state = ANY($3::qiita.work_ticket_state[])) AS has_in_flight,"
        "  bool_or(state = $5::qiita.work_ticket_state) AS has_no_data,"
        "  bool_or(state = $6::qiita.work_ticket_state) AS has_failed,"
        "  count(*) AS demux_ticket_count,"
        "  EXISTS (SELECT 1 FROM qiita.work_ticket o"
        "           WHERE o.sequenced_pool_idx = $1 AND o.action_id = ANY($7::text[]))"
        "  OR EXISTS (SELECT 1 FROM qiita.sequenced_sample ss"
        "              JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        "              JOIN qiita.work_ticket o ON o.prep_sample_idx = ss.prep_sample_idx"
        f"             WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}"
        "               AND o.action_id = ANY($8::text[]))"
        "    AS has_other_ingest"
        " FROM qiita.work_ticket"
        " WHERE sequenced_pool_idx = $1 AND action_id = ANY($2::text[])",
        sequenced_pool_idx,
        list(POOL_DEMUX_ACTION_IDS),
        list(NON_TERMINAL_WORK_TICKET_STATES),
        WorkTicketState.COMPLETED.value,
        WorkTicketState.NO_DATA.value,
        WorkTicketState.FAILED.value,
        list(POOL_MEMBERSHIP_INGEST_ACTION_IDS),
        list(PER_SAMPLE_INGEST_ACTION_IDS),
    )
    if row["has_completed"]:
        return "completed"
    if row["has_in_flight"]:
        return "in_flight"
    if row["has_no_data"]:
        return "no_data"
    if row["has_failed"]:
        return "failed"
    if row["demux_ticket_count"] == 0 and row["has_other_ingest"]:
        return "not_applicable"
    return "not_submitted"


async def fetch_sequenced_pool_sample_exceptions(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> list[asyncpg.Record]:
    """Return one row per ANOMALOUS non-retired sequenced_sample in the pool — no
    usable reads (raw NULL, i.e. unprocessed, or processed with 0 quality-filtered),
    missing any of the four submission accessions, or a genuinely-failed read-mask
    ticket (a FAILED ticket with no COMPLETED one, matching the completion rollup's
    precedence). Each row carries the raw fields the route's flag computation reads;
    the SQL WHERE is exactly "at least one flag would fire", so the two stay in
    agreement. A clean pool yields []. Retired and ENA-flagged samples excluded,
    matching the other pool rollups. Uncapped per-pool fetch, like
    fetch_sequenced_pool_sample_qc_reports — the anomalous set is a subset of the
    pool's bounded roster."""
    return await pool_or_conn.fetch(
        "SELECT ss.idx AS sequenced_sample_idx, ss.prep_sample_idx,"
        " bs.biosample_accession, bs.ena_sample_accession,"
        " ss.ena_experiment_accession, ss.ena_run_accession,"
        " ss.raw_read_count_r1r2, ss.quality_filtered_read_count_r1r2,"
        " EXISTS (SELECT 1 FROM qiita.work_ticket wt WHERE wt.prep_sample_idx ="
        "   ss.prep_sample_idx AND wt.action_id = $2"
        "   AND wt.state = $3::qiita.work_ticket_state) AS has_failed,"
        " EXISTS (SELECT 1 FROM qiita.work_ticket wt WHERE wt.prep_sample_idx ="
        "   ss.prep_sample_idx AND wt.action_id = $2"
        "   AND wt.state = $4::qiita.work_ticket_state) AS has_completed"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.biosample bs ON bs.idx = ps.biosample_idx"
        f" WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}"
        "   AND ("
        "     ss.raw_read_count_r1r2 IS NULL"
        "     OR COALESCE(ss.quality_filtered_read_count_r1r2, 0) = 0"
        "     OR bs.biosample_accession IS NULL"
        "     OR bs.ena_sample_accession IS NULL"
        "     OR ss.ena_experiment_accession IS NULL"
        "     OR ss.ena_run_accession IS NULL"
        "     OR (EXISTS (SELECT 1 FROM qiita.work_ticket wt WHERE wt.prep_sample_idx ="
        "           ss.prep_sample_idx AND wt.action_id = $2"
        "           AND wt.state = $3::qiita.work_ticket_state)"
        "         AND NOT EXISTS (SELECT 1 FROM qiita.work_ticket wt WHERE wt.prep_sample_idx ="
        "           ss.prep_sample_idx AND wt.action_id = $2"
        "           AND wt.state = $4::qiita.work_ticket_state))"
        "   )"
        " ORDER BY ss.idx",
        sequenced_pool_idx,
        READ_MASK_ACTION_ID,
        WorkTicketState.FAILED.value,
        WorkTicketState.COMPLETED.value,
    )


async def fetch_sequenced_pool_read_mask_ticket_state_counts(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> dict[str, int]:
    """Return per-STATE counts of the pool's non-retired, non-flagged samples'
    READ-MASK work tickets — tickets as the denominator (a sample with three
    read-mask tickets contributes three), the raw view `PoolCompletionStatus`'s
    per-sample buckets (which collapse each sample by precedence) deliberately
    does not give. States with zero tickets are absent from the map; the route
    fills them in from the WorkTicketState enum. Scoped to `READ_MASK_ACTION_ID`,
    matching `..._read_mask_coverage` beside it so the two halves of one
    response share a denominator — not the completion rollup, which no longer
    keys on tickets."""
    rows = await pool_or_conn.fetch(
        "SELECT wt.state, count(*) AS n"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.work_ticket wt ON wt.prep_sample_idx = ss.prep_sample_idx"
        "   AND wt.action_id = $2"
        f" WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}"
        " GROUP BY wt.state",
        sequenced_pool_idx,
        READ_MASK_ACTION_ID,
    )
    return {r["state"]: r["n"] for r in rows}


async def fetch_sequenced_pool_read_mask_coverage(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> asyncpg.Record:
    """Return the pool's non-retired, non-flagged sample count and how many
    carry a READ-MASK work ticket in any state.

    Its own query rather than a subtraction from the completion rollup: that
    rollup's `samples_not_submitted` is the residual of six buckets keyed on the
    `mask_sample` gate, so it answers "was this sample masked", while the
    work-ticket summary asks "does this sample have a read-mask ticket" — a
    block-masked sample answers yes to the first and no to the second. Scoped to
    `READ_MASK_ACTION_ID`, matching `..._ticket_state_counts` beside it, so the
    coverage and the state counts on one response share a denominator."""
    return await pool_or_conn.fetchrow(
        "SELECT count(*) AS sample_count,"
        "  count(*) FILTER (WHERE EXISTS ("
        "    SELECT 1 FROM qiita.work_ticket wt"
        "     WHERE wt.prep_sample_idx = ss.prep_sample_idx AND wt.action_id = $2"
        "  )) AS samples_with_ticket"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        f" WHERE ss.sequenced_pool_idx = $1 AND {ACTIVE_POOL_SAMPLE}",
        sequenced_pool_idx,
        READ_MASK_ACTION_ID,
    )


async def fetch_sequenced_pool_created_by(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> int | None:
    """Return only `created_by_idx` for the pool; None on miss. Narrow
    SELECT for the caller-ownership guard — the full `fetch_sequenced_pool`
    pulls the BYTEA `run_preflight_blob` column which can be 1+ MB per
    row, an unacceptable cost for an auth check."""
    return await pool_or_conn.fetchval(
        "SELECT created_by_idx FROM qiita.sequenced_pool WHERE idx = $1",
        sequenced_pool_idx,
    )


async def fetch_sequenced_pool_preflight(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequencing_run_idx: int,
    sequenced_pool_idx: int,
) -> asyncpg.Record | None:
    """Read the (blob, filename) pair for a sequenced_pool, scoped to a
    specific sequencing_run.

    The JOIN with qiita.sequencing_run enforces run-pool membership at
    SELECT time: if the pool exists but belongs to a different run, the
    fetch returns None and the route maps to 404. The same None result
    is returned when the pool's preflight is unpopulated (blob and
    filename both NULL) — the route maps that to a separate 404 so the
    operator can distinguish missing-membership from missing-preflight.

    Selects only the columns the SequencedPoolPreflightResponse needs;
    the BYTEA blob is returned as raw bytes and the route base64-encodes
    via the response model's ``Base64Bytes`` field.
    """
    return await pool_or_conn.fetchrow(
        "SELECT sp.run_preflight_blob, sp.run_preflight_filename"
        " FROM qiita.sequenced_pool sp"
        " JOIN qiita.sequencing_run sr ON sr.idx = sp.sequencing_run_idx"
        " WHERE sp.idx = $1 AND sr.idx = $2",
        sequenced_pool_idx,
        sequencing_run_idx,
    )


async def update_sequenced_pool_preflight_blob(
    conn: asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    new_blob: bytes,
) -> None:
    """Overwrite a sequenced_pool's run_preflight_blob with edited bytes.

    The filename is left untouched (an in-place edit of the same preflight
    file), so only the BYTEA column is rewritten and the
    sequenced_pool_run_preflight_pair_consistent CHECK still holds (its
    co-populated filename partner is unchanged). Takes a connection, never a
    pool: the caller runs this inside the same transaction as the editability
    re-check (`assert_pool_preflight_editable`), so the write is rejected if that
    re-check found the run already processed. Note that under READ COMMITTED the
    gate and write are not fully serialized against a submission committing
    concurrently mid-edit — see the route docstring for that residual race."""
    await conn.execute(
        "UPDATE qiita.sequenced_pool SET run_preflight_blob = $1 WHERE idx = $2",
        new_blob,
        sequenced_pool_idx,
    )


def _encode_jsonb(value: dict[str, Any] | None) -> str | None:
    """Serialize a Python dict to a JSON string for the JSONB cast.

    asyncpg does not register a default jsonb codec, so values destined for
    a JSONB column must be passed as a string and cast on the SQL side via
    `::jsonb`. None passes through unchanged so a NULL column write is
    representable.
    """
    if value is None:
        return None
    # sort_keys=True keeps the on-wire form deterministic; JSONB does not
    # preserve key order anyway, but a stable encode helps test diffs.
    return json.dumps(value, sort_keys=True)

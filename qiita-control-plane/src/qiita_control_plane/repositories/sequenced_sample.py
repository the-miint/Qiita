"""Repository functions and the sequenced-sample import composer for the
qiita.sequenced_sample subtype.

Direct functions cover the sequenced_sample subtype row (the read that
joins the supertype prep_sample for projection, the subtype-only PATCH,
and the subtype insert) plus the run-scoped and study-scoped bulk-id
reads. The composer ties the supertype prep_sample, this subtype, the
per-study links, and the globally-linked metadata writes together for
one sequenced sample; it imports the supertype and junction inserts
from the sibling prep_sample module. Metadata-shaped tables live in the
sibling prep_sample_metadata module.

Write functions take an asyncpg.Connection as their first positional
argument, never acquire their own connection, and never open their own
top-level transaction; the caller controls transaction scope so multiple
calls compose atomically on one connection. Composers that perform more
than one write guard on conn.is_in_transaction() at entry and raise if
the caller did not wrap the call in a transaction. Read functions accept
either a pool or a connection so they compose inside an open transaction
or stand alone.
"""

from collections.abc import Sequence
from dataclasses import dataclass

import asyncpg
from qiita_common.actions import (
    INGEST_ACTIONS,
    PER_SAMPLE_INGEST_ACTION_IDS,
    POOL_MEMBERSHIP_INGEST_ACTION_IDS,
    POOL_ROSTER_INGESTS,
    READ_MASK_ACTION_ID,
)
from qiita_common.models import NON_TERMINAL_WORK_TICKET_STATES, FailureType, WorkTicketState
from qiita_common.models.ena_import import DownloadSource, IntegrityCheck
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

from . import RowLock, require_transaction, row_lock_clause, update_row
from ._sample_helpers import (
    link_entity_to_studies,
    require_tiers_read_every_value,
    validate_primary_secondary_studies,
    write_sample_metadata,
)
from .prep_sample import insert_prep_sample
from .prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from .study_access import CallerMetadataTiers

# The single supported processing_kind today. The supertype's
# processing_kind column is plain NOT NULL (not GENERATED ALWAYS), so the
# composer must supply this value explicitly when inserting the
# supertype row. The subtype table pins its own processing_kind column
# via GENERATED ALWAYS AS so no caller passes it there.
_PROCESSING_KIND_SEQUENCED = "sequenced"

# A sequenced_sample that reads list and count: its prep_sample is not retired and
# it is not ENA-flagged (aliases `ss`, `ps`).
ACTIVE_POOL_SAMPLE = "ps.retired = false AND ss.ena_status IS NULL"

# The SequencedSampleListItem projection, shared verbatim by the pool- and
# run-scoped roster reads (they differ only in their join and WHERE). Every
# column is named exactly as the model field it fills — ss.idx is aliased —
# so a row maps straight onto the model via model_validate(dict(row)) with no
# renaming. `$3` is the read-mask action_id the has_read_mask_ticket EXISTS
# matches on; both callers bind it in that position.
_LIST_ITEM_COLUMNS = (
    "ss.idx AS sequenced_sample_idx, ss.prep_sample_idx,"
    " ps.biosample_idx, ss.sequenced_pool_item_id,"
    " ss.ena_experiment_accession, ss.ena_run_accession,"
    " bs.biosample_accession, bs.ena_sample_accession,"
    " ss.raw_read_count_r1r2, ss.biological_read_count_r1r2,"
    " ss.quality_filtered_read_count_r1r2, ss.spikein_read_count_r1r2,"
    " EXISTS (SELECT 1 FROM qiita.work_ticket wt"
    "          WHERE wt.prep_sample_idx = ss.prep_sample_idx"
    "            AND wt.action_id = $3) AS has_read_mask_ticket"
)


async def fetch_sequenced_sample_with_prep_sample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_sample_idx: int,
    *,
    lock: RowLock | None = None,
) -> asyncpg.Record | None:
    """Return the joined sequenced_sample + supertype prep_sample row, or
    None on miss.

    Selects the caller-visible columns of both tables in one round trip
    and computes `effective_updated_at` = GREATEST(prep_sample.updated_at,
    sequenced_sample.updated_at), the latest write to either row.

    `lock` takes that row lock on the rows of both joined tables (see
    row_lock_clause), so a conflicting lock or write waits until the holder's
    transaction ends and then reads the post-commit `effective_updated_at`.
    """
    # Single-row fetch by sequenced_sample.idx; supertype prep_sample is
    # joined 1:1 via the subtype FK and contributes the owner / retirement
    # / created-* columns.
    sql = (
        "SELECT ss.idx, ss.prep_sample_idx, ss.sequenced_pool_idx,"
        " ss.sequenced_pool_item_id, ss.ena_experiment_accession,"
        " ss.ena_run_accession, ss.last_submission_at, ss.submission_error,"
        " ss.raw_read_count_r1r2, ss.biological_read_count_r1r2,"
        " ss.quality_filtered_read_count_r1r2, ss.spikein_read_count_r1r2,"
        " ps.biosample_idx, ps.owner_idx, ps.prep_protocol_idx,"
        " ps.metadata_checklist_idx,"
        " (SELECT name FROM qiita.metadata_checklist mc"
        "  WHERE mc.idx = ps.metadata_checklist_idx) AS metadata_checklist_name,"
        " ps.created_by_idx, ps.created_at,"
        " GREATEST(ps.updated_at, ss.updated_at) AS effective_updated_at,"
        " ps.retired, ps.retired_by_idx, ps.retired_at, ps.retire_reason"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.idx = $1"
    )
    sql += row_lock_clause(pool_or_conn, lock)
    return await pool_or_conn.fetchrow(sql, sequenced_sample_idx)


async def fetch_sequenced_sample_pool_and_run(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, sequenced_sample_idx: int
) -> asyncpg.Record | None:
    """`sequenced_pool_idx` and `sequencing_run_idx` of a sequenced_sample; None on miss."""
    return await pool_or_conn.fetchrow(
        "SELECT ss.sequenced_pool_idx, sp.sequencing_run_idx"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.sequenced_pool sp ON sp.idx = ss.sequenced_pool_idx"
        " WHERE ss.idx = $1",
        sequenced_sample_idx,
    )


# Columns the PATCH composer is allowed to write on the sequenced_sample
# subtype row. Subtype-only per the v1 design decision: supertype
# prep_sample fields will land via a future PATCH /prep-sample/{idx}
# endpoint, and identity-level columns (sequenced_pool_idx,
# sequenced_pool_item_id) are not editable.
SEQUENCED_SAMPLE_PATCHABLE_COLUMNS: frozenset[str] = frozenset(
    {
        "ena_experiment_accession",
        "ena_run_accession",
        "last_submission_at",
        "submission_error",
    }
)


async def update_sequenced_sample(
    conn: asyncpg.Connection,
    sequenced_sample_idx: int,
    *,
    fields: dict[str, object],
) -> None:
    """Update the named columns on the sequenced_sample subtype row.

    `fields` maps column name -> new value; only the listed keys are
    written, and explicit None sets the column to NULL. Unknown keys
    and an empty dict raise ValueError so misuse fails at the repo
    boundary rather than reaching SQL.

    An `ena_run_accession` write requires the caller to hold `lock_sequencing_run`
    and to have refused a change the download could not pick up.

    Returns None on success and raises RuntimeError when the UPDATE
    matches zero rows. The route's FOR UPDATE preflight on the same
    transaction is expected to confirm existence and hold a row lock
    through commit, so the raise is a fail-fast backstop for any
    future caller that bypasses that preflight rather than a silent
    200 with stale joined data. The caller still refetches the
    joined row via fetch_sequenced_sample_with_prep_sample to pick
    up the post-update column set including effective_updated_at;
    a single-table RETURNING cannot produce the GREATEST(supertype,
    subtype) timestamp, so the follow-up SELECT is necessary either
    way.

    Raises asyncpg.UniqueViolationError on ENA-accession collisions
    against either of the two unique constraints on this table.
    The schema trigger sequenced_sample_set_updated_at refreshes
    sequenced_sample.updated_at; the
    sequenced_sample_clear_submission_error_on_new_attempt trigger
    nulls submission_error when last_submission_at changes unless
    the same UPDATE explicitly sets submission_error.
    """
    row = await update_row(
        conn,
        table="qiita.sequenced_sample",
        row_idx=sequenced_sample_idx,
        fields=fields,
        allowlist=SEQUENCED_SAMPLE_PATCHABLE_COLUMNS,
        returning_cols="idx",
        repo_name="update_sequenced_sample",
    )
    if row is None:
        raise RuntimeError(
            f"update_sequenced_sample: no sequenced_sample row matched idx={sequenced_sample_idx}"
        )


async def insert_sequenced_sample(
    conn: asyncpg.Connection,
    *,
    prep_sample_idx: int,
    sequenced_pool_idx: int,
    sequenced_pool_item_id: str,
    created_by_idx: int,
    ena_experiment_accession: str | None = None,
    ena_run_accession: str | None = None,
) -> int:
    """Insert a row into qiita.sequenced_sample and return the generated idx.

    Does not pass processing_kind: that column is GENERATED ALWAYS AS the
    'sequenced' enum literal on the subtype table; the composite FK to
    qiita.prep_sample (idx, processing_kind) enforces that the supertype
    row was created with processing_kind='sequenced'.

    The sequenced_sample_pool_pair_consistent CHECK requires both
    sequenced_pool_idx and sequenced_pool_item_id to be set together; this
    helper takes both as required arguments so a half-populated pair
    cannot be constructed. submission tracking columns are NULL on a fresh
    row and are not parameters here.

    Raises asyncpg.UniqueViolationError on a collision against the unique
    indexes (per-pool item id, ENA run) or on an ENA experiment accession
    already held by another biosample's sequenced_sample; raises
    asyncpg.ForeignKeyViolationError on a bad sequenced_pool_idx.
    """
    # Single INSERT; processing_kind is pinned by the subtype GENERATED
    # column and is intentionally omitted from the column list here.
    return await conn.fetchval(
        "INSERT INTO qiita.sequenced_sample ("
        "    prep_sample_idx, sequenced_pool_idx, sequenced_pool_item_id,"
        "    ena_experiment_accession, ena_run_accession, created_by_idx"
        ") VALUES ($1, $2, $3, $4, $5, $6)"
        " RETURNING idx",
        prep_sample_idx,
        sequenced_pool_idx,
        sequenced_pool_item_id,
        ena_experiment_accession,
        ena_run_accession,
        created_by_idx,
    )


@dataclass(frozen=True)
class SequencedPrepSampleImportResult:
    """Composite return shape for import_sequenced_prep_sample."""

    prep_sample_idx: int
    sequenced_sample_idx: int


async def import_sequenced_prep_sample(
    conn: asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    biosample_idx: int,
    prep_protocol_idx: int,
    owner_idx: int,
    sequenced_pool_item_id: str,
    metadata: dict[str, str],
    primary_study_idx: int,
    secondary_study_idxs: Sequence[int] = (),
    caller_idx: int,
    tiers: CallerMetadataTiers,
    metadata_checklist_idx: int | None = None,
    ena_experiment_accession: str | None = None,
    ena_run_accession: str | None = None,
    global_internal_names: bool = False,
) -> SequencedPrepSampleImportResult:
    """Create one sequenced prep sample with its study links and metadata.

    Composer order of operations (the order matters because of trigger
    interactions):

      1. Require an open transaction (fail-fast at the function boundary),
         and require that tiers, the caller's, meet
         `require_tiers_read_every_value` on primary_study_idx.
      2. Reject primary_study_idx also appearing in secondary_study_idxs.
      3. INSERT qiita.prep_sample with processing_kind='sequenced'
         supplied explicitly (the supertype column is plain NOT NULL,
         not GENERATED ALWAYS).
      4. INSERT qiita.sequenced_sample referencing the new prep_sample
         and the caller-supplied sequenced_pool (the subtype's composite
         FK + the GENERATED processing_kind enforce supertype agreement).
      5. INSERT qiita.prep_sample_to_study for primary_study_idx, then
         for each entry in sorted(secondary_study_idxs). Primary first
         so its link row carries the smallest created_at ordering; the
         reject_without_biosample_link trigger fires on every INSERT
         and raises asyncpg.RaiseError if any requested study lacks a
         non-retired biosample_to_study link.
      6. Validate and write the supplied metadata against primary_study_idx
         (the field-owning study): resolve every key against
         prep_sample_global_field — on display_name, or on internal_name when
         global_internal_names is set — or against the study's existing
         study-local fields, parse each value into its typed Python value (or a
         MissingReasonRef / TerminologyTermRef marker), then INSERT one
         prep_sample_metadata row per entry, through a globally-linked
         prep_sample_study_field for a global field and through the existing
         local field row otherwise. A name matching neither raises. This must
         follow step 5 because the reject_if_link_retired trigger fires on each
         metadata insert.

    Unknown-name, parse-failure, and unresolved-terminology cases raise
    typed exceptions. The caller must wrap the call in `async with
    conn.transaction():`; the guard at entry raises RuntimeError otherwise,
    and the whole call is atomic, so any such raise rolls back the rows
    written above it and partial failure cannot leave orphan rows.

    primary_study_idx owns the per-display_name prep_sample_study_field
    rows written for metadata; secondary studies share the value through
    the global field slot but do not own the field row. The asymmetry
    is forced by the schema's one-slot-per-(prep_sample, global_field_idx)
    invariant, so exactly one linked study must be designated.
    primary_study_idx must not also appear in secondary_study_idxs; the
    Pydantic validator on SequencedSampleCreateRequest blocks this at
    the route, and the composer raises ValueError as defense-in-depth.
    """
    # Fail-fast guard against caller forgetting to wrap in a transaction.
    require_transaction(conn)
    require_tiers_read_every_value(tiers, study_idx=primary_study_idx)

    # Reject primary appearing in the secondary list at the composer boundary;
    # defense-in-depth against callers bypassing the wire-level guard.
    validate_primary_secondary_studies(primary_study_idx, secondary_study_idxs)

    # Step a: create the supertype prep_sample with processing_kind pinned.
    ps_idx = await insert_prep_sample(
        conn,
        biosample_idx=biosample_idx,
        owner_idx=owner_idx,
        prep_protocol_idx=prep_protocol_idx,
        processing_kind=_PROCESSING_KIND_SEQUENCED,
        created_by_idx=caller_idx,
        metadata_checklist_idx=metadata_checklist_idx,
    )

    # Step b: create the sequenced_sample subtype row attached to the
    # caller's pool. The subtype's composite FK to (idx, processing_kind)
    # ensures the supertype row above is reachable only from this subtype.
    ss_idx = await insert_sequenced_sample(
        conn,
        prep_sample_idx=ps_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        sequenced_pool_item_id=sequenced_pool_item_id,
        created_by_idx=caller_idx,
        ena_experiment_accession=ena_experiment_accession,
        ena_run_accession=ena_run_accession,
    )

    # Step c: link the prep_sample to every requested study (dedup, sort,
    # primary first). The reject_without_biosample_link trigger fires per
    # row inside the shared helper.
    await link_entity_to_studies(
        conn,
        spec=PREP_SAMPLE_METADATA_SPEC,
        entity_idx=ps_idx,
        primary_study_idx=primary_study_idx,
        secondary_study_idxs=secondary_study_idxs,
        caller_idx=caller_idx,
    )

    # Step d: validate and write the supplied metadata against
    # primary_study_idx, the field-owning study: a global field writes through
    # its slot, an existing study-local field writes locally. Must follow the
    # link above — reject_if_link_retired fires on each insert.
    await write_sample_metadata(
        conn,
        spec=PREP_SAMPLE_METADATA_SPEC,
        entity_idx=ps_idx,
        study_idx=primary_study_idx,
        metadata=metadata,
        caller_idx=caller_idx,
        allow_local=True,
        global_internal_names=global_internal_names,
        tiers=tiers,
    )

    return SequencedPrepSampleImportResult(
        prep_sample_idx=ps_idx,
        sequenced_sample_idx=ss_idx,
    )


async def fetch_sequenced_sample_idxs_by_ena_run_accession(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    values: list[str],
) -> dict[str, int]:
    """Return `{ena_run_accession: sequenced_sample_idx}` for every value in
    `values` that resolves to a qiita.sequenced_sample row.

    Mirrors fetch_biosample_idxs_by_natural_key / fetch_sequencing_run_idxs_
    by_instrument_run_id (biosample.py / sequencing_run.py): values absent
    from the table are omitted from the returned map, so a caller detects a
    miss by set-difference. ena_run_accession is UNIQUE
    (sequenced_sample_ena_run_accession_unique) so each key maps to at most
    one idx. Used by the ENA-import registration composer
    (ena_import.registration) to skip a run a previous import already
    registered -- the idempotent-re-import case.
    """
    if not values:
        return {}
    rows = await pool_or_conn.fetch(
        "SELECT idx, ena_run_accession FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = ANY($1::text[])",
        values,
    )
    return {r["ena_run_accession"]: r["idx"] for r in rows}


async def fetch_sequenced_sample_idxs_for_run(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequencing_run_idx: int,
    limit: int,
) -> list[int]:
    """Return up to `limit` sequenced_sample idxs reachable from the run.

    Walks the run -> sequenced_pool -> sequenced_sample -> prep_sample
    chain and excludes sequenced_samples whose supertype prep_sample row
    is retired, or whose ena_status is flagged (ENA no longer reports the
    run available). Sort: (sequenced_sample.created_at DESC, idx DESC) so
    newer rows surface first. Callers that need to detect truncation pass
    `limit = cap + 1`; if the returned list has length > cap, the
    underlying set exceeded the cap.
    """
    # Single round trip; the partial index prep_sample_active_idx covers
    # the retired = false predicate and the join filters down to one run.
    rows = await pool_or_conn.fetch(
        "SELECT ss.idx"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.sequenced_pool sp ON sp.idx = ss.sequenced_pool_idx"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE sp.sequencing_run_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.created_at DESC, ss.idx DESC"
        " LIMIT $2",
        sequencing_run_idx,
        limit,
    )
    return [r["idx"] for r in rows]


async def fetch_sequenced_pool_samples(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    limit: int,
) -> list[asyncpg.Record]:
    """Return up to `limit` active sequenced_samples in one pool, each with
    the SequencedSampleListItem column set (prep_sample_idx, biosample_idx,
    sequenced_pool_item_id, the ENA experiment/run + biosample/ena-sample
    accessions, and the four per-stage read counts).

    Pool-scoped sibling of fetch_sequenced_sample_idxs_for_run: that one
    spans every pool in a run and returns bare idxs; this one is scoped to a
    single sequenced_pool and returns the richer per-sample rows a fan-out
    needs (e.g. submit-host-filter-pool). Excludes sequenced_samples whose
    supertype prep_sample row is retired, or whose ena_status is flagged.
    Each row carries
    `has_read_mask_ticket` (any-state EXISTS over qiita.work_ticket for the
    read-mask action) so the fan-out can skip already-submitted samples and
    operators get per-sample host-processing coverage. Sort by
    sequenced_pool_item_id so the fan-out order is stable across calls.
    Callers that need to detect truncation pass `limit = cap + 1`; if the
    returned list has length > cap, the underlying set exceeded the cap.
    """
    # Single round trip; the partial index prep_sample_active_idx covers the
    # retired = false predicate and the join filters down to one pool. The
    # has_read_mask_ticket EXISTS rides the work_ticket_prep_sample_idx index.
    rows = await pool_or_conn.fetch(
        f"SELECT {_LIST_ITEM_COLUMNS}"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.biosample bs ON bs.idx = ps.biosample_idx"
        " WHERE ss.sequenced_pool_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.sequenced_pool_item_id"
        " LIMIT $2",
        sequenced_pool_idx,
        limit,
        READ_MASK_ACTION_ID,
    )
    return list(rows)


async def fetch_sequenced_pool_item_prep_sample_idxs(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, sequenced_pool_idx: int
) -> dict[str, int]:
    """The pool's ACTIVE sequenced_samples as `{sequenced_pool_item_id:
    prep_sample_idx}` — the join from a pre-flight's per-sample facts (keyed on
    item id) to the prep_sample they belong to, against which a submitted roster
    is checked.

    Excludes retired prep_samples and ena_status-flagged samples, matching
    `fetch_sequenced_pool_samples` (the CLI's roster read) so the runner's
    expected roster and the CLI's agree on a pool's membership: `retire` drops a
    well from the active set the same way on both sides."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.sequenced_pool_item_id, ss.prep_sample_idx"
        "  FROM qiita.sequenced_sample ss"
        "  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.sequenced_pool_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}",
        sequenced_pool_idx,
    )
    return {r["sequenced_pool_item_id"]: r["prep_sample_idx"] for r in rows}


async def fetch_pool_prep_sample_idxs(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, sequenced_pool_idx: int
) -> list[int]:
    """Every prep_sample of a pool, via its 1:1 sequenced_sample. The pool's RAW
    membership — retired and ena_status-flagged samples included, unlike
    `fetch_sequenced_pool_item_prep_sample_idxs`, which keeps only the active
    roster. sequenced_sample ↔ prep_sample is 1:1 and each sequenced_sample is in
    exactly one pool, so this set is exclusive to the pool."""
    return [
        r["prep_sample_idx"]
        for r in await pool_or_conn.fetch(
            "SELECT prep_sample_idx FROM qiita.sequenced_sample WHERE sequenced_pool_idx = $1",
            sequenced_pool_idx,
        )
    ]


async def fetch_pool_members(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, sequenced_pool_idx: int
) -> list[tuple[int, int, int]]:
    """the pool's read-block members: `(prep_sample_idx, lo, hi)` per active
    sample with stored reads, each sample's full range, not tiled.

    the pool analog of `fetch_block_members` for the amplicon read ticket.
    deblur needs each sample whole, so members aren't split like block tiling.
    the inner join drops un-ingested samples; retired and ena_status-flagged
    samples are excluded."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.prep_sample_idx, sr.sequence_idx_start, sr.sequence_idx_stop"
        "  FROM qiita.sequenced_sample ss"
        "  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        "  JOIN qiita.sequence_range sr ON sr.prep_sample_idx = ss.prep_sample_idx"
        " WHERE ss.sequenced_pool_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.prep_sample_idx",
        sequenced_pool_idx,
    )
    return [(r["prep_sample_idx"], r["sequence_idx_start"], r["sequence_idx_stop"]) for r in rows]


async def fetch_sequenced_pool_ena_run_roster(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
) -> list[asyncpg.Record]:
    """Return every active sequenced_sample in a pool as `(prep_sample_idx,
    ena_run_accession)`, ordered by prep_sample_idx.

    The `ingest_ena_reads` download-job's roster source: the CO has no DB
    access, so the CP runner (`runner._read_ingest._stage_ena_run_roster`)
    calls this before the step loop and stages the result as `ena_run_map.parquet`.
    Unlike `fetch_sequenced_pool_samples` (the richer per-sample projection
    submit-host-filter-pool fans out over, with its biosample join and
    has_read_mask_ticket EXISTS), this is the minimal two-column projection the
    download job needs -- no unrelated joins.

    Deliberately does NOT filter `ena_run_accession IS NOT NULL`: a row with a
    NULL run accession would silently vanish from the roster if filtered here,
    and the caller must fail loud on that instead (a download-ena-study ticket
    against a pool with a non-ENA-origin sample is a misconfiguration, not
    something to skip quietly). Excludes sequenced_samples whose supertype
    prep_sample row is retired, or whose ena_status is flagged (the run must
    not be re-downloaded once ENA stops serving it), mirroring
    fetch_sequenced_pool_samples. An empty pool returns an empty list; the
    caller (not this repo function) decides that is fail-loud territory."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.prep_sample_idx, ss.ena_run_accession"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.sequenced_pool_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.prep_sample_idx",
        sequenced_pool_idx,
    )
    return list(rows)


# same-pattern-ok: run-scoped sibling of fetch_sequenced_pool_samples; different
# join/scope, kept as a separate function rather than parameterized by scope
async def fetch_sequenced_samples_for_run(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    sequencing_run_idx: int,
    limit: int,
) -> list[asyncpg.Record]:
    """Return up to `limit` active sequenced_samples across every pool in one
    run, each with the SequencedSampleListItem column set (prep_sample_idx,
    biosample_idx, sequenced_pool_item_id, the ENA experiment/run +
    biosample/ena-sample accessions, and the four per-stage read counts).

    Run-scoped sibling of fetch_sequenced_pool_samples (pool-scoped): walks
    run -> sequenced_pool -> sequenced_sample -> prep_sample -> biosample and
    excludes sequenced_samples whose supertype prep_sample row is retired, or
    whose ena_status is flagged. Ordered by sequenced_sample idx for a stable
    order. Callers that need to detect truncation pass `limit = cap + 1`; a
    returned length > cap means the underlying set exceeded the cap.
    """
    rows = await pool_or_conn.fetch(
        f"SELECT {_LIST_ITEM_COLUMNS}"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.sequenced_pool sp ON sp.idx = ss.sequenced_pool_idx"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.biosample bs ON bs.idx = ps.biosample_idx"
        " WHERE sp.sequencing_run_idx = $1"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY ss.idx"
        " LIMIT $2",
        sequencing_run_idx,
        limit,
        READ_MASK_ACTION_ID,
    )
    return list(rows)


async def fetch_named_prep_samples(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int | None,
    biosample_idxs: list[int] | None,
    sequencing_run_idx: int | None,
) -> list[asyncpg.Record]:
    """The sequenced prep_samples (`ACTIVE_POOL_SAMPLE`) that match every filter
    given; a filter left as None matches every prep_sample. The filters: linked to
    `study_idx` by a live link, of one of `biosample_idxs`, and on a pool of
    `sequencing_run_idx`. A sequenced_sample on no pool is on no run, so only the run
    filter excludes it.

    Each row carries `prep_sample_idx` and the public names: `biosample_accession`,
    `biosample_export_entity_id` (`QB`) and `export_prep_sample_id` (the live `QL`).
    Ordered by prep_sample_idx: the stable order that `MaskedReadExportRoster`
    states.
    """
    rows = await pool_or_conn.fetch(
        "WITH selected AS ("
        "    SELECT ps.idx AS prep_sample_idx, ps.biosample_idx"
        "      FROM qiita.sequenced_sample ss"
        "      JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        f"    WHERE {ACTIVE_POOL_SAMPLE}"
        "       AND ($1::bigint IS NULL OR EXISTS ("
        "            SELECT 1 FROM qiita.prep_sample_to_study pts"
        "             WHERE pts.prep_sample_idx = ps.idx AND pts.study_idx = $1"
        "               AND NOT pts.retired))"
        "       AND ($2::bigint[] IS NULL OR ps.biosample_idx = ANY($2::bigint[]))"
        "       AND ($3::bigint IS NULL OR EXISTS ("
        "            SELECT 1 FROM qiita.sequenced_pool sp"
        "             WHERE sp.idx = ss.sequenced_pool_idx AND sp.sequencing_run_idx = $3))"
        ")"
        " SELECT s.prep_sample_idx, bs.biosample_accession,"
        "        ee.export_entity_id AS biosample_export_entity_id,"
        "        eps.export_prep_sample_id"
        "   FROM selected s"
        "   JOIN qiita.biosample bs ON bs.idx = s.biosample_idx"
        "   JOIN qiita.exported_entity ee ON ee.biosample_idx = s.biosample_idx"
        "   JOIN qiita.exported_prep_sample eps"
        "     ON eps.prep_sample_idx = s.prep_sample_idx AND NOT eps.retired"
        "  ORDER BY s.prep_sample_idx",
        study_idx,
        biosample_idxs,
        sequencing_run_idx,
    )
    return list(rows)


async def fetch_sequenced_sample_idxs_for_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int,
    limit: int,
) -> list[int]:
    """Return up to `limit` sequenced_sample idxs linked to study_idx, newest-linked first.

    Walks the prep_sample_to_study link to its supertype prep_sample and
    down to the sequenced_sample subtype, so only prep_samples that carry
    a sequenced_sample row surface. Excludes retired links
    (prep_sample_to_study.retired = true), retired prep_samples
    (prep_sample.retired = true; the sequenced_sample subtype has no
    own retirement surface), and flagged sequenced_samples (ena_status IS
    NOT NULL). Sort: (prep_sample_to_study.created_at DESC,
    sequenced_sample.idx DESC) so newest-linked rows surface first with a
    deterministic tiebreak. Callers that need to detect truncation pass
    `limit = cap + 1`; if the returned list has length > cap, the
    underlying set exceeded the cap. Accepts either a pool or a
    connection so the helper composes inside an open transaction or
    stands alone (mirrors fetch_biosample_idxs_for_study).
    """
    # Single round trip; the partial index prep_sample_to_study_active_idx
    # covers the pts.retired = false predicate and the join to prep_sample
    # filters out separately-retired prep_samples. Joining sequenced_sample
    # restricts the roster to prep_samples that carry a sequenced subtype.
    rows = await pool_or_conn.fetch(
        "SELECT ss.idx"
        " FROM qiita.prep_sample_to_study pts"
        " JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = pts.prep_sample_idx"
        " JOIN qiita.prep_sample ps ON ps.idx = pts.prep_sample_idx"
        " WHERE pts.study_idx = $1"
        "   AND pts.retired = false"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " ORDER BY pts.created_at DESC, ss.idx DESC"
        " LIMIT $2",
        study_idx,
        limit,
    )
    return [r["idx"] for r in rows]


async def fetch_sequenced_pools_for_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int,
    limit: int,
) -> list[asyncpg.Record]:
    """Return up to `limit` distinct sequenced_pools a study's active
    sequenced_samples sit in, newest run/pool first.

    The study-first join the run-centric pool routes never expose: walks the
    same prep_sample_to_study -> sequenced_sample path as
    fetch_sequenced_sample_idxs_for_study (and the SAME exclusions -- retired
    links, retired supertype prep_samples, ena_status-flagged samples), then
    groups to the distinct pool. `sample_count` is how many of this study's
    qualifying samples fall in each pool (not the pool's full size -- a pool can
    hold other studies' samples). The INNER JOIN on sequenced_pool drops samples
    not yet in a pool (sequenced_pool_idx IS NULL). Each pool carries its run's
    `instrument_model` (platform). Callers that need to detect truncation pass
    `limit = cap + 1`; a returned length > cap means the study spans more pools
    than the cap. Accepts a pool or a connection, mirroring
    fetch_sequenced_sample_idxs_for_study.
    """
    return await pool_or_conn.fetch(
        "SELECT sp.idx AS sequenced_pool_idx, sp.sequencing_run_idx,"
        "       sr.instrument_model, sp.created_at,"
        "       COUNT(DISTINCT ss.idx) AS sample_count"
        " FROM qiita.prep_sample_to_study pts"
        " JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = pts.prep_sample_idx"
        " JOIN qiita.prep_sample ps ON ps.idx = pts.prep_sample_idx"
        " JOIN qiita.sequenced_pool sp ON sp.idx = ss.sequenced_pool_idx"
        " JOIN qiita.sequencing_run sr ON sr.idx = sp.sequencing_run_idx"
        " WHERE pts.study_idx = $1"
        "   AND pts.retired = false"
        f"   AND {ACTIVE_POOL_SAMPLE}"
        " GROUP BY sp.idx, sp.sequencing_run_idx,"
        "          sr.instrument_model, sp.created_at"
        " ORDER BY sp.sequencing_run_idx DESC, sp.idx DESC"
        " LIMIT $2",
        study_idx,
        limit,
    )


async def fetch_sequenced_pool_idxs_for_sequenced_samples(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, sequenced_sample_idxs: list[int]
) -> set[int]:
    """The sequenced_pool idxs holding any of `sequenced_sample_idxs`."""
    rows = await pool_or_conn.fetch(
        "SELECT sequenced_pool_idx FROM qiita.sequenced_sample WHERE idx = ANY($1::bigint[])",
        sequenced_sample_idxs,
    )
    return {r["sequenced_pool_idx"] for r in rows}


async def fetch_held_ena_run_accessions_for_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int,
) -> list[asyncpg.Record]:
    """Every active sequenced_sample this study holds with an ENA run
    accession, as `(ena_run_accession, sequenced_sample_idx, prep_sample_idx,
    sequenced_pool_idx, ena_status)`, regardless of current ena_status --
    the ENA-import re-import driver (`ena_import.batch`) needs both the
    currently-flagged and currently-available rows, to tell candidate (missing
    from a fresh Portal response) from reappeared (flagged, but public again)
    apart. Excludes retired prep_samples, mirroring
    fetch_sequenced_sample_idxs_for_study; a retired sample is gone from every
    other roster already, so it is not a re-check candidate.
    """
    return list(
        await pool_or_conn.fetch(
            "SELECT ss.ena_run_accession, ss.idx AS sequenced_sample_idx,"
            " ss.prep_sample_idx, ss.sequenced_pool_idx, ss.ena_status"
            " FROM qiita.prep_sample_to_study pts"
            " JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = pts.prep_sample_idx"
            " JOIN qiita.prep_sample ps ON ps.idx = pts.prep_sample_idx"
            " WHERE pts.study_idx = $1"
            "   AND pts.retired = false"
            "   AND ps.retired = false"
            "   AND ss.ena_run_accession IS NOT NULL",
            study_idx,
        )
    )


async def update_sequenced_sample_ena_status(
    conn: asyncpg.Connection,
    *,
    ena_run_accession: str,
    ena_status: str | None,
) -> None:
    """Set (or clear, when `ena_status` is None) the ENA availability flag on
    the sequenced_sample carrying `ena_run_accession`, stamping
    `ena_availability_checked_at`. A no-op UPDATE (zero rows matched) is not an
    error: the caller read the run from `fetch_held_ena_run_accessions_for_study`
    before its Browser API lookups, in a separate transaction, and a row a pool
    delete removed in between has nothing left to flag.
    """
    await conn.execute(
        "UPDATE qiita.sequenced_sample"
        " SET ena_status = $2, ena_availability_checked_at = now()"
        " WHERE ena_run_accession = $1",
        ena_run_accession,
        ena_status,
    )


async def set_sequenced_sample_download_failure(
    conn: asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    prep_sample_idx: int,
    ena_run_accession: str,
    failure_reason: str,
    failure_type: FailureType,
) -> bool:
    """Record a download failure on the run's sequenced_sample; False when no row
    in the pool carries both `prep_sample_idx` and `ena_run_accession`."""
    return (
        await conn.fetchval(
            "UPDATE qiita.sequenced_sample"
            " SET download_failure_reason = $4, download_failure_type = $5::qiita.failure_type"
            " WHERE sequenced_pool_idx = $1 AND prep_sample_idx = $2 AND ena_run_accession = $3"
            " RETURNING true",
            sequenced_pool_idx,
            prep_sample_idx,
            ena_run_accession,
            failure_reason,
            failure_type.value,
        )
        is True
    )


async def set_sequenced_sample_reads_source(
    conn: asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
    prep_sample_idx: int,
    ena_run_accession: str,
    reads_source: DownloadSource,
    download_integrity_check: IntegrityCheck,
) -> bool:
    """Record where the run's stored reads came from on its sequenced_sample; False
    when no row in the pool carries both `prep_sample_idx` and `ena_run_accession`."""
    return (
        await conn.fetchval(
            "UPDATE qiita.sequenced_sample"
            " SET reads_source = $4, download_integrity_check = $5"
            " WHERE sequenced_pool_idx = $1 AND prep_sample_idx = $2 AND ena_run_accession = $3"
            " RETURNING true",
            sequenced_pool_idx,
            prep_sample_idx,
            ena_run_accession,
            reads_source.value,
            download_integrity_check.value,
        )
        is True
    )


async def fetch_non_terminal_work_tickets_for_sequenced_sample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: int,
    sequenced_pool_idx: int | None,
) -> list[asyncpg.Record]:
    """Every non-terminal work_ticket scoped to this sample directly
    (`prep_sample_idx`) or to its pool (`sequenced_pool_idx`, e.g. a
    `download-ena-study` ticket), as `(work_ticket_idx, action_id, state)`.

    A flagged run is not auto-cancelled (see `ena_import.batch`); this is the
    read a caller logs so an operator can act through the existing
    `POST /work-ticket/cancel` filter (`routes.work_ticket._resolve_cancel_filter`),
    which this mirrors narrowed to one already-known sample/pool pair rather
    than resolving one from an action_id + run/pool filter.
    """
    rows = await pool_or_conn.fetch(
        "SELECT work_ticket_idx, action_id, state"
        " FROM qiita.work_ticket"
        " WHERE state = ANY($1::qiita.work_ticket_state[])"
        "   AND (prep_sample_idx = $2 OR sequenced_pool_idx = $3)"
        " ORDER BY work_ticket_idx",
        list(NON_TERMINAL_WORK_TICKET_STATES),
        prep_sample_idx,
        sequenced_pool_idx,
    )
    return list(rows)


_POOL_INGEST_DONE_STATES = (WorkTicketState.COMPLETED.value, WorkTicketState.NO_DATA.value)


def newest_ingest_record_sql(
    prep_sample_set: str, *, first_param: int, current_work_ticket_idx: int | None
) -> tuple[str, list[object]]:
    """A SELECT of each prep_sample's newest ingest record, and its bind values.

    `prep_sample_set` is a subquery yielding the prep_sample_idxs asked about. It is
    interpolated into the SQL text, so a caller passes a fixed subquery, never a
    value from a request. The SELECT binds its own values from `$first_param` on.
    It yields one row per prep_sample that has a record: `prep_sample_idx`, the
    record's `work_ticket_idx` and `state`, and `shows_empty`. The records (`INGEST_ACTIONS`) are:

    - its per-sample ingests. One shows it empty when it ended NO_DATA, which it
      does only when its input held no reads. A ticket caller may pass its own idx
      as `current_work_ticket_idx`; it shows the prep_sample empty while still
      running only when it is such an ingest, which asks about its own input after
      finding it empty. Any other caller passes None.
    - the roster-keyed pool ingests (`POOL_ROSTER_INGESTS`) whose roster lists
      it. One shows it empty when it ended COMPLETED or NO_DATA: each mints a range
      for every listed prep_sample that has reads, skipping an empty well or barcode,
      and bcl-convert fails the whole pool on a missing well, so a finished pool
      ingest with no range for a listed prep_sample means it was empty.
    - the live-membership pool ingests (`POOL_MEMBERSHIP_INGEST_ACTION_IDS`) for
      its pool, narrowed to their `ena_run_accessions` when they carry one: records
      that never show it empty (`IngestAction.proves_empty` says why).

    Only the newest record counts, whatever its state. A newer ingest that failed,
    was cancelled or has not finished may have been given reads the older one never
    saw, so it leaves the prep_sample unproven. Newest is submission order (the
    highest work_ticket_idx): a redriven ticket keeps its place.

    `shows_empty` ignores the prep_sample's ranges; a caller asking for proof also
    requires it to have none, since a range means its reads exist.
    """
    args: list[object] = [
        list(PER_SAMPLE_INGEST_ACTION_IDS),
        [a.action_id for a in INGEST_ACTIONS if a.proves_empty],
        [a.action_id for a in POOL_ROSTER_INGESTS],
        [a.roster_key for a in POOL_ROSTER_INGESTS],
        list(POOL_MEMBERSHIP_INGEST_ACTION_IDS),
        ENA_RUN_ACCESSIONS_KEY,
        WorkTicketState.NO_DATA.value,
        list(_POOL_INGEST_DONE_STATES),
        current_work_ticket_idx,
    ]
    p = [f"${first_param + i}" for i in range(len(args))]
    sql = (
        "SELECT DISTINCT ON (record.prep_sample_idx)"
        "       record.prep_sample_idx, record.work_ticket_idx, record.state,"
        "       record.shows_empty"
        "  FROM ("
        "    SELECT wt.prep_sample_idx, wt.work_ticket_idx, wt.state,"
        f"          wt.action_id = ANY({p[1]}::text[])"
        f"          AND (wt.state = {p[6]}::qiita.work_ticket_state"
        f"               OR wt.work_ticket_idx IS NOT DISTINCT FROM {p[8]}::bigint)"
        "            AS shows_empty"
        "      FROM qiita.work_ticket wt"
        f"     WHERE wt.prep_sample_idx IN ({prep_sample_set})"
        f"       AND wt.action_id = ANY({p[0]}::text[])"
        "    UNION ALL"
        "    SELECT ss.prep_sample_idx, wt.work_ticket_idx, wt.state,"
        f"          wt.action_id = ANY({p[1]}::text[])"
        f"          AND wt.state = ANY({p[7]}::qiita.work_ticket_state[]) AS shows_empty"
        "      FROM qiita.sequenced_sample ss"
        "      JOIN qiita.work_ticket wt ON wt.sequenced_pool_idx = ss.sequenced_pool_idx"
        f"     JOIN unnest({p[2]}::text[], {p[3]}::text[]) AS roster(action_id, roster_key)"
        "        ON roster.action_id = wt.action_id"
        f"     WHERE ss.prep_sample_idx IN ({prep_sample_set})"
        "       AND wt.action_context -> roster.roster_key @> jsonb_build_array("
        "             jsonb_build_object('prep_sample_idx', ss.prep_sample_idx))"
        "    UNION ALL"
        "    SELECT ss.prep_sample_idx, wt.work_ticket_idx, wt.state, false AS shows_empty"
        "      FROM qiita.sequenced_sample ss"
        "      JOIN qiita.work_ticket wt ON wt.sequenced_pool_idx = ss.sequenced_pool_idx"
        f"     WHERE ss.prep_sample_idx IN ({prep_sample_set})"
        f"       AND wt.action_id = ANY({p[4]}::text[])"
        f"       AND (NOT wt.action_context ? {p[5]}::text"
        f"            OR wt.action_context -> {p[5]}::text ? ss.ena_run_accession)"
        "  ) record"
        " ORDER BY record.prep_sample_idx, record.work_ticket_idx DESC"
    )
    return sql, args


async def fetch_empty_ingest_tickets(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idxs: Sequence[int],
    current_work_ticket_idx: int | None,
) -> dict[int, int]:
    """For each of `prep_sample_idxs` whose newest ingest read it and found it empty,
    that ingest's work_ticket_idx; any other prep_sample is absent.

    A prep_sample with no `sequence_range` was ingested empty, was never ingested, or
    has an ingest that failed or has not finished, and only its ingest records tell
    these apart: `newest_ingest_record_sql` says which records count and when one
    shows the prep_sample empty. A prep_sample that has a range is absent whatever
    its tickets say: its reads exist.
    """
    newest, args = newest_ingest_record_sql(
        "SELECT unnest($1::bigint[])",
        first_param=2,
        current_work_ticket_idx=current_work_ticket_idx,
    )
    rows = await pool_or_conn.fetch(
        "SELECT newest.prep_sample_idx, newest.work_ticket_idx"
        f"  FROM ({newest}) newest"
        " WHERE newest.shows_empty"
        "   AND NOT EXISTS ("
        "     SELECT 1 FROM qiita.sequence_range sr"
        "      WHERE sr.prep_sample_idx = newest.prep_sample_idx"
        "   )",
        list(prep_sample_idxs),
        *args,
    )
    return {r["prep_sample_idx"]: r["work_ticket_idx"] for r in rows}

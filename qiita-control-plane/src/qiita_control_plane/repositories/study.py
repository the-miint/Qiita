"""Repository functions and composers for the qiita.study tables.

Functions take an asyncpg.Connection as their first positional argument,
never acquire their own connection, and never open their own top-level
transaction; the caller controls transaction scope so multiple writes
compose atomically on one connection. The `create_study` composer guards
on `conn.is_in_transaction()` at entry and raises if the caller forgot
to wrap the call in a transaction.
"""

import json
from collections.abc import Collection

import asyncpg
from qiita_common.models import (
    EXPORT_ENTITY_ID,
    StudyLookupKey,
    StudyRecordView,
    Tier,
    TraditionalKnowledgeAnswer,
    check_legacy_idx,
)

from . import RowLock, require_transaction, row_lock_clause, update_row
from .exported_entity import EntityKind, export_entity_id_lookup, export_entity_id_select
from .study_access import insert_study_access

_STUDY_RETURNING_COLS = (
    "idx, owner_idx, principal_investigator_idx, title, alias,"
    " description, abstract, funding, ena_study_accession,"
    " bioproject_accession, notes, last_submission_at, submission_error,"
    " extra_metadata, default_tier, traditional_knowledge,"
    " traditional_knowledge_answered_by_idx, traditional_knowledge_answered_at,"
    " created_by_idx, created_at, updated_at, " + export_entity_id_select(EntityKind.STUDY)
)

# Each lookup key's (column expression, join) over `qiita.study`; see
# `_BIOSAMPLE_LOOKUP_SQL` in repositories/biosample.py for why it is a closed mapping.
_STUDY_LOOKUP_SQL: dict[StudyLookupKey, tuple[str, str]] = {
    "bioproject_accession": ("study.bioproject_accession", ""),
    "ena_study_accession": ("study.ena_study_accession", ""),
    EXPORT_ENTITY_ID: export_entity_id_lookup(EntityKind.STUDY),
}


async def fetch_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    study_idx: int,
    *,
    lock: RowLock | None = None,
) -> asyncpg.Record | None:
    """Return the qiita.study row for the given idx, or None if no match.

    The returned record carries `extra_metadata` as a JSONB-text string
    when present; the caller is responsible for `json.loads` if a dict
    shape is needed (mirrors the create-route pattern). Accepts either
    a pool or a connection so the helper composes inside an open
    transaction or stands alone.

    `lock` takes that row lock on the study; see row_lock_clause.
    """
    sql = f"SELECT {_STUDY_RETURNING_COLS} FROM qiita.study WHERE idx = $1"
    sql += row_lock_clause(pool_or_conn, lock)
    return await pool_or_conn.fetchrow(sql, study_idx)


async def hold_studies(
    conn: asyncpg.Connection, study_idxs: Collection[int], *, timeout: float
) -> set[int]:
    """Lock the studies FOR KEY SHARE until the caller's transaction ends, so that their
    owners cannot change (`auth.ownership_transfer`). Returns those that exist. A wait
    of more than `timeout` seconds raises TimeoutError.

    For a transaction that acts on the owner or the access it reads next. It is taken
    before any access row or biosample, and in idx order, as a transfer locks them: an
    insert that names the study takes this same lock for its foreign key, and a
    transaction already holding such a row would then wait for a transfer that is
    waiting for the row."""
    require_transaction(conn)
    rows = await conn.fetch(
        "SELECT idx FROM qiita.study WHERE idx = ANY($1::bigint[]) ORDER BY idx FOR KEY SHARE",
        list(study_idxs),
        timeout=timeout,
    )
    return {r["idx"] for r in rows}


async def fetch_study_idxs_by_natural_key(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    values: list[str],
    key: StudyLookupKey = "bioproject_accession",
) -> dict[str, int]:  # same-pattern-ok: biosample has a tube key and drops
    # retired rows; study has neither
    """Return `{value: study_idx}` for every value in `values` that resolves to
    a qiita.study row via the natural key named by `key` (default
    bioproject_accession). Values absent from the table are omitted from the
    returned map.

    The study table has no soft-delete column, so every key in the result
    is a live row.
    """
    if key not in _STUDY_LOOKUP_SQL:
        raise ValueError(f"invalid study lookup key: {key!r}")
    if not values:
        return {}
    column_sql, join_sql = _STUDY_LOOKUP_SQL[key]
    rows = await pool_or_conn.fetch(
        f"SELECT study.idx, {column_sql} AS lookup_value FROM qiita.study{join_sql}"
        f" WHERE {column_sql} = ANY($1::text[])",
        values,
    )
    resolved = {r["lookup_value"]: r["idx"] for r in rows}
    return resolved


async def fetch_study_idx_by_either_ena_accession(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    accession: str,
) -> int | None:
    """Return the study_idx whose `bioproject_accession` or `ena_study_accession`
    equals `accession`, or None.

    For a caller that only has one accession of unknown kind -- e.g. a batch
    item's `ena_study_accession`, which validates as either a BioProject or a
    secondary study accession (`qiita_common.insdc_accession`) -- and does not
    yet know which column it would have landed in. Unlike
    `get_or_create_study_by_ena_accessions`, this never creates a row and does
    not require both accessions.
    """
    return await pool_or_conn.fetchval(
        "SELECT idx FROM qiita.study WHERE bioproject_accession = $1 OR ena_study_accession = $1",
        accession,
    )


async def insert_study(
    conn: asyncpg.Connection,
    *,
    owner_idx: int,
    created_by_idx: int,
    title: str,
    principal_investigator_idx: int | None = None,
    alias: str | None = None,
    description: str | None = None,
    abstract: str | None = None,
    funding: str | None = None,
    ena_study_accession: str | None = None,
    bioproject_accession: str | None = None,
    notes: str | None = None,
    extra_metadata: dict | None = None,
    default_tier: Tier | None = None,
    idx: int | None = None,
) -> int:
    """Insert one row into qiita.study and return its idx.

    Exposes every column the caller may legitimately set on a fresh row.
    `default_tier=None` falls back to Tier.MEMBER, the column's own DEFAULT
    (the INSERT always names the column, so the DEFAULT itself never fires).
    `idx=None` mints the idx from the identity; an explicit `idx` must lie
    in the band reserved below LEGACY_IDX_RESERVED_CEILING (see
    ``check_legacy_idx``).

    Raises ValueError on an explicit `idx` outside that band, and
    asyncpg.PostgresError on FK violation (e.g., a non-existent
    `principal_investigator_idx`), trigger rejection (e.g., owner is
    not a user-kind principal), or an explicit `idx` already in use
    (UniqueViolationError on study_pkey).
    """
    check_legacy_idx("study", idx)

    # Serialize the JSONB column once so asyncpg ships it as text + ::jsonb.
    extra_metadata_json = json.dumps(extra_metadata) if extra_metadata is not None else None

    # Single INSERT carrying every settable column; unset optional columns
    # receive NULL, except default_tier (see the docstring).
    columns = (
        "owner_idx, principal_investigator_idx, title, alias,"
        " description, abstract, funding, ena_study_accession,"
        " bioproject_accession, notes, extra_metadata, default_tier,"
        " created_by_idx"
    )
    values = "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12::qiita.tier, $13"
    if idx is None:
        sql = f"INSERT INTO qiita.study ({columns}) VALUES ({values}) RETURNING idx"
        idx_args: tuple[int, ...] = ()
    else:
        # idx is GENERATED ALWAYS, so an explicit value needs OVERRIDING SYSTEM VALUE.
        sql = (
            f"INSERT INTO qiita.study (idx, {columns}) OVERRIDING SYSTEM VALUE"
            f" VALUES ($14, {values}) RETURNING idx"
        )
        idx_args = (idx,)
    study_idx = await conn.fetchval(
        sql,
        owner_idx,
        principal_investigator_idx,
        title,
        alias,
        description,
        abstract,
        funding,
        ena_study_accession,
        bioproject_accession,
        notes,
        extra_metadata_json,
        default_tier if default_tier is not None else Tier.MEMBER,
        created_by_idx,
        *idx_args,
    )
    return study_idx


# Columns this repo's PATCH composer is allowed to write. Held as a
# frozenset so unknown column names are rejected at the repo boundary
# rather than reaching the SQL builder. owner_idx is intentionally
# excluded (`auth.ownership_transfer` changes it); default_tier is
# intentionally excluded (its policy-shape needs its own design); the
# submission-tracking columns are intentionally excluded (subsystem-owned,
# and this route is owner-accessible).
STUDY_PATCHABLE_COLUMNS: frozenset[str] = frozenset(
    {
        "title",
        "alias",
        "description",
        "abstract",
        "funding",
        "ena_study_accession",
        "bioproject_accession",
        "notes",
        "extra_metadata",
        "principal_investigator_idx",
    }
)

# Columns serialized + cast as JSONB by the UPDATE composer. The
# update_row helper json.dumps the value and emits `$N::jsonb`.
_STUDY_JSONB_COLUMNS: frozenset[str] = frozenset({"extra_metadata"})


async def update_study(
    conn: asyncpg.Connection,
    study_idx: int,
    *,
    fields: dict[str, object],
) -> asyncpg.Record | None:
    """Update the named columns on the study row, return the post-UPDATE row.

    Thin wrapper around the shared update_row composer that pins the
    table, allowlist, RETURNING shape, and JSONB-cast column set for
    qiita.study. See update_row for the field-validation and
    explicit-null semantics; see fetch_study for the returned column
    list.
    """
    return await update_row(
        conn,
        table="qiita.study",
        row_idx=study_idx,
        fields=fields,
        allowlist=STUDY_PATCHABLE_COLUMNS,
        returning_cols=_STUDY_RETURNING_COLS,
        jsonb_cols=_STUDY_JSONB_COLUMNS,
        repo_name="update_study",
    )


async def set_study_traditional_knowledge(
    conn: asyncpg.Connection,
    study_idx: int,
    *,
    answer: TraditionalKnowledgeAnswer,
    answered_by_idx: int,
) -> asyncpg.Record:
    """Record the owner's traditional-knowledge answer, who gave it and when, and
    return the post-UPDATE row (fetch_study's columns). The `study_set_updated_at`
    trigger bumps `updated_at`, which the study's ETag derives from, on every call.

    The caller holds the study's row lock (fetch_study with lock="update"), so a
    missing study raises rather than answering None.
    """
    row = await conn.fetchrow(
        "UPDATE qiita.study SET traditional_knowledge = $2,"
        " traditional_knowledge_answered_by_idx = $3,"
        " traditional_knowledge_answered_at = now()"
        f" WHERE idx = $1 RETURNING {_STUDY_RETURNING_COLS}",
        study_idx,
        answer,
        answered_by_idx,
    )
    if row is None:
        raise RuntimeError(f"study {study_idx} is gone, though the caller holds its row lock")
    return row


async def create_study(
    conn: asyncpg.Connection,
    *,
    owner_idx: int,
    created_by_idx: int,
    title: str,
    principal_investigator_idx: int | None = None,
    alias: str | None = None,
    description: str | None = None,
    abstract: str | None = None,
    funding: str | None = None,
    ena_study_accession: str | None = None,
    bioproject_accession: str | None = None,
    notes: str | None = None,
    extra_metadata: dict | None = None,
    default_tier: Tier | None = None,
    idx: int | None = None,
) -> asyncpg.Record:
    """Create a study and the owner's auto-granted ADMIN study_access row.

    The caller must wrap the call in `async with conn.transaction():`;
    the guard at entry raises RuntimeError otherwise so partial failure
    cannot leave a study row without its access grant. `idx` is passed to
    `insert_study`, which documents the explicit-idx contract.
    """
    # Fail-fast guard against caller forgetting to wrap in a transaction.
    require_transaction(conn)

    # Step a: insert the study row.
    study_idx = await insert_study(
        conn,
        owner_idx=owner_idx,
        created_by_idx=created_by_idx,
        title=title,
        principal_investigator_idx=principal_investigator_idx,
        alias=alias,
        description=description,
        abstract=abstract,
        funding=funding,
        ena_study_accession=ena_study_accession,
        bioproject_accession=bioproject_accession,
        notes=notes,
        extra_metadata=extra_metadata,
        default_tier=default_tier,
        idx=idx,
    )

    # Step b: auto-grant the owner ADMIN access on the freshly created study, so
    # the owner appears in study_access queries even though the owner bypass in
    # `auth.guards.require_study_access` would admit them without a row.
    # granted_by_idx is the caller: the owner on self-create, the on-behalf actor
    # otherwise.
    await insert_study_access(
        conn,
        study_idx=study_idx,
        principal_idx=owner_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=created_by_idx,
    )

    # Step c: read the row back. Its export_entity_id is minted by an AFTER
    # INSERT trigger, so the INSERT's own RETURNING could not carry it.
    created_row = await fetch_study(conn, study_idx)
    return created_row


class EnaStudyAccessionConflictError(Exception):
    """Raised when an incoming (bioproject_accession, ena_study_accession)
    pair resolves to two different qiita.study rows, or to one row whose
    own recorded accession disagrees with it. A pair matching zero studies
    is a miss, not an error -- the caller creates.
    """

    def __init__(
        self,
        *,
        bioproject_accession: str,
        ena_study_accession: str | None,
        detail: str,
    ) -> None:
        self.bioproject_accession = bioproject_accession
        self.ena_study_accession = ena_study_accession
        super().__init__(
            f"bioproject_accession={bioproject_accession!r},"
            f" ena_study_accession={ena_study_accession!r}: {detail}"
        )


# Constraint names create_study's underlying INSERT can trip when a
# concurrent caller wins the race for the same accession; used by
# get_or_create_study_by_ena_accessions to distinguish "lost the create
# race" from any other UniqueViolationError.
_STUDY_ACCESSION_UNIQUE_CONSTRAINTS = frozenset(
    {"study_bioproject_accession_unique", "study_ena_study_accession_unique"}
)


# pg_advisory_xact_lock(class, key) class serializing the creation of one
# study per bioproject accession; allocated in repositories/__init__'s registry,
# distinct from sequencing_run's.
STUDY_ACCESSION_LOCK_CLASS = 0x0574_0001


# Outlasts a creating import's open registration transaction; see POOL_LOCK_WAIT_TIMEOUT_S.
STUDY_LOCK_WAIT_TIMEOUT_S = 90.0


async def lock_study_accession(conn: asyncpg.Connection, *, bioproject_accession: str) -> None:
    """Take the per-accession study-creation advisory lock, held to transaction commit.

    Raises TimeoutError naming the accession after `STUDY_LOCK_WAIT_TIMEOUT_S`.
    Always taken before the sequencing_run lock.
    """
    require_transaction(conn)
    try:
        await conn.execute(
            "SELECT pg_advisory_xact_lock($1, hashtext($2))",
            STUDY_ACCESSION_LOCK_CLASS,
            bioproject_accession,
            timeout=STUDY_LOCK_WAIT_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise TimeoutError(
            f"another import holds {bioproject_accession}; gave up waiting"
            f" {STUDY_LOCK_WAIT_TIMEOUT_S:g}s for it"
        ) from exc


async def get_or_create_study_by_ena_accessions(
    conn: asyncpg.Connection,
    *,
    bioproject_accession: str,
    ena_study_accession: str | None,
    owner_idx: int,
    created_by_idx: int,
    title: str,
) -> tuple[asyncpg.Record, bool]:
    """Race-safe find-or-create for an ENA-study import.

    Positional accession mapping is the caller's responsibility (see
    `ena_import.batch._process_one_study`): this function only
    keys the lookup/insert on the two accession values it is handed --
    it does not itself decide which resolved ENA field maps to which
    column.

    A blank ena_study_accession is absence, stored as NULL rather than
    occupying the unique column.

    Resolves an existing study by either accession before create, raising
    EnaStudyAccessionConflictError on an ambiguous or contradicting pair. On a
    miss, attempts create_study inside `async with conn.transaction():`
    -- a real `BEGIN` if `conn` is not already inside a transaction, a
    `SAVEPOINT` otherwise (asyncpg's `Connection.transaction()` detects
    which; see `_sample_helpers.write_global_metadata_or_diagnose` for
    the same nested-transaction pattern) -- and falls back to the same
    resolver on `asyncpg.UniqueViolationError` from either
    study_bioproject_accession_unique or study_ena_study_accession_unique.
    create_study has no ON CONFLICT variant because it is a two-step
    composer (INSERT + the owner's auto-granted study_access row), so a
    plain `INSERT ... ON CONFLICT DO NOTHING RETURNING` cannot express
    "reuse the existing row's access grant too" -- catch-and-refetch is
    the race-safe shape available to a composer, not a single INSERT.

    Returns (row, created): row is the fetch_study column shape either
    way; created is True only on the insert branch.
    """
    ena_study_accession = (ena_study_accession or "").strip() or None
    existing_row = await _resolve_study_by_ena_accessions(
        conn,
        bioproject_accession=bioproject_accession,
        ena_study_accession=ena_study_accession,
    )
    if existing_row is not None:
        return existing_row, False

    try:
        async with conn.transaction():
            row = await create_study(
                conn,
                owner_idx=owner_idx,
                created_by_idx=created_by_idx,
                title=title,
                ena_study_accession=ena_study_accession,
                bioproject_accession=bioproject_accession,
                # A study an import creates is public, and one matched above keeps
                # its tier: docs/architecture/data-model.md ("Default tiers").
                default_tier=Tier.PUBLIC,
            )
        return row, True
    except asyncpg.UniqueViolationError as exc:
        if exc.constraint_name not in _STUDY_ACCESSION_UNIQUE_CONSTRAINTS:
            raise
        existing_row = await _resolve_study_by_ena_accessions(
            conn,
            bioproject_accession=bioproject_accession,
            ena_study_accession=ena_study_accession,
        )
        if existing_row is None:
            raise asyncpg.PostgresError(
                "find-or-create on study(bioproject_accession="
                f"{bioproject_accession!r}, ena_study_accession="
                f"{ena_study_accession!r}) collided on insert but the"
                " existing row is not visible"
            ) from exc
        return existing_row, False


async def _resolve_study_by_ena_accessions(
    conn: asyncpg.Connection,
    *,
    bioproject_accession: str,
    ena_study_accession: str | None,
) -> asyncpg.Record | None:
    """Resolve one study row by either accession, or None on a miss.

    Backs both the pre-check and the post-collision refetch in
    get_or_create_study_by_ena_accessions -- one call for both, so they
    can't drift -- and raises EnaStudyAccessionConflictError when the two
    accessions resolve to different studies, or when the one study either
    accession resolves to has a recorded accession that disagrees with it.
    """
    by_bioproject_idxs = await fetch_study_idxs_by_natural_key(
        conn, values=[bioproject_accession], key="bioproject_accession"
    )
    by_bioproject = by_bioproject_idxs.get(bioproject_accession)

    by_ena = None
    if ena_study_accession is not None:
        by_ena_idxs = await fetch_study_idxs_by_natural_key(
            conn, values=[ena_study_accession], key="ena_study_accession"
        )
        by_ena = by_ena_idxs.get(ena_study_accession)

    if by_bioproject is not None and by_ena is not None and by_bioproject != by_ena:
        raise EnaStudyAccessionConflictError(
            bioproject_accession=bioproject_accession,
            ena_study_accession=ena_study_accession,
            detail=(
                f"bioproject_accession resolves to study {by_bioproject} while"
                f" ena_study_accession resolves to study {by_ena}"
            ),
        )

    existing_idx = by_bioproject if by_bioproject is not None else by_ena
    if existing_idx is None:
        return None

    row = await fetch_study(conn, existing_idx)
    row_bioproject = row["bioproject_accession"]
    if row_bioproject is not None and row_bioproject != bioproject_accession:
        raise EnaStudyAccessionConflictError(
            bioproject_accession=bioproject_accession,
            ena_study_accession=ena_study_accession,
            detail=f"study {existing_idx} has bioproject_accession {row_bioproject!r}",
        )
    row_ena = row["ena_study_accession"]
    if row_ena is not None and ena_study_accession is not None and row_ena != ena_study_accession:
        raise EnaStudyAccessionConflictError(
            bioproject_accession=bioproject_accession,
            ena_study_accession=ena_study_accession,
            detail=f"study {existing_idx} has ena_study_accession {row_ena!r}",
        )
    return row


# The full record as a search document: the generated search_vector, which
# holds the full-record text, plus the accessions, which it does not. One
# document, as for the two views below, so a query's words may fall in
# different fields.
_STUDY_FULL_TSVECTOR = (
    "(study.search_vector || to_tsvector('english', concat_ws(' ',"
    " study.bioproject_accession, study.ena_study_accession)))"
)
# The summary fields as a search document: what a caller who may read only a
# study's summary may search (`auth.guards.study_record_view`). Same 'english'
# configuration as the generated search_vector.
_STUDY_SUMMARY_TSVECTOR = (
    "to_tsvector('english', concat_ws(' ', study.title, study.alias,"
    " study.bioproject_accession, study.ena_study_accession))"
)
# The public view's fields as a search document, for a caller whom only a
# study's public default admits: the summary fields plus description, abstract
# and funding, but not the notes.
_STUDY_PUBLIC_TSVECTOR = (
    "to_tsvector('english', concat_ws(' ', study.title, study.alias,"
    " study.description, study.abstract, study.funding,"
    " study.bioproject_accession, study.ena_study_accession))"
)


async def fetch_study_list_candidates(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    principal_idx: int | None,
    all_studies: bool,
    role_reads_full_record: bool,
    include_ungranted_public: bool,
    query: str | None,
    after_study_idx: int | None,
    limit: int,
) -> list[asyncpg.Record]:
    """Up to `limit` studies, highest idx first, that the caller MIGHT
    read, each with the caller's access fields beside its summary columns.

    A prefilter, not the access decision: rows come back when the caller owns
    the study, holds any qiita.study_access row on it, or (with
    `include_ungranted_public`) its default_tier is public; `all_studies`
    (a role bypass) returns every study. The caller decides each row with
    `auth.guards.study_record_view`; the prefilter must stay a superset of what
    that admits.
    `include_ungranted_public=False` is for a caller asking only for studies
    where their own tier reaches above public, which a study they hold no
    grant on can never satisfy — without it, public studies would fill pages
    only to be dropped.

    `query` is a websearch-syntax full-text query, matched only against the
    fields of the view the caller reads of each study, as one document per
    view. The match must be made here, not by the caller: the caller pages past
    every row this returns, so a row that matched only on a field its view hides
    would move the cursor, and a cursor would tell the caller that a hidden
    field holds the words. So the query repeats `study_record_view`'s ladder in
    SQL (`role_reads_full_record` is the caller's role bypass there) and returns
    the view it worked out as `match_view`; the caller raises on a row where the
    two disagree. All three documents use the 'english' configuration, so words
    are stemmed and matched whole.

    `principal_idx=None` is an anonymous caller (`auth.principal.Anonymous`). Two
    lines keep every study that is not public out of that caller's rows, whatever
    the flags: the anonymous arm of the view CASE, which comes first and gives the
    public view to a public-default study and no view to any other (so
    `role_reads_full_record` gives none the full view), and the WHERE term that drops
    a row with no view for that caller (so `all_studies` does not return the hidden
    ones). The prefilter's owner and grant terms match nothing with no principal, so
    the caller gets rows only with `include_ungranted_public=True` or
    `all_studies=True`.

    Keyset paging on idx (`after_study_idx`) never re-reads a skipped row, but
    a page scans down from the highest idx until it has `limit` candidates or
    the table ends: a caller whose readable studies are sparse among many, or a
    narrow `query`, scans that much, and the search is filtered on that scan
    rather than through `study_search_vector_idx`.
    """
    return await pool_or_conn.fetch(
        "SELECT study.idx, study.title, study.alias, study.bioproject_accession,"
        "       study.ena_study_accession, study.default_tier, study.owner_idx,"
        "       study.updated_at, sa.access_tier, v.match_view,"
        f"      {export_entity_id_select('study')}"
        " FROM qiita.study"
        " LEFT JOIN qiita.study_access sa"
        "   ON sa.study_idx = study.idx AND sa.principal_idx = $1"
        " CROSS JOIN LATERAL (SELECT CASE"
        "   WHEN $1::bigint IS NULL THEN"
        "     CASE WHEN study.default_tier = $7::qiita.tier THEN $11::text END"
        "   WHEN $8 OR study.owner_idx = $1 OR sa.access_tier >= study.default_tier"
        "     THEN $9::text"
        "   WHEN sa.access_tier IS NOT NULL THEN $10::text"
        "   WHEN study.default_tier = $7::qiita.tier THEN $11::text"
        " END AS match_view) v"
        " WHERE ($2 OR study.owner_idx = $1 OR sa.access_tier IS NOT NULL"
        "        OR ($6 AND study.default_tier = $7::qiita.tier))"
        "   AND ($1::bigint IS NOT NULL OR v.match_view IS NOT NULL)"
        "   AND ($3::text IS NULL OR CASE v.match_view"
        f"       WHEN $9 THEN {_STUDY_FULL_TSVECTOR} @@ websearch_to_tsquery('english', $3)"
        f"       WHEN $10 THEN {_STUDY_SUMMARY_TSVECTOR}"
        "            @@ websearch_to_tsquery('english', $3)"
        f"       WHEN $11 THEN {_STUDY_PUBLIC_TSVECTOR}"
        "            @@ websearch_to_tsquery('english', $3)"
        "        END)"
        "   AND ($4::bigint IS NULL OR study.idx < $4)"
        " ORDER BY study.idx DESC"
        " LIMIT $5",
        principal_idx,
        all_studies,
        query,
        after_study_idx,
        limit,
        include_ungranted_public,
        Tier.PUBLIC,
        role_reads_full_record,
        StudyRecordView.FULL,
        StudyRecordView.SUMMARY,
        StudyRecordView.PUBLIC,
    )

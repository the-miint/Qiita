"""Repository functions and the import composer for qiita.biosample.

Write functions take an asyncpg.Connection as their first positional
argument, never acquire their own connection, and never open their
own top-level transaction; the caller controls transaction scope.
Composers that perform more than one write guard on
conn.is_in_transaction() at entry. Read functions accept either a
pool or a connection so they compose inside an open transaction or
stand alone.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple

import asyncpg
from qiita_common.models import (
    EXPORT_ENTITY_ID,
    IDX_KEY,
    BiosampleIdentifierKey,
    BiosampleLookupKey,
    FieldDataType,
    Tier,
)

from . import RowLock, require_transaction, row_lock_clause, update_row
from ._sample_helpers import (
    FieldRow,
    ResolvedFieldValue,
    fetch_missing_value_reason_idxs_by_names,
    fetch_study_idxs_by_entity_idx,
    link_entity_to_studies,
    preflight_sample_metadata,
    require_local_study_field_fit,
    require_tiers_read_every_value,
    resolve_local_study_field,
    validate_primary_secondary_studies,
    write_local_metadata_or_diagnose,
    write_sample_metadata,
)
from .biosample_metadata import (
    BIOSAMPLE_METADATA_SPEC,
    BiosampleOwnerIdFieldCollisionError,
    BiosampleOwnerIdMissingValueError,
    insert_owner_biosample_id_metadata,
)
from .exported_entity import EntityKind, export_entity_id_lookup, export_entity_id_select
from .study_access import CallerMetadataTiers

# Owners' ids for their own biosamples sometimes inadvertently contain PII, so an
# owner-biosample-id value requires at least member, whatever the study's
# default or its field's tier: even on a public study, or through a field that
# a study declared lower before its first import, only members (and the roles
# that read every value) see it. The import creates the field at this tier, and
# qiita.biosample_metadata_visibility requires at least this tier for every
# owner-id value; a test pins the two together (docs/architecture/data-model.md,
# "Metadata visibility tiers").
OWNER_BIOSAMPLE_ID_TIER_OVERRIDE: Tier = Tier.MEMBER

# The shape the owner-biosample-id field must have, whether the import creates it
# or reuses an existing one; import_biosample_from_owner_biosample_id's docstring
# says why each part matters. A reused field keeps its own tier: the tier override
# applies only to a field the import creates.
_OWNER_BIOSAMPLE_ID_FIELD_SHAPE = {
    "data_type": FieldDataType.TEXT,
    "unique_in_study": True,
    "enforce_unique_in_study": True,
}


async def insert_biosample(
    conn: asyncpg.Connection,
    *,
    owner_idx: int,
    created_by_idx: int,
    metadata_checklist_idx: int | None = None,
    biosample_accession: str | None = None,
    ena_sample_accession: str | None = None,
    matrix_tube_id: str | None = None,
) -> int:
    """Insert a row into qiita.biosample and return the generated idx.

    Exposes every column the caller may legitimately set on a fresh
    row: the two principal references (required) plus the optional
    checklist link, two external accessions, and matrix_tube_id.

    Raises asyncpg.PostgresError on FK violation or constraint failure.
    """
    return await conn.fetchval(
        "INSERT INTO qiita.biosample ("
        "    owner_idx, created_by_idx, metadata_checklist_idx,"
        "    biosample_accession, ena_sample_accession, matrix_tube_id"
        ") VALUES ($1, $2, $3, $4, $5, $6)"
        " RETURNING idx",
        owner_idx,
        created_by_idx,
        metadata_checklist_idx,
        biosample_accession,
        ena_sample_accession,
        matrix_tube_id,
    )


# Columns returned by both fetch_biosamples_by_idxs and update_biosample so the
# row -> response shaping has a single source of truth.
_BIOSAMPLE_RETURNING_COLS = (
    "idx, owner_idx, metadata_checklist_idx,"
    " (SELECT name FROM qiita.metadata_checklist mc"
    "  WHERE mc.idx = biosample.metadata_checklist_idx) AS metadata_checklist_name,"
    " biosample_accession, ena_sample_accession, matrix_tube_id,"
    " last_submission_at, submission_error,"
    " created_by_idx, created_at, updated_at,"
    " retired, retired_by_idx, retired_at, retire_reason, "
    + export_entity_id_select(EntityKind.BIOSAMPLE)
)


async def fetch_biosamples_by_idxs(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    biosample_idxs: Sequence[int],
    *,
    lock: RowLock | None = None,
) -> dict[int, asyncpg.Record]:
    """Return `{biosample_idx: row}` for every idx in `biosample_idxs` that has a
    qiita.biosample row, retired ones included; an absent idx is omitted.

    Selects every caller-visible column on the row so the
    row -> response shaping has a single source of truth. Accepts
    either a pool or a connection so the helper composes inside an
    open transaction or stands alone.

    `lock` takes that row lock on every returned biosample; see row_lock_clause.
    """
    # Ordered by idx so that concurrent callers locking overlapping sets take
    # the rows in the same order.
    sql = (
        f"SELECT {_BIOSAMPLE_RETURNING_COLS} FROM qiita.biosample"
        " WHERE idx = ANY($1::bigint[]) ORDER BY idx"
    )
    sql += row_lock_clause(pool_or_conn, lock)
    rows = await pool_or_conn.fetch(sql, list(biosample_idxs))
    by_idx = {r["idx"]: r for r in rows}
    return by_idx


async def fetch_biosample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    biosample_idx: int,
    *,
    lock: RowLock | None = None,
) -> asyncpg.Record | None:
    """`fetch_biosamples_by_idxs` for one idx: its row, or None on miss."""
    rows = await fetch_biosamples_by_idxs(pool_or_conn, [biosample_idx], lock=lock)
    row = rows.get(biosample_idx)
    return row


# Columns this repo's PATCH composer is allowed to write. Held as a
# frozenset so unknown column names are rejected at the repo boundary
# rather than reaching the SQL builder.
BIOSAMPLE_PATCHABLE_COLUMNS: frozenset[str] = frozenset(
    {
        "metadata_checklist_idx",
        "owner_idx",
        "biosample_accession",
        "ena_sample_accession",
        "matrix_tube_id",
        "last_submission_at",
        "submission_error",
    }
)


async def update_biosample(
    conn: asyncpg.Connection,
    biosample_idx: int,
    *,
    fields: dict[str, object],
) -> asyncpg.Record | None:
    """Update the named columns on the biosample row, return the post-UPDATE row.

    Thin wrapper around the shared update_row composer that pins the
    table, allowlist, and RETURNING shape for qiita.biosample. See
    update_row for the field-validation and explicit-null semantics;
    see fetch_biosamples_by_idxs for the returned column list.
    """
    return await update_row(
        conn,
        table="qiita.biosample",
        row_idx=biosample_idx,
        fields=fields,
        allowlist=BIOSAMPLE_PATCHABLE_COLUMNS,
        returning_cols=_BIOSAMPLE_RETURNING_COLS,
        repo_name="update_biosample",
    )


async def resolve_or_import_biosample_by_ena_accession(
    conn: asyncpg.Connection,
    *,
    ena_sample_accession: str,
    study_idx: int,
    owner_idx: int,
    caller_idx: int,
    owner_biosample_id_field_name: str,
    owner_biosample_id_value: str,
    metadata: dict[str, str],
    local_metadata: dict[str, str],
    metadata_checklist_idx: int,
    tiers: CallerMetadataTiers,
) -> tuple[int, bool]:
    """Find a biosample by ena_sample_accession, importing it with its metadata
    when absent. Returns (idx, created).

    An ENA BioSample recurring across studies converges on one row: the found
    branch returns the existing idx and writes nothing, so a later study never
    overwrites the first import's values through the shared global-field slot.
    Linking that existing biosample to the later study is the caller's next step.

    `metadata` keys must name global fields; `local_metadata` is written as
    purely-local TEXT, which is the only way to retain a tag whose name collides
    with a global field the caller declined to map (ENA's environmental-context
    tags are spelled exactly like their ENVO-typed globals, and its values are
    submitter free text).

    tiers is the caller's, and must meet `require_tiers_read_every_value` on
    study_idx: the `local_metadata` writes check no tier.
    """
    require_transaction(conn)

    existing_idx = await conn.fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        ena_sample_accession,
    )
    if existing_idx is not None:
        return existing_idx, False

    try:
        # Savepoint: a concurrent import of the same accession loses the unique
        # and must roll back to the read below, not abort the caller's run.
        async with conn.transaction():
            result = await import_biosample_from_owner_biosample_id(
                conn,
                primary_study_idx=study_idx,
                owner_idx=owner_idx,
                caller_idx=caller_idx,
                owner_biosample_id_field_name=owner_biosample_id_field_name,
                owner_biosample_id_value=owner_biosample_id_value,
                metadata=metadata,
                tiers=tiers,
                metadata_checklist_idx=metadata_checklist_idx,
                ena_sample_accession=ena_sample_accession,
            )
            for display_name, value in sorted(local_metadata.items()):
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=result.biosample_idx,
                    study_idx=study_idx,
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value=value,
                    caller_idx=caller_idx,
                )
    except asyncpg.UniqueViolationError:
        raced_idx = await conn.fetchval(
            "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
            ena_sample_accession,
        )
        if raced_idx is None:
            raise
        return raced_idx, False
    return result.biosample_idx, True


async def fetch_biosample_idxs_for_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int,
    limit: int,
    among_idxs: Sequence[int] | None = None,
) -> list[int]:
    """Return up to `limit` biosample idxs linked to study_idx, newest-linked first.

    With `among_idxs`, only those idxs are considered. Excludes retired links
    and retired biosamples. Callers that need to detect truncation pass
    `limit = cap + 1`; if the returned list has length > cap, the underlying
    set exceeded the cap. Accepts either a pool or a connection so the helper
    composes inside an open transaction or stands alone.
    """
    # The retired-link predicate is index-covered; the join filters
    # out separately-retired biosamples.
    rows = await pool_or_conn.fetch(
        "SELECT bts.biosample_idx"
        " FROM qiita.biosample_to_study bts"
        " JOIN qiita.biosample b ON b.idx = bts.biosample_idx"
        " WHERE bts.study_idx = $1"
        "   AND bts.retired = false"
        "   AND b.retired = false"
        "   AND ($3::bigint[] IS NULL OR bts.biosample_idx = ANY($3::bigint[]))"
        " ORDER BY bts.created_at DESC, bts.biosample_idx DESC"
        " LIMIT $2",
        study_idx,
        limit,
        None if among_idxs is None else list(among_idxs),
    )
    return [r["biosample_idx"] for r in rows]


async def fetch_linked_biosample_export_ids(
    conn: asyncpg.Connection, *, study_idx: int, export_entity_ids: Sequence[str]
) -> set[str]:
    """The members of `export_entity_ids` that name a biosample with an active
    (unretired) link to `study_idx`. A retired link means the study has lost
    permission to use the biosample. Takes a connection so it reads inside the
    caller's transaction.
    """
    rows = await conn.fetch(
        "SELECT ee.export_entity_id"
        "  FROM qiita.exported_entity ee"
        "  JOIN qiita.biosample_to_study bts"
        "    ON bts.biosample_idx = ee.biosample_idx"
        "   AND bts.study_idx = $1"
        "   AND NOT bts.retired"
        " WHERE ee.export_entity_id = ANY($2::text[])",
        study_idx,
        list(export_entity_ids),
    )
    linked = {row["export_entity_id"] for row in rows}
    return linked


async def fetch_retired_holders_of_values(
    conn: asyncpg.Connection,
    *,
    study_field_idx: int,
    values: Sequence[str],
) -> dict[str, str]:
    """Return `{value: export_entity_id}` for each of `values` that a retired
    biosample holds through the text study field `study_field_idx`."""
    rows = await conn.fetch(
        "SELECT m.value_text, ee.export_entity_id"
        "  FROM qiita.biosample_metadata m"
        "  JOIN qiita.biosample b ON b.idx = m.biosample_idx AND b.retired"
        "  JOIN qiita.exported_entity ee ON ee.biosample_idx = b.idx"
        " WHERE m.biosample_study_field_idx = $1 AND m.value_text = ANY($2::text[])",
        study_field_idx,
        list(values),
    )
    return {r["value_text"]: r["export_entity_id"] for r in rows}


# Each lookup key's (column expression, join) over `qiita.biosample`. Only text from
# this closed mapping reaches the SQL, since identifiers cannot be bound.
_BIOSAMPLE_LOOKUP_SQL: dict[BiosampleLookupKey, tuple[str, str]] = {
    "biosample_accession": ("biosample.biosample_accession", ""),
    "ena_sample_accession": ("biosample.ena_sample_accession", ""),
    "matrix_tube_id": ("biosample.matrix_tube_id", ""),
    EXPORT_ENTITY_ID: export_entity_id_lookup(EntityKind.BIOSAMPLE),
}


async def fetch_biosample_idxs_by_natural_key(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    key: BiosampleLookupKey,
    values: list[str],
    include_retired: bool = False,
) -> dict[str, int]:  # same-pattern-ok: biosample has a tube key and drops
    # retired rows; study has neither
    """Return `{value: biosample_idx}` for every value in `values` that
    resolves to a qiita.biosample row via the natural key named by `key`.

    Values absent from the table are omitted from the returned map, so a caller
    can detect misses by set-difference against the input `values`. So are
    values carried only by retired rows, unless `include_retired` is set.
    """
    if key not in _BIOSAMPLE_LOOKUP_SQL:
        raise ValueError(f"invalid biosample lookup key: {key!r}")
    if not values:
        return {}
    column_sql, join_sql = _BIOSAMPLE_LOOKUP_SQL[key]
    rows = await pool_or_conn.fetch(
        f"SELECT biosample.idx, {column_sql} AS lookup_value FROM qiita.biosample{join_sql}"
        f" WHERE {column_sql} = ANY($1::text[])"
        "   AND (biosample.retired = false OR $2)",
        values,
        include_retired,
    )
    resolved = {r["lookup_value"]: r["idx"] for r in rows}
    return resolved


async def fetch_biosample_idxs_by_identifier(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    key: BiosampleIdentifierKey,
    values: list[str],
    include_retired: bool = False,
) -> dict[str, int]:
    """`fetch_biosample_idxs_by_natural_key`, also taking a biosample's idx as the key.
    Under `idx` as under every other key, a value that names no biosample, or a retired
    one without `include_retired`, is absent."""
    if key == IDX_KEY:
        # Keep the idxs that have a biosample row, dropping retired ones unless asked
        rows_by_idx = await fetch_biosamples_by_idxs(pool_or_conn, [int(v) for v in values])
        resolved = {
            value: int(value)
            for value in values
            if (row := rows_by_idx.get(int(value))) is not None
            and (include_retired or not row["retired"])
        }
        return resolved
    resolved = await fetch_biosample_idxs_by_natural_key(
        pool_or_conn, key=key, values=values, include_retired=include_retired
    )
    return resolved


async def fetch_active_study_idxs_by_biosample_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    biosample_idxs: Sequence[int],
) -> dict[int, list[int]]:
    """`fetch_study_idxs_by_biosample_idx` with retired links excluded."""
    links = await fetch_study_idxs_by_biosample_idx(
        pool_or_conn, biosample_idxs, include_retired=False
    )
    return links


async def fetch_study_idxs_by_biosample_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    biosample_idxs: Sequence[int],
    *,
    include_retired: bool,
) -> dict[int, list[int]]:
    """The biosample arm of `fetch_study_idxs_by_entity_idx`."""
    links = await fetch_study_idxs_by_entity_idx(
        pool_or_conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idxs=biosample_idxs,
        include_retired=include_retired,
    )
    return links


@dataclass(frozen=True)
class BiosampleImportResult:
    """Result of importing one biosample with its owner-id field.

    owner_id_biosample_study_field_* name the biosample_study_field
    row that holds the owner-biosample-id for this study — the
    purely-local, member-tier-restricted field flagged
    is_owner_biosample_id=True on the associated biosample_metadata
    row.
    """

    biosample_idx: int
    owner_id_biosample_study_field_idx: int
    owner_id_biosample_study_field_created: bool
    # With defer_metadata_write: the validated, parsed metadata NOT yet written,
    # for the caller to write in a batch. None when the composer wrote it.
    deferred_metadata: Sequence[ResolvedFieldValue] | None = None


def require_owner_biosample_id_field_fit(*, study_idx: int, field: FieldRow) -> None:
    """Raise unless an existing study field fits `_OWNER_BIOSAMPLE_ID_FIELD_SHAPE`,
    the shape the import creates the owner-biosample-id field with, so a field the
    import would refuse is refused before it is reused; the error names the field."""
    # Only a global-field row lacks unique_in_study, and it is not a study field.
    if field.unique_in_study is None:
        raise ValueError(f"{field.display_name!r} is a global field row, not a study field")
    require_local_study_field_fit(
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=study_idx,
        display_name=field.display_name,
        study_field_idx=field.idx,
        found_global_field_idx=field.global_field_idx,
        found_data_type=field.data_type,
        found_unique_in_study=field.unique_in_study,
        **_OWNER_BIOSAMPLE_ID_FIELD_SHAPE,
    )


async def import_biosample_from_owner_biosample_id(
    conn: asyncpg.Connection,
    *,
    primary_study_idx: int,
    secondary_study_idxs: Sequence[int] = (),
    owner_idx: int,
    owner_biosample_id_field_name: str,
    owner_biosample_id_value: str,
    caller_idx: int,
    metadata: dict[str, str],
    tiers: CallerMetadataTiers,
    metadata_checklist_idx: int | None = None,
    biosample_accession: str | None = None,
    ena_sample_accession: str | None = None,
    matrix_tube_id: str | None = None,
    global_internal_names: bool = False,
    defer_metadata_write: bool = False,
) -> BiosampleImportResult:
    """Import one biosample with its owner-id and any supplied metadata.

    With `defer_metadata_write`, the metadata is validated and parsed exactly
    as it would be for the write, but returned in `deferred_metadata` instead of
    written; the caller must write it (`insert_new_entities_metadata_batch`, or
    `write_resolved_metadata_entries`) in the same transaction. The bulk import
    uses this to write a whole batch's metadata at once.

    Creates the biosample, links it to primary_study_idx plus every
    entry in secondary_study_idxs, writes any supplied metadata on
    primary_study_idx, and writes the owner-biosample-id value against
    a purely-local biosample_study_field on primary_study_idx flagged
    is_owner_biosample_id=True. Returns a BiosampleImportResult naming
    the new biosample plus the owner-biosample-id field row.

    Each metadata key resolves against primary_study_idx: a global
    field's display_name (or its internal_name when global_internal_names
    is set) writes globally (auto-creating the linked study field on first
    use); an existing purely-local study field writes locally by
    display_name; an existing study-local alias of a global field writes
    through to that global field. No new purely-local field is ever created
    for a metadata key — only the owner-biosample-id field is created on
    import. tiers is the caller's, and must meet
    `require_tiers_read_every_value` on primary_study_idx, since the
    owner-biosample-id write checks no tier.

    primary_study_idx owns the globally-linked field rows and the
    owner-biosample-id local field row; secondary studies share the
    value through the global field slot but do not own the field
    row. The asymmetry mirrors import_sequenced_prep_sample so the
    composers stay parallel. The current POST
    /api/v1/study/{study_idx}/biosample route only ever passes the
    path study as primary with no secondaries: biosamples are created
    *for a study* so they naturally start with one link, whereas
    prep_samples are created *for a sequencing run* which is not
    scoped to a single study. The multi-study path is kept available
    on the composer so a future route or admin tool can exercise it
    without reshaping this function.

    primary_study_idx must not also appear in secondary_study_idxs;
    ValueError otherwise.

    The metadata dict maps biosample_global_field.display_name to a
    text value; values are parsed into the Python type matching the
    global field's data_type before insert. A text value matching a
    qiita.missing_value_reason name is recorded as
    value_missing_reason_idx rather than typed-parsed; a text value on a
    TERMINOLOGY-typed field that matches a qiita.terminology_term row
    scoped to the field's terminology_idx is recorded as
    value_terminology_term_idx. Validation raises the following; the
    call is atomic under the caller's transaction, so any raise rolls
    back the rows written above it:

        - BiosampleOwnerIdFieldCollisionError when metadata carries an
          entry whose key equals owner_biosample_id_field_name.
        - BiosampleOwnerIdMissingValueError when
          owner_biosample_id_value matches a missing_value_reason name.
        - MetadataUnknownFieldsError when a metadata key matches
          neither a biosample_global_field row nor an existing
          study-local field on primary_study_idx; all unknown names are
          collected in one error.
        - StudyFieldConflictError when a metadata key names a global
          field but primary_study_idx already has a study-local field
          at that display_name bound to a different global (or none).
        - DuplicateGlobalFieldTargetError when two or more metadata
          keys resolve to the same global field (direct + alias, or
          two aliases).
        - MetadataParseError on first failure to coerce a non-marker
          text value into the type its field declares, or on first
          TERMINOLOGY-typed text that does not resolve to a term in the
          field's terminology.
        - LocalWriteOnGloballyLinkedFieldError when
          owner_biosample_id_field_name resolves to a field on
          primary_study_idx that is already globally linked.
        - StudyFieldNotUniqueInStudyError when it resolves to a field
          on primary_study_idx that does not declare unique_in_study,
          so its values cannot identify the study's samples.
        - StudyFieldDataTypeNotTextError when it resolves to a field on
          primary_study_idx declaring a data_type other than text,
          which cannot hold the identifier as the owner submitted it.

    Caller must wrap the call in `async with conn.transaction():`;
    RuntimeError otherwise so partial failure cannot leave orphan
    rows.
    """
    # Fail-fast guard against caller forgetting to wrap in a transaction.
    require_transaction(conn)
    require_tiers_read_every_value(tiers, study_idx=primary_study_idx)

    # Reject primary appearing in the secondary list at the composer boundary.
    validate_primary_secondary_studies(primary_study_idx, secondary_study_idxs)

    # Pre-flight: pure-logic collision check between the owner-id field
    # name and the metadata dict's keys. The owner-id row is special and
    # must not be overwritten/challenged by anything in the general metadata.
    if owner_biosample_id_field_name in metadata:
        raise BiosampleOwnerIdFieldCollisionError(owner_biosample_id_field_name)

    # Resolve every text value that could plausibly be a missing-reason
    # marker in one DB round trip, including the owner-id text. Values are
    # stripped so a padded marker (e.g. " not collected ") still resolves;
    # the set covers every value the composer will inspect.
    stripped_owner_id = owner_biosample_id_value.strip()
    candidate_texts = {v.strip() for v in metadata.values()} | {stripped_owner_id}
    known_missing_reasons = await fetch_missing_value_reason_idxs_by_names(conn, candidate_texts)

    # Reject owner-id marker before any DB write: the owner-id row carries
    # an identifier (PII); a missing-value marker is incompatible with that
    # contract.
    if stripped_owner_id in known_missing_reasons:
        raise BiosampleOwnerIdMissingValueError(
            owner_biosample_id_value, known_missing_reasons[stripped_owner_id]
        )

    bs_idx = await insert_biosample(
        conn,
        owner_idx=owner_idx,
        created_by_idx=caller_idx,
        metadata_checklist_idx=metadata_checklist_idx,
        biosample_accession=biosample_accession,
        ena_sample_accession=ena_sample_accession,
        matrix_tube_id=matrix_tube_id,
    )

    await link_entity_to_studies(
        conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        primary_study_idx=primary_study_idx,
        secondary_study_idxs=secondary_study_idxs,
        caller_idx=caller_idx,
    )

    # tier_override creates the field at OWNER_BIOSAMPLE_ID_TIER_OVERRIDE (the
    # constant says why). The resolver refuses a resolved row that contradicts
    # _OWNER_BIOSAMPLE_ID_FIELD_SHAPE.
    (
        field_idx,
        field_created,
        _resolved_row,
    ) = await resolve_local_study_field(
        conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=primary_study_idx,
        display_name=owner_biosample_id_field_name,
        created_by_idx=caller_idx,
        required=True,
        tier_override=OWNER_BIOSAMPLE_ID_TIER_OVERRIDE,
        **_OWNER_BIOSAMPLE_ID_FIELD_SHAPE,
    )

    await insert_owner_biosample_id_metadata(
        conn,
        biosample_idx=bs_idx,
        biosample_study_field_idx=field_idx,
        value_text=owner_biosample_id_value,
        created_by_idx=caller_idx,
    )

    # Validate and write the supplied metadata against primary_study_idx: a
    # global field writes through its slot, an existing study-local field
    # writes locally. The pre-resolved marker set is reused so no second
    # missing-reason lookup runs; allow_local admits the local-field path.
    if defer_metadata_write:
        deferred = await preflight_sample_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=primary_study_idx,
            metadata=metadata,
            known_missing_reasons=known_missing_reasons,
            allow_local=True,
            global_internal_names=global_internal_names,
            tiers=tiers,
        )
    else:
        deferred = None
        await write_sample_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_idx=primary_study_idx,
            metadata=metadata,
            caller_idx=caller_idx,
            allow_local=True,
            known_missing_reasons=known_missing_reasons,
            global_internal_names=global_internal_names,
            tiers=tiers,
        )

    return BiosampleImportResult(
        biosample_idx=bs_idx,
        owner_id_biosample_study_field_idx=field_idx,
        owner_id_biosample_study_field_created=field_created,
        deferred_metadata=deferred,
    )


class PrepSampleBiosample(NamedTuple):
    """A prep_sample's biosample, with what its read rule and handles need."""

    biosample_idx: int
    owner_idx: int
    retired: bool
    biosample_accession: str | None
    export_entity_id: str | None


async def fetch_biosample_of_prep_samples(
    conn: asyncpg.Pool | asyncpg.Connection, prep_sample_idxs: Sequence[int]
) -> dict[int, PrepSampleBiosample]:
    """Each named prep_sample's biosample, keyed by prep_sample_idx."""
    rows = await conn.fetch(
        "SELECT ps.idx AS prep_sample_idx, bs.idx AS biosample_idx, bs.owner_idx,"
        "  bs.retired, bs.biosample_accession, ee.export_entity_id"
        "  FROM qiita.prep_sample ps JOIN qiita.biosample bs ON bs.idx = ps.biosample_idx"
        "  LEFT JOIN qiita.exported_entity ee ON ee.biosample_idx = bs.idx"
        " WHERE ps.idx = ANY($1::bigint[])",
        list(prep_sample_idxs),
    )
    biosample_by_prep_sample = {
        row["prep_sample_idx"]: PrepSampleBiosample(
            biosample_idx=row["biosample_idx"],
            owner_idx=row["owner_idx"],
            retired=row["retired"],
            biosample_accession=row["biosample_accession"],
            export_entity_id=row["export_entity_id"],
        )
        for row in rows
    }
    return biosample_by_prep_sample

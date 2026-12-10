"""Repository modules holding the SQL for each resource.

Helpers that are not specific to one resource live in this package init.
"""

import json
from collections.abc import Mapping, Sequence
from typing import Literal, get_args

import asyncpg

# Tables whose UPDATEs are composed by update_row below — membership
# tracks a shared composer's callers (not a PATCH surface). The table
# name is interpolated into the SQL, so the set is a closed Literal —
# never widen by accepting caller input directly. The runtime get_args()
# check inside each consumer rejects any string the Literal does not
# cover, since Python does not enforce Literal at runtime on its own.
UpdatableTable = Literal[
    "qiita.biosample",
    "qiita.biosample_study_field",
    "qiita.prep_sample_study_field",
    "qiita.study",
]

RowLock = Literal["update", "share", "key_share"]

_ROW_LOCK_CLAUSES: dict[RowLock, str] = {
    "update": " FOR UPDATE",
    "share": " FOR SHARE",
    "key_share": " FOR KEY SHARE",
}

ExistsEntity = Literal["study", "sequencing_run", "prep_sample", "biosample", "host_filter_profile"]

_EXISTS_ENTITY_TABLES: dict[ExistsEntity, str] = {
    "study": "qiita.study",
    "sequencing_run": "qiita.sequencing_run",
    "prep_sample": "qiita.prep_sample",
    "biosample": "qiita.biosample",
    "host_filter_profile": "qiita.host_filter_profile",
}

# pg advisory-lock keys are int4; mask a bigint (idx, cohort id) into positive
# int4 before pairing it with a lock class. A wrap collision only serializes
# two unrelated holders of the same key for a moment.
INT4_MASK = 0x7FFF_FFFF

# Registry of advisory-lock keys/classes, so a new one is allocated rather
# than invented (each Python site also carries its own "distinct from" note):
#   repositories.block             1-arg, hashtextextended(mask_idx:prep_sample_idx)
#   repositories.sequencing_run    2-arg class POOL_RESOLVE_LOCK_CLASS (pool
#                                  writes vs the download-roster read)
#   repositories.study             2-arg class STUDY_ACCESSION_LOCK_CLASS,
#                                  hashtext(bioproject_accession) (study creation
#                                  through the import's registration commit)
#   repositories.sequence_range    2-arg class PREP_SAMPLE_RANGE_LOCK_CLASS (range
#                                  mint vs the empty-completion writer)
#   repositories.output_equivalence   2-arg class DEFINITION_GROUP_LOCK_CLASS, key 0 (the
#                                  group lock: output-equivalence verdicts vs deprecations)
#   fanout_dispatch                2-arg classes 0x0FA0_0001-3 (cohort kinds)
#   actions.library                1-arg key 4_310_290_149 (exclusion sync)
#   notify.sweeper                 1-arg key 4_310_290_147
#   auth.cli_login_code_sweeper    1-arg key 4_310_290_148
#   scratch_reclaim                1-arg key 4_310_290_150
#   actions.library                1-arg key 4_310_290_151 (genome-link conflict check
#                                  and link writes)
# and, taken inside plpgsql (db/migrations/):
#   qiita.mint_sequence_range      1-arg, hashtext('qiita.sequence_idx_seq') (the
#                                  global range-allocation lock)
#   principal role triggers        1-arg, principal_idx (the auth and role-typed FK
#                                  triggers; tg_principal_must_be_user takes it shared)
#   sequenced_sample ENA experiment trigger   2-arg class 0x0E5A_0001,
#                                  hashtext(ena_experiment_accession) (writers of one
#                                  experiment accession vs its one-biosample check)


# The isolation levels at which a transaction reads every statement from one
# snapshot, as `transaction_isolation` spells them.
SNAPSHOT_ISOLATION_LEVELS = frozenset({"repeatable read", "serializable"})
READ_COMMITTED = "read committed"


async def transaction_isolation(conn: asyncpg.Connection) -> str:
    """The isolation level of the transaction that `conn` is in."""
    return await conn.fetchval("SELECT current_setting('transaction_isolation')")


def require_transaction(conn: asyncpg.Connection) -> None:
    """Raise RuntimeError if conn is not currently inside a transaction.

    Use as the first call in any repository function whose writes must roll
    back atomically on partial failure. asyncpg has no static type that
    expresses the transactional contract, so this is enforced at runtime;
    the offending function appears in the traceback frame above.
    """
    if not conn.is_in_transaction():
        raise RuntimeError(
            "called outside a transaction;"
            " wrap the call in `async with conn.transaction(): ...`"
            " — its writes must roll back atomically on partial failure."
        )


def row_lock_clause(pool_or_conn: asyncpg.Pool | asyncpg.Connection, lock: RowLock | None) -> str:
    """The suffix that takes `lock` on the rows that a SELECT on `pool_or_conn`
    returns, or "" for none.

    A lock holds until its transaction ends, so one asked for on a pool or on a
    connection outside a transaction raises RuntimeError: the statement's own
    implicit transaction would release it at once.
    """
    if lock is None:
        return ""
    if isinstance(pool_or_conn, asyncpg.Pool) or not pool_or_conn.is_in_transaction():
        raise RuntimeError("a row lock needs a connection inside a transaction")
    clause = _ROW_LOCK_CLAUSES[lock]
    return clause


async def fetch_entity_exists(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    entity: ExistsEntity,
    idx: int,
) -> bool:
    """Return True iff `entity`'s table has a row at `idx`; a retired row counts.

    Existence only, for a cheap 404 pre-flight without the full row.
    """
    # The table name is interpolated, so it comes only from the closed map.
    table = _EXISTS_ENTITY_TABLES[entity]
    exists = await pool_or_conn.fetchval(
        f"SELECT EXISTS (SELECT 1 FROM {table} WHERE idx = $1)",
        idx,
    )
    return exists


def validate_patch_fields(
    fields: dict[str, object],
    *,
    allowlist: frozenset[str],
    repo_name: str,
) -> None:
    """Reject empty / unknown-column PATCH inputs at the repo boundary.

    Every update_X composer that takes a column-keyed `fields` dict shares
    the same two failure modes: an empty dict yields an UPDATE with no
    SET clause (SQL error), and an unknown column name reaches the f-string
    SQL builder. Both are misuse at the repo boundary and surface as
    ValueError with messages naming `repo_name` so the traceback points
    at the offending composer. The route layer's Pydantic extra="forbid"
    already covers unknown columns from external callers; this guard
    catches bypass paths (tests, future internal callers).
    """
    # Empty dict — the SQL builder would emit an UPDATE with no SET clause.
    if not fields:
        raise ValueError(f"{repo_name} requires at least one field")

    # Unknown column name — the SQL builder would interpolate it into SET.
    unknown = set(fields) - allowlist
    if unknown:
        raise ValueError(f"{repo_name} rejects non-patchable column(s): {sorted(unknown)}")


async def update_row(
    conn: asyncpg.Connection,
    *,
    table: UpdatableTable,
    row_idx: int,
    fields: dict[str, object],
    allowlist: frozenset[str],
    returning_cols: str,
    jsonb_cols: frozenset[str] = frozenset(),
    repo_name: str,
) -> asyncpg.Record | None:
    """Update the named columns on `table` row idx=row_idx, return the post-UPDATE row.

    `table` is schema-qualified: the composer interpolates it verbatim rather
    than assuming a schema, so a caller already holding a qualified name passes
    it straight through.

    `fields` maps column name -> new value; only the listed keys are
    written, and explicit None sets the column to NULL. Unknown keys
    and an empty dict raise ValueError. Columns named in `jsonb_cols`
    are bound with a `::jsonb` cast and their values pre-serialized
    with `json.dumps`; everything else binds as a plain positional
    parameter. `returning_cols` is the comma-separated column list
    each per-repo wrapper already keeps as a constant so the post-
    UPDATE shape stays identical to that wrapper's fetch_X shape.
    Returns None when no row matches `row_idx` (possible even after
    a passing preflight: READ COMMITTED snapshots are per-statement).

    Raises asyncpg.PostgresError on FK violation or constraint failure.
    """
    # Runtime guard for the interpolated table name; the Literal alone
    # is a static hint, so reject any string outside its closed set
    # before building SQL.
    if table not in get_args(UpdatableTable):
        raise ValueError(f"{repo_name} rejects non-updatable table: {table!r}")

    validate_patch_fields(fields, allowlist=allowlist, repo_name=repo_name)

    # Build the parameterized SET clause. Column names come from the
    # caller's allowlist (frozen at module load) and are accepted only
    # after validate_patch_fields rejects anything outside it, so the
    # f-string interpolation of `col` is safe; per-column values are
    # passed as positional asyncpg parameters. jsonb_cols members get
    # a ::jsonb cast and the value is pre-serialized so asyncpg ships
    # it as text + the cast.
    columns = sorted(fields.keys())
    set_chunks: list[str] = []
    values: list[object] = []
    for i, col in enumerate(columns, start=1):
        if col in jsonb_cols:
            set_chunks.append(f"{col} = ${i}::jsonb")
            raw = fields[col]
            values.append(json.dumps(raw) if raw is not None else None)
        else:
            set_chunks.append(f"{col} = ${i}")
            values.append(fields[col])
    set_clause = ", ".join(set_chunks)
    row_param = f"${len(columns) + 1}"

    # Single round trip: UPDATE ... RETURNING with the same column list
    # the per-repo fetch wrapper selects.
    return await conn.fetchrow(
        f"UPDATE {table} SET {set_clause} WHERE idx = {row_param} RETURNING {returning_cols}",
        *values,
        row_idx,
    )


def gate_state_literal(value: str, declared: object) -> str:
    """Assert `value` is a member of the `declared` gate-state Literal and return it.

    A membership check, not a lookup: the string is still written at the call
    site, because it is the string that goes into SQL. What it buys is that a
    renamed or removed member fails at import instead of silently matching no
    rows — the failure mode a gate query has, where a typo returns an empty
    result rather than an error.

    Each gate's states are asserted once, beside the gate's contract
    (`repositories.block` for `mask_sample`, `repositories.assembly` for
    `assembly_sample`), and the service's other modules import those constants.
    """
    members = get_args(declared)
    if value not in members:
        raise ValueError(f"{value!r} is not a member of {declared}; have {members}")
    return value


class IncompleteMintError(RuntimeError):
    """A mint of exported identifiers came back short of what it was asked for.

    `missing` maps each idx column the mint tracks to the requested values that have
    no live identifier, ascending (`missing_by_column`).
    """

    def __init__(self, missing: Mapping[str, list[int]]) -> None:
        self.missing = dict(missing)
        total = sum(len(idxs) for idxs in self.missing.values())
        named = ", ".join(f"{column}={idxs}" for column, idxs in self.missing.items() if idxs)
        super().__init__(f"{total} requested idx(s) have no live identifier after minting: {named}")


def missing_by_column(
    rows: Sequence[Mapping[str, object]], requested: Mapping[str, Sequence[int]]
) -> dict[str, list[int]]:
    """For each column, the requested idxs that no row in `rows` carries, ascending.

    A NULL in a row's column is not a value it carries.
    """
    gaps: dict[str, list[int]] = {}
    for column, wanted in requested.items():
        seen = {row[column] for row in rows if row[column] is not None}
        gaps[column] = sorted(idx for idx in set(wanted) if idx not in seen)
    return gaps

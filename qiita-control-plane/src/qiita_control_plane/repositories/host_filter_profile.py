"""Repository functions for qiita.host_filter_profile and its change history,
qiita.host_filter_profile_change.

The table maps a host taxon + sequencing platform to the reference build(s) used
for host-read depletion — the config layer that keeps "which build" a
submission-time choice while "which organism" stays biosample metadata.

Read functions accept either a pool or a connection so they compose inside an
open transaction or stand alone. The lock and the write functions take a connection, never
acquire their own, and never open their own top-level transaction; the caller owns
transaction scope.

A repoint after a host-DB rebuild UPDATEs a profile and appends its
`qiita.host_filter_profile_change` row in the caller's transaction; that table's
migration says why both sides of a change are stored.

Rows come back as typed models (`HostFilterProfile`, `HostFilterProfileChange`)
rather than asyncpg.Records. A profile is small, closed, and read by a resolver that
branches on its fields, so the model earns its keep here in a way it would not for
the wide, mostly-passthrough rows elsewhere in this package; a change is the wire
shape that the repoint route returns.
"""

import asyncpg
from qiita_common.models import HostFilterProfile, HostFilterProfileChange, Platform

# The profile columns every SELECT and RETURNING names. One constant so the
# statements and the model's field set cannot drift apart.
_COLUMNS = "idx, host_term_idx, platform, rype_reference_idx, minimap2_reference_idx"


_CHANGE_COLUMNS = (
    "host_filter_profile_change_idx, host_filter_profile_idx, previous_rype_reference_idx,"
    " previous_minimap2_reference_idx, rype_reference_idx, minimap2_reference_idx, reason,"
    " changed_by_idx, changed_at"
)


def _to_model(row: asyncpg.Record) -> HostFilterProfile:
    return HostFilterProfile.model_validate(dict(row))


def _to_change_model(row: asyncpg.Record) -> HostFilterProfileChange:
    return HostFilterProfileChange.model_validate(dict(row))


async def get_host_filter_profile(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    host_term_idx: int,
    platform: Platform,
) -> HostFilterProfile | None:
    """Return the profile for (host_term_idx, platform), or None if none exists.

    The single-row lookup the host-filter resolver calls. `None` is the ordinary
    "this host has no profile on this platform" answer, not an error — the
    resolver turns it into an UNRESOLVED outcome with a reason, because only the
    caller knows whether that is fatal.

    A UNIQUE constraint on (host_term_idx, platform) makes the single row
    unambiguous by construction, so this never has to choose among candidates.
    """
    row = await pool_or_conn.fetchrow(
        f"SELECT {_COLUMNS}"
        "  FROM qiita.host_filter_profile"
        " WHERE host_term_idx = $1 AND platform = $2",
        host_term_idx,
        platform,
    )
    return _to_model(row) if row is not None else None


async def insert_host_filter_profile(
    conn: asyncpg.Connection,
    *,
    host_term_idx: int,
    platform: Platform,
    rype_reference_idx: int,
    minimap2_reference_idx: int | None = None,
    principal_idx: int,
) -> HostFilterProfile:
    """Insert one profile row and return it.

    Raises asyncpg.UniqueViolationError when a profile already exists for
    (host_term_idx, platform) — a rebuild of the host DB is an UPDATE of the
    existing row's reference idx, not a second row, so a duplicate insert is
    caller error rather than something to swallow. Raises
    asyncpg.ForeignKeyViolationError for an unknown term, reference, or
    principal.
    """
    row = await conn.fetchrow(
        "INSERT INTO qiita.host_filter_profile"
        " (host_term_idx, platform, rype_reference_idx, minimap2_reference_idx,"
        "  created_by_idx)"
        " VALUES ($1, $2, $3, $4, $5)"
        f" RETURNING {_COLUMNS}",
        host_term_idx,
        platform,
        rype_reference_idx,
        minimap2_reference_idx,
        principal_idx,
    )
    return _to_model(row)


async def list_host_filter_profiles(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    platform: Platform | None = None,
) -> list[HostFilterProfile]:
    """Return every profile, optionally narrowed to one platform.

    Ordered by (host_term_idx, platform) so the listing is stable across calls
    — it feeds an operator-facing "what could I filter against" surface, where a
    shifting order would read as churn.
    """
    rows = await pool_or_conn.fetch(
        f"SELECT {_COLUMNS}"
        "  FROM qiita.host_filter_profile"
        " WHERE $1::qiita.platform IS NULL OR platform = $1"
        " ORDER BY host_term_idx, platform",
        platform,
    )
    return [_to_model(row) for row in rows]


async def lock_host_filter_profile(
    conn: asyncpg.Connection, host_filter_profile_idx: int
) -> HostFilterProfile | None:
    """The profile, locked FOR UPDATE until the caller's transaction ends, or None
    when there is no such profile. Two repoints of one profile therefore serialize,
    and the later one records, as its `previous_*`, the builds that the earlier one
    left."""
    row = await conn.fetchrow(
        f"SELECT {_COLUMNS} FROM qiita.host_filter_profile WHERE idx = $1 FOR UPDATE",
        host_filter_profile_idx,
    )
    return _to_model(row) if row is not None else None


async def repoint_host_filter_profile(
    conn: asyncpg.Connection,
    *,
    current: HostFilterProfile,
    rype_reference_idx: int,
    minimap2_reference_idx: int | None,
    reason: str,
    changed_by_idx: int,
) -> tuple[HostFilterProfile, HostFilterProfileChange | None]:
    """Point `current` at new builds and record the change. Returns the profile and
    the change row, or `current` and None when it already points at them: a no-op
    writes no history. `current` is what `lock_host_filter_profile` returned in this
    transaction. Whether the builds can filter is the caller's check."""
    if (current.rype_reference_idx, current.minimap2_reference_idx) == (
        rype_reference_idx,
        minimap2_reference_idx,
    ):
        return current, None
    row = await conn.fetchrow(
        "UPDATE qiita.host_filter_profile"
        " SET rype_reference_idx = $2, minimap2_reference_idx = $3"
        f" WHERE idx = $1 RETURNING {_COLUMNS}",
        current.idx,
        rype_reference_idx,
        minimap2_reference_idx,
    )
    change = await conn.fetchrow(
        "INSERT INTO qiita.host_filter_profile_change"
        " (host_filter_profile_idx, previous_rype_reference_idx,"
        "  previous_minimap2_reference_idx, rype_reference_idx, minimap2_reference_idx,"
        "  reason, changed_by_idx)"
        f" VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING {_CHANGE_COLUMNS}",
        current.idx,
        current.rype_reference_idx,
        current.minimap2_reference_idx,
        rype_reference_idx,
        minimap2_reference_idx,
        reason,
        changed_by_idx,
    )
    return _to_model(row), _to_change_model(change)


async def profiles_naming_builds(
    conn: asyncpg.Connection,
    *,
    rype_reference_idx: int | None,
    minimap2_reference_idx: int | None,
) -> set[int]:
    """The profiles that point at exactly this pair of builds, or were repointed off
    it: every profile a submission could have resolved the pair through."""
    rows = await conn.fetch(
        "SELECT host_filter_profile_idx AS idx FROM qiita.host_filter_profile_change"
        " WHERE previous_rype_reference_idx = $1"
        "   AND previous_minimap2_reference_idx IS NOT DISTINCT FROM $2"
        " UNION"
        " SELECT idx FROM qiita.host_filter_profile"
        " WHERE rype_reference_idx = $1"
        "   AND minimap2_reference_idx IS NOT DISTINCT FROM $2",
        rype_reference_idx,
        minimap2_reference_idx,
    )
    return {row["idx"] for row in rows}


async def list_host_filter_profile_changes(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, host_filter_profile_idx: int
) -> list[HostFilterProfileChange]:
    """A profile's repoints in the order they were applied. That is the identity's
    order, not `changed_at`'s: `now()` is fixed when a transaction starts, before a
    repoint waits on the row lock, while the identity is drawn after it."""
    rows = await pool_or_conn.fetch(
        f"SELECT {_CHANGE_COLUMNS} FROM qiita.host_filter_profile_change"
        " WHERE host_filter_profile_idx = $1"
        " ORDER BY host_filter_profile_change_idx",
        host_filter_profile_idx,
    )
    return [_to_change_model(r) for r in rows]

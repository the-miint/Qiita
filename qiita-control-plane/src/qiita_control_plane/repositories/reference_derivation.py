"""Repository functions for qiita.reference_derivation and its flag snapshot
(qiita.reference_derivation_to_host_contig_flag): a host reference derived from
another, minus the source's active host contig flags. Why the snapshot is fixed at
derivation time is stated on the tables' migration.
"""

import asyncpg
from qiita_common.models import HOST_CONTIG_EXCLUSION

from .host_contig_flag import FLAG_COLUMNS, FLAG_JOIN

# True for a source member `m` that derived reference $1's snapshot excludes. A flag
# names a member, so every excluded feature is a member of the source.
SNAPSHOT_EXCLUDES_MEMBER_SQL = (
    "EXISTS (SELECT 1 FROM qiita.reference_derivation_to_host_contig_flag s"
    " JOIN qiita.host_contig_flag f ON f.host_contig_flag_idx = s.host_contig_flag_idx"
    " WHERE s.reference_idx = $1 AND f.feature_idx = m.feature_idx)"
)


# One row per member of source reference $2, for derived reference $1: `excluded`
# when the snapshot excludes it (the predicate the membership copy uses, so the two
# agree). A member whose snapshotted flag masks regions of it also carries the flag's
# `oriented_sequence_hash` (as 16 bytes, which Arrow takes as a UUID),
# `sequence_length_bp` and `mask_intervals` (start order), and `accession`, the name
# its masked copy is listed under: the member's own accession, else the FASTA header
# it was flagged by. Those are NULL on every other row.
DERIVATION_ROSTER_SQL = (
    # The snapshot's masking flags, aggregated once before the join: a correlated
    # aggregate would run once per member of the source.
    "WITH masking AS ("
    "  SELECT f.feature_idx, f.contig_name, f.oriented_sequence_hash, f.sequence_length_bp,"
    "         array_agg(ROW(i.start_bp, i.stop_bp) ORDER BY i.start_bp) AS mask_intervals"
    "  FROM qiita.reference_derivation_to_host_contig_flag s"
    "  JOIN qiita.host_contig_flag f USING (host_contig_flag_idx)"
    "  JOIN qiita.host_contig_flag_mask_interval i USING (host_contig_flag_idx)"
    "  WHERE s.reference_idx = $1"
    "  GROUP BY f.host_contig_flag_idx)"
    f" SELECT m.feature_idx, {SNAPSHOT_EXCLUDES_MEMBER_SQL} AS excluded,"
    " CASE WHEN x.mask_intervals IS NOT NULL"
    "   THEN coalesce(m.accession, x.contig_name) END AS accession,"
    " uuid_send(x.oriented_sequence_hash) AS oriented_sequence_hash,"
    " x.sequence_length_bp, x.mask_intervals"
    " FROM qiita.reference_membership m"
    " LEFT JOIN masking x ON x.feature_idx = m.feature_idx"
    " WHERE m.reference_idx = $2"
)


class ReferenceNameTaken(Exception):
    """A reference with this (name, version) already exists."""


class NoActiveHostContigFlag(Exception):
    """The source has no active flag, so a derivation would copy it unchanged."""


class DerivationKeepsNothing(Exception):
    """Every member of the source is flagged to be left out, so a derivation would keep
    nothing."""


async def create_derived_reference(
    conn: asyncpg.Connection,
    *,
    source_reference_idx: int,
    name: str,
    version: str,
    created_by_idx: int,
) -> int:
    """Create a `pending` host reference derived from `source_reference_idx`, its
    derivation row, and the snapshot of the source's active flags. Must run inside
    the caller's transaction, so a refusal leaves nothing behind. Returns the new
    reference_idx. The caller checks the source (exists, host, active) under a lock;
    this does not. `kind` and `is_host` are the source's."""
    try:
        reference_idx = await conn.fetchval(
            "INSERT INTO qiita.reference (name, version, kind, is_host, created_by_idx)"
            " SELECT $1, $2, s.kind, s.is_host, $3 FROM qiita.reference s"
            " WHERE s.reference_idx = $4 RETURNING reference_idx",
            name,
            version,
            created_by_idx,
            source_reference_idx,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ReferenceNameTaken(f"Reference ({name!r}, {version!r}) already exists") from exc
    await conn.execute(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, $3)",
        reference_idx,
        source_reference_idx,
        HOST_CONTIG_EXCLUSION,
    )
    snapshot = await conn.execute(
        "INSERT INTO qiita.reference_derivation_to_host_contig_flag"
        " (reference_idx, source_reference_idx, host_contig_flag_idx)"
        " SELECT $1, f.reference_idx, f.host_contig_flag_idx FROM qiita.host_contig_flag f"
        " WHERE f.reference_idx = $2 AND f.unflagged_at IS NULL",
        reference_idx,
        source_reference_idx,
    )
    if snapshot == "INSERT 0 0":
        raise NoActiveHostContigFlag(
            f"reference {source_reference_idx} has no active host contig flag;"
            " a derivation would copy it unchanged"
        )
    # A masked contig is kept, as its masked copy.
    keeps_any = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.reference_membership m"
        f" WHERE m.reference_idx = $2 AND NOT {SNAPSHOT_EXCLUDES_MEMBER_SQL})"
        " OR EXISTS (SELECT 1 FROM qiita.reference_derivation_to_host_contig_flag s"
        "   JOIN qiita.host_contig_flag_mask_interval i USING (host_contig_flag_idx)"
        "   WHERE s.reference_idx = $1)",
        reference_idx,
        source_reference_idx,
    )
    if not keeps_any:
        raise DerivationKeepsNothing(
            f"every member of reference {source_reference_idx} is flagged to be left out;"
            " a derivation would keep nothing"
        )
    return reference_idx


async def get_derivation(
    db: asyncpg.Pool | asyncpg.Connection, reference_idx: int
) -> asyncpg.Record | None:
    """The derivation row of `reference_idx`, or None when it was not derived."""
    return await db.fetchrow(
        "SELECT reference_idx, source_reference_idx, method"
        " FROM qiita.reference_derivation WHERE reference_idx = $1",
        reference_idx,
    )


async def list_derivation_snapshot(
    db: asyncpg.Pool | asyncpg.Connection, reference_idx: int
) -> list[asyncpg.Record]:
    """The flags `reference_idx`'s derivation excluded, with each member's accession,
    ordered by feature_idx."""
    return await db.fetch(
        f"SELECT {FLAG_COLUMNS} FROM qiita.reference_derivation_to_host_contig_flag s"
        " JOIN qiita.host_contig_flag f ON f.host_contig_flag_idx = s.host_contig_flag_idx"
        f" {FLAG_JOIN}"
        " WHERE s.reference_idx = $1 ORDER BY f.feature_idx",
        reference_idx,
    )

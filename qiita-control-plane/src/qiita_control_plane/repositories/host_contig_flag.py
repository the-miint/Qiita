"""Repository functions for qiita.host_contig_flag: contigs of a host reference
curated as not-host. Why the flag is reference-scoped, and why it changes nothing
already built, is stated on the table's migration.

Every helper accepts a pool or a connection so it composes standalone or inside
an open transaction.
"""

import asyncpg

# A flag row with its member's accession joined in. The accession is not a column
# of host_contig_flag (the composite FK names the member that carries it).
_FLAG_COLUMNS = (
    "f.host_contig_flag_idx, f.reference_idx, f.feature_idx, m.accession, f.reason,"
    " f.flagged_by_idx, f.flagged_at, f.unflagged_at, f.unflagged_by_idx"
)
_FLAG_JOIN = (
    "JOIN qiita.reference_membership m"
    " ON m.reference_idx = f.reference_idx AND m.feature_idx = f.feature_idx"
)


class UnresolvedContig(Exception):
    """Targets that name no member of the reference, sorted."""

    def __init__(self, missing: list):
        super().__init__(f"not members of the reference: {missing}")
        self.missing = missing


class AmbiguousAccession(Exception):
    """Accessions that more than one member of the reference carries, sorted.
    Nothing in the schema makes an accession unique within a reference, so a
    repeated header is refused rather than resolved to an arbitrary member."""

    def __init__(self, accessions: list[str]):
        super().__init__(f"accessions held by more than one member: {accessions}")
        self.accessions = accessions


async def resolve_member_features(
    db: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    *,
    accessions: list[str] | None = None,
    feature_idxs: list[int] | None = None,
) -> list[int]:
    """The sorted feature_idxs of the members named by exactly one of `accessions`
    / `feature_idxs`. Raises UnresolvedContig naming every target that is not a
    member, or AmbiguousAccession naming every accession two members share."""
    if (accessions is None) == (feature_idxs is None):
        raise ValueError("exactly one of accessions / feature_idxs must be given")
    if feature_idxs is not None:
        rows = await db.fetch(
            "SELECT t.feature_idx, m.feature_idx IS NOT NULL AS is_member"
            " FROM unnest($2::bigint[]) AS t(feature_idx)"
            " LEFT JOIN qiita.reference_membership m"
            "   ON m.reference_idx = $1 AND m.feature_idx = t.feature_idx",
            reference_idx,
            feature_idxs,
        )
        missing = sorted(r["feature_idx"] for r in rows if not r["is_member"])
        if missing:
            raise UnresolvedContig(missing)
        return sorted(r["feature_idx"] for r in rows)

    rows = await db.fetch(
        "SELECT t.accession, array_remove(array_agg(m.feature_idx), NULL) AS feature_idxs"
        " FROM unnest($2::text[]) AS t(accession)"
        " LEFT JOIN qiita.reference_membership m"
        "   ON m.reference_idx = $1 AND m.accession = t.accession"
        " GROUP BY t.accession",
        reference_idx,
        accessions,
    )
    missing = sorted(r["accession"] for r in rows if not r["feature_idxs"])
    if missing:
        raise UnresolvedContig(missing)
    ambiguous = sorted(r["accession"] for r in rows if len(r["feature_idxs"]) > 1)
    if ambiguous:
        raise AmbiguousAccession(ambiguous)
    return sorted(r["feature_idxs"][0] for r in rows)


async def flag_contigs(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    reference_idx: int,
    feature_idxs: list[int],
    reason: str,
    flagged_by_idx: int,
) -> list[asyncpg.Record]:
    """Flag each member in `feature_idxs`. Idempotent against the active-flag
    partial unique index: a contig already actively flagged keeps its original row
    and reason and is absent from the result. Returns the created rows, ordered by
    feature_idx so a response lists them in a stable order."""
    return await db.fetch(
        "WITH created AS ("
        "  INSERT INTO qiita.host_contig_flag"
        "    (reference_idx, feature_idx, reason, flagged_by_idx)"
        "  SELECT $1, t.feature_idx, $3, $4 FROM unnest($2::bigint[]) AS t(feature_idx)"
        "  ON CONFLICT DO NOTHING"
        "  RETURNING *"
        f") SELECT {_FLAG_COLUMNS} FROM created f {_FLAG_JOIN} ORDER BY f.feature_idx",
        reference_idx,
        feature_idxs,
        reason,
        flagged_by_idx,
    )


async def unflag_contigs(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    reference_idx: int,
    feature_idxs: list[int],
    unflagged_by_idx: int,
) -> list[asyncpg.Record]:
    """Soft-delete the active flag on each member in `feature_idxs`. A contig with
    no active flag is absent from the result. Returns the unflagged rows, ordered by
    feature_idx so a response lists them in a stable order."""
    return await db.fetch(
        "WITH unflagged AS ("
        "  UPDATE qiita.host_contig_flag"
        "     SET unflagged_at = now(), unflagged_by_idx = $3"
        "   WHERE reference_idx = $1 AND feature_idx = ANY($2::bigint[])"
        "     AND unflagged_at IS NULL"
        "  RETURNING *"
        f") SELECT {_FLAG_COLUMNS} FROM unflagged f {_FLAG_JOIN} ORDER BY f.feature_idx",
        reference_idx,
        feature_idxs,
        unflagged_by_idx,
    )


async def list_host_contig_flags(
    db: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    *,
    include_unflagged: bool = False,
) -> list[asyncpg.Record]:
    """The reference's flags, active only unless `include_unflagged`, ordered by
    feature then flag."""
    active_only = "" if include_unflagged else " AND f.unflagged_at IS NULL"
    return await db.fetch(
        f"SELECT {_FLAG_COLUMNS} FROM qiita.host_contig_flag f {_FLAG_JOIN}"
        f" WHERE f.reference_idx = $1{active_only}"
        " ORDER BY f.feature_idx, f.host_contig_flag_idx",
        reference_idx,
    )

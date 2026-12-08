"""Repository functions for qiita.host_contig_flag: contigs of a host reference
curated as not-host. Why the flag is reference-scoped, and why it changes nothing
already built, is stated on the table's migration.

Every helper accepts a pool or a connection so it composes standalone or inside
an open transaction.
"""

import asyncpg
from qiita_common.models import HostContigFlag, HostContigSequence

# A flag row with its member's accession joined in, and its mask intervals as two
# parallel arrays in start order, NULL for a flag with none (`flag_model` pairs
# them). The accession is not a column of host_contig_flag (the composite FK names
# the member that carries it).
FLAG_COLUMNS = (
    "f.host_contig_flag_idx, f.reference_idx, f.feature_idx, m.accession, f.contig_name,"
    " f.oriented_sequence_hash, f.sequence_length_bp, f.reason,"
    " f.flagged_by_idx, f.flagged_at, f.unflagged_at, f.unflagged_by_idx,"
    " i.mask_start_bps, i.mask_stop_bps"
)
FLAG_JOIN = (
    "JOIN qiita.reference_membership m"
    " ON m.reference_idx = f.reference_idx AND m.feature_idx = f.feature_idx"
    " LEFT JOIN LATERAL ("
    "   SELECT array_agg(start_bp ORDER BY start_bp) AS mask_start_bps,"
    "          array_agg(stop_bp ORDER BY start_bp) AS mask_stop_bps"
    "   FROM qiita.host_contig_flag_mask_interval"
    "   WHERE host_contig_flag_idx = f.host_contig_flag_idx) i ON true"
)


def flag_model(row: asyncpg.Record) -> HostContigFlag:
    """A `FLAG_COLUMNS` row as the API model, its mask arrays paired into intervals."""
    fields = dict(row)
    starts, stops = fields.pop("mask_start_bps"), fields.pop("mask_stop_bps")
    fields["mask_intervals"] = (
        None
        if starts is None
        else [{"start_bp": a, "stop_bp": b} for a, b in zip(starts, stops, strict=True)]
    )
    return HostContigFlag.model_validate(fields)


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


def _require_transaction(conn: asyncpg.Connection, caller: str) -> None:
    """Raise unless `conn` holds an open transaction: a flag write inserts before it
    refuses, and only a rollback undoes the insert."""
    if not conn.is_in_transaction():
        raise RuntimeError(f"{caller} must run inside a transaction on its connection")


class MaskConflict(Exception):
    """Contigs already actively flagged with other mask intervals (or none where these
    have some, or the other way round), sorted. A re-flag that kept the active flag
    would report the contig unchanged while ignoring what was asked for, so it is
    refused; unflag first. `targets` names each by its `contig_name` when the request
    named contigs by sequence, else by `feature_idx`."""

    def __init__(self, targets: list):
        super().__init__(f"already flagged with other mask intervals: {targets}")
        self.targets = targets


async def resolve_member_sequences(
    db: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    sequences: list[HostContigSequence],
) -> dict[str, int]:
    """`{contig_name: feature_idx}` for contigs named by their canonical hash. A hash
    names one feature at most (`qiita.feature.sequence_hash` is unique), so the only
    failure is a contig that is not a member: raises UnresolvedContig naming each."""
    rows = await db.fetch(
        "SELECT t.contig_name, m.feature_idx"
        " FROM unnest($2::text[], $3::uuid[]) AS t(contig_name, sequence_hash)"
        " LEFT JOIN qiita.feature f ON f.sequence_hash = t.sequence_hash"
        " LEFT JOIN qiita.reference_membership m"
        "   ON m.reference_idx = $1 AND m.feature_idx = f.feature_idx",
        reference_idx,
        [s.contig_name for s in sequences],
        [s.sequence_hash for s in sequences],
    )
    missing = sorted(r["contig_name"] for r in rows if r["feature_idx"] is None)
    if missing:
        raise UnresolvedContig(missing)
    return {r["contig_name"]: r["feature_idx"] for r in rows}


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
    conn: asyncpg.Connection,
    *,
    reference_idx: int,
    feature_idxs: list[int],
    reason: str,
    flagged_by_idx: int,
) -> list[asyncpg.Record]:
    """Flag each member in `feature_idxs` to be left out. Idempotent against the
    active-flag partial unique index: a contig already actively flagged keeps its
    original row and reason and is absent from the result, unless that flag masks the
    contig rather than leaves it out, which raises MaskConflict.

    Inserts first and checks after, as `flag_sequences` does: the insert waits on a
    concurrent flag of the same contig, so the check sees that flag once it commits.
    Refuses a connection outside a transaction: the MaskConflict must roll the
    insert back. Returns the created rows, ordered by feature_idx so a response lists
    them in a stable order."""
    _require_transaction(conn, "flag_contigs")
    created = await conn.fetch(
        "WITH created AS ("
        "  INSERT INTO qiita.host_contig_flag"
        "    (reference_idx, feature_idx, reason, flagged_by_idx)"
        "  SELECT $1, t.feature_idx, $3, $4 FROM unnest($2::bigint[]) AS t(feature_idx)"
        "  ON CONFLICT DO NOTHING"
        "  RETURNING *"
        f") SELECT {FLAG_COLUMNS} FROM created f {FLAG_JOIN} ORDER BY f.feature_idx",
        reference_idx,
        feature_idxs,
        reason,
        flagged_by_idx,
    )
    # A flag created here masks nothing, so an active masking flag on a target is one
    # that was already there.
    masked = await conn.fetch(
        "SELECT f.feature_idx FROM qiita.host_contig_flag f"
        " WHERE f.reference_idx = $1 AND f.feature_idx = ANY($2::bigint[])"
        "   AND f.unflagged_at IS NULL"
        "   AND EXISTS (SELECT 1 FROM qiita.host_contig_flag_mask_interval i"
        "               WHERE i.host_contig_flag_idx = f.host_contig_flag_idx)"
        " ORDER BY 1",
        reference_idx,
        feature_idxs,
    )
    if masked:
        raise MaskConflict([r["feature_idx"] for r in masked])
    return created


async def flag_sequences(
    conn: asyncpg.Connection,
    *,
    reference_idx: int,
    sequences: list[HostContigSequence],
    feature_idxs: dict[str, int],
    reason: str,
    flagged_by_idx: int,
) -> list[asyncpg.Record]:
    """Flag each contig named by its sequence (`feature_idxs` from
    `resolve_member_sequences`), recording its name, orientation and length, and its mask
    intervals. A contig already actively flagged with the same intervals keeps its
    flag and is absent from the result; one flagged with other intervals raises
    MaskConflict. Refuses a connection outside a transaction, so a conflict leaves
    nothing behind. Returns the created rows, ordered by feature_idx."""
    _require_transaction(conn, "flag_sequences")
    by_feature = {feature_idxs[s.contig_name]: s for s in sequences}
    created = await conn.fetch(
        "INSERT INTO qiita.host_contig_flag (reference_idx, feature_idx, reason, flagged_by_idx,"
        " contig_name, oriented_sequence_hash, sequence_length_bp)"
        " SELECT $1, t.feature_idx, $2, $3, t.contig_name, t.oriented, t.length"
        " FROM unnest($4::bigint[], $5::text[], $6::uuid[], $7::bigint[])"
        "   AS t(feature_idx, contig_name, oriented, length)"
        " ON CONFLICT DO NOTHING"
        " RETURNING host_contig_flag_idx, feature_idx",
        reference_idx,
        reason,
        flagged_by_idx,
        list(by_feature),
        [s.contig_name for s in by_feature.values()],
        [s.oriented_sequence_hash for s in by_feature.values()],
        [s.sequence_length_bp for s in by_feature.values()],
    )
    created_flags = {r["feature_idx"]: r["host_contig_flag_idx"] for r in created}
    await _refuse_other_masks(conn, reference_idx, by_feature, set(created_flags))
    intervals = [
        (flag_idx, by_feature[feature_idx].sequence_length_bp, i.start_bp, i.stop_bp)
        for feature_idx, flag_idx in created_flags.items()
        for i in by_feature[feature_idx].mask_intervals or ()
    ]
    if intervals:
        await conn.executemany(
            "INSERT INTO qiita.host_contig_flag_mask_interval"
            " (host_contig_flag_idx, sequence_length_bp, start_bp, stop_bp)"
            " VALUES ($1, $2, $3, $4)",
            intervals,
        )
    return await conn.fetch(
        f"SELECT {FLAG_COLUMNS} FROM qiita.host_contig_flag f {FLAG_JOIN}"
        " WHERE f.host_contig_flag_idx = ANY($1::bigint[]) ORDER BY f.feature_idx",
        list(created_flags.values()),
    )


async def _refuse_other_masks(
    conn: asyncpg.Connection,
    reference_idx: int,
    by_feature: dict[int, HostContigSequence],
    created: set[int],
) -> None:
    """Raise MaskConflict for each requested contig that kept an active flag whose
    intervals, or the strand they are counted on, differ from the request's."""
    kept = [feature_idx for feature_idx in by_feature if feature_idx not in created]
    if not kept:
        return
    rows = await conn.fetch(
        f"SELECT {FLAG_COLUMNS} FROM qiita.host_contig_flag f {FLAG_JOIN}"
        " WHERE f.reference_idx = $1 AND f.feature_idx = ANY($2::bigint[])"
        "   AND f.unflagged_at IS NULL",
        reference_idx,
        kept,
    )
    conflicts = []
    for row in rows:
        active = flag_model(row)
        wanted = by_feature[row["feature_idx"]]
        # The orientation only matters when there are intervals counted on it.
        same = active.mask_intervals == wanted.mask_intervals and (
            wanted.mask_intervals is None
            or active.oriented_sequence_hash == wanted.oriented_sequence_hash
        )
        if not same:
            conflicts.append(wanted.contig_name)
    if conflicts:
        raise MaskConflict(sorted(conflicts))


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
        f") SELECT {FLAG_COLUMNS} FROM unflagged f {FLAG_JOIN} ORDER BY f.feature_idx",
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
        f"SELECT {FLAG_COLUMNS} FROM qiita.host_contig_flag f {FLAG_JOIN}"
        f" WHERE f.reference_idx = $1{active_only}"
        " ORDER BY f.feature_idx, f.host_contig_flag_idx",
        reference_idx,
    )

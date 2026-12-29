"""Repository functions for study-access resolution.

Functions take an asyncpg.Connection or asyncpg.Pool as their first
positional argument; they never acquire their own connection or
transaction. They return data, not policy — the access predicates live
in qiita_control_plane.auth.guards and the grant rules in
qiita_control_plane.auth.study_access_policy, which consume the shapes
returned here.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import NamedTuple

import asyncpg
from qiita_common.models import Tier

from . import row_lock_clause


class CallerStudyAccessRow(NamedTuple):
    """Owner, caller-tier, and study default_tier for one (caller, study) pair.

    `owner_idx` is the study's owner principal_idx. `access_tier` is the
    caller's tier on that study, or None when the caller has no
    qiita.study_access row (effective tier 'public' by absence; the
    interpretation is policy-layer, not data-layer). `default_tier` is
    the study's own default access tier, which the policy layer interprets
    too.
    """

    owner_idx: int
    access_tier: Tier | None
    default_tier: Tier


async def fetch_caller_study_access(
    conn: asyncpg.Connection | asyncpg.Pool,
    *,
    principal_idx: int | None,
    study_idx: int,
) -> CallerStudyAccessRow | None:
    """Return the caller's access row for one study, or None if no study.
    `principal_idx=None` is an anonymous caller, who holds no access row.

    Single LEFT JOIN: qiita.study → qiita.study_access on
    (study_idx, principal_idx). Resolves access_tier to a Tier enum
    member, leaving NULL as None for the caller layer to interpret as
    'public-by-absence'. Also returns the study's own `default_tier`
    so guards that compare against the study-default can do so without
    a second round trip.
    """
    # One round trip; LEFT JOIN preserves the study row even when the
    # caller has no study_access row.
    row = await conn.fetchrow(
        "SELECT s.owner_idx, s.default_tier, sa.access_tier"
        " FROM qiita.study s"
        " LEFT JOIN qiita.study_access sa"
        "   ON sa.study_idx = s.idx AND sa.principal_idx = $2"
        " WHERE s.idx = $1",
        study_idx,
        principal_idx,
    )
    if row is None:
        return None
    return _to_access_row(row)


async def fetch_caller_study_access_batch(
    conn: asyncpg.Connection | asyncpg.Pool,
    *,
    principal_idx: int,
    study_idxs: list[int],
) -> dict[int, CallerStudyAccessRow]:
    """Batched `fetch_caller_study_access`: one query for many studies.

    A study_idx with no `qiita.study` row is absent from the mapping, exactly as
    the single-study form returns None for it.

    Exists because the narrowing filter it feeds
    (`auth.guards.filter_studies_caller_can_read`) is reachable from a route
    where the CALLER chooses the identifier list, so the number of distinct
    studies is attacker-controlled rather than bounded by a real pool's shape.
    One round trip per study would make that a request-amplification lever.
    """
    if not study_idxs:
        return {}
    rows = await conn.fetch(
        "SELECT s.idx, s.owner_idx, s.default_tier, sa.access_tier"
        " FROM qiita.study s"
        " LEFT JOIN qiita.study_access sa"
        "   ON sa.study_idx = s.idx AND sa.principal_idx = $2"
        " WHERE s.idx = ANY($1::bigint[])",
        study_idxs,
        principal_idx,
    )
    return {row["idx"]: _to_access_row(row) for row in rows}


async def fetch_caller_study_access_all(
    conn: asyncpg.Connection | asyncpg.Pool,
    *,
    principal_idx: int,
) -> dict[int, CallerStudyAccessRow]:
    """Every study the caller owns or holds a qiita.study_access row on.

    A study the caller neither owns nor holds a row on is absent; the caller
    holds 'public' there by absence. One entry per study even when the caller
    both owns it and holds a row on it. Each arm of the UNION is served by its
    own index (`study_owner_idx`, `study_access_principal_idx`).
    """
    rows = await conn.fetch(
        "SELECT s.idx, s.owner_idx, s.default_tier, sa.access_tier"
        " FROM qiita.study s"
        " LEFT JOIN qiita.study_access sa"
        "   ON sa.study_idx = s.idx AND sa.principal_idx = $1"
        " WHERE s.owner_idx = $1"
        " UNION"
        " SELECT s.idx, s.owner_idx, s.default_tier, sa.access_tier"
        " FROM qiita.study_access sa"
        " JOIN qiita.study s ON s.idx = sa.study_idx"
        " WHERE sa.principal_idx = $1",
        principal_idx,
    )
    return {row["idx"]: _to_access_row(row) for row in rows}


@dataclass(frozen=True, kw_only=True)
class CallerMetadataTiers:
    """The tier a caller holds on each study, for reading metadata values.

    `study_tiers` names the studies where the caller holds more than
    `default`; every other study is read at `default`.
    `auth.guards.caller_metadata_tiers` builds it.
    """

    study_tiers: Mapping[int, Tier]
    default: Tier

    def tier_on(self, study_idx: int) -> Tier:
        """The caller's tier on one study."""
        return self.study_tiers.get(study_idx, self.default)

    def sql_args(self) -> tuple[list[int], list[str], str]:
        """The three arguments of `qiita.*_metadata_visibility`, in order.

        Tiers bind as text; the SQL casts them to `qiita.tier`.
        """
        idxs = list(self.study_tiers)
        return idxs, [self.study_tiers[i].value for i in idxs], self.default.value


def _to_access_row(row: asyncpg.Record) -> CallerStudyAccessRow:
    """Shared row → CallerStudyAccessRow mapping for the fetches above, so
    the NULL-access_tier convention has one definition."""
    return CallerStudyAccessRow(
        owner_idx=row["owner_idx"],
        access_tier=Tier(row["access_tier"]) if row["access_tier"] is not None else None,
        default_tier=Tier(row["default_tier"]),
    )


# ---------------------------------------------------------------------------
# qiita.study_access rows (the grant surface)
# ---------------------------------------------------------------------------

# Every read below returns this column set, so the route maps rows one way.
# `email` is NULL for a grantee with no qiita.user row (a service account
# granted by hand; a deleted user's rows go with the account); the FK is to
# qiita.principal, not qiita.user.
_ACCESS_ROW_COLUMNS = (
    "sa.study_idx, sa.principal_idx, u.email, sa.access_tier, sa.granted_by_idx, sa.granted_at"
)


class GranteeCandidate(NamedTuple):
    """The principal an email names, with the state a grant or a role change
    checks."""

    principal_idx: int
    system_role: str
    disabled: bool
    retired: bool


async def fetch_grantee_by_email(
    conn: asyncpg.Connection | asyncpg.Pool, *, email: str, hold: bool = False
) -> GranteeCandidate | None:
    """Resolve an email to the qiita.user principal carrying it, or None.

    `qiita.user.email` is CITEXT, so the match is case-insensitive. `hold` keeps
    the principal from being deleted until the caller's transaction ends, for a
    caller about to write a row naming it; a delete in progress is waited for, and
    the principal then reads as retired.
    """
    lock = row_lock_clause(conn, "key_share") + " OF p" if hold else ""
    row = await conn.fetchrow(
        "SELECT p.idx, p.system_role, p.disabled, p.retired"
        " FROM qiita.user u JOIN qiita.principal p ON p.idx = u.principal_idx"
        f" WHERE u.email = $1{lock}",
        email,
    )
    if row is None:
        return None
    return GranteeCandidate(
        principal_idx=row["idx"],
        system_role=row["system_role"],
        disabled=row["disabled"],
        retired=row["retired"],
    )


async def list_study_access(
    conn: asyncpg.Connection | asyncpg.Pool, *, study_idx: int
) -> list[asyncpg.Record]:
    """Every study_access row on one study, highest tier first, then by email."""
    return await conn.fetch(
        f"SELECT {_ACCESS_ROW_COLUMNS}"
        " FROM qiita.study_access sa"
        " LEFT JOIN qiita.user u ON u.principal_idx = sa.principal_idx"
        " WHERE sa.study_idx = $1"
        " ORDER BY sa.access_tier DESC, u.email",
        study_idx,
    )


async def fetch_study_access_row(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    principal_idx: int,
    for_update: bool = False,
) -> asyncpg.Record | None:
    """One grantee's row on one study, or None. `for_update` locks it for the
    rest of the caller's transaction, so a concurrent change or revoke of the
    same row serializes behind this one and re-checks the tier it finds."""
    lock = " FOR UPDATE OF sa" if for_update else ""
    return await conn.fetchrow(
        f"SELECT {_ACCESS_ROW_COLUMNS}"
        " FROM qiita.study_access sa"
        " LEFT JOIN qiita.user u ON u.principal_idx = sa.principal_idx"
        f" WHERE sa.study_idx = $1 AND sa.principal_idx = $2{lock}",
        study_idx,
        principal_idx,
    )


async def lock_caller_study_access_row(
    conn: asyncpg.Connection, *, study_idx: int, principal_idx: int
) -> None:
    """Share-lock the caller's own row on the study, if they have one, for the
    rest of the transaction. A concurrent change or revoke of that row waits
    until this transaction ends; one that already committed is what the next
    read sees."""
    await conn.execute(
        "SELECT 1 FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2 FOR SHARE",
        study_idx,
        principal_idx,
    )


async def insert_study_access(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    principal_idx: int,
    access_tier: Tier,
    granted_by_idx: int,
) -> asyncpg.Record:
    """Insert a grant and return it. Raises asyncpg.UniqueViolationError
    (`study_access_unique_per_principal`) when the grantee already has a row."""
    await conn.execute(
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier, granted_by_idx)"
        " VALUES ($1, $2, $3::qiita.tier, $4)",
        study_idx,
        principal_idx,
        access_tier,
        granted_by_idx,
    )
    row = await fetch_study_access_row(conn, study_idx=study_idx, principal_idx=principal_idx)
    if row is None:
        raise RuntimeError(
            f"study_access row ({study_idx}, {principal_idx}) missing right after its INSERT"
        )
    return row


async def update_study_access_tier(
    conn: asyncpg.Connection, *, study_idx: int, principal_idx: int, access_tier: Tier
) -> None:
    """Set an existing row's tier. The caller has already locked the row."""
    await conn.execute(
        "UPDATE qiita.study_access SET access_tier = $3::qiita.tier"
        " WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        principal_idx,
        access_tier,
    )


async def delete_study_access(
    conn: asyncpg.Connection, *, study_idx: int, principal_idx: int
) -> None:
    """Hard-delete a row (study_access keeps no revoked state)."""
    await conn.execute(
        "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        principal_idx,
    )

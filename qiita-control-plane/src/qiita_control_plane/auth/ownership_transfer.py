"""Transfer of one user's studies and biosamples to another user.

A study's owner has every right on it with or without a `qiita.study_access` row, so
a transfer moves the owner column and the `admin` rows together: the new owner ends
with an `admin` row on each study, the previous one with none of any tier. What the
previous owner created (`created_by_idx`) and the study's principal investigator are
not rights, and stay.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal

import asyncpg
from qiita_common.auth_constants import AuthEventType
from qiita_common.models import Tier

from ..repositories import require_transaction
from ..repositories.exported_entity import EntityKind, export_entity_id_select
from .audit import AuthEvent, record_event_bulk
from .guards import require_eligible_owner
from .principal_delete import Blocker, bound_lock_waits, find_delete_blockers

MSG_NEW_OWNER_NOT_ELIGIBLE = (
    "the new owner must be a user with a complete profile who is neither disabled nor retired"
)


class StudiesNotHeld(Exception):
    """The user neither owns nor is admin on some of the studies named; nothing was
    written."""

    def __init__(self, study_idxs: list[int]) -> None:
        super().__init__(f"not the owner of, nor admin on, studies {study_idxs}")
        self.study_idxs = study_idxs


@dataclass(frozen=True)
class TransferredStudy:
    study_idx: int
    export_entity_id: str
    was_owner: bool  # False: the previous owner held `admin` on another user's study


@dataclass(frozen=True)
class OwnershipTransfer:
    studies: list[TransferredStudy] = field(default_factory=list)
    biosample_idxs: list[int] = field(default_factory=list)
    # Owned, in scope, and left: a published prep_sample freezes its biosample.
    published_biosample_count: int = 0
    # What the previous owner still holds that refuses the delete of their account.
    remaining: dict[str, Blocker] = field(default_factory=dict)


async def _hold_users(conn: asyncpg.Connection, principal_idxs: Sequence[int]) -> None:
    """Keep both principals from being deleted until this transaction ends. The locks,
    and their order, are those `principal_delete.delete_user_principal` conflicts
    with."""
    for idx in sorted(principal_idxs):
        await conn.execute("SELECT pg_advisory_xact_lock_shared($1::bigint)", idx)
        await conn.execute("SELECT 1 FROM qiita.principal WHERE idx = $1 FOR KEY SHARE", idx)


async def _lock_held_studies(
    conn: asyncpg.Connection, *, from_idx: int, study_idxs: Sequence[int] | Literal["all"]
) -> tuple[list[TransferredStudy], list[asyncpg.Record]]:
    """The studies in scope that the user owns or is admin on, and every
    `study_access` row on them, all locked. Raises StudiesNotHeld for a study named
    that is not one of them."""
    named = None if study_idxs == "all" else sorted(set(study_idxs))
    # FOR UPDATE, not the weaker lock the UPDATE takes: it also conflicts with the
    # foreign key of a grant being inserted, so no row appears after the next read.
    studies = await conn.fetch(
        "SELECT study.idx, study.owner_idx,"
        f"      {export_entity_id_select(EntityKind.STUDY)}"
        "  FROM qiita.study"
        " WHERE ($2::bigint[] IS NULL OR study.idx = ANY($2::bigint[]))"
        "   AND (study.owner_idx = $1 OR EXISTS ("
        "        SELECT 1 FROM qiita.study_access sa"
        "         WHERE sa.study_idx = study.idx AND sa.principal_idx = $1"
        "           AND sa.access_tier = $3::qiita.tier))"
        " ORDER BY study.idx FOR UPDATE OF study",
        from_idx,
        named,
        Tier.ADMIN.value,
    )
    access = await conn.fetch(
        "SELECT study_idx, principal_idx, access_tier FROM qiita.study_access"
        " WHERE study_idx = ANY($1::bigint[]) ORDER BY study_idx, principal_idx FOR UPDATE",
        [s["idx"] for s in studies],
    )
    # Decided on the rows as locked: a revoke may have committed while the first
    # query waited.
    admin_on = {
        r["study_idx"]
        for r in access
        if r["principal_idx"] == from_idx and r["access_tier"] == Tier.ADMIN
    }
    held = [
        TransferredStudy(
            study_idx=s["idx"],
            export_entity_id=s["export_entity_id"],
            was_owner=s["owner_idx"] == from_idx,
        )
        for s in studies
        if s["owner_idx"] == from_idx or s["idx"] in admin_on
    ]
    if named is not None:
        not_held = sorted(set(named) - {s.study_idx for s in held})
        if not_held:
            raise StudiesNotHeld(not_held)
    return held, access


async def _move_access(
    conn: asyncpg.Connection,
    *,
    study_idxs: list[int],
    access: list[asyncpg.Record],
    from_idx: int,
    to_idx: int,
    actor_idx: int,
) -> list[AuthEvent]:
    """Give `to_idx` an `admin` row on each study and delete `from_idx`'s row; return
    the `study_access` events the changes owe."""
    in_scope = set(study_idxs)
    tier_of = {(r["study_idx"], r["principal_idx"]): r["access_tier"] for r in access}
    await conn.execute(
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier, granted_by_idx)"
        " SELECT s, $2, $3::qiita.tier, $4 FROM unnest($1::bigint[]) AS s"
        " ON CONFLICT ON CONSTRAINT study_access_unique_per_principal"
        " DO UPDATE SET access_tier = EXCLUDED.access_tier"
        " WHERE study_access.access_tier <> EXCLUDED.access_tier",
        study_idxs,
        to_idx,
        Tier.ADMIN.value,
        actor_idx,
    )
    await conn.execute(
        "DELETE FROM qiita.study_access WHERE study_idx = ANY($1::bigint[]) AND principal_idx = $2",
        study_idxs,
        from_idx,
    )
    events = []
    for study_idx in sorted(in_scope):
        before = tier_of.get((study_idx, to_idx))
        if before is None:
            events.append(
                AuthEvent(
                    AuthEventType.STUDY_ACCESS_GRANT,
                    to_idx,
                    actor_idx,
                    {"study_idx": study_idx, "access_tier": Tier.ADMIN.value},
                )
            )
        elif before != Tier.ADMIN:
            events.append(
                AuthEvent(
                    AuthEventType.STUDY_ACCESS_TIER_CHANGE,
                    to_idx,
                    actor_idx,
                    {"study_idx": study_idx, "from": before, "to": Tier.ADMIN.value},
                )
            )
        revoked = tier_of.get((study_idx, from_idx))
        if revoked is not None:
            events.append(
                AuthEvent(
                    AuthEventType.STUDY_ACCESS_REVOKE,
                    from_idx,
                    actor_idx,
                    {"study_idx": study_idx, "access_tier": revoked},
                )
            )
    return events


async def _move_biosamples(
    conn: asyncpg.Connection, *, study_idxs: list[int] | None, from_idx: int, to_idx: int
) -> tuple[list[int], int]:
    """Move the user's biosamples, those linked to `study_idxs` or, for None, all of
    them. Returns the idxs moved and how many a published prep_sample froze."""
    in_scope = (
        " owner_idx = $1 AND ($2::bigint[] IS NULL OR EXISTS ("
        "   SELECT 1 FROM qiita.biosample_to_study bts"
        "    WHERE bts.biosample_idx = biosample.idx AND bts.retired = false"
        "      AND bts.study_idx = ANY($2::bigint[])))"
    )
    # `biosample_publication_lock` refuses any UPDATE of such a row.
    published = "qiita.is_biosample_reaching_published_prep(biosample.idx)"
    left = await conn.fetchval(
        f"SELECT count(*) FROM qiita.biosample WHERE {in_scope} AND {published}",
        from_idx,
        study_idxs,
    )
    moved = await conn.fetch(
        f"UPDATE qiita.biosample SET owner_idx = $3 WHERE {in_scope} AND NOT {published}"
        " RETURNING idx",
        from_idx,
        study_idxs,
        to_idx,
    )
    return sorted(r["idx"] for r in moved), left


async def transfer_ownership(
    conn: asyncpg.Connection,
    *,
    from_idx: int,
    to_idx: int,
    study_idxs: Sequence[int] | Literal["all"],
    actor_principal_idx: int,
    reason: str,
) -> OwnershipTransfer | None:
    """Move the studies `from_idx` owns or is admin on, and their biosamples, to
    `to_idx`, and record an `ownership_transfer` event beside the `study_access` ones.

    `study_idxs` names the studies; the biosamples that move are then those linked to
    them. "all" takes every study and every biosample the user owns, linked or not.
    `from_idx` may be disabled or retired.

    Returns None, writing nothing, when `from_idx` has no user account. Raises the 422
    of `require_eligible_owner` for a `to_idx` who may not own a study, StudiesNotHeld,
    and asyncpg.LockNotAvailableError when a lock wait runs out. A study or biosample
    that another transaction creates for `from_idx` meanwhile is not moved. Runs inside
    the caller's transaction, which it requires.
    """
    require_transaction(conn)
    await bound_lock_waits(conn)
    await _hold_users(conn, [from_idx, to_idx])
    is_user = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = $1)", from_idx
    )
    if not is_user:
        return None
    await require_eligible_owner(conn, candidate_idx=to_idx, detail=MSG_NEW_OWNER_NOT_ELIGIBLE)

    studies, access = await _lock_held_studies(conn, from_idx=from_idx, study_idxs=study_idxs)
    moved_idxs = [s.study_idx for s in studies]
    owned_idxs = [s.study_idx for s in studies if s.was_owner]
    await conn.execute(
        "UPDATE qiita.study SET owner_idx = $2 WHERE idx = ANY($1::bigint[])", owned_idxs, to_idx
    )
    events = await _move_access(
        conn,
        study_idxs=moved_idxs,
        access=access,
        from_idx=from_idx,
        to_idx=to_idx,
        actor_idx=actor_principal_idx,
    )
    biosample_idxs, published = await _move_biosamples(
        conn,
        study_idxs=None if study_idxs == "all" else moved_idxs,
        from_idx=from_idx,
        to_idx=to_idx,
    )
    if moved_idxs or biosample_idxs:
        # The idxs are the only record of who owned what, so a transfer to the wrong
        # user can be put right from the event.
        moved = AuthEvent(
            AuthEventType.OWNERSHIP_TRANSFER,
            from_idx,
            actor_principal_idx,
            {
                "to_principal_idx": to_idx,
                "reason": reason,
                "owned_study_idxs": owned_idxs,
                "admin_study_idxs": [s.study_idx for s in studies if not s.was_owner],
                "biosample_idxs": biosample_idxs,
            },
        )
        await record_event_bulk(conn, events=[moved, *events])
    return OwnershipTransfer(
        studies=studies,
        biosample_idxs=biosample_idxs,
        published_biosample_count=published,
        remaining=await find_delete_blockers(conn, from_idx),
    )

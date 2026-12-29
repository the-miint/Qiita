"""Transfer of one user's studies and biosamples to another user, the recipient.

A study's owner has every right on it with or without a `qiita.study_access` row, so
a transfer moves the owner column and the `admin` rows together: the recipient ends
with an `admin` row on each study, the user with none of any tier. What the user
created keeps its `created_by_idx`, and with it what the creator of a sequencing run
or pool may do there (docs/auth.md, "Transferring ownership").
"""

from collections.abc import Sequence
from dataclasses import dataclass, field

import asyncpg
from fastapi import HTTPException
from qiita_common.auth_constants import AuthEventType
from qiita_common.models import ALL_STUDIES, StudySelection, Tier

from ..db import bound_lock_waits
from ..repositories import require_transaction
from ..repositories.exported_entity import EntityKind, export_entity_id_select
from .audit import AuthEvent, record_event_bulk
from .guards import require_eligible_owner
from .principal_delete import Blocker, find_delete_blockers

MSG_RECIPIENT_NOT_ELIGIBLE = (
    "the recipient must be a user with a complete profile who is neither disabled nor retired"
)


class StudiesNotHeld(Exception):
    """The user neither owns nor is admin on some of the studies listed; nothing was
    written. `export_id_by_idx` maps each to its `QS<n>`, or None when no study has
    the idx."""

    def __init__(self, export_id_by_idx: dict[int, str | None]) -> None:
        names = [export_id or f"study_idx {idx}" for idx, export_id in export_id_by_idx.items()]
        super().__init__(f"neither owns nor is admin on {', '.join(names)}")
        self.export_id_by_idx = export_id_by_idx


@dataclass(frozen=True)
class TransferredStudy:
    study_idx: int
    export_entity_id: str
    was_owner: bool  # False: the user was `admin` on a study someone else owns


@dataclass(frozen=True)
class OwnershipTransfer:
    studies: list[TransferredStudy] = field(default_factory=list)
    biosample_idxs: list[int] = field(default_factory=list)
    # What the user still holds that refuses the delete of their account.
    remaining: dict[str, Blocker] = field(default_factory=dict)


async def _hold_users(conn: asyncpg.Connection, principal_idxs: Sequence[int]) -> None:
    """Keep both accounts from being deleted until this transaction ends: the shared
    side of the lock that `principal_delete.delete_user_principal` takes first."""
    for idx in sorted(principal_idxs):
        await conn.execute("SELECT pg_advisory_xact_lock_shared($1::bigint)", idx)


async def _lock_held_studies(
    conn: asyncpg.Connection, *, from_idx: int, study_idxs: StudySelection
) -> tuple[list[TransferredStudy], list[asyncpg.Record]]:
    """The studies in scope that the user owns or is admin on, and every
    `study_access` row on them, all locked. Raises StudiesNotHeld for a listed study
    that is not one of them."""
    named = None if study_idxs == ALL_STUDIES else sorted(set(study_idxs))
    # FOR UPDATE, not the weaker lock the UPDATE takes: a grant being inserted holds
    # its study FOR KEY SHARE for its foreign key, which only FOR UPDATE waits for, so
    # no access row appears after the next read.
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
            rows = await conn.fetch(
                f"SELECT study.idx, {export_entity_id_select(EntityKind.STUDY)}"
                "  FROM qiita.study WHERE study.idx = ANY($1::bigint[])",
                not_held,
            )
            known = {r["idx"]: r["export_entity_id"] for r in rows}
            raise StudiesNotHeld({idx: known.get(idx) for idx in not_held})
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
    """Give `to_idx` an `admin` row on each study and delete `from_idx`'s row. Returns
    one `study_access` event per row changed, for the caller to record."""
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
    for study_idx in study_idxs:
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
) -> list[int]:
    """Move the user's biosamples, those with an active link to one of `study_idxs`
    or, for None, all of them; return their idxs."""
    # Locked in idx order, as `fetch_biosamples_by_idxs` locks them, so that two
    # transactions over the same biosamples wait rather than deadlock.
    rows = await conn.fetch(
        "SELECT idx FROM qiita.biosample"
        " WHERE owner_idx = $1 AND ($2::bigint[] IS NULL OR EXISTS ("
        "       SELECT 1 FROM qiita.biosample_to_study bts"
        "        WHERE bts.biosample_idx = biosample.idx AND bts.retired = false"
        "          AND bts.study_idx = ANY($2::bigint[])))"
        " ORDER BY idx FOR NO KEY UPDATE",
        from_idx,
        study_idxs,
    )
    idxs = [r["idx"] for r in rows]
    await conn.execute(
        "UPDATE qiita.biosample SET owner_idx = $2 WHERE idx = ANY($1::bigint[])", idxs, to_idx
    )
    return idxs


async def transfer_ownership(
    conn: asyncpg.Connection,
    *,
    from_idx: int,
    to_idx: int,
    study_idxs: StudySelection,
    actor_principal_idx: int,
    reason: str,
) -> OwnershipTransfer | None:
    """Move the studies `from_idx` owns or is admin on, and their biosamples, to
    `to_idx`, and record an `ownership_transfer` event beside the `study_access` ones.

    `study_idxs` lists the studies; the biosamples that move are then those linked to
    them. ALL_STUDIES takes every study and every biosample the user owns, linked or
    not. `from_idx` may be disabled or retired.

    Returns None, writing nothing, when `from_idx` has no user account. Raises the 422
    of `require_eligible_owner` for a recipient who may not own a study, a 422 for a
    recipient who is the user, StudiesNotHeld,
    and asyncpg.LockNotAvailableError when a lock wait runs out; a statement that waits
    for several locks in turn can reach the pool's command_timeout first (TimeoutError).
    Waits for a transaction that holds one of the studies, and so moves the biosamples of
    the user's that it creates; it can miss one that a transaction not holding the study
    is creating. A study that is being created is not seen, and stays with the user. Runs
    inside the caller's transaction, which it requires.
    """
    require_transaction(conn)
    if from_idx == to_idx:
        # It would revoke the user's own `admin` rows after granting them.
        raise HTTPException(status_code=422, detail="the recipient is the same user")
    await bound_lock_waits(conn)
    await _hold_users(conn, [from_idx, to_idx])
    is_user = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = $1)", from_idx
    )
    if not is_user:
        return None
    await require_eligible_owner(conn, candidate_idx=to_idx, detail=MSG_RECIPIENT_NOT_ELIGIBLE)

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
    biosample_idxs = await _move_biosamples(
        conn,
        study_idxs=None if study_idxs == ALL_STUDIES else moved_idxs,
        from_idx=from_idx,
        to_idx=to_idx,
    )
    if moved_idxs or biosample_idxs:
        # Nothing else records which of the recipient's biosamples came from the user.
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
        remaining=await find_delete_blockers(conn, from_idx),
    )

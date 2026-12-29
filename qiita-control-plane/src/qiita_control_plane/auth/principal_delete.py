"""Deletion of a user's account, keeping the principal row that history points at.

What the user created or did (references, runs, work tickets, audit events) refers
to `qiita.principal`, and `qiita.auth_event` is append-only, so that row stays,
retired and without the user's name. Their profile, login identity, tokens and
study access are deleted. `qiita.email_receipt` and past `email_drift` audit events
are history and keep the addresses they recorded. A later login with the same
identity finds no `qiita.user_identity` row and creates a new principal
(`auth.principal.resolve_oidc`).
"""

from dataclasses import dataclass, field

import asyncpg
from qiita_common.auth_constants import AuthEventType, SystemRole, TokenRevokeReason
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    Tier,
    WorkTicketState,
)
from qiita_common.models.ena_import import RUNNING_BATCH_ITEM_STATES

from ..repositories import require_transaction
from .audit import record_event
from .token import revoke_principal_tokens

DELETED_USER_DISPLAY_NAME = "deleted user"
# Written in place of the admin's reason, which may name the user and goes to the
# audit event only.
DELETED_USER_RETIRE_REASON = "account deleted"

# Below the app pool's command_timeout (`db.get_pool`), which would end the request
# in a 500: a first ENA import holds its submitter's lock until it has registered.
_LOCK_TIMEOUT_MS = 3_000

# How many idxs of one kind a refusal lists; its count covers all of them.
BLOCKER_LIST_LIMIT = 20

# kind -> query of the idxs that refuse the delete. $1 is the principal.
# `prep_sample.owner_idx` is not here: no guard authorizes on it, so the prep_sample
# stays usable with the kept principal as its owner.
_BLOCKER_QUERIES: dict[str, tuple[str, tuple]] = {
    "study_owner": ("SELECT idx FROM qiita.study WHERE owner_idx = $1", ()),
    "study_admin": (
        "SELECT study_idx AS idx FROM qiita.study_access"
        " WHERE principal_idx = $1 AND access_tier = $2::qiita.tier",
        (Tier.ADMIN.value,),
    ),
    "study_principal_investigator": (
        "SELECT idx FROM qiita.study WHERE principal_investigator_idx = $1",
        (),
    ),
    "biosample_owner": ("SELECT idx FROM qiita.biosample WHERE owner_idx = $1", ()),
    # A completed ticket whose follow-on has no outcome yet still submits as its
    # originator (`follow_on.submit_follow_on`).
    "unfinished_work_ticket": (
        "SELECT work_ticket_idx AS idx FROM qiita.work_ticket"
        " WHERE originator_principal_idx = $1"
        "   AND (state = ANY($2::qiita.work_ticket_state[])"
        "        OR (state = $3::qiita.work_ticket_state AND on_success IS NOT NULL"
        "            AND follow_on_work_ticket_idx IS NULL AND follow_on_error IS NULL))",
        (list(NON_TERMINAL_WORK_TICKET_STATES), WorkTicketState.COMPLETED.value),
    ),
    # A running import registers studies and submits tickets as its submitter.
    "running_ena_import_batch": (
        "SELECT b.idx FROM qiita.ena_import_batch b"
        " WHERE b.submitted_by_principal_idx = $1"
        "   AND EXISTS (SELECT 1 FROM qiita.ena_import_batch_item i"
        "                WHERE i.batch_idx = b.idx AND i.state = ANY($2::text[]))",
        (list(RUNNING_BATCH_ITEM_STATES),),
    ),
}


@dataclass(frozen=True)
class Blocker:
    """The records of one kind that refuse the delete."""

    count: int
    idxs: list[int]  # the lowest BLOCKER_LIST_LIMIT


class PrincipalDeleteBlocked(Exception):
    """The user still holds something the delete would orphan; nothing was written."""

    def __init__(self, blockers: dict[str, Blocker]) -> None:
        super().__init__(", ".join(f"{kind}: {b.count}" for kind, b in blockers.items()))
        self.blockers = blockers


@dataclass(frozen=True)
class DeletedPrincipal:
    revoked_token_idxs: list[int] = field(default_factory=list)
    removed_study_access_count: int = 0


async def bound_lock_waits(conn: asyncpg.Connection) -> None:
    """Bound every lock wait for the rest of the caller's transaction by
    `_LOCK_TIMEOUT_MS`; a wait that runs out raises asyncpg.LockNotAvailableError."""
    await conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT_MS}ms'")


async def find_delete_blockers(conn: asyncpg.Connection, principal_idx: int) -> dict[str, Blocker]:
    """What refuses the delete of this user's account, by kind; empty when nothing
    does."""
    found: dict[str, Blocker] = {}
    for kind, (query, args) in _BLOCKER_QUERIES.items():
        rows = await conn.fetch(
            f"SELECT idx, count(*) OVER () AS n FROM ({query}) q"
            f" ORDER BY idx LIMIT {BLOCKER_LIST_LIMIT}",
            principal_idx,
            *args,
        )
        if rows:
            found[kind] = Blocker(count=rows[0]["n"], idxs=[r["idx"] for r in rows])
    return found


async def delete_user_principal(
    conn: asyncpg.Connection, *, principal_idx: int, actor_principal_idx: int, reason: str
) -> DeletedPrincipal | None:
    """Delete the user's account and record a `principal_deleted` event.

    Returns None, writing nothing, when the principal has no `qiita.user` row (no
    such principal, a service account, or an account already deleted). Raises
    PrincipalDeleteBlocked when `_BLOCKER_QUERIES` finds anything. A disabled or
    retired user can be deleted. Runs inside the caller's transaction, which it
    requires, and raises asyncpg.LockNotAvailableError when a lock wait passes
    `_LOCK_TIMEOUT_MS`.
    """
    require_transaction(conn)
    await bound_lock_waits(conn)
    # The key `qiita.tg_principal_must_be_user` locks before it checks a new owner
    # or PI. Taken before the row lock, the order in which that trigger's INSERT
    # takes the two: the delete of the user row takes it too, after the row lock, and
    # would deadlock with such an INSERT.
    await conn.execute("SELECT pg_advisory_xact_lock($1::bigint)", principal_idx)
    # FOR UPDATE waits for uncommitted rows that name the principal (a ticket, a
    # grant), so the checks below see them. A token, ticket or import written after
    # that is refused by `auth.principal.hold_active_principal`, a grant by
    # `fetch_grantee_by_email(hold=True)`, a study or biosample by the trigger.
    before = await conn.fetchrow(
        "SELECT p.system_role, p.disabled, p.retired FROM qiita.principal p"
        " JOIN qiita.user u ON u.principal_idx = p.idx"
        " WHERE p.idx = $1 FOR UPDATE",
        principal_idx,
    )
    if before is None:
        return None
    # Held so that no row is raised to admin after the check below.
    access = await conn.fetch(
        "SELECT study_idx, access_tier FROM qiita.study_access"
        " WHERE principal_idx = $1 ORDER BY study_idx FOR UPDATE",
        principal_idx,
    )
    blockers = await find_delete_blockers(conn, principal_idx)
    if blockers:
        raise PrincipalDeleteBlocked(blockers)

    revoked = await revoke_principal_tokens(
        conn,
        principal_idx=principal_idx,
        origin=None,
        actor_principal_idx=actor_principal_idx,
        reason=TokenRevokeReason.PRINCIPAL_DELETED,
    )
    # qiita.cli_login_code goes with its token and qiita.terms_acceptance with the
    # user row (ON DELETE CASCADE).
    for table in ("api_token", "study_access", "user_identity", "user"):
        await conn.execute(f"DELETE FROM qiita.{table} WHERE principal_idx = $1", principal_idx)
    # A principal cannot be both disabled and retired. One already retired keeps
    # who retired it and when.
    await conn.execute(
        "UPDATE qiita.principal SET"
        "  display_name = $2, system_role = $3::qiita.system_role,"
        "  disabled = false, disabled_at = NULL, disabled_by_idx = NULL, disable_reason = NULL,"
        "  retired = true,"
        "  retired_at = CASE WHEN retired THEN retired_at ELSE now() END,"
        "  retired_by_idx = CASE WHEN retired THEN retired_by_idx ELSE $4 END,"
        "  retire_reason = $5"
        " WHERE idx = $1",
        principal_idx,
        DELETED_USER_DISPLAY_NAME,
        SystemRole.USER.value,
        actor_principal_idx,
        DELETED_USER_RETIRE_REASON,
    )
    await record_event(
        conn,
        event_type=AuthEventType.PRINCIPAL_DELETED,
        principal_idx=principal_idx,
        actor_principal_idx=actor_principal_idx,
        detail={
            "reason": reason,
            "system_role": before["system_role"],
            "was_disabled": before["disabled"],
            "was_retired": before["retired"],
            "removed_study_access": [
                {"study_idx": r["study_idx"], "access_tier": r["access_tier"]} for r in access
            ],
        },
    )
    return DeletedPrincipal(
        revoked_token_idxs=revoked.revoked_token_idxs, removed_study_access_count=len(access)
    )

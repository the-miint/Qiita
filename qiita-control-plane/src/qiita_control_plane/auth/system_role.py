"""A change of a principal's `qiita.principal.system_role`, with the revocation
of browser tokens that a change of role takes.
"""

from dataclasses import dataclass

import asyncpg

from ..repositories import require_transaction
from .token import revoke_browser_tokens_on_role_change


@dataclass(frozen=True)
class SystemRoleChange:
    """What `set_system_role` did: the role the principal held before it, and
    the browser tokens it revoked (empty when the role did not change)."""

    old_role: str
    revoked_token_idxs: list[int]


async def set_system_role(
    conn: asyncpg.Connection,
    *,
    principal_idx: int,
    role: str,
    actor_principal_idx: int | None,
) -> SystemRoleChange | None:
    """Set the principal's system_role and, when that changes it, revoke its
    browser tokens (`revoke_browser_tokens_on_role_change`, one `token_revoke`
    event each, by `actor_principal_idx`; None for a writer with no
    authenticated principal).

    Returns None, writing nothing, when no principal has `principal_idx`. Runs
    on the caller's connection, inside its transaction, which it requires. The
    row is read `FOR UPDATE`: a concurrent change waits until this one commits,
    then reads the role it wrote, so `old_role` and the decision to revoke rest
    on the current role. Writes no `system_role_change` event; a writer that
    audits the change records one itself from `old_role`, and since the
    `token_revoke` events of the revocation are written here, that event comes
    after them in the audit log.
    """
    require_transaction(conn)
    old_role = await conn.fetchval(
        "SELECT system_role FROM qiita.principal WHERE idx = $1 FOR UPDATE", principal_idx
    )
    if old_role is None:
        return None
    await conn.execute(
        "UPDATE qiita.principal SET system_role = $1 WHERE idx = $2",
        role,
        principal_idx,
    )
    revoked: list[int] = []
    if old_role != role:
        result = await revoke_browser_tokens_on_role_change(
            conn, principal_idx=principal_idx, actor_principal_idx=actor_principal_idx
        )
        revoked = result.revoked_token_idxs
    return SystemRoleChange(old_role=old_role, revoked_token_idxs=revoked)

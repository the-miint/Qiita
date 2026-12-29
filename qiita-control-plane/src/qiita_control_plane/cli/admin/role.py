"""qiita-admin CLI — role changes: `set-system-role` (direct DB, bootstrap)
and `principal set-role` (HTTP, audited); and `principal delete` (HTTP, audited).
"""

import argparse
import asyncio
import sys

from qiita_common.api_paths import (
    PATH_ADMIN_PREFIX,
    PATH_ADMIN_PRINCIPAL_DELETE,
    PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE,
)
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, SystemRole

from ...auth.system_role import set_system_role
from .. import _common
from ._helpers import open_admin_connection, requires_database_url

# Derived from SystemRole so the role list isn't repeated anywhere in this
# file — adding `SystemRole.X` widens validation, error message, and `--help`
# automatically.
_VALID_ROLE_VALUES = tuple(r.value for r in SystemRole)

# ---------------------------------------------------------------------------
# Bootstrap subcommand: set-system-role (direct DB)
# ---------------------------------------------------------------------------


async def _set_system_role(database_url: str, email: str, role: str) -> tuple[int, list[int]]:
    """Update the principal's system_role by email lookup.

    Returns the principal_idx that was updated and the token_idxs of the
    browser tokens that a change of role revoked (empty when the principal
    already held `role`). Refuses to operate on idx=1 (the system principal).
    Raises with a clear message if the email is not found (the operator
    probably hasn't logged in via OIDC yet, which is what creates the
    principal+user pair).
    """
    if role not in _VALID_ROLE_VALUES:
        raise ValueError(f"role must be one of {' / '.join(_VALID_ROLE_VALUES)} (got {role!r})")
    conn = await open_admin_connection(database_url)
    try:
        idx = await conn.fetchval(
            "SELECT u.principal_idx FROM qiita.user u WHERE u.email = $1",
            email,
        )
        if idx is None:
            raise RuntimeError(
                f"no user with email {email!r} — has this user logged in"
                " via OIDC at least once? First login creates the principal+user"
                " rows; only then can their role be set."
            )
        if idx == SYSTEM_PRINCIPAL_IDX:
            raise RuntimeError(
                f"refusing to modify the system principal (idx={SYSTEM_PRINCIPAL_IDX})"
            )
        async with conn.transaction():
            change = await set_system_role(
                conn, principal_idx=idx, role=role, actor_principal_idx=None
            )
        if change is None:
            raise RuntimeError(f"principal idx={idx} was deleted before its role could be set")
        return idx, change.revoked_token_idxs
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# HTTP subcommand: principal set-role
# ---------------------------------------------------------------------------


def _nonblank_reason(value: str) -> str:
    """argparse `type=` for --reason: the audit event must say why."""
    if not value.strip():
        raise argparse.ArgumentTypeError("must not be blank")
    return value


def _principal_set_role(base_url: str, token: str, email: str, role: str, reason: str) -> dict:
    """Resolve `email` to its principal, then PATCH its system_role through the
    admin route, which records the change (with `reason`) in the audit log.

    Refuses (RuntimeError) a disabled or retired principal, and sends nothing
    when the principal already holds `role`, so no `from == to` event is written.
    """
    found = _common.lookup_principal_by_email(base_url, token, email)
    principal_idx = found.principal_idx
    for flag in ("disabled", "retired"):
        if getattr(found, flag):
            raise RuntimeError(f"{email} is {flag}; refusing to change its role")
    result = {"principal_idx": principal_idx, "email": email, "from": found.system_role.value}
    if found.system_role == role:
        return {**result, "to": role, "changed": False}
    _common._request(
        "PATCH",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=principal_idx)}",
        json={"system_role": role, "reason": reason},
    )
    return {**result, "to": role, "changed": True}


# ---------------------------------------------------------------------------
# HTTP subcommand: principal delete
# ---------------------------------------------------------------------------


def _principal_delete(base_url: str, token: str, email: str, reason: str) -> dict:
    """Resolve `email` to its principal, then delete that user's account."""
    found = _common.lookup_principal_by_email(base_url, token, email)
    resp = _common._request(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}"
        f"{PATH_ADMIN_PRINCIPAL_DELETE.format(principal_idx=found.principal_idx)}",
        json={"reason": reason},
    )
    return {"email": email, **resp.json()}


# ---------------------------------------------------------------------------
# Subcommand handlers (registered via parser.set_defaults(handler=...))
# ---------------------------------------------------------------------------


@requires_database_url
def _handle_set_system_role(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    try:
        idx, revoked = asyncio.run(_set_system_role(database_url, args.email, args.role))
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(
        f"updated principal idx={idx} system_role={args.role} revoked_browser_tokens={len(revoked)}"
    )
    return 0


def _handle_principal_set_role(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    try:
        return _common.run_http_subcommand(
            lambda t: _principal_set_role(args.base_url, t, args.email, args.role, args.reason)
        )
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def _handle_principal_delete(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(
        lambda t: _principal_delete(args.base_url, t, args.email, args.reason)
    )

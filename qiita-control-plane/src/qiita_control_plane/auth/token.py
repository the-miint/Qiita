"""Opaque API token mint / verify / last-used coalescing.

The DB stores SHA-256(plaintext) in qiita.api_token.token_hash (BYTEA UNIQUE).
Plaintext is shown exactly once at mint time and never logged. Verification
is a hash lookup with side checks for revocation, expiry, principal
disabled/retired status and, for a browser session's token, its idle limit.
last_used_at writes are fire-and-forget and coalesced to at most one per
LAST_USED_AT_COALESCE_INTERVAL per token at the predicate level.
"""

import asyncio
import hashlib
import logging
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import asyncpg
from qiita_common.auth_constants import (
    LAST_USED_AT_COALESCE_INTERVAL,
    AuthEventType,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.models import RevokeAllTokensResponse

from ..repositories import require_transaction
from . import TOKEN_BODY_BYTES, TOKEN_HASH_BYTES, TOKEN_PREFIX, TOKEN_TOTAL_LEN
from .audit import AuthEvent, record_event_bulk
from .scopes import VALID_SCOPES

log = logging.getLogger(__name__)

# A browser session's absolute limit: its token's `expires_at`, counted from
# sign-in. The session cookie's Max-Age matches it, but the server enforces it.
BROWSER_SESSION_LIFETIME = timedelta(hours=8)

# A browser session's idle limit: `verify_api_token` refuses a browser token
# whose last use is older than this. The last use is
# `COALESCE(last_used_at, created_at)`; `last_used_at` trails the latest request by
# up to LAST_USED_AT_COALESCE_INTERVAL (`record_token_use`), and a lost write can
# only end a session early. A request that carries the background-refresh header
# records no use (`record_use=False`), so a page left refreshing goes idle.
BROWSER_SESSION_IDLE_LIMIT = timedelta(minutes=30)

# A CSRF value, a browser session's or the preferences cookie's:
# `secrets.token_urlsafe` of this many bytes.
CSRF_VALUE_BYTES = 32

# Strong references to the fire-and-forget last_used_at tasks. asyncio holds
# only a weak reference to a bare create_task, so without this the task can be
# garbage-collected mid-flight before the last_used_at write lands. Each task
# removes itself on completion.
_background_tasks: set[asyncio.Task] = set()


class TokenHashCollision(RuntimeError):
    """SHA-256 collision on `qiita.api_token.token_hash`. Effectively
    impossible with 256 bits of entropy from `secrets.token_urlsafe(32)`
    plus a cryptographic digest; surfaced loudly rather than silently
    shadowing the colliding token. Inherits from RuntimeError so blanket
    handlers still catch it; named so tests / audit-replay tools can
    target it specifically.
    """


@dataclass(frozen=True, slots=True)
class VerifiedToken:
    principal_idx: int
    token_idx: int
    scopes: frozenset[str]
    origin: TokenOrigin
    # Set exactly when `origin` is browser (`api_token_csrf_value_browser_only_check`).
    csrf_value: str | None


@dataclass(frozen=True, slots=True)
class BrowserToken:
    """A freshly minted browser session token. `plaintext` goes into the session
    cookie and is never logged; `csrf_value` is what the session's forms echo."""

    plaintext: str
    token_idx: int
    csrf_value: str
    expires_at: datetime


def new_csrf_value() -> str:
    """A fresh random CSRF value, for a browser session or the preferences cookie."""
    return secrets.token_urlsafe(CSRF_VALUE_BYTES)


def _generate_token() -> tuple[str, bytes]:
    """Generate a fresh (plaintext, sha256) pair. Pure; no I/O."""
    plaintext = TOKEN_PREFIX + secrets.token_urlsafe(TOKEN_BODY_BYTES)
    digest = hashlib.sha256(plaintext.encode("ascii")).digest()
    assert len(digest) == TOKEN_HASH_BYTES, "sha256 must produce 32 bytes"
    return plaintext, digest


async def mint_api_token(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    principal_idx: int,
    label: str,
    scopes: list[str],
    origin: TokenOrigin,
    expires_at: datetime | None = None,
) -> tuple[str, int]:
    """Mint a new opaque `cli` or `service` token, recording the mint path in
    `origin`. A `browser` token is minted only by `mint_browser_token`, which
    gives it its CSRF value and the session lifetime; `origin=browser` here raises
    ValueError.

    Returns (plaintext, token_idx). Plaintext must be returned to the caller
    exactly once and never logged. Raises ValueError on unknown scopes;
    raises TokenHashCollision (a RuntimeError subclass) on the
    extraordinarily unlikely event of a token_hash collision — surfaced
    rather than silently shadowing another token.

    `pool_or_conn` accepts either an asyncpg.Pool or a Connection — the
    same `.fetchval(...)` API works for both, so callers can write inside
    an existing transaction by passing the connection.
    """
    origin = TokenOrigin(origin)
    if origin is TokenOrigin.BROWSER:
        raise ValueError("a browser token is minted by mint_browser_token")
    return await _insert_token(
        pool_or_conn,
        principal_idx=principal_idx,
        label=label,
        scopes=scopes,
        origin=origin,
        expires_at=expires_at,
        csrf_value=None,
    )


async def mint_browser_token(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    principal_idx: int,
    label: str,
    scopes: list[str],
) -> BrowserToken:
    """Mint a browser session's token: origin `browser`, a fresh CSRF value, and
    `expires_at` BROWSER_SESSION_LIFETIME from now. Raises as `mint_api_token`."""
    csrf_value = new_csrf_value()
    expires_at = datetime.now(UTC) + BROWSER_SESSION_LIFETIME
    plaintext, token_idx = await _insert_token(
        pool_or_conn,
        principal_idx=principal_idx,
        label=label,
        scopes=scopes,
        origin=TokenOrigin.BROWSER,
        expires_at=expires_at,
        csrf_value=csrf_value,
    )
    return BrowserToken(
        plaintext=plaintext, token_idx=token_idx, csrf_value=csrf_value, expires_at=expires_at
    )


async def _insert_token(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    principal_idx: int,
    label: str,
    scopes: list[str],
    origin: TokenOrigin,
    expires_at: datetime | None,
    csrf_value: str | None,
) -> tuple[str, int]:
    unknown = set(scopes) - VALID_SCOPES
    if unknown:
        raise ValueError(f"Unknown scopes: {sorted(unknown)}")

    plaintext, token_hash = _generate_token()

    try:
        token_idx = await pool_or_conn.fetchval(
            "INSERT INTO qiita.api_token"
            "  (principal_idx, token_hash, label, scopes, origin, expires_at, csrf_value)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7)"
            " RETURNING token_idx",
            principal_idx,
            token_hash,
            label,
            list(scopes),
            origin,
            expires_at,
            csrf_value,
        )
    except asyncpg.UniqueViolationError as exc:
        # 256 bits of entropy + cryptographic hash → effectively impossible.
        # Surfacing rather than silently overwriting protects against an
        # attacker-engineered collision (also impossible, but: principle).
        raise TokenHashCollision("token_hash collision — refusing to shadow") from exc

    return plaintext, token_idx


async def revoke_principal_tokens(
    conn: asyncpg.Connection,
    *,
    principal_idx: int,
    origin: TokenOrigin | None,
    actor_principal_idx: int | None,
    reason: TokenRevokeReason,
) -> RevokeAllTokensResponse:
    """Revoke the principal's active tokens of one `origin`, or of every origin
    when `origin` is None, and record one `token_revoke` event per token revoked.

    `already_revoked_count` counts the principal's tokens of the same selection
    that were revoked before this call. `actor_principal_idx` is None when no
    principal performed the action. Runs on the caller's connection, inside its
    transaction, which it requires.
    """
    await _lock_holder(conn, principal_idx)
    rows = await conn.fetch(
        "UPDATE qiita.api_token SET revoked_at = now()"
        " WHERE principal_idx = $1 AND revoked_at IS NULL"
        "   AND ($2::text IS NULL OR origin = $2)"
        " RETURNING token_idx",
        principal_idx,
        origin,
    )
    revoked_idxs = sorted(r["token_idx"] for r in rows)
    already_revoked = await conn.fetchval(
        "SELECT count(*) FROM qiita.api_token"
        " WHERE principal_idx = $1 AND revoked_at IS NOT NULL"
        "   AND ($2::text IS NULL OR origin = $2)"
        "   AND token_idx <> ALL($3::bigint[])",
        principal_idx,
        origin,
        revoked_idxs,
    )
    await _record_token_revokes(
        conn,
        principal_idx=principal_idx,
        actor_principal_idx=actor_principal_idx,
        token_idxs=revoked_idxs,
        reason=reason,
    )
    return RevokeAllTokensResponse(
        revoked_token_idxs=revoked_idxs, already_revoked_count=already_revoked
    )


async def revoke_browser_tokens_on_role_change(
    conn: asyncpg.Connection, *, principal_idx: int, actor_principal_idx: int | None
) -> RevokeAllTokensResponse:
    """Revoke the principal's `browser` tokens after its system role changed.

    OWASP's Session Management Cheat Sheet says to renew a session after any
    privilege-level change; revoking the browser tokens makes the user sign in
    again in the browser under the new role. `cli` and `service` tokens
    are left as they are. Runs on the caller's connection, so the revocation
    commits or rolls back with the role change.
    """
    return await revoke_principal_tokens(
        conn,
        principal_idx=principal_idx,
        origin=TokenOrigin.BROWSER,
        actor_principal_idx=actor_principal_idx,
        reason=TokenRevokeReason.SYSTEM_ROLE_CHANGE,
    )


async def revoke_token(
    conn: asyncpg.Connection,
    *,
    token_idx: int,
    principal_idx: int,
    reason: TokenRevokeReason,
) -> bool:
    """Revoke one active token of the principal's and record a `token_revoke` event
    with `reason`, the principal as its own actor. False, with nothing written, when
    the token is not the principal's or is already revoked. Runs on the caller's
    connection, inside its transaction, which it requires."""
    await _lock_holder(conn, principal_idx)
    revoked = await conn.fetchval(
        "UPDATE qiita.api_token SET revoked_at = now()"
        " WHERE token_idx = $1 AND principal_idx = $2 AND revoked_at IS NULL"
        " RETURNING token_idx",
        token_idx,
        principal_idx,
    )
    if revoked is None:
        return False
    await _record_token_revokes(
        conn,
        principal_idx=principal_idx,
        actor_principal_idx=principal_idx,
        token_idxs=[token_idx],
        reason=reason,
    )
    return True


async def revoke_replaced_browser_token(
    conn: asyncpg.Connection,
    *,
    token_idx: int,
    actor_principal_idx: int,
) -> bool:
    """Revoke one active `browser` token, whichever principal holds it, and record
    a `token_revoke` event (`reason: session_replaced`) on its holder, with
    `actor_principal_idx` as the actor. False, with nothing written, when the token
    is of another origin or is already revoked, which includes a token whose holder
    was deleted while this waited (the delete revokes and removes it). Runs on the
    caller's connection, inside its transaction, which it requires.
    """
    require_transaction(conn)
    holder = await conn.fetchval(
        "SELECT principal_idx FROM qiita.api_token WHERE token_idx = $1 AND origin = $2",
        token_idx,
        TokenOrigin.BROWSER,
    )
    if holder is None:
        return False
    await _lock_holder(conn, holder)
    revoked = await conn.fetchval(
        "UPDATE qiita.api_token SET revoked_at = now()"
        " WHERE token_idx = $1 AND revoked_at IS NULL RETURNING token_idx",
        token_idx,
    )
    if revoked is None:
        return False
    await _record_token_revokes(
        conn,
        principal_idx=holder,
        actor_principal_idx=actor_principal_idx,
        token_idxs=[token_idx],
        reason=TokenRevokeReason.SESSION_REPLACED,
    )
    return True


async def _lock_holder(conn: asyncpg.Connection, principal_idx: int) -> None:
    """Lock the principal row of the holder of the tokens about to be revoked (FOR
    KEY SHARE), before their token rows, in the order
    `auth.principal_delete.delete_user_principal` and `auth.system_role.set_system_role`
    take them. The `token_revoke` event's foreign key locks that row too, but after
    the token: a delete or a role change of the holder that holds the row and waits
    for the token would then deadlock with the revoke. Requires the caller's
    transaction, which holds the lock."""
    require_transaction(conn)
    await conn.execute("SELECT 1 FROM qiita.principal WHERE idx = $1 FOR KEY SHARE", principal_idx)


async def _record_token_revokes(
    conn: asyncpg.Connection,
    *,
    principal_idx: int,
    actor_principal_idx: int | None,
    token_idxs: list[int],
    reason: TokenRevokeReason,
) -> None:
    """One `token_revoke` event per token of `token_idxs`, each on `principal_idx`,
    the tokens' holder."""
    await record_event_bulk(
        conn,
        events=[
            AuthEvent(
                event_type=AuthEventType.TOKEN_REVOKE,
                principal_idx=principal_idx,
                actor_principal_idx=actor_principal_idx,
                detail={"token_idx": token_idx, "reason": reason},
            )
            for token_idx in token_idxs
        ],
    )


async def verify_api_token(
    pool: asyncpg.Pool,
    plaintext: str,
    *,
    origin: TokenOrigin | None = None,
    record_use: bool = True,
) -> VerifiedToken | None:
    """Verify a presented opaque token. Returns None on any rejection.

    Rejection conditions (all return None):
    - Plaintext doesn't start with `qk_` (malformed prefix)
    - Plaintext length wrong
    - No matching active (revoked_at IS NULL) row
    - Token expired (expires_at < now())
    - Owning principal is disabled or retired
    - A browser token idle for longer than BROWSER_SESSION_IDLE_LIMIT
    - `origin` is given and the token's origin is another

    On success, schedules a fire-and-forget last_used_at update unless
    `record_use` is False (a background refresh, which is not the user's activity).
    """
    if not plaintext.startswith(TOKEN_PREFIX):
        return None
    if len(plaintext) != TOKEN_TOTAL_LEN:
        return None

    token_hash = hashlib.sha256(plaintext.encode("ascii")).digest()

    # Every rejection condition lives in the WHERE clause so we get a
    # single row-or-None answer with one DB clock reading. Splitting
    # `revoked_at IS NULL` from `expires_at < now()` between SQL and
    # Python would make verification depend on whether the DB and Python
    # process clocks agree. The idle condition is here too, rather than in a
    # check after verify, which would read the last_used_at that this verify's
    # own update had just written.
    row = await pool.fetchrow(
        "SELECT t.token_idx, t.principal_idx, t.scopes, t.origin, t.csrf_value"
        " FROM qiita.api_token t"
        " JOIN qiita.principal p ON p.idx = t.principal_idx"
        " WHERE t.token_hash = $1"
        "   AND t.revoked_at IS NULL"
        "   AND (t.expires_at IS NULL OR t.expires_at > now())"
        "   AND (t.origin <> $2 OR COALESCE(t.last_used_at, t.created_at) > now() - $3::interval)"
        "   AND ($4::text IS NULL OR t.origin = $4)"
        "   AND NOT p.disabled"
        "   AND NOT p.retired",
        token_hash,
        TokenOrigin.BROWSER,
        BROWSER_SESSION_IDLE_LIMIT,
        origin,
    )
    if row is None:
        return None

    if record_use:
        schedule_token_use(pool, row["token_idx"])

    return VerifiedToken(
        principal_idx=row["principal_idx"],
        token_idx=row["token_idx"],
        scopes=frozenset(row["scopes"]),
        origin=TokenOrigin(row["origin"]),
        csrf_value=row["csrf_value"],
    )


def schedule_token_use(pool: asyncpg.Pool, token_idx: int) -> None:
    """Start a fire-and-forget `record_token_use` for the token, for a caller that
    verified with `record_use=False` and decides afterwards that the request
    counts as a use."""
    task = asyncio.create_task(record_token_use(pool, token_idx))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


# The start of the statement below. `testing.postgres.until_blocked_by` tells the
# write from the request that caused it by this text.
LAST_USED_AT_UPDATE = "UPDATE qiita.api_token SET last_used_at"


async def record_token_use(pool: asyncpg.Pool, token_idx: int) -> None:
    """Coalesce last_used_at writes to one per LAST_USED_AT_COALESCE_INTERVAL per
    token, so a token verified on every request does not make its row a hot spot
    of writes.

    Skipped on the row level (predicate) and on the connection level
    (try/except). Never blocks verify: it runs after verify answered, and a
    failed write only logs. For a `cli` or `service` token last_used_at is
    observability; for a `browser` token it is also the idle clock that
    `verify_api_token` reads, so a lost write can end a browser session early
    (BROWSER_SESSION_IDLE_LIMIT), never extend one.
    """
    try:
        await pool.execute(
            f"{LAST_USED_AT_UPDATE} = now()"
            " WHERE token_idx = $1"
            "   AND (last_used_at IS NULL OR last_used_at < now() - $2::interval)",
            token_idx,
            LAST_USED_AT_COALESCE_INTERVAL,
        )
    except asyncpg.PostgresError:
        # Swallowed because we're invoked via asyncio.create_task — no caller
        # to receive a raise. `warning` (not `error`) because the auth flow
        # already succeeded; a lost write ends a browser session early at worst.
        log.warning("last_used_at update failed token_idx=%s", token_idx, exc_info=True)

"""Principal types and the request-time resolver.

A Principal is the typed view of an authenticated request. Three runtime
kinds:
  - HumanUser   — has rows in qiita.user (subtype of principal)
  - ServiceAccount — has rows in qiita.service_account (subtype of principal)
  - Anonymous   — no credential

The resolver dispatches by Authorization-header shape:
  - "Bearer qk_..."         → token path (opaque-token verifier)
  - "Bearer eyJ...x.y.z"    → OIDC path (JWT verifier + first-login UPSERT)
  - "Bearer <other>"        → 401 malformed
  - non-Bearer              → 401
  - missing                 → the browser session cookie, when the request's
                              `X-Qiita-CSRF` header carries the session's CSRF
                              value (`auth.browser_session`); otherwise Anonymous

For OIDC, first-login creates principal + user + user_identity atomically.
Email-collision-with-different-(iss,sub) returns 409 + audit event. Concurrent
first-logins for the same (iss, sub) race on the user_identity PK; the
loser catches the unique violation, re-reads, and returns the winner's
principal_idx.

Disabled / retired principals are rejected at the resolver layer for both
paths — verify_api_token already filters by these flags, and the OIDC
upsert refuses to construct a Principal for a (disabled OR retired) row.
"""

from dataclasses import dataclass

import asyncpg
from fastapi import HTTPException, Request
from qiita_common.auth_constants import (
    BEARER_PREFIX,
    MSG_PRINCIPAL_DISABLED_OR_RETIRED,
    MSG_PRINCIPAL_NOT_FOUND,
    SYSTEM_PRINCIPAL_IDX,
    AuthEventType,
    SystemRole,
    role_at_least,
)

from ..deps import get_db_pool
from ..error_responses import raises
from ..repositories import require_transaction
from . import TOKEN_PREFIX
from .audit import record_event, sha256_hex
from .browser_session import (
    CSRF_HEADER,
    csrf_values_match,
    records_use,
    session_cookie,
    verify_session_token,
)
from .db import insert_principal, rows_affected
from .oidc import InvalidJwt, JwtVerifier
from .scopes import role_ceiling
from .terms_gate import TermsGateOutcome, gate_human
from .token import VerifiedToken, schedule_token_use, verify_api_token


def _human_user_from_row(row, *, scopes: frozenset[str]) -> HumanUser:
    """Construct a HumanUser from a row exposing
    `idx, email, system_role, profile_complete, disabled, retired`.

    Both call sites (`_principal_for_token` and `_build_human_user`) select these
    columns; only the surrounding query and scopes-source differ.
    """
    return HumanUser(
        principal_idx=row["idx"],
        email=row["email"],
        system_role=row["system_role"],
        scopes=scopes,
        profile_complete=row["profile_complete"],
        disabled=row["disabled"],
        retired=row["retired"],
    )


def _service_account_from_row(row, *, scopes: frozenset[str]) -> ServiceAccount:
    """Construct a ServiceAccount from a row exposing
    `idx, service_name, disabled, retired`.

    `service_name` is the LEFT JOIN alias used by `_principal_for_token`'s SELECT;
    future loaders reading from `qiita.service_account` directly should
    alias their `name` column the same way.
    """
    return ServiceAccount(
        principal_idx=row["idx"],
        name=row["service_name"],
        scopes=scopes,
        disabled=row["disabled"],
        retired=row["retired"],
    )


class Principal:
    """Base for HumanUser, ServiceAccount, Anonymous.

    Default capability methods return False so guards can call methods
    without isinstance gymnastics. Empty __slots__ keeps subclasses
    (frozen slotted dataclasses) memory-tight and lets them inherit from
    Principal while still being instances of it for FastAPI typing.
    """

    __slots__ = ()

    def has_role(self, role: str) -> bool:
        return False

    def has_role_at_least(self, role: str) -> bool:
        return False

    def has_scope(self, scope: str) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class HumanUser(Principal):
    principal_idx: int
    email: str
    system_role: str  # one of qiita.system_role enum: user / wet_lab_admin / system_admin
    scopes: frozenset[str]
    profile_complete: bool
    disabled: bool
    retired: bool

    def has_role(self, role: str) -> bool:
        return self.system_role == role

    def has_role_at_least(self, role: str) -> bool:
        return role_at_least(self.system_role, role)

    def has_scope(self, scope: str) -> bool:
        return scope in self.scopes


@dataclass(frozen=True, slots=True)
class ServiceAccount(Principal):
    principal_idx: int
    name: str
    scopes: frozenset[str]
    disabled: bool
    retired: bool

    def has_scope(self, scope: str) -> bool:
        return scope in self.scopes

    # has_role / has_role_at_least always return False — services don't
    # use the system_role hierarchy. Their authz is scope-only.


@dataclass(frozen=True, slots=True)
class Anonymous(Principal):
    pass


# ---------------------------------------------------------------------------
# Resolver
# ---------------------------------------------------------------------------

# The `request.state` attribute holding the `token_idx` of the opaque token that
# authenticated the request (bearer or session cookie); absent for a JWT or an
# anonymous request. `POST /auth/token/revoke-current` revokes it.
REQUEST_TOKEN_IDX_STATE = "api_token_idx"


def _looks_like_jwt(s: str) -> bool:
    """Cheap structural check: a JWT has exactly two dots separating
    header.payload.signature segments. We delegate the actual signature
    verification to PyJWT — this is just dispatch."""
    return s.count(".") == 2


# Resolving a JWT bearer can also answer 409 (a first sign-in's email belongs to
# another identity) and 503 (the deployment cannot verify JWTs). Declared on
# every route, they would bury the 409s and 503s that say something about the
# route; the sign-in routes, which resolve a bearer in their own body, declare them.
# 403 is the terms gate's refusal.
@raises(401, 403)
async def get_current_principal(request: Request) -> Principal:
    """FastAPI dependency: the principal this request proceeds as.

    `resolve_principal`'s answer, passed through the terms gate
    (`auth.terms_gate.gate_human`); how each route answers a human who has not
    accepted the current terms is in `TermsRoutePolicy`'s docstring. Every guard
    depends on this, so the gate runs once per request.
    """
    principal = await resolve_principal(request)
    if not isinstance(principal, HumanUser):
        return principal
    outcome = await gate_human(request, principal.principal_idx)
    if outcome is TermsGateOutcome.AS_ANONYMOUS:
        return Anonymous()
    return principal


async def resolve_principal(request: Request) -> Principal:
    """Resolve the principal the request's Authorization header names.

    Returns:
      - Anonymous() when no Authorization header is present at all, unless the
        session cookie counts (`_resolve_session_cookie`).
      - HumanUser / ServiceAccount on successful auth.

    Raises HTTPException 401 on any malformed authentication attempt:
      - non-Bearer scheme (e.g., `Authorization: Basic xxx`),
      - `Authorization: Bearer ` with empty credential,
      - bearer payload that is neither a `qk_` token nor JWT-shaped,
      - invalid token / JWT, or disabled/retired principal.

    Raises 503 if a JWT-shaped bearer arrives but the OIDC verifier is
    not configured.

    Policy: an `Authorization` header is read as an authentication
    *attempt*. Treating malformed attempts as Anonymous would silently
    hide client misconfiguration on public routes; a 401 surfaces the
    failure so the client can fix the request.
    """
    auth = request.headers.get("Authorization", "")
    if not auth:
        return await _resolve_session_cookie(request)
    if not auth.startswith(BEARER_PREFIX):
        raise HTTPException(
            status_code=401,
            detail="unsupported authentication scheme; only Bearer is accepted",
        )
    bearer = auth[len(BEARER_PREFIX) :].strip()
    if not bearer:
        raise HTTPException(status_code=401, detail="empty bearer credential")

    pool = get_db_pool(request)

    if bearer.startswith(TOKEN_PREFIX):
        return await _resolve_token(request, pool, bearer)
    if _looks_like_jwt(bearer):
        verifier = get_oidc_verifier(request)
        return await resolve_oidc(pool, verifier, bearer)

    raise HTTPException(status_code=401, detail="malformed bearer token")


def get_oidc_verifier(request: Request) -> JwtVerifier:
    """Return the configured JWKS-backed JWT verifier from app state.

    503s rather than 500s because a missing verifier reflects a deployment
    config gap (AUTHROCKET_* env vars), not a bug — callers downstream are
    correct, the service is not ready to authenticate JWT bearers.
    """
    verifier = getattr(request.app.state, "oidc_verifier", None)
    if verifier is None:
        raise HTTPException(
            status_code=503,
            detail="OIDC verifier is not configured (set AUTHROCKET_* env vars)",
        )
    return verifier


# ---------------------------------------------------------------------------
# Token path
# ---------------------------------------------------------------------------


async def _resolve_session_cookie(request: Request) -> Principal:
    """The principal of a request with no `Authorization` header: the browser
    session's, when the session cookie names a live browser token and the
    `X-Qiita-CSRF` header carries its CSRF value; Anonymous otherwise. A cookie that
    does not count is not an authentication attempt (the browser sends it on every
    request), so it never answers 401. The token's use is recorded only once the
    header matches."""
    cookie = session_cookie(request)
    submitted = request.headers.get(CSRF_HEADER)
    if cookie is None or not submitted:
        return Anonymous()
    pool = get_db_pool(request)
    verified = await verify_session_token(pool, cookie, record_use=False)
    if verified is None or not csrf_values_match(verified.csrf_value, submitted):
        return Anonymous()
    if records_use(request):
        schedule_token_use(pool, verified.token_idx)
    setattr(request.state, REQUEST_TOKEN_IDX_STATE, verified.token_idx)
    return await _principal_for_token(pool, verified)


async def _resolve_token(request: Request, pool: asyncpg.Pool, plaintext: str) -> Principal:
    verified = await verify_api_token(pool, plaintext, record_use=records_use(request))
    if verified is None:
        raise HTTPException(status_code=401, detail="invalid or revoked token")
    setattr(request.state, REQUEST_TOKEN_IDX_STATE, verified.token_idx)
    return await _principal_for_token(pool, verified)


async def _principal_for_token(pool: asyncpg.Pool, verified: VerifiedToken) -> Principal:
    # verify_api_token already filters disabled/retired. Re-fetch principal
    # info to populate the typed Principal. The CASE expression makes the
    # kind dispatch explicit rather than inferring it from "which LEFT-JOIN
    # column is non-null"; matches the convention used in routes/admin.py.
    row = await pool.fetchrow(
        "SELECT p.idx, p.system_role, p.disabled, p.retired,"
        "  u.email, u.profile_complete,"
        "  sa.name AS service_name,"
        "  CASE"
        "    WHEN u.principal_idx IS NOT NULL THEN 'user'"
        "    WHEN sa.principal_idx IS NOT NULL THEN 'service'"
        "    ELSE 'bare'"
        "  END AS kind"
        " FROM qiita.principal p"
        " LEFT JOIN qiita.user u ON u.principal_idx = p.idx"
        " LEFT JOIN qiita.service_account sa ON sa.principal_idx = p.idx"
        " WHERE p.idx = $1",
        verified.principal_idx,
    )
    if row is None:
        # Token references missing principal — schema FK would normally
        # prevent this, but fail closed.
        raise HTTPException(status_code=401, detail=MSG_PRINCIPAL_NOT_FOUND)

    kind = row["kind"]
    if kind == "user":
        # Intersect the token's frozen mint-time scopes with the principal's
        # CURRENT role ceiling, so a role downgrade (or a shrunk
        # ROLE_IMPLIED_SCOPES) immediately narrows what an already-minted PAT
        # can do — no revocation needed. Without this, a demoted user's PAT kept
        # its old ceiling's scopes on scope-only-gated routes until expiry. The
        # OIDC path already ceiling-bounds at resolve time (see _build_human_user);
        # this closes the same gap for long-lived PATs. (Service accounts have a
        # fixed, non-role ceiling enforced at mint, so role-downgrade doesn't
        # apply to them — their path is unchanged.)
        effective = verified.scopes & role_ceiling(row["system_role"])
        return _human_user_from_row(row, scopes=effective)
    if kind == "service":
        return _service_account_from_row(row, scopes=verified.scopes)
    # `kind == "bare"` — a bare principal holding a token shouldn't happen
    # (sentinel CHECK + subtype creation is the only path that produces a
    # token-bearing principal in practice). Fail closed.
    raise HTTPException(status_code=401, detail="principal has no auth subtype (bare)")


# ---------------------------------------------------------------------------
# OIDC path
# ---------------------------------------------------------------------------


async def resolve_oidc(pool: asyncpg.Pool, verifier: JwtVerifier, bearer: str) -> Principal:
    try:
        identity = verifier.verify(bearer)
    except InvalidJwt:
        raise HTTPException(status_code=401, detail="invalid jwt")

    # Look up existing identity link.
    existing = await pool.fetchrow(
        "SELECT ui.principal_idx, p.disabled, p.retired"
        " FROM qiita.user_identity ui"
        " JOIN qiita.principal p ON p.idx = ui.principal_idx"
        " WHERE ui.issuer = $1 AND ui.subject = $2",
        identity.issuer,
        identity.subject,
    )
    if existing is not None:
        if existing["disabled"] or existing["retired"]:
            raise HTTPException(status_code=401, detail=MSG_PRINCIPAL_DISABLED_OR_RETIRED)
        await _handle_email_drift(pool, existing["principal_idx"], identity.email)
        return await _build_human_user(pool, existing["principal_idx"])

    return await _create_human_from_oidc(pool, identity)


async def _create_human_from_oidc(pool: asyncpg.Pool, identity) -> Principal:
    """First-login path: create principal + user + user_identity atomically.

    Two known race outcomes:
      - Email collision with another user (different (iss, sub), same email):
        409, audit event with sha256 of attempted email.
      - Concurrent first-login for same (iss, sub): one INSERT wins on the
        user_identity PK, the loser catches the unique violation, re-reads,
        returns the winner's principal_idx.
    """
    async with pool.acquire() as conn:
        try:
            async with conn.transaction():
                principal_idx = await insert_principal(
                    conn,
                    display_name=identity.email,
                    created_by_idx=SYSTEM_PRINCIPAL_IDX,
                )
                await conn.execute(
                    "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                    principal_idx,
                    identity.email,
                )
                await conn.execute(
                    "INSERT INTO qiita.user_identity"
                    "  (principal_idx, issuer, subject)"
                    " VALUES ($1, $2, $3)",
                    principal_idx,
                    identity.issuer,
                    identity.subject,
                )
                await record_event(
                    conn,
                    event_type=AuthEventType.OIDC_CREATE_PRINCIPAL,
                    principal_idx=principal_idx,
                    detail={"issuer": identity.issuer},
                )
        except asyncpg.UniqueViolationError:
            # Two scenarios produce a UniqueViolationError on this transaction:
            #   a) Concurrent first-login race for the same (iss, sub) — the
            #      first transaction to commit owns the (iss, sub); the loser
            #      may surface either user_identity_pkey OR user_email_key
            #      depending on which constraint trips first under timing.
            #   b) A true email collision: a different (iss, sub) tries to
            #      land an already-claimed email.
            # Distinguishing on constraint name is fragile under (a) because
            # the same race can trip either constraint. Disambiguate by
            # re-reading user_identity for our (iss, sub) instead: if it
            # exists, the winner created our identity and we return them;
            # if not, this is a real email collision.
            row = await pool.fetchrow(
                "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
                identity.issuer,
                identity.subject,
            )
            if row is not None:
                return await _build_human_user(pool, row["principal_idx"])
            await record_event(
                pool,
                event_type=AuthEventType.OIDC_CREATE_PRINCIPAL_EMAIL_CONFLICT,
                detail={
                    "issuer": identity.issuer,
                    "attempted_email_sha256": sha256_hex(identity.email),
                },
            )
            raise HTTPException(
                status_code=409,
                detail="email already linked to a different identity",
            )

    return await _build_human_user(pool, principal_idx)


async def _handle_email_drift(pool: asyncpg.Pool, principal_idx: int, jwt_email: str) -> None:
    """On repeat OIDC login, reconcile a possibly-changed email.

    "Email drift" = the email claim on the incoming JWT differs from the
    email stored on qiita.user when the principal first logged in. Users
    can change their email at the IdP at any time, and we want our local
    copy to track theirs — unless the new value collides with another
    user, in which case we don't overwrite and we record the attempt.

    On mismatch + no collision: UPDATE succeeds; emit email_drift audit
    event with outcome=updated.
    On mismatch + collision with another user: no-op; emit email_drift
    audit event with outcome=collision (sha256 of attempted email,
    cleartext NOT logged).
    """
    current = await pool.fetchval(
        "SELECT email FROM qiita.user WHERE principal_idx = $1", principal_idx
    )
    if current is None or str(current).lower() == jwt_email.lower():
        return  # no drift (CITEXT compares case-insensitively at the DB; we mirror)
    try:
        result = await pool.execute(
            "UPDATE qiita.user SET email = $1 WHERE principal_idx = $2",
            jwt_email,
            principal_idx,
        )
        if rows_affected(result) == 0:
            return  # the account was deleted since the read above; nothing changed
        await record_event(
            pool,
            event_type=AuthEventType.EMAIL_DRIFT,
            principal_idx=principal_idx,
            detail={"outcome": "updated", "from": current, "to": jwt_email},
        )
    except asyncpg.UniqueViolationError:
        # Another user has that email. Don't overwrite; log the attempt
        # under a hash so audit-log readers can't trivially harvest the
        # cleartext attempted email by reading their own audit.
        await record_event(
            pool,
            event_type=AuthEventType.EMAIL_DRIFT,
            principal_idx=principal_idx,
            detail={
                "outcome": "collision",
                "attempted_email_sha256": sha256_hex(jwt_email),
            },
        )


class PrincipalUnusableError(RuntimeError):
    """A principal cannot act: no human-user record, or it is disabled/retired.

    A plain `RuntimeError` rather than an `HTTPException` so non-request callers
    (background tasks, startup reconcile) can use the same loader; the request
    path maps it to a 401 carrying only `detail`, never the principal idx.
    """

    def __init__(self, principal_idx: int, detail: str) -> None:
        super().__init__(f"principal {principal_idx}: {detail}")
        self.detail = detail


async def load_human_user(pool: asyncpg.Pool, principal_idx: int) -> HumanUser:
    """Load a `HumanUser` by principal_idx, with the role's full implied scope
    ceiling. Refuses a disabled/retired principal, not just a missing one.

    Raises `PrincipalUnusableError` in both cases. Used by the OIDC session path
    and by background work that has no request-bound `Principal` to reuse.
    """
    row = await pool.fetchrow(
        "SELECT p.idx, p.system_role, p.disabled, p.retired,"
        "  u.email, u.profile_complete"
        " FROM qiita.principal p"
        " JOIN qiita.user u ON u.principal_idx = p.idx"
        " WHERE p.idx = $1",
        principal_idx,
    )
    if row is None:
        raise PrincipalUnusableError(principal_idx, "user record not found for principal")
    if row["disabled"] or row["retired"]:
        raise PrincipalUnusableError(principal_idx, MSG_PRINCIPAL_DISABLED_OR_RETIRED)
    return _human_user_from_row(row, scopes=role_ceiling(row["system_role"]))


async def hold_active_principal(conn: asyncpg.Connection, principal_idx: int) -> None:
    """Keep the principal from being deleted until the caller's transaction ends;
    401 when it is already disabled, retired or deleted.

    For a request that authenticated earlier and now writes a row naming its own
    principal (a token, a ticket). The foreign key alone does not refuse one: a
    delete keeps the principal row (`auth.principal_delete`), so an insert that
    waited for it succeeds afterwards. FOR KEY SHARE waits for a delete in progress
    and then reads what it wrote; it does not conflict with a disable or a retire.
    """
    require_transaction(conn)
    row = await conn.fetchrow(
        "SELECT disabled, retired FROM qiita.principal WHERE idx = $1 FOR KEY SHARE",
        principal_idx,
    )
    if row is None or row["disabled"] or row["retired"]:
        raise HTTPException(status_code=401, detail=MSG_PRINCIPAL_DISABLED_OR_RETIRED)


async def hold_acting_admin(conn: asyncpg.Connection, actor: HumanUser) -> None:
    """Keep `actor` a system_admin until the caller's transaction ends; 401 when they
    are already disabled, retired or deleted, 403 when they no longer hold the role.

    For a change that can take an admin's standing away. Without it two admins could
    each remove the other, both on standing read before either change, and leave
    none. FOR SHARE conflicts with a disable, retire, role change and delete of the
    actor, so of two crossing changes one waits and is refused, or Postgres aborts
    it as a deadlock.
    """
    require_transaction(conn)
    row = await conn.fetchrow(
        "SELECT system_role, disabled, retired FROM qiita.principal WHERE idx = $1 FOR SHARE",
        actor.principal_idx,
    )
    if row is None or row["disabled"] or row["retired"]:
        raise HTTPException(status_code=401, detail=MSG_PRINCIPAL_DISABLED_OR_RETIRED)
    if row["system_role"] != SystemRole.SYSTEM_ADMIN:
        raise HTTPException(status_code=403, detail="you are no longer a system_admin")


async def _build_human_user(pool: asyncpg.Pool, principal_idx: int) -> HumanUser:
    """`load_human_user` for an OIDC-resolved session: the same load, with its
    refusal surfaced as a 401."""
    try:
        return await load_human_user(pool, principal_idx)
    except PrincipalUnusableError as exc:
        raise HTTPException(status_code=401, detail=exc.detail) from exc

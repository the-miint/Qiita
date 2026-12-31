"""Auth endpoints — /auth/whoami, /auth/pat, /auth/token, /auth/login,
/auth/handoff, /auth/cli-exchange.

Routes use the `get_current_principal` resolver where they consume a
bearer; the AuthRocket-driven login flow uses cookie-anchored freshness
instead and bypasses the resolver:

  GET  /auth/login        — Set signed cookie, 302 to AuthRocket with
                            prompt=login and a return address carrying
                            ?n=<the cookie's random value>. Optional
                            cli=1&port=N branches the handoff into the CLI
                            loopback flow; otherwise `next=<path>` names the
                            page a browser sign-in returns to.
  GET  /auth/handoff      — Receive ?n=…&token=<JWT> from AuthRocket.
                            Verify the cookie, its freshness and its `n`,
                            then the JWT; run resolver upsert, then mint a
                            PAT for the CLI or a browser session.
  POST /auth/cli-exchange — CLI redeems a one-time code captured from
                            the loopback redirect; we return the PAT
                            plaintext exactly once.

POST /auth/pat continues to mint PATs from a bearer JWT for backward
compatibility with the operator out-of-band path; the /auth/login flow
above is the supported route forward.
"""

import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from qiita_common.api_paths import (
    LOOPBACK_HOST,
    PATH_AUTH_CLI_EXCHANGE,
    PATH_AUTH_HANDOFF,
    PATH_AUTH_LOGIN,
    PATH_AUTH_PAT,
    PATH_AUTH_PREFIX,
    PATH_AUTH_TOKEN,
    PATH_AUTH_TOKEN_BY_IDX,
    PATH_AUTH_TOKEN_REVOKE_ALL,
    PATH_AUTH_TOKEN_REVOKE_CURRENT,
    PATH_AUTH_WHOAMI,
    URL_AUTH_HANDOFF,
    URL_AUTH_LOGIN,
)
from qiita_common.auth_constants import (
    BEARER_PREFIX,
    MSG_PRINCIPAL_DISABLED_OR_RETIRED,
    AuthEventType,
    Scope,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.models import (
    ApiTokenMintRequest,
    ApiTokenMintResponse,
    ApiTokenSummary,
    CliLoginExchangeRequest,
    RevokeAllTokensResponse,
    TermsAcceptanceState,
    WhoAmIAnonymousResponse,
    WhoAmIHumanResponse,
    WhoAmIResponse,
    WhoAmIServiceResponse,
)
from qiita_common.page_paths import PAGE_HOME

from ..auth import TOKEN_PREFIX
from ..auth.audit import record_event
from ..auth.browser_session import session_cookie, verify_session_token
from ..auth.guards import require_scope
from ..auth.handoff import (
    LOGIN_COOKIE_MAX_AGE_SECONDS,
    LOGIN_COOKIE_NAME,
    LOGIN_NONCE_KEY,
    LOGIN_REPLACES_KEY,
    LOGIN_RETURN_TO_KEY,
    CookieInvalid,
    LoginRefusal,
    build_authrocket_login_url,
    generate_login_nonce,
    generate_ot_code,
    hash_ot_code,
    login_nonce_matches,
    sign_login_cookie,
    verify_login_cookie,
)
from ..auth.oidc import InvalidJwt
from ..auth.principal import (
    REQUEST_TOKEN_IDX_STATE,
    Anonymous,
    HumanUser,
    Principal,
    ServiceAccount,
    get_current_principal,
    get_oidc_verifier,
    hold_active_principal,
    resolve_oidc,
)
from ..auth.scopes import (
    role_ceiling,
    validate_scopes_against_ceiling,
)
from ..auth.terms_gate import terms_acceptance_state
from ..auth.token import (
    mint_api_token,
    mint_browser_token,
    revoke_principal_tokens,
    revoke_replaced_browser_token,
    revoke_token,
)
from ..config import Settings
from ..deps import TxConnFactory, get_db_pool, get_settings, get_tx_conn_factory
from ..error_responses import error_responses, unprocessable_or
from ..pages.locations import terms_prompt_location
from ..pages.return_path import safe_return_path
from ..pages.session import set_session_cookie
from ..pages.sign_in import SignInProblem, render_sign_in_continue, render_sign_in_problem
from ..route_class import DeclaredMethodsRoute
from ..terms import load_app_terms

log = logging.getLogger(__name__)

router = APIRouter(prefix=PATH_AUTH_PREFIX, tags=["auth"], route_class=DeclaredMethodsRoute)


# ---------------------------------------------------------------------------
# GET /auth/whoami
# ---------------------------------------------------------------------------


@router.get(PATH_AUTH_WHOAMI, response_model=WhoAmIResponse)
async def whoami(
    request: Request,
    p: Principal = Depends(get_current_principal),
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> WhoAmIResponse:
    """Return a serializable view of the authenticated principal.

    Public route: anonymous callers get `{"kind": "anonymous"}`. Allows clients
    to probe their own auth state without tripping a 401. A human who has not
    accepted the current terms of use is answered as themselves, with
    `terms_acceptance` saying so (the terms gate exempts this route).
    """
    if isinstance(p, HumanUser):
        terms_acceptance = await terms_acceptance_state(
            pool, load_app_terms(request.app), p.principal_idx
        )
        return WhoAmIHumanResponse(
            kind="human",
            principal_idx=p.principal_idx,
            email=p.email,
            system_role=p.system_role,
            scopes=sorted(p.scopes),
            profile_complete=p.profile_complete,
            terms_acceptance=terms_acceptance,
        )
    if isinstance(p, ServiceAccount):
        return WhoAmIServiceResponse(
            kind="service",
            principal_idx=p.principal_idx,
            name=p.name,
            scopes=sorted(p.scopes),
        )
    if isinstance(p, Anonymous):
        return WhoAmIAnonymousResponse(kind="anonymous")
    # Defensive: shouldn't happen.
    raise HTTPException(status_code=500, detail="unknown principal kind")


# ---------------------------------------------------------------------------
# POST /auth/pat
# ---------------------------------------------------------------------------


@router.post(
    PATH_AUTH_PAT,
    status_code=201,
    response_model=ApiTokenMintResponse,
    responses=error_responses(401, 503)
    | {
        422: unprocessable_or(
            "the profile is incomplete (reason, missing_fields) or a requested scope is"
            " unknown or above your role (rejected_scopes)"
        )
    },
)
async def mint_pat(
    body: ApiTokenMintRequest,
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> ApiTokenMintResponse | JSONResponse:
    """Mint a personal access token. Requires a *fresh* OIDC JWT — the
    auth_time claim must be within AUTHROCKET_PAT_MAX_AUTH_AGE_SECONDS,
    forcing a real interactive login before minting even when a long-lived
    JWT has been hoarded. PAT-mint via PAT (qk_) is rejected outright.

    On profile-incomplete, returns 422 with a flat body listing the
    missing fields — the CLI surfaces this to the user as an actionable
    error instead of silently failing.

    JWT verification and the freshness/leeway checks run without
    holding a pool connection. The user lookup acquires a pooled
    connection briefly; a transaction opens only around the mint +
    audit pair so 4xx paths return without an empty commit.
    """
    settings = get_settings(request)
    verifier = get_oidc_verifier(request)

    auth = request.headers.get("Authorization", "")
    if not auth.startswith(BEARER_PREFIX):
        raise HTTPException(status_code=401, detail="OIDC JWT required")
    bearer = auth[len(BEARER_PREFIX) :].strip()
    if bearer.startswith(TOKEN_PREFIX):
        raise HTTPException(
            status_code=401,
            detail="PAT mint requires an OIDC JWT, not an existing API token",
        )

    try:
        identity = verifier.verify(bearer)
    except InvalidJwt as exc:
        raise HTTPException(status_code=401, detail=f"invalid jwt: {exc}") from exc

    # Freshness check: auth_time must be present AND recent.
    if identity.auth_time is None:
        raise HTTPException(
            status_code=401,
            detail="PAT mint requires JWT with an auth_time claim",
        )
    age = int(time.time()) - identity.auth_time
    if age > settings.authrocket_pat_max_auth_age_seconds:
        raise HTTPException(
            status_code=401,
            detail=(
                f"auth_time is {age}s old; PAT mint requires a fresh login"
                f" (max {settings.authrocket_pat_max_auth_age_seconds}s)"
            ),
        )
    # An IdP with clock skew can issue auth_time slightly in the future.
    # Without a symmetric guard, a future auth_time produces a negative age
    # that trivially passes the > threshold check and bypasses freshness.
    # Allow up to one leeway window of forward skew, reject anything beyond.
    if age < -settings.authrocket_jwt_leeway_seconds:
        raise HTTPException(
            status_code=401,
            detail=(
                f"auth_time is {-age}s in the future; refusing PAT mint"
                f" (max forward skew {settings.authrocket_jwt_leeway_seconds}s)"
            ),
        )

    # Resolve the user from the verified identity on a pooled (non-tx)
    # connection — the lookup is read-only and the 4xx paths below must
    # not hold a transactional slot for an empty commit. The missing-fields
    # list is computed in SQL via qiita.user_profile_missing_fields so the
    # field set tracks the `profile_complete` generated column's definition
    # (both live in the auth migration; see
    # 20260429000001_user_profile_missing_fields.sql).
    user_row = await pool.fetchrow(
        "SELECT u.principal_idx, p.system_role, p.disabled, p.retired,"
        " u.profile_complete,"
        " qiita.user_profile_missing_fields(u.affiliation, u.address, u.phone)"
        "   AS missing_fields"
        " FROM qiita.user_identity ui"
        " JOIN qiita.user u ON u.principal_idx = ui.principal_idx"
        " JOIN qiita.principal p ON p.idx = u.principal_idx"
        " WHERE ui.issuer = $1 AND ui.subject = $2",
        identity.issuer,
        identity.subject,
    )
    if user_row is None:
        raise HTTPException(
            status_code=401,
            detail="no user matches this OIDC identity",
        )
    if user_row["disabled"] or user_row["retired"]:
        raise HTTPException(status_code=401, detail=MSG_PRINCIPAL_DISABLED_OR_RETIRED)

    if not user_row["profile_complete"]:
        # Flat 422 body so the CLI can pluck reason / missing_fields without
        # nested-detail unwrapping.
        return JSONResponse(
            status_code=422,
            content={
                "detail": "profile incomplete",
                "reason": "profile_incomplete",
                "missing_fields": user_row["missing_fields"],
            },
        )

    # Scope validation against the role ceiling. The rejection response
    # deliberately does NOT echo the caller's full ceiling — the caller
    # already knows it via /auth/whoami; echoing it per-request would leak
    # ceiling structure to a probing attacker.
    role = user_row["system_role"]
    ceiling = role_ceiling(role)
    if body.scopes is None:
        scopes = sorted(ceiling)
    else:
        rejection = validate_scopes_against_ceiling(
            body.scopes,
            ceiling,
            ceiling_violation_detail="scopes not granted by your role",
        )
        if rejection is not None:
            return rejection
        scopes = list(body.scopes)

    # TTL — Pydantic already enforces gt=0 and le=365.
    ttl_days = body.ttl_days if body.ttl_days is not None else settings.token_default_ttl_days
    expires_at = datetime.now(UTC) + timedelta(days=ttl_days)

    # Mint + audit share a tx so an audit failure rolls back the token row.
    # Inline rather than the TxConnFactory dep — the body-wide-tx shape that
    # dep wraps is a poor fit when most of this handler is non-transactional.
    async with pool.acquire() as conn:
        async with conn.transaction():
            await hold_active_principal(conn, user_row["principal_idx"])
            plaintext, token_idx = await mint_api_token(
                conn,
                principal_idx=user_row["principal_idx"],
                label=body.label,
                scopes=scopes,
                origin=TokenOrigin.CLI,
                expires_at=expires_at,
            )

            await record_event(
                conn,
                event_type=AuthEventType.TOKEN_MINT,
                principal_idx=user_row["principal_idx"],
                actor_principal_idx=user_row["principal_idx"],  # self-mint
                detail={
                    "token_idx": token_idx,
                    "scopes": scopes,
                    "kind": "pat",
                    "origin": TokenOrigin.CLI,
                },
            )

    return ApiTokenMintResponse(
        token=plaintext,
        token_idx=token_idx,
        label=body.label,
        scopes=scopes,
        expires_at=expires_at,
        created_at=datetime.now(UTC),
    )


# ---------------------------------------------------------------------------
# GET /auth/token — list own tokens (metadata only)
# ---------------------------------------------------------------------------


@router.get(PATH_AUTH_TOKEN)
async def list_own_tokens(
    p: Principal = Depends(require_scope(Scope.SELF_TOKEN)),
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> list[ApiTokenSummary]:
    """List the caller's own tokens. Metadata only — no plaintext, no hash.
    Anonymous: 401. Both HumanUser and ServiceAccount can list their own."""
    rows = await pool.fetch(
        "SELECT token_idx, label, scopes, origin, expires_at, revoked_at,"
        "  last_used_at, created_at"
        " FROM qiita.api_token WHERE principal_idx = $1"
        " ORDER BY token_idx",
        p.principal_idx,
    )
    return [ApiTokenSummary.model_validate(dict(r)) for r in rows]


# ---------------------------------------------------------------------------
# DELETE /auth/token/{token_idx} — revoke own token
# ---------------------------------------------------------------------------


@router.delete(PATH_AUTH_TOKEN_BY_IDX, status_code=204, responses=error_responses(404))
async def revoke_own_token(
    token_idx: int,
    p: Principal = Depends(require_scope(Scope.SELF_TOKEN)),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
) -> None:
    """Revoke a token belonging to the caller. 401 if Anonymous, 403 if the
    caller's bearer lacks `self:tokens`, 404 for **either** "no such token"
    or "exists but owned by someone else" — same response so probing
    token_idx values does not enumerate the table.
    """
    async with tx() as conn:
        revoked = await revoke_token(
            conn,
            token_idx=token_idx,
            principal_idx=p.principal_idx,
            reason=TokenRevokeReason.SELF_REVOKE,
        )
        if not revoked:
            # Either the token doesn't exist, is owned by another principal, or
            # is owned by us but already revoked. To avoid leaking existence to
            # an attacker walking token_idx values, conflate the first two as
            # 404. The "already revoked" case is idempotent success, so we let
            # it return 204 silently.
            owner_idx = await conn.fetchval(
                "SELECT principal_idx FROM qiita.api_token WHERE token_idx = $1",
                token_idx,
            )
            if owner_idx is None or owner_idx != p.principal_idx:
                raise HTTPException(status_code=404, detail="token not found")
            # Owned by us but already revoked — idempotent success, no audit.


# ---------------------------------------------------------------------------
# POST /auth/token/revoke-all?origin= — revoke own tokens of one origin
# ---------------------------------------------------------------------------


@router.post(PATH_AUTH_TOKEN_REVOKE_ALL)
async def revoke_own_tokens_of_origin(
    origin: Annotated[
        TokenOrigin,
        Query(description="The origin of the tokens to revoke. Required."),
    ],
    p: Principal = Depends(require_scope(Scope.SELF_TOKEN)),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
) -> RevokeAllTokensResponse:
    """Revoke every active token of the caller's whose `origin` is `origin`,
    with one `token_revoke` event each. `origin` is required: a request without
    it is refused with 422 rather than revoking every token. Revoking the origin
    of the token that sends the request revokes that token too.
    """
    async with tx() as conn:
        return await revoke_principal_tokens(
            conn,
            principal_idx=p.principal_idx,
            origin=origin,
            actor_principal_idx=p.principal_idx,
            reason=TokenRevokeReason.SELF_BULK,
        )


# ---------------------------------------------------------------------------
# POST /auth/token/revoke-current — revoke the token the request is sent with
# ---------------------------------------------------------------------------


@router.post(PATH_AUTH_TOKEN_REVOKE_CURRENT, status_code=204, responses=error_responses(400))
async def revoke_current_token(
    request: Request,
    p: Principal = Depends(require_scope(Scope.SELF_TOKEN)),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
) -> None:
    """Revoke the opaque token that authenticates this request, with a
    `token_revoke` event (`reason: self_revoke_current`); a browser's sign-out. The
    caller needs no `token_idx`. 400 when the request is authenticated by a JWT
    rather than a token, since there is no token row to revoke. Requires
    `self:token`."""
    token_idx = getattr(request.state, REQUEST_TOKEN_IDX_STATE, None)
    if token_idx is None:
        raise HTTPException(
            status_code=400,
            detail="the request is not authenticated by an API token; there is none to revoke",
        )
    async with tx() as conn:
        await revoke_token(
            conn,
            token_idx=token_idx,
            principal_idx=p.principal_idx,
            reason=TokenRevokeReason.SELF_REVOKE_CURRENT,
        )


# ---------------------------------------------------------------------------
# GET /auth/login — start the AuthRocket LoginRocket Web round-trip
# ---------------------------------------------------------------------------


# Single source of truth for the login cookie's transport attributes —
# `begin_login` sets it with these, `_scrub_login_cookie` clears it with the
# same set, so a change lands in one place. SameSite=Strict would block the
# AuthRocket → /auth/handoff cross-origin redirect from carrying it. A browser
# accepts the cookie's `__Host-` name (`auth.handoff.LOGIN_COOKIE_NAME`) only
# with `secure`, `path="/"` and no `domain` (RFC 6265bis, "Cookie Name
# Prefixes"); a cookie set without them is dropped.
_LOGIN_COOKIE_TRANSPORT = {
    "httponly": True,
    "secure": True,
    "samesite": "lax",
    "path": "/",
}


@router.get(PATH_AUTH_LOGIN, responses=error_responses(400, 503))
async def begin_login(
    request: Request,
    cli: int = 0,
    port: int | None = None,
    next_path: Annotated[str | None, Query(alias=LOGIN_RETURN_TO_KEY)] = None,
) -> RedirectResponse:
    """Start the LoginRocket Web flow.

    Sets a signed cookie carrying the timestamp, a fresh random value `n`
    (and the CLI loopback port if `cli=1`; on a browser sign-in, `next`, the page
    to return to, when it is a path on this host that a page answers, otherwise
    dropped), then 302s the browser to
    AuthRocket's hosted login UI with `prompt=login` appended so AuthRocket
    forces interactive re-auth. The return address handed to AuthRocket is
    `/auth/handoff?n=<the same value>`; AuthRocket appends `&token=<JWT>` to
    it, and the handoff refuses a cookie whose value differs from the
    address's.

    The cookie is the freshness anchor for /auth/handoff — qiita doesn't
    rely on the JWT's `iat`/`auth_time` because LoginRocket Web re-emits
    the same JWT across cached sessions. Its transport attributes and their
    reasons are at `_LOGIN_COOKIE_TRANSPORT`.
    """
    settings = get_settings(request)
    if not settings.authrocket_loginrocket_url:
        raise HTTPException(
            status_code=503,
            detail="AUTHROCKET_LOGINROCKET_URL not configured",
        )
    if not settings.qiita_endpoint_url:
        raise HTTPException(
            status_code=503,
            detail="QIITA_ENDPOINT_URL not configured",
        )

    if cli == 1 and (port is None or not (1 <= port <= 65535)):
        raise HTTPException(
            status_code=400,
            detail="cli=1 requires port=<1-65535>",
        )

    nonce = generate_login_nonce()
    cookie_payload: dict = {
        "timestamp_ms": int(time.time() * 1000),
        LOGIN_NONCE_KEY: nonce,
        "cli": cli == 1,
    }
    if cli == 1:
        cookie_payload["port"] = port
    else:
        return_path = safe_return_path(next_path)
        if return_path is not None:
            cookie_payload[LOGIN_RETURN_TO_KEY] = return_path
        replaced = await _live_session_token_idx(request)
        if replaced is not None:
            cookie_payload[LOGIN_REPLACES_KEY] = replaced

    cookie_value = sign_login_cookie(cookie_payload, settings.login_cookie_secret_key)

    # `nonce` is url-safe base64, so it needs no escaping in the query.
    redirect_uri = (
        f"{settings.qiita_endpoint_url.rstrip('/')}{URL_AUTH_HANDOFF}?{LOGIN_NONCE_KEY}={nonce}"
    )
    authrocket_url = build_authrocket_login_url(
        loginrocket_base_url=settings.authrocket_loginrocket_url,
        redirect_uri=redirect_uri,
    )

    response = RedirectResponse(authrocket_url, status_code=302)
    response.set_cookie(
        key=LOGIN_COOKIE_NAME,
        value=cookie_value,
        max_age=LOGIN_COOKIE_MAX_AGE_SECONDS,
        **_LOGIN_COOKIE_TRANSPORT,
    )
    return response


async def _live_session_token_idx(request: Request) -> int | None:
    """The `token_idx` of the live browser session the request's session cookie
    names, or None (no cookie, or a token that is no live session). Records no use.

    The request carries the cookie when the sign-in starts from a page of this site.
    It does not when a link on another site (an email, a chat) starts the sign-in,
    since the cookie is `SameSite=Strict` (`pages.session.SESSION_COOKIE_TRANSPORT`):
    the session that the new cookie replaces is then not revoked, and ends at its
    idle limit (`auth.token.BROWSER_SESSION_IDLE_LIMIT`) or its expiry."""
    plaintext = session_cookie(request)
    if plaintext is None:
        return None
    verified = await verify_session_token(get_db_pool(request), plaintext, record_use=False)
    return None if verified is None else verified.token_idx


# ---------------------------------------------------------------------------
# GET /auth/handoff — receive token from AuthRocket and mint a PAT
# ---------------------------------------------------------------------------


# PAT labels surfaced via `api_token.label` and listed by `GET /auth/token`
# — pin the spelling so a typo in a future
# refactor doesn't silently change what users see in their token table.
# Audit `via` discriminators are kept side-by-side so the two stay in
# lockstep (they describe the same two minting flows, from two angles).
# The invitation flow mints nothing (it redirects to the anchored login), so
# it has no label/via of its own.
_LABEL_CLI = "qiita-admin login"
_LABEL_BROWSER = "browser login"
_VIA_CLI = "cli_login"
_VIA_BROWSER = "browser_login"


@router.get(PATH_AUTH_HANDOFF, responses=error_responses(400, 401, 409, 503))
async def handoff(
    request: Request,
    token: str | None = None,
    nonce: Annotated[str | None, Query(alias=LOGIN_NONCE_KEY)] = None,
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> Response:
    """Receive `?n=<value>&token=<JWT>` from AuthRocket and sign the user in: a PAT
    for the CLI, or a browser session.

    With a login cookie present, checks it before the JWT is read: its
    signature, its age against `auth_handoff_freshness_seconds`, and that the
    return address's `n` is the cookie's (constant-time). The log line names the
    check that refused (`LoginRefusal`). A refusal on the CLI branch is the static
    401; on the browser branch it is a page (`pages.sign_in`): "the sign-in took
    too long" for a genuine but stale cookie, with "Sign in again" back to the page
    it carried, and "the sign-in could not be completed" for a missing or
    mismatched `n`. A forged, malformed or future-dated cookie has no payload this
    server trusts, so no branch: it always gets the "could not be completed" page.

    Verifies the JWT through the configured AuthRocketVerifier, runs the
    standard OIDC resolver upsert (first-login, email drift, race
    handling), then mints a token scoped to the user's role ceiling.

    The post-resolver writes — token mint, TOKEN_MINT audit, and (CLI flow)
    the cli_login_code row — share one transaction so a failure in any
    later write rolls back the earlier ones. The resolver upsert runs on
    the bare pool *before* that transaction opens: it owns its own
    first-login transaction and a deliberately pool-scoped email-collision
    audit that must survive even when this route's transaction rolls back.

    Three flows, discriminated by the presence and contents of the login
    cookie set by `/auth/login`:

    - **CLI flow** (cookie present, `cli=true`): mint a token of origin `cli`,
      store it under a one-time code in `qiita.cli_login_code`, redirect
      browser to `http://127.0.0.1:<port>/?ot_code=<plaintext>` with the
      cookie scrubbed. The CLI's loopback HTTP server captures the code and
      POSTs it back to /auth/cli-exchange.
    - **Browser flow** (cookie present, no `cli`): mint a browser session token
      (`auth.token.mint_browser_token`), set it in the session cookie, scrub the
      login cookie, and answer a page that moves on to the page the cookie
      carried (checked again as a path on this host; `/` when none) or, when the
      user has not accepted the current terms (or they are unavailable), to the
      terms prompt with that page as its `next` (`pages.sign_in.render_sign_in_continue`
      says why a page and not a redirect).
    - **Invitation flow** (cookie absent): AuthRocket's invitation-acceptance
      redirect sends the user here directly without ever traversing
      `/auth/login`, so there is no cookie and thus no freshness anchor.
      Rather than mint a token from that un-anchored (and therefore
      replayable) JWT, this flow provisions the user via the OIDC resolver
      and then **redirects to `/auth/login`** so a token is minted only
      through the cookie-anchored path. No CLI dispatch possible —
      invitations are browser-only.

    **Only the two cookie-anchored flows mint here.** CLI and browser
    bound the AuthRocket round-trip with the signed cookie's
    `auth_handoff_freshness_seconds` timestamp; the invitation flow mints
    nothing (it bounces to `/auth/login`), so a replayed invitation URL
    yields only a redirect. The realm emits no `auth_time`, so the JWT
    itself carries no freshness — the cookie is the sole anchor. `POST
    /auth/pat` elsewhere in this file still enforces `auth_time` freshness,
    but that path is legacy on this realm (no `auth_time` is emitted).
    """
    settings = get_settings(request)
    verifier = get_oidc_verifier(request)

    cookie = request.cookies.get(LOGIN_COOKIE_NAME)
    cookie_payload: dict | None = None
    if cookie:
        # A *present-but-invalid* cookie is refused rather than treated as
        # absent: an attacker cannot forge "no cookie" but can plant a
        # malformed one. The log line names the check that refused, for the
        # operator (`docs/runbooks/authrocket-realm-setup.md` says what a
        # `missing_n` on every sign-in means).
        try:
            cookie_payload = verify_login_cookie(
                cookie,
                settings.login_cookie_secret_key,
                max_age_seconds=settings.auth_handoff_freshness_seconds,
            )
        except CookieInvalid as exc:
            return await _refuse_login(
                request, exc.refusal, str(exc), payload=exc.stale_payload, cause=exc
            )
        if nonce is None:
            return await _refuse_login(
                request,
                LoginRefusal.MISSING_N,
                "return address carries no n",
                payload=cookie_payload,
            )
        if not login_nonce_matches(cookie_payload[LOGIN_NONCE_KEY], nonce):
            return await _refuse_login(
                request,
                LoginRefusal.MISMATCHED_N,
                "return address n differs from the cookie's",
                payload=cookie_payload,
            )

    if not token:
        raise HTTPException(status_code=400, detail="missing token query parameter")

    principal = await resolve_oidc(pool, verifier, token)

    if not isinstance(principal, HumanUser):
        # resolve_oidc only returns HumanUser today; defensive guard for
        # any future widening (e.g., service-OIDC) that would need its own
        # PAT-mint policy rather than reusing the human ceiling.
        raise HTTPException(status_code=500, detail="OIDC resolver returned non-human principal")

    if cookie_payload is None:
        # An invitation redirect reaches /auth/handoff with no login cookie, so
        # it has NO freshness anchor — and the realm emits no auth_time, leaving
        # only the JWT's short exp. Rather than mint a full-ceiling token
        # from that un-anchored (replayable) JWT, send the now-provisioned user
        # (resolve_oidc upserted them above) through the normal cookie-anchored
        # login. A replayed invitation URL then yields only this redirect, which
        # is useless without the user's actual AuthRocket credentials.
        return RedirectResponse(URL_AUTH_LOGIN, status_code=302)

    # The scope set comes from role_ceiling — same as POST /auth/pat with
    # scopes=None — so the token mirrors what an interactive PAT mint would
    # produce, on both branches.
    scopes = sorted(role_ceiling(principal.system_role))
    if cookie_payload.get("cli"):
        return await _handoff_cli(pool, settings, principal, scopes, cookie_payload["port"])
    return await _handoff_browser(request, pool, principal, scopes, cookie_payload)


async def _handoff_cli(
    pool: asyncpg.Pool, settings: Settings, principal: HumanUser, scopes: list[str], port: int
) -> Response:
    """The CLI branch: a PAT stored under a one-time code, and a redirect to the
    CLI's loopback server, which redeems the code at /auth/cli-exchange."""
    expires_at = datetime.now(UTC) + timedelta(days=settings.token_default_ttl_days)
    ot_plaintext, ot_hash = generate_ot_code()
    ot_expires = datetime.now(UTC) + timedelta(seconds=settings.cli_login_code_ttl_seconds)

    # Mint + audit + cli_login_code INSERT share one transaction so a failure in
    # any later write rolls back the earlier ones — never a token without its
    # audit row, never token + audit without a redeemable cli_login_code row.
    # resolve_oidc ran on the bare pool, outside this transaction, on purpose
    # (see the handoff's docstring).
    #
    # Inline pool.acquire() rather than the TxConnFactory dep: the cookie /
    # JWT / resolver work ahead of this block is non-transactional, so the
    # body-wide-tx shape that dep wraps is a poor fit — same call shape as
    # POST /auth/pat.
    async with pool.acquire() as conn:
        async with conn.transaction():
            await hold_active_principal(conn, principal.principal_idx)
            plaintext_pat, token_idx = await mint_api_token(
                conn,
                principal_idx=principal.principal_idx,
                label=_LABEL_CLI,
                scopes=scopes,
                origin=TokenOrigin.CLI,
                expires_at=expires_at,
            )
            await record_event(
                conn,
                event_type=AuthEventType.TOKEN_MINT,
                principal_idx=principal.principal_idx,
                actor_principal_idx=principal.principal_idx,
                detail={
                    "token_idx": token_idx,
                    "kind": "pat",
                    "origin": TokenOrigin.CLI,
                    "via": _VIA_CLI,
                },
            )
            # Persist the PAT plaintext under the single-use ot_code so the CLI
            # loopback can redeem it.
            await conn.execute(
                "INSERT INTO qiita.cli_login_code"
                "  (ot_code, principal_idx, token_idx, plaintext_pat, expires_at)"
                " VALUES ($1, $2, $3, $4, $5)",
                ot_hash,
                principal.principal_idx,
                token_idx,
                plaintext_pat,
                ot_expires,
            )

    # The login cookie is single-use: both branches clear it, so a replay of the
    # redirect URL (by a network observer, say) finds no cookie and cannot repeat
    # the flow.
    loopback_url = f"http://{LOOPBACK_HOST}:{port}/?ot_code={ot_plaintext}"
    response = RedirectResponse(loopback_url, status_code=302)
    _scrub_login_cookie(response)
    return response


async def _handoff_browser(
    request: Request,
    pool: asyncpg.Pool,
    principal: HumanUser,
    scopes: list[str],
    cookie_payload: dict,
) -> Response:
    """The browser branch: a session token in the session cookie, on a page that
    moves on to the page the sign-in carried, or to the terms prompt first. The
    session the browser held when it started the sign-in (`LOGIN_REPLACES_KEY`) is
    revoked with the mint, whichever principal held it: the new cookie overwrites
    the old one, so no browser holds that token any more."""
    replaced = cookie_payload.get(LOGIN_REPLACES_KEY)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await hold_active_principal(conn, principal.principal_idx)
            minted = await mint_browser_token(
                conn, principal_idx=principal.principal_idx, label=_LABEL_BROWSER, scopes=scopes
            )
            if isinstance(replaced, int):
                await revoke_replaced_browser_token(
                    conn, token_idx=replaced, actor_principal_idx=principal.principal_idx
                )
            await record_event(
                conn,
                event_type=AuthEventType.TOKEN_MINT,
                principal_idx=principal.principal_idx,
                actor_principal_idx=principal.principal_idx,
                detail={
                    "token_idx": minted.token_idx,
                    "kind": "browser_session",
                    "origin": TokenOrigin.BROWSER,
                    "via": _VIA_BROWSER,
                },
            )
    return_path = safe_return_path(cookie_payload.get(LOGIN_RETURN_TO_KEY))
    terms = await terms_acceptance_state(pool, load_app_terms(request.app), principal.principal_idx)
    if terms is TermsAcceptanceState.ACCEPTED:
        location = return_path or PAGE_HOME
    else:
        # Not yet accepted, or the terms are unavailable: the prompt says which.
        location = terms_prompt_location(return_path)
    response = await render_sign_in_continue(request, location)
    set_session_cookie(response, minted)
    _scrub_login_cookie(response)
    return response


# The refusals whose answer also clears the login cookie: a stale, forged or
# future-dated cookie can never pass, so the browser has no use for it. The two
# `n` refusals keep it. They turn on the return address, not the cookie, and
# anyone can send a browser to /auth/handoff with a wrong or no `n`; clearing
# the cookie there would let a page cancel a genuine sign-in in progress.
_REFUSALS_THAT_CLEAR_THE_COOKIE = frozenset(
    {LoginRefusal.STALE, LoginRefusal.FORGED, LoginRefusal.FUTURE_DATED}
)


async def _refuse_login(
    request: Request,
    refusal: LoginRefusal,
    reason: str,
    *,
    payload: dict | None,
    cause: Exception | None = None,
) -> Response:
    """Log which check refused a cookie-carrying handoff and answer it, clearing
    the cookie for the refusals in `_REFUSALS_THAT_CLEAR_THE_COOKIE`.

    `payload` is the cookie's, when its signature verified and its date is not in
    the future: it says the branch. The CLI branch gets the static 401 (raised);
    the browser branch, and a cookie with no trusted payload, get a page."""
    log.warning("login handoff refused: refusal=%s reason=%s", refusal, reason)
    clears = refusal in _REFUSALS_THAT_CLEAR_THE_COOKIE
    if payload is not None and payload.get("cli"):
        headers = None
        if clears:
            scrub = Response()
            _scrub_login_cookie(scrub)
            headers = {"set-cookie": scrub.headers["set-cookie"]}
        raise HTTPException(
            status_code=401,
            detail="login session invalid or expired",
            headers=headers,
        ) from cause
    if refusal is LoginRefusal.STALE and payload is not None:
        response = await render_sign_in_problem(
            request,
            SignInProblem.TOO_SLOW,
            return_path=safe_return_path(payload.get(LOGIN_RETURN_TO_KEY)),
            window_seconds=get_settings(request).auth_handoff_freshness_seconds,
        )
    else:
        response = await render_sign_in_problem(
            request,
            SignInProblem.NOT_COMPLETED,
            return_path=None,
            window_seconds=get_settings(request).auth_handoff_freshness_seconds,
        )
    if clears:
        _scrub_login_cookie(response)
    return response


def _scrub_login_cookie(response: Response) -> None:
    """Delete the login cookie by re-setting it with max_age=0 and the
    transport attributes it was set with."""
    response.set_cookie(
        key=LOGIN_COOKIE_NAME,
        value="",
        max_age=0,
        **_LOGIN_COOKIE_TRANSPORT,
    )


# ---------------------------------------------------------------------------
# POST /auth/cli-exchange — CLI redeems the one-time code
# ---------------------------------------------------------------------------


@router.post(
    PATH_AUTH_CLI_EXCHANGE, response_model=ApiTokenMintResponse, responses=error_responses(404)
)
async def cli_exchange(
    body: CliLoginExchangeRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> ApiTokenMintResponse:
    """Redeem a one-time code minted by /auth/handoff for the PAT plaintext.

    Atomically flips `consumed_at` so a replay sees no row. Conflates
    "no such code" / "expired" / "already consumed" into a single 404 to
    avoid leaking which condition tripped — an attacker walking ot_code
    values shouldn't be able to distinguish "wrong code" from "right code,
    already used."
    """
    ot_hash = hash_ot_code(body.ot_code)

    # JOIN api_tokens by the pinned token_idx so a parallel mint between
    # handoff and exchange can't pair our plaintext with someone else's
    # metadata. The consume UPDATE's `consumed_at IS NULL` guard makes redemption
    # single-use (a replay sees no row); a second UPDATE in the SAME transaction
    # then scrubs the plaintext so the row never retains a usable PAT past the
    # instant it's handed to the CLI. Both run in one transaction, so either the
    # caller gets the plaintext AND the row is scrubbed, or neither happens.
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "WITH consumed AS ("
                "  UPDATE qiita.cli_login_code"
                "     SET consumed_at = now()"
                "   WHERE ot_code = $1"
                "     AND consumed_at IS NULL"
                "     AND expires_at > now()"
                "   RETURNING token_idx, plaintext_pat"
                ")"
                " SELECT c.plaintext_pat, t.token_idx, t.label, t.scopes,"
                "        t.expires_at, t.created_at"
                "   FROM consumed c"
                "   JOIN qiita.api_token t ON t.token_idx = c.token_idx",
                ot_hash,
            )
            if row is not None:
                await conn.execute(
                    "UPDATE qiita.cli_login_code SET plaintext_pat = NULL WHERE ot_code = $1",
                    ot_hash,
                )
    if row is None:
        raise HTTPException(
            status_code=404,
            detail="ot_code not found, already used, or expired",
        )

    return ApiTokenMintResponse(
        token=row["plaintext_pat"],
        token_idx=row["token_idx"],
        label=row["label"],
        scopes=list(row["scopes"]),
        expires_at=row["expires_at"],
        created_at=row["created_at"],
    )

"""Admin endpoints: system_admin routes, each requiring the role plus the scope
it names, so a system_admin token minted with narrow scopes cannot reach a route
outside its grant.
"""

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import Field
from qiita_common.api_paths import (
    PATH_ADMIN_AUDIT,
    PATH_ADMIN_BIOSAMPLE_RETIRED,
    PATH_ADMIN_PREFIX,
    PATH_ADMIN_PRINCIPAL_DELETE,
    PATH_ADMIN_PRINCIPAL_DISABLED,
    PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    PATH_ADMIN_PRINCIPAL_RETIRED,
    PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS,
    PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS,
    PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE,
    PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP,
    PATH_ADMIN_SERVICE_ACCOUNT,
    PATH_ADMIN_STUDY_OWNER_BIOSAMPLE_ID,
)
from qiita_common.auth_constants import (
    AUDIT_QUERY_DEFAULT_LIMIT,
    AUDIT_QUERY_MAX_LIMIT,
    MSG_PRINCIPAL_NOT_FOUND,
    SYSTEM_PRINCIPAL_IDX,
    AuthEventType,
    Scope,
    SystemRole,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.models import (
    AuthEventResponse,
    BiosampleRetiredUpdate,
    OwnerBiosampleIdExportResponse,
    OwnerBiosampleIdRow,
    PrincipalDeleteRequest,
    PrincipalDeleteResponse,
    PrincipalDisabledUpdate,
    PrincipalLookupRequest,
    PrincipalLookupResponse,
    PrincipalRetiredUpdate,
    PrincipalSystemRoleUpdate,
    PrincipalTransferOwnershipRequest,
    PrincipalTransferOwnershipResponse,
    RevokeAllTokensResponse,
    ServiceAccountCreate,
    ServiceAccountCreateResponse,
)

from ..auth.audit import record_event
from ..auth.db import insert_principal, rows_affected
from ..auth.guards import require_human_with_role, require_scope, resource_not_found_detail
from ..auth.ownership_transfer import StudiesNotHeld, transfer_ownership
from ..auth.principal import HumanUser, Principal, hold_acting_admin
from ..auth.principal_delete import PrincipalDeleteBlocked, delete_user_principal
from ..auth.scopes import (
    SERVICE_ACCOUNT_SCOPE_CEILING,
    validate_scopes_against_ceiling,
)
from ..auth.system_role import set_system_role
from ..auth.token import mint_api_token, revoke_principal_tokens
from ..deps import (
    TxConnFactory,
    get_db_pool,
    get_tx_conn_factory,
)
from ..error_responses import error_responses, unprocessable_or
from ..repositories._sample_helpers import SampleEntityKind
from ..repositories.biosample import fetch_biosample
from ..repositories.study_access import fetch_grantee_by_email
from ..route_class import DeclaredMethodsRoute
from ._helpers import LOCK_WAIT_ERRORS, raise_transient_retry

router = APIRouter(prefix=PATH_ADMIN_PREFIX, tags=["admin"], route_class=DeclaredMethodsRoute)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _principal_change_tx(
    tx: TxConnFactory, actor: HumanUser, *, if_repeated: str = ""
) -> AsyncIterator[asyncpg.Connection]:
    """The transaction of an admin's change to a principal's standing or to what they
    own: holds the actor (`hold_acting_admin`), and answers 503 for a deadlock, for a
    lock wait that ran out (`db.bound_lock_waits`, which the delete and the transfer
    call), and for a statement that reached the pool's command_timeout. `if_repeated`
    says what to change in the request when it keeps getting that answer."""
    async with tx() as conn:
        # Not around the COMMIT: one that times out can have been applied.
        try:
            await hold_acting_admin(conn, actor)
            yield conn
        except (
            asyncpg.DeadlockDetectedError,
            asyncpg.LockNotAvailableError,
            *LOCK_WAIT_ERRORS,
        ):
            raise_transient_retry(
                "another request, or an ENA import, is using that principal, your account or a"
                " record this would change, or the change itself took too long; nothing was"
                f" changed, retry shortly{if_repeated}"
            )


def _decode_detail(raw) -> dict:
    """asyncpg returns JSONB as a string by default; decode once for response."""
    return json.loads(raw) if isinstance(raw, str) else (raw or {})


# ---------------------------------------------------------------------------
# POST /admin/service-account
# ---------------------------------------------------------------------------


@router.post(
    PATH_ADMIN_SERVICE_ACCOUNT,
    status_code=201,
    response_model=ServiceAccountCreateResponse,
    responses=error_responses(409)
    | {
        422: unprocessable_or(
            "a requested scope is unknown or not granted to service accounts (rejected_scopes)"
        )
    },
)
async def create_service_account(
    body: ServiceAccountCreate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_SERVICE_ACCOUNT)),
) -> ServiceAccountCreateResponse | JSONResponse:
    """Create a service-account-kind principal and mint its initial token.

    Scopes are validated against `SERVICE_ACCOUNT_SCOPE_CEILING` — workers
    don't fit the human role hierarchy, so admins must spell out what the
    worker is allowed to do, bounded by the service ceiling. 409 on
    duplicate name; 422 on out-of-ceiling scopes (flat body shape, matches
    /auth/pat).
    """
    # Scope ceiling check
    rejection = validate_scopes_against_ceiling(
        body.scopes,
        SERVICE_ACCOUNT_SCOPE_CEILING,
        ceiling_violation_detail="scopes not granted to service accounts",
    )
    if rejection is not None:
        return rejection

    expires_at = (
        datetime.now(UTC) + timedelta(days=body.ttl_days) if body.ttl_days is not None else None
    )

    async with tx() as conn:
        try:
            principal_idx = await insert_principal(
                conn,
                display_name=body.name,
                created_by_idx=actor.principal_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.service_account"
                "  (principal_idx, name, description)"
                " VALUES ($1, $2, $3)",
                principal_idx,
                body.name,
                body.description,
            )
            # mint inside the same transaction for atomicity
            plaintext, token_idx = await mint_api_token(
                conn,
                principal_idx=principal_idx,
                label=body.label,
                scopes=body.scopes,
                origin=TokenOrigin.SERVICE,
                expires_at=expires_at,
            )
            await record_event(
                conn,
                event_type=AuthEventType.TOKEN_MINT,
                principal_idx=principal_idx,
                actor_principal_idx=actor.principal_idx,
                detail={
                    "token_idx": token_idx,
                    "scopes": body.scopes,
                    "kind": "service_account_initial",
                    "origin": TokenOrigin.SERVICE,
                },
            )
        except asyncpg.UniqueViolationError as exc:
            # Dispatch on the constraint name so a future second UNIQUE
            # column on qiita.service_account doesn't get misattributed to
            # the name. PostgreSQL auto-names inline UNIQUE constraints
            # `<table>_<col>_key`.
            if exc.constraint_name == "service_account_name_key":
                raise HTTPException(
                    status_code=409,
                    detail=f"service account named {body.name!r} already exists",
                ) from exc
            raise  # unknown UNIQUE — let FastAPI surface as 500

    return ServiceAccountCreateResponse(
        principal_idx=principal_idx,
        name=body.name,
        description=body.description,
        token=plaintext,
        token_idx=token_idx,
        scopes=body.scopes,
        expires_at=expires_at,
        created_at=datetime.now(UTC),
    )


# ---------------------------------------------------------------------------
# POST /admin/principal/lookup-by-email
# ---------------------------------------------------------------------------


@router.post(PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL, responses=error_responses(404))
async def lookup_principal_by_email(
    body: PrincipalLookupRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _role: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> PrincipalLookupResponse:
    """Resolve a human user's email to the principal the
    `/principal/{idx}/...` mutations take. 404 when no user has that email —
    they have not logged in yet."""
    found = await fetch_grantee_by_email(pool, email=body.email)
    if found is None:
        raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
    return PrincipalLookupResponse(**found._asdict())


# ---------------------------------------------------------------------------
# PATCH /admin/principal/{idx}/disabled
# ---------------------------------------------------------------------------


@router.patch(
    PATH_ADMIN_PRINCIPAL_DISABLED, status_code=204, responses=error_responses(404, 409, 422, 503)
)
async def set_principal_disabled(
    principal_idx: int,
    body: PrincipalDisabledUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> None:
    """Toggle disabled state. `disabled=true` sets the audit columns;
    `disabled=false` clears them (round-trip back to active). The DB CHECK
    `principal_disabled_consistent` ensures atomicity."""
    if principal_idx == SYSTEM_PRINCIPAL_IDX:
        raise HTTPException(status_code=403, detail="cannot disable system principal")

    if body.disabled and actor.principal_idx == principal_idx:
        raise HTTPException(status_code=403, detail="admin cannot disable themselves")

    if body.disabled and not body.reason:
        raise HTTPException(status_code=422, detail="reason is required when disabling")

    async with _principal_change_tx(tx, actor) as conn:
        if body.disabled:
            try:
                result = await conn.execute(
                    "UPDATE qiita.principal SET"
                    "  disabled = true, disabled_at = now(),"
                    "  disabled_by_idx = $2, disable_reason = $3"
                    " WHERE idx = $1 AND disabled = false AND retired = false",
                    principal_idx,
                    actor.principal_idx,
                    body.reason,
                )
            except asyncpg.CheckViolationError as exc:
                # Map the constraint to a stable client message rather than
                # leaking the raw constraint identifier (schema internal).
                if exc.constraint_name == "principal_system_principal_always_active":
                    detail = "system principals cannot be disabled"
                else:  # principal_not_both_disabled_and_retired (race with concurrent retire)
                    detail = "principal cannot be disabled: it is retired"
                raise HTTPException(status_code=409, detail=detail) from exc
        else:
            result = await conn.execute(
                "UPDATE qiita.principal SET"
                "  disabled = false, disabled_at = NULL,"
                "  disabled_by_idx = NULL, disable_reason = NULL"
                " WHERE idx = $1 AND disabled = true",
                principal_idx,
            )

        if rows_affected(result) == 0:
            # Either principal doesn't exist, or already in target state, or
            # retired (terminal). Distinguish via a follow-up read.
            row = await conn.fetchrow(
                "SELECT disabled, retired FROM qiita.principal WHERE idx = $1",
                principal_idx,
            )
            if row is None:
                raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
            if row["retired"]:
                raise HTTPException(status_code=409, detail="principal is retired (terminal)")
            # Already in target state → idempotent success.
            return

        await record_event(
            conn,
            event_type=(
                AuthEventType.PRINCIPAL_DISABLED
                if body.disabled
                else AuthEventType.PRINCIPAL_ENABLED
            ),
            principal_idx=principal_idx,
            actor_principal_idx=actor.principal_idx,
            detail={"reason": body.reason} if body.disabled else {},
        )


# ---------------------------------------------------------------------------
# PATCH /admin/principal/{idx}/retired
# ---------------------------------------------------------------------------


@router.patch(
    PATH_ADMIN_PRINCIPAL_RETIRED, status_code=204, responses=error_responses(404, 409, 503)
)
async def retire_principal(
    principal_idx: int,
    body: PrincipalRetiredUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> None:
    """Retirement is terminal. The DB trigger revokes all the principal's
    active tokens automatically. An admin cannot retire themselves (refuses
    to leave zero active system_admins is enforced by application logic
    here — the DB trigger doesn't know roles)."""
    if principal_idx == SYSTEM_PRINCIPAL_IDX:
        raise HTTPException(status_code=403, detail="cannot retire system principal")

    if actor.principal_idx == principal_idx:
        raise HTTPException(status_code=403, detail="admin cannot retire themselves")

    async with _principal_change_tx(tx, actor) as conn:
        try:
            result = await conn.execute(
                "UPDATE qiita.principal SET"
                "  retired = true, retired_at = now(),"
                "  retired_by_idx = $2, retire_reason = $3"
                " WHERE idx = $1 AND retired = false",
                principal_idx,
                actor.principal_idx,
                body.reason,
            )
        except asyncpg.CheckViolationError as exc:
            # Map the constraint to a stable client message rather than leaking
            # the raw constraint identifier (schema internal).
            if exc.constraint_name == "principal_system_principal_always_active":
                detail = "system principals cannot be retired"
            else:  # principal_not_both_disabled_and_retired (race with a concurrent disable)
                detail = "principal cannot be retired: it is disabled or was disabled concurrently"
            raise HTTPException(status_code=409, detail=detail) from exc

        if rows_affected(result) == 0:
            row = await conn.fetchrow(
                "SELECT retired FROM qiita.principal WHERE idx = $1", principal_idx
            )
            if row is None:
                raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
            # Already retired → idempotent success.
            return

        await record_event(
            conn,
            event_type=AuthEventType.PRINCIPAL_RETIRED,
            principal_idx=principal_idx,
            actor_principal_idx=actor.principal_idx,
            detail={"reason": body.reason},
        )


# ---------------------------------------------------------------------------
# PATCH /admin/principal/{idx}/system-role
# ---------------------------------------------------------------------------


@router.patch(
    PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE, status_code=204, responses=error_responses(404, 503)
)
async def set_principal_system_role(
    principal_idx: int,
    body: PrincipalSystemRoleUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> None:
    """Set the principal's system_role through `auth.system_role.set_system_role`,
    which also revokes its browser tokens when the role changes, and record a
    `system_role_change` event. The DB enum validates the value; Pydantic's
    SystemRole StrEnum narrows it before we hit the DB."""
    if principal_idx == SYSTEM_PRINCIPAL_IDX:
        raise HTTPException(status_code=403, detail="cannot modify system principal's role")

    if actor.principal_idx == principal_idx:
        raise HTTPException(status_code=403, detail="admin cannot change their own role")

    async with _principal_change_tx(tx, actor) as conn:
        change = await set_system_role(
            conn,
            principal_idx=principal_idx,
            role=body.system_role,
            actor_principal_idx=actor.principal_idx,
        )
        if change is None:
            raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)

        await record_event(
            conn,
            event_type=AuthEventType.SYSTEM_ROLE_CHANGE,
            principal_idx=principal_idx,
            actor_principal_idx=actor.principal_idx,
            detail={"from": change.old_role, "to": body.system_role, "reason": body.reason},
        )


# ---------------------------------------------------------------------------
# POST /admin/principal/{idx}/delete
# ---------------------------------------------------------------------------


@router.post(PATH_ADMIN_PRINCIPAL_DELETE, responses=error_responses(404, 409, 503))
async def delete_principal(
    principal_idx: int,
    body: PrincipalDeleteRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> PrincipalDeleteResponse:
    """Delete a user's account: profile, login identity, tokens and study access.

    What the user created stays, linked to the principal, which is kept retired
    under the name `deleted user`. The same person can log in again and gets a new
    account; retire the principal instead to keep them out. 409 listing the
    records when the user owns a study, is admin on one, is a study's principal
    investigator, owns a biosample, or has an unfinished work ticket or ENA
    import. 404 when the principal has no user account. 503 with Retry-After when
    another request holds the account."""
    if principal_idx == SYSTEM_PRINCIPAL_IDX:
        raise HTTPException(status_code=403, detail="cannot delete system principal")

    if actor.principal_idx == principal_idx:
        raise HTTPException(status_code=403, detail="admin cannot delete themselves")

    try:
        async with _principal_change_tx(tx, actor) as conn:
            deleted = await delete_user_principal(
                conn,
                principal_idx=principal_idx,
                actor_principal_idx=actor.principal_idx,
                reason=body.reason,
            )
    except PrincipalDeleteBlocked as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "reason": "principal_in_use",
                "detail": f"principal {principal_idx} cannot be deleted: {exc}",
                "blockers": {
                    kind: {"count": b.count, "idxs": b.idxs} for kind, b in exc.blockers.items()
                },
            },
        ) from exc
    if deleted is None:
        raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
    return PrincipalDeleteResponse(
        principal_idx=principal_idx,
        revoked_token_idxs=deleted.revoked_token_idxs,
        removed_study_access_count=deleted.removed_study_access_count,
    )


# ---------------------------------------------------------------------------
# POST /admin/principal/{idx}/transfer-ownership
# ---------------------------------------------------------------------------


@router.post(PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP, responses=error_responses(404, 422, 503))
async def transfer_principal_ownership(
    principal_idx: int,
    body: PrincipalTransferOwnershipRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> PrincipalTransferOwnershipResponse:
    """Move a user's studies and biosamples to the recipient, `to_principal_idx`.

    Moves the studies the user owns, their `admin` right on studies others own, and
    the biosamples they own: those linked to the listed studies, or every one for
    `study_idxs: "all"`. The user keeps no access row on a study moved. Its principal
    investigator stays, as does what the user created. The user may be disabled or
    retired, and either side may be the caller.

    404 when the path's principal has no user account. 422 when the recipient may not
    own a study (not a user, profile incomplete, disabled or retired) or is the same
    user, or when a listed study is one the user neither owns nor is admin on; nothing
    moves then. 503 with Retry-After when another request holds one of the accounts or
    a record this would move, or when the transfer is too slow."""
    try:
        async with _principal_change_tx(
            tx, actor, if_repeated="; if this repeats, name the studies, a few at a time"
        ) as conn:
            moved = await transfer_ownership(
                conn,
                from_idx=principal_idx,
                to_idx=body.to_principal_idx,
                study_idxs=body.study_idxs,
                actor_principal_idx=actor.principal_idx,
                reason=body.reason,
            )
    except StudiesNotHeld as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "reason": "study_not_held",
                "detail": f"principal {principal_idx} {exc}; nothing was moved",
                "study_idxs": list(exc.export_id_by_idx),
            },
        ) from exc
    if moved is None:
        raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
    return PrincipalTransferOwnershipResponse(
        from_principal_idx=principal_idx,
        to_principal_idx=body.to_principal_idx,
        studies=[asdict(s) for s in moved.studies],
        biosample_count=len(moved.biosample_idxs),
        remaining={kind: asdict(b) for kind, b in moved.remaining.items()},
    )


# ---------------------------------------------------------------------------
# GET /admin/audit
# ---------------------------------------------------------------------------


@router.get(PATH_ADMIN_AUDIT)
async def get_audit_log(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _role: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_AUDIT_READ)),
    principal_idx: int | None = Query(default=None),
    event_type: str | None = Query(default=None),
    limit: int = Query(default=AUDIT_QUERY_DEFAULT_LIMIT, ge=1, le=AUDIT_QUERY_MAX_LIMIT),
) -> list[AuthEventResponse]:
    """List audit events, newest first. Optional filters by principal_idx
    and event_type."""
    sql = (
        "SELECT event_idx, event_type, principal_idx, actor_principal_idx,"
        " detail, occurred_at FROM qiita.auth_event WHERE 1=1"
    )
    params: list = []
    if principal_idx is not None:
        params.append(principal_idx)
        sql += f" AND principal_idx = ${len(params)}"
    if event_type is not None:
        params.append(event_type)
        sql += f" AND event_type = ${len(params)}"
    sql += f" ORDER BY event_idx DESC LIMIT ${len(params) + 1}"
    params.append(limit)

    rows = await pool.fetch(sql, *params)
    return [
        AuthEventResponse(
            event_idx=r["event_idx"],
            event_type=r["event_type"],
            principal_idx=r["principal_idx"],
            actor_principal_idx=r["actor_principal_idx"],
            detail=_decode_detail(r["detail"]),
            occurred_at=r["occurred_at"],
        )
        for r in rows
    ]


# ---------------------------------------------------------------------------
# POST /admin/principal/{idx}/revoke-all-tokens
# POST /admin/principal/{idx}/revoke-tokens?origin=
# ---------------------------------------------------------------------------


async def _admin_revoke_principal_tokens(
    tx: TxConnFactory,
    *,
    principal_idx: int,
    actor: HumanUser,
    origin: TokenOrigin | None,
) -> RevokeAllTokensResponse:
    """Bulk-revoke the target principal's active tokens of `origin`, or of every
    origin when `origin` is None.

    Scope policy: targeting a user-kind principal requires `admin:user`;
    targeting any other kind (a service account, or a principal that is
    neither) requires `admin:service_account`.
    The route resolves the target's kind first and demands the matching
    scope so an admin can be issued a narrower-than-full token (e.g. for
    a workflow that only manages workers) and have the route layer enforce
    the boundary.

    Idempotent on already-revoked tokens (counted separately, over the same
    selection). Emits one token_revoke audit event per newly-revoked token so
    the audit trail records the bulk action atomically per token.
    """
    async with tx() as conn:
        principal_kind = await conn.fetchval(
            "SELECT CASE"
            " WHEN EXISTS (SELECT 1 FROM qiita.user WHERE principal_idx = $1) THEN 'user'"
            " WHEN EXISTS (SELECT 1 FROM qiita.service_account WHERE principal_idx = $1)"
            "      THEN 'service'"
            " ELSE 'bare' END",
            principal_idx,
        )
        required_scope = (
            Scope.ADMIN_USER if principal_kind == "user" else Scope.ADMIN_SERVICE_ACCOUNT
        )
        if principal_kind == "bare":
            # No subtype row, so no tokens either — but still surface 404 instead
            # of silently succeeding so the caller's intent is verified.
            principal_exists = await conn.fetchval(
                "SELECT 1 FROM qiita.principal WHERE idx = $1", principal_idx
            )
            if not principal_exists:
                raise HTTPException(status_code=404, detail=MSG_PRINCIPAL_NOT_FOUND)
        if not actor.has_scope(required_scope):
            raise HTTPException(
                status_code=403,
                detail=(
                    f"missing required scope {str(required_scope)!r}"
                    f" for {principal_kind}-kind principal"
                ),
            )

        return await revoke_principal_tokens(
            conn,
            principal_idx=principal_idx,
            origin=origin,
            actor_principal_idx=actor.principal_idx,
            reason=TokenRevokeReason.ADMIN_BULK,
        )


@router.post(PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS, responses=error_responses(404))
async def revoke_all_principal_tokens(
    principal_idx: int,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
) -> RevokeAllTokensResponse:
    """Bulk-revoke every active token belonging to the target principal, of every
    origin. Scope policy, idempotency and audit events: see
    `_admin_revoke_principal_tokens`."""
    return await _admin_revoke_principal_tokens(
        tx, principal_idx=principal_idx, actor=actor, origin=None
    )


@router.post(PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS, responses=error_responses(404))
async def revoke_principal_tokens_of_origin(
    principal_idx: int,
    origin: Annotated[
        TokenOrigin,
        Query(description="The origin of the tokens to revoke. Required."),
    ],
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
) -> RevokeAllTokensResponse:
    """Bulk-revoke the target principal's active tokens whose `origin` is
    `origin`. `origin` is required: a request without it is refused with 422
    rather than revoking every token, which is what `revoke-all-tokens` does.
    Scope policy, idempotency and audit events: see
    `_admin_revoke_principal_tokens`."""
    return await _admin_revoke_principal_tokens(
        tx, principal_idx=principal_idx, actor=actor, origin=origin
    )


# ---------------------------------------------------------------------------
# GET /admin/study/{study_idx}/owner-biosample-id
# ---------------------------------------------------------------------------

# Study-wide export: every active biosample link in the study, paired with the
# owner-submitted original name. Only the per-study link retirement
# (bts.retired) is filtered — entity-level biosample.retired ("withdrawn
# everywhere") is intentionally included (see the route docstring). LEFT JOIN
# on the owner-id metadata row so a biosample missing it surfaces as a NULL
# owner_biosample_id rather than silently dropping out of the export.
_OWNER_ID_STUDY_SQL = (
    "SELECT b.idx AS biosample_idx,"
    "       b.biosample_accession,"
    "       m.value_text AS owner_biosample_id"
    "  FROM qiita.biosample_to_study bts"
    "  JOIN qiita.biosample b ON b.idx = bts.biosample_idx"
    "  LEFT JOIN qiita.biosample_metadata m"
    "    ON m.biosample_idx = b.idx AND m.is_owner_biosample_id = true"
    " WHERE bts.study_idx = $1"
    "   AND bts.retired = false"
    " ORDER BY b.idx"
)

# Pool-filtered export: the study's sequenced_samples in one pool. Restricting
# to the study is via the active prep_sample_to_study link, not the biosample
# link, because a pool's samples are scoped to their prep_sample. Mirrors the
# study-mode retirement handling: only the per-study link (psts.retired) is
# filtered; entity-level prep_sample.retired / biosample.retired are
# intentionally included (see the route docstring). An ENA-flagged
# sequenced_sample (ss.ena_status IS NOT NULL) IS excluded -- a run ENA no
# longer reports available must not surface in an export. Carries the
# prep_sample_idx and ENA experiment/run accessions in addition to the
# biosample columns.
_OWNER_ID_POOL_SQL = (
    "SELECT b.idx AS biosample_idx,"
    "       b.biosample_accession,"
    "       ss.prep_sample_idx,"
    "       ss.ena_experiment_accession,"
    "       ss.ena_run_accession,"
    "       m.value_text AS owner_biosample_id"
    "  FROM qiita.sequenced_sample ss"
    "  JOIN qiita.prep_sample_to_study psts"
    "    ON psts.prep_sample_idx = ss.prep_sample_idx"
    "   AND psts.study_idx = $1"
    "   AND psts.retired = false"
    "  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
    "  JOIN qiita.biosample b ON b.idx = ps.biosample_idx"
    "  LEFT JOIN qiita.biosample_metadata m"
    "    ON m.biosample_idx = b.idx AND m.is_owner_biosample_id = true"
    " WHERE ss.sequenced_pool_idx = $2"
    "   AND ss.ena_status IS NULL"
    " ORDER BY ss.prep_sample_idx"
)


@router.get(PATH_ADMIN_STUDY_OWNER_BIOSAMPLE_ID, responses=error_responses(404))
async def export_owner_biosample_id(
    study_idx: int,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _role: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_BIOSAMPLE_OWNER_ID_READ)),
    sequenced_pool_idx: int | None = Query(default=None, gt=0),
) -> OwnerBiosampleIdExportResponse:
    """Re-identification export: the owner-submitted original sample names for
    a study, keyed by minted biosample_idx + public accession.

    The owner name (biosample_metadata.value_text where
    is_owner_biosample_id=true) is the owner's own name for their sample.
    It is restricted to authorized study members rather than shown on the
    general read path — submitters sometimes put PII in sample names — so
    recovering it across a whole study is gated by system_admin PLUS
    admin:biosample_owner_id_read.

    Without sequenced_pool_idx, returns one row per active biosample link in
    the study. With it, returns the study's sequenced_samples in that pool,
    adding prep_sample_idx + ENA experiment/run accessions. 404 if the study
    (or the named pool) does not exist — an empty result for a real study is a
    valid answer, but a typo'd idx should fail loudly rather than masquerade as
    "no samples".

    Retirement: both modes filter only the per-study *link* retirement
    (biosample_to_study.retired in study mode, prep_sample_to_study.retired in
    pool mode) — i.e. rows the study currently has permission to use.
    Entity-level retirement (biosample.retired / prep_sample.retired,
    "withdrawn everywhere") does NOT drop study membership and is deliberately
    *included*: an admin re-identifying samples for governance (purge, consent
    reconciliation, notification) needs the withdrawn ones too. The two modes
    treat retirement identically — each filters its own study-membership link
    and neither filters the entity-level flag.

    Pool mode additionally excludes an ENA-flagged sequenced_sample
    (`sequenced_sample.ena_status IS NOT NULL`): a run ENA no longer reports
    available is skipped here the same as everywhere a pool's active roster is
    read, even though this is a governance export.
    """
    if await pool.fetchval("SELECT 1 FROM qiita.study WHERE idx = $1", study_idx) is None:
        raise HTTPException(status_code=404, detail=f"no study with idx={study_idx}")

    if sequenced_pool_idx is not None:
        if (
            await pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", sequenced_pool_idx
            )
            is None
        ):
            raise HTTPException(
                status_code=404, detail=f"no sequenced_pool with idx={sequenced_pool_idx}"
            )
        db_rows = await pool.fetch(_OWNER_ID_POOL_SQL, study_idx, sequenced_pool_idx)
        rows = [
            OwnerBiosampleIdRow(
                biosample_idx=r["biosample_idx"],
                biosample_accession=r["biosample_accession"],
                owner_biosample_id=r["owner_biosample_id"],
                prep_sample_idx=r["prep_sample_idx"],
                ena_experiment_accession=r["ena_experiment_accession"],
                ena_run_accession=r["ena_run_accession"],
            )
            for r in db_rows
        ]
    else:
        db_rows = await pool.fetch(_OWNER_ID_STUDY_SQL, study_idx)
        rows = [
            OwnerBiosampleIdRow(
                biosample_idx=r["biosample_idx"],
                biosample_accession=r["biosample_accession"],
                owner_biosample_id=r["owner_biosample_id"],
            )
            for r in db_rows
        ]

    return OwnerBiosampleIdExportResponse(
        study_idx=study_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        row_count=len(rows),
        rows=rows,
    )


# ---------------------------------------------------------------------------
# PATCH /admin/biosample/{idx}/retired
# ---------------------------------------------------------------------------


@router.patch(PATH_ADMIN_BIOSAMPLE_RETIRED, status_code=204, responses=error_responses(404, 409))
async def set_biosample_retired(
    biosample_idx: Annotated[int, Field(gt=0)],
    body: BiosampleRetiredUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
) -> None:
    """Set or clear a biosample's `retired`, recording who, when and why.

    Reversible, like the prep_sample retire: `retired=false` un-retires and clears
    the retirement fields. Setting the state it already has is a no-op success, so
    a re-retire keeps the first reason. Its study links are left as they are, since
    a biosample's retirement and its links' are independent. 409 on retiring a
    biosample that has any prep_sample (retired ones included: they still carry its
    reads and lineage), a BioSample or ENA sample accession, or a recorded
    submission attempt. 404 on an unknown biosample. A retired biosample takes no
    new prep_sample, including a control that a presubmitted preflight names.
    """
    async with tx() as conn:
        biosample = await fetch_biosample(conn, biosample_idx, lock="update")
        if biosample is None:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail(SampleEntityKind.BIOSAMPLE, biosample_idx),
            )
        if biosample["retired"] == body.retired:
            return
        if not body.retired:
            await conn.execute(
                "UPDATE qiita.biosample SET retired = false, retired_at = NULL,"
                "  retired_by_idx = NULL, retire_reason = NULL"
                " WHERE idx = $1",
                biosample_idx,
            )
            return
        # A prep_sample insert holds a lock on the biosample until it commits (see
        # insert_prep_sample), so the lock above waits for it. This check is a
        # separate statement, so it reads after the wait; in the locking
        # statement it would read the snapshot from before it.
        has_prep_sample = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM qiita.prep_sample WHERE biosample_idx = $1)",
            biosample_idx,
        )
        refusal = _biosample_retire_refusal(biosample, has_prep_sample=has_prep_sample)
        if refusal is not None:
            raise HTTPException(
                status_code=409,
                detail=f"biosample {biosample_idx} cannot be retired: {refusal}",
            )
        await conn.execute(
            "UPDATE qiita.biosample SET retired = true, retired_at = now(),"
            "  retired_by_idx = $2, retire_reason = $3"
            " WHERE idx = $1",
            biosample_idx,
            actor.principal_idx,
            body.reason,
        )


def _biosample_retire_refusal(biosample: asyncpg.Record, *, has_prep_sample: bool) -> str | None:
    """Why a live biosample cannot be retired, or None when it can."""
    if has_prep_sample:
        return "it has a prep_sample"
    accessions = [
        a for a in (biosample["biosample_accession"], biosample["ena_sample_accession"]) if a
    ]
    if accessions:
        return f"it carries accession {', '.join(accessions)}"
    if biosample["last_submission_at"] is not None:
        return "it has a recorded submission attempt"
    return None

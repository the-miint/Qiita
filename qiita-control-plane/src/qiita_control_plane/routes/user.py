"""User management routes — operates on the qiita.user subtype.

- POST /user        — admin creates a user (system_admin + admin:user).
                      In production the OIDC resolver creates users on
                      first login; this route remains for admins to
                      onboard PIs imported from external systems.
- GET /user/me      — humans only, no scope gate (you can always read
                      your own profile).
- PATCH /user/me    — humans only + self:profile scope. `email` and
                      status fields are absent from UserUpdate so
                      attempts to set them are silently dropped. With
                      `fill_empty`, the once-only fill of the UI settings
                      (`_fill_empty`); without it, a write of a UI setting
                      also sets `ui_preferences_settled_at`, after which
                      no fill runs (`patch_me`).
"""

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from qiita_common.api_paths import PATH_USER_ME, PATH_USER_PREFIX, PATH_USER_ROOT
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import UserCreate, UserResponse, UserUpdate
from qiita_common.models.user import FILL_EMPTY_FIELD, UI_FILL_FIELDS

from ..auth.db import insert_principal, rows_affected
from ..auth.guards import (
    require_human,
    require_human_with_role,
    require_scope,
)
from ..auth.principal import HumanUser, Principal
from ..deps import TxConnFactory, get_db_pool, get_tx_conn_factory
from ..error_responses import error_responses
from ..route_class import DeclaredMethodsRoute

router = APIRouter(prefix=PATH_USER_PREFIX, tags=["user"], route_class=DeclaredMethodsRoute)


_USER_RETURNING_COLS = (
    "email, affiliation, address, phone, orcid,"
    " receive_processing_emails, profile_complete,"
    " ui_language, ui_color_scheme, ui_density, ui_show_cli_commands,"
    " ui_preferences_settled_at, created_at, updated_at"
)

# The qiita.user columns PATCH /user/me may write. patch_me composes its SET
# clause from UserUpdate's field names with an f-string, so before the names
# reach the SQL, it raises if one is not in this set.
_USER_UPDATABLE_COLS = frozenset(
    {
        "affiliation",
        "address",
        "phone",
        "orcid",
        "receive_processing_emails",
        "ui_language",
        "ui_color_scheme",
        "ui_density",
        "ui_show_cli_commands",
    }
)

_MSG_NO_USER_PROFILE = "Authenticated principal has no user profile"


@router.post(PATH_USER_ROOT, status_code=201, responses=error_responses(409))
async def create_user(
    body: UserCreate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human_with_role(SystemRole.SYSTEM_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_USER)),
) -> UserResponse:
    """Admin creates a new principal + user row in one transaction.

    The new principal's `created_by_idx` points at the requesting admin's
    principal_idx. 409 on email conflict (case-insensitive via CITEXT).
    """
    async with tx() as conn:
        try:
            principal_idx = await insert_principal(
                conn,
                display_name=body.display_name,
                created_by_idx=actor.principal_idx,
            )
            user_row = await conn.fetchrow(
                "INSERT INTO qiita.user"
                "  (principal_idx, email, affiliation, address, phone,"
                "   orcid, receive_processing_emails)"
                " VALUES ($1, $2, $3, $4, $5, $6, $7)"
                f" RETURNING {_USER_RETURNING_COLS}",
                principal_idx,
                body.email,
                body.affiliation,
                body.address,
                body.phone,
                body.orcid,
                body.receive_processing_emails,
            )
        except asyncpg.UniqueViolationError:
            raise HTTPException(
                status_code=409,
                detail=f"User with email {body.email!r} already exists",
            )
    return UserResponse.model_validate(
        {"principal_idx": principal_idx, "display_name": body.display_name, **dict(user_row)}
    )


@router.get(PATH_USER_ME, responses=error_responses(404))
async def get_me(
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
) -> UserResponse:
    """Return the authenticated user's profile."""
    row = await pool.fetchrow(
        "SELECT p.idx AS principal_idx, p.display_name,"
        " u.email, u.affiliation, u.address, u.phone, u.orcid,"
        " u.receive_processing_emails, u.profile_complete,"
        " u.ui_language, u.ui_color_scheme, u.ui_density, u.ui_show_cli_commands,"
        " u.ui_preferences_settled_at, u.created_at, u.updated_at"
        " FROM qiita.principal p"
        " JOIN qiita.user u ON u.principal_idx = p.idx"
        " WHERE p.idx = $1",
        user.principal_idx,
    )
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=_MSG_NO_USER_PROFILE,
        )
    return UserResponse.model_validate(dict(row))


def _checked_columns(cols: list[str]) -> None:
    """Raise unless every name is a column PATCH /user/me may write: the SET clause
    is composed from them with an f-string."""
    if not set(cols) <= _USER_UPDATABLE_COLS:
        raise RuntimeError(
            "UserUpdate fields missing from _USER_UPDATABLE_COLS:"
            f" {sorted(set(cols) - _USER_UPDATABLE_COLS)}"
        )


async def _fill_empty(pool: asyncpg.Pool, principal_idx: int, updates: dict) -> None:
    """The once-only fill of the UI settings: the Settings a visitor chose before
    signing in (the web pages send their preferences cookie's) fill the profile's
    empty settings. Whether it runs is decided by `ui_preferences_settled_at`, which
    this sets, and which a UI setting the user writes themselves sets too
    (`patch_me`); the COMMENT on the column says which users it leaves NULL. No fill
    runs after the first, or after the user's own write of a UI setting, so that a
    setting left '' stays the user's choice to follow the browser or the default.

    Set each given UI field (`UserUpdate` admits only `UI_FILL_FIELDS` beside the
    flag) only where the stored value is '' and stamp `ui_preferences_settled_at`, in
    one UPDATE that runs only while the stamp is NULL; the stamp is set even when no
    field is given or none was empty. Of two concurrent calls, the second waits on
    the first's row lock and then finds the stamp set, so exactly one fills. 409
    once stamped, 404 with no profile."""
    cols = list(updates.keys())
    _checked_columns(cols)
    assignments = [
        f"{c} = CASE WHEN {c} = '' THEN ${i + 2} ELSE {c} END" for i, c in enumerate(cols)
    ]
    result = await pool.execute(
        f"UPDATE qiita.user SET {', '.join([*assignments, 'ui_preferences_settled_at = now()'])}"
        " WHERE principal_idx = $1 AND ui_preferences_settled_at IS NULL",
        principal_idx,
        *[updates[c] for c in cols],
    )
    if rows_affected(result) == 1:
        return
    row = await pool.fetchrow(
        "SELECT ui_preferences_settled_at FROM qiita.user WHERE principal_idx = $1",
        principal_idx,
    )
    if row is None:
        raise HTTPException(status_code=404, detail=_MSG_NO_USER_PROFILE)
    raise HTTPException(
        status_code=409,
        detail=(
            f"{FILL_EMPTY_FIELD} applies once, and not after a UI setting was set"
            " without it; this profile's UI settings were settled at"
            f" {row['ui_preferences_settled_at'].isoformat()}; nothing was changed"
        ),
    )


@router.patch(PATH_USER_ME, responses=error_responses(404, 409))
async def patch_me(
    body: UserUpdate,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.SELF_PROFILE)),
) -> UserResponse:
    """Update the authenticated user's profile, and answer it.

    Only profile fields are mutable. `email` and status fields are
    intentionally absent from `UserUpdate`; Pydantic drops unknown fields
    so the SQL UPDATE never builds a SET clause for them.

    With `fill_empty: true`, the once-only fill of the UI settings (`_fill_empty`).

    Without it, an update that writes any of `UI_FILL_FIELDS` also sets
    `ui_preferences_settled_at` where it is NULL, in the same UPDATE, so no fill runs
    after the user has set a UI setting themselves (the Settings page or
    `qiita profile set`), not even a fill that failed or had not yet run when they
    saved (why: `_fill_empty`). An existing stamp is kept, and an update that writes
    no UI setting leaves the stamp as it is.
    """
    updates = body.model_dump(exclude_unset=True)
    if updates.pop(FILL_EMPTY_FIELD, False):
        await _fill_empty(pool, user.principal_idx, updates)
    elif updates:
        cols = list(updates.keys())
        _checked_columns(cols)
        assignments = [f"{c} = ${i + 2}" for i, c in enumerate(cols)]
        if not UI_FILL_FIELDS.isdisjoint(cols):
            assignments.append(
                "ui_preferences_settled_at = COALESCE(ui_preferences_settled_at, now())"
            )
        values = [updates[c] for c in cols]
        result = await pool.execute(
            f"UPDATE qiita.user SET {', '.join(assignments)} WHERE principal_idx = $1",
            user.principal_idx,
            *values,
        )
        if rows_affected(result) == 0:
            raise HTTPException(
                status_code=404,
                detail=_MSG_NO_USER_PROFILE,
            )
    return await get_me(pool=pool, user=user)

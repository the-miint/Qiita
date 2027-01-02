"""How a route resolves a study that the caller names by its public handle
(`QS<n>`, the study's `export_entity_id`) or by a classic study id: an integer below
`LEGACY_IDX_RESERVED_CEILING`, which a study carried over from legacy Qiita holds as
its `study_idx` (`CLAUDE.md`, the legacy carve-out). An integer at or above the
ceiling is an internal idx and names no study here.
"""

import asyncpg
from fastapi import HTTPException, status
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    LEGACY_IDX_RESERVED_CEILING,
    STUDY_EXPORT_PREFIX,
    StudyRecordView,
    names_a_study_form,
)

from ..auth.guards import check_scope, require_readable_study, resource_not_found_detail
from ..auth.principal import Principal
from ..repositories.exported_entity import fetch_study_idx_by_export_entity_id


async def resolve_study_handle(
    conn: asyncpg.Pool | asyncpg.Connection, handle: str
) -> tuple[int | None, int | str]:
    """The idx of the study that `handle` names, or None when no study answers to it,
    with the form a refusal names it by (the classic id as an integer, a handle as
    sent). 422 for a value that is neither form. A classic id is not looked up here:
    the caller's read of the study answers one that names no study."""
    if not names_a_study_form(handle):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                f"study must be a study handle ({STUDY_EXPORT_PREFIX}<digits>) or a classic"
                f" study id below {LEGACY_IDX_RESERVED_CEILING}, got {handle!r}"
            ),
        )
    if handle.startswith(STUDY_EXPORT_PREFIX):
        return await fetch_study_idx_by_export_entity_id(conn, handle), handle
    classic_id = int(handle)
    return (classic_id if 0 < classic_id < LEGACY_IDX_RESERVED_CEILING else None), classic_id


async def require_readable_study_by_handle(
    conn: asyncpg.Pool | asyncpg.Connection, caller: Principal, handle: str
) -> tuple[int, StudyRecordView, int | str]:
    """The idx of the study that `handle` names, the view of its record that a
    signed-in `caller` reads, and the form a refusal names it by
    (`resolve_study_handle`); or the refusal `GET /study/{idx}` answers, naming the
    study that way: 401 for Anonymous, 403 without `study:read`, 422 for a value of
    neither form, 404 when no study answers to it (an integer at or above the
    ceiling included), 403 for a study the caller has no view of."""
    # Before the lookup, as GET /study/{idx} checks the scope before existence, so a
    # caller without it cannot tell a handle that exists from one that does not.
    check_scope(caller, Scope.STUDY_READ)
    study_idx, named_as = await resolve_study_handle(conn, handle)
    if study_idx is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=resource_not_found_detail("study", named_as),
        )
    view = await require_readable_study(conn, caller, study_idx, named_as=named_as)
    return study_idx, view, named_as

"""`GET /api/v1/action` — the workflow actions that the caller may submit a ticket for.

An action version is listed when it is enabled, the caller is in its audience, and
the caller's token carries every scope that it requires: the checks that the
submission gate makes before it reads the request (`work_ticket_submit.in_audience`,
`missing_action_scopes`). The route requires no scope of its own, so every
authenticated caller can read what they may submit.
"""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends
from qiita_common.actions import Audience
from qiita_common.api_paths import PATH_ACTION_PREFIX, PATH_ACTION_ROOT
from qiita_common.models import ActionListResponse, ActionSummary

from ..auth.guards import require_authenticated
from ..auth.principal import HumanUser, ServiceAccount
from ..deps import get_db_pool
from ..route_class import DeclaredMethodsRoute
from ..work_ticket_submit import in_audience, missing_action_scopes

router = APIRouter(prefix=PATH_ACTION_PREFIX, tags=["action"], route_class=DeclaredMethodsRoute)


@router.get(PATH_ACTION_ROOT, response_model=ActionListResponse)
async def list_actions(
    pool: asyncpg.Pool = Depends(get_db_pool),
    principal: HumanUser | ServiceAccount = Depends(require_authenticated),
) -> ActionListResponse:
    """The enabled action versions that the caller may submit, ordered by
    `(action_id, action_version)`.

    A stored row that fails `Audience` or `ActionSummary` validation answers 500.
    Action sync writes every row from a validated `ActionDefinition`
    (`actions/sync.py`), whose fields have the same types and length caps."""
    rows = await pool.fetch(
        "SELECT action_id, version AS action_version, target_kind, description, scopes,"
        " audience FROM qiita.action WHERE enabled ORDER BY action_id, version"
    )
    actions: list[ActionSummary] = []
    for row in rows:
        # JSONB arrives as a string.
        audience = Audience.model_validate_json(row["audience"])
        if not in_audience(principal, audience) or missing_action_scopes(
            principal, list(row["scopes"])
        ):
            continue
        actions.append(ActionSummary.model_validate({**dict(row), **audience.model_dump()}))
    return ActionListResponse(actions=actions)

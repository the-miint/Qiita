"""`GET /api/v1/action` — the workflow actions the caller may submit a work ticket for.

An action version is listed when it is enabled, the caller is in its audience, and
the caller's token carries every scope it requires: the checks the submission gate
makes before it reads the request (`work_ticket_submit.in_audience`,
`missing_action_scopes`). Sync leaves only the newest version of each action
enabled. No scope of its own, as the other work-ticket routes take none.
"""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, status
from qiita_common.actions import Audience
from qiita_common.api_paths import PATH_ACTION_PREFIX, PATH_ACTION_ROOT
from qiita_common.models import ActionListResponse, ActionSummary

from ..auth.principal import Anonymous, Principal, get_current_principal
from ..deps import get_db_pool
from ..work_ticket_submit import in_audience, missing_action_scopes

router = APIRouter(prefix=PATH_ACTION_PREFIX, tags=["action"])


@router.get(PATH_ACTION_ROOT, response_model=ActionListResponse)
async def list_actions(
    pool: asyncpg.Pool = Depends(get_db_pool),
    principal: Principal = Depends(get_current_principal),
) -> ActionListResponse:
    """The enabled action versions the caller may submit, ordered by
    `(action_id, action_version)`. 401 on Anonymous."""
    if isinstance(principal, Anonymous):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="authentication required"
        )
    rows = await pool.fetch(
        "SELECT action_id, version, target_kind, description, scopes, audience"
        " FROM qiita.action WHERE enabled ORDER BY action_id, version"
    )
    actions: list[ActionSummary] = []
    for row in rows:
        # JSONB arrives as a string; a drifted shape fails loudly here, as at submission.
        audience = Audience.model_validate_json(row["audience"])
        if not in_audience(principal, audience) or missing_action_scopes(
            principal, list(row["scopes"])
        ):
            continue
        actions.append(
            ActionSummary(
                action_id=row["action_id"],
                action_version=row["version"],
                target_kind=row["target_kind"],
                description=row["description"],
                human_roles=audience.human_roles,
                service=audience.service,
            )
        )
    return ActionListResponse(actions=actions)

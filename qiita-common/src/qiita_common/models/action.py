"""The workflow actions that a caller may submit a work ticket for (`GET /action`)."""

from pydantic import BaseModel, Field

from qiita_common.auth_constants import MAX_NAME_LENGTH, MAX_VERSION_LENGTH, SystemRole
from qiita_common.models._base import ScopeTargetKind


class ActionSummary(BaseModel):
    """One enabled `qiita.action` version that the caller may submit: the caller is in
    its audience and holds every scope that it requires, as the submission gate
    checks them.
    `action_id` and `action_version` are the pair that a work ticket names it by.
    `human_roles` are the system roles whose users may submit it, and `service` is
    whether service accounts may."""

    action_id: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    action_version: str = Field(min_length=1, max_length=MAX_VERSION_LENGTH)
    target_kind: ScopeTargetKind
    description: str | None = None
    human_roles: list[SystemRole]
    service: bool


class ActionListResponse(BaseModel):
    """Returned by `GET /api/v1/action`, ordered by `(action_id, action_version)`."""

    actions: list[ActionSummary]

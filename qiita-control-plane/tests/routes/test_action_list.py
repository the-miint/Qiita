"""`GET /action`: the enabled action versions the caller may submit, by the audience
and scope checks the submission gate makes."""

import uuid

import pytest
from qiita_common.api_paths import URL_ACTION_LIST
from qiita_common.auth_constants import Scope, SystemRole

pytestmark = pytest.mark.db


async def _listed(client) -> dict[tuple[str, str], dict]:
    resp = await client.get(URL_ACTION_LIST)
    assert resp.status_code == 200, resp.text
    return {(a["action_id"], a["action_version"]): a for a in resp.json()["actions"]}


async def test_a_user_sees_the_enabled_versions_in_their_audience_and_scopes(ticket_env):
    user = await ticket_env.caller()
    aid = f"action-list-{uuid.uuid4()}"
    users = [SystemRole.USER.value]
    open_ = await ticket_env.action(action_id=aid, human_roles=users, description="Open to users")
    held = await ticket_env.action(
        "prep_sample", action_id=aid, human_roles=users, scopes=[Scope.STUDY_READ.value]
    )
    disabled = await ticket_env.action(action_id=aid, human_roles=users, enabled=False)
    admins_only = await ticket_env.action(
        action_id=aid, human_roles=[SystemRole.SYSTEM_ADMIN.value]
    )
    services_only = await ticket_env.action(action_id=aid, human_roles=[], service=True)
    unheld_scope = await ticket_env.action(
        action_id=aid, human_roles=users, scopes=[Scope.STUDY_READ.value, Scope.ADMIN_USER.value]
    )

    listed = await _listed(user.client)

    assert open_ in listed and held in listed
    for refused in (disabled, admins_only, services_only, unheld_scope):
        assert refused not in listed
    assert listed[open_] == {
        "action_id": aid,
        "action_version": open_[1],
        "target_kind": "reference",
        "description": "Open to users",
        "human_roles": users,
        "service": False,
    }
    assert listed[held]["target_kind"] == "prep_sample"
    ours = [key for key in listed if key[0] == aid]
    assert ours == sorted(ours)


async def test_the_tokens_own_scopes_decide_not_the_roles_ceiling(ticket_env):
    user = await ticket_env.caller(scopes=[Scope.SELF_PROFILE])
    needs_study_read = await ticket_env.action(
        action_id=f"action-list-{uuid.uuid4()}",
        human_roles=[SystemRole.USER.value],
        scopes=[Scope.STUDY_READ.value],
    )

    assert needs_study_read not in await _listed(user.client)


async def test_an_admin_sees_the_versions_open_to_their_role(ticket_env):
    admin = await ticket_env.caller(SystemRole.SYSTEM_ADMIN)
    user = await ticket_env.caller()
    admins_only = await ticket_env.action(
        action_id=f"action-list-{uuid.uuid4()}", human_roles=[SystemRole.SYSTEM_ADMIN.value]
    )

    assert admins_only in await _listed(admin.client)
    assert admins_only not in await _listed(user.client)


async def test_anonymous_gets_401(ticket_env):
    user = await ticket_env.caller()
    user.client.headers.pop("Authorization")

    resp = await user.client.get(URL_ACTION_LIST)

    assert resp.status_code == 401, resp.text

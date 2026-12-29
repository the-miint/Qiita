"""POST /api/v1/admin/principal/{idx}/transfer-ownership."""

import asyncio
import json
import secrets
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_PRINCIPAL_DELETE,
    URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP,
    URL_STUDY_BY_IDX,
)
from qiita_common.auth_constants import AuthEventType, Scope, SystemRole, TokenOrigin
from qiita_common.models import Tier, TraditionalKnowledgeAnswer

from qiita_control_plane.auth import principal_delete
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.testing.db_seeds import (
    disable_principal,
    fetch_export_entity_id,
    retire_biosample_to_study_link,
    retire_principal,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_prep_sample_to_study_link,
    seed_sequenced_prep_sample,
    seed_service_principal,
    seed_study,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_auth_events,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

pytestmark = pytest.mark.db


@pytest.fixture
async def env(postgres_pool):
    """The app and a system_admin's client; `old` and `new`, the two sides of a
    transfer; and `other`, whose studies `old` may hold access on."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.oidc_verifier = None
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )

    async def user(suffix, role=SystemRole.USER):
        return await seed_user_principal(
            postgres_pool, prefix="ownership-transfer", suffix=suffix, system_role=role
        )

    ns = SimpleNamespace(
        pool=postgres_pool,
        admin=await user("admin", SystemRole.SYSTEM_ADMIN),
        old=await user("old"),
        new=await user("new"),
        other=await user("other"),
        studies=[],
        biosamples=[],
        prep_samples=[],
    )
    ns.token = await _token(ns, ns.admin, Scope.ADMIN_USER)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {ns.token}"},
    ) as client:
        ns.client = client
        yield ns
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=ns.studies,
        biosample_idxs=ns.biosamples,
        prep_sample_idxs=ns.prep_samples,
    )
    await teardown_principals(postgres_pool, [ns.old, ns.new, ns.other, ns.admin])


async def _token(env, principal_idx, *scopes):
    token, _ = await mint_api_token(
        env.pool, principal_idx=principal_idx, label="t", scopes=scopes, origin=TokenOrigin.CLI
    )
    return token


async def _transfer(env, study_idxs="all", *, old=None, new=None, **body):
    return await env.client.post(
        URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP.format(
            principal_idx=env.old if old is None else old
        ),
        json={
            "to_principal_idx": env.new if new is None else new,
            "study_idxs": study_idxs,
            "reason": "left the lab",
            **body,
        },
    )


async def _study(env, owner_idx, *, with_row=True):
    """A study as `create_study` leaves it: its owner holds an `admin` row."""
    idx = await seed_study(env.pool, owner_idx=owner_idx, title=f"ot-{secrets.token_hex(4)}")
    env.studies.append(idx)
    if with_row:
        await _grant(env, idx, owner_idx, Tier.ADMIN)
    return idx


async def _grant(env, study_idx, principal_idx, tier):
    await seed_study_access(
        env.pool, study_idx=study_idx, principal_idx=principal_idx, access_tier=tier
    )


async def _biosample(env, owner_idx, *study_idxs):
    idx = await seed_biosample(env.pool, owner_idx=owner_idx, created_by_idx=owner_idx)
    env.biosamples.append(idx)
    for study_idx in study_idxs:
        await seed_biosample_to_study_link(
            env.pool, biosample_idx=idx, study_idx=study_idx, created_by_idx=owner_idx
        )
    return idx


async def _owner(env, table, idx):
    return await env.pool.fetchval(f"SELECT owner_idx FROM qiita.{table} WHERE idx = $1", idx)


async def _tiers(env, study_idx):
    rows = await env.pool.fetch(
        "SELECT principal_idx, access_tier FROM qiita.study_access WHERE study_idx = $1", study_idx
    )
    return {r["principal_idx"]: r["access_tier"] for r in rows}


async def _events(env, *event_types):
    rows = await env.pool.fetch(
        "SELECT event_type, principal_idx, actor_principal_idx, detail FROM qiita.auth_event"
        " WHERE event_type = ANY($1::text[]) AND actor_principal_idx = $2 ORDER BY event_idx",
        list(event_types),
        env.admin,
    )
    return [(r["event_type"], r["principal_idx"], json.loads(r["detail"])) for r in rows]


async def test_all_moves_studies_admin_rights_and_biosamples(env):
    owned = await _study(env, env.old)
    # Ownership with no access row is still ownership.
    bare = await _study(env, env.old, with_row=False)
    helped = await _study(env, env.other)
    await _grant(env, helped, env.old, Tier.ADMIN)
    read_only = await _study(env, env.other)
    await _grant(env, read_only, env.old, Tier.VIEWER)
    await _grant(env, owned, env.new, Tier.VIEWER)
    linked = await _biosample(env, env.old, owned)
    loose = await _biosample(env, env.old)
    foreign = await _biosample(env, env.other, owned)

    resp = await _transfer(env)

    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "from_principal_idx": env.old,
        "to_principal_idx": env.new,
        "studies": [
            {
                "study_idx": idx,
                "export_entity_id": await fetch_export_entity_id(
                    env.pool, kind=EntityKind.STUDY, entity_idx=idx
                ),
                "was_owner": was_owner,
            }
            for idx, was_owner in ((owned, True), (bare, True), (helped, False))
        ],
        "biosample_count": 2,
        "published_biosample_count": 0,
        "remaining": {},
    }
    assert [await _owner(env, "study", s) for s in (owned, bare, helped, read_only)] == [
        env.new,
        env.new,
        env.other,
        env.other,
    ]
    assert await _tiers(env, owned) == {env.new: "admin"}
    assert await _tiers(env, bare) == {env.new: "admin"}
    assert await _tiers(env, helped) == {env.new: "admin", env.other: "admin"}
    # A right below admin is not one a transfer moves.
    assert await _tiers(env, read_only) == {env.old: "viewer", env.other: "admin"}
    assert [await _owner(env, "biosample", b) for b in (linked, loose, foreign)] == [
        env.new,
        env.new,
        env.other,
    ]
    assert await _events(env, AuthEventType.OWNERSHIP_TRANSFER) == [
        (
            "ownership_transfer",
            env.old,
            {
                "to_principal_idx": env.new,
                "reason": "left the lab",
                "owned_study_idxs": [owned, bare],
                "admin_study_idxs": [helped],
                "biosample_idxs": [linked, loose],
            },
        )
    ]
    assert await _events(
        env,
        AuthEventType.STUDY_ACCESS_GRANT,
        AuthEventType.STUDY_ACCESS_TIER_CHANGE,
        AuthEventType.STUDY_ACCESS_REVOKE,
    ) == [
        (
            "study_access_tier_change",
            env.new,
            {"study_idx": owned, "from": "viewer", "to": "admin"},
        ),
        ("study_access_revoke", env.old, {"study_idx": owned, "access_tier": "admin"}),
        ("study_access_grant", env.new, {"study_idx": bare, "access_tier": "admin"}),
        ("study_access_grant", env.new, {"study_idx": helped, "access_tier": "admin"}),
        ("study_access_revoke", env.old, {"study_idx": helped, "access_tier": "admin"}),
    ]


async def test_a_list_moves_only_those_studies_and_their_biosamples(env):
    first, second = await _study(env, env.old), await _study(env, env.old)
    in_first = await _biosample(env, env.old, first)
    in_both = await _biosample(env, env.old, first, second)
    in_second = await _biosample(env, env.old, second)
    loose = await _biosample(env, env.old)
    unlinked = await _biosample(env, env.old, first)
    await retire_biosample_to_study_link(
        env.pool, biosample_idx=unlinked, study_idx=first, retired_by_idx=env.admin
    )

    resp = await _transfer(env, [first, first])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert [s["study_idx"] for s in body["studies"]] == [first]
    assert body["biosample_count"] == 2
    assert body["remaining"] == {
        "study_owner": {"count": 1, "idxs": [second]},
        "study_admin": {"count": 1, "idxs": [second]},
        "biosample_owner": {"count": 3, "idxs": sorted([in_second, loose, unlinked])},
    }
    assert [await _owner(env, "study", s) for s in (first, second)] == [env.new, env.old]
    assert [await _owner(env, "biosample", b) for b in (in_first, in_both)] == [env.new] * 2


async def test_a_list_naming_a_study_not_held_moves_nothing(env):
    mine = await _study(env, env.old)
    read_only = await _study(env, env.other)
    await _grant(env, read_only, env.old, Tier.MEMBER)
    unknown = 2**62

    resp = await _transfer(env, [mine, read_only, unknown])

    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert (detail["reason"], detail["study_idxs"]) == ("study_not_held", [read_only, unknown])
    assert await _owner(env, "study", mine) == env.old
    assert await _events(env, AuthEventType.OWNERSHIP_TRANSFER) == []


async def test_the_principal_investigator_stays_and_is_listed(env):
    study_idx = await _study(env, env.old)
    await env.pool.execute(
        "UPDATE qiita.study SET principal_investigator_idx = $2 WHERE idx = $1", study_idx, env.old
    )
    resp = await _transfer(env)
    assert resp.json()["remaining"] == {
        "study_principal_investigator": {"count": 1, "idxs": [study_idx]}
    }
    assert env.old == await env.pool.fetchval(
        "SELECT principal_investigator_idx FROM qiita.study WHERE idx = $1", study_idx
    )


async def test_the_traditional_knowledge_answer_and_the_creator_stay(env):
    study_idx = await _study(env, env.old)
    await env.pool.execute(
        "UPDATE qiita.study SET traditional_knowledge = $2, traditional_knowledge_answered_at ="
        " now(), traditional_knowledge_answered_by_idx = $3 WHERE idx = $1",
        study_idx,
        TraditionalKnowledgeAnswer.NOT_USED,
        env.old,
    )
    assert (await _transfer(env)).status_code == 200
    kept = await env.pool.fetchrow(
        "SELECT traditional_knowledge, traditional_knowledge_answered_by_idx, created_by_idx"
        " FROM qiita.study WHERE idx = $1",
        study_idx,
    )
    assert tuple(kept) == (TraditionalKnowledgeAnswer.NOT_USED, env.old, env.old)


async def test_the_user_can_be_deleted_after_a_transfer_of_all(env):
    study_idx = await _study(env, env.old)
    await _biosample(env, env.old, study_idx)
    url = URL_ADMIN_PRINCIPAL_DELETE.format(principal_idx=env.old)
    assert (await env.client.post(url, json={"reason": "x"})).status_code == 409
    assert (await _transfer(env)).status_code == 200
    resp = await env.client.post(url, json={"reason": "x"})
    assert resp.status_code == 200, resp.text


async def test_access_follows_the_transfer(env):
    """The previous owner's token stops reading the study; the new owner's starts."""
    study_idx = await _study(env, env.old)
    url = URL_STUDY_BY_IDX.format(study_idx=study_idx)
    headers = [
        {"Authorization": f"Bearer {await _token(env, idx, Scope.STUDY_READ)}"}
        for idx in (env.old, env.new)
    ]
    before = [(await env.client.get(url, headers=h)).status_code for h in headers]
    assert (await _transfer(env)).status_code == 200
    after = [(await env.client.get(url, headers=h)).status_code for h in headers]
    assert before == [200, 403]
    assert after == [403, 200]


@pytest.mark.parametrize("deactivate", [disable_principal, retire_principal])
async def test_an_inactive_user_can_be_transferred_from_but_not_to(env, deactivate):
    study_idx = await _study(env, env.old)
    await deactivate(env.pool, env.old)
    assert (await _transfer(env)).status_code == 200
    assert (await _transfer(env, old=env.new, new=env.old)).status_code == 422
    assert await _owner(env, "study", study_idx) == env.new


async def test_the_new_owner_needs_a_complete_profile(env):
    study_idx = await _study(env, env.old)
    await env.pool.execute("UPDATE qiita.user SET phone = '' WHERE principal_idx = $1", env.new)
    assert (await _transfer(env)).status_code == 422
    assert await _owner(env, "study", study_idx) == env.old


async def test_nothing_to_move_moves_nothing_and_records_nothing(env):
    resp = await _transfer(env)
    assert resp.status_code == 200, resp.text
    assert (resp.json()["studies"], resp.json()["biosample_count"]) == ([], 0)
    assert await _events(env, AuthEventType.OWNERSHIP_TRANSFER) == []


async def test_an_admin_can_transfer_their_own(env):
    study_idx = await _study(env, env.admin)
    assert (await _transfer(env, old=env.admin)).status_code == 200
    assert await _owner(env, "study", study_idx) == env.new
    assert (await _transfer(env, old=env.new, new=env.admin)).status_code == 200
    assert await _owner(env, "study", study_idx) == env.admin


async def test_who_cannot_be_transferred_from(env):
    service = await seed_service_principal(env.pool, prefix="ot", suffix="svc")
    try:
        assert (await _transfer(env, old=service)).status_code == 404
        assert (await _transfer(env, new=service)).status_code == 422
    finally:
        await delete_auth_events(env.pool, [service])
        await env.pool.execute(
            "DELETE FROM qiita.service_account WHERE principal_idx = $1", service
        )
        await env.pool.execute("DELETE FROM qiita.principal WHERE idx = $1", service)
    assert (await _transfer(env, old=2**62)).status_code == 404
    assert (await _transfer(env, new=2**62)).status_code == 422
    assert (await _transfer(env, new=env.old)).status_code == 422


@pytest.mark.parametrize(
    "body",
    [{"study_idxs": []}, {"study_idxs": "some"}, {"study_idxs": None}, {"reason": " "}],
)
async def test_the_studies_and_a_reason_are_required(env, body):
    study_idx = await _study(env, env.old)
    assert (await _transfer(env, **{"study_idxs": "all", **body})).status_code == 422
    assert await _owner(env, "study", study_idx) == env.old


async def test_leaving_the_studies_out_is_refused(env):
    resp = await env.client.post(
        URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP.format(principal_idx=env.old),
        json={"to_principal_idx": env.new, "reason": "x"},
    )
    assert resp.status_code == 422


@pytest.mark.parametrize(
    "role, scope",
    [
        (SystemRole.USER, Scope.ADMIN_USER),
        (SystemRole.WET_LAB_ADMIN, Scope.ADMIN_USER),
        (SystemRole.SYSTEM_ADMIN, Scope.SELF_PROFILE),
    ],
)
async def test_transfer_needs_system_admin_and_its_scope(env, role, scope):
    study_idx = await _study(env, env.old)
    await env.pool.execute(
        "UPDATE qiita.principal SET system_role = $2 WHERE idx = $1", env.other, role
    )
    env.client.headers["Authorization"] = f"Bearer {await _token(env, env.other, scope)}"
    assert (await _transfer(env)).status_code == 403
    assert await _owner(env, "study", study_idx) == env.old


async def test_a_published_biosample_stays_and_is_counted(env):
    study_idx = await _study(env, env.old)
    frozen, free = await _biosample(env, env.old, study_idx), await _biosample(env, env.old)
    prep_sample_idx = await seed_sequenced_prep_sample(
        env.pool, biosample_idx=frozen, owner_idx=env.other
    )
    env.prep_samples.append(prep_sample_idx)
    await seed_prep_sample_to_study_link(
        env.pool, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=env.other
    )
    await env.pool.execute(
        "UPDATE qiita.prep_sample_to_study SET is_published = true WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )
    resp = await _transfer(env)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["biosample_count"], body["published_biosample_count"]) == (1, 1)
    assert body["remaining"] == {"biosample_owner": {"count": 1, "idxs": [frozen]}}
    assert await _owner(env, "study", study_idx) == env.new
    assert [await _owner(env, "biosample", b) for b in (frozen, free)] == [env.old, env.new]


async def _transfer_while_held(env, sql, *args, study_idxs="all"):
    """Run the transfer while another transaction holds what `sql` wrote; commit that
    once the transfer waits on it, and return the transfer's answer."""
    task = None
    async with env.pool.acquire() as conn:
        try:
            async with conn.transaction():
                await conn.execute(sql, *args)
                task = asyncio.create_task(_transfer(env, study_idxs))
                await asyncio.wait_for(until_blocked_by(env.pool, conn, task), 10)
                assert not task.done()
            return await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)


async def test_a_grant_to_the_new_owner_made_meanwhile_is_raised(env):
    """The grant's foreign key holds the study; read before it, the transfer would
    insert a second row for the new owner."""
    study_idx = await _study(env, env.old)
    resp = await _transfer_while_held(
        env,
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier)"
        " VALUES ($1, $2, 'viewer')",
        study_idx,
        env.new,
    )
    assert resp.status_code == 200, resp.text
    assert await _tiers(env, study_idx) == {env.new: "admin"}
    assert ("study_access_tier_change", env.new) in [
        e[:2] for e in await _events(env, AuthEventType.STUDY_ACCESS_TIER_CHANGE)
    ]


async def test_a_right_revoked_meanwhile_is_not_transferred(env):
    study_idx = await _study(env, env.other)
    await _grant(env, study_idx, env.old, Tier.ADMIN)
    resp = await _transfer_while_held(
        env,
        "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        env.old,
        study_idxs=[study_idx],
    )
    assert resp.status_code == 422, resp.text
    assert await _tiers(env, study_idx) == {env.other: "admin"}


async def test_a_new_owner_deleted_meanwhile_is_refused(env):
    study_idx = await _study(env, env.old)
    resp = await respond_during_principal_delete(env.pool, env.new, lambda: _transfer(env))
    assert resp.status_code == 422, resp.text
    assert await _owner(env, "study", study_idx) == env.old


async def test_a_user_deleted_meanwhile_is_not_found(env):
    resp = await respond_during_principal_delete(env.pool, env.old, lambda: _transfer(env))
    assert resp.status_code == 404, resp.text


async def test_transfer_answers_503_when_a_study_stays_locked(env, monkeypatch):
    monkeypatch.setattr(principal_delete, "_LOCK_TIMEOUT_MS", 100)
    study_idx = await _study(env, env.old)
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx)
        resp = await asyncio.wait_for(_transfer(env), 5)
    assert resp.status_code == 503, resp.text
    assert "Retry-After" in resp.headers
    assert await _owner(env, "study", study_idx) == env.old


async def test_an_admin_deleted_meanwhile_cannot_transfer(env):
    study_idx = await _study(env, env.old)
    resp = await respond_during_principal_delete(
        env.pool, env.admin, lambda: _transfer(env), actor_principal_idx=env.other
    )
    assert resp.status_code == 401, resp.text
    assert await _owner(env, "study", study_idx) == env.old

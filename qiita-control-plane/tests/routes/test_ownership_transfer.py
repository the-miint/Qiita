"""POST /api/v1/admin/principal/{idx}/transfer-ownership."""

import asyncio
import json
import secrets
from contextlib import asynccontextmanager
from types import SimpleNamespace

import asyncpg
import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ADMIN_AUDIT,
    URL_ADMIN_PRINCIPAL_DELETE,
    URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP,
    URL_BIOSAMPLE_BULK_BY_STUDY,
    URL_BIOSAMPLE_BULK_LINK_BY_STUDY,
    URL_BIOSAMPLE_BY_IDX,
    URL_BIOSAMPLE_BY_STUDY,
    URL_BIOSAMPLE_STUDY_LINK,
    URL_SEQUENCED_POOL_BY_IDX,
    URL_SEQUENCED_SAMPLE_FROM_RUN,
    URL_SEQUENCING_RUN_BY_IDX,
    URL_STUDY_ACCESS,
    URL_STUDY_ACCESS_BY_PRINCIPAL,
    URL_STUDY_BY_IDX,
)
from qiita_common.auth_constants import AuthEventType, Scope, SystemRole, TokenOrigin
from qiita_common.models import ALL_STUDIES, Platform, Tier, TraditionalKnowledgeAnswer

from qiita_control_plane import db
from qiita_control_plane.auth import guards
from qiita_control_plane.auth.ownership_transfer import transfer_ownership
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.deps import get_tx_conn_factory
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.routes import admin as admin_routes
from qiita_control_plane.routes import biosample as biosample_routes
from qiita_control_plane.testing.db_seeds import (
    disable_principal,
    fetch_export_entity_id,
    retire_biosample_to_study_link,
    retire_principal,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_sequenced_prep_sample,
    seed_service_principal,
    seed_study,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_auth_events,
    delete_idxs,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.postgres import (
    cancel_unfinished,
    until_any_blocked,
    until_blocked_by,
)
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
        pools=[],
        runs=[],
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
    await delete_idxs(postgres_pool, "sequenced_pool", ns.pools)
    await delete_idxs(postgres_pool, "sequencing_run", ns.runs)
    await teardown_principals(postgres_pool, [ns.old, ns.new, ns.other, ns.admin])


async def _token(env, principal_idx, *scopes):
    token, _ = await mint_api_token(
        env.pool, principal_idx=principal_idx, label="t", scopes=scopes, origin=TokenOrigin.CLI
    )
    return token


async def _transfer(env, study_idxs=ALL_STUDIES, *, old=None, new=None, **body):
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
        "remaining": {},
    }
    assert [await _owner(env, "study", s) for s in (owned, bare, helped, read_only)] == [
        env.new,
        env.new,
        env.other,
        env.other,
    ]
    assert await _tiers(env, owned) == {env.new: Tier.ADMIN}
    assert await _tiers(env, bare) == {env.new: Tier.ADMIN}
    assert await _tiers(env, helped) == {env.new: Tier.ADMIN, env.other: Tier.ADMIN}
    # A right below admin is not one a transfer moves.
    assert await _tiers(env, read_only) == {env.old: Tier.VIEWER, env.other: Tier.ADMIN}
    assert [await _owner(env, "biosample", b) for b in (linked, loose, foreign)] == [
        env.new,
        env.new,
        env.other,
    ]
    assert await _events(env, AuthEventType.OWNERSHIP_TRANSFER) == [
        (
            AuthEventType.OWNERSHIP_TRANSFER,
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
            AuthEventType.STUDY_ACCESS_TIER_CHANGE,
            env.new,
            {"study_idx": owned, "from": Tier.VIEWER, "to": Tier.ADMIN},
        ),
        (
            AuthEventType.STUDY_ACCESS_REVOKE,
            env.old,
            {"study_idx": owned, "access_tier": Tier.ADMIN},
        ),
        (
            AuthEventType.STUDY_ACCESS_GRANT,
            env.new,
            {"study_idx": bare, "access_tier": Tier.ADMIN},
        ),
        (
            AuthEventType.STUDY_ACCESS_GRANT,
            env.new,
            {"study_idx": helped, "access_tier": Tier.ADMIN},
        ),
        (
            AuthEventType.STUDY_ACCESS_REVOKE,
            env.old,
            {"study_idx": helped, "access_tier": Tier.ADMIN},
        ),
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
    # The study is no longer the user's to name.
    assert (await _transfer(env, [first])).status_code == 422


async def test_a_biosample_also_in_a_study_kept_is_read_but_not_linked(env):
    moved, kept, third = [await _study(env, env.old) for _ in range(3)]
    biosample_idx = await _biosample(env, env.old, moved, kept)
    assert (await _transfer(env, [moved])).status_code == 200
    assert await _owner(env, "biosample", biosample_idx) == env.new
    token = await _token(env, env.old, Scope.BIOSAMPLE_READ, Scope.BIOSAMPLE_WRITE)
    headers = {"Authorization": f"Bearer {token}"}
    read = await env.client.get(
        URL_BIOSAMPLE_BY_IDX.format(biosample_idx=biosample_idx), headers=headers
    )
    linked = await env.client.post(
        URL_BIOSAMPLE_STUDY_LINK.format(study_idx=third, biosample_idx=biosample_idx),
        headers=headers,
    )
    assert (read.status_code, linked.status_code) == (200, 403)


async def test_a_list_moves_an_admin_right_and_leaves_the_owner(env):
    helped = await _study(env, env.other)
    await _grant(env, helped, env.old, Tier.ADMIN)
    resp = await _transfer(env, [helped])
    assert resp.status_code == 200, resp.text
    assert [(s["study_idx"], s["was_owner"]) for s in resp.json()["studies"]] == [(helped, False)]
    assert await _owner(env, "study", helped) == env.other
    assert await _tiers(env, helped) == {env.new: Tier.ADMIN, env.other: Tier.ADMIN}


async def test_a_recipient_already_admin_gets_no_second_event(env):
    study_idx = await _study(env, env.old)
    await _grant(env, study_idx, env.new, Tier.ADMIN)
    assert (await _transfer(env)).status_code == 200
    assert await _tiers(env, study_idx) == {env.new: Tier.ADMIN}
    changed = await _events(
        env, AuthEventType.STUDY_ACCESS_GRANT, AuthEventType.STUDY_ACCESS_TIER_CHANGE
    )
    assert changed == []


async def test_biosamples_alone_are_moved_and_recorded(env):
    biosample_idx = await _biosample(env, env.old)
    assert (await _transfer(env)).json()["biosample_count"] == 1
    ((_, _, detail),) = await _events(env, AuthEventType.OWNERSHIP_TRANSFER)
    assert (detail["owned_study_idxs"], detail["biosample_idxs"]) == ([], [biosample_idx])


async def test_a_list_naming_a_study_not_held_moves_nothing(env):
    mine = await _study(env, env.old)
    read_only = await _study(env, env.other)
    await _grant(env, read_only, env.old, Tier.MEMBER)
    unknown = 2**62

    resp = await _transfer(env, [mine, read_only, unknown])

    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert (detail["reason"], detail["study_idxs"]) == ("study_not_held", [read_only, unknown])
    export_id = await fetch_export_entity_id(env.pool, kind=EntityKind.STUDY, entity_idx=read_only)
    assert f"{export_id}, study_idx {unknown}; nothing was moved" in detail["detail"]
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

    url = URL_STUDY_BY_IDX.format(study_idx=study_idx)
    investigator, recipient = [
        {"Authorization": f"Bearer {await _token(env, i, Scope.STUDY_READ, Scope.STUDY_WRITE)}"}
        for i in (env.old, env.new)
    ]
    # Being the investigator grants no access.
    assert (await env.client.get(url, headers=investigator)).status_code == 403
    etag = (await env.client.get(url, headers=recipient)).headers["ETag"]
    cleared = await env.client.patch(
        url, headers={**recipient, "If-Match": etag}, json={"principal_investigator_idx": None}
    )
    assert cleared.status_code == 200, cleared.text
    assert (await _transfer(env)).json()["remaining"] == {}


async def test_what_the_user_created_and_answered_stays(env):
    study_idx = await _study(env, env.old)
    biosample_idx = await _biosample(env, env.old, study_idx)
    prep_sample_idx = await seed_sequenced_prep_sample(
        env.pool, biosample_idx=biosample_idx, owner_idx=env.old
    )
    env.prep_samples.append(prep_sample_idx)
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
    assert await _owner(env, "prep_sample", prep_sample_idx) == env.old
    assert env.old == await env.pool.fetchval(
        "SELECT created_by_idx FROM qiita.biosample WHERE idx = $1", biosample_idx
    )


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


async def test_the_recipient_needs_a_complete_profile(env):
    study_idx = await _study(env, env.old)
    await env.pool.execute("UPDATE qiita.user SET phone = '' WHERE principal_idx = $1", env.new)
    assert (await _transfer(env)).status_code == 422
    assert await _owner(env, "study", study_idx) == env.old


async def test_nothing_to_move_moves_nothing_and_records_nothing(env):
    resp = await _transfer(env)
    assert resp.status_code == 200, resp.text
    assert (resp.json()["studies"], resp.json()["biosample_count"]) == ([], 0)
    assert await _events(env, AuthEventType.OWNERSHIP_TRANSFER) == []


@pytest.mark.parametrize("listed, again", [(True, 422), (False, 200)], ids=["list", "all"])
async def test_a_transfer_sent_again_moves_nothing_twice(env, listed, again):
    """As `qiita-admin` says to an admin who does not know whether the first was committed."""
    study_idx = await _study(env, env.old)
    await _biosample(env, env.old, study_idx)
    study_idxs = [study_idx] if listed else ALL_STUDIES
    answers = [await _transfer(env, study_idxs) for _ in range(2)]
    assert [r.status_code for r in answers] == [200, again], answers[1].text
    if not listed:
        assert (answers[1].json()["studies"], answers[1].json()["biosample_count"]) == ([], 0)
    assert len(await _events(env, AuthEventType.OWNERSHIP_TRANSFER)) == 1


async def test_the_audit_query_finds_the_transfer_and_needs_its_scope(env):
    """The query that `qiita-admin` prints when a transfer's outcome is unknown."""
    await _study(env, env.old)
    assert (await _transfer(env)).status_code == 200
    query = {"event_type": AuthEventType.OWNERSHIP_TRANSFER, "principal_idx": env.old}
    answers = {}
    for scope in (Scope.ADMIN_USER, Scope.ADMIN_AUDIT_READ):
        headers = {"Authorization": f"Bearer {await _token(env, env.admin, scope)}"}
        answers[scope] = await env.client.get(URL_ADMIN_AUDIT, params=query, headers=headers)
    refused, found = answers.values()
    assert (refused.status_code, Scope.ADMIN_AUDIT_READ in refused.text) == (403, True)
    assert [e["detail"]["to_principal_idx"] for e in found.json()] == [env.new]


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
    "role, scope, missing",
    [
        (SystemRole.USER, Scope.ADMIN_USER, SystemRole.SYSTEM_ADMIN),
        (SystemRole.WET_LAB_ADMIN, Scope.ADMIN_USER, SystemRole.SYSTEM_ADMIN),
        (SystemRole.SYSTEM_ADMIN, Scope.SELF_PROFILE, Scope.ADMIN_USER),
    ],
)
async def test_transfer_needs_system_admin_and_its_scope(env, role, scope, missing):
    study_idx = await _study(env, env.old)
    await env.pool.execute(
        "UPDATE qiita.principal SET system_role = $2 WHERE idx = $1", env.other, role
    )
    env.client.headers["Authorization"] = f"Bearer {await _token(env, env.other, scope)}"
    resp = await _transfer(env)
    assert resp.status_code == 403
    assert missing in resp.json()["detail"]
    assert await _owner(env, "study", study_idx) == env.old


async def _respond_while_held(env, hold, request, *, once_waiting=None):
    """Start `request` while another transaction holds what `hold(conn)` wrote or
    locked. Once the request waits on it, run `once_waiting(conn)` if given, commit, and
    return what the request answered. Fails if the request never waits."""
    task = None
    async with env.pool.acquire() as conn:
        try:
            async with conn.transaction():
                await hold(conn)
                task = asyncio.create_task(request())
                await asyncio.wait_for(until_blocked_by(env.pool, conn, task), 10)
                assert not task.done(), "the request ended without waiting"
                if once_waiting is not None:
                    await once_waiting(conn)
            return await asyncio.wait_for(task, 10)
        finally:
            await cancel_unfinished(task)


async def _transfer_while_held(env, sql, *args, study_idxs=ALL_STUDIES):
    """The answer of a transfer that waited for a transaction that ran `sql`."""
    return await _respond_while_held(
        env, lambda conn: conn.execute(sql, *args), lambda: _transfer(env, study_idxs)
    )


async def test_a_grant_to_the_recipient_made_meanwhile_becomes_admin(env):
    """The grant holds its study until it commits. A transfer that read the access rows
    before then would record a grant where the recipient's tier was raised."""
    study_idx = await _study(env, env.old)
    resp = await _transfer_while_held(
        env,
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier)"
        " VALUES ($1, $2, $3::qiita.tier)",
        study_idx,
        env.new,
        Tier.VIEWER.value,
    )
    assert resp.status_code == 200, resp.text
    assert await _tiers(env, study_idx) == {env.new: Tier.ADMIN}
    assert (AuthEventType.STUDY_ACCESS_TIER_CHANGE, env.new) in [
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
    assert await _tiers(env, study_idx) == {env.other: Tier.ADMIN}


async def test_a_right_lowered_meanwhile_is_not_transferred(env):
    study_idx = await _study(env, env.other)
    await _grant(env, study_idx, env.old, Tier.ADMIN)
    resp = await _transfer_while_held(
        env,
        "UPDATE qiita.study_access SET access_tier = $3::qiita.tier"
        " WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        env.old,
        Tier.VIEWER.value,
        study_idxs=[study_idx],
    )
    assert resp.status_code == 422, resp.text
    assert await _tiers(env, study_idx) == {env.other: Tier.ADMIN, env.old: Tier.VIEWER}


async def test_a_study_the_user_only_reads_is_not_waited_for(env):
    read_only = await _study(env, env.other)
    await _grant(env, read_only, env.old, Tier.VIEWER)
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", read_only)
        resp = await asyncio.wait_for(_transfer(env), 5)
    assert resp.status_code == 200, resp.text


async def test_a_study_created_meanwhile_is_not_moved(env):
    async with env.pool.acquire() as conn, conn.transaction():
        study_idx = await seed_study(conn, owner_idx=env.old, title="ot-meanwhile")
        env.studies.append(study_idx)
        resp = await asyncio.wait_for(_transfer(env), 5)
    assert (resp.status_code, resp.json()["studies"]) == (200, [])
    assert await _owner(env, "study", study_idx) == env.old


async def _respond_during_transfer(env, study_idxs, request):
    """The answer of a request that waited for a transfer from `old` to `new`."""
    return await _respond_while_held(
        env,
        lambda conn: transfer_ownership(
            conn,
            from_idx=env.old,
            to_idx=env.new,
            study_idxs=study_idxs,
            actor_principal_idx=env.admin,
            reason="test",
        ),
        request,
    )


@pytest.mark.parametrize(
    "with_study, listed, again",
    [(True, True, 422), (True, False, 200), (False, False, 200)],
    ids=["list", "all", "all, a biosample alone"],
)
async def test_a_transfer_that_waits_for_another_moves_nothing_twice(
    env, with_study, listed, again
):
    study_idxs = [await _study(env, env.old)] if with_study else []
    biosample_idx = await _biosample(env, env.old, *study_idxs)
    named = study_idxs if listed else ALL_STUDIES
    resp = await _respond_during_transfer(env, named, lambda: _transfer(env, named))
    assert resp.status_code == again, resp.text
    if not listed:
        assert (resp.json()["studies"], resp.json()["biosample_count"]) == ([], 0)
    assert await _owner(env, "biosample", biosample_idx) == env.new
    assert len(await _events(env, AuthEventType.OWNERSHIP_TRANSFER)) == 1


_ACCESS_CHANGES = pytest.mark.parametrize("change", ["grant", "tier change", "revoke"])


async def _access_request(env, study_idx, change):
    """A request by `old` to grant themselves admin, or to change or revoke the viewer
    row that `other` holds."""
    await _grant(env, study_idx, env.other, Tier.VIEWER)
    email = await env.pool.fetchval(
        "SELECT email FROM qiita.user WHERE principal_idx = $1", env.old
    )
    row_url = URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=study_idx, principal_idx=env.other)
    method, url, body = {
        "grant": (
            "POST",
            URL_STUDY_ACCESS.format(study_idx=study_idx),
            {"email": email, "access_tier": Tier.ADMIN},
        ),
        "tier change": ("PATCH", row_url, {"access_tier": Tier.MEMBER}),
        "revoke": ("DELETE", row_url, None),
    }[change]
    headers = {"Authorization": f"Bearer {await _token(env, env.old, Scope.STUDY_WRITE)}"}
    return lambda: env.client.request(method, url, headers=headers, json=body)


@pytest.mark.parametrize("with_row", [True, False], ids=["with a row", "owner without a row"])
@_ACCESS_CHANGES
async def test_the_user_cannot_change_access_meanwhile(env, change, with_row):
    study_idx = await _study(env, env.old, with_row=with_row)
    request = await _access_request(env, study_idx, change)
    resp = await _respond_during_transfer(env, [study_idx], request)
    assert resp.status_code == 403, resp.text
    assert await _tiers(env, study_idx) == {env.new: Tier.ADMIN, env.other: Tier.VIEWER}


@_ACCESS_CHANGES
async def test_an_access_change_waits_for_the_study_before_the_callers_row(env, change):
    """A transaction that holds the study, as a transfer does first, can still lock the
    caller's row. A request that locked its row first would deadlock with it."""
    study_idx = await _study(env, env.old)
    resp = await _respond_while_held(
        env,
        lambda conn: conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx),
        await _access_request(env, study_idx, change),
        once_waiting=lambda conn: conn.execute(
            "SELECT 1 FROM qiita.study_access"
            " WHERE study_idx = $1 AND principal_idx = $2 FOR UPDATE NOWAIT",
            study_idx,
            env.old,
        ),
    )
    # The user already has the `admin` row that the grant would add.
    assert resp.status_code == {"grant": 409}.get(change, 200), resp.text


async def _link_request(env, study_idx, biosample_idx, *, bulk):
    """A request by `old` to link the biosample into the study."""
    headers = {"Authorization": f"Bearer {await _token(env, env.old, Scope.BIOSAMPLE_WRITE)}"}
    if not bulk:
        url = URL_BIOSAMPLE_STUDY_LINK.format(study_idx=study_idx, biosample_idx=biosample_idx)
        return lambda: env.client.post(url, headers=headers)
    url = URL_BIOSAMPLE_BULK_LINK_BY_STUDY.format(study_idx=study_idx)
    export_id = await fetch_export_entity_id(
        env.pool, kind=EntityKind.BIOSAMPLE, entity_idx=biosample_idx
    )
    body = {"key": "export_entity_id", "values": [export_id]}
    return lambda: env.client.post(url, headers=headers, json=body)


async def _link_new_request(env, study_idx, *, bulk):
    return await _link_request(env, study_idx, await _biosample(env, env.old), bulk=bulk)


_SINGLE_AND_BULK = pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])


@_SINGLE_AND_BULK
async def test_the_user_cannot_link_a_biosample_into_the_study_meanwhile(env, bulk):
    """The biosample is in no study, so the transfer of a list leaves it with the user:
    only their access to the study refuses the link."""
    study_idx = await _study(env, env.old)
    biosample_idx = await _biosample(env, env.old)
    request = await _link_request(env, study_idx, biosample_idx, bulk=bulk)
    resp = await _respond_during_transfer(env, [study_idx], request)
    assert resp.status_code == 403, resp.text
    assert await _owner(env, "biosample", biosample_idx) == env.old
    assert not await env.pool.fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
    )


@_SINGLE_AND_BULK
async def test_a_biosample_link_waits_for_the_study_before_the_biosample(env, bulk):
    """A transaction that holds the study, as a transfer does first, can still change
    the biosample. A link that locked the biosample first would deadlock with it."""
    study_idx = await _study(env, env.old)
    biosample_idx = await _biosample(env, env.old)
    resp = await _respond_while_held(
        env,
        lambda conn: conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx),
        await _link_request(env, study_idx, biosample_idx, bulk=bulk),
        once_waiting=lambda conn: conn.execute(
            "SELECT 1 FROM qiita.biosample WHERE idx = $1 FOR UPDATE NOWAIT", biosample_idx
        ),
    )
    assert resp.status_code == 201, resp.text


async def _import_request(env, study_idx, *, bulk, by=None):
    """A request by `by`, or `old`, to create a biosample of `old`'s in the study."""
    token = await _token(env, env.old if by is None else by, Scope.BIOSAMPLE_WRITE)
    headers = {"Authorization": f"Bearer {token}"}
    row = {
        "owner_idx": env.old,
        "owner_biosample_id_field_name": f"id-{secrets.token_hex(4)}",
        "owner_biosample_id_value": "X",
    }
    if not bulk:
        url = URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx)
        return lambda: env.client.post(url, headers=headers, json=row)
    url = URL_BIOSAMPLE_BULK_BY_STUDY.format(study_idx=study_idx)
    body = {"rows": [row], "columns": []}
    # The id field is new to the study, which the first request reports for approval.
    preview = await env.client.post(url, headers=headers, json=body)
    assert preview.status_code == 409, preview.text
    body["approval_code"] = preview.json()["detail"]["approval_code"]
    return lambda: env.client.post(url, headers=headers, json=body)


@_SINGLE_AND_BULK
@pytest.mark.parametrize("with_row", [True, False], ids=["with a row", "owner without a row"])
async def test_an_import_that_waits_for_the_transfer_is_refused(env, bulk, with_row):
    study_idx = await _study(env, env.old, with_row=with_row)
    request = await _import_request(env, study_idx, bulk=bulk)
    resp = await _respond_during_transfer(env, [study_idx], request)
    assert resp.status_code == 403, resp.text
    assert not await env.pool.fetchval(
        "SELECT count(*) FROM qiita.biosample WHERE owner_idx = $1", env.old
    )


@_SINGLE_AND_BULK
async def test_an_import_that_holds_the_study_first_is_waited_for_and_moved(env, bulk, monkeypatch):
    """The import is paused after it holds the study and before it writes; the transfer
    starts, waits for it, and moves the biosample it then creates."""
    study_idx = await _study(env, env.old)
    request = await _import_request(env, study_idx, bulk=bulk)
    held, resume = asyncio.Event(), asyncio.Event()
    hold = biosample_routes.hold_study_as_admin

    async def hold_then_pause(*args, **kwargs):
        tiers = await hold(*args, **kwargs)
        held.set()
        await resume.wait()
        return tiers

    monkeypatch.setattr(biosample_routes, "hold_study_as_admin", hold_then_pause)
    importing = asyncio.create_task(request())
    transferring = None
    try:
        await asyncio.wait_for(held.wait(), 10)
        transferring = asyncio.create_task(_transfer(env, [study_idx]))
        await asyncio.wait_for(until_any_blocked(env.pool, transferring), 10)
        assert not transferring.done(), "the transfer did not wait for the import"
        resume.set()
        imported = await asyncio.wait_for(importing, 10)
        transferred = await asyncio.wait_for(transferring, 10)
    finally:
        await cancel_unfinished(importing, transferring)
    assert imported.status_code == 201, imported.text
    created = imported.json()["results"][0] if bulk else imported.json()
    env.biosamples.append(created["biosample_idx"])
    assert (transferred.status_code, transferred.json()["biosample_count"]) == (200, 1)
    assert await _owner(env, "biosample", created["biosample_idx"]) == env.new


@_SINGLE_AND_BULK
@pytest.mark.parametrize("link", [False, True], ids=["import", "link"])
async def test_an_import_or_link_into_a_study_deleted_meanwhile_is_404(env, link, bulk):
    study_idx = await _study(env, env.old, with_row=False)

    async def delete_study(conn):
        await conn.execute("DELETE FROM qiita.exported_entity WHERE study_idx = $1", study_idx)
        await conn.execute("DELETE FROM qiita.study WHERE idx = $1", study_idx)

    make_request = _link_new_request if link else _import_request
    request = await make_request(env, study_idx, bulk=bulk)
    resp = await _respond_while_held(env, delete_study, request)
    assert resp.status_code == 404, resp.text


@_SINGLE_AND_BULK
async def test_an_import_by_another_admin_can_still_name_the_user_as_owner(env, bulk):
    """Their access is not what the transfer moved, so the import that waited for it
    goes on, and the biosample it creates is the user's."""
    study_idx = await _study(env, env.old)
    await _grant(env, study_idx, env.other, Tier.ADMIN)
    request = await _import_request(env, study_idx, bulk=bulk, by=env.other)
    resp = await _respond_during_transfer(env, [study_idx], request)
    assert resp.status_code == 201, resp.text
    created = resp.json()["results"][0] if bulk else resp.json()
    env.biosamples.append(created["biosample_idx"])
    assert await _owner(env, "biosample", created["biosample_idx"]) == env.old


async def _create_request(env, primary_idx, *secondary_idxs, linked=None):
    """A request by `old` to create a sequenced_sample in the studies. Its biosample is
    in those that `linked` lists, or in all of them."""
    linked = [primary_idx, *secondary_idxs] if linked is None else linked
    run_idx, pool_idx = await _run_and_pool(env)
    headers = {"Authorization": f"Bearer {await _token(env, env.old, Scope.PREP_SAMPLE_WRITE)}"}
    url = URL_SEQUENCED_SAMPLE_FROM_RUN.format(
        sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
    )
    body = {
        "biosample_idx": await _biosample(env, env.other, *linked),
        "prep_protocol_idx": await env.pool.fetchval("SELECT min(idx) FROM qiita.prep_protocol"),
        "owner_idx": env.old,
        "sequenced_pool_item_id": "item",
        "primary_study_idx": primary_idx,
        "secondary_study_idxs": secondary_idxs,
    }
    return lambda: env.client.post(url, headers=headers, json=body)


async def test_a_sequenced_sample_create_waits_for_the_study(env):
    """It holds its studies before it checks the caller's access and reads their tiers."""
    study_idx, kept = await _study(env, env.old), await _study(env, env.old)
    request = await _create_request(env, kept, study_idx)
    resp = await _respond_during_transfer(env, [study_idx], request)
    assert resp.status_code == 403, resp.text


async def _respond_when_access_changes(env, monkeypatch, study_idx, request, *, to, when):
    """The answer of a request of `old`'s when another admin sets their tier on the study,
    or revokes it (None), just before or just after the request reads it."""
    read_tiers = guards.caller_metadata_tiers

    async def change():
        await env.pool.execute(
            "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
            study_idx,
            env.old,
        )
        if to is not None:
            await _grant(env, study_idx, env.old, to)

    async def read_around_the_change(*args):
        if when == "before":
            await change()
        tiers = await read_tiers(*args)
        if when == "after":
            await change()
        return tiers

    monkeypatch.setattr(guards, "caller_metadata_tiers", read_around_the_change)
    return await request()


@pytest.mark.parametrize("when, status", [("before", 403), ("after", 201)])
@pytest.mark.parametrize("to", [None, Tier.MEMBER], ids=["revoke", "tier change"])
@pytest.mark.parametrize("kind", ["import", "bulk import", "sequenced_sample create"])
async def test_access_lost_during_an_import_is_403_or_too_late(
    env, monkeypatch, kind, to, when, status
):
    """The study lock does not hold off another admin's revoke or tier change."""
    study_idx = await _study(env, env.other)
    await _grant(env, study_idx, env.old, Tier.ADMIN)
    if kind == "sequenced_sample create":
        request = await _create_request(env, study_idx)
    else:
        request = await _import_request(env, study_idx, bulk=kind == "bulk import")
    resp = await _respond_when_access_changes(
        env, monkeypatch, study_idx, request, to=to, when=when
    )
    assert resp.status_code == status, resp.text
    if status == 201:
        created = resp.json()["results"][0] if kind == "bulk import" else resp.json()
        for key, made in (("prep_sample_idx", env.prep_samples), ("biosample_idx", env.biosamples)):
            made.extend([created[key]] if key in created else [])


@pytest.mark.parametrize("as_primary", [True, False], ids=["primary", "secondary"])
async def test_a_create_naming_a_study_that_does_not_exist_is_422(env, as_primary):
    study_idx, missing_idx = await _study(env, env.old), 2**40
    named = [missing_idx, study_idx] if as_primary else [study_idx, missing_idx]
    request = await _create_request(env, *named, linked=[study_idx])
    resp = await request()
    assert resp.status_code == 422, resp.text
    # The refusal of a study without a link to the biosample also names the study.
    assert resp.json()["detail"] == f"study_idx {missing_idx} does not reference an existing study"


async def test_the_wait_for_several_studies_is_bounded_as_a_whole(env, monkeypatch):
    """Each of the two waits is shorter than the bound, and both together are longer."""
    monkeypatch.setattr(db, "LOCK_WAIT_TIMEOUT_MS", 1_000)
    low, high = await _study(env, env.old), await _study(env, env.old)
    request = await _create_request(env, low, high)
    lock = "SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE"
    task = None
    try:
        async with env.pool.acquire() as last, last.transaction():
            await last.execute(lock, high)
            async with env.pool.acquire() as first, first.transaction():
                await first.execute(lock, low)
                task = asyncio.create_task(request())
                await asyncio.wait_for(until_blocked_by(env.pool, first, task), 10)
                await asyncio.sleep(0.7)
            await asyncio.sleep(0.7)
        resp = await asyncio.wait_for(task, 10)
    finally:
        await cancel_unfinished(task)
    assert resp.status_code == 503, resp.text


async def test_a_member_made_admin_during_a_create_is_403(env, monkeypatch):
    """The create has no access check before its transaction, so a member gets that far."""
    study_idx = await _study(env, env.other)
    await _grant(env, study_idx, env.old, Tier.MEMBER)
    request = await _create_request(env, study_idx)
    resp = await _respond_when_access_changes(
        env, monkeypatch, study_idx, request, to=Tier.ADMIN, when="after"
    )
    assert resp.status_code == 403, resp.text


@pytest.mark.parametrize(
    "make_request",
    [
        lambda env, study_idx: _import_request(env, study_idx, bulk=False),
        lambda env, study_idx: _import_request(env, study_idx, bulk=True),
        lambda env, study_idx: _link_new_request(env, study_idx, bulk=False),
        lambda env, study_idx: _link_new_request(env, study_idx, bulk=True),
        lambda env, study_idx: _create_request(env, study_idx),
        lambda env, study_idx: _access_request(env, study_idx, "grant"),
        lambda env, study_idx: _access_request(env, study_idx, "tier change"),
        lambda env, study_idx: _access_request(env, study_idx, "revoke"),
    ],
    ids=[
        "import",
        "bulk import",
        "link",
        "bulk link",
        "sequenced_sample create",
        "grant",
        "tier change",
        "revoke",
    ],
)
async def test_a_study_held_too_long_answers_503(env, monkeypatch, make_request):
    monkeypatch.setattr(db, "LOCK_WAIT_TIMEOUT_MS", 500)
    study_idx = await _study(env, env.old)
    request = await make_request(env, study_idx)
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx)
        resp = await asyncio.wait_for(request(), 20)
    assert (resp.status_code, "Retry-After" in resp.headers) == (503, True), resp.text


async def _place_after(env, table, low, high):
    """Rewrite the row `low`, which `old` owns, until it lies after the row `high`, so
    that a scan of the table, or of the owner index (equal keys are in ctid order),
    meets `high` first. An UPDATE may reuse space before it, hence the loop."""
    for _ in range(100):
        if await env.pool.fetchval(
            f"SELECT (SELECT ctid FROM qiita.{table} WHERE idx = $1)"
            f"     > (SELECT ctid FROM qiita.{table} WHERE idx = $2)",
            low,
            high,
        ):
            return
        for owner_idx in (env.other, env.old):
            await env.pool.execute(
                f"UPDATE qiita.{table} SET owner_idx = $2 WHERE idx = $1", low, owner_idx
            )
    pytest.fail("the lower row never came to lie after the higher one")


async def _respond_while_low_held(env, table, low, high, request):
    """The answer of a request that waited for `low`, and had not locked `high`."""
    await _place_after(env, table, low, high)
    lock = f"SELECT 1 FROM qiita.{table} WHERE idx = $1 FOR UPDATE NOWAIT"
    return await _respond_while_held(
        env,
        lambda conn: conn.execute(lock, low),
        request,
        once_waiting=lambda conn: conn.execute(lock, high),
    )


async def test_biosamples_are_locked_in_idx_order(env):
    low, high = await _biosample(env, env.old), await _biosample(env, env.old)
    resp = await _respond_while_low_held(env, "biosample", low, high, lambda: _transfer(env))
    assert (resp.status_code, resp.json()["biosample_count"]) == (200, 2)


async def test_studies_are_locked_in_idx_order(env):
    low, high = await _study(env, env.old), await _study(env, env.old)
    resp = await _respond_while_low_held(env, "study", low, high, lambda: _transfer(env))
    assert (resp.status_code, len(resp.json()["studies"])) == (200, 2)


async def test_a_sequenced_sample_create_locks_its_studies_in_idx_order(env):
    low, high = await _study(env, env.old), await _study(env, env.old)
    request = await _create_request(env, high, low)
    resp = await _respond_while_low_held(env, "study", low, high, request)
    assert resp.status_code == 201, resp.text
    env.prep_samples.append(resp.json()["prep_sample_idx"])


async def _run_and_pool(env):
    """A sequencing run and a pool of it, both created by `old`."""
    run_idx = await env.pool.fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, $2::qiita.platform, $3) RETURNING idx",
        f"ot-{secrets.token_hex(4)}",
        Platform.ILLUMINA.value,
        env.old,
    )
    pool_idx = await env.pool.fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        env.old,
    )
    env.runs.append(run_idx)
    env.pools.append(pool_idx)
    return run_idx, pool_idx


async def test_what_creating_a_run_and_a_pool_allows_stays(env):
    """A run's creator reads the run and its pools. A pool's creator may submit jobs on
    it without access to its studies, so its `created_by_idx` has to stay."""
    run_idx, pool_idx = await _run_and_pool(env)
    await _study(env, env.old)
    assert (await _transfer(env)).status_code == 200
    urls = [
        URL_SEQUENCING_RUN_BY_IDX.format(sequencing_run_idx=run_idx),
        URL_SEQUENCED_POOL_BY_IDX.format(sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx),
    ]
    answers = []
    for principal_idx in (env.old, env.new):
        token = await _token(env, principal_idx, Scope.PREP_SAMPLE_READ)
        headers = {"Authorization": f"Bearer {token}"}
        answers.append([(await env.client.get(u, headers=headers)).status_code for u in urls])
    assert answers == [[200, 200], [403, 403]]
    assert env.old == await env.pool.fetchval(
        "SELECT created_by_idx FROM qiita.sequenced_pool WHERE idx = $1", pool_idx
    )


async def test_transfer_requires_a_transaction(env):
    async with env.pool.acquire() as conn:
        with pytest.raises(RuntimeError, match="transaction"):
            await transfer_ownership(
                conn,
                from_idx=env.old,
                to_idx=env.new,
                study_idxs=ALL_STUDIES,
                actor_principal_idx=env.admin,
                reason="x",
            )


async def test_a_transfer_to_the_same_user_changes_nothing(env):
    study_idx = await _study(env, env.old)
    async with env.pool.acquire() as conn, conn.transaction():
        with pytest.raises(HTTPException) as exc:
            await transfer_ownership(
                conn,
                from_idx=env.old,
                to_idx=env.old,
                study_idxs=ALL_STUDIES,
                actor_principal_idx=env.admin,
                reason="x",
            )
    assert exc.value.status_code == 422
    assert await _tiers(env, study_idx) == {env.old: Tier.ADMIN}


async def test_a_transfer_to_the_same_user_does_not_wait_for_them(env, monkeypatch):
    monkeypatch.setattr(db, "LOCK_WAIT_TIMEOUT_MS", 100)
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1::bigint)", env.old)
        resp = await asyncio.wait_for(_transfer(env, new=env.old), 5)
    assert resp.status_code == 422, resp.text


async def test_a_recipient_deleted_meanwhile_is_refused(env):
    study_idx = await _study(env, env.old)
    resp = await respond_during_principal_delete(env.pool, env.new, lambda: _transfer(env))
    assert resp.status_code == 422, resp.text
    assert await _owner(env, "study", study_idx) == env.old


async def test_a_user_deleted_meanwhile_is_not_found(env):
    resp = await respond_during_principal_delete(env.pool, env.old, lambda: _transfer(env))
    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("held", ["study", "account"])
async def test_transfer_answers_503_when_a_lock_is_not_released(env, monkeypatch, held):
    monkeypatch.setattr(db, "LOCK_WAIT_TIMEOUT_MS", 100)
    study_idx = await _study(env, env.old)
    sql, idx = {
        "study": ("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx),
        "account": ("SELECT pg_advisory_xact_lock($1::bigint)", env.new),
    }[held]
    async with env.pool.acquire() as conn, conn.transaction():
        await conn.execute(sql, idx)
        resp = await asyncio.wait_for(_transfer(env), 5)
    assert resp.status_code == 503, resp.text
    assert "Retry-After" in resp.headers
    assert await _owner(env, "study", study_idx) == env.old


async def test_a_transfer_that_outlasts_the_command_timeout_answers_503(
    env, monkeypatch, postgres_url
):
    """A transfer that waits for several studies in turn can reach it
    (`db.bound_lock_waits`). Here it is shorter than the lock timeout, so that one wait
    does."""
    from qiita_control_plane.main import app

    study_idx = await _study(env, env.old)
    short_pool = await db.get_pool(postgres_url, command_timeout=0.5)
    monkeypatch.setattr(app.state, "pool", short_pool)
    try:
        async with env.pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT 1 FROM qiita.study WHERE idx = $1 FOR UPDATE", study_idx)
            resp = await asyncio.wait_for(_transfer(env), 5)
    finally:
        await short_pool.close()
    assert (resp.status_code, "Retry-After" in resp.headers) == (503, True), resp.text
    assert "name the studies, a few at a time" in resp.json()["detail"]
    assert await _owner(env, "study", study_idx) == env.old


@pytest.mark.parametrize(
    "exc, at, status",
    [
        (TimeoutError, "hold", 503),
        (TimeoutError, "body", 503),
        (asyncpg.QueryCanceledError, "body", 503),
        (asyncpg.LockNotAvailableError, "body", 503),
        (asyncpg.DeadlockDetectedError, "body", 503),
        (asyncpg.UniqueViolationError, "body", None),
        (TimeoutError, "commit", None),
    ],
)
async def test_what_a_principal_change_answers_503_for(monkeypatch, exc, at, status):
    """Not for a COMMIT that timed out: it can have been applied, and the answer says
    that nothing was changed."""

    def fail_at(step):
        if step == at:
            raise exc("probe")

    async def hold(*args):
        fail_at("hold")

    @asynccontextmanager
    async def tx():
        yield None
        fail_at("commit")

    monkeypatch.setattr(admin_routes, "hold_acting_admin", hold)
    with pytest.raises(HTTPException if status else exc) as raised:
        async with admin_routes._principal_change_tx(tx, None, if_repeated="; REMEDY"):
            fail_at("body")
    if status:
        assert raised.value.status_code == status
        assert raised.value.detail.endswith("nothing was changed, retry shortly; REMEDY")


async def test_a_transfer_whose_commit_times_out_is_not_answered_as_nothing_changed(
    env, monkeypatch
):
    """The COMMIT is applied here before the timeout is raised."""
    from qiita_control_plane.main import app

    @asynccontextmanager
    async def commit_then_time_out():
        async with env.pool.acquire() as conn:
            async with conn.transaction():
                yield conn
            raise TimeoutError

    monkeypatch.setitem(app.dependency_overrides, get_tx_conn_factory, lambda: commit_then_time_out)
    study_idx = await _study(env, env.old)
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(
        transport=transport, base_url="http://test", headers=env.client.headers
    ) as client:
        monkeypatch.setattr(env, "client", client)
        resp = await _transfer(env)
    assert resp.status_code == 500, resp.text
    assert await _owner(env, "study", study_idx) == env.new


async def test_an_admin_deleted_meanwhile_cannot_transfer(env):
    study_idx = await _study(env, env.old)
    resp = await respond_during_principal_delete(
        env.pool, env.admin, lambda: _transfer(env), actor_principal_idx=env.other
    )
    assert resp.status_code == 401, resp.text
    assert await _owner(env, "study", study_idx) == env.old

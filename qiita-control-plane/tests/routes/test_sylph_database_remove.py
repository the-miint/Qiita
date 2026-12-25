"""`DELETE /reference/{idx}/sylph-database/{idx}`: an older database is removed with
its file, the current one and one an unfinished ticket reads are refused, and an
orchestrator that cannot delete the file, or none at all, leaves the row in place
(`repositories.sylph_index.delete_sylph_database`). The krepp remove route does not
touch a sylph database."""

import json
import secrets
import uuid

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.actions import SYLPH_PROFILE_ACTION_ID
from qiita_common.api_paths import URL_REFERENCE_INDEX_REMOVE, URL_REFERENCE_SYLPH_DATABASE_BY_IDX
from qiita_common.models import INDEX_TYPE_SYLPH, ReferenceStatus
from qiita_common.sylph_constants import (
    SYLPH_BUILD_TICKET_PARAM,
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from qiita_control_plane.repositories.processing import mint_processing

pytestmark = pytest.mark.db


class _Orchestrator:
    """Records the sylph purges asked of it, or fails them."""

    def __init__(self) -> None:
        self.purged: list[tuple[int, int]] = []
        self.fail = False

    async def purge_sylph_database(self, reference_idx: int, build_ticket_idx: int):
        if self.fail:
            raise httpx.ConnectError("orchestrator down")
        self.purged.append((reference_idx, build_ticket_idx))


@pytest_asyncio.fixture
async def world(postgres_pool, human_admin_session):
    """An admin client, a fake orchestrator, and an active reference with two sylph
    databases: `older` (build ticket 10) and `current` (build ticket 20)."""
    from qiita_control_plane.main import app

    pool = postgres_pool
    principal_idx = human_admin_session["principal_idx"]
    reference_idx = await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"sylph-remove-{uuid.uuid4()}",
        principal_idx,
        ReferenceStatus.ACTIVE.value,
    )

    async def database(build_ticket: int) -> int:
        return await pool.fetchval(
            "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
            " VALUES ($1, $2, $3, $4::jsonb) RETURNING reference_index_idx",
            reference_idx,
            INDEX_TYPE_SYLPH,
            f"/derived/references/{reference_idx}/sylph/{build_ticket}.syl2db",
            json.dumps(
                {
                    SYLPH_PARAM_K: SYLPH_PROFILE_K,
                    SYLPH_PARAM_C: SYLPH_PROFILE_C,
                    SYLPH_BUILD_TICKET_PARAM: build_ticket,
                }
            ),
        )

    older, current = await database(10), await database(20)
    orchestrator = _Orchestrator()
    saved_backend = getattr(app.state, "compute_backend_client", None)
    app.state.pool = pool
    app.state.compute_backend_client = orchestrator
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {human_admin_session['token']}"},
        ) as client:
            yield {
                "pool": pool,
                "client": client,
                "orchestrator": orchestrator,
                "reference_idx": reference_idx,
                "older": older,
                "current": current,
                "principal_idx": principal_idx,
            }
    finally:
        app.state.compute_backend_client = saved_backend
        await pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )
        await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


def _url(w, build: int, reference_idx: int | None = None) -> str:
    return URL_REFERENCE_SYLPH_DATABASE_BY_IDX.format(
        reference_idx=reference_idx or w["reference_idx"], reference_index_idx=build
    )


async def _row(w, build: int):
    return await w["pool"].fetchval(
        "SELECT 1 FROM qiita.reference_index WHERE reference_index_idx = $1", build
    )


async def test_an_older_database_is_removed_with_its_file(world):
    w = world
    resp = await w["client"].delete(_url(w, w["older"]))
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "reference_idx": w["reference_idx"],
        "reference_index_idx": w["older"],
        "fs_path": f"/derived/references/{w['reference_idx']}/sylph/10.syl2db",
    }
    assert await _row(w, w["older"]) is None
    assert w["orchestrator"].purged == [(w["reference_idx"], 10)]


async def test_the_current_database_is_refused(world):
    w = world
    resp = await w["client"].delete(_url(w, w["current"]))
    assert resp.status_code == 409, resp.text
    assert "current database" in resp.json()["detail"]
    assert await _row(w, w["current"]) == 1
    assert w["orchestrator"].purged == []


async def _ticket(
    w,
    *,
    state: str,
    names_database: bool,
    reap_pending: bool = False,
    action_id: str = SYLPH_PROFILE_ACTION_ID,
    reference_value: object = None,
) -> int:
    """A ticket of `action_id` under a version of its own: with a processing naming
    `older` when `names_database`, else unminted with a context naming the reference
    (`reference_value`, default the reference's idx), as a sylph-profile ticket is
    before its first mint."""
    pool = w["pool"]
    version = f"0.0.{secrets.randbelow(10**9)}"
    await pool.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, $3, 'reference', '{}'::text[], $2::jsonb, '{}'::jsonb,"
        "         '[]'::jsonb, 1, 1, '1 minute', NULL, NULL)",
        action_id,
        '{"service": false, "human_roles": ["system_admin"]}',
        version,
    )
    processing_idx = None
    if names_database:
        async with pool.acquire() as conn:
            run = await mint_processing(
                conn,
                workflow=action_id,
                version="1.0.0",
                params={SYLPH_REFERENCE_INDEX_IDX_BINDING: w["older"], "s": secrets.token_hex(4)},
            )
        processing_idx = run["processing_idx"]
    return await pool.fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        " scope_target_kind, reference_idx, processing_idx, state, action_context,"
        " reap_pending_since, reap_note)"
        " VALUES ($1, $8, $2, 'reference', $3, $4, $5, $6::jsonb,"
        "         CASE WHEN $7 THEN now() END, CASE WHEN $7 THEN 'test reap' END)"
        " RETURNING work_ticket_idx",
        action_id,
        w["principal_idx"],
        w["reference_idx"],
        processing_idx,
        state,
        json.dumps(
            {
                SYLPH_REFERENCE_IDX_BINDING: (
                    w["reference_idx"] if reference_value is None else reference_value
                )
            }
        ),
        reap_pending,
        version,
    )


async def _drop_ticket(w, ticket: int) -> None:
    pool = w["pool"]
    action = await pool.fetchrow(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1"
        " RETURNING action_id, action_version",
        ticket,
    )
    await pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        action["action_id"],
        action["action_version"],
    )


@pytest.mark.parametrize(
    ("state", "names_database", "reap_pending", "refused"),
    [
        ("processing", True, False, True),
        ("cancelled", True, True, True),
        ("pending", False, False, True),
        ("completed", True, False, False),
        ("cancelled", True, False, False),
    ],
    ids=["running", "cancelled-reaping", "not-yet-minted", "completed", "cancelled-reaped"],
)
async def test_a_database_a_ticket_may_still_read_is_refused(
    world, state, names_database, reap_pending, refused
):
    w = world
    ticket = await _ticket(w, state=state, names_database=names_database, reap_pending=reap_pending)
    try:
        resp = await w["client"].delete(_url(w, w["older"]))
        if refused:
            assert resp.status_code == 409, resp.text
            assert str(ticket) in resp.json()["detail"]
            assert await _row(w, w["older"]) == 1
        else:
            assert resp.status_code == 200, resp.text
            assert await _row(w, w["older"]) is None
    finally:
        await _drop_ticket(w, ticket)


async def test_an_integral_float_reference_in_a_ticket_context_is_counted(world):
    """`type: integer` admits `1.0`; the check compares it by value, not by a cast."""
    w = world
    ticket = await _ticket(
        w, state="pending", names_database=False, reference_value=float(w["reference_idx"])
    )
    try:
        resp = await w["client"].delete(_url(w, w["older"]))
        assert resp.status_code == 409, resp.text
        assert str(ticket) in resp.json()["detail"]
    finally:
        await _drop_ticket(w, ticket)


async def test_another_actions_ticket_naming_the_key_is_not_counted(world):
    """Only sylph-profile tickets are read: another action's context may hold the key,
    with any value, and neither refuses the removal nor fails it."""
    w = world
    tickets = [
        await _ticket(
            w,
            state="pending",
            names_database=False,
            action_id=f"sylph-remove-act-{secrets.token_hex(4)}",
            reference_value=value,
        )
        for value in ("not-a-number", w["reference_idx"])
    ]
    try:
        resp = await w["client"].delete(_url(w, w["older"]))
        assert resp.status_code == 200, resp.text
        assert await _row(w, w["older"]) is None
    finally:
        for ticket in tickets:
            await _drop_ticket(w, ticket)


async def test_an_orchestrator_failure_keeps_the_row(world):
    w = world
    w["orchestrator"].fail = True
    resp = await w["client"].delete(_url(w, w["older"]))
    assert resp.status_code == 502, resp.text
    assert await _row(w, w["older"]) == 1


async def test_no_orchestrator_is_503_and_keeps_the_row(world):
    from qiita_control_plane.main import app

    w = world
    app.state.compute_backend_client = None
    resp = await w["client"].delete(_url(w, w["older"]))
    assert resp.status_code == 503, resp.text
    assert await _row(w, w["older"]) == 1


async def test_the_krepp_remove_route_refuses_a_sylph_database(world):
    w = world
    resp = await w["client"].post(
        URL_REFERENCE_INDEX_REMOVE.format(
            reference_idx=w["reference_idx"], reference_index_idx=w["older"]
        )
    )
    assert resp.status_code == 404, resp.text
    assert await _row(w, w["older"]) == 1
    assert w["orchestrator"].purged == []


async def test_another_references_database_or_another_index_type_is_404(world):
    w = world
    assert (
        await w["client"].delete(_url(w, w["older"], reference_idx=w["reference_idx"] + 100000))
    ).status_code == 404
    rype = await w["pool"].fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, 'rype', '/srv/x.ryxdi', '{}'::jsonb) RETURNING reference_index_idx",
        w["reference_idx"],
    )
    assert (await w["client"].delete(_url(w, rype))).status_code == 404

"""Route tests for PATCH /admin/biosample/{biosample_idx}/retired."""

import asyncio
import secrets

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_ADMIN_BIOSAMPLE_RETIRED, URL_BIOSAMPLE_LIST_BY_STUDY
from qiita_common.auth_constants import Scope, SystemRole, TokenOrigin

from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.main import app
from qiita_control_plane.repositories.prep_sample import RetiredBiosampleError, insert_prep_sample
from qiita_control_plane.testing.db_seeds import (
    seed_biosample,
    seed_biosample_to_study_link,
    seed_sequenced_prep_sample,
    seed_study,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

pytestmark = pytest.mark.db

REASON = "duplicate control blank from a metadata upload"
RETIRE = {"retired": True, "reason": REASON}
UNRETIRE = {"retired": False}
_LOCK_WAIT_TIMEOUT_S = 10


@pytest_asyncio.fixture
async def seeded(role_keyed_clients):
    """A study with two linked biosamples: `target` to retire, `sibling` to stay."""
    ctx = role_keyed_clients
    pool = ctx["pool"]
    owner = ctx["admin_session"]["principal_idx"]
    study_idx = await seed_study(
        pool, owner_idx=owner, title=f"biosample-retire-{secrets.token_hex(4)}"
    )
    biosample_idxs = []
    for _ in range(2):
        idx = await seed_biosample(pool, owner_idx=owner, created_by_idx=owner)
        await seed_biosample_to_study_link(
            pool, biosample_idx=idx, study_idx=study_idx, created_by_idx=owner
        )
        biosample_idxs.append(idx)
    prep_sample_idxs: list[int] = []
    yield ctx | {
        "study_idx": study_idx,
        "target": biosample_idxs[0],
        "sibling": biosample_idxs[1],
        "prep_sample_idxs": prep_sample_idxs,
    }
    await teardown_entity_graph(
        pool,
        study_idxs=[study_idx],
        biosample_idxs=biosample_idxs,
        prep_sample_idxs=prep_sample_idxs,
    )


async def _retire(client, biosample_idx: int, body: dict = RETIRE):
    return await client.patch(
        URL_ADMIN_BIOSAMPLE_RETIRED.format(biosample_idx=biosample_idx), json=body
    )


async def _listed(seeded) -> list[int]:
    url = URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=seeded["study_idx"])
    resp = await seeded["admin"].get(url)
    assert resp.status_code == 200, resp.text
    return resp.json()["idxs"]


async def _insert_prep_sample(conn, biosample_idx: int, owner_idx: int) -> int:
    protocol_idx = await conn.fetchval(
        "SELECT idx FROM qiita.prep_protocol WHERE name = 'short_read_metagenomics'"
    )
    return await insert_prep_sample(
        conn,
        biosample_idx=biosample_idx,
        owner_idx=owner_idx,
        prep_protocol_idx=protocol_idx,
        processing_kind="sequenced",
        created_by_idx=owner_idx,
    )


async def _retirement(pool, biosample_idx: int):
    return await pool.fetchrow(
        "SELECT retired, retired_by_idx, retired_at, retire_reason"
        " FROM qiita.biosample WHERE idx = $1",
        biosample_idx,
    )


async def _link(pool, biosample_idx: int, study_idx: int):
    return await pool.fetchrow(
        "SELECT retired, retired_by_idx, retired_at, retire_reason"
        " FROM qiita.biosample_to_study WHERE biosample_idx = $1 AND study_idx = $2",
        biosample_idx,
        study_idx,
    )


async def test_retire_records_audit_and_drops_from_study_list(seeded):
    body = {"retired": True, "reason": f"  {REASON} "}
    resp = await _retire(seeded["admin"], seeded["target"], body)
    assert resp.status_code == 204, resp.text

    admin_idx = seeded["admin_session"]["principal_idx"]
    row = await _retirement(seeded["pool"], seeded["target"])
    assert (row["retired"], row["retired_by_idx"], row["retire_reason"]) == (
        True,
        admin_idx,
        REASON,
    )
    assert row["retired_at"] is not None
    # The biosample's retirement and its study link's are independent.
    link = await _link(seeded["pool"], seeded["target"], seeded["study_idx"])
    assert tuple(link) == (False, None, None, None)
    assert await _listed(seeded) == [seeded["sibling"]]


async def test_unretire_clears_retirement_and_returns_to_study_list(seeded):
    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204

    resp = await _retire(seeded["admin"], seeded["target"], UNRETIRE)
    assert resp.status_code == 204, resp.text
    assert tuple(await _retirement(seeded["pool"], seeded["target"])) == (False, None, None, None)
    assert sorted(await _listed(seeded)) == sorted([seeded["target"], seeded["sibling"]])


async def test_unretire_of_a_live_biosample_is_a_noop(seeded):
    resp = await _retire(seeded["admin"], seeded["target"], {"retired": False, "reason": "x"})
    assert resp.status_code == 204, resp.text
    assert tuple(await _retirement(seeded["pool"], seeded["target"])) == (False, None, None, None)


async def test_retire_requires_biosample_write_scope(seeded):
    scopes = ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN] - {Scope.BIOSAMPLE_WRITE}
    token, _ = await mint_api_token(
        seeded["pool"],
        principal_idx=seeded["admin_session"]["principal_idx"],
        label="biosample-retire-no-write",
        scopes=sorted(scopes),
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        resp = await _retire(client, seeded["target"])
    assert resp.status_code == 403, resp.text
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False


async def test_retire_again_is_noop_keeping_first_reason(seeded):
    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204
    first = await _retirement(seeded["pool"], seeded["target"])

    resp = await _retire(seeded["admin"], seeded["target"], {"retired": True, "reason": "second"})
    assert resp.status_code == 204, resp.text
    assert await _retirement(seeded["pool"], seeded["target"]) == first


async def test_retired_biosample_takes_no_new_prep_sample(seeded):
    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204
    owner = seeded["admin_session"]["principal_idx"]
    async with seeded["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(RetiredBiosampleError):
            await _insert_prep_sample(conn, seeded["target"], owner)


async def test_prep_sample_insert_outside_a_transaction_is_refused(seeded):
    """The insert's lock on the biosample only guards it when held to commit."""
    owner = seeded["admin_session"]["principal_idx"]
    async with seeded["pool"].acquire() as conn:
        with pytest.raises(RuntimeError):
            await _insert_prep_sample(conn, seeded["sibling"], owner)


async def test_retire_waits_for_an_uncommitted_prep_sample_and_refuses(seeded):
    """A prep_sample inserted but not yet committed when the retire starts is seen
    by the dependency check once the retire's row lock is granted."""
    pool = seeded["pool"]
    owner = seeded["admin_session"]["principal_idx"]
    retire = None
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                ps_idx = await _insert_prep_sample(conn, seeded["target"], owner)
                seeded["prep_sample_idxs"].append(ps_idx)
                retire = asyncio.create_task(_retire(seeded["admin"], seeded["target"]))
                await asyncio.wait_for(until_blocked_by(pool, conn, retire), _LOCK_WAIT_TIMEOUT_S)
                assert not retire.done(), "the retire did not wait on the row lock"
        resp = await retire
    finally:
        await cancel_unfinished(retire)
    assert resp.status_code == 409, resp.text
    assert "prep_sample" in resp.json()["detail"]


async def test_prep_sample_insert_waits_for_an_uncommitted_retire_and_refuses(seeded):
    """A prep_sample insert that starts while a retire holds the row sees the
    retirement once the retire commits."""
    pool = seeded["pool"]
    owner = seeded["admin_session"]["principal_idx"]

    async def _insert() -> int:
        async with pool.acquire() as conn, conn.transaction():
            return await _insert_prep_sample(conn, seeded["target"], owner)

    insert = None
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT 1 FROM qiita.biosample WHERE idx = $1 FOR UPDATE", seeded["target"]
                )
                await conn.execute(
                    "UPDATE qiita.biosample SET retired = true, retired_at = now(),"
                    " retired_by_idx = $2 WHERE idx = $1",
                    seeded["target"],
                    owner,
                )
                insert = asyncio.create_task(_insert())
                await asyncio.wait_for(until_blocked_by(pool, conn, insert), _LOCK_WAIT_TIMEOUT_S)
                assert not insert.done(), "the insert did not wait on the row lock"
        with pytest.raises(RetiredBiosampleError):
            seeded["prep_sample_idxs"].append(await insert)
    finally:
        await cancel_unfinished(insert)


async def test_retire_refused_when_biosample_has_prep_sample(seeded):
    pool = seeded["pool"]
    ps_idx = await seed_sequenced_prep_sample(
        pool, biosample_idx=seeded["target"], owner_idx=seeded["admin_session"]["principal_idx"]
    )
    seeded["prep_sample_idxs"].append(ps_idx)
    # A retired prep_sample still depends on its biosample.
    await pool.execute(
        "UPDATE qiita.prep_sample SET retired = true, retired_at = now(), retired_by_idx = $2"
        " WHERE idx = $1",
        ps_idx,
        seeded["admin_session"]["principal_idx"],
    )

    resp = await _retire(seeded["admin"], seeded["target"])
    assert resp.status_code == 409, resp.text
    assert "prep_sample" in resp.json()["detail"]
    assert (await _retirement(pool, seeded["target"]))["retired"] is False


@pytest.mark.parametrize(
    ("assignment", "detail_fragment"),
    [
        ("biosample_accession = 'SAMN' || $2", "accession SAMN"),
        ("ena_sample_accession = 'ERS' || $2", "accession ERS"),
        ("last_submission_at = now()", "submission attempt"),
    ],
)
async def test_retire_refused_on_accession_or_submission(seeded, assignment, detail_fragment):
    pool = seeded["pool"]
    token = secrets.token_hex(4)
    args = (seeded["target"], token) if "$2" in assignment else (seeded["target"],)
    await pool.execute(f"UPDATE qiita.biosample SET {assignment} WHERE idx = $1", *args)

    resp = await _retire(seeded["admin"], seeded["target"])
    assert resp.status_code == 409, resp.text
    assert detail_fragment in resp.json()["detail"]
    assert (await _retirement(pool, seeded["target"]))["retired"] is False


@pytest.mark.parametrize("client_key", ["user", "wet"])
async def test_retire_requires_system_admin(seeded, client_key):
    resp = await _retire(seeded[client_key], seeded["target"])
    assert resp.status_code == 403, resp.text
    assert (await _retire(seeded[client_key], 2_000_000_000)).status_code == 403
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False


async def test_retire_unknown_biosample_404(seeded):
    resp = await _retire(seeded["admin"], 2_000_000_000)
    assert (resp.status_code, resp.json()["detail"]) == (404, "biosample 2000000000 not found")


@pytest.mark.parametrize(
    "body",
    [
        {"retired": True, "reason": "   "},
        {"retired": True, "reason": ""},
        {"retired": True},
        {"reason": REASON},
    ],
)
async def test_retire_without_reason_or_state_422(seeded, body):
    resp = await _retire(seeded["admin"], seeded["target"], body)
    assert resp.status_code == 422, resp.text
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False

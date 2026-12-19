"""Route tests for PATCH /admin/biosample/{biosample_idx}/retired."""

import asyncio
import secrets

import asyncpg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_ADMIN_BIOSAMPLE_RETIRED, URL_BIOSAMPLE_LIST_BY_STUDY
from qiita_common.auth_constants import Scope, SystemRole

from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.main import app
from qiita_control_plane.testing.db_seeds import (
    retire_biosample_to_study_link,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_prep_sample_to_study_link,
    seed_sequenced_prep_sample,
    seed_study,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

pytestmark = pytest.mark.db

REASON = "duplicate control blank from a metadata upload"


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
    extra_study_idxs: list[int] = []
    yield ctx | {
        "study_idx": study_idx,
        "target": biosample_idxs[0],
        "sibling": biosample_idxs[1],
        "prep_sample_idxs": prep_sample_idxs,
        "extra_study_idxs": extra_study_idxs,
    }
    await teardown_entity_graph(
        pool,
        study_idxs=[study_idx, *extra_study_idxs],
        biosample_idxs=biosample_idxs,
        prep_sample_idxs=prep_sample_idxs,
    )


async def _retire(client, biosample_idx: int, body: dict | None = None):
    return await client.patch(
        URL_ADMIN_BIOSAMPLE_RETIRED.format(biosample_idx=biosample_idx),
        json={"reason": REASON} if body is None else body,
    )


async def _retirement(pool, biosample_idx: int):
    return await pool.fetchrow(
        "SELECT retired, retired_by_idx, retired_at, retire_reason"
        " FROM qiita.biosample WHERE idx = $1",
        biosample_idx,
    )


async def test_retire_records_audit_and_drops_from_study_list(seeded):
    resp = await _retire(seeded["admin"], seeded["target"], {"reason": f"  {REASON} "})
    assert resp.status_code == 204, resp.text

    admin_idx = seeded["admin_session"]["principal_idx"]
    row = await _retirement(seeded["pool"], seeded["target"])
    assert (row["retired"], row["retired_by_idx"], row["retire_reason"]) == (
        True,
        admin_idx,
        REASON,
    )
    assert row["retired_at"] is not None
    link = await seeded["pool"].fetchrow(
        "SELECT retired, retired_by_idx, retire_reason FROM qiita.biosample_to_study"
        " WHERE biosample_idx = $1 AND study_idx = $2",
        seeded["target"],
        seeded["study_idx"],
    )
    assert tuple(link) == (True, admin_idx, REASON)

    listed = await seeded["admin"].get(
        URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=seeded["study_idx"])
    )
    assert listed.status_code == 200, listed.text
    assert listed.json()["idxs"] == [seeded["sibling"]]


async def test_retire_leaves_an_already_retired_link_as_it_was(seeded):
    pool = seeded["pool"]
    owner = seeded["admin_session"]["principal_idx"]
    other_study = await seed_study(pool, owner_idx=owner, title=f"other-{secrets.token_hex(4)}")
    seeded["extra_study_idxs"].append(other_study)
    await seed_biosample_to_study_link(
        pool, biosample_idx=seeded["target"], study_idx=other_study, created_by_idx=owner
    )
    await retire_biosample_to_study_link(
        pool, biosample_idx=seeded["target"], study_idx=other_study, retired_by_idx=owner
    )
    before = await pool.fetchrow(
        "SELECT retired_at, retire_reason FROM qiita.biosample_to_study"
        " WHERE biosample_idx = $1 AND study_idx = $2",
        seeded["target"],
        other_study,
    )

    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204
    after = await pool.fetchrow(
        "SELECT retired_at, retire_reason FROM qiita.biosample_to_study"
        " WHERE biosample_idx = $1 AND study_idx = $2",
        seeded["target"],
        other_study,
    )
    assert (after, after["retire_reason"]) == (before, None)


async def test_retire_requires_biosample_write_scope(seeded):
    scopes = ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN] - {Scope.BIOSAMPLE_WRITE}
    token, _ = await mint_api_token(
        seeded["pool"],
        principal_idx=seeded["admin_session"]["principal_idx"],
        label="biosample-retire-no-write",
        scopes=sorted(scopes),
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

    resp = await _retire(seeded["admin"], seeded["target"], {"reason": "second"})
    assert resp.status_code == 204, resp.text
    assert await _retirement(seeded["pool"], seeded["target"]) == first


async def test_retired_biosample_takes_no_prep_sample_in_its_study(seeded):
    """The retired study link is what refuses a prep_sample on a retired biosample."""
    pool = seeded["pool"]
    owner = seeded["admin_session"]["principal_idx"]
    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204
    ps_idx = await seed_sequenced_prep_sample(pool, biosample_idx=seeded["target"], owner_idx=owner)
    seeded["prep_sample_idxs"].append(ps_idx)

    with pytest.raises(asyncpg.RaiseError, match="non-retired biosample_to_study"):
        await seed_prep_sample_to_study_link(
            pool, prep_sample_idx=ps_idx, study_idx=seeded["study_idx"], created_by_idx=owner
        )


async def test_retire_waits_for_an_uncommitted_prep_sample_and_refuses(seeded):
    """A prep_sample inserted but not yet committed when the retire starts is seen
    by the dependency check once the retire's row lock is granted."""
    pool = seeded["pool"]
    owner = seeded["admin_session"]["principal_idx"]
    async with pool.acquire() as conn:
        tx = conn.transaction()
        await tx.start()
        try:
            ps_idx = await seed_sequenced_prep_sample(
                conn, biosample_idx=seeded["target"], owner_idx=owner
            )
            retire = asyncio.create_task(_retire(seeded["admin"], seeded["target"]))
            await _await_blocked_by(pool, conn.get_server_pid(), retire)
        finally:
            await tx.commit()
    seeded["prep_sample_idxs"].append(ps_idx)

    resp = await retire
    assert resp.status_code == 409, resp.text
    assert "prep_sample" in resp.json()["detail"]


async def _await_blocked_by(pool, blocker_pid: int, task: asyncio.Task) -> None:
    """Return once some backend waits on a lock held by `blocker_pid`."""
    for _ in range(200):
        assert not task.done(), "the retire finished without waiting on the row lock"
        if await pool.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
            blocker_pid,
        ):
            return
        await asyncio.sleep(0.05)
    raise AssertionError("the retire never waited on the row lock")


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


@pytest.mark.parametrize("body", [{"reason": "   "}, {"reason": ""}, {}])
async def test_retire_without_reason_422(seeded, body):
    resp = await _retire(seeded["admin"], seeded["target"], body)
    assert resp.status_code == 422, resp.text
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False

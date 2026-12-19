"""Route tests for PATCH /admin/biosample/{biosample_idx}/retired."""

import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_ADMIN_BIOSAMPLE_RETIRED, URL_BIOSAMPLE_LIST_BY_STUDY

from qiita_control_plane.testing.db_seeds import (
    seed_biosample,
    seed_biosample_to_study_link,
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

    row = await _retirement(seeded["pool"], seeded["target"])
    assert row["retired"] is True
    assert row["retired_by_idx"] == seeded["admin_session"]["principal_idx"]
    assert row["retired_at"] is not None
    assert row["retire_reason"] == REASON

    listed = await seeded["admin"].get(
        URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=seeded["study_idx"])
    )
    assert listed.status_code == 200, listed.text
    assert listed.json()["idxs"] == [seeded["sibling"]]


async def test_retire_again_is_noop_keeping_first_reason(seeded):
    assert (await _retire(seeded["admin"], seeded["target"])).status_code == 204
    first = await _retirement(seeded["pool"], seeded["target"])

    resp = await _retire(seeded["admin"], seeded["target"], {"reason": "second"})
    assert resp.status_code == 204, resp.text
    assert await _retirement(seeded["pool"], seeded["target"]) == first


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
        ("biosample_accession = 'SAMN' || $2", "INSDC accession SAMN"),
        ("ena_sample_accession = 'ERS' || $2", "INSDC accession ERS"),
        ("last_submission_at = now()", "submission attempt"),
    ],
)
async def test_retire_refused_when_biosample_left_qiita(seeded, assignment, detail_fragment):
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
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False


async def test_retire_unknown_biosample_404(seeded):
    resp = await _retire(seeded["admin"], 2_000_000_000)
    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("body", [{"reason": "   "}, {"reason": ""}, {}])
async def test_retire_without_reason_422(seeded, body):
    resp = await _retire(seeded["admin"], seeded["target"], body)
    assert resp.status_code == 422, resp.text
    assert (await _retirement(seeded["pool"], seeded["target"]))["retired"] is False

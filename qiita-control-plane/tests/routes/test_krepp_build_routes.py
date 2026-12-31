"""The krepp build routes: `POST /reference/{idx}/index/{idx}/remove`, and `POST
/work-ticket/{idx}/run` refusing a ticket whose build was removed while letting one whose
build is retired run (repositories.reference_index)."""

import secrets

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_PROCESSING_STATUS,
    URL_REFERENCE_INDEX_REMOVE,
    URL_REFERENCE_PLACEMENT_RUN_CURRENT,
    URL_WORK_TICKET_RUN,
)
from qiita_common.krepp import KREPP_LIBRARY
from qiita_common.models import (
    INDEX_TYPE_KREPP,
    PlacementRunKey,
    ProcessingStatus,
    ReferenceIndexState,
    ReferenceStatus,
)
from qiita_common.placement_constants import (
    PLACEMENT_PROCESSING_VERSION,
    PLACEMENT_PROCESSING_WORKFLOW,
)
from qiita_common.testing.library_version import library_version_stub

from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.runner import placement_processing_params

pytestmark = pytest.mark.db

_ACTION_ID = "krepp-redrive-test"
_VERSION = "1.0.0"
_WT = "qiita_control_plane.routes.work_ticket"
_REF = "qiita_control_plane.routes.reference"


@pytest_asyncio.fixture
async def client(postgres_pool, human_admin_session):
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    saved_settings = getattr(app.state, "settings", None)
    saved_backend = getattr(app.state, "compute_backend_client", None)
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )
    app.state.compute_backend_client = object()
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {human_admin_session['token']}"},
        ) as ac:
            yield ac
    finally:
        app.state.settings = saved_settings
        app.state.compute_backend_client = saved_backend


@pytest_asyncio.fixture
async def failed_ticket_on_build(postgres_pool, human_admin_session, monkeypatch):
    """A failed reference-scoped ticket fixed to a krepp build; yields a setter for
    the build's state. /run's action load and dispatch are stubbed: this test has no
    workflow and no compute backend."""
    pool = postgres_pool
    owner = human_admin_session["principal_idx"]
    reference_idx = await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"krepp-redrive-{secrets.token_hex(4)}",
        owner,
        ReferenceStatus.ACTIVE.value,
    )
    await pool.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, $2, 'reference', '{}'::text[], $3::jsonb, '{}'::jsonb, '[]'::jsonb,"
        "         1, 1, '1 minute', NULL, NULL)"
        " ON CONFLICT (action_id, version) DO NOTHING",
        _ACTION_ID,
        _VERSION,
        '{"service": false, "human_roles": ["system_admin"]}',
    )
    build = await pool.fetchval(
        "INSERT INTO qiita.reference_index"
        " (reference_idx, index_type, fs_path, params, state)"
        " VALUES ($1, $2, 'references/x/krepp/a', '{}'::jsonb, $3)"
        " RETURNING reference_index_idx",
        reference_idx,
        INDEX_TYPE_KREPP,
        ReferenceIndexState.RETIRED,
    )
    ticket = await pool.fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        " scope_target_kind, reference_idx, action_context, state, reference_index_idx,"
        " failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4, '{}'::jsonb, 'failed', $5,"
        " 'permanent', 'submission', 'test') RETURNING work_ticket_idx",
        _ACTION_ID,
        _VERSION,
        owner,
        reference_idx,
        build,
    )

    class _Definition:
        steps: list = []

    async def _definition(*_a, **_k):
        return _Definition()

    dispatched: list[int] = []
    monkeypatch.setattr(f"{_WT}._fetch_action", _definition)
    monkeypatch.setattr(f"{_WT}.check_step_progress", lambda *_a, **_k: None)
    monkeypatch.setattr(f"{_WT}.schedule_dispatch", lambda _app, idx: dispatched.append(idx))

    async def set_state(state: str) -> None:
        await pool.execute(
            "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
            build,
            state,
        )

    yield {
        "ticket": ticket,
        "build": build,
        "reference_idx": reference_idx,
        "set_state": set_state,
        "dispatched": dispatched,
        "pool": pool,
    }
    await pool.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx)
    await pool.execute("DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx)
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


async def test_run_refuses_a_ticket_whose_build_was_removed(client, failed_ticket_on_build):
    w = failed_ticket_on_build
    await w["set_state"](ReferenceIndexState.REMOVED)
    resp = await client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=w["ticket"]))
    assert resp.status_code == 409
    name, version = await w["pool"].fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", w["reference_idx"]
    )
    detail = resp.json()["detail"]
    assert f"a krepp build of reference {name} {version}; that build was removed" in detail
    assert f"krepp build {w['build']}" not in detail
    assert w["dispatched"] == []


async def test_run_redrives_a_ticket_whose_build_is_retired(client, failed_ticket_on_build):
    """The control: the same ticket on a retired build is still served."""
    w = failed_ticket_on_build
    resp = await client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=w["ticket"]))
    assert resp.is_success, resp.text
    assert w["dispatched"] == [w["ticket"]]


def _remove_url(w, reference_idx=None, build=None) -> str:
    return URL_REFERENCE_INDEX_REMOVE.format(
        reference_idx=reference_idx or w["reference_idx"],
        reference_index_idx=build or w["build"],
    )


async def test_remove_marks_a_retired_build_removed(client, failed_ticket_on_build):
    w = failed_ticket_on_build
    resp = await client.post(_remove_url(w))
    assert resp.status_code == 200, resp.text
    assert resp.json()["state"] == ReferenceIndexState.REMOVED


async def test_remove_refuses_while_a_ticket_runs_on_the_build(client, failed_ticket_on_build):
    w = failed_ticket_on_build
    await w["pool"].execute(
        "UPDATE qiita.work_ticket SET state = 'processing', failure_type = NULL,"
        " failure_stage = NULL, failure_reason = NULL WHERE work_ticket_idx = $1",
        w["ticket"],
    )
    resp = await client.post(_remove_url(w))
    assert resp.status_code == 409
    assert str(w["ticket"]) in resp.json()["detail"]


async def test_remove_404s_a_build_of_another_reference(client, failed_ticket_on_build):
    w = failed_ticket_on_build
    resp = await client.post(_remove_url(w, reference_idx=w["reference_idx"] + 100000))
    assert resp.status_code == 404


async def test_current_placement_runs_answers_502_when_the_data_plane_refuses(
    client, failed_ticket_on_build, monkeypatch
):
    """A refusal the data plane sends reaches pyarrow as an Arrow error that is not a
    FlightError; the route answers it 502, not 500."""
    import pyarrow as pa

    from qiita_control_plane.actions import library as lib
    from qiita_control_plane.testing.flight import flight_client_raising, real_refusal

    w = failed_ticket_on_build
    await w["pool"].execute(
        "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
        w["build"],
        ReferenceIndexState.ACTIVE,
    )

    async def placements(pool, settings):
        return [1]

    monkeypatch.setattr(_REF + ".processing_idxs_containing", placements)
    monkeypatch.setattr(
        _REF + ".staged_library_version", library_version_stub(KREPP_LIBRARY, "v0.12.3")
    )
    monkeypatch.setattr(
        lib._flight,
        "FlightClient",
        flight_client_raising(pa.ArrowInvalid(real_refusal("processing_idxs is empty"))),
    )
    resp = await client.get(
        URL_REFERENCE_PLACEMENT_RUN_CURRENT.format(reference_idx=w["reference_idx"]),
        params={"cap_fraction": 0.5},
    )
    assert resp.status_code == 502, resp.text
    assert "current_placement_runs was refused" in resp.json()["detail"]


async def test_current_placement_runs_asks_the_data_plane_about_the_active_build(
    client, failed_ticket_on_build, monkeypatch
):
    """The route asks the data plane about the placements minted for the reference's
    active build, the linked krepp and the cap fraction, and no other; it 404s a
    reference with no active build and 422s a fraction outside (0, 1]."""
    w = failed_ticket_on_build
    url = URL_REFERENCE_PLACEMENT_RUN_CURRENT.format(reference_idx=w["reference_idx"])
    asked = []

    async def fake_runs(**kwargs):
        asked.append(kwargs)
        return [
            PlacementRunKey(prep_sample_idx=11, processing_idx=p, assembly_processing_idx=900 + i)
            for i, p in enumerate(kwargs["processing_idxs"])
        ]

    monkeypatch.setattr(_REF + ".current_placement_runs", fake_runs)
    monkeypatch.setattr(
        _REF + ".staged_library_version", library_version_stub(KREPP_LIBRARY, "v0.12.3")
    )

    resp = await client.get(url, params={"cap_fraction": 0.5})
    assert resp.status_code == 404, "the only build is retired"

    await w["pool"].execute(
        "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
        w["build"],
        ReferenceIndexState.ACTIVE,
    )
    for bad in (0, 1.5, "a"):
        resp = await client.get(url, params={"cap_fraction": bad})
        assert resp.status_code == 422, bad

    resp = await client.get(url, params={"cap_fraction": 0.5})
    assert resp.status_code == 200, resp.text
    assert resp.json()["processing_idxs"] == [] and resp.json()["runs"] == []
    assert asked == [], "no placement minted with these settings: nothing to ask"

    # Two assembly runs placed with the route's settings, one at another fraction, one
    # by another krepp, one with other placer settings (an object the lookup's `{}`
    # is contained in), and one deprecated. Assembly processing_idxs are random:
    # params are unique fleet-wide in the test database.
    base = secrets.randbelow(10**12)
    minted = {}
    for assembly, krepp, fraction, placer_settings in [
        (base, "v0.12.3", 0.5, None),
        (base + 1, "v0.12.3", 0.5, None),
        (base, "v0.12.3", 0.33, None),
        (base, "v0.13.0", 0.5, None),
        (base, "v0.12.3", 0.5, {"chisq": "0.5"}),
        (base + 2, "v0.12.3", 0.5, None),
    ]:
        params = placement_processing_params(
            assembly_processing_idx=assembly,
            reference_index_idx=w["build"],
            placer_version=krepp,
            cap_fraction=fraction,
        )
        if placer_settings is not None:
            params["placer_settings"] = placer_settings
        row = await mint_processing(
            w["pool"],
            workflow=PLACEMENT_PROCESSING_WORKFLOW,
            version=PLACEMENT_PROCESSING_VERSION,
            params=params,
        )
        minted[(assembly, krepp, fraction, placer_settings is None)] = row["processing_idx"]
    deprecated = minted[(base + 2, "v0.12.3", 0.5, True)]
    resp = await client.patch(
        URL_PROCESSING_STATUS.format(processing_idx=deprecated),
        json={
            "status": ProcessingStatus.DEPRECATED,
            "reason": "a placement deprecated in the test",
        },
    )
    assert resp.status_code == 200, resp.text
    expected = {minted[(base, "v0.12.3", 0.5, True)], minted[(base + 1, "v0.12.3", 0.5, True)]}

    resp = await client.get(url, params={"cap_fraction": 0.5})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert set(body.pop("processing_idxs")) == expected
    runs = body.pop("runs")
    assert body == {
        "reference_idx": w["reference_idx"],
        "reference_index_idx": w["build"],
        "placer": "krepp",
        "placer_version": "v0.12.3",
        "cap_fraction": 0.5,
    }
    assert {r["processing_idx"] for r in runs} == expected
    assert [set(a["processing_idxs"]) for a in asked] == [expected]

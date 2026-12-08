"""Route tests for POST /reference/feature-genome/sync, the operator resync of the
data plane's `feature_genome` mirror. The data-plane call is stubbed: the DB tier has
no Flight server; the integration tier runs it against one."""

from pathlib import Path

import pyarrow.flight as flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_REFERENCE_FEATURE_GENOME_SYNC

from qiita_control_plane.actions.library import MirrorSyncRefused

pytestmark = pytest.mark.db

_STAGING = Path("/tmp/qiita-feature-genome-test-staging")


def _install_settings(app, *, staging: Path | None):
    from qiita_control_plane.config import Settings

    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_scratch_staging=staging,
    )


async def _client(postgres_pool, token: str, *, staging: Path | None = _STAGING):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app, staging=staging)
    return AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    )


@pytest.fixture
def calls(monkeypatch):
    seen: list[Path] = []

    async def _fake(*, pool, dest, signing_key, data_plane_url):
        seen.append(dest)
        return 5

    monkeypatch.setattr("qiita_control_plane.routes.reference.sync_feature_genome_data", _fake)
    return seen


async def test_sync_reports_the_rows_and_stages_under_scratch(
    postgres_pool, human_admin_session, calls
):
    async with await _client(postgres_pool, human_admin_session["token"]) as client:
        resp = await client.post(URL_REFERENCE_FEATURE_GENOME_SYNC)
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"synced_row_count": 5}
    assert calls == [_STAGING / "feature_genome" / "feature_genome.parquet"]


async def test_sync_without_scratch_is_503(postgres_pool, human_admin_session, calls):
    async with await _client(postgres_pool, human_admin_session["token"], staging=None) as client:
        resp = await client.post(URL_REFERENCE_FEATURE_GENOME_SYNC)
    assert resp.status_code == 503, resp.text
    assert calls == []


@pytest.mark.parametrize(
    "error",
    [
        flight.FlightUnavailableError("data plane down"),
        MirrorSyncRefused("sync_feature_genome was refused: data plane down"),
    ],
    ids=["transport", "refusal"],
)
async def test_sync_data_plane_failure_is_502(
    postgres_pool, human_admin_session, monkeypatch, error
):
    async def _boom(*, pool, dest, signing_key, data_plane_url):
        raise error

    monkeypatch.setattr("qiita_control_plane.routes.reference.sync_feature_genome_data", _boom)
    async with await _client(postgres_pool, human_admin_session["token"]) as client:
        resp = await client.post(URL_REFERENCE_FEATURE_GENOME_SYNC)
    assert resp.status_code == 502, resp.text
    detail = resp.json()["detail"]
    assert "data plane down" in detail
    # A refusal is not offered as something a retry clears; a transport failure is.
    assert ("retry" in detail) is isinstance(error, flight.FlightError)


async def test_sync_requires_reference_write(make_pat_client, calls):
    from qiita_common.auth_constants import Scope

    client = await make_pat_client(label="fg-sync-read-only", scopes=[Scope.REFERENCE_READ])
    resp = await client.post(URL_REFERENCE_FEATURE_GENOME_SYNC)
    assert resp.status_code == 403, resp.text
    assert calls == []

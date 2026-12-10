"""Integration tests for GET /missing-value-reason against real Postgres, which
the migrations seed with the INSDC missing-value reasons."""

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_MISSING_VALUE_REASON_LIST

from qiita_control_plane.main import app

pytestmark = pytest.mark.db


async def test_list_missing_value_reasons_anonymous(postgres_pool):
    """Tests the case where an unauthenticated caller lists the reasons: every
    row of the table comes back as its name and description, in seed order."""
    expected = [
        {"name": r["name"], "description": r["description"]}
        for r in await postgres_pool.fetch(
            "SELECT name, description FROM qiita.missing_value_reason ORDER BY idx"
        )
    ]
    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_MISSING_VALUE_REASON_LIST)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body == expected
    assert "not provided" in {row["name"] for row in body}

"""Integration tests for GET /missing-value-reason against real Postgres, which
the migrations seed with the INSDC missing-value reasons."""

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_MISSING_VALUE_REASON_LIST

from qiita_control_plane.main import app

pytestmark = pytest.mark.db

# The reasons the seed migration inserts. A migration that adds a reason adds it
# here.
_SEEDED_REASON_NAMES = [
    "not applicable",
    "not collected",
    "not provided",
    "restricted access",
    "missing: control sample",
    "missing: sample group",
    "missing: synthetic construct",
    "missing: lab stock",
    "missing: third party data",
    "missing: data agreement established pre-2023",
    "missing: endangered species",
    "missing: human-identifiable",
]


async def test_list_missing_value_reasons_anonymous(postgres_pool):
    """Tests the case where an unauthenticated caller lists the reasons: every
    seeded reason comes back, ordered by name, with its description and as not
    obsolete."""
    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(URL_MISSING_VALUE_REASON_LIST)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert [row["name"] for row in body] == sorted(_SEEDED_REASON_NAMES)
    assert {row["is_obsolete"] for row in body} == {False}
    not_provided = next(row for row in body if row["name"] == "not provided")
    assert not_provided["description"].startswith("Information of an expected format")

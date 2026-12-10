"""Integration tests for GET /missing-value-reason against real Postgres, which
the migrations seed with the INSDC missing-value reasons."""

import secrets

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


async def _anonymous_list(pool):
    app.state.pool = pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        return await anon.get(URL_MISSING_VALUE_REASON_LIST)


async def test_list_missing_value_reasons_anonymous(postgres_pool):
    """Tests the case where an unauthenticated caller lists the reasons: every
    seeded reason comes back, in byte order of name, with its description and
    as not obsolete."""
    resp = await _anonymous_list(postgres_pool)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    seeded = [row["name"] for row in body if row["name"] in _SEEDED_REASON_NAMES]
    assert seeded == sorted(_SEEDED_REASON_NAMES)
    assert {row["is_obsolete"] for row in body} == {False}
    not_provided = next(row for row in body if row["name"] == "not provided")
    assert not_provided["description"].startswith("Information of an expected format")


async def test_list_missing_value_reasons_in_byte_order(postgres_pool):
    """Tests the case where reason names differ in case and punctuation: they
    come back in byte order of name, which a locale collation (case-folded,
    underscore-blind) would order differently."""
    suffix = secrets.token_hex(4)
    added = [f"a{suffix}", f"B{suffix}", f"_x{suffix}", f"Z{suffix}"]
    idxs = [
        await postgres_pool.fetchval(
            "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx", name
        )
        for name in added
    ]
    try:
        resp = await _anonymous_list(postgres_pool)
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.missing_value_reason WHERE idx = ANY($1::bigint[])", idxs
        )

    assert resp.status_code == 200, resp.text
    names = [row["name"] for row in resp.json()]
    assert names == sorted(names)
    assert [n for n in names if n in added] == sorted(added)

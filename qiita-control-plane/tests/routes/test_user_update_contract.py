"""PATCH /user/me's body contract, checked without a database: the SET-clause
allowlist covers every UserUpdate field, and the served OpenAPI schema offers
no null for a field whose explicit null the route refuses.
"""

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.models import UserUpdate
from qiita_common.models.user import FILL_EMPTY_FIELD

from qiita_control_plane.root_paths import OPENAPI_PATH

# UserUpdate fields whose explicit null is a 422, every field but orcid (the
# `fill_empty` flag included), so the schema must not advertise one. Derived from
# the model, so a new field is checked here until it is classified.
_NOT_NULL_FIELDS = sorted(set(UserUpdate.model_fields) - {"orcid"})


def test_updatable_cols_equal_user_update_fields():
    """Every UserUpdate field is a column but the `fill_empty` flag."""
    from qiita_control_plane.routes.user import _USER_UPDATABLE_COLS

    assert _USER_UPDATABLE_COLS == set(UserUpdate.model_fields) - {FILL_EMPTY_FIELD}


class _NoQueryPool:
    async def execute(self, *_args):
        raise AssertionError("the UPDATE ran")

    async def fetchrow(self, *_args):
        raise AssertionError("a query ran")


async def test_the_fill_checks_its_columns_before_composing_the_update(monkeypatch):
    """`_fill_empty` composes its SET clause from the field names with an f-string;
    a name outside `_USER_UPDATABLE_COLS` raises before any SQL is sent."""
    from qiita_control_plane.routes import user as user_routes

    monkeypatch.setattr(
        user_routes, "_USER_UPDATABLE_COLS", user_routes._USER_UPDATABLE_COLS - {"ui_language"}
    )
    with pytest.raises(RuntimeError, match="ui_language"):
        await user_routes._fill_empty(_NoQueryPool(), 2, {"ui_language": "es-MX"})


def _branches(prop: dict) -> list[dict]:
    return prop.get("anyOf", prop.get("oneOf", [prop]))


@pytest.fixture
async def user_update_schema() -> dict:
    from qiita_control_plane.main import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        resp = await ac.get(OPENAPI_PATH)
    assert resp.status_code == 200, resp.text
    return resp.json()["components"]["schemas"]["UserUpdate"]["properties"]


@pytest.mark.parametrize("field", _NOT_NULL_FIELDS)
async def test_openapi_offers_no_null_for_not_null_field(user_update_schema, field):
    prop = user_update_schema[field]
    assert {"type": "null"} not in _branches(prop), prop
    assert prop.get("type") != "null", prop
    assert "default" not in prop, prop


async def test_openapi_keeps_null_for_orcid(user_update_schema):
    """orcid is the one nullable column; null clears it."""
    assert {"type": "null"} in _branches(user_update_schema["orcid"])

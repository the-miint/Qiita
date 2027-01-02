"""Integration tests for /api/v1/user.

POST /user is gated by system_admin + admin:user; GET/PATCH /user/me
require require_human + self:profile. Tests use the session admin PAT
for admin-flow calls and the regular-user PAT for self-management calls.
"""

import asyncio

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_USER_ME, URL_USER_PREFIX
from qiita_common.auth_constants import SystemRole, TokenOrigin
from qiita_common.models import UiColorScheme, UiDensity, UiLanguage, UserUpdate
from qiita_common.models.user import UI_FILL_FIELDS

from qiita_control_plane.testing.db_teardown import teardown_principals

pytestmark = pytest.mark.db


@pytest.fixture
async def admin_app(postgres_pool, human_admin_session):
    """Client wired with the session admin PAT default-set on Authorization.
    Used for POST /user (admin-creates-a-user) and GET /user/me-as-admin."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool

    created_principals: list[int] = []

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    ) as ac:
        ac._created_principals = created_principals
        yield ac

    await teardown_principals(postgres_pool, created_principals)


@pytest.fixture
async def regular_user_app(postgres_pool, regular_user_session):
    """Client wired with a non-admin user PAT for self-management endpoints."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {regular_user_session['token']}"},
    ) as ac:
        yield ac


async def _create_user(client, *, display_name, email, **extra):
    body = {"display_name": display_name, "email": email, **extra}
    resp = await client.post(URL_USER_PREFIX, json=body)
    if resp.status_code == 201:
        client._created_principals.append(resp.json()["principal_idx"])
    return resp


# ---------------------------------------------------------------------------
# POST /user (admin-only)
# ---------------------------------------------------------------------------


async def test_post_users_creates_principal_and_user(admin_app, postgres_pool, human_admin_session):
    resp = await _create_user(
        admin_app,
        display_name="Alice Adams",
        email="alice.post@example.com",
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["principal_idx"] > 1
    assert body["display_name"] == "Alice Adams"
    assert body["email"] == "alice.post@example.com"
    assert body["profile_complete"] is False  # only email, no profile fields

    p_row = await postgres_pool.fetchrow(
        "SELECT display_name, system_role, created_by_idx FROM qiita.principal WHERE idx = $1",
        body["principal_idx"],
    )
    assert p_row["display_name"] == "Alice Adams"
    assert p_row["system_role"] == SystemRole.USER
    # created_by_idx is the admin's principal_idx (the actor).
    assert p_row["created_by_idx"] == human_admin_session["principal_idx"]


async def test_post_users_with_full_profile_marks_profile_complete(admin_app):
    resp = await _create_user(
        admin_app,
        display_name="Bob Builder",
        email="bob.full@example.com",
        affiliation="UCSD",
        address="9500 Gilman Dr",
        phone="555-1234",
        orcid="0000-0002-1825-0097",
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["profile_complete"] is True
    assert body["orcid"] == "0000-0002-1825-0097"


async def test_post_users_duplicate_email_409(admin_app):
    r1 = await _create_user(admin_app, display_name="First", email="dup@example.com")
    assert r1.status_code == 201
    r2 = await _create_user(admin_app, display_name="Second", email="dup@example.com")
    assert r2.status_code == 409


async def test_post_users_duplicate_email_case_insensitive(admin_app):
    r1 = await _create_user(admin_app, display_name="One", email="Casey@Example.COM")
    assert r1.status_code == 201
    r2 = await _create_user(admin_app, display_name="Two", email="casey@example.com")
    assert r2.status_code == 409


async def test_post_users_rejects_invalid_orcid(admin_app):
    resp = await _create_user(
        admin_app,
        display_name="C",
        email="c@example.com",
        orcid="bad-orcid",
    )
    assert resp.status_code == 422


async def test_post_users_rejects_invalid_email(admin_app):
    resp = await _create_user(
        admin_app,
        display_name="D",
        email="not-an-email",
    )
    assert resp.status_code == 422


async def test_post_users_rejects_empty_display_name(admin_app):
    resp = await _create_user(
        admin_app,
        display_name="",
        email="e@example.com",
    )
    assert resp.status_code == 422


async def test_post_users_non_admin_403(regular_user_app):
    """A regular user (system_role='user') cannot create other users."""
    resp = await regular_user_app.post(
        URL_USER_PREFIX,
        json={"display_name": "Should Fail", "email": "x@x.com"},
    )
    assert resp.status_code == 403


async def test_post_users_anonymous_401(postgres_pool):
    """No Authorization header → 401."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        resp = await ac.post(
            URL_USER_PREFIX,
            json={"display_name": "X", "email": "anon@x.com"},
        )
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# GET /user/me
# ---------------------------------------------------------------------------


async def test_get_me_returns_authenticated_user_profile(admin_app, human_admin_session):
    resp = await admin_app.get(URL_USER_ME)
    assert resp.status_code == 200
    body = resp.json()
    assert body["principal_idx"] == human_admin_session["principal_idx"]
    assert body["email"] == human_admin_session["email"]
    assert body["display_name"] == human_admin_session["display_name"]


async def test_get_me_anonymous_401(postgres_pool):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        resp = await ac.get(URL_USER_ME)
    assert resp.status_code == 401


async def test_get_me_service_account_403(postgres_pool, compute_worker_service_account):
    """A service account is not a human; require_human gives 403."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {compute_worker_service_account['token']}"},
    ) as ac:
        resp = await ac.get(URL_USER_ME)
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# PATCH /user/me
# ---------------------------------------------------------------------------


async def test_patch_me_updates_profile_fields(regular_user_app):
    resp = await regular_user_app.patch(
        URL_USER_ME,
        json={
            "affiliation": "UCSD",
            "address": "9500 Gilman Dr",
            "phone": "555-9999",
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["affiliation"] == "UCSD"
    assert body["address"] == "9500 Gilman Dr"
    assert body["phone"] == "555-9999"
    assert body["profile_complete"] is True


async def test_patch_me_does_not_change_email(regular_user_app):
    """Even if a client sends email, it's silently dropped (not in UserUpdate)."""
    before = await regular_user_app.get(URL_USER_ME)
    original_email = before.json()["email"]

    resp = await regular_user_app.patch(
        URL_USER_ME,
        json={"email": "evil-changer@example.com", "affiliation": "X"},
    )
    assert resp.status_code == 200
    assert resp.json()["email"] == original_email
    assert resp.json()["affiliation"] == "X"


async def test_patch_me_empty_body_is_no_op(regular_user_app, regular_user_session):
    resp = await regular_user_app.patch(URL_USER_ME, json={})
    assert resp.status_code == 200
    assert resp.json()["display_name"] == regular_user_session["display_name"]


async def test_patch_me_rejects_invalid_orcid(regular_user_app):
    resp = await regular_user_app.patch(
        URL_USER_ME,
        json={"orcid": "obviously-wrong"},
    )
    assert resp.status_code == 422


async def test_patch_me_anonymous_401(postgres_pool):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        resp = await ac.patch(URL_USER_ME, json={"affiliation": "X"})
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# Web UI preferences (ui_language, ui_color_scheme, ui_density,
# ui_show_cli_commands) on GET / PATCH /user/me
# ---------------------------------------------------------------------------


@pytest.fixture
async def fresh_user_app(admin_app, postgres_pool):
    """Client for a user that POST /user has just created, so its preference
    columns hold the migration's defaults. Torn down with admin_app's
    principals."""
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.main import app
    from qiita_control_plane.testing.db_seeds import record_terms_acceptance

    resp = await _create_user(
        admin_app, display_name="Fresh Prefs", email="fresh.prefs@example.com"
    )
    assert resp.status_code == 201, resp.text
    principal_idx = resp.json()["principal_idx"]
    await record_terms_acceptance(postgres_pool, principal_idx)
    token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=principal_idx,
        label="fresh-prefs",
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.USER]),
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as ac:
        ac.create_response = resp.json()
        yield ac


_UNSET_PREFERENCES = {
    "ui_language": UiLanguage.UNSET,
    "ui_color_scheme": UiColorScheme.UNSET,
    "ui_density": UiDensity.UNSET,
    "ui_show_cli_commands": False,
    "ui_preferences_settled_at": None,
}


async def test_get_me_fresh_user_has_unset_preferences(fresh_user_app):
    """A row no PATCH has touched holds '' in each text preference, which
    UserResponse accepts; POST /user's own answer carries the same values."""
    for key, value in _UNSET_PREFERENCES.items():
        assert fresh_user_app.create_response[key] == value, key
    resp = await fresh_user_app.get(URL_USER_ME)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    for key, value in _UNSET_PREFERENCES.items():
        assert body[key] == value, key


async def test_patch_me_sets_and_clears_preferences(fresh_user_app):
    chosen = {
        "ui_language": UiLanguage.ES_MX,
        "ui_color_scheme": UiColorScheme.HIGH_CONTRAST,
        "ui_density": UiDensity.COMPACT,
        "ui_show_cli_commands": True,
    }
    resp = await fresh_user_app.patch(URL_USER_ME, json=chosen)
    assert resp.status_code == 200, resp.text
    for key, value in chosen.items():
        assert resp.json()[key] == value, key

    # Only ui_density is sent: the other preferences keep their values.
    resp = await fresh_user_app.patch(URL_USER_ME, json={"ui_density": UiDensity.UNSET})
    assert resp.status_code == 200, resp.text
    assert resp.json() == resp.json() | chosen | {"ui_density": UiDensity.UNSET}


@pytest.mark.parametrize(
    ("enum_cls", "column"),
    [
        (UiLanguage, "ui_language"),
        (UiColorScheme, "ui_color_scheme"),
        (UiDensity, "ui_density"),
    ],
)
async def test_patch_me_stores_every_preference_value(fresh_user_app, enum_cls, column):
    """Each StrEnum value passes the column's CHECK: a value the StrEnum has
    and the CHECK lacks fails the UPDATE."""
    for value in enum_cls:
        resp = await fresh_user_app.patch(URL_USER_ME, json={column: value})
        assert resp.status_code == 200, (value, resp.text)
        assert resp.json()[column] == value


# A value for each NOT NULL UserUpdate field (every field but orcid) other than
# its fresh-row default. Keyed against the model, so a new field fails the
# tests below until it is classified here.
_NOT_NULL_FIELD_VALUES = {
    "affiliation": "Knight Lab",
    "address": "9500 Gilman Dr",
    "phone": "+1-858-555-0100",
    "receive_processing_emails": False,
    "ui_language": UiLanguage.ES_MX,
    "ui_color_scheme": UiColorScheme.DARK,
    "ui_density": UiDensity.COMPACT,
    "ui_show_cli_commands": True,
}
# The column-backed fields; the `fill_empty` flag is not stored, and its null is
# tested with the flag's own tests.
_NOT_NULL_FIELDS = sorted(set(UserUpdate.model_fields) - {"orcid", "fill_empty"})


def test_not_null_field_values_cover_the_not_null_fields():
    assert set(_NOT_NULL_FIELD_VALUES) == set(_NOT_NULL_FIELDS)


def _assert_one_error_at(resp, field: str) -> dict:
    assert resp.status_code == 422, resp.text
    errors = resp.json()["detail"]
    assert [e["loc"] for e in errors] == [["body", field]], errors
    return errors[0]


@pytest.mark.parametrize(
    ("field", "value"),
    [("ui_language", "fr-FR"), ("ui_color_scheme", "solarized"), ("ui_density", "roomy")]
    + [(field, {"not": "a scalar"}) for field in _NOT_NULL_FIELDS],
)
async def test_patch_me_rejects_bad_value_with_one_error(fresh_user_app, field, value):
    """A value outside the set, or of the wrong type, is a 422 with exactly
    one error, at the field's own loc; the row is unchanged."""
    before = (await fresh_user_app.get(URL_USER_ME)).json()
    resp = await fresh_user_app.patch(URL_USER_ME, json={field: value})
    _assert_one_error_at(resp, field)
    after = await fresh_user_app.get(URL_USER_ME)
    assert after.json() == before


@pytest.mark.parametrize("field", _NOT_NULL_FIELDS)
async def test_patch_me_rejects_explicit_null(fresh_user_app, field):
    """An explicit null on a NOT NULL column is a 422 naming the field, not a
    NotNullViolationError at the UPDATE; the stored value is unchanged."""
    value = _NOT_NULL_FIELD_VALUES[field]
    resp = await fresh_user_app.patch(URL_USER_ME, json={field: value})
    assert resp.status_code == 200, resp.text
    resp = await fresh_user_app.patch(URL_USER_ME, json={field: None})
    error = _assert_one_error_at(resp, field)
    assert "must not be null" in error["msg"], error
    after = await fresh_user_app.get(URL_USER_ME)
    assert after.json()[field] == value


@pytest.mark.parametrize("field", _NOT_NULL_FIELDS)
async def test_patch_me_omitted_field_is_unchanged(fresh_user_app, field):
    value = _NOT_NULL_FIELD_VALUES[field]
    resp = await fresh_user_app.patch(URL_USER_ME, json={field: value})
    assert resp.status_code == 200, resp.text
    resp = await fresh_user_app.patch(URL_USER_ME, json={"orcid": "0000-0002-1825-0097"})
    assert resp.status_code == 200, resp.text
    assert resp.json()[field] == value


async def test_patch_me_null_orcid_clears_it(fresh_user_app):
    resp = await fresh_user_app.patch(URL_USER_ME, json={"orcid": "0000-0002-1825-0097"})
    assert resp.status_code == 200, resp.text
    resp = await fresh_user_app.patch(URL_USER_ME, json={"orcid": None})
    assert resp.status_code == 200, resp.text
    assert resp.json()["orcid"] is None


async def test_patch_me_refuses_columns_outside_the_allowlist(fresh_user_app, monkeypatch):
    """A UserUpdate field missing from _USER_UPDATABLE_COLS raises above the
    SET builder before any SQL runs."""
    from qiita_control_plane.routes import user as user_routes

    monkeypatch.setattr(
        user_routes,
        "_USER_UPDATABLE_COLS",
        user_routes._USER_UPDATABLE_COLS - {"ui_density"},
    )
    with pytest.raises(RuntimeError, match="ui_density"):
        await fresh_user_app.patch(URL_USER_ME, json={"ui_density": UiDensity.COMPACT})
    after = await fresh_user_app.get(URL_USER_ME)
    assert after.json()["ui_density"] == UiDensity.UNSET


# ---------------------------------------------------------------------------
# PATCH /user/me with fill_empty: the once-only copy of the Settings chosen
# before sign-in.
# ---------------------------------------------------------------------------


async def test_fill_empty_fills_only_empty_settings_and_stamps(fresh_user_app, postgres_pool):
    # Set in SQL: a PATCH writing it would stamp the profile, and the fill would 409.
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_density = $2 WHERE principal_idx = $1",
        fresh_user_app.create_response["principal_idx"],
        UiDensity.COMPACT.value,
    )
    resp = await fresh_user_app.patch(
        URL_USER_ME,
        json={
            "fill_empty": True,
            "ui_language": UiLanguage.ES_MX,
            "ui_density": UiDensity.COMFORTABLE,
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["ui_language"], body["ui_density"], body["ui_color_scheme"]) == (
        UiLanguage.ES_MX,
        UiDensity.COMPACT,
        UiColorScheme.UNSET,
    )
    assert body["ui_preferences_settled_at"] is not None
    assert (await fresh_user_app.get(URL_USER_ME)).json() == body


async def test_fill_empty_without_fields_only_stamps(fresh_user_app):
    resp = await fresh_user_app.patch(URL_USER_ME, json={"fill_empty": True})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["ui_preferences_settled_at"] is not None
    for key in UI_FILL_FIELDS:
        assert body[key] == "", key


async def test_a_second_fill_empty_changes_nothing_and_answers_409(fresh_user_app):
    first = await fresh_user_app.patch(URL_USER_ME, json={"fill_empty": True})
    assert first.status_code == 200, first.text
    # "Match my browser" after the stamp: '' is a choice a later fill must keep.
    resp = await fresh_user_app.patch(URL_USER_ME, json={"ui_language": ""})
    assert resp.status_code == 200, resp.text
    before = (await fresh_user_app.get(URL_USER_ME)).json()
    resp = await fresh_user_app.patch(
        URL_USER_ME, json={"fill_empty": True, "ui_language": UiLanguage.ES_MX}
    )
    assert resp.status_code == 409, resp.text
    assert "applies once" in resp.json()["detail"]
    assert "UI settings were settled at" in resp.json()["detail"]
    assert (await fresh_user_app.get(URL_USER_ME)).json() == before


@pytest.mark.parametrize(
    "extra",
    [{"affiliation": "UCSD"}, {"ui_show_cli_commands": True}, {"orcid": None}],
)
async def test_fill_empty_with_another_field_is_a_422(fresh_user_app, extra):
    before = (await fresh_user_app.get(URL_USER_ME)).json()
    resp = await fresh_user_app.patch(
        URL_USER_ME, json={"fill_empty": True, "ui_language": UiLanguage.ES_MX, **extra}
    )
    assert resp.status_code == 422, resp.text
    assert (await fresh_user_app.get(URL_USER_ME)).json() == before


async def test_fill_empty_null_is_a_422(fresh_user_app):
    resp = await fresh_user_app.patch(URL_USER_ME, json={"fill_empty": None})
    error = _assert_one_error_at(resp, "fill_empty")
    assert "must not be null" in error["msg"], error


async def test_fill_empty_false_is_an_ordinary_patch(fresh_user_app):
    resp = await fresh_user_app.patch(URL_USER_ME, json={"ui_density": UiDensity.COMPACT})
    assert resp.status_code == 200, resp.text
    resp = await fresh_user_app.patch(
        URL_USER_ME, json={"fill_empty": False, "ui_density": UiDensity.COMFORTABLE}
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["ui_density"] == UiDensity.COMFORTABLE


# ---------------------------------------------------------------------------
# PATCH /user/me without fill_empty: a write of a UI setting stamps the profile.
# ---------------------------------------------------------------------------


async def _stamp(pool, principal_idx: int):
    return await pool.fetchval(
        "SELECT ui_preferences_settled_at FROM qiita.user WHERE principal_idx = $1",
        principal_idx,
    )


@pytest.mark.parametrize(
    "update",
    [
        {"ui_language": UiLanguage.UNSET},
        {"ui_color_scheme": UiColorScheme.DARK},
        {"ui_density": UiDensity.COMPACT, "affiliation": "UCSD"},
    ],
)
async def test_a_ui_setting_write_stamps_an_unstamped_profile(fresh_user_app, update):
    """A write of any UI setting, '' included, sets the stamp, so a later fill
    answers 409 and changes nothing."""
    resp = await fresh_user_app.patch(URL_USER_ME, json=update)
    assert resp.status_code == 200, resp.text
    assert resp.json()["ui_preferences_settled_at"] is not None
    before = resp.json()
    resp = await fresh_user_app.patch(
        URL_USER_ME, json={"fill_empty": True, "ui_language": UiLanguage.ES_MX}
    )
    assert resp.status_code == 409, resp.text
    assert (await fresh_user_app.get(URL_USER_ME)).json() == before


async def test_a_ui_setting_write_keeps_an_existing_stamp(fresh_user_app, postgres_pool):
    principal_idx = fresh_user_app.create_response["principal_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.user SET ui_preferences_settled_at = now() - interval '1 day'"
        " WHERE principal_idx = $1",
        principal_idx,
    )
    stamp = await _stamp(postgres_pool, principal_idx)
    resp = await fresh_user_app.patch(URL_USER_ME, json={"ui_language": UiLanguage.ES_MX})
    assert resp.status_code == 200, resp.text
    assert await _stamp(postgres_pool, principal_idx) == stamp


@pytest.mark.parametrize(
    "update",
    [{"affiliation": "UCSD"}, {"ui_show_cli_commands": True}, {"orcid": None}],
)
async def test_a_write_of_no_ui_setting_leaves_the_stamp_unset(fresh_user_app, update):
    resp = await fresh_user_app.patch(URL_USER_ME, json=update)
    assert resp.status_code == 200, resp.text
    assert resp.json()["ui_preferences_settled_at"] is None


async def test_qiita_profile_set_language_stamps_the_profile(fresh_user_app, monkeypatch):
    """The body `qiita profile set --language ''` sends, sent to the route, sets the
    stamp."""
    import httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
    from qiita_control_plane.cli.user import main

    sent: list[dict] = []

    def capture(method, url, headers=None, json=None, params=None, timeout=None):
        sent.append(json)
        return httpx.Response(200, json={}, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", capture)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    rc = main(["--base-url", "https://test", "profile", "set", "--language", ""])
    assert (rc, sent) == (0, [{"ui_language": ""}])
    resp = await fresh_user_app.patch(URL_USER_ME, json=sent[0])
    assert resp.status_code == 200, resp.text
    assert resp.json()["ui_preferences_settled_at"] is not None


async def _lock_waiters(pool) -> int:
    return await pool.fetchval(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE wait_event_type = 'Lock' AND query LIKE 'UPDATE qiita.user SET%'"
    )


async def test_two_concurrent_fill_empty_calls_fill_once(fresh_user_app, postgres_pool):
    """Both calls wait on a lock held on the user's row, so both UPDATEs are queued
    when it is released: one fills and stamps, the other finds the stamp and
    answers 409, and the stored language is the one the first sent."""
    principal_idx = fresh_user_app.create_response["principal_idx"]
    async with postgres_pool.acquire() as holder:
        tr = holder.transaction()
        await tr.start()
        try:
            await holder.execute(
                "SELECT 1 FROM qiita.user WHERE principal_idx = $1 FOR UPDATE", principal_idx
            )
            calls = [
                asyncio.create_task(
                    fresh_user_app.patch(
                        URL_USER_ME, json={"fill_empty": True, "ui_language": language}
                    )
                )
                for language in (UiLanguage.ES_MX, UiLanguage.EN_US)
            ]
            for _ in range(200):
                if await _lock_waiters(postgres_pool) == 2:
                    break
                await asyncio.sleep(0.025)
            else:
                raise AssertionError("the two calls did not both wait on the row lock")
        finally:
            await tr.rollback()
        answers = await asyncio.gather(*calls)
    statuses = sorted(a.status_code for a in answers)
    assert statuses == [200, 409], [a.text for a in answers]
    (filled,) = [a for a in answers if a.status_code == 200]
    stored = (await fresh_user_app.get(URL_USER_ME)).json()
    assert stored["ui_language"] == filled.json()["ui_language"]

"""DB tests for the migration that adds `qiita.user.ui_preferences_settled_at`: the
up half sets it, to the migration's time, for an existing user whose profile holds a
UI setting and leaves it NULL for one whose UI settings are all '', whatever either
held before; the down half removes the column so the up half runs again. Each test
runs in a transaction it rolls back."""

import pytest

from qiita_control_plane.testing.db_seeds import seed_user_principal
from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261228000000_user_ui_preferences_settled_at.sql"

_COLUMN_COUNT = (
    "SELECT count(*) FROM information_schema.columns"
    " WHERE table_schema = 'qiita' AND table_name = 'user'"
    " AND column_name = 'ui_preferences_settled_at'"
)


@pytest.mark.parametrize(
    ("column", "value"),
    [("ui_language", "es-MX"), ("ui_color_scheme", "dark"), ("ui_density", "compact")],
)
async def test_up_stamps_a_user_with_a_ui_setting_and_not_one_without(postgres_pool, column, value):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            with_setting = await seed_user_principal(conn, prefix="settled-mig", suffix="set")
            without = await seed_user_principal(conn, prefix="settled-mig", suffix="unset")
            await conn.execute(
                f"UPDATE qiita.user SET {column} = $2 WHERE principal_idx = $1", with_setting, value
            )
            await conn.execute(
                "UPDATE qiita.user SET ui_preferences_settled_at = '2000-01-01T00:00:00Z'"
                " WHERE principal_idx = ANY($1::bigint[])",
                [with_setting, without],
            )
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            after_down = await conn.fetchval(_COLUMN_COUNT)
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            after_up = await conn.fetchval(_COLUMN_COUNT)
            stamped = {
                row["principal_idx"]: row["stamped_now"]
                for row in await conn.fetch(
                    "SELECT principal_idx, ui_preferences_settled_at = now() AS stamped_now"
                    " FROM qiita.user WHERE principal_idx = ANY($1::bigint[])",
                    [with_setting, without],
                )
            }
        finally:
            await tr.rollback()
    assert (after_down, after_up) == (0, 1)
    assert stamped == {with_setting: True, without: None}

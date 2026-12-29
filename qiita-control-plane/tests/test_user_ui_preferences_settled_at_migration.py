"""DB tests for the migration that adds `qiita.user.ui_preferences_settled_at`: an
existing user starts with it NULL, and the down half removes the column so the up
half runs again. Each test runs in a transaction it rolls back."""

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


async def test_down_drops_the_column_and_up_adds_it_null_for_an_existing_user(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await seed_user_principal(conn, prefix="merge-mig", suffix="u")
            await conn.execute(
                "UPDATE qiita.user SET ui_preferences_settled_at = now() WHERE principal_idx = $1",
                pidx,
            )
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            after_down = await conn.fetchval(_COLUMN_COUNT)
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            after_up = await conn.fetchval(_COLUMN_COUNT)
            stamp = await conn.fetchval(
                "SELECT ui_preferences_settled_at FROM qiita.user WHERE principal_idx = $1", pidx
            )
        finally:
            await tr.rollback()
    assert (after_down, after_up, stamp) == (0, 1, None)

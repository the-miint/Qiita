"""qiita.user's preference columns: each setting is NOT NULL with its default, and
`ui_preferences_settled_at` is a nullable timestamp with none. That each
text column's CHECK allows exactly its StrEnum's values is tested by the
TEXT/CHECK parity test (`TEXT_CHECK_TWINS`).
"""

import pytest

pytestmark = pytest.mark.db


async def test_user_ui_preference_columns(postgres_pool):
    rows = await postgres_pool.fetch(
        "SELECT column_name, data_type, is_nullable, column_default"
        "  FROM information_schema.columns"
        " WHERE table_schema = 'qiita' AND table_name = 'user'"
        "   AND column_name LIKE 'ui\\_%'"
    )
    cols = {r["column_name"]: (r["data_type"], r["is_nullable"], r["column_default"]) for r in rows}
    assert cols == {
        "ui_language": ("text", "NO", "''::text"),
        "ui_color_scheme": ("text", "NO", "''::text"),
        "ui_density": ("text", "NO", "''::text"),
        "ui_show_cli_commands": ("boolean", "NO", "false"),
        "ui_preferences_settled_at": ("timestamp with time zone", "YES", None),
    }

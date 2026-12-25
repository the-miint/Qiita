"""qiita.user's preference columns: each is NOT NULL with its default, and
each text column's CHECK, read through pg_get_constraintdef, allows exactly
its StrEnum's values.
"""

import re

import pytest
from qiita_common.models import UiColorScheme, UiDensity, UiLanguage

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
    }


@pytest.mark.parametrize(
    ("constraint", "enum_cls"),
    [
        ("user_ui_language_check", UiLanguage),
        ("user_ui_color_scheme_check", UiColorScheme),
        ("user_ui_density_check", UiDensity),
    ],
)
async def test_user_ui_preference_check_matches_strenum(postgres_pool, constraint, enum_cls):
    check_def = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(c.oid)"
        "  FROM pg_constraint c"
        "  JOIN pg_class ct ON ct.oid = c.conrelid"
        "  JOIN pg_namespace cn ON cn.oid = ct.relnamespace"
        " WHERE c.contype = 'c' AND cn.nspname = 'qiita' AND ct.relname = 'user'"
        "   AND c.conname = $1",
        constraint,
    )
    assert check_def is not None, constraint
    # The def reads CHECK ((col = ANY (ARRAY[''::text, 'en-US'::text, ...]))).
    quoted = set(re.findall(r"'([^']*)'::text", check_def))
    assert quoted == {v.value for v in enum_cls}, check_def

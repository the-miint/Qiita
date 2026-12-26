"""Each TEXT column whose CHECK mirrors a StrEnum allows exactly the enum's values.

The CHECK is read back through `pg_get_constraintdef`, which renders an
`IN (...)` list as `CHECK ((col = ANY (ARRAY['a'::text, 'b'::text])))`. These
twins are TEXT/CHECK rather than Postgres ENUMs, so `test_enum_parity` does not
cover them (CLAUDE.md, "Enum parity").
"""

import re
from enum import StrEnum

import pytest
from qiita_common.auth_constants import TokenOrigin
from qiita_common.models import (
    TraditionalKnowledgeAnswer,
    UiColorScheme,
    UiDensity,
    UiLanguage,
)

pytestmark = pytest.mark.db

# (table in the qiita schema, CHECK constraint, its StrEnum twin)
TEXT_CHECK_TWINS: list[tuple[str, str, type[StrEnum]]] = [
    ("api_token", "api_token_origin_check", TokenOrigin),
    ("user", "user_ui_language_check", UiLanguage),
    ("user", "user_ui_color_scheme_check", UiColorScheme),
    ("user", "user_ui_density_check", UiDensity),
    ("study", "study_traditional_knowledge_check", TraditionalKnowledgeAnswer),
]


@pytest.mark.parametrize(
    ("table", "constraint", "enum_cls"),
    TEXT_CHECK_TWINS,
    ids=[constraint for _, constraint, _ in TEXT_CHECK_TWINS],
)
async def test_text_check_allows_exactly_its_strenum(postgres_pool, table, constraint, enum_cls):
    check_def = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(c.oid)"
        "  FROM pg_constraint c"
        "  JOIN pg_class ct ON ct.oid = c.conrelid"
        "  JOIN pg_namespace cn ON cn.oid = ct.relnamespace"
        " WHERE c.contype = 'c' AND cn.nspname = 'qiita' AND ct.relname = $1"
        "   AND c.conname = $2",
        table,
        constraint,
    )
    assert check_def is not None, f"qiita.{table} has no CHECK {constraint}"
    assert set(re.findall(r"'([^']*)'::text", check_def)) == {v.value for v in enum_cls}, check_def

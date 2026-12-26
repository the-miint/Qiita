"""Each migration below bounds its lock waits with `SET LOCAL lock_timeout` before its
first `ALTER` or `CREATE`, so that a long transaction on a table it locks fails the
migration rather than leave it waiting. What queues behind such a wait, and the reason
for the bound's value, are in each file and in `20261223000000_api_token_origin.sql`."""

import re

import pytest

from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_up_sql

LOCK_BOUNDED_MIGRATIONS = (
    "20261223000000_api_token_origin.sql",
    "20261224000000_terms_acceptance.sql",
    "20261224000001_study_traditional_knowledge.sql",
    "20261225000000_work_ticket_started_at.sql",
    "20261225000001_work_ticket_dismissal.sql",
    "20261225000002_user_ui_preferences.sql",
)

_SET_LOCK_TIMEOUT = re.compile(r"(?im)^\s*SET\s+LOCAL\s+lock_timeout\b")
_FIRST_DDL = re.compile(r"(?im)^\s*(ALTER|CREATE)\b")


@pytest.mark.parametrize("name", LOCK_BOUNDED_MIGRATIONS)
def test_lock_timeout_is_set_before_the_first_alter_or_create(name):
    path = MIGRATIONS_DIR / name
    assert path.is_file(), f"{name} is not in {MIGRATIONS_DIR}"
    up = migrate_up_sql(path)
    ddl = _FIRST_DDL.search(up)
    assert ddl is not None, f"{name}: no ALTER or CREATE in its migrate:up"
    bound = _SET_LOCK_TIMEOUT.search(up, 0, ddl.start(1))
    assert bound is not None, (
        f"{name}: migrate:up reaches its first {ddl.group(1).upper()} without a"
        " SET LOCAL lock_timeout before it"
    )

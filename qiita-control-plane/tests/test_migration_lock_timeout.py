"""Each migration below opens its `migrate:up` half with a nonzero `SET LOCAL lock_timeout`,
inside the transaction dbmate runs the file in, so that a long transaction on a table it
locks fails the migration rather than leave it waiting. What queues behind such a wait is
in each file; the reason for the bound's value is in the migration that adds
api_token.origin."""

import re

import pytest

from qiita_control_plane.testing.migrations import (
    MIGRATIONS_DIR,
    migrate_up,
    strip_sql_comments,
)

LOCK_BOUNDED_MIGRATIONS = (
    "20261223000000_api_token_origin.sql",
    "20261224000000_terms_acceptance.sql",
    "20261224000001_study_traditional_knowledge.sql",
    "20261225000000_work_ticket_started_at.sql",
    "20261225000001_work_ticket_dismissal.sql",
    "20261225000002_user_ui_preferences.sql",
)

# dbmate's up marker, with its options: `transaction:false` runs the file outside a
# transaction, where SET LOCAL has no effect.
_UP_MARKER = re.compile(r"(?m)^--\s*migrate:up\b(?P<options>[^\n]*)")
# The value as Postgres reads it: a number, quoted or not, with an optional unit
# (no unit means milliseconds). Zero turns the bound off.
_LEADING_LOCK_TIMEOUT = re.compile(
    r"SET\s+LOCAL\s+lock_timeout\s*(?:=|\bTO\b)\s*"
    r"(?P<q>'?)(?P<number>\d+(?:\.\d+)?)\s*(?P<unit>us|ms|s|min|h|d)?(?P=q)\s*;",
    re.IGNORECASE,
)


def _lock_bound_refusal(sql: str) -> str | None:
    """Why `sql`'s `migrate:up` half does not open with a working lock bound, or None."""
    marker = _UP_MARKER.search(sql)
    if marker is None:
        return "no '-- migrate:up' line"
    if "transaction:false" in marker.group("options"):
        return "its migrate:up runs with transaction:false, where SET LOCAL has no effect"
    up = strip_sql_comments(migrate_up(sql)[marker.end() :]).lstrip()
    bound = _LEADING_LOCK_TIMEOUT.match(up)
    if bound is None:
        first = up.split(";", 1)[0].strip()[:60]
        return f"the first statement of its migrate:up is not SET LOCAL lock_timeout: {first!r}"
    if float(bound.group("number")) == 0:
        return "its SET LOCAL lock_timeout is 0, which turns the bound off"
    return None


@pytest.mark.parametrize("name", LOCK_BOUNDED_MIGRATIONS)
def test_migrate_up_opens_with_a_nonzero_lock_timeout(name):
    path = MIGRATIONS_DIR / name
    assert path.is_file(), f"{name} is not in {MIGRATIONS_DIR}"
    refusal = _lock_bound_refusal(path.read_text())
    assert refusal is None, f"{name}: {refusal}"


_GOOD_UP = "-- migrate:up\n\n-- why\nSET LOCAL lock_timeout = '3s';\nALTER TABLE t ADD c int;\n"


@pytest.mark.parametrize(
    "sql",
    [
        _GOOD_UP,
        "-- migrate:up\nset local lock_timeout to 3000;\nCREATE TABLE t ();\n",
        "-- migrate:up\nSET LOCAL lock_timeout = '3000ms';\nALTER TABLE t ADD c int;\n",
    ],
)
def test_lock_bound_check_accepts(sql):
    assert _lock_bound_refusal(sql) is None


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        (_GOOD_UP.replace("migrate:up", "migrate:up transaction:false"), "transaction:false"),
        (_GOOD_UP.replace("'3s'", "0"), "is 0"),
        (_GOOD_UP.replace("'3s'", "'0ms'"), "is 0"),
        (
            _GOOD_UP.replace("SET LOCAL", "LOCK TABLE qiita.user;\nSET LOCAL"),
            "first statement",
        ),
        (_GOOD_UP.replace("SET LOCAL", "SET"), "first statement"),
        ("-- migrate:up\nALTER TABLE t ADD c int;\n", "first statement"),
        ("ALTER TABLE t ADD c int;\n", "no '-- migrate:up'"),
    ],
)
def test_lock_bound_check_refuses(sql, reason):
    refusal = _lock_bound_refusal(sql)
    assert refusal is not None and reason in refusal, refusal

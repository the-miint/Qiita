"""Each migration below opens its `migrate:up` and `migrate:down` halves with a nonzero
`SET LOCAL lock_timeout`, inside the transaction dbmate runs each half in, so that a long
transaction on a table it locks fails the migration rather than leave it waiting. What
queues behind such a wait is in each file; the reason for the bound's value is in the
migration that adds api_token.origin."""

import re

import pytest

from qiita_control_plane.testing.migrations import (
    MIGRATIONS_DIR,
    migrate_down,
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
    "20261227000000_api_token_csrf_value.sql",
    "20261228000000_user_ui_preferences_settled_at.sql",
)

# dbmate's up and down markers, with their options. Under `transaction:false` dbmate opens no
# transaction; dbmate 2.32.0 on Postgres 17 still kept the SET LOCAL in effect for the
# file's later statements, through the implicit transaction Postgres gives a
# multi-statement query string, while the same statements sent one per query lose it
# (Postgres warns and the setting stays 0). The bound's scope would then depend on how
# the file is sent rather than on the migration, so the check refuses it.
_MARKERS = {
    half: re.compile(rf"(?m)^--\s*migrate:{half}\b(?P<options>[^\n]*)") for half in ("up", "down")
}
# The value as Postgres reads it: a number, quoted or not, with an optional unit
# (no unit means milliseconds). Zero turns the bound off. Postgres 17 rounds the value to
# whole milliseconds (`SHOW lock_timeout` gave 0 for '0.4ms', '500us' and '0.5', and 1ms
# for '0.6ms' and '999us'), so the check refuses anything below 1 ms.
_LEADING_LOCK_TIMEOUT = re.compile(
    r"SET\s+LOCAL\s+lock_timeout\s*(?:=|\bTO\b)\s*"
    r"(?P<q>'?)(?P<number>\d+(?:\.\d+)?)\s*(?P<unit>us|ms|s|min|h|d)?(?P=q)\s*;",
    re.IGNORECASE,
)
_MS_PER_UNIT = {"us": 0.001, "ms": 1, "s": 1000, "min": 60_000, "h": 3_600_000, "d": 86_400_000}


def _lock_bound_refusal(sql: str, source: str = "<sql>", half: str = "up") -> str | None:
    """Why `sql`'s `migrate:<half>` half (`up` or `down`) does not open with a working
    lock bound, or None.

    `source` names the file in a comment-stripping error."""
    marker = _MARKERS[half].search(sql)
    if marker is None:
        return f"no '-- migrate:{half}' line"
    if "transaction:false" in marker.group("options"):
        return (
            f"its migrate:{half} runs with transaction:false, where the scope of SET LOCAL "
            "depends on how the file is sent"
        )
    if half == "up":
        body = migrate_up(sql)[marker.end() :]
    else:
        body = migrate_down(sql)[len(marker.group("options")) :]
    body = strip_sql_comments(body, source=source).lstrip()
    bound = _LEADING_LOCK_TIMEOUT.match(body)
    if bound is None:
        first = body.split(";", 1)[0].strip()[:60]
        return f"the first statement of its migrate:{half} is not SET LOCAL lock_timeout: {first!r}"
    unit = (bound.group("unit") or "ms").lower()
    milliseconds = float(bound.group("number")) * _MS_PER_UNIT[unit]
    if milliseconds < 1:
        return (
            f"its SET LOCAL lock_timeout is {milliseconds:g} ms, below 1 ms; Postgres rounds "
            "it to whole milliseconds, and 0 turns the bound off"
        )
    return None


@pytest.mark.parametrize("half", ["up", "down"])
@pytest.mark.parametrize("name", LOCK_BOUNDED_MIGRATIONS)
def test_each_half_opens_with_a_nonzero_lock_timeout(name, half):
    path = MIGRATIONS_DIR / name
    assert path.is_file(), f"{name} is not in {MIGRATIONS_DIR}"
    refusal = _lock_bound_refusal(path.read_text(), source=name, half=half)
    assert refusal is None, f"{name}: {refusal}"


_GOOD_UP = "-- migrate:up\n\n-- why\nSET LOCAL lock_timeout = '3s';\nALTER TABLE t ADD c int;\n"


@pytest.mark.parametrize(
    "sql",
    [
        _GOOD_UP,
        "-- migrate:up\nset local lock_timeout to 3000;\nCREATE TABLE t ();\n",
        "-- migrate:up\nSET LOCAL lock_timeout = '3000ms';\nALTER TABLE t ADD c int;\n",
        _GOOD_UP.replace("'3s'", "'1ms'"),
        _GOOD_UP.replace("'3s'", "'1000us'"),
        _GOOD_UP.replace("'3s'", "'0.001s'"),
    ],
)
def test_lock_bound_check_accepts(sql):
    assert _lock_bound_refusal(sql) is None


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        (_GOOD_UP.replace("migrate:up", "migrate:up transaction:false"), "transaction:false"),
        (_GOOD_UP.replace("'3s'", "0"), "is 0"),
        (_GOOD_UP.replace("'3s'", "'0ms'"), "is 0 ms"),
        (_GOOD_UP.replace("'3s'", "'0.4ms'"), "is 0.4 ms"),
        (_GOOD_UP.replace("'3s'", "'500us'"), "is 0.5 ms"),
        (_GOOD_UP.replace("'3s'", "'999us'"), "below 1 ms"),
        (_GOOD_UP.replace("'3s'", "0.5"), "below 1 ms"),
        (_GOOD_UP.replace("'3s'", "'0.0004s'"), "below 1 ms"),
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


_GOOD_DOWN = (
    _GOOD_UP + "\n-- migrate:down\n\n-- why\nSET LOCAL lock_timeout = '3s';\nDROP TABLE t;\n"
)


def test_lock_bound_check_accepts_a_bounded_down_half():
    assert _lock_bound_refusal(_GOOD_DOWN, half="down") is None


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        (_GOOD_UP + "\n-- migrate:down\nDROP TABLE t;\n", "first statement of its migrate:down"),
        (_GOOD_DOWN.replace("migrate:down", "migrate:down transaction:false"), "transaction:false"),
        (_GOOD_DOWN.rsplit("'3s'", 1)[0] + "0;\nDROP TABLE t;\n", "is 0"),
        (_GOOD_UP, "no '-- migrate:down'"),
    ],
)
def test_lock_bound_check_refuses_a_down_half(sql, reason):
    refusal = _lock_bound_refusal(sql, half="down")
    assert refusal is not None and reason in refusal, refusal


def test_lock_bound_check_names_the_file_in_a_parse_error():
    with pytest.raises(AssertionError, match=r"^m\.sql: "):
        _lock_bound_refusal("-- migrate:up\nSELECT 'unterminated;\n", source="m.sql")

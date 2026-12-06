"""`linked_krepp_version` against a stand-in `miint_versions()` (a table macro), so the
row-count cases run without miint loaded."""

import duckdb
import pytest

from qiita_common.krepp import linked_krepp_version


def _conn(rows: list[tuple[str, str]]) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    conn.execute("CREATE TABLE v (library VARCHAR, version VARCHAR)")
    if rows:
        conn.executemany("INSERT INTO v VALUES (?, ?)", rows)
    conn.execute("CREATE MACRO miint_versions() AS TABLE SELECT * FROM v")
    return conn


def test_returns_the_one_row_and_leaves_no_part_read_result():
    with _conn([("krepp-version", "v0.12.3"), ("duckdb", "2.0.0")]) as conn:
        assert linked_krepp_version(conn) == "v0.12.3"
        # A part-read result left on the connection makes DuckDB refuse a register
        # (`qiita_common.duckdb_relation`).
        conn.register("t", conn.sql("SELECT 1"))


@pytest.mark.parametrize("n", [0, 2])
def test_raises_unless_exactly_one_row(n):
    with (
        _conn([("krepp-version", f"v{i}") for i in range(n)]) as conn,
        pytest.raises(RuntimeError, match=f"{n} krepp-version row"),
    ):
        linked_krepp_version(conn)

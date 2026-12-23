"""`linked_sortmerna_version` against a stand-in `miint_versions()` (a table macro), so
the row-count cases run without miint loaded."""

import duckdb
import pytest

from qiita_common.sortmerna_constants import linked_sortmerna_version


@pytest.mark.parametrize("n", [0, 2])
def test_raises_unless_exactly_one_row(n):
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE MACRO miint_versions() AS TABLE"
            f" SELECT 'sortmerna' AS library, 'v' || i AS version FROM range({n}) t(i)"
        )
        with pytest.raises(RuntimeError, match=f"{n} sortmerna row"):
            linked_sortmerna_version(conn)

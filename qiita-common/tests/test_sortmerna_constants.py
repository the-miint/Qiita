"""`linked_sortmerna_version` against a stand-in `miint_versions()` (a table macro), so
the row-count cases run without miint loaded, and `sortmerna_build_mismatch`."""

import duckdb
import pytest

from qiita_common.sortmerna_constants import (
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
    linked_sortmerna_version,
    sortmerna_build_mismatch,
)


@pytest.mark.parametrize("n", [0, 2])
def test_raises_unless_exactly_one_row(n):
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE MACRO miint_versions() AS TABLE"
            f" SELECT 'sortmerna' AS library, 'v' || i AS version FROM range({n}) t(i)"
        )
        with pytest.raises(RuntimeError, match=f"{n} sortmerna row"):
            linked_sortmerna_version(conn)


_WANTED = {SORTMERNA_VERSION_PARAM: "4.3.7", SORTMERNA_SEED_WIN_LEN_PARAM: 18}


def test_a_build_recording_what_is_wanted_matches():
    """Keys besides the two compared, as a folder's params hold, are ignored."""
    assert sortmerna_build_mismatch({**_WANTED, "sha256sums_sha256": "ab"}, _WANTED) is None


@pytest.mark.parametrize(
    ("built", "said"),
    [
        ({SORTMERNA_VERSION_PARAM: "4.3.6"}, "built by SortMeRNA 4.3.6 at seed length 18"),
        ({SORTMERNA_SEED_WIN_LEN_PARAM: 20}, "built by SortMeRNA 4.3.7 at seed length 20"),
    ],
    ids=["version", "seed"],
)
def test_a_build_differing_in_either_names_both_sides(built, said):
    mismatch = sortmerna_build_mismatch({**_WANTED, **built}, _WANTED)
    assert mismatch.startswith(said)
    assert mismatch.endswith("runs SortMeRNA 4.3.7 at seed length 18")


def test_a_build_recording_neither_is_a_mismatch():
    assert sortmerna_build_mismatch({}, _WANTED) == (
        "built by SortMeRNA None at seed length None; the loaded miint runs SortMeRNA 4.3.7"
        " at seed length 18"
    )

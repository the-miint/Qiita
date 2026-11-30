"""jobs._phylogeny.tree_difference on hand-written node tables: what counts as the
same tree."""

from __future__ import annotations

import duckdb
import pytest

from qiita_compute_orchestrator.jobs._phylogeny import (
    BRANCH_LENGTH_RELATIVE_TOLERANCE,
    tree_difference,
)

# (node_index, parent_index, edge_id, branch_length, is_tip, name): ((a,b),c);
_NODES = [
    (0, 2, 0, 0.0881043, True, "a"),
    (1, 2, 1, 0.13357166, True, "b"),
    (2, 4, 2, 0.5, False, ""),
    (3, 4, 3, 0.25, True, "c"),
    (4, None, 4, None, False, ""),
]


def _table(conn: duckdb.DuckDBPyConnection, name: str, nodes) -> None:
    conn.execute(
        f"CREATE TABLE {name} (node_index BIGINT, parent_index BIGINT, edge_id BIGINT,"
        " branch_length DOUBLE, is_tip BOOLEAN, name VARCHAR)"
    )
    conn.executemany(f"INSERT INTO {name} VALUES (?, ?, ?, ?, ?, ?)", nodes)


def _diff(actual_nodes, **kw):
    conn = duckdb.connect()
    _table(conn, "expected", _NODES)
    _table(conn, "actual", actual_nodes)
    return tree_difference(conn, "expected", "actual", **kw)


def _with_length(i: int, length: float | None):
    return [n if n[0] != i else (*n[:3], length, *n[4:]) for n in _NODES]


def test_the_same_tree_is_the_same():
    assert _diff(_NODES).same


def test_lengths_an_ulp_apart_are_the_same():
    # 0.08810430000000001 is the double after 0.0881043 (duckdb-miint#508).
    assert _diff(_with_length(0, 0.08810430000000001)).same


@pytest.mark.parametrize("factor", [1 + 1e-8, 1 - 1e-8, 1 + 100 * BRANCH_LENGTH_RELATIVE_TOLERANCE])
def test_lengths_further_apart_differ(factor):
    diff = _diff(_with_length(1, 0.13357166 * factor))
    assert not diff.same and diff.missing == 1
    assert diff.examples == ["edge 1 under edge 2, length 0.13357166, tip b"]


def test_a_length_against_none_differs():
    assert _diff(_with_length(0, None)).missing == 1
    assert _diff(_with_length(4, 0.1)).missing == 1


def test_lengths_are_ignored_on_request():
    diff = _diff(_with_length(1, 9.0), compare_lengths=False)
    assert diff.same
    assert diff.examples == []


def test_another_numbering_differs_with_lengths_ignored():
    renumbered = [(*n[:2], n[2] + 10, *n[3:]) for n in _NODES]
    diff = _diff(renumbered, compare_lengths=False)
    assert diff.missing == 5
    assert diff.examples[0] == "edge 0 under edge 2, tip a"


def test_nodes_sharing_edge_numbers_and_tip_pair_one_to_one():
    # Two unnumbered internal nodes under the root: without pairing, both of expected's
    # 0.1 nodes would match actual's one 0.1 and the trees would read as the same.
    twice = [
        (0, 2, None, 0.1, False, ""),
        (1, 2, None, 0.1, False, ""),
        (2, None, 5, None, False, ""),
    ]
    other = [twice[0], (1, 2, None, 0.2, False, ""), twice[2]]
    conn = duckdb.connect()
    _table(conn, "expected", twice)
    _table(conn, "actual", other)
    diff = tree_difference(conn, "expected", "actual")
    assert diff.missing == 1
    assert diff.examples == ["edge none under edge 5, length 0.1"]

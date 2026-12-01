"""Comparing two phylogenies as a placement sees them.

Both tables have `read_newick`'s row shape (`node_index`, `parent_index`,
`edge_id`, `branch_length`, `is_tip`, `name`). A placement names an edge by its
number, so two trees are the same tree for placement when every node has the same
edge number, the same parent edge number, the same branch length (within
BRANCH_LENGTH_RELATIVE_TOLERANCE) and, at a tip, the same name: the same topology
numbered another way joins placements to the wrong edges, and a placement's
`distal_length` is a position along its edge, computed on those lengths. Internal
labels and the order of a node's children are not compared; a placement's meaning
does not depend on them.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

# Two branch lengths are the same length when they differ by at most this fraction of
# the larger. A tree that went through text can hold lengths a few ulps (about 1e-16 of
# the length each) from the doubles it was written from: miint's Newick writer, which
# writes a krepp index's tree, prints 15 significant digits (duckdb-miint#508). The
# tolerance is about 1e4 ulp, so a tree whose lengths moved by more than 1e-12 of
# themselves, rounding to fewer digits included, is still another tree.
BRANCH_LENGTH_RELATIVE_TOLERANCE = 1e-12

# Each node's shape, and its rank among the nodes with the same edge number, parent
# edge number and tip, ordered by length, so two trees' nodes pair one to one.
_SHAPE = (
    "SELECT *, row_number() OVER (PARTITION BY edge_id, parent_edge_id, tip"
    " ORDER BY branch_length NULLS FIRST) AS node_rank"
    " FROM (SELECT c.edge_id, p.edge_id AS parent_edge_id, c.branch_length,"
    " CASE WHEN c.is_tip THEN c.name END AS tip"
    " FROM {t} c LEFT JOIN {t} p ON c.parent_index = p.node_index)"
)

_SAME_LENGTH = (
    "(e.branch_length IS NULL AND a.branch_length IS NULL)"
    " OR abs(e.branch_length - a.branch_length)"
    " <= {tolerance} * greatest(abs(e.branch_length), abs(a.branch_length))"
)


@dataclass(frozen=True)
class TreeDifference:
    """`missing`: how many of `expected`'s nodes have no match in `actual` (see
    `tree_difference`); `examples`: up to five of them, described; the two node
    counts."""

    missing: int
    examples: list[str]
    expected_nodes: int
    actual_nodes: int

    @property
    def same(self) -> bool:
        return self.missing == 0 and self.expected_nodes == self.actual_nodes


def tree_difference(
    conn: duckdb.DuckDBPyConnection,
    expected: str,
    actual: str,
    *,
    compare_lengths: bool = True,
) -> TreeDifference:
    """Compare the trees in tables `expected` and `actual`. A node of `expected` is
    missing when `actual` has no node with its edge number, parent edge number and tip
    name and, with `compare_lengths`, a length within BRANCH_LENGTH_RELATIVE_TOLERANCE
    of its own; nodes sharing all three pair in order of length. With equal node
    counts, no missing node means the two trees are the same."""
    same_length = (
        _SAME_LENGTH.format(tolerance=BRANCH_LENGTH_RELATIVE_TOLERANCE)
        if compare_lengths
        else "true"
    )
    diff = (
        f"SELECT e.* FROM ({_SHAPE.format(t=expected)}) e"
        f" ANTI JOIN ({_SHAPE.format(t=actual)}) a"
        " ON e.edge_id IS NOT DISTINCT FROM a.edge_id"
        " AND e.parent_edge_id IS NOT DISTINCT FROM a.parent_edge_id"
        " AND e.tip IS NOT DISTINCT FROM a.tip AND e.node_rank = a.node_rank"
        f" AND ({same_length})"
    )
    length = (
        " || ', length ' || coalesce(CAST(branch_length AS VARCHAR), 'none')"
        if compare_lengths
        else ""
    )
    describe = (
        "SELECT 'edge ' || coalesce(CAST(edge_id AS VARCHAR), 'none')"
        " || ' under edge ' || coalesce(CAST(parent_edge_id AS VARCHAR), 'none')"
        f"{length} || coalesce(', tip ' || tip, '')"
        f" FROM ({diff}) ORDER BY edge_id NULLS FIRST, parent_edge_id NULLS FIRST, tip NULLS FIRST"
    )
    (missing,) = conn.execute(f"SELECT count(*) FROM ({diff})").fetchone()
    examples = [r[0] for r in conn.execute(f"{describe} LIMIT 5").fetchall()] if missing else []
    expected_nodes, actual_nodes = conn.execute(
        f"SELECT (SELECT count(*) FROM {expected}), (SELECT count(*) FROM {actual})"
    ).fetchone()
    return TreeDifference(missing, examples, expected_nodes, actual_nodes)

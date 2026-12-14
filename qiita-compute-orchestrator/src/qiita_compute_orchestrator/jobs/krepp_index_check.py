"""The first step of `reference-index-register`: check a krepp build that was made
outside Qiita and placed at its master path, and hand its JEST tree to the step that
makes JEST's nulls from it.

The build is a folder at ``PATH_DERIVED/references/{reference_idx}/krepp/{build_label}/``
(``derived_store.krepp_build_relpath``) holding ``index/`` and ``jest/labelled.nwk``
(``krepp_build``). With `from_build_label`, this step first makes the folder from that
build of the same reference (``krepp_build.link_build``), for new nulls over its index.
Checks, cheapest first, before the nulls are made:

- its settings and tree can be read (``krepp_build.inventory_index``), and it holds
  no file that is not part of a build (``krepp_build.stray_files``), and the job's
  account owns every file;
- its tree is the reference's tree as a placement sees it
  (``_phylogeny.tree_difference``): every edge number, parent edge number, branch
  length and tip name (``_phylogeny`` says why each counts). The reference's tree
  must be fully numbered
  (``POST /reference/{idx}/phylogeny/mint-edge-id``);
- JEST's tree (``labelled.nwk``) carries the same edges. Its branch lengths are not
  compared: JEST reads the file for its edge numbers and clade labels.

Output `jest_tree`: a copy of ``labelled.nwk`` in the step's workspace, for the
`jest_nulls` container step (``workflows/assembly-placement/jest_nulls.sh``): a
container step reads step outputs, not the build folder.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import duckdb
from pydantic import BaseModel

from ..config import get_settings
from ..data_plane_client import open_reference_phylogeny_stream
from ..derived_store import KREPP_INDEX_SUBDIR, krepp_build_relpath, relative_path_under
from ..krepp_build import (
    JEST_LABELLED_TREE,
    JEST_NULL_FORMATS,
    KreppBuildInvalid,
    inventory_index,
    link_build,
    stray_files,
)
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import all_files, default_threads
from ..publish import PARTIAL_SUFFIX
from ._phylogeny import tree_difference

_TREE_COLUMNS = "node_index, parent_index, edge_id, branch_length, is_tip, name"

# DuckDB's memory_limit for the tree comparison, under SLURM sized to the step's
# allocation by resolve_duckdb_memory_gb; this is the off-SLURM ceiling, the step's
# `mem_gb`.
_DUCKDB_MEMORY_GB = 8


class Inputs(BaseModel):
    """`reference_idx` and `work_ticket_idx` are injected scope scalars;
    `build_label` names the folder (one path segment); `from_build_label`, when given,
    names the build to make it from."""

    reference_idx: int
    work_ticket_idx: int
    build_label: str
    from_build_label: str | None = None


async def check_trees(
    conn: duckdb.DuckDBPyConnection, reference_idx: int, folder: Path, tree_file: str
) -> None:
    """Raise KreppBuildInvalid unless the build's tree, and JEST's tree by its
    edges, are the reference's tree in the lake."""
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE krepp_tree AS SELECT {_TREE_COLUMNS} FROM read_newick(?)",
        [str(folder / tree_file)],
    )
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE jest_tree AS SELECT {_TREE_COLUMNS} FROM read_newick(?)",
        [str(folder / JEST_LABELLED_TREE)],
    )
    async with open_reference_phylogeny_stream(conn, reference_idx=reference_idx) as rel:
        conn.execute(f"CREATE OR REPLACE TEMP TABLE lake_tree AS SELECT {_TREE_COLUMNS} FROM {rel}")
    nodes, unnumbered = conn.execute(
        "SELECT count(*), count(*) FILTER (edge_id IS NULL) FROM lake_tree"
    ).fetchone()
    if nodes == 0:
        raise KreppBuildInvalid("tree", f"reference {reference_idx} has no phylogeny in the lake")
    if unnumbered:
        raise KreppBuildInvalid(
            "tree",
            f"{unnumbered} of reference {reference_idx}'s {nodes} tree nodes have no edge_id;"
            f" number them first (POST /reference/{reference_idx}/phylogeny/mint-edge-id)",
        )
    for table, what, lengths in (
        ("krepp_tree", f"the build's tree ({tree_file})", True),
        ("jest_tree", f"JEST's labeled tree ({JEST_LABELLED_TREE})", False),
    ):
        diff = tree_difference(conn, "lake_tree", table, compare_lengths=lengths)
        if not diff.same:
            raise KreppBuildInvalid(
                "tree",
                f"{what} is not reference {reference_idx}'s tree: {diff.actual_nodes} nodes to"
                f" the reference's {diff.expected_nodes}, and {diff.missing} of the reference's"
                f" nodes have no match (e.g. {diff.examples})",
            )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    derived = get_settings().path_derived
    folder = relative_path_under(
        derived, krepp_build_relpath(inputs.reference_idx, inputs.build_label)
    )
    if inputs.from_build_label is not None:
        source = relative_path_under(
            derived, krepp_build_relpath(inputs.reference_idx, inputs.from_build_label)
        )
        link_build(source, folder)
    inventory = inventory_index(folder / KREPP_INDEX_SUBDIR)
    if not (folder / JEST_LABELLED_TREE).is_file():
        raise KreppBuildInvalid("inventory", f"{JEST_LABELLED_TREE} is missing")
    # A `.partial` null that a killed sealing step left is removed when the sealing
    # step copies that null again (krepp_build.copy_unless_present).
    stray = [
        rel
        for rel in stray_files(folder, inventory)
        if rel.removesuffix(PARTIAL_SUFFIX) not in JEST_NULL_FORMATS
    ]
    if stray:
        raise KreppBuildInvalid("inventory", f"files that are not part of a build: {stray}")
    # Sealing makes every file read-only (krepp_build.write_build_files), and only a
    # file's owner may change its mode: checked here, before the nulls and the hashing.
    uid = os.geteuid()
    others = [rel for rel in all_files(folder) if (folder / rel).stat().st_uid != uid]
    if others:
        raise KreppBuildInvalid(
            "owner",
            f"{len(others)} files are not owned by the job's account (uid {uid}), which"
            f" sealing makes read-only, e.g. {others[:5]}",
        )
    threads = default_threads()
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(
            conn,
            duckdb_tmp,
            memory_gb=resolve_duckdb_memory_gb(_DUCKDB_MEMORY_GB, threads=threads),
            threads=threads,
        )
        await check_trees(conn, inputs.reference_idx, folder, inventory.tree_file)
    tree = workspace / Path(JEST_LABELLED_TREE).name
    shutil.copyfile(folder / JEST_LABELLED_TREE, tree)
    return {"jest_tree": tree}

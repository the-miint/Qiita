"""What the placement steps share: the build they read, the placer they load, the run's
contigs, and one `place_krepp` call
(https://the-miint.github.io/duckdb-miint/phylogeny/).

The build is the one the control plane fixed the ticket to (`runner._placement`),
read through the node cache (`node_cache.materialize`), so a job on a node with
PATH_NODE_LOCAL reads the node's copy. The contigs are the assembly run's, streamed
from the lake (`open_assembly_chunk_stream`), never read from another step's files.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import duckdb
from qiita_common.krepp import KREPP_VERSION_SQL
from qiita_common.placement_constants import PLACER_SETTINGS

from ..data_plane_client import open_assembly_chunk_stream
from ..derived_store import KREPP_INDEX_SUBDIR
from ..krepp_build import MANIFEST_TREE_FILE_KEY
from ..node_cache import MANIFEST, materialize
from ..subject import stage_subject

# `place_krepp`'s output columns after `fragment`, in its order (miint docs above).
CANDIDATE_COLUMNS = (
    "edge_num",
    "likelihood",
    "like_weight_ratio",
    "distal_length",
    "pendant_length",
    "distance",
)


# DuckDB's memory_limit in the placement steps: the off-SLURM ceiling and the cap that
# `resolve_duckdb_memory_gb` resolves it from. DuckDB holds one run's contigs; krepp
# memory-maps the index outside DuckDB's limit, and the step's allocation is sized for
# that (the workflow YAML's resources). Neither value is measured for these steps.
DUCKDB_MEMORY_GB = 8
DUCKDB_CAP_GB = 16


@dataclass(frozen=True)
class Build:
    """A krepp build as a job reads it: where its folder is on this node, and the
    index's tree file that registration compared with the reference's tree."""

    reference_index_idx: int
    folder: Path
    tree: Path

    @property
    def index_dir(self) -> Path:
        return self.folder / KREPP_INDEX_SUBDIR


def open_build(reference_index_idx: str, relpath: str, sums_sha256: str) -> Build:
    """The build the ticket is fixed to, checked (`node_cache.verify_sealed`) and,
    with PATH_NODE_LOCAL set, copied to this node on first use."""
    folder = materialize(relpath, sums_sha256)
    manifest = json.loads((folder / MANIFEST).read_text())
    return Build(
        reference_index_idx=int(reference_index_idx),
        folder=folder,
        tree=folder / manifest[MANIFEST_TREE_FILE_KEY],
    )


def require_placer_version(conn: duckdb.DuckDBPyConnection, minted: str) -> None:
    """Refuse unless the loaded miint's krepp (`KREPP_VERSION_SQL`) is `minted`, the
    placer version the placement's processing was minted for (`runner._placement` in
    the control plane, which reads the control plane's staged miint)."""
    row = conn.execute(KREPP_VERSION_SQL).fetchone()
    if row is None:
        raise RuntimeError("the loaded miint reports no krepp-version row in miint_versions()")
    if row[0] != minted:
        raise RuntimeError(
            f"the placement was minted for krepp {minted!r}; the miint loaded here links"
            f" {row[0]!r}, and one placement uses one krepp"
        )


async def stage_contigs(
    conn: duckdb.DuckDBPyConnection, *, prep_sample_idx: int, processing_idx: int, table: str
) -> int:
    """Stream the run's contigs into `table` (`read_id` = feature_idx, `sequence1`) and
    return how many there are."""
    async with open_assembly_chunk_stream(
        conn, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    ) as chunks:
        return stage_subject(conn, chunks, subject_table=table)


# The `place_krepp` batching arguments a step may set; `place` writes them into the SQL
# text, with `PLACER_SETTINGS`. They are not in the placement's processing params:
# miint's docs say `batch_size` changes how the work is split, not the placements, and
# `tests/jobs/test_placement_jobs.py` pins that for both.
PLACE_KREPP_BATCH_SETTINGS = frozenset({"batch_size", "batch_bases"})


def place_krepp_batch_settings(batch_size: int | None, batch_bases: int | None) -> dict[str, str]:
    """The `place_krepp` batching arguments a step sets, as text for
    `placement_run.placer_batch_settings`. An unset one keeps miint's default."""
    settings = {}
    if batch_size is not None:
        settings["batch_size"] = str(batch_size)
    if batch_bases is not None:
        settings["batch_bases"] = str(batch_bases)
    return settings


def place(
    conn: duckdb.DuckDBPyConnection,
    *,
    query_table: str,
    index_dir: Path,
    tree: Path,
    batch_settings: dict[str, str],
    out_table: str,
) -> None:
    """`out_table`: every candidate edge `place_krepp` returns for `query_table`'s
    queries, with `fragment` renamed `read_id`, called with `PLACER_SETTINGS` and
    `batch_settings`. A query krepp cannot place has no row. Raises unless every
    `edge_num` is an edge of `tree` (`refuse_edges_not_in_tree`)."""
    unknown = set(batch_settings) - PLACE_KREPP_BATCH_SETTINGS
    if unknown:
        raise ValueError(
            f"place_krepp batch settings {sorted(unknown)} are not"
            f" {sorted(PLACE_KREPP_BATCH_SETTINGS)}"
        )
    named = "".join(f", {key} := {value}" for key, value in PLACER_SETTINGS.items()) + "".join(
        f", {key} := {int(value)}" for key, value in batch_settings.items()
    )
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE {out_table} AS"
        f" SELECT fragment AS read_id, {', '.join(CANDIDATE_COLUMNS)}"
        f" FROM place_krepp(query_table := '{query_table}', index_path := ?{named})",
        [str(index_dir)],
    )
    refuse_edges_not_in_tree(conn, out_table, tree)


def refuse_edges_not_in_tree(conn: duckdb.DuckDBPyConnection, placed: str, tree: Path) -> None:
    """Raise unless every `edge_num` in `placed` is an `edge_id` of `tree`, read with
    miint's `read_newick`.

    krepp stores an edge number as unsigned 32-bit, so a tree numbered outside that
    range places on a wrapped number (-5 comes back as 4294967291) with no error
    (duckdb-miint#522). The live build w43_r0-25 is not affected (its 26 index trees and
    JEST's tree each number 392,123 edges, 0 to 392,122, measured on the deploy host);
    this refuses a build that is. The tree is the index's own (`Build.tree`), the one
    krepp numbers its placements by, which registration compared edge for edge with
    the reference's tree (`jobs/krepp_index_register.py`); reading it needs no file
    beyond the build the step already opens."""
    n_edges, outside, example = conn.execute(
        f"""
        WITH tree_edge AS (SELECT edge_id FROM read_newick(?) WHERE edge_id IS NOT NULL),
        outside AS (
            SELECT p.edge_num FROM {placed} p ANTI JOIN tree_edge t ON p.edge_num = t.edge_id)
        SELECT (SELECT count(*) FROM tree_edge), count(*), min(edge_num) FROM outside
        """,
        [str(tree)],
    ).fetchone()
    if n_edges == 0:
        raise RuntimeError(f"the build's tree {tree} numbers no edge")
    if outside:
        raise RuntimeError(
            f"place_krepp returned {outside} candidate edge(s) whose edge_num is not an"
            f" edge of the build's tree {tree}, e.g. {example} (duckdb-miint#522)"
        )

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
from pydantic import BaseModel
from qiita_common.krepp import KREPP_VERSION_SQL
from qiita_common.placement_constants import (
    JEST_POST_ALPHA_BINDING,
    JEST_PRE_ALPHA_BINDING,
    JEST_VERSION_BINDING,
    NJOIN_GAP_BASES_BINDING,
    PLACER_SETTINGS,
    PLACER_VERSION_BINDING,
)

from ..data_plane_client import open_assembly_chunk_stream
from ..derived_store import KREPP_INDEX_SUBDIR
from ..krepp_build import MANIFEST_TREE_FILE_KEY
from ..node_cache import MANIFEST, materialize
from ..subject import stage_subject

# Which placement step records the minted settings and which refuses a record that
# differs (`require_recorded_as_minted`). The runner binds these to `contig_place`,
# which records them in `placement_info`: it loads the placer version, and writes the
# JEST alphas into `jest_inputs/settings.json` for the `jest_filter` container, which
# neither records nor checks a setting. `njoin_place` refuses a `placement_info` that
# records other values than its own bindings, and records the N-join gap beside them in
# `njoin_info` (`NJOIN_PLACE_SETTINGS`); `placement_load` refuses an `njoin_info` that
# records other values than its bindings. Each name is the step's `Inputs` field and the key it is
# recorded under.
CONTIG_PLACE_SETTINGS = (
    PLACER_VERSION_BINDING,
    JEST_VERSION_BINDING,
    JEST_PRE_ALPHA_BINDING,
    JEST_POST_ALPHA_BINDING,
)
NJOIN_PLACE_SETTINGS = (*CONTIG_PLACE_SETTINGS, NJOIN_GAP_BASES_BINDING)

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
    the control plane, which reads the control plane's staged miint).

    Read with `fetchall()`, not `fetchone()`: the caller next registers the contig
    stream on `conn`, which a part-read result refuses (`qiita_common.duckdb_relation`)."""
    rows = conn.execute(KREPP_VERSION_SQL).fetchall()
    if not rows:
        raise RuntimeError("the loaded miint reports no krepp-version row in miint_versions()")
    [(linked,)] = rows
    if linked != minted:
        raise RuntimeError(
            f"the placement was minted for krepp {minted!r}; the miint loaded here links"
            f" {linked!r}, and one placement uses one krepp"
        )


def require_recorded_as_minted(
    recorded: dict, inputs: BaseModel, keys: tuple[str, ...], *, by: str
) -> None:
    """Refuse unless `recorded`, what the earlier step `by` recorded it applied, holds
    each of `keys` with the value this step was bound, the placement's minted value
    (`qiita_common.placement_constants.PLACEMENT_SETTING_BINDINGS`). A redrive keeps
    the steps that completed and binds the settings of the processing it mints, so
    the two differ when a setting changed between dispatches."""
    differ = [key for key in keys if recorded.get(key) != getattr(inputs, key)]
    if differ:
        raise RuntimeError(
            f"{by} recorded "
            + ", ".join(f"{key}={recorded.get(key)!r}" for key in differ)
            + "; the placement was minted for "
            + ", ".join(f"{key}={getattr(inputs, key)!r}" for key in differ)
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


# The `place_krepp` batching arguments a step may set
# (https://the-miint.github.io/duckdb-miint/phylogeny/#phylogenetic-placement-krepp);
# `place` writes them into the SQL text, with `PLACER_SETTINGS`. They are not in the
# placement's processing params, and `placement_run.placer_batch_settings` records
# them: they change how the work is split, not the placements, which a test pins for
# both on this placer.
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
    miint's `read_newick`. It refuses a build whose index places on edge numbers its
    tree does not have, whichever tool built the index; duckdb-miint#522 documents
    when krepp returns one.

    The tree is the index's own (`Build.tree`), the one krepp numbers its placements
    by, which registration compared edge for edge with the reference's tree
    (`jobs/krepp_index_register.py`); reading it needs no file beyond the build the
    step already opens."""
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

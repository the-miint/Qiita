"""What the placement steps share: the build they read, the run's contigs, and one
`place_krepp` call (https://the-miint.github.io/duckdb-miint/phylogeny/).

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

from ..data_plane_client import open_assembly_chunk_stream
from ..derived_store import KREPP_INDEX_SUBDIR
from ..krepp_build import KREPP_VERSION_KEY, MANIFEST_SETTINGS_KEY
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


# DuckDB's memory_limit in the placement steps (`resolve_duckdb_memory_gb`): 8 GB when
# the job runs off SLURM, and under SLURM the allocation's share, capped at 16 GB.
# DuckDB holds one run's contigs; krepp memory-maps the index outside DuckDB's limit,
# and the step's allocation is sized for that (the workflow YAML's resources). Neither
# value is measured for these steps.
DUCKDB_MEMORY_GB = 8
DUCKDB_CAP_GB = 16


@dataclass(frozen=True)
class Build:
    """A krepp build as a job reads it: where its folder is on this node, and what
    its manifest records."""

    reference_index_idx: int
    folder: Path
    build_label: str
    build_krepp_version: str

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
        build_label=manifest["build_label"],
        build_krepp_version=manifest[MANIFEST_SETTINGS_KEY][KREPP_VERSION_KEY],
    )


def placer_krepp_version(conn: duckdb.DuckDBPyConnection) -> str:
    """krepp's own version string as the loaded miint reports it (`miint_versions()`,
    library `krepp-version`)."""
    row = conn.execute(KREPP_VERSION_SQL).fetchone()
    if row is None:
        raise RuntimeError("the loaded miint reports no krepp-version row in miint_versions()")
    return row[0]


async def stage_contigs(
    conn: duckdb.DuckDBPyConnection, *, prep_sample_idx: int, processing_idx: int, table: str
) -> int:
    """Stream the run's contigs into `table` (`read_id` = feature_idx, `sequence1`) and
    return how many there are."""
    async with open_assembly_chunk_stream(
        conn, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    ) as chunks:
        return stage_subject(conn, chunks, subject_table=table)


# The `place_krepp` arguments a step may set; `place` writes them into the SQL text.
PLACE_KREPP_SETTINGS = frozenset({"batch_size", "batch_bases"})


def place_krepp_settings(batch_size: int | None, batch_bases: int | None) -> dict[str, str]:
    """The `place_krepp` arguments a step sets beyond the query and the index, as text
    for `placement_run.place_krepp_settings`. An unset one keeps miint's default."""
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
    settings: dict[str, str],
    out_table: str,
) -> None:
    """`out_table`: every candidate edge `place_krepp` returns for `query_table`'s
    queries, with `fragment` renamed `read_id`. A query krepp cannot place has no row."""
    unknown = set(settings) - PLACE_KREPP_SETTINGS
    if unknown:
        raise ValueError(
            f"place_krepp settings {sorted(unknown)} are not {sorted(PLACE_KREPP_SETTINGS)}"
        )
    named = "".join(f", {key} := {int(value)}" for key, value in settings.items())
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE {out_table} AS"
        f" SELECT fragment AS read_id, {', '.join(CANDIDATE_COLUMNS)}"
        f" FROM place_krepp(query_table := '{query_table}', index_path := ?{named})",
        [str(index_dir)],
    )

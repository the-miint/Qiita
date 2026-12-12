"""Native job: build a sylph two-stage `.syl2db` database for a reference, one genome
per `genome_idx`, with miint's `sylph_index_create`: the format its `two_stage`
parameter recommends for a large reference of typical-size microbial genomes
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).

The reference's genome map (`(feature_idx, genome_idx)` pairs) streams from the data
plane (`open_reference_genome_map_stream`) and is checked against the pair count and
checksum Postgres holds (`qiita_common.genome_map`). The exclusion set is staged by the
control plane before the step runs, which says which moment it is taken at; the map is
streamed at each attempt, so a redrive builds from the map as it is then (it changes
only when the reference's genome links are repaired) and the set its first dispatch
took. The
reference's sequence chunks stream whole from the data plane
(`open_reference_chunk_stream`).

The database is built from the 64 KB chunk rows as the lake stores them, not from
reassembled contigs. `sylph_index_create` joins the rows that share a contig name in
`order_by` order, and reads one genome's rows at a time
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create), so
`read_id = feature_idx` with `order_by := 'chunk_index'` rebuilds each contig. The one
difference from a whole-contig build is which contig names the genome
(`first_contig_name`): every contig's first piece has `chunk_index` 0, so all of a
genome's contigs tie for the lowest value and miint's tie rule for `order_by` picks one
(same link). Nothing reads that name: a genome is identified by `genome_name`, its
`genome_idx`.

Because the source is read once per genome, it is a Parquet in the workspace written
sorted by `genome_idx`, so each genome's read skips the row groups of the others; a
stream is read once and cannot be the source.

A feature in the map with no streamed chunk refuses the build, since its genome would be
built without it. A streamed feature outside the map (no genome, or excluded) is left
out.

The database is written beside `sylph_index_path`, outside the workspace, and renamed
onto it once it is whole, so a killed build leaves no file at that path.
`register-index` records it from the meta JSON this returns, whose params carry the
build's `work_ticket_idx` (`SYLPH_BUILD_TICKET_PARAM`).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common import genome_map
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.parquet import validate_parquet_path
from qiita_common.sylph_constants import (
    SYLPH_BUILD_TICKET_PARAM,
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
)

from ..config import get_settings
from ..data_plane_client import open_reference_chunk_stream, open_reference_genome_map_stream
from ..derived_store import sylph_index_path
from ..miint import (
    PARQUET_OPTS_CHUNKED_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
    stream_on_probe_side,
)
from ._inputs import require_inputs
from ._sql_anomaly import anomaly

YAML_STEP_NAME = "build_sylph_index"

# Not measured. DuckDB sorts the reference's chunks (spilling past `memory_limit`) and
# serves sylph's per-genome reads; `_SYLPH_RESERVE_GB` is held back from DuckDB for
# the sketches sylph holds until its write (miint's memory note:
# https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).
_DUCKDB_MEMORY_GB = 16
_DUCKDB_THREADS = 16
_SYLPH_RESERVE_GB = 16

# Passed explicitly, at sylph's defaults, so the `params` recorded on the
# reference_index row are the ones the database was built with
# (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create). `K` and
# `C` are also what `sylph-profile` needs a database built at (`SYLPH_PROFILE_K`).
K = SYLPH_PROFILE_K
C = SYLPH_PROFILE_C
SCREEN_C = 3000
MIN_SPARSE_KMERS = 50

_STREAMED_MAP = "sylph_streamed_genome_map"
_MAP_TABLE = "sylph_genome_map"
_SOURCE_VIEW = "sylph_source"
SOURCE_FILE = "sylph_source.parquet"


class Inputs(BaseModel):
    """Typed input contract for build_sylph_index.

    `sylph_excluded_feature_path` is `(feature_idx BIGINT)`, the resolved exclusion set
    across every reference. `reference_idx` and `work_ticket_idx` are framework-injected
    scope scalars."""

    reference_idx: int
    work_ticket_idx: int
    sylph_excluded_feature_path: Path


def _run_sylph_index_create(conn: duckdb.DuckDBPyConnection, source: str, output_path: str) -> None:
    """Seam around miint's `sylph_index_create`, so unit tests can stub the build."""
    conn.execute(
        "SELECT * FROM sylph_index_create(?, ?, genome_id := 'genome_idx',"
        f" order_by := 'chunk_index', k := {K}, c := {C}, two_stage := true,"
        f" screen_c := {SCREEN_C}, min_sparse_kmers := {MIN_SPARSE_KMERS})",
        [source, output_path],
    ).fetchall()


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)
    workspace.mkdir(parents=True, exist_ok=True)
    out_path = sylph_index_path(
        get_settings().path_derived, inputs.reference_idx, inputs.work_ticket_idx
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # Same directory, so the rename is atomic. `two_stage := true` sets the format
    # whatever the suffix
    # (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).
    partial_path = out_path.parent / f"{out_path.name}.partial"
    source_path = workspace / SOURCE_FILE
    source_sql = validate_parquet_path(source_path)
    excluded_sql = validate_parquet_path(inputs.sylph_excluded_feature_path)

    try:
        with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, reserve_gb=_SYLPH_RESERVE_GB
                ),
                threads=_DUCKDB_THREADS,
            )
            # One row per pair: a feature in two genomes is two rows, and is sketched
            # into both.
            async with open_reference_genome_map_stream(
                conn, reference_idx=inputs.reference_idx
            ) as (rel, minted):
                conn.execute(
                    f"CREATE TEMP TABLE {_STREAMED_MAP} AS SELECT feature_idx, genome_idx"
                    f" FROM {rel}"
                )
            [(rows, checksum)] = conn.execute(
                genome_map.fingerprint_sql(
                    _STREAMED_MAP, feature="feature_idx", genome="genome_idx"
                )
            ).fetchall()
            differs = genome_map.mismatch(minted, rows, checksum)
            if differs is not None:
                raise ValueError(
                    f"reference {inputs.reference_idx}'s genome map in the lake {differs};"
                    " the feature_genome mirror is out of step with Postgres"
                    " (`qiita-admin reference feature-genome-sync --execute`)"
                )
            conn.execute(
                f"CREATE TEMP TABLE {_MAP_TABLE} AS SELECT m.feature_idx, m.genome_idx"
                f" FROM {_STREAMED_MAP} m"
                f" ANTI JOIN read_parquet('{excluded_sql}') x ON m.feature_idx = x.feature_idx"
            )
            [(any_pair,)] = conn.execute(f"SELECT EXISTS (SELECT 1 FROM {_MAP_TABLE})").fetchall()
            if not any_pair:
                raise ValueError(
                    f"reference {inputs.reference_idx}: no (feature, genome) pair is left"
                    " after the exclusion set, so there is no genome to build"
                )

            async with open_reference_chunk_stream(
                conn, reference_idx=inputs.reference_idx, feature_idx=None
            ) as rel:
                with stream_on_probe_side(conn):
                    conn.execute(
                        "COPY (SELECT m.genome_idx, c.feature_idx AS read_id, c.chunk_index,"
                        " c.chunk_data AS sequence1"
                        f" FROM {rel} c JOIN {_MAP_TABLE} m ON c.feature_idx = m.feature_idx"
                        f" ORDER BY m.genome_idx) TO '{source_sql}'"
                        f" ({PARQUET_OPTS_CHUNKED_TRANSFER})"
                    )
            n, first = anomaly(
                conn,
                f"SELECT feature_idx FROM {_MAP_TABLE}"
                f" ANTI JOIN read_parquet('{source_sql}') s ON feature_idx = s.read_id"
                " ORDER BY 1",
            )
            if n:
                raise ValueError(
                    f"reference {inputs.reference_idx}: {n} feature(s) of the genome map"
                    f" streamed no sequence chunks (e.g. {first}); their genomes would be"
                    " built without them"
                )

            conn.execute(
                f"CREATE TEMP VIEW {_SOURCE_VIEW} AS SELECT * FROM read_parquet('{source_sql}')"
            )
            _run_sylph_index_create(conn, _SOURCE_VIEW, str(partial_path))
        os.replace(partial_path, out_path)
    finally:
        # A whole-reference copy, read only by the build above.
        source_path.unlink(missing_ok=True)
        # Gone once renamed; otherwise what a failed or killed build left.
        partial_path.unlink(missing_ok=True)

    meta = {
        "index_type": INDEX_TYPE_SYLPH,
        "fs_path": str(out_path),
        "params": {
            SYLPH_PARAM_K: K,
            SYLPH_PARAM_C: C,
            SYLPH_BUILD_TICKET_PARAM: inputs.work_ticket_idx,
            "two_stage": True,
            "screen_c": SCREEN_C,
            "min_sparse_kmers": MIN_SPARSE_KMERS,
        },
    }
    meta_path = workspace / "sylph_index_meta.json"
    meta_path.write_text(json.dumps(meta))
    return {"sylph_index_meta": meta_path}

"""Native job: build a sylph two-stage `.syl2db` database for a reference, one genome
per `genome_idx`, with miint's `sylph_index_create`: the format its `two_stage`
parameter recommends for a large reference of typical-size microbial genomes
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).

Inputs are the reference's genome map (`(feature_idx, genome_idx)` pairs) and the
exclusion set, both staged by the control plane before the step runs; which moment the
exclusion set is taken at is said where it is staged. The reference's sequence chunks
stream whole from the data plane (`open_reference_chunk_stream`).

The database is built from the 64 KB chunk rows as the lake stores them, not from
reassembled contigs. `sylph_index_create` joins the rows that share a contig name in
`order_by` order, and reads one genome's rows at a time
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create), so
`read_id = feature_idx` with `order_by := 'chunk_index'` rebuilds each contig. The one
difference from a whole-contig build is the contig that names a genome
(`first_contig_name`): every contig's first piece has `chunk_index` 0, so the
documented tie rule picks it. A genome is identified by `genome_name`, the `genome_idx`.

Because the source is read once per genome, it is a Parquet in the workspace written
sorted by `genome_idx`, so each genome's read skips the row groups of the others; a
stream is read once and cannot be the source.

A feature in the map with no streamed chunk refuses the build, since its genome would be
built without it. A streamed feature outside the map (no genome, or excluded) is left
out.

The database goes to `sylph_index_path`, outside the workspace, and `register-index`
records it from the meta JSON this returns.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.parquet import validate_parquet_path
from qiita_common.sylph_constants import (
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
)

from ..config import get_settings
from ..data_plane_client import open_reference_chunk_stream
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
# serves sylph's per-genome reads; sylph keeps every finished genome sketch in memory
# until its single write, so `_SYLPH_RESERVE_GB` is held back from DuckDB for those.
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

_MAP_TABLE = "sylph_genome_map"
_SOURCE_VIEW = "sylph_source"
SOURCE_FILE = "sylph_source.parquet"


class Inputs(BaseModel):
    """Typed input contract for build_sylph_index.

    `sylph_genome_map_path` is `(feature_idx BIGINT, genome_idx BIGINT)`, one row per
    pair (a feature in two genomes is two rows, and is sketched into both).
    `sylph_excluded_feature_path` is `(feature_idx BIGINT)`, the resolved exclusion set
    across every reference. `reference_idx` and `work_ticket_idx` are framework-injected
    scope scalars."""

    reference_idx: int
    work_ticket_idx: int
    sylph_genome_map_path: Path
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
    source_path = workspace / SOURCE_FILE
    source_sql = validate_parquet_path(source_path)
    map_sql = validate_parquet_path(inputs.sylph_genome_map_path)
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
            conn.execute(
                f"CREATE TEMP TABLE {_MAP_TABLE} AS SELECT m.feature_idx, m.genome_idx"
                f" FROM read_parquet('{map_sql}') m"
                f" ANTI JOIN read_parquet('{excluded_sql}') x ON m.feature_idx = x.feature_idx"
            )
            if not conn.execute(f"SELECT count(*) FROM {_MAP_TABLE}").fetchone()[0]:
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
            _run_sylph_index_create(conn, _SOURCE_VIEW, str(out_path))
    finally:
        # A whole-reference copy, read only by the build above.
        source_path.unlink(missing_ok=True)

    meta = {
        "index_type": INDEX_TYPE_SYLPH,
        "fs_path": str(out_path),
        "params": {
            SYLPH_PARAM_K: K,
            SYLPH_PARAM_C: C,
            "two_stage": True,
            "screen_c": SCREEN_C,
            "min_sparse_kmers": MIN_SPARSE_KMERS,
        },
    }
    meta_path = workspace / "sylph_index_meta.json"
    meta_path.write_text(json.dumps(meta))
    return {"sylph_index_meta": meta_path}

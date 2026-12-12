"""Native job: build a sylph `.syldb` database for a reference, one genome per
`genome_idx`, for assembly-free taxonomic profiling with miint's `sylph_profile`.

Inputs are the reference's genome map (`export_member_genome`'s `(feature_idx,
genome_idx)` pairs) and the exclusion set at submit (one `feature_idx` per row), both
staged by the runner (`runner/_reference._stage_sylph_build_inputs`). The reference's
sequence chunks stream whole from the data plane (`open_reference_chunk_stream`).

The database is built from the 64 KB chunk rows as they are stored, not from
reassembled contigs: `sylph_index_create` joins the rows that share a contig name in
`order_by` order (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create),
so `read_id = feature_idx`, `order_by := 'chunk_index'` rebuilds each contig, one
genome at a time. What differs from a whole-contig build is the contig that names a
genome (`first_contig_name`, `contig_name` in a profile): every contig's first piece has
`chunk_index` 0, so the tie rule picks it. Nothing reads that name; a profile row is
keyed by `genome_name`, which is the `genome_idx`.

`sylph_index_create` reads its source once per genome (`WHERE <genome_id> = <value>`),
so the source is a Parquet in the workspace, written sorted by `genome_idx`, which lets
each genome's read skip the row groups holding other genomes. A stream cannot be the
source: it is read once.

A feature in the map with no streamed chunk refuses the build, since its genome would
be built without it. A streamed feature outside the map (no genome, or excluded) is
left out: sylph profiles genomes.

The database is written to `sylph_index_path` (one file per build ticket, outside the
workspace) and recorded by the `register-index` step from the meta JSON this returns.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.parquet import validate_parquet_path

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

# sylph's own defaults (k=31, c=200), passed explicitly so the params recorded on the
# reference_index row are the ones the database was built with. `c` must be at least
# the `c` of any sample profiled against it.
_DEFAULT_K = 31
_DEFAULT_C = 200

# Names `sylph_index_create` resolves on its own connection: regular, not TEMP.
_MAP_TABLE = "sylph_genome_map"
_SOURCE_VIEW = "sylph_source"
SOURCE_FILE = "sylph_source.parquet"


class Inputs(BaseModel):
    """Typed input contract for build_sylph_index.

    `sylph_genome_map_path` is `(feature_idx BIGINT, genome_idx BIGINT)`, one row per
    pair (a feature in two genomes is two rows, and is sketched into both).
    `sylph_excluded_feature_path` is `(feature_idx BIGINT)`, the resolved exclusion
    set; the global set, so it may name features of other references. `reference_idx`
    and `work_ticket_idx` are framework-injected scope scalars."""

    reference_idx: int
    work_ticket_idx: int
    sylph_genome_map_path: Path
    sylph_excluded_feature_path: Path
    k: int = _DEFAULT_K
    c: int = _DEFAULT_C


def _run_sylph_index_create(
    conn: duckdb.DuckDBPyConnection, source: str, output_path: str, *, k: int, c: int
) -> tuple[int, str]:
    """Seam around miint's `sylph_index_create`, so unit tests can stub the build.
    Returns `(num_genomes, status)` from its one status row.

    `threads` is left at 0, which is DuckDB's `threads` setting
    (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create)."""
    row = conn.execute(
        "SELECT num_genomes, status FROM sylph_index_create(?, ?,"
        " genome_id := 'genome_idx', order_by := 'chunk_index',"
        f" k := {int(k)}, c := {int(c)})",
        [source, output_path],
    ).fetchone()
    return int(row[0]), row[1]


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
                f"CREATE TABLE {_MAP_TABLE} AS"
                " SELECT CAST(m.feature_idx AS BIGINT) AS feature_idx,"
                " CAST(m.genome_idx AS BIGINT) AS genome_idx"
                f" FROM read_parquet('{map_sql}') m"
                f" ANTI JOIN read_parquet('{excluded_sql}') x ON m.feature_idx = x.feature_idx"
            )
            map_rows, genomes, mapped_features, nulls = conn.execute(
                "SELECT count(*), count(DISTINCT genome_idx), count(DISTINCT feature_idx),"
                " count(*) FILTER (WHERE feature_idx IS NULL OR genome_idx IS NULL)"
                f" FROM {_MAP_TABLE}"
            ).fetchone()
            if nulls:
                raise ValueError(
                    f"{inputs.sylph_genome_map_path} has NULL feature_idx or genome_idx rows"
                )
            if not map_rows:
                raise ValueError(
                    f"reference {inputs.reference_idx}: no (feature, genome) pair is left"
                    " after the exclusion set, so there is no genome to build"
                )
            excluded_members = conn.execute(
                f"SELECT count(DISTINCT m.feature_idx) FROM read_parquet('{map_sql}') m"
                f" SEMI JOIN read_parquet('{excluded_sql}') x ON m.feature_idx = x.feature_idx"
            ).fetchone()[0]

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
                f"CREATE VIEW {_SOURCE_VIEW} AS SELECT * FROM read_parquet('{source_sql}')"
            )
            num_genomes, status = _run_sylph_index_create(
                conn, _SOURCE_VIEW, str(out_path), k=inputs.k, c=inputs.c
            )
        if status != "ok":
            raise RuntimeError(
                f"sylph_index_create returned status {status!r} (expected 'ok') for"
                f" reference {inputs.reference_idx} -> {out_path}"
            )
        if num_genomes != genomes:
            raise RuntimeError(
                f"sylph_index_create wrote {num_genomes} genomes for reference"
                f" {inputs.reference_idx}; the genome map has {genomes}"
            )
    finally:
        # A whole-reference copy, read only by the build above.
        source_path.unlink(missing_ok=True)

    meta = {
        "index_type": INDEX_TYPE_SYLPH,
        "fs_path": str(out_path),
        "params": {
            "k": inputs.k,
            "c": inputs.c,
            "genome_count": genomes,
            "feature_count": mapped_features,
            "excluded_feature_count": excluded_members,
        },
    }
    meta_path = workspace / "sylph_index_meta.json"
    meta_path.write_text(json.dumps(meta))
    return {"sylph_index_meta": meta_path}

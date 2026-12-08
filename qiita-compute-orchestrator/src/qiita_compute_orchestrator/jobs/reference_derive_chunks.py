"""Native job: copy a derived host reference's sequence chunks from its source, for
the index builders.

Reads the roster derive-host-membership wrote (`derivation_roster`) and writes the
kept features' chunks, and the masked copies' (`reference_mask`'s chunks, keyed by
the feature mint-features gave each), to `reference_sequence_chunks.parquet` for the
index builders.
It is not staged: `reference_derive`'s module docstring says why the derived
reference registers no chunks. It is a step of its own because this file is a
hand-off written with a transfer option set, while a step whose output is registered
by register-files writes it with no transfer option (`qiita_common.parquet` says why).

The source is streamed whole and filtered with a SEMI JOIN: a kept-feature list can
exceed what a DoGet ticket may name (`MAX_DOGET_FEATURE_IDX`). A streamed feature
outside the roster is dropped by that join, not refused; `reference_derive` refuses
the same lake/Postgres disagreement from the taxonomy stream, which costs no second
pass over the chunks.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.parquet import validate_parquet_path

from ..data_plane_client import open_reference_chunk_stream
from ..miint import (
    PARQUET_OPTS_CHUNKED_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    resolve_duckdb_memory_gb,
)
from ._derivation_roster import load_derivation_roster
from ._sql_anomaly import anomaly

YAML_STEP_NAME = "reference_derive_chunks"

# Off-SLURM fallbacks; under SLURM the limit tracks the cgroup. Unmeasured starting
# points: DuckDB only filters a stream to disk, so they are small.
_DUCKDB_MEMORY_GB = 4
_DUCKDB_MEMORY_CAP_GB = 8
_DUCKDB_THREADS = 4

CHUNKS_FILE = "reference_sequence_chunks.parquet"


class Inputs(BaseModel):
    """Typed input contract for reference_derive_chunks.

    `derivation_roster` is derive-host-membership's output; `masked_sequence_chunks`
    is reference_mask's, and `feature_map` mint-features'. `source_reference_idx`
    comes from the ticket's context."""

    derivation_roster: Path
    feature_map: Path
    masked_sequence_chunks: Path
    source_reference_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    for label, path in [
        ("derivation_roster", inputs.derivation_roster),
        ("feature_map", inputs.feature_map),
        ("masked_sequence_chunks", inputs.masked_sequence_chunks),
    ]:
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")
    masked_parts = str(inputs.masked_sequence_chunks / "part_*.parquet")
    workspace.mkdir(parents=True, exist_ok=True)
    chunks_path = workspace / CHUNKS_FILE
    out = validate_parquet_path(chunks_path)

    success = False
    try:
        with duckdb_tmp_dir(workspace) as duckdb_tmp, duckdb.connect() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, cap_gb=_DUCKDB_MEMORY_CAP_GB
                ),
                threads=_DUCKDB_THREADS,
            )
            load_derivation_roster(conn, inputs.derivation_roster)
            async with open_reference_chunk_stream(
                conn, reference_idx=inputs.source_reference_idx, feature_idx=None
            ) as rel:
                conn.execute(
                    "COPY ("
                    "  SELECT c.feature_idx, c.chunk_index, c.chunk_data"
                    f"  FROM {rel} c SEMI JOIN kept k ON c.feature_idx = k.feature_idx"
                    "  UNION ALL"
                    "  SELECT fm.feature_idx, mc.chunk_index, mc.chunk_data"
                    "  FROM read_parquet(?) mc"
                    "  JOIN read_parquet(?) fm ON fm.sequence_hash = mc.sequence_hash"
                    f") TO '{out}' ({PARQUET_OPTS_CHUNKED_TRANSFER})",
                    [masked_parts, str(inputs.feature_map)],
                )
            # A kept feature with no chunks would be silently missing from its index.
            n, first = anomaly(
                conn,
                "SELECT feature_idx FROM kept ANTI JOIN read_parquet(?) USING (feature_idx)"
                " ORDER BY 1",
                [str(chunks_path)],
            )
            if n:
                raise ValueError(
                    f"{n} kept feature(s) of reference {inputs.source_reference_idx} streamed"
                    f" no sequence chunks, e.g. {first}"
                )
            # A masked copy with no chunks, or chunks no feature was minted for, would be
            # silently missing from the index.
            n, first = anomaly(
                conn,
                "SELECT DISTINCT mc.sequence_hash::VARCHAR FROM read_parquet(?) mc"
                " ANTI JOIN read_parquet(?) fm ON fm.sequence_hash = mc.sequence_hash"
                " UNION ALL"
                " SELECT fm.sequence_hash::VARCHAR FROM read_parquet(?) fm"
                " ANTI JOIN read_parquet(?) mc ON mc.sequence_hash = fm.sequence_hash",
                [masked_parts, str(inputs.feature_map), str(inputs.feature_map), masked_parts],
            )
            if n:
                raise ValueError(
                    f"{n} masked sequence(s) have chunks but no minted feature, or a feature"
                    f" but no chunks, e.g. {first}"
                )
        success = True
    finally:
        if not success:
            chunks_path.unlink(missing_ok=True)

    return {"reference_sequence_chunks": chunks_path}

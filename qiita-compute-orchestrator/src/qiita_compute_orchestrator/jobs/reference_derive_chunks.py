"""Native job: copy a derived host reference's sequence chunks from its source, for
the index builders.

Reads the roster derive-host-membership wrote (`derivation_roster`) and writes the
kept features' chunks to `reference_sequence_chunks.parquet` for the index builders.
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

    `derivation_roster` is derive-host-membership's output. `source_reference_idx`
    comes from the ticket's context; `reference_idx` (the derived reference) and
    `work_ticket_idx` are framework-injected scope scalars."""

    derivation_roster: Path
    source_reference_idx: int
    reference_idx: int
    work_ticket_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    if not inputs.derivation_roster.exists():
        raise FileNotFoundError(f"derivation_roster not found: {inputs.derivation_roster}")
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
                    f") TO '{out}' ({PARQUET_OPTS_CHUNKED_TRANSFER})"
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
        success = True
    finally:
        if not success:
            chunks_path.unlink(missing_ok=True)

    return {"reference_sequence_chunks": chunks_path}

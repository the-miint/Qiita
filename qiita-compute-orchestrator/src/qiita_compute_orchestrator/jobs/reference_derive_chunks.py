"""Native job: write a derived host reference's sequence chunks for the index
builders.

Writes every derived feature's chunks to `reference_sequence_chunks.parquet`: the
kept features' streamed from the source (the roster derive-host-membership wrote,
`derivation_roster`, says which), and the masked copies' (`reference_mask`'s chunks,
keyed by the feature mint-features gave each). This file is not registered:
`reference_derive` stages the masked copies' chunks for the lake, and its module
docstring says why the kept features' need no copy there. It is a step of its own
because this file is a hand-off written with a transfer option set, while a step
whose output is registered by register-files writes it with no transfer option
(`qiita_common.parquet` says why).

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
from ._derivation_roster import load_derivation_roster, load_derived_features
from ._inputs import require_inputs
from ._sql_anomaly import anomaly

YAML_STEP_NAME = "reference_derive_chunks"

# Under SLURM the limit tracks the allocation, uncapped: with DuckDB held to 8 GB, the
# copy of HPRCr2-hg38-T2TCHM13v2.0-gencode49 v1.0 (555,777 contigs, 1.40 Tbp) ran out
# of memory at 7.4 GiB about 45 minutes in, on each of three attempts (2026-12-10).
# Those runs hashed the whole source (`_KEEP_STREAM_ON_PROBE_SIDE_SQL` says why); what
# the copy needs without that is not measured. Off SLURM, these are unmeasured fallbacks.
_DUCKDB_MEMORY_GB = 4
_DUCKDB_THREADS = 4

CHUNKS_FILE = "reference_sequence_chunks.parquet"

# DuckDB 2.0.0 estimates a registered Arrow stream at about 1 row, so its
# build_side_probe_side optimizer turns `stream SEMI JOIN kept` into a RIGHT_SEMI that
# builds the hash table on the stream: the whole source is hashed before a row is
# written. On HPRCr2-hg38-T2TCHM13v2.0-gencode49 v1.0 (1.40 Tbp) that wrote no output
# and spilled 909 GB in its first hour, and ran out of memory at 85.6 GiB after 169
# minutes (2026-12-10). With the optimizer off, the hash table is built on `kept`.
_KEEP_STREAM_ON_PROBE_SIDE_SQL = "SET disabled_optimizers = 'build_side_probe_side'"


def chunks_select(stream: str) -> str:
    """The rows of the chunks file: the kept features' chunks from `stream`, then the
    masked copies' from the Parquet bound to the statement's one parameter."""
    return (
        "SELECT c.feature_idx, c.chunk_index, c.chunk_data"
        f" FROM {stream} c SEMI JOIN kept k ON c.feature_idx = k.feature_idx"
        " UNION ALL"
        " SELECT i.feature_idx, mc.chunk_index, mc.chunk_data"
        " FROM read_parquet(?) mc JOIN id_map i USING (sequence_hash)"
    )


def keep_stream_on_probe_side(conn: duckdb.DuckDBPyConnection) -> None:
    """Hold the source stream on the probe side of `chunks_select`'s SEMI JOIN."""
    conn.execute(_KEEP_STREAM_ON_PROBE_SIDE_SQL)


class Inputs(BaseModel):
    """Typed input contract for reference_derive_chunks.

    `derivation_roster` is derive-host-membership's output; `manifest` and
    `masked_sequence_chunks` are reference_mask's, and `feature_map` mint-features'.
    `source_reference_idx` comes from the ticket's context."""

    derivation_roster: Path
    manifest: Path
    feature_map: Path
    masked_sequence_chunks: Path
    source_reference_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)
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
                memory_gb=resolve_duckdb_memory_gb(_DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS),
                threads=_DUCKDB_THREADS,
            )
            load_derivation_roster(conn, inputs.derivation_roster)
            load_derived_features(conn, inputs.manifest, inputs.feature_map)
            keep_stream_on_probe_side(conn)
            async with open_reference_chunk_stream(
                conn, reference_idx=inputs.source_reference_idx, feature_idx=None
            ) as rel:
                conn.execute(
                    f"COPY ({chunks_select(rel)}) TO '{out}' ({PARQUET_OPTS_CHUNKED_TRANSFER})",
                    [masked_parts],
                )
            # A derived feature with no chunks would be silently missing from its index.
            n, first = anomaly(
                conn,
                "SELECT feature_idx FROM derived ANTI JOIN read_parquet(?) USING (feature_idx)"
                " ORDER BY 1",
                [str(chunks_path)],
            )
            if n:
                raise ValueError(
                    f"{n} feature(s) of the derived reference have no sequence chunks (a kept"
                    f" feature of reference {inputs.source_reference_idx} streamed none, or"
                    f" a masked copy has none), e.g. {first}"
                )
        success = True
    finally:
        if not success:
            chunks_path.unlink(missing_ok=True)

    return {"reference_sequence_chunks": chunks_path}

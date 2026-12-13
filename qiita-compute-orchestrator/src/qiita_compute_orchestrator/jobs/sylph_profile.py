"""Native job: profile one prep_sample's masked reads against a sylph database.

The reads are the prep_sample's pass-set under `sylph_mask_idx`, streamed from the data
plane (`open_read_masked_stream`) into miint's `sylph_profile`, which reads its
source once in its form without `sample_id`, so the stream is handed over through a view
without being materialized. `sequence_idx`, as VARCHAR, rides as the read id; `sequence2` puts a
paired read in paired-end mode and is NULL for a single-end one
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_profile).

The database is a `build-sylph-index` build, which names each genome by its
`genome_idx`, so a profile row's `genome_name` is that genome's `genome_idx`. The
output is one Parquet in the lake `sylph_profile` table's columns, which
register-files loads by its stem. Values are stored as miint returns them; their
scales are under duckdb-miint#565 in docs/duckdb-miint.md's Open upstream gaps.

A profile with no rows raises StepNoData: either the mask passed no read for the
prep_sample or sylph reported no genome, and either way there is nothing to load.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.backend_failure import StepNoData
from qiita_common.parquet import validate_parquet_path
from qiita_common.sylph_constants import SYLPH_PROFILE_BASENAME, SYLPH_PROFILE_SETTINGS

from ..data_plane_client import open_read_masked_stream
from ..miint import (
    PARQUET_OPTS_AT_REST,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ._inputs import require_inputs

YAML_STEP_NAME = "sylph_profile"

# Not measured. DuckDB only passes the read stream through and holds the output, so
# its share is capped small; sylph's database and the prep_sample's sketch live outside
# `memory_limit`, so `_SYLPH_RESERVE_GB` is held back for them. No issue tracks
# measuring them; the first WoL3 ticket's MaxRSS is the measurement. The workflow's
# `mem_gb` covers both plus `duckdb_headroom_gb(_DUCKDB_THREADS)`.
_DUCKDB_MEMORY_GB = 4
_DUCKDB_THREADS = 8  # keep equal to the workflow's `cpu:`
_SYLPH_RESERVE_GB = 24

_READS_VIEW = "sylph_reads"

# The lake `sylph_profile` table's columns, in its order, from a `sylph_profile` row.
# `genome_index` (sylph's position in the database) and `contig_name` (the genome's
# first contig) are not kept: the genome is named by `genome_idx`.
_PROFILE_COLUMNS = (
    "CAST(genome_name AS BIGINT) AS genome_idx, sequence_abundance, taxonomic_abundance,"
    " adjusted_ani, naive_ani, eff_cov, CAST(kmers_reassigned AS BIGINT) AS kmers_reassigned"
)


class Inputs(BaseModel):
    """Typed input contract for sylph_profile.

    `prep_sample_idx` and `work_ticket_idx` are framework-injected scope scalars.
    `processing_idx` is the run identity the runner minted, stamped on every row.
    `sylph_mask_idx` names the completed mask whose pass-set is profiled, and
    `sylph_index_path` the database the runner fixed the ticket to."""

    prep_sample_idx: int
    work_ticket_idx: int
    processing_idx: int
    sylph_mask_idx: int
    sylph_index_path: Path


def _settings_sql() -> str:
    """`SYLPH_PROFILE_SETTINGS` as named arguments, from the one dict the processing
    params hash."""

    def literal(value: int | float | bool) -> str:
        return ("true" if value else "false") if isinstance(value, bool) else repr(value)

    return ", ".join(f"{k} := {literal(v)}" for k, v in SYLPH_PROFILE_SETTINGS.items())


def _run_sylph_profile(
    conn: duckdb.DuckDBPyConnection,
    *,
    source: str,
    database: str,
    processing_idx: int,
    prep_sample_idx: int,
    output: str,
) -> int:
    """Profile `source` against `database` and COPY the rows to `output`; return the
    row count. `output` is a `validate_parquet_path` result."""
    [(rows,)] = conn.execute(
        "COPY (SELECT CAST(? AS BIGINT) AS prep_sample_idx,"
        f" CAST(? AS BIGINT) AS processing_idx, {_PROFILE_COLUMNS}"
        f" FROM sylph_profile(?, ?, {_settings_sql()}))"
        f" TO '{output}' ({PARQUET_OPTS_AT_REST})",
        [prep_sample_idx, processing_idx, source, database],
    ).fetchall()
    return rows


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)
    workspace.mkdir(parents=True, exist_ok=True)
    profile = workspace / SYLPH_PROFILE_BASENAME
    profile_sql = validate_parquet_path(profile)

    success = False
    try:
        with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB,
                    threads=_DUCKDB_THREADS,
                    reserve_gb=_SYLPH_RESERVE_GB,
                    cap_gb=_DUCKDB_MEMORY_GB,
                ),
                threads=_DUCKDB_THREADS,
            )
            async with open_read_masked_stream(
                conn,
                prep_sample_idx=inputs.prep_sample_idx,
                mask_idx=inputs.sylph_mask_idx,
                columns=["sequence_idx", "sequence1", "sequence2"],
            ) as reads:
                conn.execute(
                    f"CREATE TEMP VIEW {_READS_VIEW} AS"
                    f" SELECT CAST(sequence_idx AS VARCHAR) AS read_id, sequence1, sequence2"
                    f" FROM {reads}"
                )
                rows = _run_sylph_profile(
                    conn,
                    source=_READS_VIEW,
                    database=str(inputs.sylph_index_path),
                    processing_idx=inputs.processing_idx,
                    prep_sample_idx=inputs.prep_sample_idx,
                    output=profile_sql,
                )
        success = True
    finally:
        if not success:
            profile.unlink(missing_ok=True)

    if rows == 0:
        profile.unlink(missing_ok=True)
        raise StepNoData(
            step_name=YAML_STEP_NAME,
            reason=(
                f"sylph reported no genome for prep_sample {inputs.prep_sample_idx} under"
                f" mask {inputs.sylph_mask_idx}: the mask passed no read, or no genome of"
                f" {inputs.sylph_index_path} cleared sylph's thresholds"
            ),
        )
    # `sylph_profile_staging_dir` is the workspace register-files loads, and it holds
    # only this Parquet: the DuckDB spill dir is torn down before this returns.
    return {"sylph_profile": profile, "sylph_profile_staging_dir": workspace}

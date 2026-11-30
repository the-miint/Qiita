"""Native job: write a reproducible subsample of a prep_sample's R1 reads as FASTA, headed
by `sequence_idx`."""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel
from qiita_common.backend_failure import StepNoData
from qiita_common.parquet import validate_parquet_path

from ..miint import apply_duckdb_settings, duckdb_tmp_dir, open_miint_conn, resolve_duckdb_memory_gb
from ..read_source import bind_step_reads

YAML_STEP_NAME = "marker_sample"
SAMPLE_FASTA_FILENAME = "marker_sample.fasta"

SAMPLE_SIZE = {
    "short_read_amplicon": 10_000,
    "short_read_metagenomics": 10_000,
    "short_read_transcriptomics": 10_000,
    "long_read_amplicon": 1_000,
    "long_read_metagenomics": 1_000,
}

_DUCKDB_FALLBACK_MEMORY_GB = 4
_DUCKDB_THREADS = 2

# sequence_idx is unique, so the md5 order is total. The COPY writes the FASTA in
# `sample_order` too (the connection sets preserve_insertion_order=false), so a re-run of a
# prep_sample writes the same FASTA bytes.
_SAMPLE_SQL = """
CREATE OR REPLACE TABLE sample_subset AS
SELECT sequence_idx, sequence1, md5(CAST(sequence_idx AS VARCHAR)) AS sample_order
FROM {reads}
WHERE length(sequence1) > 0
ORDER BY sample_order
LIMIT {limit}
"""


class Inputs(BaseModel):
    reads: Path
    prep_protocol: str
    work_ticket_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """Write the subsample FASTA. StepNoData when the prep_sample has no reads."""
    limit = SAMPLE_SIZE.get(inputs.prep_protocol)
    if limit is None:
        raise ValueError(f"no subsample size for prep_protocol {inputs.prep_protocol!r}")

    workspace.mkdir(parents=True, exist_ok=True)
    out = workspace / SAMPLE_FASTA_FILENAME
    memory_gb = resolve_duckdb_memory_gb(_DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS)
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=_DUCKDB_THREADS)
        async with bind_step_reads(
            conn,
            reads=inputs.reads,
            work_ticket_idx=inputs.work_ticket_idx,
            workspace=duckdb_tmp,
        ) as reads_rel:
            conn.execute(_SAMPLE_SQL.format(reads=reads_rel, limit=limit))
        (n_sampled,) = conn.execute("SELECT count(*) FROM sample_subset").fetchone()
        if n_sampled == 0:
            raise StepNoData(
                step_name=YAML_STEP_NAME, reason="the prep_sample has no reads to classify"
            )
        try:
            conn.execute(
                "COPY (SELECT sequence_idx AS read_id, sequence1 FROM sample_subset"
                " ORDER BY sample_order)"
                f" TO '{validate_parquet_path(out)}' (FORMAT FASTA)"
            )
        except Exception:
            out.unlink(missing_ok=True)
            raise
    return {"marker_sample_fasta": out}

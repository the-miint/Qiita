"""Rapid 16S deblur as a native miint job.

Reference-agnostic. Denoise the pool's reads into ASVs; emit each ASV's canonical
sequence_hash and per-sample count. mint-features mints feature_idx from the hash;
the ASV-reference-match feature table (exact match, not similarity-based
closed-reference) is derived later.

Refinements over the reference implementation (duckdb-miint's amplicon
`deblur.sql`), whose per-sample ASV output this job is built to reproduce:
  * reads are not oriented on the primer: in the EMP-style preps that this job
    serves, the primer is not sequenced, so every read already starts at the amplicon;
  * UCHIME chimera detection runs before the MSA;
  * feature identity is the shared canonical hash.

Outputs: manifest (read_id, sequence_hash, sequence_length_bp for mint-features),
asv_counts (prep_sample_idx, sequence_hash, count), and asv_sequences (sequence_hash,
sequence — each ASV's bytes inline, for amplicon_load to store).
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

from pydantic import BaseModel, field_validator
from qiita_common.backend_failure import StepNoData
from qiita_common.chunking import canonical_sequence_hash_expr
from qiita_common.step_log import summarize

from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    mafft_scratch_cwd,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ._amplicon import (
    MIN_COPIES,
    MIN_SEQUENCES_PER_PREP_SAMPLE,
    RRNA_HIT_SQL,
    UCHIME_DENOVO_SETTINGS,
    kept,
    pool_reads,
    set_session_vars,
    write_outputs,
)

YAML_STEP_NAME = "denoise"

_LOG = logging.getLogger(__name__)

# reserve headroom for miint's in-process co-consumers (SortMeRNA/MAFFT/deblur
# link statically and share this process's memory), so DuckDB stays modest.
_DUCKDB_THREADS = 4
_DUCKDB_FALLBACK_MEMORY_GB = 8
_DUCKDB_RESERVE_GB = 32


class Inputs(BaseModel):
    """Typed input contract for the amplicon denoise step.

    reads: unset in practice; the pool's reads stream from the data plane.
        bind_step_reads binds the shared read projection.
    sortmerna_ref: SortMeRNA 16S FASTA, materialized by the runner from a reference.
    trim: truncation length (150 for the GG2 V4 catalog).
    orient_primer, primer: bound only by workflow 1.0.0, which offered primer
        orienting and which the action sync disables once 1.1.0 loads, so no
        ticket should reach this step with them. They are kept so 1.0.0's params
        still bind to this module; `primer` is unused, and orienting is refused
        should a ticket ever ask for it.
    """

    reads: Path | None = None
    sortmerna_ref: Path
    trim: int
    orient_primer: bool = False
    primer: str | None = None
    sequenced_pool_idx: int
    sequencing_run_idx: int
    work_ticket_idx: int

    @field_validator("orient_primer")
    @classmethod
    def _orienting_removed(cls, value: bool) -> bool:
        if value:
            raise ValueError(
                "primer orienting was removed from the amplicon denoise step;"
                " submit the amplicon workflow's enabled version, which does not offer it"
            )
        return value


# The relations these blocks feed to miint table functions (derep, alignable,
# alignable2, aligned) are regular TABLEs/VIEWs, never TEMP: miint resolves a
# relation-name argument on a SEPARATE DuckDB connection, which cannot see TEMP
# tables or CTEs (see docs/duckdb-miint.md "reading tables/views inside table
# functions"). A plain-DuckDB helper table (e.g. feature_map in amplicon_load)
# is free to be TEMP; anything a miint call names by string must not be.

# filter: trim, per-sample derep, SortMeRNA, drop samples with too few ASVs.
_FILTER_SQL = f"""
CREATE OR REPLACE VIEW trimmed AS
SELECT sample_id, sample_id || '_r' || sequence_index AS read_id,
       sequence1[:getvariable('trim')] AS sequence1
FROM _inputs
WHERE length(sequence1) >= getvariable('trim');

CREATE OR REPLACE TABLE derep AS
SELECT sample_id, MIN(read_id) AS read_id, sequence1, count(*) AS abundance
FROM trimmed GROUP BY sample_id, sequence1 HAVING COUNT(*) >= {MIN_COPIES};

CREATE OR REPLACE VIEW is_rrna AS
SELECT DISTINCT read_id FROM align_sortmerna_rrna('derep',
    ref_paths := [getvariable('sortmerna_ref')]) WHERE {RRNA_HIT_SQL};

CREATE OR REPLACE TABLE alignable AS
WITH joined AS (SELECT d.sample_id, d.read_id, d.sequence1, d.abundance
                FROM derep d JOIN is_rrna USING (read_id))
SELECT * FROM joined WHERE sample_id IN (
    -- keep samples with enough distinct ASVs (MIN_SEQUENCES_PER_PREP_SAMPLE).
    SELECT sample_id FROM joined GROUP BY sample_id
    HAVING COUNT(DISTINCT sequence1) >= {MIN_SEQUENCES_PER_PREP_SAMPLE});
"""

# chimera filter before the MSA, then drop samples left with too few ASVs.
_CHIMERA_SQL = f"""
CREATE OR REPLACE TABLE chimera_calls AS
SELECT * FROM detect_chimera_uchime_denovo('alignable', sample_id := 'sample_id',
    {UCHIME_DENOVO_SETTINGS}, count_col := 'abundance');
CREATE OR REPLACE TABLE nonchim AS
SELECT a.sample_id, a.read_id, a.sequence1, a.abundance
FROM alignable a JOIN (SELECT read_id FROM chimera_calls WHERE flag='N') USING (read_id);
CREATE OR REPLACE TABLE alignable2 AS
SELECT * FROM nonchim WHERE sample_id IN (
    -- keep samples with enough distinct ASVs (MIN_SEQUENCES_PER_PREP_SAMPLE).
    SELECT sample_id FROM nonchim GROUP BY sample_id
    HAVING COUNT(DISTINCT sequence1) >= {MIN_SEQUENCES_PER_PREP_SAMPLE});
"""

# per-sample MAFFT MSA, then deblur denoise.
_DENOISE_SQL = """
CREATE OR REPLACE TABLE aligned AS
SELECT am.sample_id, am.read_id, am.aligned_sequence, d.abundance
FROM align_mafft('alignable2', sample_id := 'sample_id') am JOIN alignable2 d USING (read_id);
CREATE OR REPLACE TABLE deblurred AS
SELECT sample_id, read_id, sequence AS sequence1, abundance
FROM deblur('aligned', sequence_col := 'aligned_sequence', sample_id := 'sample_id');
"""


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """denoise the pool's reads into ASVs; emit the manifest and counts.
    StepNoData when nothing survives."""
    workspace = workspace.resolve()
    inputs.sortmerna_ref = inputs.sortmerna_ref.resolve()
    if not inputs.sortmerna_ref.exists():
        raise FileNotFoundError(f"amplicon_deblur input not found: {inputs.sortmerna_ref}")

    workspace.mkdir(parents=True, exist_ok=True)
    counts_out = workspace / "asv_counts.parquet"
    manifest_out = workspace / "manifest.parquet"
    sequences_out = workspace / "asv_sequences.parquet"
    memory_gb = resolve_duckdb_memory_gb(
        _DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS, reserve_gb=_DUCKDB_RESERVE_GB
    )
    _LOG.info(
        "pool %d (run %d): trim %d, rRNA reference %s; duckdb %d GB, %d threads",
        inputs.sequenced_pool_idx,
        inputs.sequencing_run_idx,
        inputs.trim,
        inputs.sortmerna_ref.name,
        memory_gb,
        _DUCKDB_THREADS,
    )

    with (
        duckdb_tmp_dir(workspace) as duckdb_tmp,
        mafft_scratch_cwd(workspace),
        open_miint_conn() as conn,
    ):
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=_DUCKDB_THREADS)
        set_session_vars(conn, trim=inputs.trim, sortmerna_ref=inputs.sortmerna_ref)
        # prep_sample_idx is aliased to `sample_id`, the column that the per-sample miint
        # calls below name, and aliased back in the asv table.
        async with pool_reads(
            conn,
            reads=inputs.reads,
            work_ticket_idx=inputs.work_ticket_idx,
            workspace=duckdb_tmp,
            columns="prep_sample_idx AS sample_id, sequence_idx AS sequence_index, sequence1",
        ) as (reads_in, samples_in):
            started = time.monotonic()
            conn.execute(_FILTER_SQL)
            derep = kept(
                conn,
                "derep",
                f"trim and dereplicate (>={MIN_COPIES} copies)",
                samples_in,
                sample_col="sample_id",
            )
            alignable = kept(
                conn,
                "alignable",
                f"16S filter (>={MIN_SEQUENCES_PER_PREP_SAMPLE} sequences)",
                derep,
                sample_col="sample_id",
            )
            _LOG.info("filtered in %.0fs", time.monotonic() - started)
            if not alignable:
                raise StepNoData(
                    step_name=YAML_STEP_NAME,
                    reason=f"no prep_sample retained >={MIN_SEQUENCES_PER_PREP_SAMPLE} unique"
                    " 16S-matching dereplicated sequences",
                )
            started = time.monotonic()
            conn.execute(_CHIMERA_SQL)
            nonchimeric = kept(
                conn, "alignable2", "chimera filter", alignable, sample_col="sample_id"
            )
            _LOG.info("chimera filter took %.0fs", time.monotonic() - started)
            if not nonchimeric:
                raise StepNoData(
                    step_name=YAML_STEP_NAME,
                    reason=f"no non-chimeric prep_sample retained"
                    f" >={MIN_SEQUENCES_PER_PREP_SAMPLE} unique sequences",
                )
            started = time.monotonic()
            conn.execute(_DENOISE_SQL)
            denoised = kept(
                conn, "deblurred", "align and deblur", nonchimeric, sample_col="sample_id"
            )
            _LOG.info("aligned and deblurred in %.0fs", time.monotonic() - started)

            canon = canonical_sequence_hash_expr("sequence1")
            conn.execute(
                f"CREATE OR REPLACE TABLE asv AS "
                f"SELECT sample_id AS prep_sample_idx, {canon} AS sequence_hash, "
                f"       SUM(abundance)::BIGINT AS count "
                f"FROM deblurred GROUP BY prep_sample_idx, sequence_hash"
            )
            if not denoised:
                raise StepNoData(step_name=YAML_STEP_NAME, reason="no ASV survived denoising")

            # one representative sequence per canonical hash, so the ASV bytes are
            # stored (recovering them means re-running deblur). a sequence and its
            # revcomp share a hash; pick the lex-smaller bytes deterministically.
            conn.execute(
                f"CREATE OR REPLACE TABLE asv_seq AS "
                f"SELECT DISTINCT ON (sequence_hash) sequence_hash, sequence1 AS sequence, "
                f"       length(sequence1) AS sequence_length_bp "
                f"FROM (SELECT {canon} AS sequence_hash, sequence1 FROM deblurred) "
                f"ORDER BY sequence_hash, sequence1"
            )

            write_outputs(
                conn, counts_out=counts_out, manifest_out=manifest_out, sequences_out=sequences_out
            )
            asvs, reads = conn.execute(
                "SELECT count(DISTINCT sequence_hash), sum(count)::BIGINT FROM asv"
            ).fetchone()
            _LOG.info("wrote %d ASVs, %d reads over %d samples", asvs, reads, len(denoised))
            summarize(
                samples_in=len(samples_in),
                samples=len(denoised),
                reads_in=reads_in,
                reads=reads,
                asvs=asvs,
            )

    return {"asv_counts": counts_out, "manifest": manifest_out, "asv_sequences": sequences_out}

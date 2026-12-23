"""Rapid 16S deblur as a native miint job: the `denoise` step of amplicon 1.2.0.

Reference-agnostic. A dereplicated sequence is named by its canonical sequence_hash,
the hash that mints its feature. SortMeRNA 16S-filters each distinct sequence of the
pool once, loading the reference's index (`_sortmerna_index`), and deblur aligns pairs
of the equal-length trimmed reads itself (miint's `deblur`, `alignment`), so there is
no MSA step.

Outputs are those that `_amplicon.write_outputs` writes, which the steps after denoise
read.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

from pydantic import BaseModel, Field
from qiita_common.backend_failure import StepNoData
from qiita_common.chunking import canonical_sequence_hash_expr
from qiita_common.sortmerna_constants import SORTMERNA_SEED_WIN_LEN
from qiita_common.step_log import listed, summarize

from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import default_threads
from ._amplicon import (
    MIN_COPIES,
    MIN_SEQUENCES_PER_PREP_SAMPLE,
    NO_16S_REASON,
    NO_ASV_REASON,
    NO_NONCHIMERIC_REASON,
    RRNA_HIT_SQL,
    UCHIME_DENOVO_SETTINGS,
    kept,
    pool_reads,
    set_session_vars,
    write_outputs,
)
from ._sortmerna_index import loadable_index

YAML_STEP_NAME = "denoise"

_LOG = logging.getLogger(__name__)

# The shortest `trim` this step takes; every amplicon workflow's context_schema
# `trim.minimum` matches it.
TRIM_MIN = 6

_DUCKDB_FALLBACK_MEMORY_GB = 8
# GB kept outside DuckDB for SortMeRNA's loaded index and deblur, which run in this
# process (docs/duckdb-miint.md, "GPL boundary"), and whose memory DuckDB's limit does
# not cover. Measured: the whole step peaked at 1.4 GB RSS (8 threads, Apple M4 Max) on a
# pool of 181 prep_samples and 16.2M reads, with Greengenes 13_5's 88% OTU index (~0.5 GB
# loaded).
_IN_PROCESS_RESERVE_GB = 1


class Inputs(BaseModel):
    """Typed input contract for the amplicon 1.2.0 denoise step.

    reads: unset in practice; the pool's reads stream from the data plane.
    sortmerna_index_path, sortmerna_index_sums_sha256, sortmerna_reference_label: the
        SortMeRNA reference's `sortmerna` index folder, relative to PATH_DERIVED, its
        SHA256SUMS hash, and the reference's name and version.
    trim: truncation length (150 for the GG2 V4 catalog).
    """

    reads: Path | None = None
    sortmerna_index_path: str
    sortmerna_index_sums_sha256: str
    sortmerna_reference_label: str
    trim: int = Field(ge=TRIM_MIN)
    sequenced_pool_idx: int
    sequencing_run_idx: int
    work_ticket_idx: int


# The relations a miint function reads (uniq, alignable, nonchimeric) are tables,
# since a CTE does not resolve inside one (docs/duckdb-miint.md, "Reading tables/views
# inside table functions"); everything else is a CTE.

# One row per (prep_sample, trimmed sequence) seen at least MIN_COPIES times, keyed by
# the canonical sequence_hash that mints its feature. `uniq` holds one row per
# sequence_hash of the pool, so SortMeRNA aligns each once however many prep_samples
# hold it; its id column is `read_id` (docs/duckdb-miint.md, `align_sortmerna`).
_DEREPLICATE_SQL = f"""
CREATE OR REPLACE TABLE derep AS
SELECT prep_sample_idx, {canonical_sequence_hash_expr("sequence1")} AS sequence_hash,
       sequence1, abundance
FROM (SELECT prep_sample_idx, sequence1[:getvariable('trim')] AS sequence1,
             count(*) AS abundance
      FROM _inputs
      WHERE length(sequence1) >= getvariable('trim')
      GROUP BY ALL
      HAVING count(*) >= {MIN_COPIES});
CREATE OR REPLACE TABLE uniq AS
SELECT sequence_hash AS read_id, min(sequence1) AS sequence1 FROM derep GROUP BY sequence_hash;
"""

# A sequence and its reverse complement share one canonical hash, so a prep_sample
# holding both strands would hold two rows of one sequence_hash, and the steps after
# denoise count one feature per (prep_sample, sequence_hash).
_BOTH_STRANDS_SQL = """
SELECT prep_sample_idx, count(*)
FROM (SELECT prep_sample_idx FROM derep
      GROUP BY prep_sample_idx, sequence_hash HAVING count(*) > 1)
GROUP BY prep_sample_idx ORDER BY prep_sample_idx
"""

# 16S filter, then drop prep_samples left with too few sequences.
_FILTER_SQL = f"""
CREATE OR REPLACE TABLE alignable AS
WITH rrna AS (
    SELECT read_id
    FROM align_sortmerna_rrna('uniq', index := getvariable('sortmerna_index'),
                              seed_win_len := {SORTMERNA_SEED_WIN_LEN})
    WHERE {RRNA_HIT_SQL})
SELECT prep_sample_idx, sequence_hash, sequence1, abundance
FROM derep SEMI JOIN rrna ON derep.sequence_hash = rrna.read_id
QUALIFY count(*) OVER (PARTITION BY prep_sample_idx) >= {MIN_SEQUENCES_PER_PREP_SAMPLE};
"""

# chimera filter, then drop prep_samples left with too few sequences.
_CHIMERA_SQL = f"""
CREATE OR REPLACE TABLE nonchimeric AS
WITH calls AS (
    SELECT prep_sample_idx, read_id
    FROM detect_chimera_uchime_denovo('alignable', sample_id := 'prep_sample_idx',
        id_col := 'sequence_hash', count_col := 'abundance', {UCHIME_DENOVO_SETTINGS})
    WHERE flag = 'N')
SELECT prep_sample_idx, sequence_hash, sequence1, abundance
FROM alignable SEMI JOIN calls
    ON alignable.prep_sample_idx = calls.prep_sample_idx
   AND alignable.sequence_hash = calls.read_id
QUALIFY count(*) OVER (PARTITION BY prep_sample_idx) >= {MIN_SEQUENCES_PER_PREP_SAMPLE};
"""

_DEBLUR_SQL = """
CREATE OR REPLACE TABLE deblurred AS
SELECT * FROM deblur('nonchimeric', sample_id := 'prep_sample_idx', id_col := 'sequence_hash',
                     alignment := 'pairwise');
"""

# What `write_outputs` reads: per-prep_sample counts, and one representative sequence
# per ASV. deblur's id column is `read_id` (docs/duckdb-miint.md, `deblur`). A
# prep_sample holds one row per sequence_hash (`_BOTH_STRANDS_SQL`); across prep_samples
# a sequence and its reverse complement share a hash, so the lex-smaller is kept.
_ASV_SQL = """
CREATE OR REPLACE TABLE asv AS
SELECT prep_sample_idx, read_id AS sequence_hash, abundance AS count FROM deblurred;
CREATE OR REPLACE TABLE asv_seq AS
SELECT DISTINCT ON (read_id) read_id AS sequence_hash, sequence,
       length(sequence) AS sequence_length_bp
FROM deblurred ORDER BY read_id, sequence;
"""


def _require_one_strand(conn) -> None:
    """Refuse a prep_sample holding a sequence and its reverse complement
    (`_BOTH_STRANDS_SQL`): the reads are bad input, so a ValueError."""
    rows = conn.execute(_BOTH_STRANDS_SQL).fetchall()
    if rows:
        raise ValueError(
            f"{sum(n for _, n in rows)} trimmed sequences appear in one prep sample alongside"
            f" their reverse complement, in {len(rows)} prep samples (prep_sample"
            f" {listed([idx for idx, _ in rows])}), and a sequence and its reverse"
            " complement are counted as one feature"
        )


def _timed(conn, sql: str, what: str) -> None:
    started = time.monotonic()
    conn.execute(sql)
    _LOG.info("%s took %.1fs", what, time.monotonic() - started)


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """denoise the pool's reads into ASVs; emit the manifest and counts.
    StepNoData when nothing survives."""
    workspace = workspace.resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    counts_out = workspace / "asv_counts.parquet"
    manifest_out = workspace / "manifest.parquet"
    sequences_out = workspace / "asv_sequences.parquet"
    # Every allocated CPU: SortMeRNA's thread pool and deblur's per-sample workers are
    # sized from DuckDB's thread count (duckdb-miint docs: `align_sortmerna`
    # `num_threads`, `deblur` `sample_id`).
    threads = default_threads()
    memory_gb = resolve_duckdb_memory_gb(
        _DUCKDB_FALLBACK_MEMORY_GB, threads=threads, reserve_gb=_IN_PROCESS_RESERVE_GB
    )

    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
        index = loadable_index(
            conn,
            index_path=inputs.sortmerna_index_path,
            index_sums_sha256=inputs.sortmerna_index_sums_sha256,
            reference=inputs.sortmerna_reference_label,
        )
        _LOG.info(
            "pool %d (run %d): trim %d, rRNA reference %s; duckdb %d GB, %d threads",
            inputs.sequenced_pool_idx,
            inputs.sequencing_run_idx,
            inputs.trim,
            inputs.sortmerna_reference_label,
            memory_gb,
            threads,
        )
        set_session_vars(conn, trim=inputs.trim, sortmerna_index=index)
        async with pool_reads(
            conn,
            reads=inputs.reads,
            work_ticket_idx=inputs.work_ticket_idx,
            workspace=duckdb_tmp,
            columns="prep_sample_idx, sequence1",
        ) as (reads_in, prep_samples_in):
            _timed(conn, _DEREPLICATE_SQL, "trim and dereplicate")
            _require_one_strand(conn)
            derep = kept(
                conn, "derep", f"trim and dereplicate (>={MIN_COPIES} copies)", prep_samples_in
            )
            (distinct,) = conn.execute("SELECT count(*) FROM uniq").fetchone()
            _LOG.info("%d distinct sequences for the 16S filter", distinct)

            _timed(conn, _FILTER_SQL, "16S filter")
            alignable = kept(
                conn,
                "alignable",
                f"16S filter (>={MIN_SEQUENCES_PER_PREP_SAMPLE} sequences)",
                derep,
            )
            if not alignable:
                raise StepNoData(step_name=YAML_STEP_NAME, reason=NO_16S_REASON)

            _timed(conn, _CHIMERA_SQL, "chimera filter")
            nonchimeric = kept(conn, "nonchimeric", "chimera filter", alignable)
            if not nonchimeric:
                raise StepNoData(step_name=YAML_STEP_NAME, reason=NO_NONCHIMERIC_REASON)

            _timed(conn, _DEBLUR_SQL, "deblur")
            denoised = kept(conn, "deblurred", "deblur", nonchimeric, sequence_col="sequence")
            if not denoised:
                raise StepNoData(step_name=YAML_STEP_NAME, reason=NO_ASV_REASON)

            conn.execute(_ASV_SQL)
            write_outputs(
                conn, counts_out=counts_out, manifest_out=manifest_out, sequences_out=sequences_out
            )
            asvs, reads = conn.execute(
                "SELECT count(DISTINCT sequence_hash), sum(count)::BIGINT FROM asv"
            ).fetchone()
            _LOG.info("wrote %d ASVs, %d reads over %d prep samples", asvs, reads, len(denoised))
            summarize(
                prep_samples_in=len(prep_samples_in),
                prep_samples=len(denoised),
                reads_in=reads_in,
                reads=reads,
                asvs=asvs,
            )

    return {"asv_counts": counts_out, "manifest": manifest_out, "asv_sequences": sequences_out}

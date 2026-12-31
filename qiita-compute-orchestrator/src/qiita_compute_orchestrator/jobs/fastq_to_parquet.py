"""Native job: convert a FASTQ (or FASTA) file to a Parquet of reads,
keyed by a CP-minted `sequence_idx` BIGINT.

Reads via DuckDB + miint's `read_fastx` table function, mints a
contiguous bigint range from the control plane (`POST /sequence-range`
via the sibling client in ../sequence_range.py), and writes a Parquet
with one row per input read (or one row per read PAIR when an R2 file
is supplied, or when one file holds both mates). No deduplication —
every read (pair) becomes one row, including duplicate sequences. The
only reads that become no row are `interleaved` reads whose mate is not
in the file.

Paired-end: pass `reverse_fastq_path`. The two files are read as one row
per pair (`read_staging.stage_fastq_intermediate`), so the pair shares one
`sequence_idx` (paired reads correspond to one molecular event and must not
be assigned independent identifiers). A mate-id mismatch is BAD_INPUT: miint
raises it as a plain duckdb.Error, which `execute` turns into a ValueError.

Both mates in one file: `interleaved` says `fastq_path` holds R1 and R2,
which miint pairs by read id (`read_staging.stage_fastq_intermediate`). A
read whose mate is not in the file comes back single-end, and this step
drops it, since a prep_sample is stored all paired or all single-end
(`read_staging.Mates`); it logs a WARNING with the count, and records the
count in the step's summary and in `raw_read_count`. The range is minted for
the pairs alone. BAD_INPUT: `interleaved` with `reverse_fastq_path`, a read id
that does not end in `/1` or `/2`, and a read id that repeats.

Input-immutability assumption: `fastq_path` and (when set)
`reverse_fastq_path` MUST NOT be modified, renamed, or replaced
between work_ticket submission and step execution. The retry path
reuses the range a crashed attempt minted, which is only valid while
the read count is stable across attempts; a swapped FASTQ
whose read count differs from the original mint surfaces as
BAD_INPUT, but a swap with the *same* count stores the swapped file's
reads, and the reuse, whose only check on the input is its read count
(`sequence_range_retry.py`), does not catch it. Workflow
authors stage inputs onto an immutable shared filesystem region (the
orchestrator never writes back to the input path). Nothing keeps an
attempt's numbering: a retry reuses only the minted range, and writes its
parts afresh. With `interleaved`, miint's output order sets the
numbering, and miint gives rows in no particular order, so two attempts
over the same file may number the pairs differently.

Schema (each part sorted by sequence_idx, and every part's range below the next's —
prep_sample_idx is a per-prep_sample constant, so it adds nothing to the sort; this is the
DuckLake `read` table's join key) — uses miint's native column names so the file
round-trips through read_fastx-shaped consumers without aliasing:

    prep_sample_idx   BIGINT      NOT NULL  -- prep_sample of these reads (lake scope/prune)
    sequence_idx      BIGINT      NOT NULL  -- CP-minted, contiguous within this prep_sample
    read_id           VARCHAR     NOT NULL  -- FASTQ/A record id (label, no longer the join key)
    sequence1         VARCHAR     NOT NULL  -- R1 sequence
    qual1             UTINYINT[]            -- R1 phred-decoded; NULL for FASTA
    sequence2         VARCHAR               -- R2 sequence (paired-end); NULL when unpaired
    qual2             UTINYINT[]            -- R2 phred-decoded; NULL for FASTA or unpaired

The reads are written into the step workspace as `read/part_*.parquet`
(`read_staging.write_read_parts`), and the workspace is exposed as the
`read_staging_dir` binding so a downstream `register-files` step loads them into the
DuckLake `read` table (the same
DoPut → register path reference data uses). The full reads (with
`interleaved`, the full pairs) are stored ONCE per prep_sample, independent
of any mask; downstream masking never re-runs this step.

No `sequence_length` column: Parquet row-group metadata stores the
uncompressed size of every column in bytes per row group, so a
file-level length estimate is metadata-only; per-row length is
`length(sequence1)`, which DuckDB computes from the in-memory string
without a buffer copy. Carrying a precomputed BIGINT per row is a
storage cost without a query-speed win.

**sequence_idx gap note.** The minted range is sized to the rows this step writes
(every parsed read, or with `interleaved` every pair) and is contiguous HERE, and
stays so in the `read` table: the reads `interleaved` drops are left out of the
count before the mint and out of the parts after it, and nothing else drops a row.
Downstream masking (`qc`, `host_filter`) never drops a `read` row — it emits a
separate `read_mask` row per `sequence_idx` instead — so `read` carries the full
contiguous range. Even so, `sequence_idx` is only a
unique, sorted join key, not a dense row counter; a consumer must never assume
`row count == (max sequence_idx − min + 1)`. (Sparseness doesn't hurt DuckLake
pruning / Parquet predicate pushdown, and the uint64 space isn't a concern.)

Pipeline:

  1. Detect empty input as a terminal no-data outcome. A decompressed-
     stream peek (handles plain and .gz) catches zero-record FASTQs
     before any DuckDB work; empty input raises StepNoData, NO sequence-
     range is minted, and NO Parquet is emitted. An empty well — a blank,
     a no-template control, or a failed-yield well — is expected and
     numerous on a real plate, so it is a first-class terminal outcome
     (work_ticket → NO_DATA), NOT a failure. This also sidesteps miint's
     "Empty file: ..." throw, so we don't depend on the upstream wording.

  2. FASTQ -> intermediate Parquet (no sequence_idx yet). One
     streaming pass through miint's read_fastx
     (`read_staging.stage_fastq_intermediate`). The intermediate is
     snappy-compressed (PARQUET_OPTS_INTERMEDIATE) — read once by the
     sequence_idx rewrite and deleted, so decode speed beats on-disk
     size here; the final output stays on zstd.

  3. The count is step 2's row count, the COPY's return (no second
     pass). With `interleaved`, also count the pairs
     (`read_staging.count_kept_rows`, a scan of `sequence2`) and the distinct
     read ids.

  4. POST /api/v1/sequence-range with the exact count. The CP
     function holds an advisory lock for the nextval/setval/INSERT
     critical section and returns the minted (start, stop) range.
     count > 0 guaranteed by step 1 (with `interleaved`, by the
     no-pairs check after step 3).

  5. Read intermediate + assign sequence_idx via
     `sequence_index + start - 1` (miint's per-file 1-based index is
     carried through the intermediate), write the final parts
     (`read_staging.write_read_parts`). The assignment follows
     `sequence_index` — the file's order, or with `interleaved` miint's
     output order — so no window function is needed. With `interleaved`
     and a read dropped, `write_read_parts` keeps the pairs and renumbers
     them densely (`Mates.PAIRS_ONLY`), since the dropped rows leave gaps
     in `sequence_index`.

  6. (try/finally) cleanup intermediate + DuckDB temp_directory
     before returning. The SLURM launcher's manifest walker runs
     AFTER execute() returns, so the transient files are invisible
     to it — the manifest sees only the read parts.
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.backend_failure import StepNoData
from qiita_common.duckdb_miint import is_empty_sequence_file
from qiita_common.step_log import summarize

from ..cp_client import make_cp_client
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_conn,
    resolve_duckdb_memory_gb,
)
from ..read_count import write_read_count
from ..read_staging import (
    INTERLEAVED_MATES_RESERVE_GB,
    Mates,
    count_kept_rows,
    stage_fastq_intermediate,
    write_read_parts,
)
from ..sequence_range_retry import mint_or_reuse_sequence_range
from ._blob_input import resolve_reads_blob_input

_LOG = logging.getLogger(__name__)

# YAML step name this module implements. Hard-coded here because
# execute() raises BackendFailures itself (the dispatcher only wraps
# bare NotImplementedError/FileNotFoundError/ValueError) and a
# BackendFailure needs a step_name. If the workflow YAML's
# `- step: fastq` entry is ever renamed, this constant must follow —
# the integration smoke test asserts work_ticket.failure_step_name,
# so a mismatch fails loudly. Public so unit tests can import it
# instead of duplicating the literal in step_name assertions.
YAML_STEP_NAME = "fastq"

# DuckDB resource caps for this step. The YAML allocation sizes the SLURM
# cgroup: in every workflows/fastq-to-parquet/ version, `cpu` is
# _DUCKDB_THREADS and `mem_gb` covers _DUCKDB_MEMORY_GB plus
# `duckdb_headroom_gb(_DUCKDB_THREADS)` for Python/miint/OS and DuckDB's
# above-limit overshoot (a workflow test pins both). The limit itself is sized
# from the real cgroup by `resolve_duckdb_memory_gb`, so a `--mem-gb` override
# and the runner's OOM escalation reach DuckDB; `_DUCKDB_MEMORY_GB` is the
# off-SLURM ceiling. The `interleaved` staging read runs with
# `read_staging.INTERLEAVED_MATES_RESERVE_GB` held back from it.
_DUCKDB_MEMORY_GB = 7
# 8 threads because the final write compresses at the at-rest zstd level, one row
# group per thread. On an unsorted COPY of synthetic paired reads, whose row groups
# the byte cap sizes as it does the sorted write's, that level's added cost measured
# ~99 s per GB of logical read data at 2 threads and ~46 s at 8 (DuckDB 1.5.5, a
# shared 32-core dev box, fastest of repeats).
_DUCKDB_THREADS = 8


class Inputs(BaseModel):
    """Typed input contract for fastq_to_parquet.

    `fastq_path` is the workflow-declared input (the action_context's
    fastq_path flows through here). `reverse_fastq_path` is the
    optional R2 file for paired-end input, read as one row per pair (module
    docstring). `interleaved` says
    `fastq_path` holds both mates (module docstring; the action_context key
    of the same name, bound through the step's `params:`). `prep_sample_idx`
    and `work_ticket_idx` are framework-injected scope scalars merged
    by `flatten_native_inputs`; `prep_sample_idx` is also the key the
    CP's sequence-range allocator mints the range under.

    `work_ticket_idx` is what proves an orphaned range belongs to THIS
    step before the retry path reuses it.
    """

    fastq_path: Path
    reverse_fastq_path: Path | None = None
    interleaved: bool = False
    prep_sample_idx: int
    work_ticket_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """The pipeline the module docstring describes."""
    if inputs.interleaved and inputs.reverse_fastq_path is not None:
        raise ValueError(
            "interleaved names one file holding both mates; got a reverse_fastq_path"
            f" too: {inputs.reverse_fastq_path}"
        )
    if not inputs.fastq_path.exists():
        raise FileNotFoundError(f"FASTQ file not found: {inputs.fastq_path}")
    if inputs.reverse_fastq_path is not None and not inputs.reverse_fastq_path.exists():
        raise FileNotFoundError(f"reverse FASTQ file not found: {inputs.reverse_fastq_path}")

    workspace.mkdir(parents=True, exist_ok=True)
    memory_gb = resolve_duckdb_memory_gb(_DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS)
    staging_memory_gb = (
        resolve_duckdb_memory_gb(
            _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, reserve_gb=INTERLEAVED_MATES_RESERVE_GB
        )
        if inputs.interleaved
        else memory_gb
    )

    # Two front-ends reach this step. A wet-lab admin names a host path under
    # PATH_INGEST_ROOTS and the value here IS the FASTQ; a regular user DoPuts
    # the file and the runner resolves `fastq_upload_idx` to a chunked-BLOB
    # upload Parquet under the same `fastq_path` binding. Stitch the second
    # shape back into a FASTQ before anything reads it; the first is returned
    # untouched. Plain DuckDB — the sniff and the stitch are `read_parquet`,
    # no miint function is involved.
    #
    # `duckdb_tmp_dir` + `apply_duckdb_settings` for the same reason every other
    # DuckDB block in this file uses them: the stitch's `ORDER BY chunk_index`
    # runs over the whole upload, and an unconfigured connection would sort it
    # under the default memory limit and spill outside the workspace.
    with duckdb_tmp_dir(workspace) as staging_tmp, duckdb.connect() as staging_conn:
        apply_duckdb_settings(
            staging_conn,
            staging_tmp,
            memory_gb=memory_gb,
            threads=_DUCKDB_THREADS,
        )
        fastq_path = resolve_reads_blob_input(
            staging_conn,
            path=inputs.fastq_path,
            out_dir=workspace,
            stem="R1",
            gzipped_suffix=".fastq.gz",
            plain_suffix=".fastq",
        )
        reverse_fastq_path = (
            resolve_reads_blob_input(
                staging_conn,
                path=inputs.reverse_fastq_path,
                out_dir=workspace,
                stem="R2",
                gzipped_suffix=".fastq.gz",
                plain_suffix=".fastq",
            )
            if inputs.reverse_fastq_path is not None
            else None
        )

    # A stitched upload is an input the step materialized, not an output. It sits
    # in the workspace, which the launcher's manifest walker rglobs after
    # execute() returns — so it is removed in the same `finally` as the
    # intermediate Parquet below. `is not` because a host-path submission binds
    # the caller's own file here, which this step must never delete.
    stitched = [
        p
        for p, given in (
            (fastq_path, inputs.fastq_path),
            (reverse_fastq_path, inputs.reverse_fastq_path),
        )
        if p is not None and str(p) != str(given)
    ]

    # Empty-input check via a Python decompressed-stream peek (handles
    # plain and .gz). An empty well is a terminal no-data outcome, NOT a
    # failure: raise StepNoData before any DuckDB work — no Parquet is
    # written and no sequence-range is minted. Detecting it here also
    # sidesteps miint's exception wording. A non-empty R1 paired with an
    # empty R2 is equally no-data (the pair has no reads to write).
    if is_empty_sequence_file(fastq_path):
        raise StepNoData(
            step_name=YAML_STEP_NAME,
            reason=f"FASTQ file contains no records: {fastq_path}",
        )
    if reverse_fastq_path is not None and is_empty_sequence_file(reverse_fastq_path):
        raise StepNoData(
            step_name=YAML_STEP_NAME,
            reason=f"reverse FASTQ file contains no records: {reverse_fastq_path}",
        )

    intermediate = workspace / "_intermediate_reads.parquet"
    # The directory name is the DuckLake table name: a downstream register-files step
    # maps the parts in `read/` -> the `read` table.
    read_dir = workspace / "read"

    try:
        # FASTQ -> intermediate Parquet in one parse; the row count is the COPY's
        # return. Empty inputs exited via StepNoData above, so there is at least one
        # record here.
        with duckdb_tmp_dir(workspace) as duckdb_tmp:
            try:
                total = stage_fastq_intermediate(
                    fastq_path,
                    reverse_fastq_path,
                    intermediate,
                    duckdb_tmp,
                    staging_memory_gb,
                    _DUCKDB_THREADS,
                    interleaved=inputs.interleaved,
                )
            except duckdb.Error as exc:
                # miint raises the input it refuses (the reading docs linked at
                # `stage_fastq_intermediate`) as a plain duckdb.Error; DuckDB's own
                # failures are its subclasses, and propagate. A read that runs out of
                # memory is killed instead (`read_staging.INTERLEAVED_MATES_RESERVE_GB`).
                if type(exc) is not duckdb.Error:
                    raise
                named = " and ".join(
                    str(path)
                    for path in (inputs.fastq_path, inputs.reverse_fastq_path)
                    if path is not None
                )
                raise ValueError(f"could not read FASTQ {named}: {exc}") from exc
        count = total
        mates = Mates.KEEP
        unpaired_reads_dropped = 0
        if inputs.interleaved:
            # A scan of `sequence2`: the rows that `Mates.PAIRS_ONLY` would keep.
            with duckdb_tmp_dir(workspace) as duckdb_tmp, open_conn() as conn:
                apply_duckdb_settings(
                    conn,
                    duckdb_tmp,
                    memory_gb=memory_gb,
                    threads=_DUCKDB_THREADS,
                )
                pairs = count_kept_rows(conn, intermediate, Mates.PAIRS_ONLY)
                (distinct_read_ids,) = conn.execute(
                    "SELECT count(DISTINCT read_id) FROM read_parquet(?)", [str(intermediate)]
                ).fetchone()
                # miint stores a read id that repeats after its pair is complete as
                # another row (the reading docs linked at `stage_fastq_intermediate`). A
                # pair and a read without its mate both carry the id without its /1 or
                # /2, so a repeat leaves fewer distinct ids than rows.
                if distinct_read_ids != total:
                    (repeated,) = conn.execute(
                        "SELECT read_id FROM read_parquet(?) GROUP BY read_id"
                        " HAVING count(*) > 1 ORDER BY read_id LIMIT 1",
                        [str(intermediate)],
                    ).fetchone()
                    raise ValueError(
                        f"interleaved FASTQ repeats read ids: {total} pairs and unpaired"
                        f" reads in all, but only {distinct_read_ids} distinct read ids"
                        f" (the first repeated: {repeated!r}): {inputs.fastq_path}"
                    )
            if pairs == 0:
                raise ValueError(
                    f"interleaved FASTQ has no read pairs among its {total} reads:"
                    f" {inputs.fastq_path}"
                )
            if pairs < total:
                mates = Mates.PAIRS_ONLY
                count = pairs
                unpaired_reads_dropped = total - pairs
                # A pair is one row holding two reads, so the file held
                # total + pairs reads.
                _LOG.warning(
                    "interleaved: dropping %d reads with no mate in the file, of %d reads;"
                    " storing %d pairs",
                    unpaired_reads_dropped,
                    total + pairs,
                    pairs,
                )

        # Mint the sequence_idx range from the CP. count > 0 by the
        # empty-input pre-check (and, with `interleaved`, the no-pairs check
        # above), so no zero-count special case here.
        #
        # The mint helper raises typed Python exceptions; the framework
        # dispatcher in jobs/__init__.py only wraps bare
        # NotImplementedError/FileNotFoundError/ValueError, so we map
        # each mint-side exception to an explicit BackendFailure here.
        # Doing it at the call site (rather than upstream in
        # sequence_range.py) keeps the helper transport-agnostic — the
        # mapping from "how the CP responded" to "what BackendFailure
        # kind the runner should see" is workflow-policy, not protocol.
        # A 409 is NOT a failure: `mint_or_reuse_sequence_range` reads back the
        # range a prior crashed attempt left and reuses it, so an OOM-escalated
        # retry completes instead of dying on the one-shot mint contract (and
        # instead of masking the failure that actually killed the first attempt
        # behind a mint conflict). Shared with ingest_reads / bam_to_parquet.
        async with make_cp_client() as http:
            sequence_idx_start = await mint_or_reuse_sequence_range(
                http,
                inputs.prep_sample_idx,
                count,
                work_ticket_idx=inputs.work_ticket_idx,
                step_name=YAML_STEP_NAME,
            )

        # Rewrite intermediate -> final parts with sequence_idx assigned
        # (sequence_index + start - 1, or with `Mates.PAIRS_ONLY` the kept rows
        # renumbered in sequence_index order: pipeline step 5).
        with duckdb_tmp_dir(workspace) as duckdb_tmp:
            write_read_parts(
                intermediate,
                inputs.prep_sample_idx,
                sequence_idx_start,
                read_dir,
                duckdb_tmp,
                memory_gb,
                _DUCKDB_THREADS,
                minted_count=count,
                mates=mates,
            )
        # Emit the raw read count: the reads out of bcl-convert, before
        # qc/host_filter. write_read_count only does a footer-level count.
        with open_conn() as conn:
            raw_read_count = write_read_count(
                conn, read_dir, workspace, unpaired_reads_dropped=unpaired_reads_dropped
            )
        summarize(read_rows=count)
        if inputs.interleaved:
            summarize(unpaired_reads_dropped=unpaired_reads_dropped)
    finally:
        # Clean up the intermediate Parquet BEFORE returning so the SLURM
        # launcher's manifest walker (which runs after execute()) sees only
        # the read parts. Best-effort: a hard-killed process leaves it behind in
        # the failed-attempt workspace, but the runner creates a fresh
        # attempt-N+1 dir on retry so it doesn't cascade. (The DuckDB spill dir
        # is torn down by each `duckdb_tmp_dir` block above.)
        intermediate.unlink(missing_ok=True)
        for stitched_path in stitched:
            stitched_path.unlink(missing_ok=True)

    # `reads` is the read parts directory the downstream qc/host_filter steps
    # consume; `read_staging_dir` is the workspace a register-files step loads
    # into the DuckLake `read` table (only the `read/` parts match its convention —
    # the read_count.json sidecar is inert there, and the intermediate Parquet was
    # unlinked in the finally above). A distinct
    # staging-dir binding (not the generic `staging_dir`) so it can't be
    # clobbered by host_filter's own staging dir later in the workflow.
    # `raw_read_count` is read_count.json, which counts the stored reads and also the
    # dropped unpaired reads, which are in no stored row.
    return {
        "reads": read_dir,
        "read_staging_dir": workspace,
        "raw_read_count": raw_read_count,
    }

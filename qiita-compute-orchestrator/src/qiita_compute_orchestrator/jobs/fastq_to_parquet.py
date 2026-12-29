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

Paired-end: pass `reverse_fastq_path` to read both files in lockstep
(`read_fastx(?, sequence2:=?)`). miint emits a single row per pair, so
the pair shares one `sequence_idx` (paired reads correspond to one
molecular event and must not be assigned independent identifiers).
Mate-id parity is asserted by miint's `SequenceReader::read_pe` on
parse; a mismatch surfaces as a duckdb.Error and propagates up as
BAD_INPUT via the framework dispatcher.

Both mates in one file: `interleaved` says `fastq_path` holds R1 and R2,
read ids ending in `/1` and `/2`, in any order. miint pairs them by read id
(`read_fastx(?, interleaved_shuffled := true)`; "Read one file that holds
both mates" at https://the-miint.github.io/duckdb-miint/reading/). A read
whose mate is not in the file comes back single-end, and this step drops
it, since a prep_sample is stored all paired or all single-end
(`read_staging.Mates`). The range is minted for the pairs alone.
`interleaved` with `reverse_fastq_path` is BAD_INPUT.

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
     streaming pass through miint's read_fastx. The intermediate is
     snappy-compressed (PARQUET_OPTS_INTERMEDIATE) — read once by the
     sequence_idx rewrite and deleted, so decode speed beats on-disk
     size here; the final output stays on zstd.

  3. Count via Parquet footer (sub-second; no data scan). With
     `interleaved`, also count the pairs (a scan of `sequence2`).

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

import sys
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.backend_failure import StepNoData
from qiita_common.duckdb_miint import is_empty_sequence_file

from ..cp_client import make_cp_client
from ..miint import (
    PARQUET_OPTS_INTERMEDIATE,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_conn,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..read_count import write_read_count
from ..read_staging import Mates, write_read_parts
from ..sequence_range_retry import mint_or_reuse_sequence_range
from ._blob_input import resolve_reads_blob_input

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
# off-SLURM ceiling. An `interleaved` read also holds reads waiting for their
# mate outside the limit; what that costs is measured at its read clause in
# execute().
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
    optional R2 file for paired-end input — when set, miint reads both
    files in lockstep (`read_fastx(?, sequence2:=?)`) and emits one row
    per pair, so the pair shares one `sequence_idx`. `interleaved` says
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

    # Paired-end input: pass R2 via miint's `sequence2:=` named arg.
    # miint reads both streams in lockstep and emits one row per pair
    # (shared read_id, shared eventual sequence_idx) — `SequenceReader::
    # read_pe` calls `check_ids` per pair, so mate-id parity is asserted
    # at parse time. Unpaired: sequence2/qual2 come back NULL from
    # miint, so the same SELECT works for both shapes.
    if reverse_fastq_path is not None:
        read_fastx_clause = "read_fastx(?, sequence2:=?)"
        read_fastx_args: list[str] = [
            str(fastq_path),
            str(reverse_fastq_path),
        ]
    elif inputs.interleaved:
        # A read with no mate in the file is a row with `sequence2` NULL, so the
        # same six columns carry both kinds into the intermediate. Reads wait for
        # their mate in memory outside DuckDB's memory_limit (miint's reading docs,
        # linked in the module docstring), so the COPY's peak depends on how far
        # apart mates sit. Peak RSS by /usr/bin/time on an M1 Max (DuckDB 2.0.0,
        # miint built from duckdb-miint#602's code, threads 8, memory_limit 7 GB;
        # GB = 10^9 bytes): a 3.39 GB gzip FASTQ of 67.7M reads, 5.3M of them
        # without a mate, peaked at 3.54 GB in its own order, and at 0.57 GB read
        # without `interleaved_shuffled`. Its first 5M reads (2.30M pairs) peaked
        # at 0.99 GB in their own order and at 1.98 GB with every /1 read first:
        # 0.99 GB more for 2.30M waiting /1 reads, about 430 bytes each. At that
        # rate the whole file's 31.2M pairs with every /1 read first would take
        # about 13.4 GB more than its own order, a peak near 17 GB. That is above
        # the step's `mem_gb` baseline in the workflow YAML, so the runner's OOM
        # escalation would supply it.
        read_fastx_clause = "read_fastx(?, interleaved_shuffled:=true)"
        read_fastx_args = [str(fastq_path)]
    else:
        read_fastx_clause = "read_fastx(?)"
        read_fastx_args = [str(fastq_path)]

    try:
        # FASTQ -> intermediate Parquet. Empty inputs exited via StepNoData
        # above, so read_fastx is guaranteed to have at least one record here.
        with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=memory_gb,
                threads=_DUCKDB_THREADS,
            )
            # `sequence_index` (miint's 1-based per-file row index) is
            # carried through the intermediate so the sequence_idx rewrite
            # below can compute `sequence_index + start - 1` without a
            # window function (with `Mates.PAIRS_ONLY` it renumbers
            # instead: pipeline step 5). Reset-per-file isn't a concern: we
            # always pass exactly one file (or one R1/R2 pair) per
            # execute() call.
            conn.execute(
                "COPY ( SELECT sequence_index,"
                "         read_id,"
                "         sequence1,"
                "         qual1,"
                "         sequence2,"
                "         qual2 "
                f"FROM {read_fastx_clause}) "
                f"TO '{intermediate}' ({PARQUET_OPTS_INTERMEDIATE})",
                read_fastx_args,
            )

        # Count the rows from the Parquet footer (no scan). With `interleaved`,
        # also scan for the pairs: `count(sequence2)` counts the rows
        # `Mates.PAIRS_ONLY` keeps (`sequence2 IS NOT NULL`), so the range
        # minted for them is the range the write fills.
        with duckdb_tmp_dir(workspace) as duckdb_tmp, open_conn() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=memory_gb,
                threads=_DUCKDB_THREADS,
            )
            if inputs.interleaved:
                total, count = conn.execute(
                    "SELECT count(*), count(sequence2) FROM read_parquet(?)",
                    [str(intermediate)],
                ).fetchone()
            else:
                count = conn.execute(
                    "SELECT count(*) FROM read_parquet(?)", [str(intermediate)]
                ).fetchone()[0]
        mates = Mates.KEEP
        if inputs.interleaved:
            if count == 0:
                raise ValueError(
                    f"interleaved FASTQ has no read pairs among its {total} reads:"
                    f" {inputs.fastq_path}"
                )
            if count < total:
                mates = Mates.PAIRS_ONLY
                # A pair is one row holding two reads, so the file held
                # total + count reads.
                print(
                    f"{YAML_STEP_NAME}: interleaved: dropping {total - count} reads with"
                    f" no mate in the file, of {total + count} reads; storing {count} pairs",
                    file=sys.stderr,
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
                mates=mates,
            )
        # Emit the raw read count: the reads out of bcl-convert, before
        # qc/host_filter. write_read_count only does a footer-level count.
        with open_conn() as conn:
            raw_read_count = write_read_count(conn, read_dir, workspace)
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
    # `raw_read_count` is retained for back-compat but read counts are now
    # sourced from the mask.
    return {
        "reads": read_dir,
        "read_staging_dir": workspace,
        "raw_read_count": raw_read_count,
    }

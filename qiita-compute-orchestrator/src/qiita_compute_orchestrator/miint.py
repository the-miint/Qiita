"""Shared miint extension install + DuckDB connection helpers.

Lives at the sibling level (NOT inside `jobs/`) because `jobs/` is the
native-job package — every non-dunder file there must export an
`Inputs` model and an `execute` coroutine (enforced by
`scan_native_jobs`). Shared helpers go alongside, not inside.

miint is **not** installed at runtime here. The deploy stages it once into the
shared `MIINT_EXTENSION_DIRECTORY` (`stage_miint_extension`, driven by
`scripts/stage-miint-extension.sh`), and the runtime paths on the cluster only
`LOAD` it. That removes the per-job download, the compute-node mirror dependency,
and the writable-`$HOME` requirement the old lazy `FORCE INSTALL` carried.
`open_miint_conn()` waits out a lock conflict on a staged extension's `.info`
(`_load_miint`); a path that executes `miint_load_sql()` itself, or its own `LOAD`,
does not.

miint installs from the team mirror by default — the same build across all
Qiita components, no community-vs-mirror patchwork (`MIINT_EXTENSION_REPO`
overrides for a local/dev build). Because the source is always a mirror (its
signing chain is the team's own, not DuckDB's), `allow_unsigned_extensions=true`
is always set. The install/load SQL and connect config are single-sourced in
`qiita_common.duckdb_miint`.
"""

from __future__ import annotations

import logging
import math
import os
import random
import shutil
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

import duckdb
from qiita_common.chunking import CHUNK_ROW_GROUP_SIZE
from qiita_common.duckdb_miint import (
    MIINT_EXTENSION_DIRECTORY_VAR,
    miint_connect_config,
    miint_install_sql,
    miint_load_sql,
)
from qiita_common.parquet import (
    PARQUET_OPTS_AT_REST,  # noqa: F401  re-exported for jobs that import it from here
    PARQUET_OPTS_INTERMEDIATE,  # noqa: F401  re-exported for jobs that import it from here
    PARQUET_OPTS_TRANSFER,
)

from .miint_staging import write_staging_marker

_LOG = logging.getLogger(__name__)

# The Parquet option sets are single-sourced in `qiita_common.parquet` (the one
# module this service and the control plane both depend on), which says which set a
# file takes. They are imported above and re-exported here for the jobs that pull
# them via `from ..miint import ...`; see that module for the ROW_GROUP_SIZE_BYTES /
# preserve_insertion_order semantics.
#
# Cross-component contract: files written with PARQUET_OPTS_AT_REST are registered
# into DuckLake by the Rust data plane (qiita-data-plane, DoAction "register_files").
# Any bump (PARQUET_VERSION, COMPRESSION, etc.) must be verified against the data
# plane's pinned DuckDB version before merging — orchestrator unit tests don't
# exercise the read side, so a breaking bump would surface only in
# `make test-integration` with a confusing data-plane-side trace.
#
# ROW_GROUP_SIZE_BYTES (carried by every set) requires preserve_insertion_order=false,
# which `apply_duckdb_settings` below sets on every pipeline connection.

# Chunked-sequence write constants. Sequence data (genome-scale up to
# ~21 MB per record on GG2) is broken into 64 KB chunks so the DuckLake
# row layout stays narrow on long entries. A write flushes a row group on
# whichever cap it hits first: the ROW_GROUP_SIZE row count (16384
# rows × ~64 KB chunk_data ≈ 1 GB, empirically tuned against GG2 backbone —
# 4.2 GB peak RSS; 32768 OOMs on 30 GB hosts) OR the ROW_GROUP_SIZE_BYTES
# '64MB' size cap inherited from the base set. On dense chunk data the
# 64 MB cap binds first (~1024 chunks), so row groups land at ~64 MB
# rather than ~1 GB — strictly lower write memory and finer pruning, with
# the row-count cap still backstopping sparse/narrow records.
#
# CHUNK_ROW_GROUP_SIZE (and the matching CHUNK_SIZE) are single-sourced in
# `qiita_common.chunking`, shared with the CLI's DoPut path. The actual
# chunking is miint's native `sequence_split` over read_fastx, in
# `stage_local_fasta` (which builds the expression via
# `qiita_common.chunking.sequence_split_expr`).
PARQUET_OPTS_CHUNKED_TRANSFER: str = (
    f"{PARQUET_OPTS_TRANSFER}, ROW_GROUP_SIZE {CHUNK_ROW_GROUP_SIZE}"
)


def parquet_bytes_per_row(conn: duckdb.DuckDBPyConnection, path: Path | str) -> int:
    """Mean decompressed bytes per row (still Parquet-encoded) of the Parquet file or glob
    at `path`, from its footers alone.

    Raises when the footers report no rows or no size. A default would size the write
    for rows of the wrong width, and nothing downstream would notice."""
    rows, size = conn.execute(
        "SELECT (SELECT sum(num_rows) FROM parquet_file_metadata(?)),"
        " sum(total_uncompressed_size) FROM parquet_metadata(?)",
        [str(path), str(path)],
    ).fetchone()
    if not rows or not size:
        raise ValueError(
            f"the Parquet footers at {path} report no rows or no size "
            f"(rows={rows}, uncompressed bytes={size}); cannot size a write from them"
        )
    return max(1, size // rows)


# DuckDB resource caps for native jobs.
#
# Native jobs running under SLURM share their cgroup with the wrapping Python
# process + miint runtime + OS overhead, plus (in some steps) an in-process
# co-consumer like rype/minimap2. DuckDB's `memory_limit` only bounds DuckDB
# itself, so a job must set it BELOW the cgroup. The size each job wants is
# resolved by `resolve_duckdb_memory_gb()` from the real cgroup
# (`slurm_alloc_gb()` / `SLURM_MEM_PER_NODE`) so a per-run `--mem-gb` override
# reaches DuckDB; off SLURM the per-job literal is only the ceiling, itself
# bounded by detected host RAM (`detected_ram_gb()`) so it can never exceed the
# machine it runs on.
# Threads are still passed as a literal (the cgroup cpu allocation) and also size
# the headroom — see `duckdb_headroom_gb`.


@contextmanager
def duckdb_tmp_dir(workspace: Path) -> Iterator[Path]:
    """Create the `<workspace>/.duckdb_tmp` spill directory and remove it on exit.

    Every native DuckDB job spills to this dir — it is what `apply_duckdb_settings`
    hands DuckDB as its `temp_directory`. Routing all of them through this context
    manager makes teardown **structural**: the spill dir (which can grow large and
    otherwise accumulates in the shared work-ticket workspace — SLURM has hit "no
    space in /tmp" from leftover spill) is removed whether the body returns or
    raises. `ignore_errors=True` so cleanup never masks the job's own failure.

    Yields the spill dir to hand to `apply_duckdb_settings`."""
    duckdb_tmp = workspace / ".duckdb_tmp"
    duckdb_tmp.mkdir(parents=True, exist_ok=True)
    try:
        yield duckdb_tmp
    finally:
        shutil.rmtree(duckdb_tmp, ignore_errors=True)


@contextmanager
def fastq_refusal_is_bad_input(paths: Sequence[Path]) -> Iterator[None]:
    """Turn miint's refusal of a FASTQ named in the ticket into the job's bad-input
    error: a plain `duckdb.Error` raised in the body becomes a ValueError, which the
    dispatcher maps to BAD_INPUT, naming `paths` and carrying miint's message.

    miint raises the input it refuses (https://the-miint.github.io/duckdb-miint/reading/)
    as `duckdb.Error` itself, a class its docs do not state (duckdb-miint#604); DuckDB's
    own failures, out of memory or I/O among them, are its subclasses and propagate.
    A FASTQ that an earlier step of the same workflow wrote is not the submitter's
    input, so a read of one stays outside this block."""
    try:
        yield
    except duckdb.Error as exc:
        if type(exc) is not duckdb.Error:
            raise
        named = " and ".join(str(path) for path in paths)
        raise ValueError(f"could not read FASTQ {named}: {exc}") from exc


@contextmanager
def stream_on_probe_side(conn: duckdb.DuckDBPyConnection) -> Iterator[None]:
    """Plan the body's hash joins with each join's written right input as its build
    side, so a registered Arrow stream written as the left input is read past the
    hash table rather than into it. A stream written as the right input is still
    hashed. On a normal exit the optimizer is restored for the connection's later
    statements; on an exception it is left off, and the job's own error propagates.

    DuckDB 2.0.0 estimates a registered Arrow stream at about one row, so its
    build_side_probe_side optimizer builds a join's hash table on the stream, and the
    whole stream is hashed before a row comes out. Copying the chunks of
    HPRCr2-hg38-T2TCHM13v2.0-gencode49 v1.0 (1.40 Tbp) that way wrote no output,
    spilled 909 GB in its first hour, and ran out of memory at 85.6 GiB after 169
    minutes (2026-12-10). With the optimizer off for a whole connection, the chunk
    copy's later `derived ANTI JOIN read_parquet(...)` built on the Parquet file
    rather than on the smaller `derived` table (EXPLAIN, 2026-12-10)."""
    conn.execute("SET disabled_optimizers = 'build_side_probe_side'")
    yield
    conn.execute("RESET disabled_optimizers")


@contextmanager
def mafft_scratch_cwd(base: Path) -> Iterator[Path]:
    """run with CWD in `<base>/.mafft` so MAFFT's scratch (order/pre/trace) lands
    there. MAFFT's create_tmpdir honors $TMPDIR but is skipped on the FFTNS2 and
    PARTTREE strategies, which then litter the CWD (data-dependent). removed on exit.

    chdir is process-global, so the body must be synchronous miint work using
    absolute paths. workaround for duckdb-miint#194 (open); see
    docs/duckdb-miint.md's Open upstream gaps."""
    scratch = base / ".mafft"
    scratch.mkdir(parents=True, exist_ok=True)
    prev = Path.cwd()
    os.chdir(scratch)
    try:
        yield scratch
    finally:
        os.chdir(prev)
        shutil.rmtree(scratch, ignore_errors=True)


def apply_duckdb_settings(
    conn: duckdb.DuckDBPyConnection,
    duckdb_tmp: Path,
    *,
    memory_gb: int,
    threads: int,
) -> None:
    """Apply the four DuckDB settings every chunked-Parquet pipeline
    connection needs:

    - `memory_limit='{N}GB'` — cap RAM so SLURM cgroups don't OOM-kill.
    - `threads={N}` — bound parallelism. The default would try to use
      all host cores, which can blow `memory_limit` because parallel
      operators (HASH_AGG, sort) keep per-thread state.
    - `preserve_insertion_order=false` — let DuckDB parallelize freely.
      All chunked-sequence pipelines reconstruct order via an explicit
      `chunk_index` (or per-file `sequence_index`), so DuckDB doesn't
      need to preserve scan order. Required for the chunked-sequence
      write path (see `feedback_sequence_chunking`) — without it the
      vectorized engine buffers row groups in memory rather than
      flushing eagerly, OOMing on genome-heavy uploads.
    - `temp_directory='{workspace}/.duckdb_tmp'` — spill on the same
      fast scratch as the workspace, not the system /tmp (which is
      often small tmpfs).

    `memory_gb` and `threads` are the actual DuckDB caps the caller
    wants set — NOT the workflow YAML's allocation. The caller is
    responsible for choosing values that fit (a) the SLURM cgroup
    allocation (memory_gb < yaml_mem_gb), and (b) the query shape's
    parallel-state cost (threads may need to be below yaml_cpu for
    HASH_AGG-heavy workloads — see hash_sequences). A future refactor
    should derive these from JobParams.baseline_resources plus per-job
    overrides, eliminating the duplicated literals."""
    conn.execute(f"SET memory_limit='{memory_gb}GB'")
    conn.execute(f"SET threads={threads}")
    conn.execute("SET preserve_insertion_order=false")
    conn.execute(f"SET temp_directory='{duckdb_tmp}'")


# Headroom reserved below the SLURM cgroup ceiling so DuckDB's `memory_limit`
# (and any in-process co-consumer's budget) sits under the cgroup — otherwise the
# kernel OOM-kills the whole step instead of DuckDB raising a catchable
# OutOfMemory. Two components:
#
#  - a flat base for the Python interpreter + miint/OS overhead, and
#  - a per-thread term, because `memory_limit` is a SOFT target DuckDB overshoots
#    in actual RSS, and the overshoot grows with parallelism (per-thread operator
#    state — sort/HASH_AGG runs that DuckDB doesn't perfectly bound). A flat
#    headroom that is fine for the 4-thread steps is tight for the 8-thread `load`
#    step. fastq_to_parquet.py's DuckDB resource caps derive the per-thread
#    resident figure for long-read work, most of it inside the limit; we reserve
#    ~0.5 GB/thread on TOP of the limit as the above-limit margin — an envelope
#    sized for the 8-thread `load` step, to refine against a real genome-scale
#    MaxRSS.
DUCKDB_BASE_HEADROOM_GB = 2
DUCKDB_PER_THREAD_HEADROOM_GB = 0.5


def slurm_alloc_gb() -> int | None:
    """The step's true memory ceiling (GB) from the SLURM cgroup, or None off SLURM.

    The SLURM launcher submits each step with `memory_per_node` (i.e. `--mem`), so
    SLURM exports `SLURM_MEM_PER_NODE` (in MB) into the job environment — the
    authoritative per-step allocation, and the ONLY channel by which the per-run
    `--mem-gb` override reaches a job's in-process memory caps. The local
    backend and unit tests run with the var absent → returns None, and callers fall
    back to their per-job literal, itself bounded by detected host RAM. A malformed
    value is treated as absent (fail soft to the literal rather than crash a job
    over an env quirk)."""
    raw = os.environ.get("SLURM_MEM_PER_NODE")
    if not raw:
        return None
    try:
        return int(raw) // 1024
    except ValueError:
        return None


def duckdb_headroom_gb(threads: int) -> int:
    """Headroom (GB) to keep below the cgroup ceiling for a `threads`-wide DuckDB
    run: the flat base plus a per-thread above-limit margin (see the constants).
    Rounds the per-thread term up so the margin is never under-reserved."""
    return DUCKDB_BASE_HEADROOM_GB + math.ceil(threads * DUCKDB_PER_THREAD_HEADROOM_GB)


# Off SLURM there is no `SLURM_MEM_PER_NODE` to read; the ceiling is the host
# (or its container). The limit files are resolved from this process's OWN
# cgroup (/proc/self/cgroup) and its ancestors, not read only at the mount
# root: a container on the host cgroup namespace (Docker without --cgroupns)
# sits under /docker/<id> where the root carries no limit, and sysconf alone
# would report the host the container sits on.
_CGROUP_V2_MOUNT = Path("/sys/fs/cgroup")
_CGROUP_V1_MOUNT = Path("/sys/fs/cgroup/memory")
_PROC_SELF_CGROUP = Path("/proc/self/cgroup")


def _cgroup_limit_files() -> list[Path]:
    """The cgroup memory-limit files this process is subject to: v2 `memory.max`
    / v1 `memory.limit_in_bytes` at each ancestor cgroup from
    `/proc/self/cgroup` up to its mount root, deduped. Empty when /proc is
    unreadable or names no memory controller, so the caller steps to sysconf."""
    try:
        lines = _PROC_SELF_CGROUP.read_text().splitlines()
    except OSError:
        return []
    files: list[Path] = []
    for line in lines:
        try:
            _, controllers, rel = line.split(":", 2)
        except ValueError:
            continue
        if not controllers:
            mount, name = _CGROUP_V2_MOUNT, "memory.max"
        elif "memory" in controllers.split(","):
            mount, name = _CGROUP_V1_MOUNT, "memory.limit_in_bytes"
        else:
            continue
        parts = [seg for seg in rel.split("/") if seg]
        for depth in range(len(parts), -1, -1):
            files.append(mount.joinpath(*parts[:depth], name))
    return list(dict.fromkeys(files))


def _sysconf_ram_gb() -> int | None:
    """The host's physical memory (GB) via sysconf, or None where unsupported."""
    try:
        gib = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") // 1024**3
    except ValueError, OSError:
        return None
    return gib if gib >= 1 else None


def detected_ram_gb() -> int | None:
    """The RAM ceiling (GB) a native job may assume off SLURM, or None undetectable.

    This is the ceiling `resolve_duckdb_memory_gb()` substitutes when
    `slurm_alloc_gb()` is None: the TIGHTEST limit across this process's own
    cgroup and every ancestor up to the mount root (v2 `memory.max`, v1
    `memory.limit_in_bytes` — see `_cgroup_limit_files`), else the host's
    physical memory from sysconf. The walk matters twice: a container on the
    host cgroup namespace has no limit file at the mount root, and an ancestor
    can be tighter than the process's own cgroup.

    Fail-soft by contract: an unreadable /proc or limit file, cgroup v2's `max`
    (unlimited), the v1 unlimited sentinel (a value at or above the host
    total), and an unsupported sysconf each step to the next source; total
    failure returns None and callers keep their literal. A cgroup limit below
    1 GB floors to 1, matching `resolve_duckdb_memory_gb`'s own floor."""
    total = _sysconf_ram_gb()
    total_bytes = None if total is None else total * 1024**3
    tightest: int | None = None
    for path in _cgroup_limit_files():
        try:
            raw = path.read_text().strip()
        except OSError:
            continue
        if not raw.isdecimal():
            continue
        value = int(raw)
        if total_bytes is not None and value >= total_bytes:
            continue
        if tightest is None or value < tightest:
            tightest = value
    if tightest is not None:
        return max(1, tightest // 1024**3)
    return total


def resolve_duckdb_memory_gb(
    fallback_gb: int, *, threads: int, reserve_gb: int = 0, cap_gb: int | None = None
) -> int:
    """DuckDB `memory_limit` (GB) sized to the real allocation, not a literal.

    Under SLURM the limit tracks the cgroup: ``alloc - headroom(threads) -
    reserve_gb``, which is how a `--mem-gb` override finally reaches DuckDB.
    Off SLURM (`slurm_alloc_gb()` is None) `fallback_gb` is a CEILING, not the
    answer: it is bounded by ``detected_ram_gb() - headroom(threads) -
    reserve_gb`` so a host that can't back the literal (a 32 GB box running
    `load`'s 31 GB) still leaves room for the rest of the machine and for the
    co-consumer `reserve_gb` carves out. Detection failure keeps the literal,
    and a host at or above ``fallback + headroom + reserve`` is unchanged.

    `threads` sizes the headroom (DuckDB's above-limit RSS overshoot scales with
    parallelism — see `duckdb_headroom_gb`); pass the same value handed to
    `apply_duckdb_settings`. `reserve_gb` carves budget out of the ceiling for an
    in-process co-consumer that shares the box with DuckDB (rype / minimap2 do
    their heavy work in-process). `cap_gb` bounds DuckDB's share even when the allocation is
    large — a co-consumer job wants DuckDB modest (it only feeds/reassembles
    chunks), not allocation-sized. Never returns < 1."""
    alloc = slurm_alloc_gb()
    if alloc is not None:
        resolved = alloc - duckdb_headroom_gb(threads) - reserve_gb
    else:
        ram = detected_ram_gb()
        resolved = (
            fallback_gb
            if ram is None
            else min(fallback_gb, ram - duckdb_headroom_gb(threads) - reserve_gb)
        )
    if cap_gb is not None:
        resolved = min(resolved, cap_gb)
    return max(1, resolved)


# ENA's file server drops connections in bursts that outlast DuckDB's default of 3
# retries. These allow 8 retries per request. DuckDB 2.0 draws each wait at random from
# [0, 500 ms × 2^(retry - 1)], capped at 20 s, so 8 retries wait up to about 70 s in all,
# about 35 s on average (38-46 s measured). A throttled 429 or 503 gets 5 retries more,
# each waiting in the upper half of its range and at least the server's Retry-After (up
# to 20 s). DuckDB also charges each retry to its per-host retry quota, which belongs to
# the database and has no setting: 500 tokens, 10 for a retry after a dropped connection
# (so about 50 of those) and 5 for any other. A request that succeeds first time gives
# back 1 token, one that succeeds after retrying gives back its last retry's cost, and a
# minute without a request to the host refills the quota. The waits, the throttle rule
# and the quota are read from DuckDB 2.0.0's source; a loopback probe confirmed the ~50
# dropped-connection retries. miint's own reopen of a failed FASTQ open doubles what a
# dead open costs (docs/duckdb-miint.md, duckdb-miint#391).
# Applied as session SETs after httpfs is loaded, not in the connect config: a
# connect-time httpfs setting makes connect() autoinstall httpfs, and a GLOBAL value would
# nest under the 3-try retry loop of miint's Portal ENAClient. FASTQ downloads run through
# the connection's own filesystem and take the session values.
MIINT_HTTP_RETRY_SETTINGS: dict[str, str] = {
    "http_retries": "8",
    "http_retry_wait_ms": "500",
    "http_retry_backoff": "2",
}


# Every native job LOADs miint and httpfs from the one extension directory the deploy
# staged on the cluster's shared filesystem, so jobs on different nodes LOAD the same
# files at the same moment. When DuckDB loads an extension by name, it reads the
# extension's `.info` file under a shared fcntl lock that it does not wait for. If the
# filesystem reports a conflicting lock, the LOAD fails at once with "Could not set lock
# on file". The only exclusive lock DuckDB takes there is INSTALL's, on a temporary file
# it then renames over the `.info`, and only the deploy INSTALLs. (Read from DuckDB
# 2.0.0's source.)
#
# The cluster's failures said "Conflicting lock is held in PID 0". DuckDB asks the
# filesystem who holds the lock and prints that pid. PID 0 means either that no lock was
# found by then, or that the holder is not a process on this node. So the conflict comes
# from how the shared filesystem reports other nodes' locks, and is expected to clear in
# moments; how long it lasts has not been measured.
#
# The LOAD is therefore retried after each of these waits, each shortened at random so
# jobs that started together do not retry together. The waits are a starting point, not
# a measured bound. When a lock is still held after the last wait, the job fails with
# DuckDB's error.
MIINT_LOAD_LOCK_RETRY_DELAYS_S: tuple[float, ...] = (0.5, 1.0, 2.0, 4.0, 8.0)


def _is_extension_lock_conflict(exc: duckdb.IOException) -> bool:
    """True if `exc` is DuckDB refusing a lock on an installed extension's `.info`, as
    opposed to any other IO failure (a missing extension, or a lock on a database
    file), which a wait does not clear."""
    text = str(exc)
    return "Could not set lock on file" in text and '.duckdb_extension.info"' in text


def _load_miint(conn: duckdb.DuckDBPyConnection) -> None:
    """Run `miint_load_sql()` on `conn`, retrying a lock conflict on a staged
    extension per `MIINT_LOAD_LOCK_RETRY_DELAYS_S`. Repeating the statements is safe:
    DuckDB raises the conflict before it loads the library, and a LOAD of an extension
    already loaded does nothing."""
    for delay in MIINT_LOAD_LOCK_RETRY_DELAYS_S:
        try:
            conn.execute(miint_load_sql())
            return
        except duckdb.IOException as exc:
            if not _is_extension_lock_conflict(exc):
                raise
            wait = random.uniform(delay / 2, delay)
            _LOG.warning("LOAD met a lock on a staged extension; retrying in %.2fs: %s", wait, exc)
            time.sleep(wait)
    conn.execute(miint_load_sql())


def open_conn() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the miint-load config: unsigned
    extensions are always allowed (miint installs from a mirror, not a
    DuckDB-signed channel), and the extension_directory is used when
    MIINT_EXTENSION_DIRECTORY is set. Config resolution is shared with the CLI
    via `qiita_common.duckdb_miint.miint_connect_config`. Does **not** LOAD
    miint — use `open_miint_conn()` when you need the extension."""
    return duckdb.connect(":memory:", config=miint_connect_config())


def open_miint_conn() -> duckdb.DuckDBPyConnection:
    """Open a fresh DuckDB connection with the miint extension LOADed and
    `MIINT_HTTP_RETRY_SETTINGS` applied.

    LOAD-only: miint is pre-staged into MIINT_EXTENSION_DIRECTORY at deploy, so
    this never installs, downloads, or touches the mirror. If the extension is
    missing from the staged directory (a forgotten/failed deploy stage), the
    LOAD raises a DuckDB error — fail loud, as intended. The caller owns the
    connection and must close it.

    Deliberately does NOT call `require_staged_extension_directory()` (which the
    control plane's `connect_with_miint_staged()` does). The CO does not need it
    and would regress if it did: on `COMPUTE_BACKEND=slurm` the var is already
    required at boot (`_resolve_slurm_settings` iterates MIINT_REQUIRED_JOB_VARS
    and keeps the unit DOWN without it), so this is unreachable with it unset;
    and a native job gets a writable per-ticket `HOME` (`slurm/payload.py` points
    HOME at the workspace precisely so DuckDB can cache extensions), so it never
    hits the `/dev/null` home the CP hit. On `COMPUTE_BACKEND=local` (dev/smoke)
    the var is legitimately unset and a developer's own `$HOME` resolves fine —
    requiring it here would break that path for every native job.

    A lock conflict on a staged extension is waited out (`_load_miint`)."""
    conn = open_conn()
    _load_miint(conn)
    for name, value in MIINT_HTTP_RETRY_SETTINGS.items():
        conn.execute(f"SET {name}={value}")
    return conn


def stage_miint_extension() -> str:
    """Deploy-time staging: install miint (and httpfs, per `miint_install_sql`)
    into the configured extension_directory, then LOAD to prove it is usable.

    Runs once per deploy, so FORCE is right for miint — it refreshes the shared
    directory to the mirror's current build. Returns the resolved
    extension_directory for the caller to report."""
    with open_conn() as conn:
        conn.execute(miint_install_sql(force=True))
        conn.execute(miint_load_sql())
        # Install the GPL-boundary tool host ONCE, here at deploy time — not per
        # job. Several GPL-licensed tools (bowtie2 alignment, vsearch, …) run
        # out-of-process behind this boundary; a native job that uses one only
        # LOADs miint and relies on the boundary being pre-installed. Idempotent
        # (a no-op once the binary is cached), and this stage runs as the account
        # that owns the extension directory (qiita-orch in prod), the same account
        # the SLURM jobs run as, so the cached binary is reachable at job runtime.
        conn.execute("SELECT install_gpl_boundary()")
    # Record the staged build's fingerprint so the next deploy can skip a
    # redundant FORCE INSTALL when the mirror hasn't moved (see miint_staging).
    write_staging_marker()
    return os.environ.get(MIINT_EXTENSION_DIRECTORY_VAR, "<duckdb default ~/.duckdb>")

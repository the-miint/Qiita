"""Reclaim finished tickets' scratch workspaces, keeping each attempt's `logs/`.

Only the children of `ticket/<idx>/<step>/attempt-<n>/` other than `logs/` are deleted,
so the step-logs route keeps serving and the ticket's directory skeleton stays. Each
kept log is gzipped, with its end kept in plain text for the route.
"""

from __future__ import annotations

import gzip
import os
import shutil
import stat
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import asyncpg
from qiita_common.actions import STEP_LOGS_SUBDIR
from qiita_common.models import TERMINAL_STEP_PROGRESS_STATES, WorkTicketState

from .backfill.assembly_gene_call import RunStatus as GeneCallRunStatus
from .backfill.assembly_gene_call import plan_backfill as plan_gene_call_backfill
from .backfill.syndna_read_count import plan_backfill as plan_syndna_backfill
from .ena_import import DOWNLOAD_ENA_STUDY_ACTION_ID
from .ena_import.registration import fetch_pool_download_ticket
from .workspace import (
    ATTEMPT_DIR_PREFIX,
    COMPRESSED_STEP_LOG_SUFFIX,
    STEP_LOG_TAIL_MAX_BYTES,
    STEP_LOG_TAIL_SUFFIX,
    compressed_step_log,
    step_log_tail,
    ticket_workspace,
)

RECLAIMABLE_STATES = (WorkTicketState.COMPLETED.value, WorkTicketState.NO_DATA.value)
_SUPERSEDABLE_STATES = (WorkTicketState.FAILED.value, WorkTicketState.CANCELLED.value)

# Allocated in the advisory-lock registry in `repositories/__init__.py`.
RECLAIM_LOCK_KEY = 4_310_290_150

_MAX_BIGINT = 2**63 - 1

# The fastest level: kept logs are mostly one message repeated, which barely shrinks
# further at higher levels, and a reclaim over terabytes of them is bound by speed.
_LOG_GZIP_LEVEL = 1
_PARTIAL_SUFFIX = ".partial"
_COPY_CHUNK_BYTES = 1 << 20

_ELIGIBLE_SQL = """
SELECT wt.work_ticket_idx, wt.action_id, wt.state, wt.sequenced_pool_idx
  FROM qiita.work_ticket wt
 WHERE wt.updated_at < $1
   AND ($2::text IS NULL OR wt.action_id = $2)
   AND ($3::bigint IS NULL OR wt.work_ticket_idx = $3)
   AND (wt.state = ANY($4::qiita.work_ticket_state[])
        OR (wt.state = ANY($5::qiita.work_ticket_state[])
            AND wt.action_id = $6
            AND wt.sequenced_pool_idx IS NOT NULL))
   AND NOT EXISTS (
         SELECT 1 FROM qiita.work_ticket_step wts
          WHERE wts.work_ticket_idx = wt.work_ticket_idx
            AND wts.state <> ALL($7::text[])
       )
 ORDER BY wt.work_ticket_idx
"""


class ReclaimLockHeld(RuntimeError):
    """Another reclaim run holds the advisory lock."""


@dataclass(frozen=True, slots=True)
class Usage:
    total_bytes: int
    reclaimable_bytes: int
    log_bytes: int
    uncompressed_log_bytes: int
    inodes: int
    kept_inodes: int


_NO_USAGE = Usage(0, 0, 0, 0, 0, 0)


@dataclass(frozen=True, slots=True)
class TicketPlan:
    """One workspace; an orphan (no work_ticket row) has no action or state."""

    work_ticket_idx: int
    action_id: str | None
    state: str | None
    usage: Usage
    error: str | None = None


@dataclass(frozen=True, slots=True)
class ReclaimPlan:
    ticket_root: Path
    cutoff: datetime
    action_id: str | None
    tickets: list[TicketPlan] = field(default_factory=list)
    orphans: list[TicketPlan] = field(default_factory=list)
    backfill_skipped: list[int] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ApplyResult:
    reclaimed: list[TicketPlan] = field(default_factory=list)
    skipped: list[tuple[int, str]] = field(default_factory=list)
    failures: list[tuple[int, str]] = field(default_factory=list)


def _workspace_dir(ticket_root: Path, work_ticket_idx: int) -> Path:
    root = ticket_root.resolve()
    path = ticket_workspace(root, work_ticket_idx)
    if path.is_symlink():
        raise ValueError(f"{path} is a symlink; refusing to reclaim it")
    if path.resolve().parent != root:
        raise ValueError(f"{path} is not directly under {root}")
    return path


def _raise(exc: OSError) -> None:
    raise exc


def _attempt_dirs(ticket_dir: Path) -> list[Path]:
    attempts = []
    for step in os.scandir(ticket_dir):
        if not step.is_dir(follow_symlinks=False):
            continue
        for attempt in os.scandir(step.path):
            if attempt.is_dir(follow_symlinks=False) and attempt.name.startswith(
                ATTEMPT_DIR_PREFIX
            ):
                attempts.append(Path(attempt.path))
    return attempts


def _is_uncompressed_log(name: str) -> bool:
    return not name.endswith((COMPRESSED_STEP_LOG_SUFFIX, STEP_LOG_TAIL_SUFFIX, _PARTIAL_SUFFIX))


def measure_workspace(ticket_root: Path, work_ticket_idx: int) -> Usage:
    """Size one workspace per inode. An inode is reclaimable only when every one of its
    links sits in the deleted area; the rest of its bytes are still held elsewhere. A
    log not yet compressed counts twice toward the inodes left behind: its gzip and
    its tail replace it."""
    ticket_dir = _workspace_dir(ticket_root, work_ticket_idx)
    seen: dict[tuple[int, int], os.stat_result] = {}
    freed_links: dict[tuple[int, int], int] = {}
    kept: set[tuple[int, int]] = set()
    in_logs: set[tuple[int, int]] = set()
    uncompressed: set[tuple[int, int]] = set()

    def visit(path: str, parts: tuple[str, ...]) -> None:
        st = os.lstat(path)
        key = (st.st_dev, st.st_ino)
        seen[key] = st
        under_attempt = len(parts) >= 3 and parts[1].startswith(ATTEMPT_DIR_PREFIX)
        if under_attempt and parts[2] != STEP_LOGS_SUBDIR:
            freed_links[key] = freed_links.get(key, 0) + 1
            return
        kept.add(key)
        if under_attempt:
            in_logs.add(key)
            if len(parts) == 4 and stat.S_ISREG(st.st_mode) and _is_uncompressed_log(parts[3]):
                uncompressed.add(key)

    visit(str(ticket_dir), ())
    for dirpath, dirnames, filenames in os.walk(ticket_dir, onerror=_raise):
        base = Path(dirpath).relative_to(ticket_dir).parts
        for name in dirnames + filenames:
            visit(os.path.join(dirpath, name), (*base, name))

    files = {k: st for k, st in seen.items() if not stat.S_ISDIR(st.st_mode)}
    return Usage(
        total_bytes=sum(st.st_size for st in files.values()),
        reclaimable_bytes=sum(
            st.st_size for k, st in files.items() if freed_links.get(k) == st.st_nlink
        ),
        log_bytes=sum(st.st_size for k, st in files.items() if k in in_logs),
        uncompressed_log_bytes=sum(st.st_size for k, st in files.items() if k in uncompressed),
        inodes=len(seen),
        kept_inodes=len(kept) + len(uncompressed),
    )


def _remove_tree(path: str, collect) -> None:
    """Delete `path` without following symlinks, restoring owner write on read-only
    directories we own (container output dirs are 0550)."""
    try:
        st = os.lstat(path)
        if st.st_uid == os.geteuid() and not st.st_mode & stat.S_IWUSR:
            os.chmod(path, st.st_mode | stat.S_IWUSR)
        entries = list(os.scandir(path))
    except OSError as exc:
        collect(os.chmod, path, exc)
        return
    for entry in entries:
        if entry.is_dir(follow_symlinks=False):
            _remove_tree(entry.path, collect)
            continue
        try:
            os.unlink(entry.path)
        except OSError as exc:
            collect(os.unlink, entry.path, exc)
    try:
        os.rmdir(path)
    except OSError as exc:
        collect(os.rmdir, path, exc)


def _publish(dest: Path, like: os.stat_result, write) -> None:
    """Write `dest` through a `.partial` sibling and rename it into place, so `dest`
    only ever exists complete; it takes the permissions and times of `like`."""
    partial = dest.with_name(dest.name + _PARTIAL_SUFFIX)
    fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as fh:
        write(fh)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(partial, stat.S_IMODE(like.st_mode))
    os.utime(partial, ns=(like.st_atime_ns, like.st_mtime_ns))
    os.replace(partial, dest)


def _is_regular_file(path: Path) -> bool:
    try:
        return stat.S_ISREG(os.lstat(path).st_mode)
    except FileNotFoundError:
        return False


def compress_log(log: Path) -> None:
    """Replace `log` with its gzip and a plain copy of its end.

    The gzip, then the tail, then the plain log goes, so the route can read the log at
    every point. A run interrupted part-way leaves at most a `.partial`, which the next
    run rewrites, or finished files it keeps."""
    fd = os.open(log, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as src:
        st = os.fstat(src.fileno())
        if not _is_regular_file(compressed_step_log(log)):

            def write_gzip(fh) -> None:
                with gzip.GzipFile(
                    filename=log.name,
                    mode="wb",
                    compresslevel=_LOG_GZIP_LEVEL,
                    fileobj=fh,
                    mtime=int(st.st_mtime),
                ) as gz:
                    shutil.copyfileobj(src, gz, _COPY_CHUNK_BYTES)

            _publish(compressed_step_log(log), st, write_gzip)
        if not _is_regular_file(step_log_tail(log)):
            # One byte more than the route reads, so reading the tail drops a partial
            # first line and flags truncation exactly as reading the whole log did.
            keep = min(st.st_size, STEP_LOG_TAIL_MAX_BYTES + 1)

            def write_tail(fh) -> None:
                src.seek(st.st_size - keep)
                fh.write(src.read(keep))

            _publish(step_log_tail(log), st, write_tail)
    os.unlink(log)


def _compress_logs(logs_dir: str, collect) -> None:
    try:
        entries = list(os.scandir(logs_dir))
    except OSError as exc:
        collect(os.scandir, logs_dir, exc)
        return
    for entry in entries:
        if not entry.is_file(follow_symlinks=False) or not _is_uncompressed_log(entry.name):
            continue
        try:
            compress_log(Path(entry.path))
        except OSError as exc:
            collect(compress_log, entry.path, exc)


def reclaim_workspace(ticket_root: Path, work_ticket_idx: int) -> list[str]:
    """Delete everything under each attempt except `logs/`, and compress each log in
    `logs/`; return the failures, not raise."""
    errors: list[str] = []

    def collect(_func, path, exc) -> None:
        errors.append(f"{path}: {exc}")

    try:
        for attempt in _attempt_dirs(_workspace_dir(ticket_root, work_ticket_idx)):
            for child in list(os.scandir(attempt)):
                if child.name == STEP_LOGS_SUBDIR:
                    if child.is_dir(follow_symlinks=False):
                        _compress_logs(child.path, collect)
                    continue
                if child.is_dir(follow_symlinks=False):
                    _remove_tree(child.path, collect)
                    continue
                try:
                    os.unlink(child.path)
                except OSError as exc:
                    collect(os.unlink, child.path, exc)
    except (OSError, ValueError) as exc:
        errors.append(str(exc))
    return errors


@asynccontextmanager
async def reclaim_lock(pool: asyncpg.Pool) -> AsyncIterator[None]:
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT pg_try_advisory_lock($1)", RECLAIM_LOCK_KEY):
            raise ReclaimLockHeld("another scratch reclaim is running")
        try:
            yield
        finally:
            await conn.fetchval("SELECT pg_advisory_unlock($1)", RECLAIM_LOCK_KEY)


async def _eligible(
    pool: asyncpg.Pool,
    *,
    cutoff: datetime,
    action_id: str | None,
    work_ticket_idx: int | None = None,
) -> list[asyncpg.Record]:
    rows = await pool.fetch(
        _ELIGIBLE_SQL,
        cutoff,
        action_id,
        work_ticket_idx,
        list(RECLAIMABLE_STATES),
        list(_SUPERSEDABLE_STATES),
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        [s.value for s in TERMINAL_STEP_PROGRESS_STATES],
    )
    eligible = []
    for row in rows:
        if row["state"] in _SUPERSEDABLE_STATES:
            latest = await fetch_pool_download_ticket(
                pool, sequenced_pool_idx=row["sequenced_pool_idx"]
            )
            if latest is None or latest["work_ticket_idx"] <= row["work_ticket_idx"]:
                continue
        eligible.append(row)
    return eligible


def _measured(ticket_root: Path, idx: int, action_id: str | None, state: str | None) -> TicketPlan:
    try:
        return TicketPlan(idx, action_id, state, measure_workspace(ticket_root, idx))
    except (OSError, ValueError) as exc:
        return TicketPlan(idx, action_id, state, _NO_USAGE, error=str(exc))


async def _orphan_idxs(pool: asyncpg.Pool, ticket_root: Path) -> list[int]:
    named = sorted(
        int(e.name)
        for e in os.scandir(ticket_root)
        if e.name.isascii()
        and e.name.isdigit()
        and str(int(e.name)) == e.name
        and int(e.name) <= _MAX_BIGINT
        and (e.is_dir(follow_symlinks=False) or e.is_symlink())
    )
    known = await pool.fetch(
        "SELECT work_ticket_idx FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
        named,
    )
    known_idxs = {r["work_ticket_idx"] for r in known}
    return [i for i in named if i not in known_idxs]


async def plan_reclaim(
    pool: asyncpg.Pool, *, ticket_root: Path, cutoff: datetime, action_id: str | None = None
) -> ReclaimPlan:
    """Read-only: the eligible workspaces, the backfill skips, and the orphans. A
    workspace a backfill still reads (the SynDNA backfill's, or the gene-call
    recovery's for a run it can still recover) is skipped."""
    root = ticket_root.resolve()
    backfill = await plan_syndna_backfill(pool, ticket_root=root)
    needed = {p.work_ticket_idx for p in backfill.writable()}
    gene_calls = await plan_gene_call_backfill(pool, ticket_root=root)
    needed |= {
        r.source_work_ticket_idx
        for r in gene_calls.runs
        if r.status in (GeneCallRunStatus.WRITABLE, GeneCallRunStatus.IN_FLIGHT)
        and r.source_work_ticket_idx is not None
    }
    tickets, skipped = [], []
    for row in await _eligible(pool, cutoff=cutoff, action_id=action_id):
        idx = row["work_ticket_idx"]
        if not os.path.lexists(ticket_workspace(root, idx)):
            continue
        if idx in needed:
            skipped.append(idx)
            continue
        tickets.append(_measured(root, idx, row["action_id"], row["state"]))
    orphans = [_measured(root, idx, None, None) for idx in await _orphan_idxs(pool, root)]
    return ReclaimPlan(root, cutoff, action_id, tickets, orphans, skipped)


async def apply_reclaim(
    pool: asyncpg.Pool, plan: ReclaimPlan, *, include_orphans: bool = False
) -> ApplyResult:
    """Reclaim each planned workspace after re-checking it is still eligible (or still an
    orphan); one ticket's failure does not stop the rest."""
    result = ApplyResult()
    targets = [(t, False) for t in plan.tickets]
    if include_orphans:
        targets += [(o, True) for o in plan.orphans]
    for target, orphan in targets:
        idx = target.work_ticket_idx
        if target.error:
            result.failures.append((idx, target.error))
        elif orphan and await pool.fetchval(
            "SELECT EXISTS (SELECT 1 FROM qiita.work_ticket WHERE work_ticket_idx = $1)", idx
        ):
            result.skipped.append((idx, "now has a work_ticket row"))
        elif not orphan and not await _eligible(
            pool, cutoff=plan.cutoff, action_id=plan.action_id, work_ticket_idx=idx
        ):
            result.skipped.append((idx, "no longer eligible"))
        elif errors := reclaim_workspace(plan.ticket_root, idx):
            result.failures.append((idx, f"{len(errors)} error(s); first: {errors[0]}"))
        else:
            result.reclaimed.append(target)
    return result

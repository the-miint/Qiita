"""`open_miint_conn` waits out a lock conflict on the staged extension's `.info`, and
fails at once on any other LOAD error. Why the conflict is waited out is stated at
`MIINT_LOAD_LOCK_RETRY_DELAYS_S` in `miint.py`.

Each test makes the conflict by having another process hold a lock on a staged
extension's `.info`.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
from qiita_common.duckdb_miint import MIINT_EXTENSION_DIRECTORY_VAR

from qiita_compute_orchestrator import miint
from qiita_compute_orchestrator.miint import open_miint_conn

# Holds an exclusive lock on argv[1] for argv[2] seconds, saying when it has it. A
# separate process, because fcntl locks belong to a process: one taken here would not
# conflict with DuckDB's own.
_HOLD_LOCK = """
import fcntl, sys, time
with open(sys.argv[1], "r+") as fh:
    fcntl.lockf(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print("locked", flush=True)
    time.sleep(float(sys.argv[2]))
"""


def _staged_info_file(extension: str) -> Path:
    ext_dir = Path(os.environ[MIINT_EXTENSION_DIRECTORY_VAR])
    (info,) = ext_dir.glob(f"v{duckdb.__version__}/*/{extension}.duckdb_extension.info")
    return info


def _hold_lock(seconds: float, extension: str = "miint") -> subprocess.Popen:
    holder = subprocess.Popen(
        [sys.executable, "-c", _HOLD_LOCK, str(_staged_info_file(extension)), str(seconds)],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert holder.stdout.readline().strip() == "locked"
    return holder


@pytest.fixture
def fast_backoff(monkeypatch):
    """Twenty waits of at most 0.1 s, and at least 1 s in all once each is shortened at
    random, so a lock held for half a second clears well inside the window and the
    tests stay quick."""
    monkeypatch.setattr(miint, "MIINT_LOAD_LOCK_RETRY_DELAYS_S", (0.1,) * 20)


def _retry_warnings(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == miint.__name__ and r.levelno == logging.WARNING]


# Both, because a retry repeats every LOAD in `miint_load_sql()`, including one that
# already succeeded before the other met the lock.
@pytest.mark.parametrize("extension", ["miint", "httpfs"])
def test_a_lock_conflict_that_clears_does_not_fail_the_load(extension, fast_backoff, caplog):
    """Another job's lock on the shared `.info` is released half a second in; the LOAD
    waits it out and the connection comes back with both extensions loaded."""
    holder = _hold_lock(0.5, extension)
    try:
        with caplog.at_level(logging.WARNING, logger=miint.__name__):
            conn = open_miint_conn()
        try:
            loaded = conn.execute(
                "SELECT count(*) FROM duckdb_extensions() "
                "WHERE loaded AND extension_name IN ('miint', 'httpfs')"
            ).fetchone()
        finally:
            conn.close()
    finally:
        holder.wait(timeout=10)
    assert loaded == (2,)
    assert _retry_warnings(caplog), "the load never met the lock; this test proves nothing"


def test_a_lock_that_does_not_clear_still_fails_loud(monkeypatch, caplog):
    """The wait is bounded: a lock held past every retry surfaces DuckDB's own error,
    after exactly one retry per configured delay."""
    monkeypatch.setattr(miint, "MIINT_LOAD_LOCK_RETRY_DELAYS_S", (0.01, 0.01, 0.01))
    holder = _hold_lock(30)
    try:
        with caplog.at_level(logging.WARNING, logger=miint.__name__):
            with pytest.raises(duckdb.IOException, match="Could not set lock on file"):
                open_miint_conn()
    finally:
        holder.kill()
        holder.wait(timeout=10)
    assert len(_retry_warnings(caplog)) == 3


def test_a_missing_extension_is_not_retried(fast_backoff, monkeypatch, tmp_path, caplog):
    """Only the lock conflict waits. A directory the deploy never staged fails at once,
    as it did before, rather than after the whole backoff."""
    monkeypatch.setenv(MIINT_EXTENSION_DIRECTORY_VAR, str(tmp_path))
    with caplog.at_level(logging.WARNING, logger=miint.__name__):
        with pytest.raises(duckdb.IOException):
            open_miint_conn()
    assert not _retry_warnings(caplog)


@pytest.mark.parametrize(
    "message",
    [
        pytest.param(
            'IO Error: Could not set lock on file "/scratch/x.duckdb": Conflicting lock '
            "is held in /usr/bin/python3.14 (PID 4242) by user qiita. See also "
            "https://duckdb.org/docs/current/connect/concurrency",
            id="lock-on-a-database-file",
        ),
        pytest.param(
            'IO Error: Cannot open file "/ext/v2.0.0/linux_amd64/'
            'miint.duckdb_extension.info": Permission denied',
            id="unreadable-info",
        ),
    ],
)
def test_an_io_error_that_is_not_a_lock_on_an_info_is_not_retried(message):
    """Each shares half of the `.info` conflict's text: a database file opened by two
    processes raises the same "Could not set lock on file", and an unreadable `.info`
    names the same file. Both must fail at once (`_is_extension_lock_conflict` says
    why). The texts are DuckDB 2.0.0's, captured from real failures."""
    assert not miint._is_extension_lock_conflict(duckdb.IOException(message))


def test_each_wait_is_shortened_at_random(monkeypatch):
    """Jobs that met the lock together must not retry together, so each wait falls
    somewhere in the upper half of its delay rather than on it."""
    delays = (0.2,) * 8
    monkeypatch.setattr(miint, "MIINT_LOAD_LOCK_RETRY_DELAYS_S", delays)
    holder = _hold_lock(30)
    waits: list[float] = []
    try:
        # `time` is the shared module, so undo the patch before anything else sleeps
        # (waiting on the holder below does).
        with monkeypatch.context() as patch:
            patch.setattr(miint.time, "sleep", waits.append)
            with pytest.raises(duckdb.IOException, match="Could not set lock on file"):
                open_miint_conn()
    finally:
        holder.kill()
        holder.wait(timeout=10)
    assert len(waits) == len(delays)
    assert all(0.1 <= w <= 0.2 for w in waits)
    assert len(set(waits)) > 1

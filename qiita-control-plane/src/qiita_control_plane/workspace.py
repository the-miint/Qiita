"""The control plane's view of a ticket's workspace on the shared scratch filesystem.

The layout itself — `PATH_SCRATCH/ticket/<work_ticket_idx>/<step>/attempt-<n>/` and
the helpers that build it — is shared with the compute side and lives in
`qiita_common.workspace`; it is re-exported here so the control plane's callers
import one module. What only the control plane needs is defined below: the logs
directory that it reads and the files scratch reclaim leaves in it, and the payload
record that an `action:` entry keeps beside its attempts.
"""

import hashlib
from pathlib import Path

from qiita_common.actions import STEP_LOGS_SUBDIR, STEP_MANIFEST_FILENAME
from qiita_common.log_tail import read_text_tail
from qiita_common.workspace import (
    ATTEMPT_DIR_PREFIX,
    WORK_TICKET_SUBDIR,
    step_attempt_dir,
    step_output_dir,
    ticket_workspace,
)

__all__ = [
    "ATTEMPT_DIR_PREFIX",
    "STEP_LOG_TAIL_MAX_BYTES",
    "STEP_MANIFEST_FILENAME",
    "WORK_TICKET_SUBDIR",
    "action_payload_record",
    "compressed_step_log",
    "read_step_log_tail",
    "step_attempt_dir",
    "step_logs_dir",
    "step_log_tail",
    "step_output_dir",
    "ticket_workspace",
]

# The largest part of a step log's end, in bytes, that the step-logs route serves.
STEP_LOG_TAIL_MAX_BYTES = 256 * 1024
_COMPRESSED_STEP_LOG_SUFFIX = ".gz"
_STEP_LOG_TAIL_SUFFIX = ".tail"


def step_logs_dir(attempt_dir: Path) -> Path:
    """Where the attempt's stdout and stderr land."""
    return attempt_dir / STEP_LOGS_SUBDIR


def compressed_step_log(log: Path) -> Path:
    """Where scratch reclaim keeps the whole of `log`, gzipped."""
    return log.with_name(log.name + _COMPRESSED_STEP_LOG_SUFFIX)


def step_log_tail(log: Path) -> Path:
    """Where scratch reclaim keeps the end of `log` in plain text, beside its gzip."""
    return log.with_name(log.name + _STEP_LOG_TAIL_SUFFIX)


def read_step_log_tail(log: Path, *, max_lines: int) -> tuple[str, bool]:
    """`read_text_tail` of `log`, or, once scratch reclaim has removed `log`, of the
    tail it kept. `log` is checked after the read, so one removed mid-read falls
    through to its tail, which reclaim publishes before it removes the plain log. A log
    never written reads as empty, and so does its tail."""
    result = read_text_tail(log, max_lines=max_lines, max_bytes=STEP_LOG_TAIL_MAX_BYTES)
    if log.exists():
        return result
    return read_text_tail(
        step_log_tail(log), max_lines=max_lines, max_bytes=STEP_LOG_TAIL_MAX_BYTES
    )


def action_payload_record(attempt_dir: Path, key: str) -> Path:
    """Where an `action:` entry records the payload it sent for `key`, beside its
    attempt directories, so every attempt of the entry finds the same record.

    A redrive needs this record, as it needs the completed steps' outputs, so a
    ticket's workspace may be reclaimed only once no `/run` can redrive it
    again: completed, `no_data`, or superseded by a newer download. A ticket
    redriven without it resends what is left in staging, not what the first
    call sent."""
    digest = hashlib.sha256(key.encode()).hexdigest()
    return attempt_dir.parent / f"payload-{digest}.json"

"""Checks a native job runs on its inputs before any work.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

from pathlib import Path


def require_inputs(**paths: Path) -> None:
    """Raise FileNotFoundError naming the first input that does not exist."""
    for label, path in paths.items():
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")

"""Checks a native job runs on its inputs before any work.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel


def require_inputs(inputs: BaseModel) -> None:
    """Raise FileNotFoundError naming the first `Path` field of `inputs` that does
    not exist."""
    for label, value in inputs:
        if isinstance(value, Path) and not value.exists():
            raise FileNotFoundError(f"{label} not found: {value}")

"""Writing a file so that its path only ever holds a complete file.

A file is written to a `.partial` sibling and renamed into place (``os.replace``, one
step on one filesystem) once it is complete. A write cut short (a walltime kill, an
OOM kill, a lost node) leaves no truncated file at the path for a retry to take as
done or to refuse. The partial is removed when the write fails, and a retry removes a
partial that a killed run left.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

PARTIAL_SUFFIX = ".partial"


def partial_path(path: Path) -> Path:
    """The sibling `path` is written to before it is renamed into place."""
    return path.with_name(path.name + PARTIAL_SUFFIX)


@contextmanager
def published(*paths: Path) -> Iterator[tuple[Path, ...]]:
    """Yield the partial path (``partial_path``) for each of `paths`, to write; when the
    block ends without raising, rename each into place, in order. The partials are removed
    before the block and after it."""
    partials = tuple(partial_path(p) for p in paths)
    for partial in partials:
        partial.unlink(missing_ok=True)
    try:
        yield partials
        for partial, path in zip(partials, paths, strict=True):
            os.replace(partial, path)
    finally:
        for partial in partials:
            partial.unlink(missing_ok=True)

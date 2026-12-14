"""Writing a file so that its path only ever holds a complete file.

A file is written to a `.partial` sibling and renamed into place (``os.replace``, one
step on one filesystem) once it is complete. A write cut short (a walltime kill, an
OOM kill, a lost node) leaves no truncated file at the path for a retry to take as
done or to refuse. The partial is removed when the write fails, and a retry removes a
partial that a killed run left.

A path may also be a directory (a data set written as parts). A rename cannot replace
a directory, or a file with one, so an earlier copy is first moved aside to an `.old`
sibling and removed after: the path is missing only between two renames.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

PARTIAL_SUFFIX = ".partial"
OLD_SUFFIX = ".old"


def partial_path(path: Path) -> Path:
    """The sibling `path` is written to before it is renamed into place."""
    return path.with_name(path.name + PARTIAL_SUFFIX)


def _remove(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def _replace(partial: Path, path: Path) -> None:
    if not (partial.is_dir() or path.is_dir()):
        os.replace(partial, path)
        return
    old = path.with_name(path.name + OLD_SUFFIX)
    _remove(old)
    if path.exists():
        os.replace(path, old)
    os.replace(partial, path)
    _remove(old)


@contextmanager
def published(*paths: Path) -> Iterator[tuple[Path, ...]]:
    """Yield the partial path (``partial_path``) for each of `paths`, to write (a file,
    or a directory the block creates); when the block ends without raising, rename each
    into place, in order. The partials are removed before the block and after it."""
    partials = tuple(partial_path(p) for p in paths)
    for partial in partials:
        _remove(partial)
    try:
        yield partials
        for partial, path in zip(partials, paths, strict=True):
            _replace(partial, path)
    finally:
        for partial in partials:
            _remove(partial)

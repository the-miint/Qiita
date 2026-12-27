"""The walk that names references in a JSON body by name and version (`CLAUDE.md`,
"A reference is named by its name and version"), for every place that shows a body
to an ordinary user.

It is split so the caller resolves every reference once, in its own way:
`collect_reference_idxs` finds the ids a body carries, the caller turns each into a
handle (the CLI with one GET per id), and `substitute_reference_handles` writes the
handles in.
"""

from collections.abc import Mapping
from typing import Any

from qiita_common.models.reference import MISSING_REFERENCE_LABEL, ReferenceHandle

# What a reference_idx becomes: `{name, version}`, None when no reference holds the
# idx, or `LOOKUP_FAILED_LABEL` when the caller could not look it up.
ReferenceHandleValue = dict[str, str] | str | None

# What a caller writes for a reference whose name it could not look up. A failed
# lookup does not turn the answer that carried the idx into an error (a POST that
# answered it has already taken effect), and does not show the idx instead.
LOOKUP_FAILED_LABEL = "(could not look up the reference's name)"


def handle_label(handle: Any) -> str:
    """`name version` of a reference, for a message: `handle` is a mapping with
    `name` and `version` (a reference row, or a handle `substitute_reference_handles`
    wrote), None when no reference holds the idx, or `LOOKUP_FAILED_LABEL`."""
    if handle is None:
        return MISSING_REFERENCE_LABEL
    if isinstance(handle, str):
        return handle
    return ReferenceHandle(name=handle["name"], version=handle["version"]).label()


_IDX_SUFFIX = "_idx"
_REFERENCE_KEY = "reference"
_REFERENCE_IDX_KEY = "reference_idx"


def names_a_reference(key: str) -> bool:
    """Whether `key` is `reference` or ends in `_reference`."""
    return key == _REFERENCE_KEY or key.endswith(f"_{_REFERENCE_KEY}")


def _is_reference_idx(key: str, value: Any) -> bool:
    """Whether the pair is a `reference_idx` or `*_reference_idx` key holding an id
    or null."""
    return (
        key.endswith(_IDX_SUFFIX)
        and names_a_reference(key.removesuffix(_IDX_SUFFIX))
        and (value is None or isinstance(value, int))
    )


def _is_reference_row(body: dict) -> bool:
    """Whether `body` is a reference row: it names itself by `name` and `version`, so
    its own `reference_idx` needs no handle."""
    return "name" in body and "version" in body


def collect_reference_idxs(body: Any) -> set[int]:
    """Every id that `substitute_reference_handles` needs a handle for: the ids that
    `reference_idx` or `*_reference_idx` keys of `body` hold, at any depth, except a
    reference row's own `reference_idx`."""
    found: set[int] = set()
    if isinstance(body, list):
        for item in body:
            found |= collect_reference_idxs(item)
    elif isinstance(body, dict):
        is_reference_row = _is_reference_row(body)
        for key, value in body.items():
            if not _is_reference_idx(key, value):
                found |= collect_reference_idxs(value)
            elif value is not None and not (key == _REFERENCE_IDX_KEY and is_reference_row):
                found.add(value)
    return found


def substitute_reference_handles(body: Any, handles: Mapping[int, ReferenceHandleValue]) -> Any:
    """`body` with every `reference_idx` or `*_reference_idx` key replaced by the key
    without its `_idx`, holding `handles[idx]` (None for a null idx), at any depth.
    `handles` holds every id `collect_reference_idxs(body)` gives; a missing one is a
    KeyError.

    A reference row itself (one that already carries `name` and `version` beside
    its `reference_idx`) only loses the key."""
    if isinstance(body, list):
        return [substitute_reference_handles(item, handles) for item in body]
    if not isinstance(body, dict):
        return body
    is_reference_row = _is_reference_row(body)
    out: dict[str, Any] = {}
    for key, value in body.items():
        if not _is_reference_idx(key, value):
            out[key] = substitute_reference_handles(value, handles)
            continue
        if key == _REFERENCE_IDX_KEY and is_reference_row:
            continue
        out[key.removesuffix(_IDX_SUFFIX)] = None if value is None else handles[value]
    return out

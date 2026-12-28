"""How the user CLI names a reference: by its name and version (`CLAUDE.md`, "A
reference is named by its name and version"). The routes take a `reference_idx`, so
the CLI translates at its edges:

- In: a flag added with `add_reference_argument` takes `NAME VERSION`, and `main`
  calls `resolve_reference_args`, which looks the pair up through
  `GET /reference?name=&version=` and sets the matching `<dest>_idx` attribute the
  handler reads. `context_with_reference_idx` does the same for a `reference` or
  `*_reference` key holding `{name, version}` in an action context or scope target.
- Out: `public_body` rewrites every `reference_idx` or `*_reference_idx` key of a
  JSON body the CLI prints (an error body included) into the key without `_idx`,
  holding `{name, version}`.
"""

import argparse
import sys
from collections.abc import Callable
from typing import Any

import httpx
from qiita_common.api_paths import PATH_REFERENCE_BY_IDX, PATH_REFERENCE_PREFIX
from qiita_common.models.reference import MISSING_REFERENCE_LABEL, ReferenceHandle

from . import _common

# Every dest registered through `add_reference_argument`; `resolve_reference_args`
# fills `<dest>_idx` for each one the parsed namespace carries.
_REFERENCE_DESTS: dict[str, str] = {}

_IDX_SUFFIX = "_idx"
_REFERENCE_KEY = "reference"
_REFERENCE_IDX_KEY = "reference_idx"

# What `ReferenceHandles` gives for a reference whose name it could not look up. A
# failed lookup does not turn the answer that carried the idx into an error (a POST
# that answered it has already taken effect), and does not print the idx instead.
LOOKUP_FAILED_LABEL = "(could not look up the reference's name)"


def _names_a_reference(key: str) -> bool:
    """Whether `key` is `reference` or ends in `_reference`."""
    return key == _REFERENCE_KEY or key.endswith(f"_{_REFERENCE_KEY}")


def reference_label(handle: Any) -> str:
    """`name version` of a reference, for a message: `handle` is a mapping with
    `name` and `version` (a reference row, or a handle `public_body` wrote), None
    when no reference holds the idx, or `LOOKUP_FAILED_LABEL`."""
    if handle is None:
        return MISSING_REFERENCE_LABEL
    if isinstance(handle, str):
        return handle
    return ReferenceHandle(name=handle["name"], version=handle["version"]).label()


def argument_label(pair: list[str]) -> str:
    """`reference_label` of the `NAME VERSION` a reference flag was given."""
    name, version = pair
    return ReferenceHandle(name=name, version=version).label()


def add_reference_argument(
    parser: argparse.ArgumentParser | argparse._ArgumentGroup,
    flag: str,
    *,
    dest: str,
    required: bool = False,
    help: str,
) -> None:
    """Add `flag NAME VERSION` to `parser`, storing the pair at `dest`.

    `dest` is `reference` or ends in `_reference` (`host_rype_reference`); the handler reads the
    resolved id at `<dest>_idx`, which `resolve_reference_args` sets, and which is
    None when the flag was not given."""
    if not _names_a_reference(dest):
        raise ValueError(f"reference flag dest {dest!r} must be 'reference' or end in '_reference'")
    parser.add_argument(
        flag,
        nargs=2,
        metavar=("NAME", "VERSION"),
        dest=dest,
        required=required,
        help=help,
    )
    _REFERENCE_DESTS[dest] = flag


def lookup_reference_idx(base_url: str, token: str, name: str, version: str) -> int | None:
    """The reference_idx of the reference named (name, version), or None when no
    reference holds that pair. The pair is UNIQUE in `qiita.reference`."""
    rows = _common.call(
        "GET",
        base_url,
        token,
        PATH_REFERENCE_PREFIX,
        params={"name": name, "version": version},
    )
    if not rows:
        return None
    row = rows[0]
    # A control plane older than the name/version filters ignores them and answers
    # every reference: more than one row, or a single row naming another reference.
    if len(rows) > 1 or (row["name"], row["version"]) != (name, version):
        raise RuntimeError(
            f"GET /reference for {name!r} version {version!r} answered {len(rows)}"
            f" reference(s), the first named {row['name']!r} version {row['version']!r};"
            " (name, version) is unique, so the server ignored the filter"
        )
    return row[_REFERENCE_IDX_KEY]


def _token_or_exit() -> str:
    """`read_token_or_report`'s token; with no token found, exits 1 once
    `read_token_or_report` has printed the error line."""
    token = _common.read_token_or_report()
    if token is None:
        sys.exit(1)
    return token


def _lookup_or_exit(base_url: str, token: str, name: str, version: str) -> int | None:
    """`lookup_reference_idx`; a failed lookup prints its error and exits 1."""
    try:
        return lookup_reference_idx(base_url, token, name, version)
    except httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
    except httpx.RequestError as exc:
        _common.print_request_error(exc)
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
    sys.exit(1)


def resolve_reference_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    """For each reference flag the namespace carries, set `<dest>_idx` to the
    reference it names (None when the flag was not given). A pair that names no
    reference exits through `parser.error`; a failed lookup prints its error and
    exits 1. Reads the token only when a flag was given, through `_token_or_exit`,
    which exits 1 with no token found."""
    given = {
        dest: flag
        for dest, flag in _REFERENCE_DESTS.items()
        if getattr(args, dest, None) is not None
    }
    for dest in _REFERENCE_DESTS:
        if hasattr(args, dest):
            setattr(args, f"{dest}{_IDX_SUFFIX}", None)
    if not given:
        return
    token = _token_or_exit()
    for dest, flag in given.items():
        name, version = getattr(args, dest)
        idx = _lookup_or_exit(args.base_url, token, name, version)
        if idx is None:
            parser.error(f"{flag} {name} {version}: no reference has this name and version")
        setattr(args, f"{dest}{_IDX_SUFFIX}", idx)


_HANDLE_KEYS = frozenset(ReferenceHandle.model_fields)


class ContextReferenceError(Exception):
    """A `*reference` key of a submitted body that `context_with_reference_idx`
    cannot turn into a `*reference_idx`."""


def context_with_reference_idx(context: Any, lookup: Callable[[str, str], int | None]) -> Any:
    """`context` with every `*reference` key holding `{name, version}` replaced by a
    `*reference_idx` key holding that reference's id, at any depth: the inverse of
    `public_body`, so an action context or scope target `qiita ticket status`
    printed can be submitted again. `lookup(name, version)` is `lookup_reference_idx` with the
    connection bound. Raises ContextReferenceError for a `*reference` key that is not
    `{name, version}` with string values, is null (`public_body` writes null for a
    deleted reference), sits beside its own `*reference_idx` key, or names no
    reference."""
    if isinstance(context, list):
        return [context_with_reference_idx(item, lookup) for item in context]
    if not isinstance(context, dict):
        return context
    out: dict[str, Any] = {}
    for key, value in context.items():
        if not _names_a_reference(key):
            out[key] = context_with_reference_idx(value, lookup)
            continue
        idx_key = f"{key}{_IDX_SUFFIX}"
        if idx_key in context:
            raise ContextReferenceError(f"{key} and {idx_key} both name the reference; give one")
        if value is None:
            raise ContextReferenceError(f"{key} is null: the reference it named has been deleted")
        if (
            not isinstance(value, dict)
            or set(value) != _HANDLE_KEYS
            or not all(isinstance(value[k], str) for k in _HANDLE_KEYS)
        ):
            raise ContextReferenceError(
                f"{key} must be an object with exactly 'name' and 'version', both strings"
            )
        idx = lookup(value["name"], value["version"])
        if idx is None:
            raise ContextReferenceError(
                f"{key}: no reference is named {value['name']!r} version {value['version']!r}"
            )
        out[idx_key] = idx
    return out


def resolve_context_references(
    context: Any, args: argparse.Namespace, parser: argparse.ArgumentParser, *, flag: str
) -> Any:
    """`context` (parsed from `flag`) as `context_with_reference_idx` returns it, for
    a handler. Reads the token only when the context names a reference, through
    `_token_or_exit`, which exits 1 with no token found. A `*reference` key it
    refuses exits through `parser.error`; a failed lookup prints its error and
    exits 1."""
    token: str | None = None

    def lookup(name: str, version: str) -> int | None:
        nonlocal token
        if token is None:
            token = _token_or_exit()
        return _lookup_or_exit(args.base_url, token, name, version)

    try:
        return context_with_reference_idx(context, lookup)
    except ContextReferenceError as exc:
        parser.error(f"{flag}: {exc}")


class ReferenceHandles:
    """Turns reference_idx values into `{name, version}`, one GET per distinct idx."""

    def __init__(self, base_url: str, token: str) -> None:
        self._base_url = base_url
        self._token = token
        self._cache: dict[int, dict[str, str] | str | None] = {}

    def handle(self, reference_idx: int) -> dict[str, str] | str | None:
        """`{name, version}` of the reference, None when it no longer exists
        (deleting a reference deletes its row), or `LOOKUP_FAILED_LABEL` when the
        lookup failed or answered something other than a reference row."""
        if reference_idx not in self._cache:
            sub_path = PATH_REFERENCE_BY_IDX.format(reference_idx=reference_idx)
            path = f"{PATH_REFERENCE_PREFIX}{sub_path}"
            try:
                response = _common._request("GET", self._base_url, self._token, path)
            except httpx.HTTPStatusError as exc:
                not_found = exc.response.status_code == httpx.codes.NOT_FOUND
                self._cache[reference_idx] = None if not_found else LOOKUP_FAILED_LABEL
                return self._cache[reference_idx]
            except httpx.RequestError:
                self._cache[reference_idx] = LOOKUP_FAILED_LABEL
                return self._cache[reference_idx]
            try:
                row = response.json()
            except ValueError:  # not JSON, or not UTF-8 (UnicodeDecodeError)
                self._cache[reference_idx] = LOOKUP_FAILED_LABEL
            else:
                try:
                    handle = ReferenceHandle(name=row["name"], version=row["version"])
                except TypeError, KeyError, ValueError:  # not a reference row
                    self._cache[reference_idx] = LOOKUP_FAILED_LABEL
                else:
                    self._cache[reference_idx] = handle.model_dump()
        return self._cache[reference_idx]

    def label(self, reference_idx: int) -> str:
        """`reference_label` of the reference."""
        return reference_label(self.handle(reference_idx))


def public_body(body: Any, handles: ReferenceHandles) -> Any:
    """`body` with every `reference_idx` or `*_reference_idx` key replaced by the key
    without its `_idx`, holding `{name, version}` (None when no reference holds the
    idx, `LOOKUP_FAILED_LABEL` when its lookup failed), at any depth.

    A reference row itself (one that already carries `name` and `version` beside
    its `reference_idx`) only loses the key."""
    if isinstance(body, list):
        return [public_body(item, handles) for item in body]
    if not isinstance(body, dict):
        return body
    is_reference_row = "name" in body and "version" in body
    out: dict[str, Any] = {}
    for key, value in body.items():
        if not (
            key.endswith(_IDX_SUFFIX) and _names_a_reference(key.removesuffix(_IDX_SUFFIX))
        ) or (value is not None and not isinstance(value, int)):
            out[key] = public_body(value, handles)
            continue
        if key == _REFERENCE_IDX_KEY and is_reference_row:
            continue
        out[key.removesuffix(_IDX_SUFFIX)] = None if value is None else handles.handle(value)
    return out

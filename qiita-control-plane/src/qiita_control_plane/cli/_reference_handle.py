"""How the user CLI names a reference: by its name and version, never its reference_idx.

`reference_idx` is internal (CLAUDE.md, "Use of opaque identifiers outside of Qiita").
The routes and ticket contexts still take it, so the user CLI translates at its two
edges:

- In: a flag added with `add_reference_argument` takes `NAME VERSION`, and `main`
  calls `resolve_reference_args`, which looks the pair up through
  `GET /reference?name=&version=` and sets the matching `*_reference_idx` attribute
  the handler reads.
- Out: `public_body` rewrites every `*reference_idx` key of a JSON body the CLI
  prints into a `*reference` key holding `{name, version}`.

`qiita-admin` keeps `--reference-idx`: it is the operator's tool, and its commands
register their flags directly.
"""

import argparse
import sys
from typing import Any

import httpx
from qiita_common.api_paths import PATH_REFERENCE_BY_IDX, PATH_REFERENCE_PREFIX
from qiita_common.models.reference import MISSING_REFERENCE_LABEL, ReferenceHandle

from . import _common

# Every dest registered through `add_reference_argument`; `resolve_reference_args`
# fills `<dest>_idx` for each one the parsed namespace carries.
_REFERENCE_DESTS: dict[str, str] = {}

_IDX_SUFFIX = "_idx"
_REFERENCE_IDX_KEY = "reference_idx"


def reference_label(handle: Any) -> str:
    """`name version` of a reference, for a message: `handle` is a mapping with
    `name` and `version` (a reference row, or a handle `public_body` wrote), or None
    when no reference holds the idx."""
    if handle is None:
        return MISSING_REFERENCE_LABEL
    return ReferenceHandle(name=handle["name"], version=handle["version"]).label()


def add_reference_argument(
    parser: argparse.ArgumentParser | argparse._ArgumentGroup,
    flag: str,
    *,
    dest: str,
    required: bool = False,
    help: str,
) -> None:
    """Add `flag NAME VERSION` to `parser`, storing the pair at `dest`.

    `dest` ends in `reference` (`host_rype_reference`); the handler reads the
    resolved id at `<dest>_idx`, which `resolve_reference_args` sets, and which is
    None when the flag was not given."""
    if not dest.endswith("reference"):
        raise ValueError(f"reference flag dest {dest!r} must end in 'reference'")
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
    if len(rows) > 1:
        raise RuntimeError(
            f"GET /reference returned {len(rows)} references named {name!r} version"
            f" {version!r}; (name, version) is unique, so the server ignored the filter"
        )
    return rows[0][_REFERENCE_IDX_KEY]


def resolve_reference_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    """For each reference flag the namespace carries, set `<dest>_idx` to the
    reference it names (None when the flag was not given). A pair that names no
    reference exits through `parser.error`; a failed lookup prints its error and
    exits 1. Reads the token only when a flag was given."""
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
    try:
        token = _common.read_token()
    except RuntimeError as exc:
        parser.error(str(exc))
    for dest, flag in given.items():
        name, version = getattr(args, dest)
        try:
            idx = lookup_reference_idx(args.base_url, token, name, version)
        except httpx.HTTPStatusError as exc:
            _common.print_http_status_error(exc.response)
            sys.exit(1)
        except httpx.RequestError as exc:
            _common.print_request_error(exc)
            sys.exit(1)
        except RuntimeError as exc:
            print(f"error: {exc}", file=sys.stderr)
            sys.exit(1)
        if idx is None:
            parser.error(f"{flag} {name} {version}: no reference has this name and version")
        setattr(args, f"{dest}{_IDX_SUFFIX}", idx)


class ReferenceHandles:
    """Turns reference_idx values into `{name, version}`, one GET per distinct idx."""

    def __init__(self, base_url: str, token: str) -> None:
        self._base_url = base_url
        self._token = token
        self._cache: dict[int, dict[str, str] | None] = {}

    def handle(self, reference_idx: int) -> dict[str, str] | None:
        """`{name, version}` of the reference, or None when it no longer exists
        (deleting a reference deletes its row)."""
        if reference_idx not in self._cache:
            sub_path = PATH_REFERENCE_BY_IDX.format(reference_idx=reference_idx)
            path = f"{PATH_REFERENCE_PREFIX}{sub_path}"
            try:
                row = _common.call("GET", self._base_url, self._token, path)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != httpx.codes.NOT_FOUND:
                    raise
                self._cache[reference_idx] = None
            else:
                self._cache[reference_idx] = ReferenceHandle(
                    name=row["name"], version=row["version"]
                ).model_dump()
        return self._cache[reference_idx]

    def label(self, reference_idx: int) -> str:
        """`reference_label` of the reference."""
        return reference_label(self.handle(reference_idx))


def public_body(body: Any, handles: ReferenceHandles) -> Any:
    """`body` with every `*reference_idx` key replaced by a `*reference` key holding
    `{name, version}` (None when no reference holds the idx), at any depth.

    A reference row itself (one that already carries `name` and `version` beside
    its `reference_idx`) only loses the key."""
    if isinstance(body, list):
        return [public_body(item, handles) for item in body]
    if not isinstance(body, dict):
        return body
    is_reference_row = "name" in body and "version" in body
    out: dict[str, Any] = {}
    for key, value in body.items():
        if not key.endswith(_REFERENCE_IDX_KEY) or (
            value is not None and not isinstance(value, int)
        ):
            out[key] = public_body(value, handles)
            continue
        if key == _REFERENCE_IDX_KEY and is_reference_row:
            continue
        out[key.removesuffix(_IDX_SUFFIX)] = None if value is None else handles.handle(value)
    return out

"""qiita user CLI — shared body/arg helpers and generic read/patch handlers."""

import argparse
import base64
import math
import re
import sqlite3
import sys
from collections.abc import Callable, Iterable
from pathlib import Path

from pydantic import BaseModel, ValidationError
from qiita_common.api_paths import PATH_RUN_FOLDER_INSPECT, PATH_RUN_FOLDER_PREFIX
from qiita_common.auth_constants import SystemRole, role_at_least
from qiita_common.models import (
    GLOBAL_FIELD_INTERNAL_NAME_PATTERN,
    RUN_PREFLIGHT_MAX_BYTES,
    Platform,
    RunFolderInspectRequest,
    RunFolderInspectResponse,
    SequencedPoolCreateRequest,
    WorkTicketFollowOn,
)

from .. import _common, _reference_handle

_OUTPUT_FLAG = "--output"
# The namespace attribute that holds the internal_name given to create-field's
# global-field link flag.
GLOBAL_FIELD_INTERNAL_NAME_DEST = "global_field_internal_name"


def _require_new_output(
    output: Path, parser: argparse.ArgumentParser, *, input_path: Path | None = None
) -> None:
    """Exit through `parser.error` unless a new file can be written at `output`.
    When `input_path` is given and `output` names the same file, the message says
    so, rather than advising that the file be removed."""
    if input_path is not None and output.resolve() == input_path.resolve():
        parser.error(f"{_OUTPUT_FLAG} {output} is the input file; choose a new path")
    try:
        _common.require_new_output_file(output, flag=_OUTPUT_FLAG)
    except (FileNotFoundError, PermissionError, FileExistsError) as exc:
        parser.error(str(exc))


def _require_local_file(path: Path, parser: argparse.ArgumentParser, *, flag: str) -> None:
    """Exit through `parser.error`, naming `flag`, unless `path` is a regular
    file on this machine that is not empty."""
    try:
        _common.require_local_file(path, flag=flag)
    except ValueError as exc:
        parser.error(str(exc))


def _inspect_run_folder(
    base_url: str, token: str, run_folder: Path, platform: Platform
) -> RunFolderInspectResponse:
    """Read a sequencing run folder on the control plane.

    Doing the read server-side is what frees a submit gesture from a machine
    that mounts the cluster. The route applies the same PATH_INGEST_ROOTS gate
    the work-ticket submit does, so a path that submit would reject fails here,
    before any row is minted. Caller asserts the platform arm it asked for.
    """
    return RunFolderInspectResponse.model_validate(
        _common.call(
            "POST",
            base_url,
            token,
            f"{PATH_RUN_FOLDER_PREFIX}{PATH_RUN_FOLDER_INSPECT}",
            json=RunFolderInspectRequest(path=str(run_folder), platform=platform).model_dump(
                mode="json", exclude_none=True
            ),
        )
    )


def _resolve_run_folder(
    base_url: str, token: str, run_id: str, platform: Platform
) -> RunFolderInspectResponse:
    """Resolve a run folder from its run id on the control plane.

    Like `_inspect_run_folder`, but the submitter names a run id rather than a
    host path; the CP scans its configured roots for the matching folder and
    returns the resolved path plus the same instrument facts. The submitter never
    handles a filesystem path.
    """
    return RunFolderInspectResponse.model_validate(
        _common.call(
            "POST",
            base_url,
            token,
            f"{PATH_RUN_FOLDER_PREFIX}{PATH_RUN_FOLDER_INSPECT}",
            json=RunFolderInspectRequest(run_id=run_id, platform=platform).model_dump(
                mode="json", exclude_none=True
            ),
        )
    )


def _read_preflight_blob(path: Path, parser: argparse.ArgumentParser, *, flag: str) -> bytes:
    """Read a pre-flight file once; the bytes returned are the ones to validate and
    to upload, so what is validated is what is uploaded. `flag` names the option in
    messages.

    A missing path, a path that cannot be looked at or read (the OS error is
    quoted, so a permission problem says so), a path that is not a regular file,
    an empty file, and a file over the server's preflight size limit each exit 2
    via `parser.error` before any network call."""
    _require_local_file(path, parser, flag=flag)

    # The file can pass the checks and still refuse to be read
    try:
        blob = path.read_bytes()
    except OSError as exc:
        parser.error(f"{flag} {path}: cannot read: {exc.strerror}")
    _require_preflight_within_limit(blob, path, parser, flag=flag)
    return blob


def _pool_create_body(
    blob: bytes, path: Path, sequenced_pool_idx: int | None, parser: argparse.ArgumentParser
) -> dict:
    """The sequenced-pool create body for a submit gesture: the pre-flight bytes, the
    file's basename, and the explicit pool idx when `--sequenced-pool-idx` gave one.
    An idx the model refuses exits 2 via `parser.error`, before any network call."""
    fields: dict = {}
    if sequenced_pool_idx is not None:
        fields["sequenced_pool_idx"] = sequenced_pool_idx
    try:
        return SequencedPoolCreateRequest(
            run_preflight_blob=base64.b64encode(blob).decode("ascii"),
            run_preflight_filename=path.name,
            **fields,
        ).model_dump(exclude_unset=True, mode="json")
    except ValidationError as exc:
        parser.error(f"invalid --sequenced-pool-idx: {_common.validation_messages(exc)}")


def _refuse_explicit_pool_idx_below_system_admin(base_url: str, token: str) -> None:
    """Exit 1 unless the caller is a system_admin.

    The pool route answers an explicit idx from anyone else with a 403, by the same
    role_at_least. A submit gesture calls this before its first write, so a refused
    submission leaves no run row behind."""
    role = _common.whoami(base_url, token).get("system_role")
    if role not in SystemRole or not role_at_least(role, SystemRole.SYSTEM_ADMIN):
        yours = f"your role: {role}" if role is not None else "you have no system role"
        print(
            f"--sequenced-pool-idx requires system_admin ({yours}); nothing was created",
            file=sys.stderr,
        )
        sys.exit(1)


def _require_preflight_within_limit(
    blob: bytes, path: Path, parser: argparse.ArgumentParser, *, flag: str
) -> None:
    """Exit 2 via `parser.error` when `blob` is larger than the server accepts
    for a preflight, naming its size and the limit."""
    if len(blob) > RUN_PREFLIGHT_MAX_BYTES:
        parser.error(
            f"{flag} {path}: {len(blob):,} bytes, over the server's limit of"
            f" {RUN_PREFLIGHT_MAX_BYTES:,} bytes for a preflight"
        )


def _load_preflight_conn(
    blob: bytes, preflight_blob: Path, parser: argparse.ArgumentParser, *, flag: str
) -> sqlite3.Connection:
    """Load an operator-supplied preflight SQLite, already read into `blob`, into a
    detached connection.

    `load_db_bytes` works on an in-memory copy, so schema patches land in memory and
    are discarded. Caller owns the returned connection and must close it.

    Bytes that carry no SQLite header, are truncated, or were written against a newer
    preflight schema than this client ships raise via `parser.error`, so the CLI
    surfaces one stderr line and exits 2 before any network call. `flag` and
    `preflight_blob` name the option and the path the bytes came from, so the message
    points at what the operator typed.
    """
    from run_preflight import load_db_bytes  # noqa: PLC0415

    try:
        conn = load_db_bytes(blob)
    except (sqlite3.DatabaseError, ValueError) as exc:
        parser.error(f"{flag} {preflight_blob}: cannot load preflight SQLite: {exc}")
    return conn


def _build_body(
    model_cls: type[BaseModel],
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
) -> dict:
    """Construct `model_cls` from the parsed-args fields that match its
    model_fields, then return the exclude_unset JSON dump.

    Filters None out of the namespace before construction so the only
    fields Pydantic treats as "set" are the ones the caller actually
    passed (matches the server's exclude_unset semantics on the PATCH
    side; honest with the schema on the POST side). Argparse's dest
    names line up with the on-the-wire key (snake_case from hyphenated
    flags) — a field's alias where it has one, else its field name — so
    the filter is a single comprehension, and the dump emits the same
    keys the server validates.

    On ValidationError (e.g. a too-long --title, malformed --orcid),
    flattens the errors into a single stderr line and exits 2 via
    parser.error — same code path as argparse's own validation
    failures, so callers don't see a Python traceback for invalid
    input.
    """
    wire_keys = [field.alias or name for name, field in model_cls.model_fields.items()]
    fields = {key: getattr(args, key) for key in wire_keys if getattr(args, key, None) is not None}
    try:
        return model_cls(**fields).model_dump(exclude_unset=True, mode="json", by_alias=True)
    except ValidationError as exc:
        parser.error(f"invalid {model_cls.__name__}: {_common.validation_messages(exc)}")


def _follow_on_from_args(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> WorkTicketFollowOn | None:
    """The follow-on the `--then-*` flags name, or None when none was given.

    Any `--then-*` flag needs both the action id and version; the context is
    optional. The server checks the follow-on against its action when the
    parent ticket is submitted."""
    action_id, action_version = args.then_action_id, args.then_action_version
    context = _common.parse_json_arg(args.then_context_json, parser, flag="--then-context-json")
    if action_id is None and action_version is None and context is None:
        return None
    if action_id is None or action_version is None:
        parser.error("a follow-on needs both --then-action-id and --then-action-version")
    context = _reference_handle.resolve_context_references(
        context, args, parser, flag="--then-context-json"
    )
    try:
        return WorkTicketFollowOn(
            action_id=action_id, action_version=action_version, action_context=context or {}
        )
    except ValidationError as exc:
        parser.error(f"invalid follow-on: {_common.validation_messages(exc)}")


def _fold_flag_values(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    flag_names: Iterable[str],
    parse_fn: Callable[..., dict | None],
) -> None:
    """Re-parse each named repeatable flag on `args`, in place.

    `parse_fn` takes the raw value, the parser, and the originating flag
    spelling, and errors out (exit 2) rather than returning on bad input.
    Callers run this before body construction so validation sees a dict.
    """
    for name in flag_names:
        raw = getattr(args, name)
        setattr(args, name, parse_fn(raw, parser, flag=f"--{name.replace('_', '-')}"))


# ---------------------------------------------------------------------------
# argparse entry point
# ---------------------------------------------------------------------------


def _lane_arg(raw: str) -> int | None:
    """argparse `type` for a lane value: a positive integer, or one of
    'none'/'null'/'' for a NULL lane (a real, distinct value to update_lane).

    Returning None lets the caller pass an explicit NULL lane on the command
    line; the flag is still `required` so 'omitted' and 'NULL' never collide."""
    if raw.strip().lower() in ("none", "null", ""):
        return None
    try:
        value = int(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(f"lane must be a positive integer or 'none', got {raw!r}")
    if value < 1:
        raise argparse.ArgumentTypeError(
            f"lane must be >= 1 (or 'none' for a NULL lane), got {value}"
        )
    return value


def _proportion_arg(raw: str) -> float:
    """argparse `type` for a proportion in [0, 1] — a coverage breadth, a sequence
    identity, a query coverage.

    Rejected at parse time (exit 2) rather than after the run has streamed a cohort's
    worth of alignment data, which is what a downstream check would cost.
    """
    try:
        value = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be a proportion in [0, 1], got {raw!r}") from None
    if not 0.0 <= value <= 1.0:
        raise argparse.ArgumentTypeError(f"must be a proportion in [0, 1], got {value}")
    return value


def _global_field_name_arg(raw: str) -> str:
    """argparse `type` for a global field's internal name; it fills a URL path."""
    if re.fullmatch(GLOBAL_FIELD_INTERNAL_NAME_PATTERN, raw) is None:
        raise argparse.ArgumentTypeError(
            f"must match {GLOBAL_FIELD_INTERNAL_NAME_PATTERN}, got {raw!r}"
        )
    return raw


def _cap_fraction_arg(raw: str) -> float:
    """argparse `type` for a placement cap fraction, in (0, 1]
    (`qiita_common.placement_constants.require_cap_fraction`)."""
    from qiita_common.placement_constants import require_cap_fraction  # noqa: PLC0415

    try:
        return require_cap_fraction(float(raw))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def _positive_seconds_arg(raw: str) -> float:
    """argparse `type` for a poll interval: finite and > 0, so a zero or
    negative value can't spin the watch loop in a tight, deadline-blind loop.
    """
    try:
        value = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"must be a positive number of seconds, got {raw!r}"
        ) from None
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive number of seconds, got {value}")
    return value


def _non_negative_seconds_arg(raw: str) -> float:
    """argparse `type` for a timeout: finite and >= 0. Non-finite would let
    `time.monotonic() >= deadline` never fire and the watch never time out.
    """
    try:
        value = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"must be a non-negative number of seconds, got {raw!r}"
        ) from None
    if not math.isfinite(value) or value < 0:
        raise argparse.ArgumentTypeError(f"must be a non-negative number of seconds, got {value}")
    return value


# The default for a flag whose value set already includes None, so "omitted" and
# "explicitly none" stay distinguishable — the collision `_lane_arg` avoids by being
# `required`, which an optional threshold cannot be.
_UNSET = object()


def _proportion_or_none_arg(raw: str) -> float | None:
    """argparse `type` for a proportion in [0, 1], or 'none' for no threshold at all.

    Same 'none' spelling `_lane_arg` uses. A threshold of 0 is not the same answer:
    a NULL score fails `>= 0` as surely as it fails `>= 0.95`, so dropping the term is
    the only way to admit rows that cannot be scored.
    """
    if raw.strip().lower() in ("none", "null", ""):
        return None
    return _proportion_arg(raw)


def _resolve_global_field_internal_name(
    args: argparse.Namespace, parser: argparse.ArgumentParser, base_url: str, token: str
) -> None:
    """If a global field is named by internal_name, fill the namespace's idx link
    with that field's idx, read from the entity's global-field list. The name is
    matched stripped; a blank name, or one that no global field has, exits
    through `parser.error`."""
    raw_internal_name = getattr(args, GLOBAL_FIELD_INTERNAL_NAME_DEST, None)
    if raw_internal_name is None:
        return
    flag = args.global_field_internal_name_flag
    internal_name = raw_internal_name.strip()
    if not internal_name:
        parser.error(f"{flag}: must not be blank")
    rows = _common.call("GET", base_url, token, args.global_field_list_path)
    idx_key = args.global_field_idx_key

    # Exactly one global field can carry the name: internal_name is unique.
    matched_idxs = [row[idx_key] for row in rows if row["internal_name"] == internal_name]
    if not matched_idxs:
        parser.error(f"{flag} {internal_name}: no global field has this internal_name")
    setattr(args, idx_key, matched_idxs[0])


def _handle_read(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Fetch a resource (GET) and print its JSON body.

    The per-command `set_defaults` supplies `read_path` (a subpath template)
    and `read_idx_arg` (the namespace attr whose value fills the template), so
    the path formats from exactly one identifier. A read whose path carries no
    placeholder declares `read_idx_arg=None`; a template still carrying one
    then fails loudly rather than dialing a literal `{...}` segment.
    """
    idx_arg = args.read_idx_arg

    def _run(token: str) -> dict | list:
        _common.resolve_study_idx(args, parser, args.base_url, token)
        fill = {} if idx_arg is None else {idx_arg: getattr(args, idx_arg)}
        path = args.read_path.format(**fill)
        return _common.call("GET", args.base_url, token, path)

    return _common.run_http_subcommand(_run)


def _handle_study_scoped_call(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Call a study-scoped route.

    The per-command `set_defaults` supplies the verb, the subpath template
    (its placeholders filled from the parsed args of the same names), the
    request model the flags map to or None for a route that takes no body,
    and the names of any repeatable KEY=VALUE flags. Both the fold and the
    body construction precede the token read, so invalid flags exit 2
    without a request going out; the one exception is a global field named by
    internal_name, which must be resolved to its idx before the body can be
    validated. A study named by its export id is resolved to its idx before the
    path is filled. A command may also supply `study_call_reuse_note`, a
    template filled like the path, which is printed to stderr when the route
    answers 200.
    """
    _fold_flag_values(args, parser, args.study_call_kv_flags, _common.parse_kv_pairs)
    model = args.study_call_model
    awaits_global_field = getattr(args, GLOBAL_FIELD_INTERNAL_NAME_DEST, None) is not None
    body = None if model is None or awaits_global_field else _build_body(model, args, parser)
    method = args.study_call_method
    reuse_note = getattr(args, "study_call_reuse_note", None)

    def _run(token: str) -> dict | list:
        _common.resolve_study_idx(args, parser, args.base_url, token)
        request_body = body
        if awaits_global_field:
            _resolve_global_field_internal_name(args, parser, args.base_url, token)
            request_body = _build_body(model, args, parser)
        path = args.study_call_path.format(**vars(args))
        response, status_code = _common.call_with_status(
            method, args.base_url, token, path, json=request_body
        )
        if reuse_note is not None and status_code == 200:
            print(reuse_note.format(**vars(args)), file=sys.stderr)
        return response

    return _common.run_http_subcommand(_run)


def _handle_patch(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Apply a partial update to a resource under optimistic concurrency.

    The per-command `set_defaults` supplies `patch_model` (the
    PatchRequestModel subclass the flags map to), `patch_path` (a subpath
    template), `patch_idx_arg` (the namespace attr that fills it), and
    `patch_json_fields` (flags parsed from JSON before validation). An
    empty update (no field flags) fails the model's at-least-one-field
    rule and exits 2. A study named by its export id is resolved to its idx
    before the path is filled; an id that names no study exits 2 there.
    """
    _fold_flag_values(args, parser, args.patch_json_fields, _common.parse_json_arg)
    body = _build_body(args.patch_model, args, parser)
    idx_arg = args.patch_idx_arg

    def _run(token: str) -> dict:
        _common.resolve_study_idx(args, parser, args.base_url, token)
        path = args.patch_path.format(**{idx_arg: getattr(args, idx_arg)})
        return _common.patch_with_if_match(args.base_url, token, path, body)

    return _common.run_http_subcommand(_run)

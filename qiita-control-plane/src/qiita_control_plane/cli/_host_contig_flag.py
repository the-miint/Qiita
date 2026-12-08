"""Host-contig-flag CLI, shared between `qiita-admin` and `qiita`.

`add` / `remove` drive the system_admin POST `/reference/{idx}/host-contig-flag`
and `.../host-contig-flag/unflag` routes and live under
`qiita-admin reference host-contig-flag`; `list` reads the GET (`reference:read`)
and lives under `qiita reference host-contig-flag`, by the placement rule in
`cli/admin/__init__.py`. Everything goes through the routes, so the scope gate and
the all-or-nothing resolution apply exactly as for any API caller.
"""

import argparse
import json
import sys
from pathlib import Path

from qiita_common.api_paths import (
    PATH_REFERENCE_HOST_CONTIG_FLAG,
    PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
    PATH_REFERENCE_PREFIX,
)

from . import _common


def _path(reference_idx: int, sub_path: str = PATH_REFERENCE_HOST_CONTIG_FLAG) -> str:
    """The post-API_PREFIX path (`_common.call` prepends API_PREFIX)."""
    return f"{PATH_REFERENCE_PREFIX}{sub_path.format(reference_idx=reference_idx)}"


def _targets(accessions: list[str] | None, feature_idxs: list[int] | None) -> dict:
    """The request body's target half. Exactly one is set (the parser's required
    mutually-exclusive group guarantees it)."""
    if accessions is not None:
        return {"accessions": accessions}
    return {"feature_idxs": feature_idxs}


def _flag_via_route(
    base_url: str,
    token: str,
    *,
    reference_idx: int,
    accessions: list[str] | None,
    feature_idxs: list[int] | None,
    reason: str,
) -> dict:
    body = {**_targets(accessions, feature_idxs), "reason": reason}
    return _common.call("POST", base_url, token, _path(reference_idx), json=body)


def _unflag_via_route(
    base_url: str,
    token: str,
    *,
    reference_idx: int,
    accessions: list[str] | None,
    feature_idxs: list[int] | None,
) -> dict:
    path = _path(reference_idx, PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG)
    return _common.call("POST", base_url, token, path, json=_targets(accessions, feature_idxs))


def _list_via_route(
    base_url: str, token: str, reference_idx: int, *, include_unflagged: bool
) -> list:
    params = {"include_unflagged": "true"} if include_unflagged else None
    return _common.call("GET", base_url, token, _path(reference_idx), params=params)


def _read_accession_file(path: Path) -> list[str]:
    """One accession per line; blank lines and `#`-prefixed comments are skipped.
    A pangenome accession contains `#` but never starts with one."""
    lines = (line.strip() for line in path.read_text().splitlines())
    return [line for line in lines if line and not line.startswith("#")]


def _accessions(args: argparse.Namespace, parser: argparse.ArgumentParser) -> list[str] | None:
    """The accessions named on the command line or in `--accession-file`, read
    before any HTTP call so an unreadable or empty file is a usage error, not a
    traceback or a misleading 422."""
    path = args.accession_file
    if path is None:
        return args.accessions
    try:
        accessions = _read_accession_file(path)
    except (OSError, UnicodeDecodeError) as exc:
        parser.error(f"--accession-file {path}: {exc}")
    if not accessions:
        parser.error(f"--accession-file {path} names no accession")
    return accessions


def _render_mutation(changed_verb: str, unchanged_verb: str):
    def _render(body: dict | list) -> None:
        print(json.dumps(body, indent=2))
        if isinstance(body, dict):
            print(
                f"{changed_verb}: {len(body.get('changed', []))};"
                f" {unchanged_verb}: {len(body.get('unchanged_feature_idxs', []))}"
                f" (reference {body.get('reference_idx')}).",
                file=sys.stderr,
            )

    return _render


def _handle_add(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    accessions = _accessions(args, parser)
    return _common.run_http_subcommand(
        lambda t: _flag_via_route(
            args.base_url,
            t,
            reference_idx=args.reference_idx,
            accessions=accessions,
            feature_idxs=args.feature_idxs,
            reason=args.reason,
        ),
        render=_render_mutation("flagged", "already flagged"),
    )


def _handle_remove(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    accessions = _accessions(args, parser)
    return _common.run_http_subcommand(
        lambda t: _unflag_via_route(
            args.base_url,
            t,
            reference_idx=args.reference_idx,
            accessions=accessions,
            feature_idxs=args.feature_idxs,
        ),
        render=_render_mutation("unflagged", "not flagged"),
    )


def _handle_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    def _render(body: dict | list) -> None:
        print(json.dumps(body, indent=2))
        if isinstance(body, list):
            print(f"{len(body)} flag(s) on reference {args.reference_idx}.", file=sys.stderr)

    return _common.run_http_subcommand(
        lambda t: _list_via_route(
            args.base_url, t, args.reference_idx, include_unflagged=args.include_unflagged
        ),
        render=_render,
    )


def _add_target_arguments(sub_parser: argparse.ArgumentParser) -> None:
    """The reference plus the required, mutually-exclusive target group shared by
    `add` and `remove`."""
    sub_parser.add_argument("--reference-idx", type=int, dest="reference_idx", required=True)
    target = sub_parser.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "--accession",
        action="append",
        dest="accessions",
        default=None,
        help="A contig's FASTA-header accession in the reference (repeatable).",
    )
    target.add_argument(
        "--accession-file",
        type=Path,
        dest="accession_file",
        default=None,
        help="A file of accessions, one per line ('#' comments allowed).",
    )
    target.add_argument(
        "--feature-idx",
        type=int,
        action="append",
        dest="feature_idxs",
        default=None,
        help="A member's feature_idx (repeatable).",
    )


def add_admin_host_contig_flag_subparsers(reference_sub) -> None:
    """Register `host-contig-flag add / remove` under `qiita-admin reference`."""
    p_flag = reference_sub.add_parser(
        "host-contig-flag", help="Curate contigs of a host reference as not-host"
    )
    p_flag_sub = p_flag.add_subparsers(dest="host_contig_flag_cmd", required=True)

    p_add = p_flag_sub.add_parser(
        "add",
        help=(
            "Flag contigs of an active host reference via POST"
            " /reference/{idx}/host-contig-flag (system_admin,"
            " reference:exclusion:write). All-or-nothing. Changes no built index;"
            " `qiita reference derive-host` builds a reference without them."
        ),
    )
    _add_target_arguments(p_add)
    p_add.add_argument("--reason", required=True, help="Why the contigs are not host.")
    p_add.set_defaults(handler=_handle_add)

    p_remove = p_flag_sub.add_parser(
        "remove",
        help=(
            "Soft-unflag contigs via POST /reference/{idx}/host-contig-flag/unflag"
            " (system_admin, reference:exclusion:write). The flag stays as a record."
        ),
    )
    _add_target_arguments(p_remove)
    p_remove.set_defaults(handler=_handle_remove)


def add_user_host_contig_flag_subparsers(reference_sub) -> None:
    """Register `host-contig-flag list` under `qiita reference`."""
    p_flag = reference_sub.add_parser(
        "host-contig-flag", help="Inspect contigs of a host reference flagged as not-host"
    )
    p_flag_sub = p_flag.add_subparsers(dest="host_contig_flag_cmd", required=True)
    p_list = p_flag_sub.add_parser(
        "list",
        help="List a reference's host contig flags via GET /reference/{idx}/host-contig-flag.",
    )
    p_list.add_argument("--reference-idx", type=int, dest="reference_idx", required=True)
    p_list.add_argument(
        "--include-unflagged",
        action="store_true",
        dest="include_unflagged",
        help="Also list unflagged (soft-deleted) flags.",
    )
    p_list.set_defaults(handler=_handle_list)

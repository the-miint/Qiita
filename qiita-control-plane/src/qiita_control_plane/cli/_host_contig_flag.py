"""Host-contig-flag CLI, shared between `qiita-admin` and `qiita`.

`add` / `remove` drive the system_admin POST `/reference/{idx}/host-contig-flag`
and `.../host-contig-flag/unflag` routes and live under
`qiita-admin reference host-contig-flag`; `list` reads the GET (`reference:read`)
and lives under `qiita reference host-contig-flag`, by the placement rule in
`cli/admin/__init__.py`. Everything goes through the routes, so the scope gate and
the all-or-nothing resolution apply exactly as for any API caller.

`add --sequence-file` names contigs by their sequence: the client reads the FASTA
and sends each record's hashes and length, never its bytes, and `--mask-bed` masks
regions of them (`qiita_common.models.HostContigSequence` says what each field is
for).
"""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

import duckdb
from qiita_common.api_paths import (
    PATH_REFERENCE_HOST_CONTIG_FLAG,
    PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
    PATH_REFERENCE_PREFIX,
)
from qiita_common.chunking import canonical_sequence_hash_expr, oriented_sequence_hash_expr

from . import _common
from ._reference_handle import add_reference_argument, argument_label


def _path(reference_idx: int, sub_path: str = PATH_REFERENCE_HOST_CONTIG_FLAG) -> str:
    """The post-API_PREFIX path (`_common.call` prepends API_PREFIX)."""
    return f"{PATH_REFERENCE_PREFIX}{sub_path.format(reference_idx=reference_idx)}"


def _targets(
    accessions: list[str] | None,
    feature_idxs: list[int] | None,
    sequences: list[dict] | None = None,
) -> dict:
    """The request body's target half. Exactly one is set (the parser's required
    mutually-exclusive group guarantees it)."""
    if accessions is not None:
        return {"accessions": accessions}
    if sequences is not None:
        return {"sequences": sequences}
    return {"feature_idxs": feature_idxs}


def _flag_via_route(
    base_url: str,
    token: str,
    *,
    reference_idx: int,
    accessions: list[str] | None,
    feature_idxs: list[int] | None,
    reason: str,
    sequences: list[dict] | None = None,
) -> dict:
    body = {**_targets(accessions, feature_idxs, sequences), "reason": reason}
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


def _read_mask_bed(path: Path) -> dict[str, list[dict]]:
    """`{contig_name: [interval, ...]}` from a BED file's first three columns: name,
    0-based start, end (exclusive). Blank lines, `#` comments and `track` / `browser`
    header lines are skipped. Raises ValueError naming the line it cannot read."""
    intervals: dict[str, list[dict]] = {}
    for number, line in enumerate(path.read_text().splitlines(), start=1):
        fields = line.split()
        if not fields or fields[0].startswith("#") or fields[0] in ("track", "browser"):
            continue
        try:
            name, start, stop = fields[0], int(fields[1]), int(fields[2])
        except (IndexError, ValueError) as exc:
            raise ValueError(f"line {number} is not 'name start end': {line!r}") from exc
        intervals.setdefault(name, []).append({"start_bp": start, "stop_bp": stop})
    if not intervals:
        raise ValueError("names no interval")
    return intervals


def _hash_fasta_records(path: Path, contigs: list[str] | None) -> list[dict]:
    """Each record of the FASTA (only those named in `contigs`, when given) as
    `{contig_name, sequence_hash, oriented_sequence_hash, sequence_length_bp}`, read
    and hashed the way a load reads and hashes it (`READ_FASTX_MAX_BATCH_BYTES`,
    `qiita_common.chunking`). Raises ValueError for a file with no record, a repeated
    header, or a named contig it does not hold; duckdb.Error for one miint cannot
    parse."""
    from qiita_common.duckdb_miint import is_empty_sequence_file

    from qiita_control_plane.miint import READ_FASTX_MAX_BATCH_BYTES, connect_with_miint

    if is_empty_sequence_file(path):
        raise ValueError("holds no record")
    selected = (
        ""
        if contigs is None
        else " SEMI JOIN (SELECT unnest(?::VARCHAR[]) AS read_id) USING (read_id)"
    )
    with connect_with_miint() as conn:
        rows = conn.execute(
            f"SELECT read_id, {canonical_sequence_hash_expr('sequence1')}::VARCHAR,"
            f" {oriented_sequence_hash_expr('sequence1')}::VARCHAR, length(sequence1)"
            f" FROM read_fastx(?, max_batch_bytes:='{READ_FASTX_MAX_BATCH_BYTES}'){selected}",
            [str(path)] if contigs is None else [str(path), contigs],
        ).fetchall()
    repeated = sorted(name for name, n in Counter(r[0] for r in rows).items() if n > 1)
    if repeated:
        raise ValueError(f"repeats the header(s) {repeated}")
    absent = sorted(set(contigs or ()) - {r[0] for r in rows})
    if absent:
        raise ValueError(f"holds no record named {absent}")
    return [
        {
            "contig_name": name,
            "sequence_hash": sequence_hash,
            "oriented_sequence_hash": oriented,
            "sequence_length_bp": length,
        }
        for name, sequence_hash, oriented, length in rows
    ]


def _sequences(args: argparse.Namespace, parser: argparse.ArgumentParser) -> list[dict] | None:
    """The `--sequence-file` records, with their `--mask-bed` intervals, read and
    hashed before any HTTP call so a bad file is a usage error, not a traceback. The
    BED is read first: it is small, and the FASTA may be a whole genome."""
    if args.sequence_file is None:
        if args.contigs is not None or args.mask_bed is not None or args.all_records:
            parser.error("--contig, --all-records and --mask-bed name records of --sequence-file")
        return None
    # Flagging every record of a FASTA by mistake would leave a whole assembly out of
    # the next derive, so that has to be asked for by name.
    if (args.contigs is None) == (not args.all_records):
        parser.error(
            "--sequence-file needs --contig naming each record to flag, or --all-records"
            " to flag every record of the file (not both)"
        )
    masks = {}
    if args.mask_bed is not None:
        try:
            masks = _read_mask_bed(args.mask_bed)
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            parser.error(f"--mask-bed {args.mask_bed}: {exc}")
    try:
        sequences = _hash_fasta_records(args.sequence_file, args.contigs)
    except (OSError, ValueError, duckdb.Error) as exc:
        parser.error(f"--sequence-file {args.sequence_file}: {exc}")
    unknown = sorted(set(masks) - {s["contig_name"] for s in sequences})
    if unknown:
        parser.error(f"--mask-bed {args.mask_bed} names contigs not flagged: {unknown}")
    return [
        {**s, "mask_intervals": masks[s["contig_name"]]} if s["contig_name"] in masks else s
        for s in sequences
    ]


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
    sequences = _sequences(args, parser)
    return _common.run_http_subcommand(
        lambda t: _flag_via_route(
            args.base_url,
            t,
            reference_idx=args.reference_idx,
            accessions=accessions,
            feature_idxs=args.feature_idxs,
            reason=args.reason,
            sequences=sequences,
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
            print(
                f"{len(body)} flag(s) on reference {argument_label(args.reference)}.",
                file=sys.stderr,
            )

    return _common.run_http_subcommand(
        lambda t: _list_via_route(
            args.base_url, t, args.reference_idx, include_unflagged=args.include_unflagged
        ),
        render=_render,
    )


def _add_target_arguments(sub_parser: argparse.ArgumentParser) -> argparse._MutuallyExclusiveGroup:
    """The reference plus the required, mutually-exclusive target group shared by
    `add` and `remove`; returns the group, for `add` to extend."""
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
    return target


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
    target = _add_target_arguments(p_add)
    target.add_argument(
        "--sequence-file",
        type=Path,
        dest="sequence_file",
        default=None,
        help=(
            "A FASTA (gzip allowed) holding the contigs as the reference was loaded from:"
            " each record is found in the reference by its sequence, which works when its"
            " members carry no accession. Name the records to flag with --contig, or"
            " pass --all-records."
        ),
    )
    p_add.add_argument(
        "--contig",
        action="append",
        dest="contigs",
        default=None,
        help="With --sequence-file: flag the record with this header (repeatable).",
    )
    p_add.add_argument(
        "--all-records",
        action="store_true",
        dest="all_records",
        help="With --sequence-file: flag every record of the file, in place of --contig.",
    )
    p_add.add_argument(
        "--mask-bed",
        type=Path,
        dest="mask_bed",
        default=None,
        help=(
            "With --sequence-file: a BED file (name, 0-based start, exclusive end) of"
            " regions to mask with Ns; a contig it names is kept with those regions"
            " masked, one it does not name is left out. Coordinates are on the record as"
            " the FASTA holds it."
        ),
    )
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
    add_reference_argument(
        p_list,
        "--reference",
        dest="reference",
        required=True,
        help="The reference whose flags to list, by name and version.",
    )
    p_list.add_argument(
        "--include-unflagged",
        action="store_true",
        dest="include_unflagged",
        help="Also list unflagged (soft-deleted) flags.",
    )
    p_list.set_defaults(handler=_handle_list)

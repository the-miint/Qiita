"""qiita user CLI — sequencing-run / sequenced-pool / sequenced-sample / prep and
run-preflight subcommands.

Creates and looks up sequencing runs, lists and creates sequenced pools,
reassigns the lane on a pool's run-preflight, creates sequenced samples, lists
prep protocols, retires or un-retires a prep_sample, presubmits a run-preflight,
and converts a legacy samplesheet into a run-preflight. Each goes through its
REST route except the conversion, which runs on this machine.
"""

import argparse
import base64
import json
import sqlite3
import sys
from pathlib import Path

from pydantic import ValidationError
from qiita_common.api_paths import (
    PATH_BIOSAMPLE_PREFIX,
    PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
    PATH_PREP_PROTOCOL_PREFIX,
    PATH_PREP_SAMPLE_PREFIX,
    PATH_PREP_SAMPLE_RETIRED,
    PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE,
    PATH_SEQUENCED_SAMPLE_FROM_RUN,
    PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID,
    PATH_SEQUENCING_RUN_PREFIX,
    PATH_SEQUENCING_RUN_ROOT,
    PATH_SEQUENCING_RUN_SEQUENCED_POOL,
)
from qiita_common.models import (
    PreflightPresubmitRequest,
    PreflightPresubmitResponse,
    SequencedPoolCreateRequest,
    SequencedPoolPreflightUpdateLaneRequest,
    SequencedSampleCreateRequest,
    SequencingRunCreateRequest,
)

from .. import _common
from ._helpers import (
    _OUTPUT_FLAG,
    _build_body,
    _read_preflight_blob,
    _require_local_file,
    _require_new_output,
    _require_preflight_within_limit,
)

_PROJECT_STUDY_EXPORT_ID_FLAG = "--project-study-export-id"
_PREFLIGHT_ARG = "preflight"
_LEGACY_CSV_ARG = "legacy_csv"


def _post_sequencing_run(base_url: str, token: str, body: dict) -> dict:
    """POST /api/v1/sequencing-run with the (already-pruned) body.

    Instrument-level resource: not study-scoped, has no owner field. The
    creator is recorded server-side as created_by_idx.
    """
    path = f"{PATH_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_ROOT}"
    return _common.call("POST", base_url, token, path, json=body)


def _post_sequenced_pool(base_url: str, token: str, run_idx: int, body: dict) -> dict:
    """POST /api/v1/sequencing-run/{run_idx}/sequenced-pool with the
    (already-pruned) body. The run-preflight pair (blob + filename) is
    co-populated; the route's Pydantic validator returns 422 on a
    half-populated pair, but the CLI guards earlier so the user sees an
    argparse-style error instead of a server round-trip. A 413 prints that the
    request (the preflight and --extra-metadata) is larger than the server
    accepts and exits 1.
    """
    with _common.exit_on_proxy_body_limit("the request (the preflight and --extra-metadata)"):
        return _common.call(
            "POST",
            base_url,
            token,
            f"{PATH_SEQUENCING_RUN_PREFIX}"
            f"{PATH_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx)}",
            json=body,
        )


def _list_sequenced_pools(base_url: str, token: str, sequencing_run_idx: int) -> dict:
    """GET /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool. Returns the
    run's pools with the preflight filename that tells them apart.

    The read that produces a `sequenced_pool_idx` from a run. The other two
    surfaces that report one require already holding it or having just written it:
    `sequenced-pool create` returns the pool it created-or-reused, and a
    pool-scoped `ticket status` echoes its scope target.
    """
    sub_path = PATH_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=sequencing_run_idx)
    return _common.call("GET", base_url, token, f"{PATH_SEQUENCING_RUN_PREFIX}{sub_path}")


def _post_preflight_update_lane(
    base_url: str, token: str, run_idx: int, pool_idx: int, body: dict
) -> dict:
    """POST .../sequenced-pool/{pool_idx}/preflight/update-lane — bulk lane
    reassignment on the pool's run-preflight SQLite blob. wet_lab_admin+; the
    server runs run_preflight.update_lane and refuses (409) once the run has been
    processed."""
    path = PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE.format(
        sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
    )
    return _common.call("POST", base_url, token, f"{PATH_SEQUENCING_RUN_PREFIX}{path}", json=body)


def _post_preflight_presubmit(base_url: str, token: str, body: dict) -> dict:
    """Send `body` to the presubmit-preflight route and return the response
    body. A 422 that lists problems prints each one, labeled by its item_id, and
    exits 1; a 413 prints that the preflight is larger than the server accepts
    and exits 1."""
    with _common.exit_on_proxy_body_limit("the preflight"):
        response_body = _common.call_all_or_nothing(
            "POST",
            base_url,
            token,
            f"{PATH_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT}",
            json=body,
            label_for=str,
            advice="nothing was written; fix these problems and re-run.",
        )
    return response_body


def _post_sequenced_sample(
    base_url: str, token: str, run_idx: int, pool_idx: int, body: dict
) -> dict:
    """POST /api/v1/sequencing-run/{R}/sequenced-pool/{P}/sequenced-sample
    composer. Atomically mints the prep_sample + sequenced_sample subtype +
    prep_sample_to_study links (primary + each secondary) + metadata rows.
    """
    path = PATH_SEQUENCED_SAMPLE_FROM_RUN.format(
        sequencing_run_idx=run_idx, sequenced_pool_idx=pool_idx
    )
    return _common.call("POST", base_url, token, f"{PATH_SEQUENCING_RUN_PREFIX}{path}", json=body)


def _handle_sequencing_run_create(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Mint a sequencing-run row. --extra-metadata is parsed from JSON
    before Pydantic validation so a malformed paste surfaces as a clean
    argparse exit 2."""
    args.extra_metadata = _common.parse_json_arg(
        args.extra_metadata, parser, flag="--extra-metadata"
    )
    body = _build_body(SequencingRunCreateRequest, args, parser)
    return _common.run_http_subcommand(lambda t: _post_sequencing_run(args.base_url, t, body))


def _handle_sequencing_run_lookup(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Resolve instrument_run_id(s) to sequencing_run idx via the bulk lookup.

    Prints the {resolved, missing} mapping.
    """
    body = {"instrument_run_ids": args.instrument_run_ids}
    path = f"{PATH_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID}"
    return _common.run_http_subcommand(
        lambda t: _common.call("POST", args.base_url, t, path, json=body)
    )


def _handle_sequenced_pool_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """List a run's pools. The pool idx every other pool-scoped verb requires —
    `alignment list`, `pool-completion`, `submit-align-pool` — comes from here."""
    return _common.run_http_subcommand(
        lambda t: _list_sequenced_pools(args.base_url, t, args.sequencing_run_idx)
    )


def _handle_sequenced_pool_create(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Create a sequenced-pool under a sequencing-run: at a minted idx, or at the
    legacy idx --sequenced-pool-idx names (created there, or reused when the same
    pool is already there).

    The run-preflight is an optional co-populated pair. When
    --run-preflight-blob is supplied: read the file, refuse-on-empty,
    and default --run-preflight-filename to the file's basename when
    the user didn't pass one. When --run-preflight-filename is supplied
    without --run-preflight-blob: refuse before the server round-trip.
    Otherwise both flags are absent and the pool is created with no
    preflight, which is the optional-pair case the schema permits.
    """
    if args.run_preflight_blob is not None:
        blob_path: Path = args.run_preflight_blob
        blob_bytes = _read_preflight_blob(blob_path, parser, flag="--run-preflight-blob")
        # Pydantic's Base64Bytes interprets input as an *already* base64-
        # encoded string and decodes it. We base64-encode here so the model
        # round-trips back to the same raw bytes; mode="json" then re-encodes
        # to the canonical base64 string for the wire.
        args.run_preflight_blob = base64.b64encode(blob_bytes).decode("ascii")
        if args.run_preflight_filename is None:
            args.run_preflight_filename = blob_path.name
    elif args.run_preflight_filename is not None:
        parser.error(
            "--run-preflight-filename supplied without --run-preflight-blob;"
            " the preflight pair must be both or neither"
        )

    args.extra_metadata = _common.parse_json_arg(
        args.extra_metadata, parser, flag="--extra-metadata"
    )
    body = _build_body(SequencedPoolCreateRequest, args, parser)
    return _common.run_http_subcommand(
        lambda t: _post_sequenced_pool(args.base_url, t, args.run_idx, body)
    )


def _handle_run_preflight_update_lane(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Bulk-reassign the lane on a pool's run-preflight blob via the server.

    The mutation runs server-side — the control plane loads the blob, applies
    run_preflight.update_lane, and writes it back — so this handler only validates
    the request locally (via the shared model, catching a degenerate from==to pair
    before the round-trip) and forwards it. The body is built directly rather than
    via _build_body because a NULL lane is a real value to send, and _build_body
    drops None fields."""
    try:
        req = SequencedPoolPreflightUpdateLaneRequest(
            platform=args.platform,
            from_lane=args.from_lane,
            to_lane=args.to_lane,
            reason=args.reason,
        )
    except ValidationError as exc:
        parser.error(
            f"invalid {SequencedPoolPreflightUpdateLaneRequest.__name__}:"
            f" {_common.validation_messages(exc)}"
        )
    body = req.model_dump(mode="json")
    return _common.run_http_subcommand(
        lambda t: _post_preflight_update_lane(
            args.base_url, t, args.sequencing_run_idx, args.sequenced_pool_idx, body
        )
    )


def _handle_run_preflight_presubmit(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Send a preflight file to the presubmit-preflight route, write the
    returned preflight to --output, and print the output path and the route's
    warnings as JSON.

    When the preflight file cannot be read or is over RUN_PREFLIGHT_MAX_BYTES,
    or --output is the input file, already exists, or is in a directory that
    cannot be written into, the command exits with an error naming the path and
    sends nothing. The body is
    validated locally with the shared request model. When writing --output fails
    after the route has made its changes, the returned preflight is printed to
    stderr, base64-encoded, and the command exits 1.
    """
    # Stop, before sending anything, when --output or the input file is unusable
    _require_new_output(args.output, parser, input_path=args.preflight)
    _require_local_file(args.preflight, parser, flag="preflight file")

    # Build and check the request body from the input file
    try:
        preflight_bytes = args.preflight.read_bytes()
    except OSError as exc:
        parser.error(f"{args.preflight}: {exc}")
    _require_preflight_within_limit(preflight_bytes, args.preflight, parser, flag="preflight file")
    encoded_preflight = base64.b64encode(preflight_bytes)
    try:
        request = PreflightPresubmitRequest(
            preflight=encoded_preflight,
            check_legacy_sample_name=args.check_legacy_sample_name,
        )
    except ValidationError as exc:
        parser.error(
            f"invalid {PreflightPresubmitRequest.__name__}: {_common.validation_messages(exc)}"
        )
    body = request.model_dump(mode="json")

    def _run(token: str) -> dict:
        # Send the preflight, then write the returned preflight to --output
        response_body = _post_preflight_presubmit(args.base_url, token, body)
        response = PreflightPresubmitResponse.model_validate(response_body)
        try:
            _common.write_bytes_output(args.output, response.presubmitted_preflight)
        except OSError as exc:
            # The server's changes are committed, so the returned preflight must not be lost
            print(f"error: writing {_OUTPUT_FLAG} {args.output} failed: {exc}", file=sys.stderr)
            print(
                "The server's changes are already made: any control biosamples it linked or"
                " created stay, and sending the same input again would create another"
                " biosample for each control named by nothing. The returned preflight"
                " follows, base64-encoded; save it with base64 -d:",
                file=sys.stderr,
            )
            print(response_body["presubmitted_preflight"], file=sys.stderr)
            sys.exit(1)
        summary = {
            "output": str(args.output),
            "warnings": [warning.model_dump(mode="json") for warning in response.warnings],
        }
        return summary

    exit_code = _common.run_http_subcommand(_run)
    return exit_code


def _handle_run_preflight_convert_legacy(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Convert a legacy run samplesheet CSV into a preflight file at --output,
    with each project's study_export_entity_id set from --project-study-export-id,
    and print the output path as JSON. Nothing is sent to the server.

    When the CSV is not a non-empty regular file, --output is the same CSV, already
    exists, or is in a directory that does not exist or cannot be written into, a
    --project-study-export-id entry has no '=', an empty project name or a project
    name given before, the CSV cannot be converted, a project in the file is given
    no export id, a flag names a project that is not in the file, or an export id
    cannot be set, the command exits 2 listing the problem and writes nothing. When
    writing --output fails, it exits 1.
    """
    from run_preflight import (  # noqa: PLC0415
        dump_db_bytes,
        get_project_identities,
        load_legacy_csv,
        set_project_identifier,
    )

    # Stop, before converting anything, when an input or flag is unusable
    _require_new_output(args.output, parser, input_path=args.legacy_csv)
    _require_local_file(args.legacy_csv, parser, flag="legacy CSV")
    export_ids = (
        _common.parse_kv_pairs(
            args.project_study_export_id, parser, flag=_PROJECT_STUDY_EXPORT_ID_FLAG
        )
        or {}
    )

    # Convert the CSV in memory, so nothing reaches disk unless every step succeeds
    try:
        conn = load_legacy_csv(str(args.legacy_csv))
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.error(f"{args.legacy_csv}: cannot convert: {exc}")
    try:
        # Every project in the file must be named exactly once, and no flag may name another
        project_identities = get_project_identities(conn)
        project_names = {identity.project_name for identity in project_identities.values()}
        unnamed = sorted(project_names - export_ids.keys())
        unknown = sorted(export_ids.keys() - project_names)
        problems = []
        if unnamed:
            problems.append(
                f"no export id given for project(s) {', '.join(repr(n) for n in unnamed)}"
            )
        if unknown:
            problems.append(
                f"no project named {', '.join(repr(n) for n in unknown)} in {args.legacy_csv}"
            )
        if problems:
            parser.error(
                f"{_PROJECT_STUDY_EXPORT_ID_FLAG}: {'; '.join(problems)}; nothing was written"
            )

        # Set each project's export id, then take the finished file's bytes
        try:
            for project_name, export_id in export_ids.items():
                set_project_identifier(
                    conn, "study_export_entity_id", export_id, project_name=project_name
                )
        except (ValueError, TypeError, sqlite3.IntegrityError) as exc:
            parser.error(f"{_PROJECT_STUDY_EXPORT_ID_FLAG}: {exc}; nothing was written")
        preflight_bytes = dump_db_bytes(conn)
    finally:
        conn.close()

    # Write the preflight file, then report where it went
    try:
        _common.write_bytes_output(args.output, preflight_bytes)
    except OSError as exc:
        print(f"error: writing {_OUTPUT_FLAG} {args.output} failed: {exc}", file=sys.stderr)
        sys.exit(1)
    summary = {"output": str(args.output)}
    print(json.dumps(summary, indent=2))
    return 0


def _handle_sequenced_sample_create(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Mint a sequenced_sample composer atomically with its study links and
    metadata. --owner-idx auto-defaults to the caller via whoami when omitted;
    --metadata KEY=VALUE entries collect via the shared parse_kv_pairs helper.
    """
    args.metadata = _common.parse_kv_pairs(args.metadata, parser, flag="--metadata")

    def _run(token: str) -> dict:
        _common.resolve_owner_idx(args, args.base_url, token)
        body = _build_body(SequencedSampleCreateRequest, args, parser)
        return _post_sequenced_sample(args.base_url, token, args.run_idx, args.pool_idx, body)

    return _common.run_http_subcommand(_run)


def _handle_prep_protocol_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """List prep protocols (GET /prep-protocol) for `--prep-protocol-idx`.
    Retired protocols are excluded unless --all is given."""
    params = {"include_retired": "true"} if args.include_retired else None
    return _common.run_http_subcommand(
        lambda t: _common.call("GET", args.base_url, t, PATH_PREP_PROTOCOL_PREFIX, params=params)
    )


def _handle_prep_sample_retire(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Retire or un-retire a prep-sample (PATCH /prep-sample/{idx}/retired). The
    `retire` subcommand sets retired=true (dropping an empty/failed-yield well
    out of a pool's active set); `un-retire` sets retired=false (recovering a
    misclassified one). The route returns 204, so on success we print a short
    confirmation rather than a JSON body."""

    def _do(token: str) -> dict:
        path = PATH_PREP_SAMPLE_PREFIX + PATH_PREP_SAMPLE_RETIRED.format(
            prep_sample_idx=args.prep_sample_idx
        )
        body = {"retired": args.retired, "reason": args.reason}
        _common._request("PATCH", args.base_url, token, path, json=body)
        return {
            "prep_sample_idx": args.prep_sample_idx,
            "retired": args.retired,
        }

    return _common.run_http_subcommand(_do)

"""submit-golay-demux — the amplicon (Rapid 16S) analog of submit-bcl-convert.

In run-folder mode the submitter names a run id; the control plane resolves it to
the BCL run folder (POST /run-folder/inspect) and reads the instrument identity
from its RunInfo.xml, just like submit-bcl-convert. The whole pool goes to ONE
pool-scoped `golay-demux` work ticket, which converts with a dummy sheet (every
decodable read to Undetermined, the Golay I1 emitted) and demuxes on the Golay
barcode.

The per-prep_sample Golay roster (`barcode_map`) rides in action_context, built
from the preflight's `get_amplicon_sample_info`, so the demux job assigns each read
to a prep_sample without DB access. The preflight supplies only the roster and each
biosample's and project's identifiers; in run-folder mode the run identity comes
from the run folder.

FASTQ mode (`--index-reads`, with `--forward-reads` and optionally
`--reverse-reads`) is for a run whose multiplexed FASTQs already exist and that
has no BCL folder, such as one carried over from legacy Qiita: there is no run
folder to resolve, so the run identity is the submitted `--instrument-run-id` and
`--instrument-model`, and the ticket is `golay-demux-fastq`, which demuxes the
named files directly. `--sequenced-pool-idx` places the pool at an explicit idx in
the reserved legacy band; it is system_admin only, which the CLI checks before its
first write and the pool route enforces.
"""

from __future__ import annotations

import argparse
import base64
import sqlite3
import sys
from pathlib import Path
from typing import Any, NamedTuple

from pydantic import ValidationError
from qiita_common.actions import (
    GOLAY_DEMUX_ACTION_ID,
    GOLAY_DEMUX_BARCODE_MAP_KEY,
    GOLAY_DEMUX_FASTQ_ACTION_ID,
    GOLAY_INDEX_READS_ARE_RC_DEFAULT,
    GOLAY_INDEX_READS_ARE_RC_KEY,
    GOLAY_INDEX_READS_NOT_RC_FLAG,
)
from qiita_common.api_paths import PATH_WORK_TICKET_PREFIX
from qiita_common.auth_constants import SystemRole, role_at_least
from qiita_common.models import (
    Platform,
    ScopeTargetKind,
    SequencedPoolCreateRequest,
    SequencingRunCreateRequest,
    WorkTicketCreateRequest,
)

from ...preflight import AmpliconPreflightError, SampleRefs, amplicon_samples
from .. import _common
from ._helpers import (
    _follow_on_from_args,
    _load_preflight_conn,
    _read_preflight_blob,
    _resolve_run_folder,
)
from .pool import _provision_run_pool_roster

# Pinned to the workflow YAMLs the operator's deploy syncs into qiita.action; keep
# in lockstep with workflows/golay-demux/1.0.0.yaml and
# workflows/golay-demux-fastq/1.0.0.yaml.
_GOLAY_DEMUX_ACTION_VERSION = "1.0.0"
_GOLAY_DEMUX_FASTQ_ACTION_VERSION = "1.0.0"


def _fastq_mode_context(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> dict[str, str | bool] | None:
    """The FASTQ-mode action_context entries, or None for a run-folder submission:
    the paths, and `index_reads_are_rc: false` when --index-reads-not-rc is given.

    Refuses a partial FASTQ set, a relative path, and FASTQ-only flags without
    --index-reads (parser.error, exit 2, before any network call). The paths are
    sent as given: the work-ticket route checks them against PATH_INGEST_ROOTS.
    """
    fastq_only = {
        "--forward-reads": args.forward_reads,
        "--reverse-reads": args.reverse_reads,
        "--instrument-model": args.instrument_model,
        GOLAY_INDEX_READS_NOT_RC_FLAG: args.index_reads_not_rc or None,
    }
    if args.index_reads is None:
        given = [flag for flag, value in fastq_only.items() if value is not None]
        if given:
            parser.error(f"{', '.join(given)} requires --index-reads")
        return None
    if args.forward_reads is None:
        parser.error("--index-reads requires --forward-reads")
    if args.instrument_model is None:
        parser.error("--index-reads requires --instrument-model")
    named = {
        "index_reads_path": args.index_reads,
        "forward_reads_path": args.forward_reads,
        "reverse_reads_path": args.reverse_reads,
    }
    context: dict[str, str | bool] = {}
    for key, value in named.items():
        if value is None:
            continue
        if not value.startswith("/"):
            flag = "--" + key.removesuffix("_path").replace("_", "-")
            parser.error(f"{flag} must be absolute: {value}")
        context[key] = value
    if args.index_reads_not_rc:
        context[GOLAY_INDEX_READS_ARE_RC_KEY] = False
    return context


class _AmpliconPreflightRow(NamedTuple):
    """One amplicon_sample pulled from the kl-run-preflight SQLite.

    `prepped_sample_idx` is the sample's UNIQUE identifier within the preflight
    (amplicon_sample has no surrogate key) and the value used as the
    `sequenced_pool_item_id`. `barcode` + `barcodes_are_rc` are the Golay roster the
    demux job matches each read's index against; `barcodes_are_rc` is per-prep_sample
    provenance (whether the stored barcode is the reverse complement of the read
    index). `refs.secondary_projects` is populated for controls.
    """

    prepped_sample_idx: int
    barcode: str
    barcodes_are_rc: bool
    refs: SampleRefs


def _read_amplicon_preflight_rows(
    blob: bytes, preflight_blob: Path, parser: argparse.ArgumentParser
) -> list[_AmpliconPreflightRow]:
    """One `_AmpliconPreflightRow` per amplicon_sample.

    Validation is `preflight.amplicon_samples`, the same check the runner applies
    to the pool's stored blob, so a sheet the CLI accepts is one the runner
    accepts. Every refusal (not a SQLite, not an amplicon sheet, no samples, a
    missing barcode or identifier) raises via parser.error so the CLI surfaces one
    stderr line and exits 2 before any network call — matching
    `pool.py::_read_preflight_rows`. `blob` is loaded the way the runner loads the
    pool's stored blob (`_load_preflight_conn`, SQLite only); `preflight_blob` names
    the file in messages.
    """
    conn = _load_preflight_conn(blob, preflight_blob, parser, flag="--preflight-blob")
    try:
        samples = amplicon_samples(conn)
    except AmpliconPreflightError as exc:
        parser.error(f"--preflight-blob {preflight_blob}: {exc}")
    except (sqlite3.DatabaseError, ValueError) as exc:
        parser.error(
            f"--preflight-blob {preflight_blob}: preflight query failed ({exc});"
            " verify the file is a kl-run-preflight amplicon SQLite"
        )
    finally:
        conn.close()

    return [
        _AmpliconPreflightRow(
            prepped_sample_idx=sample.prepped_sample_idx,
            barcode=sample.barcode,
            barcodes_are_rc=sample.barcodes_are_rc,
            refs=sample.refs,
        )
        for sample in samples
    ]


def _handle_submit_golay_demux(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Bundle the golay-demux submission into one operator gesture.

    1-2. POST /sequencing-run + /sequenced-pool — run identity from the resolved
         run folder (FASTQ mode: as submitted); the blob is attached to the pool.
    3.   For each amplicon_sample: POST the sequenced-sample composer with the
         resolved biosample_idx + study_idx, the operator's prep_protocol_idx, and
         ``sequenced_pool_item_id = str(prepped_sample_idx)``.
    4.   POST /work-ticket — one pool-scoped ticket whose action_context carries
         the barcode_map and the read source (golay-demux: the resolved run folder;
         golay-demux-fastq: the FASTQ paths), plus an `on_success` follow-on when
         the `--then-*` flags name one.

    Steps 1-3 (identifier resolution, create-missing roster, fail-fast on a
    row that does not resolve) are the shared `_provision_run_pool_roster` gesture,
    identical to submit-bcl-convert; only the roster (Golay barcode_map vs a
    bcl-convert sample_map) differs. The run folder is resolved from the run id
    server-side, exactly as submit-bcl-convert resolves its BCL folder; in FASTQ
    mode nothing is resolved and the ticket is golay-demux-fastq instead.
    """
    blob_bytes = _read_preflight_blob(args.preflight_blob, parser, flag="--preflight-blob")
    follow_on = _follow_on_from_args(args, parser)

    # Open the preflight locally and pull the per-prep_sample rows before any network
    # call. Errors here are operator-actionable (parser.error, exit 2).
    preflight_rows = _read_amplicon_preflight_rows(blob_bytes, args.preflight_blob, parser)
    fastq_context = _fastq_mode_context(args, parser)

    pool_fields: dict[str, Any] = {}
    if args.sequenced_pool_idx is not None:
        pool_fields["sequenced_pool_idx"] = args.sequenced_pool_idx
    try:
        pool_body = SequencedPoolCreateRequest(
            run_preflight_blob=base64.b64encode(blob_bytes).decode("ascii"),
            run_preflight_filename=args.preflight_blob.name,
            **pool_fields,
        ).model_dump(exclude_unset=True, mode="json")
    except ValidationError as exc:
        parser.error(f"invalid --sequenced-pool-idx: {_common.validation_messages(exc)}")

    def _run(token: str) -> dict[str, Any]:
        # An explicit pool idx is system_admin only (the pool route's 403, by the
        # same role_at_least). Refuse it here, before the run POST, so a refused
        # submission leaves no run row behind.
        if args.sequenced_pool_idx is not None:
            role = _common.whoami(args.base_url, token).get("system_role")
            if role not in SystemRole or not role_at_least(role, SystemRole.SYSTEM_ADMIN):
                yours = f"your role: {role}" if role is not None else "you have no system role"
                print(
                    f"--sequenced-pool-idx requires system_admin ({yours}); nothing was created",
                    file=sys.stderr,
                )
                sys.exit(1)
        if fastq_context is None:
            # Resolve the run folder from its run id on the control plane, and read
            # the instrument identity from its RunInfo.xml — the same server-side
            # read submit-bcl-convert does, so the gesture needs no cluster mount and
            # the submitter never handles a host path.
            inspected = _resolve_run_folder(
                args.base_url, token, args.instrument_run_id, Platform.ILLUMINA
            )
            assert inspected.illumina is not None  # platform=illumina always populates it
            instrument_run_id = inspected.illumina.instrument_run_id
            instrument_model = inspected.illumina.instrument_model
            # The normalized form the inspect gate resolved from the run id, not a
            # value the submitter typed. amplicon selects bcl_convert_prep's
            # dummy-sheet path.
            read_source: dict[str, Any] = {"bcl_input_dir": inspected.path, "amplicon": True}
            action_id, action_version = GOLAY_DEMUX_ACTION_ID, _GOLAY_DEMUX_ACTION_VERSION
        else:
            # No run folder: the run identity is what the submitter names.
            instrument_run_id = args.instrument_run_id
            instrument_model = args.instrument_model
            read_source = dict(fastq_context)
            action_id = GOLAY_DEMUX_FASTQ_ACTION_ID
            action_version = _GOLAY_DEMUX_FASTQ_ACTION_VERSION
        run_body = SequencingRunCreateRequest(
            instrument_run_id=instrument_run_id,
            platform=Platform.ILLUMINA,
            instrument_model=instrument_model,
        ).model_dump(exclude_unset=True, mode="json")

        # Shared run -> pool -> roster provisioning (create-missing; fails fast on an
        # row that does not resolve). Amplicon keys the pool-item-id on prepped_sample_idx.
        provision = _provision_run_pool_roster(
            args.base_url,
            token,
            preflight_rows=preflight_rows,
            run_body=run_body,
            pool_body=pool_body,
            prep_protocol_idx=args.prep_protocol_idx,
            pool_item_id=lambda row: str(row.prepped_sample_idx),
            row_label=lambda row: f"prepped_sample_idx={row.prepped_sample_idx}",
        )
        sequencing_run_idx = provision.sequencing_run_idx
        sequenced_pool_idx = provision.sequenced_pool_idx

        # The demux roster: each provisioned prep_sample_idx paired with its Golay
        # barcode + orientation, carried off `s.row` (the original preflight row).
        barcode_map = [
            {
                "prep_sample_idx": s.prep_sample_idx,
                "barcode": s.row.barcode,
                "barcodes_are_rc": s.row.barcodes_are_rc,
            }
            for s in provision.samples
        ]
        per_sample_results = [
            {
                "prepped_sample_idx": s.row.prepped_sample_idx,
                "biosample": s.row.refs.biosample.model_dump(mode="json", exclude_none=True),
                "biosample_idx": s.biosample_idx,
                "primary_study_idx": s.primary_study_idx,
                "secondary_study_idxs": s.secondary_study_idxs,
                "prep_sample_idx": s.prep_sample_idx,
                "sequenced_sample_idx": s.sequenced_sample_idx,
                "barcode": s.row.barcode,
                "barcodes_are_rc": s.row.barcodes_are_rc,
            }
            for s in provision.samples
        ]

        action_context: dict[str, Any] = {**read_source, GOLAY_DEMUX_BARCODE_MAP_KEY: barcode_map}

        ticket_body = WorkTicketCreateRequest(
            action_id=action_id,
            action_version=action_version,
            scope_target={
                "kind": ScopeTargetKind.SEQUENCED_POOL.value,
                "sequenced_pool_idx": sequenced_pool_idx,
                "sequencing_run_idx": sequencing_run_idx,
            },
            action_context=action_context,
            force=args.force,
            **({"on_success": follow_on} if follow_on is not None else {}),
        ).model_dump(exclude_unset=True, mode="json")
        ticket_resp, _ticket_status = _common.call_with_status(
            "POST",
            args.base_url,
            token,
            PATH_WORK_TICKET_PREFIX,
            json=ticket_body,
        )

        return {
            "sequencing_run": {
                "sequencing_run_idx": sequencing_run_idx,
                "status": "created" if provision.run_status == 201 else "reused",
            },
            "sequenced_pool": {
                "sequenced_pool_idx": sequenced_pool_idx,
                "status": "created" if provision.pool_status == 201 else "reused",
            },
            "sequenced_samples": per_sample_results,
            "work_ticket": ticket_resp,
            # Echo the run identity + args the orchestrator side will see.
            "instrument_run_id": instrument_run_id,
            "instrument_model": instrument_model,
            "prep_protocol_idx": args.prep_protocol_idx,
            # Whether the demux reverse-complements each index read (the job's
            # default when the ticket does not set it).
            GOLAY_INDEX_READS_ARE_RC_KEY: read_source.get(
                GOLAY_INDEX_READS_ARE_RC_KEY, GOLAY_INDEX_READS_ARE_RC_DEFAULT
            ),
        }

    return _common.run_http_subcommand(_run)

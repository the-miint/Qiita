"""qiita-admin — operator CLI for host-side and direct-DB tasks.

Placement rule (qiita vs qiita-admin) — the deciding test is how a command
reaches the system and whether the auth model can gate it:

  qiita        — credentialed API calls over HTTP+PAT; the server's
                 role/scope guards decide what's allowed. A command only a
                 system_admin can use still belongs in `qiita` if it's a
                 normal authenticated API call (the server 403s everyone
                 else) — the binary is not the security boundary.
  qiita-admin  — operator-on-the-host actions that run *outside* the
                 API/auth model: direct Postgres writes (gated by
                 DATABASE_URL) or host/cluster operations, for moments the
                 auth system can't help (no admin exists yet, the API is
                 down, or you're recovering state).

`token revoke-all`, `principal set-role`, `reference exclusion add / remove`,
`reference host-contig-flag add / remove` and `host-filter-profile repoint /
mask-successor` are
HTTP+PAT and by the rule could live in `qiita`; they stay here for operator
discoverability (beside `set-system-role`, in set-role's case; the curation writes
sit together), not because the split forces them. `reference list` is HTTP+PAT too,
and is here because it prints the `reference_idx` that `qiita` does not.

For the subcommand list and per-flag details, run `qiita-admin --help` (or
`qiita-admin <subcommand> --help`) — the argparse help is the ground truth, so
it can't drift from the actual commands the way a hand-maintained list would.

Authentication for HTTP subcommands: read PAT from QIITA_TOKEN env var or
from ~/.qiita/token (mode 0600 expected). Loopback login flow, token I/O,
and the generic HTTP runner live in `cli._common`.
"""

import argparse
import asyncio
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, TokenOrigin
from qiita_common.models import INCLUDE_DEPRECATED_FLAG

from ...backfill.assembly_genome import BackfillPlan as GenomeBackfillPlan
from ...backfill.assembly_genome import apply_backfill as apply_assembly_genome_backfill
from ...backfill.assembly_genome import plan_backfill as plan_assembly_genome_backfill
from ...backfill.host_taxon import (
    BackfillPlan,
    HostTaxonSource,
    apply_backfill,
    plan_backfill,
)
from ...backfill.mask_adapter_hash import RekeyPlan, apply_rekey, plan_rekey
from ...backfill.syndna_read_count import BackfillPlan as SyndnaBackfillPlan
from ...backfill.syndna_read_count import apply_backfill as apply_syndna_backfill
from ...backfill.syndna_read_count import plan_backfill as plan_syndna_backfill
from ...config import _parse_optional_positive_int_env
from ...scratch_reclaim import (
    ReclaimLockHeld,
    apply_reclaim,
    plan_reclaim,
    reclaim_lock,
)
from ...workspace import WORK_TICKET_SUBDIR
from .. import _common
from .._host_contig_flag import add_admin_host_contig_flag_subparsers
from .._host_filter_profile import add_admin_host_filter_profile_subparsers
from .._reference_exclusion import add_admin_exclusion_subparsers
from ._helpers import (
    EXIT_PRECONDITION_FAILED,
    open_admin_pool,
    requires_database_url,
)
from .actions_sync import _handle_actions_sync, _sync_actions
from .alignment import add_alignment_parser
from .auth import _handle_login, _handle_token_revoke_all, _handle_whoami, _token_revoke_all
from .backfill_assembly_gene_call import add_assembly_gene_call_parser
from .backfill_assembly_placement import add_assembly_placement_parser
from .backfill_lake_genome import add_lake_genome_parser
from .backfill_wol_genome_repair import add_wol_genome_repair_parser
from .check_stored_preflights import add_check_stored_preflights_parser
from .compute_readiness import _DEFAULT_ORCHESTRATOR_VENV, _handle_compute_readiness
from .definition import add_definition_parser
from .dispatch_cap import add_dispatch_cap_parser
from .fanout import add_fanout_parser
from .force_fail import (
    _FAILURE_STAGE_CHOICES,
    _FAILURE_STAGES_REJECTING_STEP_NAME,
    _FAILURE_STAGES_REQUIRING_STEP_NAME,
    _FORCE_FAIL_ELIGIBLE_STATES,
    _force_fail_ticket,
    _handle_ticket_force_fail,
    _validate_force_fail_args,
)
from .krepp_index import add_krepp_index_subparsers
from .masked_export import (
    _READ_MASKED_COLUMNS,
    _SAFE_ACCESSION,
    DEFAULT_EXPORT_RETRY_SECONDS,
    _commit_partials,
    _export_stem,
    _handle_masked_read_export,
    _parquet_row_count,
    _peek_paired,
    _retry_seconds_arg,
    _write_masked_sample,
)
from .output_equivalence import add_output_equivalence_parser
from .owner_id import (
    _OWNER_ID_BASE_COLUMNS,
    _OWNER_ID_POOL_COLUMNS,
    _handle_owner_biosample_id,
    _write_owner_biosample_id_tsv,
)
from .reference_feature_genome import add_feature_genome_parser
from .reference_list import add_reference_list_parser
from .role import (
    _VALID_ROLE_VALUES,
    _handle_principal_set_role,
    _handle_set_system_role,
    _nonblank_reason,
    _principal_set_role,
    _set_system_role,
)
from .sylph_index import add_sylph_index_subparsers
from .terminology import (
    DEFAULT_ROBOT_COMMAND_LINE,
    DEFAULT_ROBOT_EXPORT_FILENAME,
    _handle_terminology_load,
    _handle_terminology_prepare_owl,
    _handle_terminology_prepare_taxdump,
    _handle_terminology_robot_command,
)
from .ticket_cancel import _handle_ticket_cancel

# ---------------------------------------------------------------------------
# argparse entry point
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qiita-admin", description="Qiita admin CLI")
    _common.add_base_url_arg(parser)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_role = sub.add_parser(
        "set-system-role",
        help="Direct-DB role update (bootstrap path; prefer `principal set-role`). The"
        " role change writes no audit event. A change of role revokes the user's"
        " browser tokens, each with a `token_revoke` event with no actor, so the user"
        " signs in again in the browser.",
    )
    p_role.add_argument("--email", required=True)
    p_role.add_argument(
        "--role",
        required=True,
        choices=list(_VALID_ROLE_VALUES),
    )
    p_role.set_defaults(handler=_handle_set_system_role)

    p_principal = sub.add_parser("principal", help="Principal administration (system_admin)")
    p_principal_sub = p_principal.add_subparsers(dest="principal_cmd", required=True)
    p_set_role = p_principal_sub.add_parser(
        "set-role",
        help="Change a user's system role via PATCH /admin/principal/{idx}/system-role"
        " (system_admin, admin:user; audited). A demotion applies to the user's"
        " existing tokens at once; a promotion reaches them only on a token minted"
        " after it, so the user must `qiita login` again. A change of role revokes"
        " the user's browser tokens, so the user signs in again in the browser.",
    )
    p_set_role.add_argument("--email", required=True, type=_common.lookup_email_arg)
    p_set_role.add_argument("--role", required=True, choices=list(_VALID_ROLE_VALUES))
    p_set_role.add_argument(
        "--reason", required=True, type=_nonblank_reason, help="Recorded in the audit event"
    )
    p_set_role.set_defaults(handler=_handle_principal_set_role)

    p_whoami = sub.add_parser("whoami", help="Print the authenticated principal")
    p_whoami.set_defaults(handler=_handle_whoami)

    p_token = sub.add_parser("token", help="Token operations")
    p_token_sub = p_token.add_subparsers(dest="token_cmd", required=True)
    p_revoke = p_token_sub.add_parser(
        "revoke-all",
        help="Bulk-revoke a principal's tokens: every one, or with --origin those of one origin",
    )
    p_revoke.add_argument("--principal-idx", required=True, type=int)
    p_revoke.add_argument(
        "--origin",
        type=TokenOrigin,
        choices=list(TokenOrigin),
        help="Revoke only these tokens; omit to revoke every token. cli: the tokens"
        " `qiita login` / `qiita-admin login` saved, the token the web sign-in page"
        " shows to save to ~/.qiita/token, and any minted by POST /auth/pat;"
        " browser: browser sessions (the token the web sign-in page shows to save"
        " is a cli token, not one of these); service: a service account's tokens",
    )
    p_revoke.set_defaults(handler=_handle_token_revoke_all)

    p_login = sub.add_parser(
        "login",
        help="AuthRocket LoginRocket Web flow with localhost loopback",
    )
    _common.add_token_file_arg(p_login)
    p_login.set_defaults(handler=_handle_login)

    p_ticket = sub.add_parser("ticket", help="Work-ticket operations")
    p_ticket_sub = p_ticket.add_subparsers(dest="ticket_cmd", required=True)
    p_force_fail = p_ticket_sub.add_parser(
        "force-fail",
        help=(
            "Direct-DB transition of a non-terminal work_ticket to state=failed."
            " Replaces the previous 'operator runs UPDATE qiita.work_ticket by"
            " hand' recovery pattern."
        ),
    )
    p_force_fail.add_argument(
        "--idx", required=True, type=int, dest="work_ticket_idx", help="work_ticket_idx"
    )
    p_force_fail.add_argument("--reason", required=True, help="Operator-supplied failure_reason")
    p_force_fail.add_argument(
        "--stage",
        required=True,
        choices=list(_FAILURE_STAGE_CHOICES),
        help=(
            "failure_stage: submission / step_run / finalize."
            " --step-name is required when --stage=step_run and rejected otherwise."
        ),
    )
    p_force_fail.add_argument(
        "--step-name",
        dest="step_name",
        default=None,
        help="failure_step_name (required iff --stage=step_run)",
    )
    p_force_fail.set_defaults(handler=_handle_ticket_force_fail)

    p_cancel = p_ticket_sub.add_parser(
        "cancel",
        help=(
            "Cancel in-flight or failed work_ticket(s): flip them to cancelled so the CP"
            " stops driving them AND scancel their SLURM job(s), via the CP route"
            " (work_ticket:cancel scope). One ticket or a whole fan-out — no raw"
            " scancel across the compute account. Idempotent; redrive later with"
            " `qiita ticket run`. A failed scancel blocks the redrive until this command,"
            " run again on the ticket, reaps without error."
        ),
    )
    p_cancel.add_argument(
        "work_ticket_idx",
        nargs="*",
        type=int,
        help=(
            "explicit work_ticket idx(s) to cancel: a pending, queued, processing or"
            " failed one is flipped to cancelled; each is reaped whatever its state"
        ),
    )
    p_cancel.add_argument(
        "--action-id",
        dest="action_id",
        default=None,
        help=(
            "cancel all NON-terminal tickets for this action_id (e.g. read-mask; a"
            " failed ticket is cancelled only by idx);"
            " combine with --sequencing-run-idx / --sequenced-pool-idx to narrow"
        ),
    )
    p_cancel.add_argument(
        "--sequencing-run-idx",
        dest="sequencing_run_idx",
        type=int,
        default=None,
        help="narrow --action-id to tickets under this sequencing run",
    )
    p_cancel.add_argument(
        "--sequenced-pool-idx",
        dest="sequenced_pool_idx",
        type=int,
        default=None,
        help="narrow --action-id to tickets under this sequenced pool",
    )
    p_cancel.set_defaults(handler=_handle_ticket_cancel)

    add_fanout_parser(sub)
    add_dispatch_cap_parser(sub)
    add_alignment_parser(sub)
    add_output_equivalence_parser(sub)
    add_definition_parser(sub)

    p_terminology = sub.add_parser("terminology", help="Terminology release operations")
    p_terminology_sub = p_terminology.add_subparsers(dest="terminology_cmd", required=True)

    # Note that this command is *intended to be temporary* and will go away
    # once the terminology release is integrated with apptainer/workflow/slurm.
    p_robot_command = p_terminology_sub.add_parser(
        "robot-command",
        help=(
            "Print the ROBOT export command to run against a staged OWL file."
            " Nothing is executed — run the printed command yourself, then feed"
            " its output to `terminology prepare-owl`."
        ),
    )
    p_robot_command.add_argument(
        "--input",
        required=True,
        help="OWL filename to export, named without a directory",
    )
    p_robot_command.add_argument(
        "--export",
        default=DEFAULT_ROBOT_EXPORT_FILENAME,
        help=f"export filename ROBOT should write (default: {DEFAULT_ROBOT_EXPORT_FILENAME})",
    )
    p_robot_command.add_argument(
        "--executable",
        default=DEFAULT_ROBOT_COMMAND_LINE,
        help=(
            "command that runs ROBOT, ending with the executable itself"
            f' (e.g. "apptainer exec /images/robot.sif robot"); default:'
            f" {DEFAULT_ROBOT_COMMAND_LINE}"
        ),
    )
    p_robot_command.set_defaults(handler=_handle_terminology_robot_command)

    p_prepare_owl = p_terminology_sub.add_parser(
        "prepare-owl",
        help=(
            "Turn a ROBOT export into the release tables and the manifest that"
            " declares them, ready for `terminology load`."
        ),
    )
    p_prepare_owl.add_argument(
        "--export",
        type=Path,
        default=Path(DEFAULT_ROBOT_EXPORT_FILENAME),
        help=f"path to ROBOT's export (default: ./{DEFAULT_ROBOT_EXPORT_FILENAME})",
    )
    p_prepare_owl.add_argument("--name", required=True, help="terminology name to load under")
    p_prepare_owl.add_argument("--version", required=True, help="release version to load under")
    p_prepare_owl.add_argument(
        "--term-id-prefix",
        default=None,
        help=(
            "keep only term ids carrying this prefix (e.g. UBERON:), excluding"
            " classes the release imports from other vocabularies"
        ),
    )
    p_prepare_owl.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="directory to write the release files into (default: the export's own directory)",
    )
    p_prepare_owl.set_defaults(handler=_handle_terminology_prepare_owl)

    p_prepare_taxdump = p_terminology_sub.add_parser(
        "prepare-taxdump",
        help=(
            "Turn an NCBI taxdump archive into the release tables and the"
            " manifest that declares them, ready for `terminology load`. Reads"
            " the archive in place; nothing is unpacked."
        ),
    )
    # Required, unlike prepare-owl's --export: that names a file our own
    # robot-command told the operator to create, while the archive is NCBI's
    # and sits wherever they downloaded it.
    p_prepare_taxdump.add_argument(
        "--taxdump",
        required=True,
        type=Path,
        help="path to NCBI's taxdump.tar.gz or new_taxdump.tar.gz",
    )
    p_prepare_taxdump.add_argument("--name", required=True, help="terminology name to load under")
    p_prepare_taxdump.add_argument("--version", required=True, help="release version to load under")
    p_prepare_taxdump.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="directory to write the release files into (default: the archive's own directory)",
    )
    p_prepare_taxdump.set_defaults(handler=_handle_terminology_prepare_taxdump)

    p_terminology_load = p_terminology_sub.add_parser(
        "load",
        help=(
            "Apply a prepared release to the database (direct DB; needs"
            " DATABASE_URL). The three files are named individually and are"
            " copied into a temporary directory, so no staging directory has to"
            " exist on the host. Prints the per-term counts of what changed."
        ),
    )
    p_terminology_load.add_argument(
        "--manifest", required=True, type=Path, help="path to the release's manifest.json"
    )
    p_terminology_load.add_argument(
        "--terms", required=True, type=Path, help="path to the release's terms table"
    )
    p_terminology_load.add_argument(
        "--closure", required=True, type=Path, help="path to the release's closure table"
    )
    p_terminology_load.add_argument(
        "--tolerate-anomalies",
        action="store_true",
        help=(
            "absorb structural anomalies instead of refusing the load:"
            " auto-obsolete terms the release dropped without deprecating them,"
            " record an unresolvable replacement pointer as a note, and drop a"
            " closure row naming an endpoint the release does not define, which"
            " lowers the closure count the load reports"
        ),
    )
    p_terminology_load.set_defaults(handler=_handle_terminology_load)

    add_krepp_index_subparsers(sub)
    add_sylph_index_subparsers(sub)

    p_reference = sub.add_parser("reference", help="Reference maintenance operations")
    p_reference_sub = p_reference.add_subparsers(dest="reference_cmd", required=True)
    add_reference_list_parser(p_reference_sub)
    add_admin_exclusion_subparsers(p_reference_sub)
    add_feature_genome_parser(p_reference_sub)
    add_admin_host_contig_flag_subparsers(p_reference_sub)
    add_admin_host_filter_profile_subparsers(sub)

    p_backfill = sub.add_parser("backfill", help="One-off data backfills")
    p_backfill_sub = p_backfill.add_subparsers(dest="backfill_cmd", required=True)
    p_backfill_host = p_backfill_sub.add_parser(
        "host-taxon-id",
        help="Populate biosample host_taxon_id from the sample's own taxon + control status",
        description=(
            "Backfill the host_taxon_id biosample field, which postdates every sample"
            " we hold. A control (per the pre-flight's own is_control, or negative"
            " control metadata) gets 'missing: control sample'; otherwise the biosample's"
            " own taxon_id is mapped to a host through a small curated table, and a"
            " hostless taxon is left absent. A biosample neither rule settles is REPORTED"
            " and written 'not provided' — it stays UNRESOLVED at submit, which aborts"
            " rather than passing an un-depleted biosample through."
            " Run once, in the deploy that made an absent host_taxon_id mean no host (before"
            " the restart), and never after: later an absent value is deliberate and this"
            " would overwrite it. A biosample that already carries the field is skipped."
            " Dry-run by default; pass --execute to write."
            " Needs DATABASE_URL."
        ),
    )
    p_backfill_host.add_argument(
        "--execute",
        action="store_true",
        help="Write the metadata rows (default: dry-run, report only, no writes).",
    )
    p_backfill_host.add_argument(
        "--show-unresolved",
        type=int,
        default=20,
        metavar="N",
        help="How many unresolved biosamples to list in the report (default 20; 0 for none).",
    )
    p_backfill_host.set_defaults(handler=_handle_backfill_host_taxon_id)

    p_backfill_mask = p_backfill_sub.add_parser(
        "mask-adapter-hash",
        help="Re-key mask_definition rows onto the current adapter-identity derivation",
        description=(
            "Convert qiita.mask_definition rows whose resolved_qc.adapter_set_hash"
            " still comes from the SHA-256 of the serialized adapter Parquet (a digest"
            " that tracked the pyarrow writer version) onto the SHA-256 of the"
            " reference's sorted qiita.feature.sequence_hash values. The mint already"
            " converts a row when something re-mints its config; this converts the"
            " rest, which is what the contract phase reads as its go-ahead. mask_idx is"
            " unchanged, so nothing re-masks. Rows carrying a stored hash other than the"
            " single canonical adapter set cannot be attributed without the adapter"
            " bytes and are REPORTED, not written. Idempotent; dry-run by default."
            " Needs DATABASE_URL."
        ),
    )
    p_backfill_mask.add_argument(
        "--reference-idx",
        type=int,
        default=None,
        metavar="N",
        help=(
            "The adapter reference to derive the current identity from"
            " (default: QIITA_DEFAULT_ADAPTER_REFERENCE_IDX)."
        ),
    )
    p_backfill_mask.add_argument(
        "--mask-idx",
        dest="mask_idxs",
        type=int,
        action="append",
        default=None,
        metavar="N",
        help="Restrict the plan to these mask_idx values. Repeatable.",
    )
    p_backfill_mask.add_argument(
        "--attribute-all",
        action="store_true",
        help=(
            "Assert that every --mask-idx row was minted from --reference-idx, so they"
            " all convert however many distinct hashes they carry. Requires --mask-idx."
            " This is how an unattributable report is resolved: without it, a deploy"
            " that has held more than one adapter set can never finish the migration."
        ),
    )
    p_backfill_mask.add_argument(
        "--execute",
        action="store_true",
        help="Write the re-keyed rows (default: dry-run, report only, no writes).",
    )
    p_backfill_mask.set_defaults(handler=_handle_backfill_mask_adapter_hash)

    p_backfill_genome = p_backfill_sub.add_parser(
        "assembly-genome",
        help="Mint qiita.genome rows for assembly runs that predate the inline mint",
        description=(
            "Mint one qiita-origin genome per assembled subject — per refined bin, per"
            " LCG contig, per unbinned contig — and stamp it onto"
            " qiita.assembly_membership.genome_idx, for runs that completed before the"
            " mint became part of write-assembly-membership. A pure Postgres replay:"
            " the identity is a hash of columns already on the row, so nothing"
            " re-assembles and nothing is re-read from the data plane. Run it before a"
            " feature-table build that rolls de novo contigs up to genomes; no consumer"
            " reads this column yet, so today it is a prerequisite rather than a"
            " correction. Idempotent; dry-run by default. Needs DATABASE_URL."
        ),
    )
    p_backfill_genome.add_argument(
        "--execute",
        action="store_true",
        help="Write the genomes and stamps (default: dry-run, report only, no writes).",
    )
    p_backfill_genome.set_defaults(handler=_handle_backfill_assembly_genome)

    p_backfill_syndna = p_backfill_sub.add_parser(
        "syndna-read-count",
        help="Count SynDNA insert reads for prep_samples masked before counts were persisted",
        description=(
            "For every prep_sample completed under a SynDNA mask with no rows in"
            " qiita.syndna_read_count, count the reads aligned to each insert from the"
            " syndna step's alignment file in the read-mask ticket's scratch workspace,"
            " and write them. A prep_sample whose file is gone is listed and skipped; a"
            " re-mask is then its only source. Idempotent; dry-run by default. Needs"
            " DATABASE_URL and PATH_SCRATCH."
        ),
    )
    p_backfill_syndna.add_argument(
        "--execute",
        action="store_true",
        help="Write the counts (default: dry-run, report only, no writes).",
    )
    p_backfill_syndna.set_defaults(handler=_handle_backfill_syndna_read_count)

    add_assembly_gene_call_parser(p_backfill_sub)
    add_assembly_placement_parser(p_backfill_sub)
    add_wol_genome_repair_parser(p_backfill_sub)
    add_lake_genome_parser(p_backfill_sub)

    p_scratch = sub.add_parser("scratch", help="Scratch workspace housekeeping")
    p_scratch_sub = p_scratch.add_subparsers(dest="scratch_cmd", required=True)
    p_scratch_reclaim = p_scratch_sub.add_parser(
        "reclaim",
        help="Delete finished tickets' scratch workspaces, keeping their logs gzipped",
        description=(
            "Delete everything under PATH_SCRATCH/ticket/<idx>/<step>/attempt-<n>/ except logs/,"
            " for tickets that are completed or no_data, or failed/cancelled download-ena-study"
            " tickets a newer download ticket has superseded, with no step still submitting or"
            " running. Gzip each step log (stdout, stderr) in logs/, keeping its end in plain"
            " text for `qiita ticket logs`. Tickets the SynDNA read-count backfill would still"
            " write, and tickets the gene-call recovery can still recover or is recovering, are"
            " skipped."
            " Workspaces with no work_ticket row are reported, and deleted only with"
            " --include-orphans. Dry-run by default. Exit codes: 0 ok, 1 a workspace failed, 2 bad"
            " configuration, 3 another run holds the lock. Needs DATABASE_URL and PATH_SCRATCH."
        ),
    )
    p_scratch_reclaim.add_argument(
        "--older-than",
        type=_days_ago,
        required=True,
        metavar="DAYS",
        help=(
            "Only tickets last updated more than DAYS days ago (counted from the ticket's"
            " last update, not its completion)."
        ),
    )
    p_scratch_reclaim.add_argument(
        "--action-id", default=None, help="Only tickets of this action (orphans are unaffected)."
    )
    p_scratch_reclaim.add_argument(
        "--include-orphans",
        action="store_true",
        help="Also delete workspaces whose work_ticket row does not exist.",
    )
    p_scratch_reclaim.add_argument(
        "--execute",
        action="store_true",
        help="Delete and compress (default: dry-run, report only, no writes).",
    )
    p_scratch_reclaim.set_defaults(handler=_handle_scratch_reclaim)

    p_actions = sub.add_parser("actions", help="Action registry operations")
    p_actions_sub = p_actions.add_subparsers(dest="actions_cmd", required=True)
    p_actions_sync = p_actions_sub.add_parser(
        "sync",
        help="Upsert workflows YAMLs into qiita.action (YAML-authoritative columns only)",
    )
    p_actions_sync.add_argument(
        "--workflows-dir",
        type=Path,
        default=Path("workflows"),
        help="Directory to scan for action YAMLs (default: ./workflows)",
    )
    p_actions_sync.set_defaults(handler=_handle_actions_sync)

    p_owner_id = sub.add_parser(
        "owner-biosample-id",
        help=(
            "Export the owner-submitted original sample names for a study as a"
            " TSV (system_admin only). Maps biosample_idx + accession back to"
            " the owner's original sample name (member-restricted; may contain PII)."
        ),
    )
    p_owner_id.add_argument(
        "--study-idx",
        required=True,
        type=int,
        dest="study_idx",
        help="study_idx to export (required).",
    )
    p_owner_id.add_argument(
        "--sequenced-pool-idx",
        type=int,
        default=None,
        dest="sequenced_pool_idx",
        help=(
            "Restrict to this sequenced_pool's samples within the study and add"
            " prep_sample_idx + ENA experiment/run accession columns."
        ),
    )
    p_owner_id.add_argument(
        "--output",
        required=True,
        type=Path,
        help="Path to write the TSV to (created mode 0600; never printed to stdout).",
    )
    p_owner_id.set_defaults(handler=_handle_owner_biosample_id)

    p_export = sub.add_parser(
        "masked-read-export",
        help=(
            "Export masked sequence data for every prep_sample on a"
            " sequenced_pool (system_admin only). Streams each prep_sample's"
            " masked reads from the data plane and writes them to"
            " <biosample_accession>.<export_id> plus .parquet, or .fastq.gz"
            " (single-end) / .R1.fastq.gz and .R2.fastq.gz (paired), where"
            " <export_id> is the prep_sample's public handle under its mask. Exits 1"
            " when any prep_sample is left out, unless --allow-partial, and when"
            " none is exported."
        ),
    )
    p_export.add_argument(
        "--sequenced-pool-idx",
        required=True,
        type=int,
        dest="sequenced_pool_idx",
        help="sequenced_pool to export every (non-retired) prep_sample of (required).",
    )
    p_export.add_argument(
        "--mask-idx",
        required=True,
        type=int,
        dest="mask_idx",
        help=(
            "mask_idx naming the similarity group of masks to export from (required)."
            " Each prep_sample is exported from the mask of the group that it resolves"
            " to; one that is incomplete or not processed there is skipped and listed."
            " Refused when this mask is deprecated."
        ),
    )
    p_export.add_argument(
        "--format",
        choices=("parquet", "fastq"),
        default="parquet",
        help=(
            "Output format. parquet → one <stem>.parquet per prep_sample; fastq"
            " → one <stem>.fastq.gz for a single-end prep_sample, or split"
            " <stem>.R1.fastq.gz + <stem>.R2.fastq.gz for a paired one."
        ),
    )
    p_export.add_argument(
        "--output-dir",
        required=True,
        type=Path,
        dest="output_dir",
        help=(
            "Directory to write each prep_sample's files into (created, with"
            " parents, if missing; files are mode 0600), plus"
            " masked-read-export.manifest.json mapping each file to the prep_sample's"
            " and the mask's public handles. A file that the manifest records under a"
            " different mask is never overwritten. Otherwise, on re-export, an"
            " existing parquet file is skipped when its count matches the data"
            " plane and overwritten when it differs; an existing fastq target"
            " is refused. A directory holding an export file that the manifest does"
            " not record is refused; see --adopt-unrecorded."
        ),
    )
    p_export.add_argument(
        INCLUDE_DEPRECATED_FLAG,
        action="store_true",
        dest="include_deprecated",
        help=(
            "Export a deprecated --mask-idx's own reads, without its group (refused"
            " without this flag); each prep_sample must be processed under that mask"
            " itself. A mask that is not deprecated exports its group either way"
        ),
    )
    _common.add_as_of_event_argument(p_export)
    p_export.add_argument(
        "--allow-partial",
        action="store_true",
        dest="allow_partial",
        help=(
            "Exit 0 when some prep_samples were left out (not processed in the"
            " group, or refused partway) and the rest were exported. Without it such"
            " a run exits 1; its files are kept and recorded either way. A run that"
            " exports nothing exits 1 regardless."
        ),
    )
    p_export.add_argument(
        "--adopt-unrecorded",
        action="store_true",
        dest="adopt_unrecorded",
        help=(
            "Accept an output directory holding export files that its manifest does"
            " not record, such as one written before the manifest or before files"
            " were named <biosample_accession>.<export_id>. Each such file that this"
            " run writes is rewritten from the current resolution and recorded; a"
            " file of the earlier <accession>.<run>.<pool>.<prep_sample> naming is"
            " removed once its replacement is written and recorded. Unrecorded files"
            " this run does not write are left in place and listed."
        ),
    )
    p_export.add_argument(
        "--data-plane-url",
        required=True,
        dest="data_plane_url",
        help=(
            "gRPC URL of the data plane. From off the deploy host use the public "
            "TLS edge (e.g. grpc+tls://qiita.example.com:443); grpc://<host>:50051 "
            "is the direct/on-host form and is not reachable off-host."
        ),
    )
    p_export.add_argument(
        "--compress",
        action="store_true",
        help=(
            "Ask the data plane to zstd-compress the DoGet stream. Off by"
            " default because compression costs more time than it saves on a"
            " fast link (break-even is around 4 Gbit/s), so it is a loss"
            " on-host and a large win over the TLS edge from off-site. Output"
            " files are identical either way."
        ),
    )
    p_export.add_argument(
        "--retry-seconds",
        type=_retry_seconds_arg,
        default=DEFAULT_EXPORT_RETRY_SECONDS,
        dest="retry_seconds",
        help=(
            "How long to keep retrying a prep_sample whose export failed because"
            " the data plane or the control plane was unreachable (a restart,"
            " e.g. a deploy), starting from its first failure. The prep_sample is"
            " exported again from the start; 0 disables the retry."
            f" Default {DEFAULT_EXPORT_RETRY_SECONDS:g}."
        ),
    )
    p_export.set_defaults(handler=_handle_masked_read_export)

    p_readiness = sub.add_parser(
        "compute-readiness",
        help=(
            "Exercise the path qiita-job needs and report per-check status."
            " Local checks (JWT, CP /healthz, SLURM_NATIVE_PYTHON on host)"
            " plus an optional SLURM probe-job."
        ),
    )
    p_readiness.add_argument(
        "--orchestrator-venv",
        type=Path,
        default=_DEFAULT_ORCHESTRATOR_VENV,
        help=(
            "Path to the orchestrator's venv; the wrapper invokes"
            f" `<venv>/bin/python -m qiita_compute_orchestrator.cli.compute_readiness`."
            f" Default: {_DEFAULT_ORCHESTRATOR_VENV} (set $QIITA_ORCHESTRATOR_VENV to"
            " change the default without this flag)"
        ),
    )
    p_readiness.add_argument(
        "--no-slurm-probe",
        action="store_true",
        dest="no_slurm_probe",
        help="Skip the SLURM submit phase; run local checks only.",
    )
    p_readiness.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Emit JSON instead of the human-readable report.",
    )
    p_readiness.add_argument(
        "--probe-timeout-seconds",
        type=float,
        default=None,
        help=(
            "Override the orchestrator-side wait for the SLURM probe-job"
            " (the probe itself also has a SLURM time_limit). Default: rely"
            " on the orchestrator-side default."
        ),
    )
    p_readiness.set_defaults(handler=_handle_compute_readiness)

    add_check_stored_preflights_parser(sub)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    _common.validate_base_url(args, parser)
    return args.handler(args, parser)


async def _backfill_host_taxon_id(database_url: str, *, execute: bool) -> tuple[BackfillPlan, int]:
    """Plan the host_taxon_id backfill and, when `execute`, apply it.

    Returns `(plan, written)`. `written` is 0 on a dry run — the plan is computed
    the same way either way, so the report an operator reads before writing is
    the report of exactly what will be written.
    """
    pool = await open_admin_pool(database_url)
    try:
        plan = await plan_backfill(pool)
        if not execute:
            return plan, 0
        written = await apply_backfill(pool, plan.writable(), principal_idx=SYSTEM_PRINCIPAL_IDX)
        return plan, written
    finally:
        await pool.close()


@requires_database_url
def _handle_backfill_host_taxon_id(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    try:
        plan, written = asyncio.run(_backfill_host_taxon_id(database_url, execute=args.execute))
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    by_source = Counter(a.source for a in plan.assignments)
    unresolved = plan.unresolved()

    scan = plan.control_scan
    print(f"already populated (skipped)          : {plan.already_populated}")
    print(f"no taxon_id at all (not backfillable): {plan.no_taxon}")
    print(f"candidates                           : {len(plan.assignments)}")
    print(f"  control -> missing: control sample : {by_source[HostTaxonSource.CONTROL]}")
    print(f"  taxon   -> host term               : {by_source[HostTaxonSource.TAXON]}")
    print(f"  taxon   -> no host (left absent)   : {by_source[HostTaxonSource.NO_HOST]}")
    print(f"  UNRESOLVED (written not provided)  : {len(unresolved)}")

    if unresolved and args.show_unresolved:
        # An unresolved sample is a curation item, so name what it is rather than
        # just counting it — the taxon it carries is the thing to fix.
        print("\nunresolved biosamples (written 'not provided'; these abort at submit):")
        by_taxon = Counter((a.sample_taxon_term_id, a.sample_taxon_label) for a in unresolved)
        for (term_id, label), n in by_taxon.most_common():
            # NOT the same as plan.no_taxon: these biosamples HAVE a taxon_id row,
            # it just carries no terminology term (a missing-reason, or a legacy
            # free-text value from before the field was terminology-typed).
            shown = "taxon row present, no term" if term_id is None else f"{term_id} ({label})"
            print(f"  {n:>6}  {shown}")
        print("\n  example biosample_idx:")
        for a in unresolved[: args.show_unresolved]:
            print(f"    {a.biosample_idx}")

    if scan.unreadable_pools:
        print(
            f"\nWARNING: {len(scan.unreadable_pools)} pool pre-flight(s) could not be read:"
            f" {scan.unreadable_pools}."
            " Their blanks are NOT recognized as controls and are handled as ordinary biosamples."
        )
    if scan.controls_without_accession:
        print(
            f"\nWARNING: {scan.controls_without_accession} control(s) carry no biosample"
            " accession, so they cannot be matched and are handled as ordinary biosamples."
        )

    if args.execute:
        print(f"\nwrote {written} host_taxon_id metadata row(s)")
    else:
        n = len(plan.writable())
        print(f"\nDRY RUN — nothing written. Pass --execute to write {n} row(s).")
    return 0


async def _backfill_mask_adapter_hash(
    database_url: str,
    *,
    reference_idx: int,
    mask_idxs: list[int] | None,
    attribute_all: bool,
    execute: bool,
    report: Callable[[RekeyPlan], None],
) -> tuple[RekeyPlan, int]:
    """Plan the adapter-hash re-key and, when `execute`, apply it.

    Returns `(plan, written)`. `written` is 0 on a dry run and on a blocked plan.
    The plan carries every value the write uses, including the collision check, so
    the report an operator reads before writing is the report of exactly what will
    be written.
    """
    pool = await open_admin_pool(database_url)
    try:
        plan = await plan_rekey(
            pool,
            reference_idx=reference_idx,
            mask_idxs=mask_idxs,
            attribute_all=attribute_all,
        )
        # Print before applying: apply_rekey raises on a blocked plan, and the
        # rows it is refusing over are exactly what the operator needs to see.
        report(plan)
        if not execute or plan.blocked():
            return plan, 0
        return plan, await apply_rekey(pool, plan)
    finally:
        await pool.close()


@requires_database_url
def _handle_backfill_mask_adapter_hash(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    reference_idx = args.reference_idx
    if reference_idx is None:
        # Same parse the CP settings loader applies to this var, so a
        # present-but-invalid value fails the same way here as at boot rather
        # than raising a bare ValueError traceback.
        try:
            reference_idx = _parse_optional_positive_int_env("QIITA_DEFAULT_ADAPTER_REFERENCE_IDX")
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        if reference_idx is None:
            print(
                "error: no --reference-idx and QIITA_DEFAULT_ADAPTER_REFERENCE_IDX not set",
                file=sys.stderr,
            )
            return 2

    def report(plan: RekeyPlan) -> None:
        in_scope = (
            len(plan.writable()) + len(plan.collided) + sum(map(len, plan.unattributable.values()))
        )
        print(f"adapter reference                  : {plan.reference_idx}")
        print(f"current adapter_set_hash           : {plan.current_hash}")
        if args.mask_idxs is not None:
            # A named row that is already stamped, or carries no adapter set, is
            # out of scope — say so rather than letting it vanish from the counts.
            print(f"named / in scope                   : {len(args.mask_idxs)} / {in_scope}")
        print(f"already current (stamp scheme only): {len(plan.stamp_only)}")
        print(f"legacy hash -> re-key              : {len(plan.convertible)}")
        print(f"unattributable (left unwritten)    : {sum(map(len, plan.unattributable.values()))}")
        print(f"collided (left unwritten)          : {len(plan.collided)}")

        for stored, mask_idxs in plan.unattributable.items():
            # Name the hash and the masks on it: attributing these needs the
            # adapter bytes that produced them — an operator decision, not a
            # default. `--mask-idx … --attribute-all` is how that decision is
            # stated.
            print(f"\n  stored adapter_set_hash {stored}")
            print(f"    mask_idx: {mask_idxs}")

        if plan.collided:
            print(
                f"\n  {len(plan.collided)} row(s) would land on a params_hash another row"
                f" holds, or on the same one as a sibling here: {plan.collided}."
                " Two mask_idx values would describe one config; merging them means"
                " repointing qiita.mask_sample and qiita.work_ticket off one of them."
            )

    try:
        plan, written = asyncio.run(
            _backfill_mask_adapter_hash(
                database_url,
                reference_idx=reference_idx,
                mask_idxs=args.mask_idxs,
                attribute_all=args.attribute_all,
                execute=args.execute,
                report=report,
            )
        )
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if plan.blocked():
        # Exit non-zero so a wrapping script sees the gate DEPLOY_CHECKLIST.md
        # turns this report into; `apply_rekey` refuses in this state too.
        print(
            "\nerror: nothing written — resolve the rows above first."
            " An unattributable hash means more than one adapter set is stored"
            " fleet-wide, which also puts the convertible attribution in doubt.",
            file=sys.stderr,
        )
        return 1

    if args.execute:
        skipped = len(plan.writable()) - written
        print(
            f"\nwrote {written} mask_definition row(s); skipped {skipped} re-keyed since"
            " the plan read them"
        )
    else:
        print(
            f"\nDRY RUN — nothing written. Pass --execute to write {len(plan.writable())} row(s)."
        )
    return 0


# How many runs the assembly-genome report names among those it skips as ENA-flagged.
_SKIPPED_FLAGGED_RUNS_NAMED = 10


async def _backfill_assembly_genome(
    database_url: str, *, execute: bool
) -> tuple[GenomeBackfillPlan, int]:
    """Plan, report, and (with `execute`) apply the assembly-genome backfill.

    Returns `(plan, stamped)`; `stamped` is 0 on a dry run. Unlike the mask re-key
    there is no blocked state: a subject's identity is a hash of its own columns, so
    every un-minted subject is writable and there is nothing to attribute.
    """
    pool = await open_admin_pool(database_url)
    try:
        plan = await plan_assembly_genome_backfill(pool)
        if not execute:
            return plan, 0
        return plan, await apply_assembly_genome_backfill(pool, plan)
    finally:
        await pool.close()


@requires_database_url
def _handle_backfill_assembly_genome(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    try:
        plan, stamped = asyncio.run(_backfill_assembly_genome(database_url, execute=args.execute))
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    print(f"subjects without a genome : {plan.genomes_to_mint}")
    print(f"rows they cover           : {plan.rows_to_stamp}")
    print(f"rows already stamped      : {plan.already_stamped_rows}")
    print(f"rows skipped, ENA-flagged : {plan.skipped_flagged_rows}")
    for s in plan.skipped_flagged[:_SKIPPED_FLAGGED_RUNS_NAMED]:
        print(f"  ({s.prep_sample_idx}, {s.processing_idx}): {s.rows} row(s)")
    if len(plan.skipped_flagged) > _SKIPPED_FLAGGED_RUNS_NAMED:
        print(f"  … and {len(plan.skipped_flagged) - _SKIPPED_FLAGGED_RUNS_NAMED} more run(s)")

    if not plan.subjects:
        if plan.skipped_flagged:
            print(
                "\nnothing to mint — every assembly_membership row without a genome_idx"
                " belongs to an ENA-flagged sequenced_sample, which this backfill skips."
            )
        else:
            # No subjects and no skipped runs: the completeness signal (`plan_backfill`).
            print("\nnothing to do — every assembly_membership row carries a genome_idx.")
        return 0

    if args.execute:
        print(f"\nminted {plan.genomes_to_mint} genome(s), stamped {stamped} row(s)")
    else:
        print(
            f"\nDRY RUN — nothing written. Pass --execute to mint"
            f" {plan.genomes_to_mint} genome(s) and stamp {plan.rows_to_stamp} row(s)."
        )
    return 0


async def _backfill_syndna_read_count(
    database_url: str, *, ticket_root: Path, execute: bool
) -> tuple[SyndnaBackfillPlan, int]:
    """Plan, report, and (with `execute`) apply the SynDNA read-count backfill.
    Returns `(plan, written)`; `written` is 0 on a dry run."""
    pool = await open_admin_pool(database_url)
    try:
        plan = await plan_syndna_backfill(pool, ticket_root=ticket_root)
        if not execute:
            return plan, 0
        return plan, await apply_syndna_backfill(pool, plan)
    finally:
        await pool.close()


@requires_database_url
def _handle_backfill_syndna_read_count(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    scratch = os.environ.get("PATH_SCRATCH")
    if not scratch or not Path(scratch).is_absolute():
        print("error: PATH_SCRATCH must be set to an absolute path", file=sys.stderr)
        return 2

    try:
        plan, written = asyncio.run(
            _backfill_syndna_read_count(
                database_url,
                ticket_root=Path(scratch) / WORK_TICKET_SUBDIR,
                execute=args.execute,
            )
        )
    except (RuntimeError, ValueError, FileNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    writable, residue = plan.writable(), plan.residue()
    print(f"uncounted prep_samples : {len(plan.pairs)}")
    print(f"with a file           : {len(writable)}")
    print(f"without one           : {len(residue)}")
    for pair in residue:
        print(f"  mask {pair.mask_idx} prep_sample {pair.prep_sample_idx}: {pair.reason}")

    if not plan.pairs:
        print("\nnothing to do — every completed SynDNA-masked prep_sample has counts.")
        return 0

    if args.execute:
        print(f"\nwrote counts for {written} prep_sample(s)")
    else:
        print(
            f"\nDRY RUN — nothing written. Pass --execute to write counts for"
            f" {len(writable)} prep_sample(s)."
        )
    return 0


_EXIT_LOCK_HELD = 3


def _days_ago(value: str) -> datetime:
    try:
        days = int(value)
        if days >= 1:
            return datetime.now(UTC) - timedelta(days=days)
    except ValueError, OverflowError:
        pass
    raise argparse.ArgumentTypeError(f"{value!r} must be a positive whole number of days")


def _gib(n: int) -> str:
    return f"{n / 2**30:.2f} GiB"


async def _scratch_reclaim(
    database_url: str,
    *,
    ticket_root: Path,
    cutoff: datetime,
    action_id: str | None,
    execute: bool,
    include_orphans: bool,
):
    pool = await open_admin_pool(database_url)
    try:
        if not execute:
            return await plan_reclaim(
                pool, ticket_root=ticket_root, cutoff=cutoff, action_id=action_id
            ), None
        async with reclaim_lock(pool):
            plan = await plan_reclaim(
                pool, ticket_root=ticket_root, cutoff=cutoff, action_id=action_id
            )
            return plan, await apply_reclaim(pool, plan, include_orphans=include_orphans)
    finally:
        await pool.close()


@requires_database_url
def _handle_scratch_reclaim(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    scratch = os.environ.get("PATH_SCRATCH")
    if not scratch or not Path(scratch).is_absolute():
        print("error: PATH_SCRATCH must be set to an absolute path", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED

    try:
        plan, result = asyncio.run(
            _scratch_reclaim(
                database_url,
                ticket_root=Path(scratch) / WORK_TICKET_SUBDIR,
                cutoff=args.older_than,
                action_id=args.action_id,
                execute=args.execute,
                include_orphans=args.include_orphans,
            )
        )
    except ReclaimLockHeld as exc:
        print(f"error: {exc}", file=sys.stderr)
        return _EXIT_LOCK_HELD
    except (RuntimeError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    groups: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0, 0])
    for t in plan.tickets:
        g = groups[(t.action_id, t.state)]
        g[0] += 1
        g[1] += t.usage.total_bytes
        g[2] += t.usage.reclaimable_bytes
        g[3] += t.usage.log_bytes
        g[4] += t.usage.uncompressed_log_bytes
        g[5] += t.usage.kept_inodes
    print(
        "action_id / state: tickets, total, reclaimable, logs kept,"
        " logs to compress, inodes left behind"
    )
    for (action_id, state), (n, total, freeable, logs, plain, left) in sorted(groups.items()):
        print(
            f"  {action_id} {state}: {n}, {_gib(total)}, {_gib(freeable)}, {_gib(logs)},"
            f" {_gib(plain)}, {left}"
        )
    print(f"eligible tickets : {len(plan.tickets)}")
    for t in plan.tickets:
        if t.error:
            print(f"  ticket {t.work_ticket_idx}: {t.error}")
    print(f"skipped (a backfill still needs them): {len(plan.backfill_skipped)}")
    for idx in plan.backfill_skipped:
        print(f"  ticket {idx}")
    print(f"orphan workspaces: {len(plan.orphans)}")
    for o in plan.orphans:
        print(
            f"  ticket/{o.work_ticket_idx}: {_gib(o.usage.total_bytes)},"
            f" {o.usage.inodes} inodes{f' ({o.error})' if o.error else ''}"
        )

    if result is None:
        print("\nDRY RUN — nothing deleted. Pass --execute to reclaim.")
        return 0
    freed = sum(t.usage.reclaimable_bytes for t in result.reclaimed)
    print(f"\nreclaimed {len(result.reclaimed)} workspace(s), {_gib(freed)}")
    for idx, reason in result.skipped:
        print(f"  skipped ticket {idx}: {reason}")
    for idx, reason in result.failures:
        print(f"  FAILED ticket {idx}: {reason}", file=sys.stderr)
    return 1 if result.failures else 0


__all__ = [
    "_DEFAULT_ORCHESTRATOR_VENV",
    "_FAILURE_STAGES_REJECTING_STEP_NAME",
    "_FAILURE_STAGES_REQUIRING_STEP_NAME",
    "_FAILURE_STAGE_CHOICES",
    "_FORCE_FAIL_ELIGIBLE_STATES",
    "_OWNER_ID_BASE_COLUMNS",
    "_OWNER_ID_POOL_COLUMNS",
    "_READ_MASKED_COLUMNS",
    "_SAFE_ACCESSION",
    "_VALID_ROLE_VALUES",
    "_build_parser",
    "_commit_partials",
    "add_admin_exclusion_subparsers",
    "_export_stem",
    "_force_fail_ticket",
    "_backfill_assembly_genome",
    "_backfill_host_taxon_id",
    "_backfill_mask_adapter_hash",
    "_parquet_row_count",
    "_peek_paired",
    "_nonblank_reason",
    "_principal_set_role",
    "_set_system_role",
    "_sync_actions",
    "_token_revoke_all",
    "_validate_force_fail_args",
    "_write_masked_sample",
    "_write_owner_biosample_id_tsv",
    "main",
]

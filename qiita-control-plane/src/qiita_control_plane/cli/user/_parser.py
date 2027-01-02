"""qiita user CLI — argparse parser construction."""

import argparse
from pathlib import Path

from qiita_common.actions import GOLAY_INDEX_READS_NOT_RC_FLAG
from qiita_common.amplicon_constants import SORTMERNA_REFERENCE_PARAMETER
from qiita_common.analytic import (
    CIRCULAR_MIN_COVERAGE,
    CIRCULAR_MIN_IDENTITY,
    DEFAULT_MAX_CONTAMINATION,
    DEFAULT_MIN_COMPLETENESS,
    CoverageScope,
)
from qiita_common.api_paths import (
    PATH_BIOSAMPLE_BY_IDX,
    PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD,
    PATH_BIOSAMPLE_FIELD_EXCEPTION,
    PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX,
    PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT,
    PATH_BIOSAMPLE_GLOBAL_FIELD_TERM,
    PATH_BIOSAMPLE_LIST_BY_STUDY,
    PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD,
    PATH_BIOSAMPLE_PREFIX,
    PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    PATH_BIOSAMPLE_STUDY_LINK,
    PATH_BIOSAMPLE_STUDY_LIST,
    PATH_MISSING_VALUE_REASON_PREFIX,
    PATH_MISSING_VALUE_REASON_ROOT,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    PATH_PREP_SAMPLE_PREFIX,
    PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
    PATH_PREP_SAMPLE_STUDY_LIST,
    PATH_SEQUENCED_SAMPLE_BY_IDX,
    PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION,
    PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL,
    PATH_SEQUENCED_SAMPLE_PREFIX,
    PATH_SEQUENCING_RUN_BY_IDX,
    PATH_SEQUENCING_RUN_PREFIX,
    PATH_STUDY_ACCESS,
    PATH_STUDY_ACCESS_BY_PRINCIPAL,
    PATH_STUDY_BY_IDX,
    PATH_STUDY_PREFIX,
    PATH_STUDY_TRADITIONAL_KNOWLEDGE,
)
from qiita_common.auth_constants import TRADITIONAL_KNOWLEDGE_ANSWER_FLAG, TokenOrigin
from qiita_common.insdc_accession import RUN_ACCESSION_FORM
from qiita_common.models import (
    ANSWERED_TRADITIONAL_KNOWLEDGE,
    BIOSAMPLE_ATTRIBUTE_FIELDS,
    BIOSAMPLE_EXPORT_PREFIX,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE,
    EXPORT_ENTITY_ID,
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    INCLUDE_DEPRECATED_FLAG,
    INCLUDE_DEPRECATED_UPSTREAM_FLAG,
    LEGACY_IDX_RESERVED_CEILING,
    MINIMAP2_HOST_PRESETS,
    PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE,
    REDRIVABLE_WORK_TICKET_STATES,
    STORABLE_ACCESS_TIERS,
    STUDY_EXPORT_PREFIX,
    BiosamplePatchRequest,
    BiosampleStudyFieldCreateRequest,
    FailureType,
    FieldDataType,
    Platform,
    PrepSampleStudyFieldCreateRequest,
    ProcessingStatus,
    SampleMetadataWriteByUniqueFieldRequest,
    SampleUniqueFieldRef,
    SequencedSamplePatchRequest,
    StudyAccessGrant,
    StudyAccessTierUpdate,
    StudyPatchRequest,
    Tier,
    TraditionalKnowledgeUpdate,
    UiColorScheme,
    UiDensity,
    UiLanguage,
    WorkTicketState,
)
from qiita_common.models.ena_import import (
    ENA_IMPORT_BATCH_LIST_DEFAULT_LIMIT,
    ENA_IMPORT_BATCH_LIST_MAX_LIMIT,
)
from qiita_common.models.work_ticket import (
    WORK_TICKET_LIST_DEFAULT_LIMIT,
    WORK_TICKET_LIST_MAX_LIMIT,
)
from qiita_common.placement_constants import DEFAULT_CAP_FRACTION
from qiita_common.sylph_constants import SYLPH_REFERENCE_PARAMETER
from qiita_common.work_ticket_constants import (
    FORCE_RESUBMIT_EXPLANATION,
)

from ...fanout_dispatch import DEFAULT_FANOUT_MAX_INFLIGHT
from .. import _common
from .._host_contig_flag import add_user_host_contig_flag_subparsers
from .._host_filter_profile import add_user_host_filter_profile_subparsers
from .._reference_derivation import add_user_reference_derivation_subparsers
from .._reference_exclusion import add_user_exclusion_subparsers
from .._reference_handle import add_reference_argument
from .._watch import DEFAULT_POLL_INTERVAL_SECONDS, DEFAULT_POLL_TIMEOUT_SECONDS
from ._helpers import (
    _OUTPUT_FLAG,
    _UNSET,
    GLOBAL_FIELD_INTERNAL_NAME_DEST,
    _cap_fraction_arg,
    _global_field_name_arg,
    _handle_patch,
    _handle_read,
    _handle_study_scoped_call,
    _lane_arg,
    _non_negative_seconds_arg,
    _positive_seconds_arg,
    _proportion_arg,
    _proportion_or_none_arg,
)
from .action import _handle_action_list
from .alignment import _handle_alignment_cohort, _handle_alignment_list
from .amplicon import _handle_submit_golay_demux
from .assembly import DEFAULT_EXPORT_KINDS, EXPORT_KINDS, _handle_assembly_export
from .auth import (
    _handle_login,
    _handle_profile_set,
    _handle_token_revoke_all,
    _handle_whoami,
)
from .biosample import (
    _APPROVAL_CODE_FLAG,
    _BIOSAMPLE_KEY_CHOICES,
    _BULK_CREATE_OUTPUT_FIELDS,
    _KEY_FLAG,
    _LOOKUP_RETURN_KEY_BY_CHOICE,
    _OWNER_BIOSAMPLE_ID_FIELD_NAME_FLAG,
    _RETURN_KEY_FLAG,
    _TSV_FILE_FLAG,
    _UNIQUE_FIELD_NAME_FLAG,
    PREP_SAMPLE_LINK_COLUMN,
    _handle_biosample_bulk_create,
    _handle_biosample_bulk_link,
    _handle_biosample_create,
    _handle_biosample_lookup,
    _handle_biosample_retire,
    _handle_prep_sample_bulk_link,
)
from .ena_import import (
    _handle_ena_import_list,
    _handle_ena_import_status,
    _handle_submit_ena_import,
)
from .feature_table import DEFAULT_TABLE_FORMAT, TABLE_FORMATS, _handle_feature_table_build
from .field_exception import _handle_field_exception_clear, _handle_field_exception_set
from .mask import (
    DEFAULT_FEATURE_NAME_SOURCE,
    DEFAULT_SYNDNA_TABLE_FORMAT,
    FEATURE_NAME_SOURCES,
    SYNDNA_TABLE_FORMATS,
    _handle_mask_list,
    _handle_mask_samples,
    _handle_mask_show,
    _handle_mask_syndna_read_count,
)
from .mask_export import (
    DEFAULT_EXPORT_RETRY_SECONDS,
    _handle_mask_export,
    _retry_seconds_arg,
)
from .pacbio import _handle_submit_pacbio_ingest
from .pool import (
    _handle_delete_sequenced_pool,
    _handle_pool_completion,
    _handle_submit_align_pool,
    _handle_submit_bcl_convert,
    _handle_submit_block_mask_pool,
    _handle_submit_host_filter_pool,
)
from .processing import (
    _handle_processing_list,
    _handle_processing_samples,
    _handle_processing_show,
)
from .reads import _handle_submit_reads
from .reference import (
    _EXPORT_FORMATS,
    _handle_reference_genome_export,
    _handle_reference_list,
    _handle_reference_load,
)
from .sequencing import (
    _LEGACY_CSV_ARG,
    _PREFLIGHT_ARG,
    _PROJECT_STUDY_EXPORT_ID_FLAG,
    _handle_prep_protocol_list,
    _handle_prep_sample_retire,
    _handle_run_preflight_convert_legacy,
    _handle_run_preflight_presubmit,
    _handle_run_preflight_update_lane,
    _handle_sequenced_pool_create,
    _handle_sequenced_pool_list,
    _handle_sequenced_sample_create,
    _handle_sequencing_run_create,
    _handle_sequencing_run_lookup,
)
from .stored_feature_table import (
    SELECT_KEY_CHOICES,
    SELECT_METHOD_CHOICES,
    SELECT_VALUE_CHOICES,
    SELECT_VALUE_HELP,
    _handle_feature_table_select,
)
from .study import (
    _handle_study_create,
    _handle_study_delete,
    _handle_study_get,
    _handle_study_list,
)
from .terms import _handle_terms_accept, _handle_terms_show
from .ticket import (
    _handle_ticket_dismiss,
    _handle_ticket_list,
    _handle_ticket_logs,
    _handle_ticket_redrive,
    _handle_ticket_run,
    _handle_ticket_status,
    _handle_ticket_steps,
    _handle_ticket_submit,
    _handle_ticket_summary,
)

# The CLI help's label for UiColorScheme.UNSET; the web interface keeps its
# own translated copy.
UI_COLOR_SCHEME_UNSET_LABEL = "Match my device"


def _add_global_internal_names_arg(
    subparser: argparse.ArgumentParser, *, keys: str = "--metadata KEYs"
) -> None:
    """Declare the opt-in that reinterprets metadata keys for global fields;
    `keys` names where the subcommand takes those keys from, for the help."""
    subparser.add_argument(
        "--global-internal-names",
        action="store_const",
        const=True,
        default=None,
        help=(
            f"Interpret {keys} for global fields as their internal_name"
            " rather than display_name (local fields stay display-name-keyed)"
        ),
    )


def _add_study_arg(subparser: argparse.ArgumentParser) -> None:
    """Declare the required choice of how the subcommand names its study."""
    study_group = subparser.add_mutually_exclusive_group(required=True)
    study_group.add_argument(
        _common.STUDY_EXPORT_ID_FLAG,
        help="the study's export_entity_id (preferred); resolved to its study_idx",
    )
    study_group.add_argument("--study-idx", type=int)


def _add_follow_on_args(subparser: argparse.ArgumentParser) -> None:
    """Declare the flags that chain a follow-on ticket (`_follow_on_from_args`)."""
    group = subparser.add_argument_group(
        "follow-on",
        "Chain a second ticket: once this one completes, the control plane submits"
        " the named action as you, on the same target (for submit-golay-demux, the"
        " same pool), without --force. It is checked against that action when this"
        " ticket is submitted, so a bad context is refused then rather than at"
        " completion.",
    )
    group.add_argument("--then-action-id", help="action_id of the follow-on ticket")
    group.add_argument("--then-action-version", help="action_version of the follow-on ticket")
    group.add_argument(
        "--then-context-json",
        help=(
            "the follow-on's action context as a JSON object (default {}). Name a"
            ' reference as \'{"sortmerna_reference": {"name": N, "version": V}}\';'
            " the CLI sends it as sortmerna_reference_idx, the key that the action takes."
        ),
    )


def _add_sequenced_pool_idx_flag(subparser: argparse.ArgumentParser) -> None:
    """Declare --sequenced-pool-idx on a command that creates a pool."""
    subparser.add_argument(
        "--sequenced-pool-idx",
        type=int,
        default=None,
        help=(
            "Create (or reuse) the pool at this explicit idx, in the band reserved"
            f" below {LEGACY_IDX_RESERVED_CEILING} for preps carried over from legacy"
            " Qiita. system_admin only. Omitted: a new pool's idx is minted."
        ),
    )


def _add_unique_field_args(subparser: argparse.ArgumentParser) -> None:
    """Declare the flags that name one biosample by a unique-in-study field."""
    _add_study_arg(subparser)
    subparser.add_argument(
        "--unique-field-display-name",
        required=True,
        help=(
            "display_name of the study-local field that identifies the biosample;"
            " it must declare unique_in_study"
        ),
    )
    subparser.add_argument(
        "--unique-field-value",
        required=True,
        help="the value that field carries on the wanted biosample",
    )


def _add_study_field_create_args(
    subparser: argparse.ArgumentParser,
    *,
    entity_noun: str,
    global_field_path: str,
    global_field_idx_key: str,
) -> None:
    """Declare the flags every study-local field create subcommand takes.

    `entity_noun` names the entity in the link flags and in help text.
    `global_field_idx_key` is the request model's alias for the global-field
    link, and the idx link flag's dest, so the parsed namespace feeds body
    construction directly. `global_field_path` is the route that lists the
    entity's global fields.
    """
    _add_study_arg(subparser)
    subparser.add_argument(
        "--display-name",
        required=True,
        help="the field's display_name (unique within the study)",
    )
    subparser.add_argument("--description")
    hyphenated = entity_noun.replace("_", "-")
    link_group = subparser.add_mutually_exclusive_group()
    link_group.add_argument(
        f"--{hyphenated}-global-field-idx",
        dest=global_field_idx_key,
        type=int,
        help=(
            f"link the new field to this existing {entity_noun}_global_field;"
            " omit both link flags for a purely-local field (then --data-type is required)"
        ),
    )
    internal_name_flag = f"--{hyphenated}-global-field-internal-name"
    link_group.add_argument(
        internal_name_flag,
        dest=GLOBAL_FIELD_INTERNAL_NAME_DEST,
        help=f"link the new field to the {entity_noun}_global_field with this internal_name",
    )
    subparser.set_defaults(
        global_field_list_path=global_field_path,
        global_field_idx_key=global_field_idx_key,
        global_field_internal_name_flag=internal_name_flag,
    )
    subparser.add_argument(
        "--data-type",
        choices=tuple(d.value for d in FieldDataType),
        help="field data type; local-mode only",
    )
    subparser.add_argument(
        "--required",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="whether the field is required; local-mode only (defaults to false server-side)",
    )
    subparser.add_argument(
        "--terminology-idx",
        type=int,
        help="terminology idx; required iff --data-type is terminology (local-mode only)",
    )
    subparser.add_argument(
        "--tier-override",
        choices=tuple(t.value for t in Tier),
        help=(
            "the tier that the field's values require, in place of the study's default;"
            " local-mode only; needs admin on the study"
        ),
    )


def _add_list_studies_subcommand(
    entity_sub, *, entity_noun: str, read_path: str, readers: str = ""
) -> None:
    """Declare one entity's `list-studies` subcommand, which reads the studies
    that a single sample is linked to. `entity_noun` names the entity and its idx
    flag; `readers`, if given, is a clause saying which studies a caller sees.
    """
    hyphenated = entity_noun.replace("_", "-")
    p_list_studies = entity_sub.add_parser(
        "list-studies",
        help=(
            f"List the studies linked to a {hyphenated}, with their public IDs,"
            f" titles and accessions{readers}"
            f" (GET /{hyphenated}/{{idx}}/study/list)"
        ),
    )
    p_list_studies.add_argument(f"--{hyphenated}-idx", type=int, required=True)
    p_list_studies.set_defaults(
        handler=_handle_read,
        read_path=read_path,
        read_idx_arg=f"{entity_noun}_idx",
    )


def _add_field_list_subcommands(
    entity_sub,
    *,
    entity_noun: str,
    study_field_path: str,
    global_field_path: str,
    global_field_term_path: str,
    default_term_field: str | None,
) -> None:
    """Declare one entity's list-fields, list-global-fields and list-terms subcommands.

    `entity_noun` names the entity in help text. `default_term_field` is the
    internal_name `list-terms` reads when --field is omitted; None makes --field
    required.
    """
    hyphenated = entity_noun.replace("_", "-")

    p_list_fields = entity_sub.add_parser(
        "list-fields",
        help=f"List a study's {hyphenated} field definitions",
    )
    _add_study_arg(p_list_fields)
    p_list_fields.set_defaults(
        handler=_handle_read,
        read_path=study_field_path,
        read_idx_arg="study_idx",
    )

    p_list_global_fields = entity_sub.add_parser(
        "list-global-fields",
        help=f"List the global {hyphenated} field definitions",
    )
    p_list_global_fields.set_defaults(
        handler=_handle_read,
        read_path=global_field_path,
        read_idx_arg=None,
    )

    p_list_terms = entity_sub.add_parser(
        "list-terms",
        help=f"List the values a global {hyphenated} field accepts, for a field with a fixed list",
    )
    field_help = "the global field's internal name, as list-global-fields prints it"
    if default_term_field is not None:
        field_help += f" (default: {default_term_field})"
    p_list_terms.add_argument(
        "--field",
        dest="internal_name",
        type=_global_field_name_arg,
        required=default_term_field is None,
        default=default_term_field,
        help=field_help,
    )
    p_list_terms.set_defaults(
        handler=_handle_read,
        read_path=global_field_term_path,
        read_idx_arg="internal_name",
    )


def _add_field_exception_subcommands(
    entity_sub, *, entity_noun: str, field_noun: str, path: str
) -> None:
    """Declare one entity's `get-`, `set-` and `clear-field-exception`
    subcommands, over the field exception on one of its values of one study
    field. `entity_noun` names the entity and its idx flag, and `field_noun`
    the kind of study field that holds its metadata; `path` is the route's path
    under /study, its placeholders filled from the parsed args.
    """
    hyphenated = entity_noun.replace("_", "-")
    access = (
        "(needs admin on the study, and, on a field linked to a global field, admin on"
        " whichever study wrote the value; wet_lab_admin+ needs neither)"
    )

    def _add_target_args(subparser: argparse.ArgumentParser) -> None:
        _add_study_arg(subparser)
        subparser.add_argument(f"--{hyphenated}-idx", type=int, required=True)
        subparser.add_argument(
            "--study-field-idx",
            type=int,
            required=True,
            help=f"the idx of one of the study's {field_noun} fields",
        )

    p_get = entity_sub.add_parser(
        "get-field-exception",
        help=f"Read the field exception on a {hyphenated}'s value of one study field {access}",
    )
    _add_target_args(p_get)
    p_get.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="GET",
        study_call_path=path,
        study_call_model=None,
        study_call_kv_flags=(),
    )

    p_set = entity_sub.add_parser(
        "set-field-exception",
        help=(
            f"Restrict a {hyphenated}'s value of one study field to a tier above the"
            f" field's own {access}"
        ),
    )
    _add_target_args(p_set)
    p_set.add_argument(
        "--tier-override",
        choices=tuple(t.value for t in Tier),
        required=True,
        help="the tier that the value then requires; it must be above the field's own",
    )
    p_set.add_argument("--reason", required=True, help="why the value is restricted")
    p_set.add_argument(
        "--replace",
        action="store_true",
        help="replace a field exception already set; without it, set stops and shows it",
    )
    p_set.set_defaults(handler=_handle_field_exception_set, field_exception_path=path)

    p_clear = entity_sub.add_parser(
        "clear-field-exception",
        help=f"Remove the field exception on a {hyphenated}'s value of one study field {access}",
    )
    _add_target_args(p_clear)
    p_clear.set_defaults(handler=_handle_field_exception_clear, field_exception_path=path)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qiita", description="Qiita end-user CLI")
    _common.add_base_url_arg(parser)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_login = sub.add_parser(
        "login",
        help="AuthRocket LoginRocket Web flow with localhost loopback",
    )
    _common.add_token_file_arg(p_login)
    p_login.set_defaults(handler=_handle_login)

    p_whoami = sub.add_parser("whoami", help="Print the authenticated principal")
    p_whoami.set_defaults(handler=_handle_whoami)

    p_profile = sub.add_parser("profile", help="User profile operations")
    p_profile_sub = p_profile.add_subparsers(dest="profile_cmd", required=True)
    p_profile_set = p_profile_sub.add_parser(
        "set",
        help=(
            "Update affiliation / address / phone / orcid / mail prefs / the web"
            " interface's Settings (PATCH /user/me)"
        ),
    )
    # All optional; argparse default None lets main() prune unset fields out
    # of the JSON body, matching the server's exclude_unset semantics.
    p_profile_set.add_argument("--affiliation")
    p_profile_set.add_argument("--address")
    p_profile_set.add_argument("--phone")
    p_profile_set.add_argument(
        "--orcid",
        help="ORCID iD (format NNNN-NNNN-NNNN-NNNX); server-side regex enforces shape",
    )
    p_profile_set.add_argument(
        "--receive-processing-emails",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Opt in (--receive-processing-emails) or out"
            " (--no-receive-processing-emails); omit to leave the current"
            " value unchanged"
        ),
    )
    # The dests are the UserUpdate field names, which _build_body reads.
    for flag, dest, enum, unset_shown_as in (
        ("--language", "ui_language", UiLanguage, None),
        ("--color-scheme", "ui_color_scheme", UiColorScheme, UI_COLOR_SCHEME_UNSET_LABEL),
        ("--density", "ui_density", UiDensity, None),
    ):
        chosen = [v.value for v in enum if v is not enum.UNSET]
        p_profile_set.add_argument(
            flag,
            dest=dest,
            choices=[v.value for v in enum],
            metavar="{" + ",".join(chosen) + ",''}",
            help=(
                f"The {flag.removeprefix('--').replace('-', ' ')} from the web"
                " interface's Settings; '' clears it"
                + (f"; the web interface shows '' as {unset_shown_as!r}" if unset_shown_as else "")
                + "; setting any of --language, --color-scheme or --density also marks"
                " the profile so the web pages no longer copy in the Settings chosen"
                " before sign-in"
            ),
        )
    p_profile_set.add_argument(
        "--show-cli-commands",
        dest="ui_show_cli_commands",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Whether the web interface shows the CLI command under each view"
            " (--show-cli-commands) or not (--no-show-cli-commands), from the web"
            " interface's Settings; omit to leave the current value unchanged"
        ),
    )
    p_profile_set.set_defaults(handler=_handle_profile_set)

    p_token = sub.add_parser("token", help="Operations on your own API tokens")
    p_token_sub = p_token.add_subparsers(dest="token_cmd", required=True)
    p_token_revoke_all = p_token_sub.add_parser(
        "revoke-all",
        help="Revoke every one of your tokens of one origin: --origin browser signs you"
        " out of every browser session; --origin cli revokes the tokens `qiita login`"
        " saved and any minted by POST /auth/pat, the one this command uses"
        " included, so run `qiita login`"
        " again afterwards",
    )
    p_token_revoke_all.add_argument(
        "--origin",
        required=True,
        type=TokenOrigin,
        # A user holds no `service` token: service accounts are not users.
        choices=[TokenOrigin.CLI, TokenOrigin.BROWSER],
        help="Which tokens to revoke. cli: the tokens `qiita login` saved, and any"
        " minted by POST /auth/pat; browser: your web browser sessions, which signs"
        " you out of every browser",
    )
    p_token_revoke_all.set_defaults(handler=_handle_token_revoke_all)

    p_terms = sub.add_parser("terms", help="Qiita's terms of use")
    p_terms_sub = p_terms.add_subparsers(dest="terms_cmd", required=True)
    p_terms_show = p_terms_sub.add_parser(
        "show",
        help="Print the terms' link and version, their full text, the"
        " access-and-benefit-sharing statement that accepting them confirms, and the"
        " notice for data users (GET /api/v1/terms; no token)",
    )
    p_terms_show.set_defaults(handler=_handle_terms_show)
    p_terms_accept = p_terms_sub.add_parser(
        "accept",
        help="Accept the current terms of use, which confirms the access-and-benefit-sharing"
        " statement in them (POST /api/v1/terms/acceptance). Prints the terms' link and the"
        " statement first; running this command is the acceptance. Qiita refuses your"
        " other requests until you have accepted the current version",
    )
    p_terms_accept.set_defaults(handler=_handle_terms_accept)

    p_study = sub.add_parser("study", help="Study operations")
    p_study_sub = p_study.add_subparsers(dest="study_cmd", required=True)
    p_study_create = p_study_sub.add_parser(
        "create",
        help="Create a study, owned by the calling principal unless --owner-email (POST /study)",
    )
    p_study_create.add_argument("--title", required=True)
    p_study_create.add_argument(
        "--study-idx",
        type=int,
        help=(
            "Create the study at this study_idx, in the band below"
            f" {LEGACY_IDX_RESERVED_CEILING} reserved for studies carried over from"
            " legacy Qiita under their original id (system_admin only). Omit to"
            " mint one."
        ),
    )
    p_study_create.add_argument(
        "--owner-email",
        type=_common.lookup_email_arg,
        help=(
            "Create the study for this user instead of yourself. Requires a"
            " system_admin token carrying admin:user, for the admin principal"
            " lookup that resolves the email. The user must have logged in and"
            " completed their profile, and be neither disabled nor retired."
        ),
    )
    p_study_create.add_argument("--alias")
    p_study_create.add_argument("--description")
    p_study_create.add_argument("--abstract")
    p_study_create.add_argument("--funding")
    p_study_create.add_argument("--ena-study-accession")
    p_study_create.add_argument("--bioproject-accession")
    p_study_create.add_argument("--notes")
    p_study_create.add_argument(
        "--principal-investigator-idx",
        type=int,
        help="principal_idx of the PI; must already exist as a user-kind principal",
    )
    p_study_create.add_argument(
        "--default-tier",
        choices=tuple(t.value for t in Tier),
        help="Default study_access tier; server defaults to 'member' when unset",
    )
    p_study_create.add_argument(
        "--extra-metadata",
        help="Free-form JSON object stored as JSONB",
    )
    p_study_create.set_defaults(handler=_handle_study_create)

    study_by_idx_path = f"{PATH_STUDY_PREFIX}{PATH_STUDY_BY_IDX}"

    p_study_list = p_study_sub.add_parser(
        "list",
        help=(
            "List your own and shared studies, highest study_idx first (GET /study);"
            " with --public, the public studies as anyone reads them, no token needed"
            " (GET /study/public)"
        ),
    )
    p_study_list.add_argument(
        "--public",
        action="store_true",
        help=(
            "list the public studies (their public view: handle, title, alias,"
            " accessions), the same for every caller; sends no token, so it works"
            " without `qiita login`. Takes --limit, --all and --after-study-export-id,"
            " not --query, --min-tier or --after-study-idx"
        ),
    )
    p_study_list.add_argument(
        "--query",
        help=(
            "full-text search: title, alias and accessions; abstract, description and"
            " funding where you can read the public view or the full record; and notes"
            " where you can read the full record; whole English words"
        ),
    )
    p_study_list.add_argument(
        "--min-tier",
        choices=tuple(t.value for t in Tier),
        help=(
            "only studies where your own tier is at least this (default: viewer, i.e. your"
            " own and shared studies); public also lists public studies you have no grant"
            " on, and for wet_lab_admin+ every study"
        ),
    )
    p_study_list.add_argument("--limit", type=int, default=100, help="page size (max 500)")
    p_study_list.add_argument(
        "--after-study-idx", type=int, help="cursor: a page's next_after_study_idx"
    )
    p_study_list.add_argument(
        "--after-study-export-id",
        type=_common.study_handle_arg,
        metavar=_common.handle_metavar(STUDY_EXPORT_PREFIX),
        help="with --public, the cursor: a page's next_after",
    )
    p_study_list.add_argument(
        "--all", dest="all_pages", action="store_true", help="follow the cursor to the end"
    )
    p_study_list.set_defaults(handler=_handle_study_list)

    p_study_get = p_study_sub.add_parser(
        "get",
        help=(
            "Fetch a study: by --study-export-id through GET /study/handle/{handle},"
            " which needs no token (without one, a public study's public view); by"
            " --study-idx through GET /study/{study_idx}"
        ),
    )
    study_get_group = p_study_get.add_mutually_exclusive_group(required=True)
    study_get_group.add_argument(
        _common.STUDY_EXPORT_ID_FLAG,
        metavar=f"{STUDY_EXPORT_PREFIX}<n>|CLASSIC_ID",
        help=(
            f"the study's handle ({STUDY_EXPORT_PREFIX}<n>; preferred) or a classic study"
            " id; works without a token, giving a public study's public view"
        ),
    )
    study_get_group.add_argument("--study-idx", type=int)
    p_study_get.set_defaults(handler=_handle_study_get)

    p_study_patch = p_study_sub.add_parser(
        "patch",
        help="Update editable study fields (PATCH /study/{study_idx})",
    )
    _add_study_arg(p_study_patch)
    p_study_patch.add_argument("--title")
    p_study_patch.add_argument("--principal-investigator-idx", type=int)
    p_study_patch.add_argument("--alias")
    p_study_patch.add_argument("--description")
    p_study_patch.add_argument("--abstract")
    p_study_patch.add_argument("--funding")
    p_study_patch.add_argument("--ena-study-accession")
    p_study_patch.add_argument("--bioproject-accession")
    p_study_patch.add_argument("--notes")
    p_study_patch.add_argument("--extra-metadata", help="Free-form JSON object stored as JSONB")
    p_study_patch.set_defaults(
        handler=_handle_patch,
        patch_model=StudyPatchRequest,
        patch_path=study_by_idx_path,
        patch_idx_arg="study_idx",
        patch_json_fields=("extra_metadata",),
    )

    p_study_delete = p_study_sub.add_parser(
        "delete",
        help="Hard-delete a whole study and what only it holds (DELETE /study/{S}); admin only",
        description=(
            "Delete a study: every sequenced pool holding a prep_sample of its"
            " biosamples (as delete-sequenced-pool deletes one, including the DuckLake"
            " read and read_mask rows of its prep_samples and their staged read"
            " copies), every biosample linked to it, and the study's own rows. Other"
            " DuckLake tables keep their rows for the deleted prep_samples, as after"
            " delete-sequenced-pool. Its QS handle and its biosamples' QB handles are"
            " deleted with them. The parent sequencing runs are retained. Requires"
            " system_admin (study:delete). Refused, --force or not, when a biosample is"
            " also linked to another study, a pool also holds prep_samples of biosamples"
            " not linked to it,"
            " a prep_sample is in no pool, a child study names it, a"
            " submission attempt is recorded for the study or a biosample, an ENA import of"
            " it is still running, a work ticket on it or its pools is in flight, or a"
            " reference claims a genome assembled from one of its prep_samples."
            " Terminal work tickets, accessions, published prep_samples and"
            " sequenced_samples carrying an ENA accession block it unless --force is passed."
        ),
    )
    _add_study_arg(p_study_delete)
    p_study_delete.add_argument(
        "--force",
        action="store_true",
        help=(
            "Override the soft blocks: terminal work tickets, accessions on the study or"
            " its biosamples, and each pool's own soft blocks. Overrides none of the"
            " refusals listed above."
        ),
    )
    p_study_delete.set_defaults(handler=_handle_study_delete)

    grantable_tiers = tuple(t.value for t in Tier if t in STORABLE_ACCESS_TIERS)
    access_path = f"{PATH_STUDY_PREFIX}{PATH_STUDY_ACCESS}"
    access_by_principal_path = f"{PATH_STUDY_PREFIX}{PATH_STUDY_ACCESS_BY_PRINCIPAL}"
    p_study_access = p_study_sub.add_parser(
        "access",
        help="List, grant, change, and revoke who can access a study",
    )
    p_study_access_sub = p_study_access.add_subparsers(dest="study_access_cmd", required=True)

    p_access_list = p_study_access_sub.add_parser(
        "list",
        help="List everyone with access to a study and their tier (GET /study/{S}/access)",
    )
    _add_study_arg(p_access_list)
    p_access_list.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="GET",
        study_call_path=access_path,
        study_call_model=None,
        study_call_kv_flags=(),
    )

    p_access_grant = p_study_access_sub.add_parser(
        "grant",
        help="Give someone access to a study (POST /study/{S}/access)",
    )
    _add_study_arg(p_access_grant)
    p_access_grant.add_argument(
        "--email",
        required=True,
        help="the email on the person's Qiita account; they must have logged in once",
    )
    p_access_grant.add_argument(
        "--tier", dest="access_tier", required=True, choices=grantable_tiers
    )
    p_access_grant.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="POST",
        study_call_path=access_path,
        study_call_model=StudyAccessGrant,
        study_call_kv_flags=(),
    )

    p_access_set_tier = p_study_access_sub.add_parser(
        "set-tier",
        help="Change someone's tier on a study (PATCH /study/{S}/access/{P})",
    )
    _add_study_arg(p_access_set_tier)
    p_access_set_tier.add_argument(
        "--principal-idx",
        type=int,
        required=True,
        help="the person's principal_idx, as `qiita study access list` shows it",
    )
    p_access_set_tier.add_argument(
        "--tier", dest="access_tier", required=True, choices=grantable_tiers
    )
    p_access_set_tier.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="PATCH",
        study_call_path=access_by_principal_path,
        study_call_model=StudyAccessTierUpdate,
        study_call_kv_flags=(),
    )

    p_access_revoke = p_study_access_sub.add_parser(
        "revoke",
        help="Remove someone's access to a study (DELETE /study/{S}/access/{P})",
    )
    _add_study_arg(p_access_revoke)
    p_access_revoke.add_argument(
        "--principal-idx",
        type=int,
        required=True,
        help="the person's principal_idx, as `qiita study access list` shows it",
    )
    p_access_revoke.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="DELETE",
        study_call_path=access_by_principal_path,
        study_call_model=None,
        study_call_kv_flags=(),
    )

    p_study_tk = p_study_sub.add_parser(
        "traditional-knowledge",
        help="The study owner's answer to whether traditional knowledge was used",
    )
    p_study_tk_sub = p_study_tk.add_subparsers(dest="study_tk_cmd", required=True)
    p_study_tk_set = p_study_tk_sub.add_parser(
        "set",
        help="Answer whether traditional knowledge associated with the study's genetic"
        " resources was used (CBD Decision 16/2, paragraph 10(c)); the study's owner only."
        " Qiita records the answer and returns it in the study record, and an ENA"
        " deposit of the study requires an answer and the owner's acceptance of the"
        " current terms; Qiita does not deposit to ENA yet"
        " (PUT /study/{S}/traditional-knowledge)",
    )
    _add_study_arg(p_study_tk_set)
    p_study_tk_set.add_argument(
        TRADITIONAL_KNOWLEDGE_ANSWER_FLAG,
        required=True,
        choices=[a.value for a in ANSWERED_TRADITIONAL_KNOWLEDGE],
    )
    p_study_tk_set.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="PUT",
        study_call_path=f"{PATH_STUDY_PREFIX}{PATH_STUDY_TRADITIONAL_KNOWLEDGE}",
        study_call_model=TraditionalKnowledgeUpdate,
        study_call_kv_flags=(),
    )

    p_biosample = sub.add_parser("biosample", help="Biosample operations")
    p_biosample_sub = p_biosample.add_subparsers(dest="biosample_cmd", required=True)
    p_biosample_create = p_biosample_sub.add_parser(
        "create",
        help="Create a biosample on a study (POST /study/{S}/biosample)",
    )
    _add_study_arg(p_biosample_create)
    p_biosample_create.add_argument(
        "--owner-idx",
        type=int,
        help="principal_idx of the biosample's owner; defaults to the caller (resolved via whoami)",
    )
    p_biosample_create.add_argument(
        _OWNER_BIOSAMPLE_ID_FIELD_NAME_FLAG,
        required=True,
        help="display_name of the study's local field that carries the owner-biosample-id",
    )
    p_biosample_create.add_argument(
        "--owner-biosample-id-value",
        required=True,
        help="the owner-biosample-id value to record on this biosample",
    )
    p_biosample_create.add_argument(
        "--metadata",
        action="append",
        default=None,
        metavar="KEY=VALUE",
        help=(
            "Metadata entry; repeat for multiple. KEY is a biosample_global_field"
            " display_name; the route parses VALUE into the field's data type."
        ),
    )
    p_biosample_create.add_argument(
        "--metadata-checklist-name",
        help="Checklist name the biosample claims conformance to (e.g. ERC000015)",
    )
    p_biosample_create.add_argument(
        "--biosample-accession",
        help="External biosample accession (e.g. NCBI), if the biosample already has one",
    )
    p_biosample_create.add_argument(
        "--ena-sample-accession",
        help="ENA sample accession (ERS…), if the biosample already has one",
    )
    p_biosample_create.add_argument(
        "--matrix-tube-id",
        help="Matrix-tube identifier (digits only); validated server-side",
    )
    _add_global_internal_names_arg(p_biosample_create)
    p_biosample_create.set_defaults(handler=_handle_biosample_create)

    p_biosample_bulk_create = p_biosample_sub.add_parser(
        "bulk-create",
        help=(
            "Create one biosample per row of a TSV file on a study, in one all-or-nothing"
            " request (POST /study/{S}/biosample/bulk)"
        ),
    )
    _add_study_arg(p_biosample_bulk_create)
    p_biosample_bulk_create.add_argument(
        _TSV_FILE_FLAG,
        type=Path,
        required=True,
        help=(
            "tab-separated file with a header row, one biosample per row; columns named"
            f" {', '.join(BIOSAMPLE_ATTRIBUTE_FIELDS)} set those attributes, the"
            f" column that {_OWNER_BIOSAMPLE_ID_FIELD_NAME_FLAG} names sets the owner_biosample_id,"
            " and every other column is metadata keyed on its header; a column that names"
            " no field and has a value becomes a new study-local text field"
        ),
    )
    p_biosample_bulk_create.add_argument(
        _OWNER_BIOSAMPLE_ID_FIELD_NAME_FLAG,
        required=True,
        help=(
            "display_name of the study's local field that carries the owner_biosample_id;"
            " the file's column with this header holds each row's value. Ignoring case, it"
            f" cannot be {', '.join(_BULK_CREATE_OUTPUT_FIELDS)} (the output columns) or"
            f" {', '.join(BIOSAMPLE_ATTRIBUTE_FIELDS)} (the attribute columns);"
            " `qiita biosample create` accepts those names"
        ),
    )
    p_biosample_bulk_create.add_argument(
        "--owner-idx",
        type=int,
        help="principal_idx of the biosamples' owner; defaults to the caller (resolved via whoami)",
    )
    p_biosample_bulk_create.add_argument(
        _OUTPUT_FLAG,
        type=Path,
        required=True,
        help=(
            "TSV file to write the created biosamples' identifiers to, one row per biosample"
            " in the input file's row order; it must not exist, and is written only on success"
        ),
    )
    p_biosample_bulk_create.add_argument(
        _APPROVAL_CODE_FLAG,
        help=(
            "the code printed at the top of a run's report; rerun with it to approve the"
            " report and create the biosamples (if the report has changed since, nothing is"
            " created and a new report is printed)"
        ),
    )
    _add_global_internal_names_arg(p_biosample_bulk_create, keys="the TSV file's column headers")
    p_biosample_bulk_create.set_defaults(handler=_handle_biosample_bulk_create)

    p_biosample_lookup = p_biosample_sub.add_parser(
        "lookup",
        help=(
            "Resolve a TSV file's column of biosample identifiers, among a study's"
            " biosamples, to each one's export_entity_id or biosample_idx"
            " (POST /study/{S}/biosample/lookup)"
        ),
    )
    _add_study_arg(p_biosample_lookup)
    p_biosample_lookup.add_argument(
        _TSV_FILE_FLAG,
        type=Path,
        required=True,
        help=(
            f"tab-separated file with a header row; the column headed by the {_KEY_FLAG} or"
            f" {_UNIQUE_FIELD_NAME_FLAG} value holds one identifier per row, and every other"
            " column is ignored"
        ),
    )
    lookup_key_group = p_biosample_lookup.add_mutually_exclusive_group(required=True)
    lookup_key_group.add_argument(
        _KEY_FLAG,
        choices=_BIOSAMPLE_KEY_CHOICES,
        help="the identifier kind, which also heads its column",
    )
    lookup_key_group.add_argument(
        _UNIQUE_FIELD_NAME_FLAG,
        help=(
            "display_name of a unique-in-study field that the study defines, for a file"
            " holding that field's values in the column with this header"
        ),
    )
    p_biosample_lookup.add_argument(
        _RETURN_KEY_FLAG,
        choices=tuple(_LOOKUP_RETURN_KEY_BY_CHOICE),
        default=EXPORT_ENTITY_ID,
        help="the identifier to return, which also heads the output's second column",
    )
    p_biosample_lookup.add_argument(
        _OUTPUT_FLAG,
        type=Path,
        required=True,
        help=(
            "TSV file to write: the identifier column, then the returned identifier, one row"
            " per input row in input order; it must not exist, and is written only when every"
            " value resolves"
        ),
    )
    p_biosample_lookup.set_defaults(handler=_handle_biosample_lookup)

    biosample_study_field_path = f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY}"

    p_biosample_create_field = p_biosample_sub.add_parser(
        "create-field",
        help="Create a study-local biosample field (POST /study/{S}/biosample-field)",
    )
    biosample_global_field_path = (
        f"{PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX}{PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT}"
    )
    _add_study_field_create_args(
        p_biosample_create_field,
        entity_noun="biosample",
        global_field_path=biosample_global_field_path,
        global_field_idx_key=BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE,
    )
    p_biosample_create_field.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="POST",
        study_call_path=biosample_study_field_path,
        study_call_model=BiosampleStudyFieldCreateRequest,
        study_call_kv_flags=(),
    )

    _add_field_list_subcommands(
        p_biosample_sub,
        entity_noun="biosample",
        study_field_path=biosample_study_field_path,
        global_field_path=biosample_global_field_path,
        global_field_term_path=(
            f"{PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX}{PATH_BIOSAMPLE_GLOBAL_FIELD_TERM}"
        ),
        default_term_field=BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    )

    p_biosample_link = p_biosample_sub.add_parser(
        "link",
        help="Link an existing biosample into a study (POST /study/{S}/biosample/{B}/link)",
    )
    _add_study_arg(p_biosample_link)
    p_biosample_link.add_argument("--biosample-idx", type=int, required=True)
    p_biosample_link.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="POST",
        study_call_path=f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_STUDY_LINK}",
        study_call_model=None,
        study_call_kv_flags=(),
        study_call_reuse_note="biosample {biosample_idx} was already linked to the study",
    )

    p_biosample_bulk_link = p_biosample_sub.add_parser(
        "bulk-link",
        help=(
            "Link into a study every existing biosample that a TSV file's column of"
            " identifiers names, in one all-or-nothing request"
            " (POST /study/{S}/biosample/bulk-link)"
        ),
    )
    _add_study_arg(p_biosample_bulk_link)
    p_biosample_bulk_link.add_argument(
        _TSV_FILE_FLAG,
        type=Path,
        required=True,
        help=(
            f"tab-separated file with a header row; the column headed by the {_KEY_FLAG}"
            " value holds one identifier per row, none repeated, and every other column is"
            " ignored"
        ),
    )
    p_biosample_bulk_link.add_argument(
        _KEY_FLAG,
        choices=_BIOSAMPLE_KEY_CHOICES,
        default=EXPORT_ENTITY_ID,
        help="the identifier kind, which also heads its column (default: %(default)s)",
    )
    p_biosample_bulk_link.set_defaults(handler=_handle_biosample_bulk_link)

    biosample_unique_field_path = f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD}"
    biosample_unique_field_metadata_path = (
        f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD}"
    )

    p_biosample_get_by_field = p_biosample_sub.add_parser(
        "get-by-unique-field",
        help=(
            "Fetch a study's view of a biosample by the study's own id for it"
            " (POST /study/{S}/biosample/by-unique-field)"
        ),
    )
    _add_unique_field_args(p_biosample_get_by_field)
    p_biosample_get_by_field.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="POST",
        study_call_path=biosample_unique_field_path,
        study_call_model=SampleUniqueFieldRef,
        study_call_kv_flags=(),
    )

    p_biosample_patch_md_by_field = p_biosample_sub.add_parser(
        "patch-metadata-by-unique-field",
        help=(
            "Upsert a study's metadata on the biosample its own id names"
            " (PATCH /study/{S}/biosample/by-unique-field/metadata)"
        ),
    )
    _add_unique_field_args(p_biosample_patch_md_by_field)
    p_biosample_patch_md_by_field.add_argument(
        "--metadata",
        action="append",
        required=True,
        metavar="KEY=VALUE",
        help=(
            "Metadata entry to write; repeat for multiple. KEY is a field"
            " display_name; the route parses VALUE into the field's data type."
        ),
    )
    _add_global_internal_names_arg(p_biosample_patch_md_by_field)
    p_biosample_patch_md_by_field.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="PATCH",
        study_call_path=biosample_unique_field_metadata_path,
        study_call_model=SampleMetadataWriteByUniqueFieldRequest,
        study_call_kv_flags=("metadata",),
    )

    biosample_by_idx_path = f"{PATH_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_BY_IDX}"

    p_biosample_get = p_biosample_sub.add_parser(
        "get",
        help="Fetch a biosample by idx (GET /biosample/{biosample_idx})",
    )
    p_biosample_get.add_argument("--biosample-idx", type=int, required=True)
    p_biosample_get.set_defaults(
        handler=_handle_read,
        read_path=biosample_by_idx_path,
        read_idx_arg="biosample_idx",
    )

    _add_list_studies_subcommand(
        p_biosample_sub,
        entity_noun="biosample",
        read_path=f"{PATH_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_STUDY_LIST}",
        readers="; below wet_lab_admin, only the linked studies you may read",
    )
    _add_field_exception_subcommands(
        p_biosample_sub,
        entity_noun="biosample",
        field_noun="biosample",
        path=f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_FIELD_EXCEPTION}",
    )

    p_biosample_list = p_biosample_sub.add_parser(
        "list-idxs",
        help="List biosample idxs in a study (GET /study/{S}/biosample/list-idxs)",
    )
    _add_study_arg(p_biosample_list)
    p_biosample_list.set_defaults(
        handler=_handle_read,
        read_path=f"{PATH_STUDY_PREFIX}{PATH_BIOSAMPLE_LIST_BY_STUDY}",
        read_idx_arg="study_idx",
    )

    p_biosample_retire = p_biosample_sub.add_parser(
        "retire",
        help="Retire a biosample made by mistake (PATCH /admin/biosample/{idx}/retired)",
    )
    p_biosample_retire.add_argument("--biosample-idx", type=int, required=True)
    p_biosample_retire.add_argument(
        "--reason", required=True, help="Why it is retired; stored as its retire_reason"
    )
    p_biosample_retire.set_defaults(handler=_handle_biosample_retire, retired=True)

    p_biosample_unretire = p_biosample_sub.add_parser(
        "un-retire",
        help="Un-retire a biosample (PATCH /admin/biosample/{idx}/retired)",
    )
    p_biosample_unretire.add_argument("--biosample-idx", type=int, required=True)
    p_biosample_unretire.set_defaults(handler=_handle_biosample_retire, retired=False, reason=None)

    p_biosample_patch = p_biosample_sub.add_parser(
        "patch",
        help="Update editable biosample fields (PATCH /biosample/{biosample_idx})",
    )
    p_biosample_patch.add_argument("--biosample-idx", type=int, required=True)
    p_biosample_patch.add_argument(
        "--metadata-checklist-name",
        help="Checklist name the biosample claims conformance to (e.g. ERC000015)",
    )
    p_biosample_patch.add_argument("--owner-idx", type=int)
    p_biosample_patch.add_argument("--biosample-accession")
    p_biosample_patch.add_argument("--ena-sample-accession")
    p_biosample_patch.add_argument("--matrix-tube-id")
    p_biosample_patch.set_defaults(
        handler=_handle_patch,
        patch_model=BiosamplePatchRequest,
        patch_path=biosample_by_idx_path,
        patch_idx_arg="biosample_idx",
        patch_json_fields=(),
    )

    p_seqrun = sub.add_parser("sequencing-run", help="Sequencing-run operations")
    p_seqrun_sub = p_seqrun.add_subparsers(dest="sequencing_run_cmd", required=True)
    p_seqrun_create = p_seqrun_sub.add_parser(
        "create",
        help="Create a sequencing-run row (POST /sequencing-run)",
    )
    p_seqrun_create.add_argument(
        "--instrument-run-id",
        required=True,
        help="Instrument-assigned run identifier; UNIQUE in the system",
    )
    p_seqrun_create.add_argument(
        "--platform",
        required=True,
        choices=tuple(p.value for p in Platform),
        help="Sequencing platform; values mirror ENA SRA platform names",
    )
    p_seqrun_create.add_argument("--instrument-model")
    p_seqrun_create.add_argument("--instrument-serial")
    p_seqrun_create.add_argument(
        "--run-performed-at",
        help="ISO-8601 timestamp with timezone, e.g. 2026-05-19T15:30:00Z",
    )
    p_seqrun_create.add_argument(
        "--extra-metadata",
        help="Free-form JSON object stored as JSONB",
    )
    p_seqrun_create.set_defaults(handler=_handle_sequencing_run_create)

    p_seqrun_get = p_seqrun_sub.add_parser(
        "get",
        help="Fetch a sequencing-run by idx (GET /sequencing-run/{idx})",
    )
    p_seqrun_get.add_argument("--sequencing-run-idx", type=int, required=True)
    p_seqrun_get.set_defaults(
        handler=_handle_read,
        read_path=f"{PATH_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_BY_IDX}",
        read_idx_arg="sequencing_run_idx",
    )

    p_seqrun_lookup = p_seqrun_sub.add_parser(
        "lookup",
        help=(
            "Resolve instrument_run_id(s) to sequencing_run idx"
            " (POST /sequencing-run/lookup-by-instrument-run-id)"
        ),
    )
    p_seqrun_lookup.add_argument(
        "--instrument-run-id",
        dest="instrument_run_ids",
        action="append",
        required=True,
        metavar="INSTRUMENT_RUN_ID",
        help="Instrument-assigned run id; repeat for a bulk lookup",
    )
    p_seqrun_lookup.set_defaults(handler=_handle_sequencing_run_lookup)

    p_seqpool = sub.add_parser("sequenced-pool", help="Sequenced-pool operations")
    p_seqpool_sub = p_seqpool.add_subparsers(dest="sequenced_pool_cmd", required=True)

    # The read that produces a sequenced_pool_idx. Every other pool-scoped verb
    # takes one and, before this, nothing returned one.
    p_seqpool_list = p_seqpool_sub.add_parser(
        "list",
        help="List a sequencing-run's pools (GET /sequencing-run/{idx}/sequenced-pool)",
    )
    p_seqpool_list.add_argument("--sequencing-run-idx", type=int, required=True)
    p_seqpool_list.set_defaults(handler=_handle_sequenced_pool_list)
    p_seqpool_create = p_seqpool_sub.add_parser(
        "create",
        help="Create a sequenced-pool on a run (POST /sequencing-run/{R}/sequenced-pool)",
    )
    p_seqpool_create.add_argument("--run-idx", type=int, required=True)
    p_seqpool_create.add_argument(
        "--run-preflight-blob",
        type=Path,
        dest="run_preflight_blob",
        help=(
            "Path to the local run-preflight file (typically a SQLite blob)."
            " The CLI reads it, base64-encodes the bytes, and sends them in"
            " the JSON body. Co-populated with --run-preflight-filename."
        ),
    )
    p_seqpool_create.add_argument(
        "--run-preflight-filename",
        dest="run_preflight_filename",
        help=(
            "Originating file name on disk (just the basename, e.g."
            " 'RunPreflight.db'); defaults to the basename of"
            " --run-preflight-blob when that flag was supplied"
        ),
    )
    p_seqpool_create.add_argument(
        "--extra-metadata",
        help="Free-form JSON object stored as JSONB",
    )
    _add_sequenced_pool_idx_flag(p_seqpool_create)
    p_seqpool_create.set_defaults(handler=_handle_sequenced_pool_create)

    p_run_preflight = sub.add_parser("run-preflight", help="Run-preflight maintenance operations")
    p_run_preflight_sub = p_run_preflight.add_subparsers(dest="run_preflight_cmd", required=True)
    p_rp_update_lane = p_run_preflight_sub.add_parser(
        "update-lane",
        help=(
            "Bulk-reassign the lane on a pool's run-preflight blob"
            " (POST /sequencing-run/{R}/sequenced-pool/{P}/preflight/update-lane);"
            " wet_lab_admin+, refused once the run has been processed"
        ),
    )
    p_rp_update_lane.add_argument(
        "--sequencing-run-idx", type=int, required=True, dest="sequencing_run_idx"
    )
    p_rp_update_lane.add_argument(
        "--sequenced-pool-idx", type=int, required=True, dest="sequenced_pool_idx"
    )
    p_rp_update_lane.add_argument(
        "--platform",
        required=True,
        choices=("illumina", "tellseq"),
        help=(
            "Platform-specific sample table to update — the run_preflight key"
            " ('illumina' or 'tellseq'), NOT the qiita Platform enum"
        ),
    )
    p_rp_update_lane.add_argument(
        "--from-lane",
        required=True,
        type=_lane_arg,
        dest="from_lane",
        help="Source lane to move from: an integer >= 1, or 'none' for a NULL lane",
    )
    p_rp_update_lane.add_argument(
        "--to-lane",
        required=True,
        type=_lane_arg,
        dest="to_lane",
        help="Target lane to move to: an integer >= 1, or 'none' to clear to NULL",
    )
    p_rp_update_lane.add_argument(
        "--reason",
        required=True,
        help="Audit reason recorded in the preflight change_log (required)",
    )
    p_rp_update_lane.set_defaults(handler=_handle_run_preflight_update_lane)
    p_rp_presubmit = p_run_preflight_sub.add_parser(
        "presubmit",
        help=(
            "Prepare a preflight for submission (POST /biosample/presubmit-preflight);"
            " wet_lab_admin+. Links each control's existing biosample to its"
            " projects' studies, creates a biosample for each control that has none,"
            " checks that each standard input sample names an existing biosample, and"
            " writes the preflight with the new biosamples' export ids to --output"
        ),
    )
    p_rp_presubmit.add_argument(
        _PREFLIGHT_ARG, type=Path, help="The preflight file (kl-run-preflight SQLite) to send"
    )
    p_rp_presubmit.add_argument(
        _OUTPUT_FLAG,
        type=Path,
        required=True,
        help="Where to write the returned preflight; must not exist and must not be the input",
    )
    p_rp_presubmit.add_argument(
        "--check-legacy-sample-name",
        action="store_true",
        dest="check_legacy_sample_name",
        help=(
            "Look up each standard input sample that has no biosample identifier by its"
            " sample_name in its primary project's study (a legacy fallback whose use is"
            " discouraged)"
        ),
    )
    p_rp_presubmit.set_defaults(handler=_handle_run_preflight_presubmit)
    p_rp_convert_legacy = p_run_preflight_sub.add_parser(
        "convert-legacy",
        help=(
            "Convert a legacy run samplesheet CSV into a preflight file, setting each"
            " project's study export id; local only, nothing is sent to the server"
        ),
    )
    p_rp_convert_legacy.add_argument(
        _LEGACY_CSV_ARG, type=Path, help="The legacy run samplesheet CSV to convert"
    )
    p_rp_convert_legacy.add_argument(
        _OUTPUT_FLAG,
        type=Path,
        required=True,
        help="Where to write the preflight file; must not exist",
    )
    p_rp_convert_legacy.add_argument(
        _PROJECT_STUDY_EXPORT_ID_FLAG,
        action="append",
        dest="project_study_export_id",
        metavar="PROJECT_NAME=EXPORT_ID",
        help=(
            "A project's name in the CSV and its study's export_entity_id; repeat once"
            " per project. Every project in the CSV must be named, or nothing is written"
        ),
    )
    p_rp_convert_legacy.set_defaults(handler=_handle_run_preflight_convert_legacy)

    p_seqsample = sub.add_parser("sequenced-sample", help="Sequenced-sample operations")
    p_seqsample_sub = p_seqsample.add_subparsers(dest="sequenced_sample_cmd", required=True)
    p_seqsample_create = p_seqsample_sub.add_parser(
        "create",
        help=(
            "Create a sequenced-sample under a pool"
            " (POST /sequencing-run/{R}/sequenced-pool/{P}/sequenced-sample)"
        ),
    )
    p_seqsample_create.add_argument("--run-idx", type=int, required=True)
    p_seqsample_create.add_argument("--pool-idx", type=int, required=True)
    p_seqsample_create.add_argument("--biosample-idx", type=int, required=True)
    p_seqsample_create.add_argument("--prep-protocol-idx", type=int, required=True)
    p_seqsample_create.add_argument(
        "--owner-idx",
        type=int,
        help=(
            "principal_idx of the prep_sample's owner; defaults to the caller (resolved via whoami)"
        ),
    )
    p_seqsample_create.add_argument(
        "--pool-item-id",
        dest="sequenced_pool_item_id",
        required=True,
        help=(
            "Per-pool unique item identifier (a well position or library"
            " barcode). MUST also be the filename prefix of every fastq this"
            " prep_sample's fastq-to-parquet ticket processes: the control plane"
            " rejects a submission whose fastq basename does not start with"
            " this value."
        ),
    )
    p_seqsample_create.add_argument("--primary-study-idx", type=int, required=True)
    p_seqsample_create.add_argument(
        "--secondary-study-idx",
        dest="secondary_study_idxs",
        type=int,
        action="append",
        default=None,
        metavar="STUDY_IDX",
        help=(
            "Additional study this sequenced_sample is linked to."
            " Repeat for multiple; the primary owns metadata rows,"
            " secondaries read through the global field slot."
        ),
    )
    p_seqsample_create.add_argument(
        "--metadata",
        action="append",
        default=None,
        metavar="KEY=VALUE",
        help=(
            "Metadata entry; repeat for multiple. KEY is a prep_sample_global_field"
            " display_name; the composer parses VALUE into the field's data type."
        ),
    )
    p_seqsample_create.add_argument(
        "--metadata-checklist-name",
        help="Checklist name the prep_sample claims conformance to (e.g. ERC000015)",
    )
    p_seqsample_create.add_argument(
        "--ena-experiment-accession",
        help="ENA experiment accession (ERX…), if this sequenced_sample already has one",
    )
    p_seqsample_create.add_argument(
        "--ena-run-accession",
        help=f"ENA run accession ({RUN_ACCESSION_FORM}), if this sequenced_sample already has one",
    )
    _add_global_internal_names_arg(p_seqsample_create)
    p_seqsample_create.set_defaults(handler=_handle_sequenced_sample_create)

    p_seqsample_patch = p_seqsample_sub.add_parser(
        "patch",
        help="Set a sequenced-sample's ENA accessions (PATCH /sequenced-sample/{idx})",
    )
    p_seqsample_patch.add_argument("--sequenced-sample-idx", type=int, required=True)
    p_seqsample_patch.add_argument("--ena-experiment-accession")
    p_seqsample_patch.add_argument(
        "--ena-run-accession", help=f"ENA run accession ({RUN_ACCESSION_FORM})"
    )
    p_seqsample_patch.set_defaults(
        handler=_handle_patch,
        patch_model=SequencedSamplePatchRequest,
        patch_path=f"{PATH_SEQUENCED_SAMPLE_PREFIX}{PATH_SEQUENCED_SAMPLE_BY_IDX}",
        patch_idx_arg="sequenced_sample_idx",
        patch_json_fields=(),
    )

    p_seqsample_list = p_seqsample_sub.add_parser(
        "list",
        help=(
            "List a run's sequenced-samples with their biosample linkage and"
            " ENA/biosample accessions (GET /sequencing-run/{R}/sequenced-sample/list)"
        ),
    )
    p_seqsample_list.add_argument("--sequencing-run-idx", type=int, required=True)
    p_seqsample_list.set_defaults(
        handler=_handle_read,
        read_path=f"{PATH_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL}",
        read_idx_arg="sequencing_run_idx",
    )
    _add_field_exception_subcommands(
        p_seqsample_sub,
        entity_noun="sequenced_sample",
        field_noun="prep_sample",
        path=f"{PATH_STUDY_PREFIX}{PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION}",
    )

    p_prepsample = sub.add_parser("prep-sample", help="Prep-sample operations")
    p_prepsample_sub = p_prepsample.add_subparsers(dest="prep_sample_cmd", required=True)
    _add_list_studies_subcommand(
        p_prepsample_sub,
        entity_noun="prep_sample",
        read_path=f"{PATH_PREP_SAMPLE_PREFIX}{PATH_PREP_SAMPLE_STUDY_LIST}",
    )

    p_prepsample_bulk_link = p_prepsample_sub.add_parser(
        "bulk-link",
        help=(
            "Link existing prep_samples into a study, named by a TSV file or as a"
            " sequenced pool's, in one all-or-nothing request"
            " (POST /study/{S}/prep-sample/bulk-link)"
        ),
    )
    _add_study_arg(p_prepsample_bulk_link)
    prep_sample_link_selector = p_prepsample_bulk_link.add_mutually_exclusive_group(required=True)
    prep_sample_link_selector.add_argument(
        _TSV_FILE_FLAG,
        type=Path,
        help=(
            f"tab-separated file with a header row; the column headed {PREP_SAMPLE_LINK_COLUMN!r}"
            " holds one prep_sample idx per row, none repeated, and every other column is"
            " ignored. Every one is linked, or none is."
        ),
    )
    prep_sample_link_selector.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help=(
            "link the pool's non-retired prep_samples whose biosample is linked to the"
            " study; the others are listed under not_in_study. Nothing is linked if the"
            " pool holds a non-retired prep_sample you may not link, or one whose"
            " biosample is linked to the study and whose link to the study is retired"
        ),
    )
    p_prepsample_bulk_link.set_defaults(handler=_handle_prep_sample_bulk_link)

    prep_sample_study_field_path = f"{PATH_STUDY_PREFIX}{PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY}"

    p_prepsample_create_field = p_prepsample_sub.add_parser(
        "create-field",
        help="Create a study-local prep-sample field (POST /study/{S}/prep-sample-field)",
    )
    prep_sample_global_field_path = (
        f"{PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX}{PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT}"
    )
    _add_study_field_create_args(
        p_prepsample_create_field,
        entity_noun="prep_sample",
        global_field_path=prep_sample_global_field_path,
        global_field_idx_key=PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE,
    )
    p_prepsample_create_field.set_defaults(
        handler=_handle_study_scoped_call,
        study_call_method="POST",
        study_call_path=prep_sample_study_field_path,
        study_call_model=PrepSampleStudyFieldCreateRequest,
        study_call_kv_flags=(),
    )

    _add_field_list_subcommands(
        p_prepsample_sub,
        entity_noun="prep_sample",
        study_field_path=prep_sample_study_field_path,
        global_field_path=prep_sample_global_field_path,
        global_field_term_path=(
            f"{PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX}{PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM}"
        ),
        default_term_field=None,
    )

    p_prepsample_retire = p_prepsample_sub.add_parser(
        "retire",
        help=(
            "Retire a prep-sample so it drops out of a pool's active set —"
            " e.g. an empty/failed-yield well (PATCH /prep-sample/{idx}/retired)"
        ),
    )
    p_prepsample_retire.add_argument("--prep-sample-idx", type=int, required=True)
    p_prepsample_retire.add_argument(
        "--reason", help="Optional retire_reason recorded on the prep_sample"
    )
    p_prepsample_retire.set_defaults(handler=_handle_prep_sample_retire, retired=True)

    p_prepsample_unretire = p_prepsample_sub.add_parser(
        "un-retire",
        help=(
            "Un-retire a misclassified prep-sample, returning it to a pool's"
            " active set (PATCH /prep-sample/{idx}/retired)"
        ),
    )
    p_prepsample_unretire.add_argument("--prep-sample-idx", type=int, required=True)
    p_prepsample_unretire.set_defaults(
        handler=_handle_prep_sample_retire, retired=False, reason=None
    )

    p_mask = sub.add_parser("mask", help="Read-mask discovery and masked-read export")
    p_mask_sub = p_mask.add_subparsers(dest="mask_cmd", required=True)
    p_mask_list = p_mask_sub.add_parser(
        "list",
        help=(
            "List read-filtering masks with their per-mask prep_sample tallies"
            " (GET /mask-definition)"
        ),
    )
    p_mask_list.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Only masks with at least one prep_sample on this sequenced_pool",
    )
    p_mask_list.add_argument(
        "--prep-sample-idx",
        type=int,
        help="Only masks this prep_sample is masked under",
    )
    p_mask_list.set_defaults(handler=_handle_mask_list)

    p_mask_show = p_mask_sub.add_parser(
        "show",
        help="Print one mask's filtering config (GET /mask-definition/{mask_idx})",
    )
    p_mask_show.add_argument("--mask-idx", type=int, required=True)
    p_mask_show.set_defaults(handler=_handle_mask_show)

    p_mask_samples = p_mask_sub.add_parser(
        "samples",
        help=(
            "List the prep_samples masked under one mask, with their masking state"
            " (GET /mask-definition/{mask_idx}/prep-sample)"
        ),
    )
    p_mask_samples.add_argument("--mask-idx", type=int, required=True)
    p_mask_samples.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Only prep_samples on this sequenced_pool",
    )
    p_mask_samples.set_defaults(handler=_handle_mask_samples)

    p_mask_syndna = p_mask_sub.add_parser(
        "syndna-read-count",
        help=(
            "Write the reads aligned to each SynDNA insert per prep_sample under one mask,"
            " as BIOM or Parquet (GET /mask-definition/{mask_idx}/syndna-read-count)"
        ),
        description=(
            "Counts are reads with a mapped primary alignment to each insert of the"
            " mask's SynDNA reference, ungated — the table classic Qiita publishes as"
            " syndna.biom. The selection filters intersect; name at least one. Every"
            " study that a selected prep_sample is linked to must admit you at viewer:"
            " you own it, hold a grant at viewer or above, or it is public."
            " Each prep_sample is read under the mask of --mask-idx's similarity group"
            " it resolves to; one that is incomplete or not processed there is left"
            " out of the table and listed on stderr. Each prep_sample's sample_id is"
            " its biosample accession; the export refuses two prep_samples that would"
            " share one. Beside the table, <output>.metadata.json records each"
            " sample_id's mask handle (QP<n>), the left-out prep_samples by biosample"
            " accession with state and reason, and whether the mask read was deprecated"
            " (BIOM output cannot carry sample metadata), and <output>.notice.txt carries"
            " the notice for data users from Qiita's terms of use (GET /api/v1/terms). The"
            " Parquet table also has a mask_export_processing_id column."
        ),
    )
    p_mask_syndna.add_argument("--mask-idx", type=int, required=True)
    p_mask_syndna.add_argument("--study-idx", type=int, help="prep_samples linked to this study")
    p_mask_syndna.add_argument(
        "--sequenced-pool-idx", type=int, help="prep_samples on this sequenced_pool"
    )
    p_mask_syndna.add_argument(
        "--prep-sample-idx",
        type=int,
        action="append",
        help="This prep_sample (repeatable)",
    )
    p_mask_syndna.add_argument(
        "--output",
        type=Path,
        required=True,
        help=(
            "Table file to write; it, <output>.metadata.json and <output>.notice.txt must not exist"
        ),
    )
    p_mask_syndna.add_argument(
        "--format",
        choices=SYNDNA_TABLE_FORMATS,
        default=DEFAULT_SYNDNA_TABLE_FORMAT,
        help=(
            f"Table format (default: {DEFAULT_SYNDNA_TABLE_FORMAT}). The same values"
            " either way; BIOM omits zero cells."
        ),
    )
    p_mask_syndna.add_argument(
        INCLUDE_DEPRECATED_FLAG,
        action="store_true",
        help=(
            "Read a deprecated --mask-idx's own counts, without its group (refused"
            " without this flag); a mask that is not deprecated reads its group either way"
        ),
    )
    _common.add_as_of_event_argument(p_mask_syndna)
    p_mask_syndna.add_argument(
        "--prefix-pool",
        action="store_true",
        help=(
            "Make each prep_sample's sample_id <sequenced_pool_idx>_<accession>, so one"
            " biosample on two pools gets two sample_ids"
        ),
    )
    p_mask_syndna.add_argument(
        "--feature-names",
        choices=FEATURE_NAME_SOURCES,
        default=DEFAULT_FEATURE_NAME_SOURCE,
        help=(
            "Name inserts by the reference taxonomy's species rank (species, the"
            " default; needs --data-plane-url) or by the FASTA header the reference"
            " load recorded (accession)"
        ),
    )
    p_mask_syndna.add_argument(
        "--data-plane-url",
        help=(
            "gRPC URL of the data plane; needed for --feature-names species, the"
            " default. From off the deploy host use the public TLS edge (e.g."
            " grpc+tls://qiita.example.com:443)."
        ),
    )
    p_mask_syndna.set_defaults(handler=_handle_mask_syndna_read_count)

    p_mask_export = p_mask_sub.add_parser(
        "export",
        help=(
            "Export the masked reads of the prep_samples that --study, --biosample and"
            " --run select (they intersect) and that you may read. Streams each"
            " prep_sample's masked reads from the data plane and writes them to"
            " <biosample_accession>.<export_id> plus .parquet, or .fastq.gz"
            " (single-end) / .R1.fastq.gz and .R2.fastq.gz (paired), where"
            " <export_id> is the prep_sample's public handle under its mask. Exits 1"
            " when any prep_sample is left out, unless --allow-partial, and when"
            " none is exported."
        ),
    )
    p_mask_export.add_argument(
        "--study",
        type=_common.study_handle_arg,
        metavar=_common.handle_metavar(STUDY_EXPORT_PREFIX),
        help="A study's public handle: the prep_samples linked to it.",
    )
    p_mask_export.add_argument(
        "--biosample",
        type=_common.biosample_handle_arg,
        action="append",
        metavar=_common.handle_metavar(BIOSAMPLE_EXPORT_PREFIX),
        help="A biosample's public handle: its prep_samples. Repeat for more biosamples.",
    )
    p_mask_export.add_argument(
        "--run",
        metavar="INSTRUMENT_RUN_ID",
        help="A sequencing run's instrument_run_id: the prep_samples sequenced on it.",
    )
    p_mask_export.add_argument(
        "--mask-idx",
        required=True,
        type=int,
        dest="mask_idx",
        help=(
            "mask_idx naming the similarity group of masks to export from (required)."
            " Each prep_sample is exported from the mask of the group that it resolves"
            " to; one that is incomplete or not processed there, or whose biosample has no"
            " accession that can name a file, is skipped and listed."
            " Refused when this mask is deprecated."
        ),
    )
    p_mask_export.add_argument(
        "--format",
        choices=("parquet", "fastq"),
        default="parquet",
        help=(
            "Output format. parquet → one <stem>.parquet per prep_sample; fastq"
            " → one <stem>.fastq.gz for a single-end prep_sample, or split"
            " <stem>.R1.fastq.gz + <stem>.R2.fastq.gz for a paired one."
        ),
    )
    p_mask_export.add_argument(
        "--output-dir",
        required=True,
        type=Path,
        dest="output_dir",
        help=(
            "Directory to write each prep_sample's files into (created, with"
            " parents, if missing; files are mode 0600), plus"
            " masked-read-export.manifest.json mapping each file to the prep_sample's"
            " and the mask's public handles, and notice.txt, the notice for data users"
            " from Qiita's terms of use (GET /api/v1/terms), written before the first"
            " prep_sample whose ticket is granted and replacing an earlier export's;"
            " an export whose every ticket is refused writes none."
            " An export that would write a file that"
            " the manifest records under a different mask is refused. Otherwise, on"
            " re-export, an"
            " existing parquet file is skipped when its count matches the data"
            " plane and overwritten when it differs; an existing fastq target"
            " is refused. A directory holding an export file that the manifest does"
            " not record is refused; see --adopt-unrecorded."
        ),
    )
    p_mask_export.add_argument(
        INCLUDE_DEPRECATED_FLAG,
        action="store_true",
        dest="include_deprecated",
        help=(
            "Export a deprecated --mask-idx's own reads, without its group (refused"
            " without this flag); each prep_sample must be processed under that mask"
            " itself. A mask that is not deprecated exports its group either way"
        ),
    )
    _common.add_as_of_event_argument(p_mask_export)
    p_mask_export.add_argument(
        "--allow-partial",
        action="store_true",
        dest="allow_partial",
        help=(
            "Exit 0 when some prep_samples were left out (incomplete or not processed"
            " in the group, with no biosample accession that can name a file, or"
            " refused partway) and the rest were exported. Without it such an export"
            " exits 1; its files are kept and recorded either way. An export"
            " that neither writes a file nor finds one up to date exits 1 regardless."
        ),
    )
    p_mask_export.add_argument(
        "--adopt-unrecorded",
        action="store_true",
        dest="adopt_unrecorded",
        help=(
            "Accept an output directory holding export files that its manifest does"
            " not record, such as those of an export stopped before it recorded them,"
            " or of a directory whose manifest was removed. Each such file that this"
            " export writes is rewritten from the current resolution and recorded."
            " Unrecorded files that this export does not write are left in place and"
            " listed."
        ),
    )
    p_mask_export.add_argument(
        "--data-plane-url",
        required=True,
        dest="data_plane_url",
        help=(
            "gRPC URL of the data plane. From off the deploy host use the public "
            "TLS edge (e.g. grpc+tls://qiita.example.com:443); grpc://<host>:50051 "
            "is the direct/on-host form and is not reachable off-host."
        ),
    )
    p_mask_export.add_argument(
        "--compress",
        action="store_true",
        help=(
            "Ask the data plane to zstd-compress the DoGet stream: faster over a"
            " slow link, such as from off-site, and slower over a fast one, such as"
            " on the deploy host. Output files are identical either way."
        ),
    )
    p_mask_export.add_argument(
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
    p_mask_export.set_defaults(handler=_handle_mask_export)

    # `processing list` / `show` / `samples` — the mask twin. See
    # `cli/user/processing.py` for which identity these discover and why.
    p_processing = sub.add_parser(
        "processing", help="Processing-run discovery: assembly, amplicon, sylph (read-only)"
    )
    p_processing_sub = p_processing.add_subparsers(dest="processing_cmd", required=True)
    p_processing_list = p_processing_sub.add_parser(
        "list",
        help="List processing runs with their per-run prep_sample tallies (GET /processing)",
    )
    p_processing_list.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Only runs with at least one prep_sample on this sequenced_pool",
    )
    p_processing_list.add_argument(
        "--prep-sample-idx",
        type=int,
        help="Only runs this prep_sample was processed under",
    )
    p_processing_list.add_argument(
        "--status",
        choices=[s.value for s in ProcessingStatus],
        help="Only runs with this config lifecycle status; omit to list both",
    )
    p_processing_list.set_defaults(handler=_handle_processing_list)

    p_processing_show = p_processing_sub.add_parser(
        "show",
        help="Print one run's config (GET /processing/{processing_idx})",
    )
    p_processing_show.add_argument("--processing-idx", type=int, required=True)
    p_processing_show.set_defaults(handler=_handle_processing_show)

    p_processing_samples = p_processing_sub.add_parser(
        "samples",
        help=(
            "List the prep_samples processed under one run, with their state in its gate"
            " (GET /processing/{processing_idx}/prep-sample)"
        ),
    )
    p_processing_samples.add_argument("--processing-idx", type=int, required=True)
    p_processing_samples.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Only prep_samples on this sequenced_pool",
    )
    p_processing_samples.set_defaults(handler=_handle_processing_samples)

    # `assembly export` — one run's genomes as FASTA plus metadata, built from
    # per-run reads gated at viewer. See `cli/user/assembly.py` for what it
    # writes.
    p_assembly = sub.add_parser("assembly", help="Assembly-run output (read-only)")
    p_assembly_sub = p_assembly.add_subparsers(dest="assembly_cmd", required=True)
    p_assembly_export = p_assembly_sub.add_parser(
        "export",
        help=(
            "Write one assembly run's genomes as gzipped FASTA, one file per genome,"
            " with genomes.tsv and contigs.tsv beside them"
        ),
    )
    p_assembly_export.add_argument("--processing-idx", type=int, required=True)
    scope = p_assembly_export.add_mutually_exclusive_group(required=True)
    scope.add_argument("--prep-sample-idx", type=int, help="Export this prep_sample's genomes")
    scope.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Export every prep_sample on this pool that you can read",
    )
    scope.add_argument(
        "--study-idx", type=int, help="Export every prep_sample in this study that you can read"
    )
    p_assembly_export.add_argument(
        "--kind",
        action="append",
        choices=EXPORT_KINDS,
        help=(
            "Genome kind to export; repeat for several. Default:"
            f" {' and '.join(DEFAULT_EXPORT_KINDS)}. UNBINNED writes one file per residue"
            " contig."
        ),
    )
    p_assembly_export.add_argument(
        "--min-bp", type=int, help="Only genomes at least this long (sum of contig lengths)"
    )
    p_assembly_export.add_argument(
        "--max-bp", type=int, help="Only genomes at most this long (sum of contig lengths)"
    )
    p_assembly_export.add_argument(
        "--min-completeness",
        type=float,
        help=(
            "Only genomes CheckM scored at least this complete (percent);"
            " unscored genomes are excluded"
        ),
    )
    p_assembly_export.add_argument(
        "--max-contamination",
        type=float,
        help=(
            "Only genomes CheckM scored at most this contaminated (percent);"
            " unscored genomes are excluded"
        ),
    )
    p_assembly_export.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="An existing directory. Nothing in it is overwritten, and a failure writes nothing.",
    )
    p_assembly_export.add_argument(
        "--data-plane-url",
        required=True,
        help=(
            "gRPC URL of the data plane the contigs stream from"
            " (e.g. grpc+tls://qiita.example.com:443, or grpc://<host>:50051 on-host)."
        ),
    )
    p_assembly_export.set_defaults(handler=_handle_assembly_export)

    # `alignment list` / `cohort` — the discovery a user needs before building a
    # feature table: an --alignment-idx is otherwise unobtainable, and the cohort is
    # part of the scientific question (coverage is measured over it), so it is worth
    # seeing before it is built over. Both are pool-scoped and reader-scoped.
    p_alignment = sub.add_parser("alignment", help="Alignment discovery (read-only)")
    p_alignment_sub = p_alignment.add_subparsers(dest="alignment_cmd", required=True)
    p_alignment_list = p_alignment_sub.add_parser(
        "list",
        help=(
            "List the alignments over a sequenced pool, each with the config params it"
            " ran under and its completed / total prep_sample counts"
        ),
    )
    p_alignment_list.add_argument("--sequencing-run-idx", type=int, required=True)
    p_alignment_list.add_argument("--sequenced-pool-idx", type=int, required=True)
    p_alignment_list.set_defaults(handler=_handle_alignment_list)

    p_alignment_cohort = p_alignment_sub.add_parser(
        "cohort",
        help=(
            "List the pool's prep_samples that are both readable by you and completed"
            " for one alignment — what `feature-table build` unions, per alignment of"
            " the similarity group, by default"
        ),
    )
    p_alignment_cohort.add_argument("--sequencing-run-idx", type=int, required=True)
    p_alignment_cohort.add_argument("--sequenced-pool-idx", type=int, required=True)
    p_alignment_cohort.add_argument("--alignment-idx", type=int, required=True)
    p_alignment_cohort.set_defaults(handler=_handle_alignment_cohort)

    # `feature-table build` — the client-side recipe: two REST maps, two Flight
    # streams, the analytic, and the relabel to public handles, all on the caller's
    # own machine. There is no --reference: the alignment records
    # the reference it ran against.
    p_feature_table = sub.add_parser(
        "feature-table", help="Build a feature table from an alignment (client-side)"
    )
    p_feature_table_sub = p_feature_table.add_subparsers(dest="feature_table_cmd", required=True)
    p_ft_build = p_feature_table_sub.add_parser(
        "build",
        help=(
            "Build a genome-keyed (OGU) feature table from an alignment and write it"
            " with the exported-identifier map needed to read it"
        ),
    )
    # Repeatable as a pair, so one table can span pools: the Nth --sequencing-run-idx
    # goes with the Nth --sequenced-pool-idx. The pools are where the alignments' params
    # are read from (and, without --prep-sample-idx, where the cohort is found).
    p_ft_build.add_argument(
        "--sequencing-run-idx",
        type=int,
        action="append",
        required=True,
        help=(
            "The sequencing run of a pool the cohort is on. Repeat together with"
            " --sequenced-pool-idx for a cohort spanning pools; the two are paired in"
            " the order given."
        ),
    )
    p_ft_build.add_argument(
        "--sequenced-pool-idx",
        type=int,
        action="append",
        required=True,
        help="A pool the cohort is on; one per --sequencing-run-idx, in the same order.",
    )
    p_ft_build.add_argument(
        "--alignment-idx",
        type=int,
        required=True,
        help=(
            "From `qiita alignment list`; its params say which reference it used. Each"
            " prep_sample is read from the alignment that it resolves to in this"
            " alignment's similarity group (one part per alignment), and a prep_sample"
            " that is not processed in the group, or is incomplete, stops the build."
        ),
    )
    p_ft_build.add_argument(
        "--denovo-alignment-idx",
        type=int,
        help=(
            "Also read this alignment — the cohort against its OWN assembled contigs —"
            " and build a COMBINED (inverted open reference) table. Each read is counted"
            " once: against its own contig where the de novo arm placed it, against the"
            " reference otherwise. Reference genomes therefore lose the reads the de novo"
            " arm wins, so one that clears --coverage-threshold without this flag can drop"
            " out with it. From `qiita alignment list`. Each prep_sample is read from the"
            " de novo alignment that it resolves to in this one's group, which must be"
            " aligned at a mask in the same mask group as the prep_sample's reference"
            " arm. Cannot be"
            " combined with --circular-gate. A prep_sample with no de novo alignment in"
            " the group, or whose assembly produced no contigs, has no de novo arm and"
            " stays reference-only; it is not an error."
        ),
    )
    p_ft_build.add_argument(
        "--min-completeness",
        type=float,
        help=(
            "With --denovo-alignment-idx: count a read against an assembled genome only"
            " if CheckM scored that genome at least this complete, as a percentage"
            f" (default {DEFAULT_MIN_COMPLETENESS:g}, as in the estimate-feature-table"
            " workflow). A read on a"
            " genome that fails the gate is counted against the reference."
        ),
    )
    p_ft_build.add_argument(
        "--max-contamination",
        type=float,
        help=(
            "With --denovo-alignment-idx: the most CheckM contamination, as a"
            " percentage, an assembled genome may have and still count reads"
            f" (default {DEFAULT_MAX_CONTAMINATION:g}, as in the estimate-feature-table"
            " workflow)."
        ),
    )
    _common.add_as_of_event_argument(p_ft_build)
    p_ft_build.add_argument(
        INCLUDE_DEPRECATED_FLAG,
        action="store_true",
        help=(
            "Read a deprecated --alignment-idx or --denovo-alignment-idx alone, its own"
            " completed, non-withdrawn prep_samples, without its group (refused without"
            " this flag). The manifest marks each part read this way, and records the"
            " prep_samples such a read leaves out (every one not read, except one with no"
            " run under the alignment, or, de novo, whose assembly produced no contigs) by"
            " biosample accession and QB handle. Also reads a de novo"
            " arm whose assembly run is deprecated. An alignment that is not deprecated"
            " reads its group either way."
        ),
    )
    p_ft_build.add_argument(
        INCLUDE_DEPRECATED_UPSTREAM_FLAG,
        action="store_true",
        help=(
            "Read an active alignment (reference or de novo) whose mask, or whose"
            " assembly run, is deprecated (refused without this flag). The manifest names"
            " each deprecated upstream read, by params_hash and reason. Over the default"
            " cohort, a prep_sample whose mask run is withdrawn is left out and recorded in"
            " the manifest by biosample accession and QB handle; a named one is refused."
        ),
    )
    p_ft_build.add_argument(
        "--prep-sample-idx",
        type=int,
        action="append",
        help=(
            "Restrict the cohort to these prep_samples; repeat for several. They may be on"
            " any of the named pools. Omit to use every prep_sample of the named pools you"
            " can read that is completed for an alignment in --alignment-idx's group"
            " (`qiita alignment cohort` per alignment). The cohort changes the table —"
            " breadth of coverage is measured over it."
        ),
    )
    p_ft_build.add_argument(
        "--coverage-scope",
        choices=tuple(s.value for s in CoverageScope),
        default=CoverageScope.POOLED.value,
        help=(
            "Whether breadth of coverage is measured over the whole cohort (pooled,"
            " default) or per (prep_sample, genome). Per-prep_sample is strictly stricter."
        ),
    )
    p_ft_build.add_argument(
        "--coverage-threshold",
        type=_proportion_arg,
        required=True,
        help=(
            "Minimum breadth of coverage a genome must clear to appear, as a proportion"
            " of its FULL length (0.01 is the usual choice; 0 keeps every genome with"
            " any alignment and skips the coverage calculation entirely)."
        ),
    )
    p_ft_build.add_argument(
        "--taxonomy",
        action="store_true",
        help=(
            "Also write <table-stem>.taxonomy.parquet: one row per published row,"
            " carrying the same feature_id and the eight ranks with their d__/p__"
            " prefixes. An unclassified genome appears with NULL ranks rather than"
            " being left out."
        ),
    )
    p_ft_build.add_argument(
        "--tree",
        action="store_true",
        help=(
            "Also write <table-stem>.tree.parquet: the reference's phylogeny sheared to"
            " the rows this table publishes, as a node table (node_index, name,"
            " branch_length, edge_id, parent_index, is_tip) whose tip names are the"
            " table's own feature_ids. Branch lengths are preserved across pruned"
            " ancestors. With --denovo-alignment-idx, each published de novo genome is"
            " inserted where it was placed on the reference's tree, with a NULL edge_id;"
            " one with no placement is left out of the tree, noted on stderr"
            " and counted in the manifest. Refused, rather than approximated, if the"
            " reference has no tree or its tips are not one-to-one with the published"
            " reference rows, and, unless --tree-without-denovo-placement, if a published"
            " de novo genome's assembly run has not been placed with the current"
            " settings."
        ),
    )
    p_ft_build.add_argument(
        "--placement-cap-fraction",
        type=_cap_fraction_arg,
        help=(
            "With --tree and --denovo-alignment-idx: the cap fraction of the placements"
            f" the tree reads, in (0, 1] (default: {DEFAULT_CAP_FRACTION})."
        ),
    )
    p_ft_build.add_argument(
        "--tree-without-denovo-placement",
        action="store_true",
        help=(
            "With --tree and --denovo-alignment-idx: build the tree even when a published"
            " de novo genome's assembly run has not been placed with the current"
            " settings at --placement-cap-fraction; those genomes are left out of the"
            " tree and counted in the manifest."
        ),
    )
    p_ft_build.add_argument(
        "--min-identity",
        type=_proportion_arg,
        help=(
            "Drop alignments below this CIGAR-derived sequence identity. Needs an"
            " eqx (=/X) CIGAR — the build refuses rather than silently drop every row"
            " if none can be scored."
        ),
    )
    p_ft_build.add_argument(
        "--min-query-coverage",
        type=_proportion_arg,
        help=(
            "Drop alignments covering less than this proportion of the read. Works on"
            " any CIGAR, unlike --min-identity."
        ),
    )
    p_ft_build.add_argument(
        "--unpaired-gate",
        action="store_true",
        help=(
            "Score each alignment row on its own CIGAR instead of pooling a placement's"
            " mates. Only for a slice whose mates did not both map, which cannot be"
            " pooled; pooling is the default and is correct for single-end data too."
        ),
    )
    p_ft_build.add_argument(
        "--circular-gate",
        action="store_true",
        help=(
            "Judge each read against each reference with every record the aligner split"
            " it into pooled, instead of scoring records one at a time. A read crossing"
            " the origin of a circular reference is emitted as two records covering half"
            " of it each, which a per-record coverage floor discards; pooled, it scores"
            " what it is. Replaces --min-identity / --min-query-coverage, and single-end"
            " only — mates are different molecules and are never pooled together."
        ),
    )
    # Both default to `_UNSET`, not to the threshold, so "omitted" is distinguishable
    # from "given" — passing either without --circular-gate is refused rather than
    # silently ignored.
    p_ft_build.add_argument(
        "--circular-min-coverage",
        type=_proportion_arg,
        default=_UNSET,
        help=(
            "Minimum proportion of a read that one reference must explain, pooled over"
            f" the read's records, under --circular-gate (default {CIRCULAR_MIN_COVERAGE})."
        ),
    )
    p_ft_build.add_argument(
        "--circular-min-identity",
        type=_proportion_or_none_arg,
        default=_UNSET,
        help=(
            "Minimum pooled sequence identity a read must clear against a reference under"
            f" --circular-gate (default {CIRCULAR_MIN_IDENTITY}), or 'none' to gate on"
            " coverage and strand alone. Needs an eqx (=/X) CIGAR; the build refuses"
            " rather than silently drop reads it cannot score."
        ),
    )
    p_ft_build.add_argument(
        "--format",
        choices=TABLE_FORMATS,
        default=DEFAULT_TABLE_FORMAT,
        help=(
            f"Table format ({DEFAULT_TABLE_FORMAT} by default). Both carry the same"
            " numbers, so this is a choice of what reads the file next: parquet for"
            " dataframe tooling, biom for the microbiome tools that require it."
        ),
    )
    p_ft_build.add_argument(
        "--output",
        type=Path,
        required=True,
        help=(
            "Where to write the table. The rest of the bundle is named after it —"
            " <stem>.exported-identifier.json and <stem>.manifest.json always, plus"
            " whatever --taxonomy and --tree add. None is overwritten if it exists,"
            " and a failure part-way leaves none of them behind."
        ),
    )
    p_ft_build.add_argument(
        "--data-plane-url",
        required=True,
        help=(
            "gRPC URL of the data plane the alignment and reference lengths stream from"
            " (e.g. grpc+tls://qiita.example.com:443, or grpc://<host>:50051 on-host)."
        ),
    )
    p_ft_build.set_defaults(handler=_handle_feature_table_build)

    # `feature-table select` — a table of stored values over a cohort, read from
    # `/feature-table` and written straight from its sparse rows.
    p_ft_select = p_feature_table_sub.add_parser(
        "select",
        help=(
            "Write a feature table of the values a method's runs stored, over a study's"
            " prep_samples or the prep_samples of named biosamples, with the map needed to"
            " read it"
        ),
    )
    p_ft_select.add_argument(
        "--method",
        required=True,
        choices=SELECT_METHOD_CHOICES,
        help="The method whose stored values make the table.",
    )
    p_ft_select.add_argument(
        "--value",
        choices=SELECT_VALUE_CHOICES,
        help=(
            "Which of the method's stored values the table carries; needed when the method"
            f" stores more than one ({SELECT_VALUE_HELP})."
        ),
    )
    p_ft_select.add_argument(
        "--parameter",
        action="append",
        metavar="KEY=VALUE",
        help=(
            "Draw only on runs with this setting (repeatable). The method's runs over the"
            " cohort must agree on the settings that make features comparable; when they"
            " do not, the refusal lists the ones found to choose from. A reference setting"
            f" ({SORTMERNA_REFERENCE_PARAMETER}, {SYLPH_REFERENCE_PARAMETER}) takes its name"
            " and version as JSON:"
            f""" {SYLPH_REFERENCE_PARAMETER}='{{"name": "NAME", "version": "VERSION"}}'."""
        ),
    )
    select_cohort = p_ft_select.add_mutually_exclusive_group(required=True)
    select_cohort.add_argument(
        "--study",
        metavar="VALUE",
        help="Every prep_sample of this study that a matching run processed; --key names the kind.",
    )
    select_cohort.add_argument(
        "--biosample",
        metavar="VALUE",
        nargs="+",
        help=(
            "Every prep_sample of these biosamples that a matching run processed, each named"
            " by --key; a biosample with no prep_sample that a matching run processed is"
            " refused."
        ),
    )
    p_ft_select.add_argument(
        "--taxonomy",
        nargs=2,
        metavar=("NAME", "VERSION"),
        help=(
            "Also write <stem>.taxonomy.parquet: each feature's lineage under the reference"
            " with this name and version (`qiita reference list`). A feature the reference"
            " does not classify has NULL ranks rather than being left out."
        ),
    )
    p_ft_select.add_argument(
        "--classified-only",
        action="store_true",
        help=(
            "Keep only the features that the --taxonomy reference classifies at one rank or"
            " more, in the table, its sequences (if any) and its lineage. Done on this machine, on"
            " the table it downloaded; the identifier map still names every column, and"
            " the manifest records how many features were dropped."
        ),
    )
    p_ft_select.add_argument(
        _KEY_FLAG,
        choices=SELECT_KEY_CHOICES,
        help=f"The kind of identifier --study or --biosample names (default {EXPORT_ENTITY_ID}).",
    )
    p_ft_select.add_argument(
        "--format",
        choices=TABLE_FORMATS,
        default=DEFAULT_TABLE_FORMAT,
        help=f"Table format (default {DEFAULT_TABLE_FORMAT}).",
    )
    p_ft_select.add_argument(
        "--output",
        type=Path,
        required=True,
        help=(
            "Where to write the table. The rest of the bundle is named after it:"
            " <stem>.exported-identifier.json, <stem>.manifest.json,"
            " <stem>.sequences.parquet for a method whose features are sequences and, with"
            " --taxonomy, <stem>.taxonomy.parquet."
        ),
    )
    p_ft_select.set_defaults(handler=_handle_feature_table_select)

    p_ticket = sub.add_parser("ticket", help="Work-ticket operations")
    p_ticket_sub = p_ticket.add_subparsers(dest="ticket_cmd", required=True)
    p_ticket_submit = p_ticket_sub.add_parser(
        "submit",
        help="Submit a work-ticket for an action (POST /work-ticket)",
    )
    p_ticket_submit.add_argument("--action-id", required=True)
    p_ticket_submit.add_argument("--action-version", required=True)
    # Scope-target shape is a discriminated union; the smoke path is
    # prep_sample-scoped (fastq-to-parquet). --prep-sample-idx is the
    # convenience flag for that common case; --scope-target-json is the
    # escape hatch for non-prep_sample scope kinds. Exactly one is required.
    target_group = p_ticket_submit.add_mutually_exclusive_group(required=True)
    target_group.add_argument(
        "--prep-sample-idx",
        type=int,
        help=(
            "Submit a prep_sample-scoped ticket against this prep_sample_idx."
            " Constructs scope_target={kind:prep_sample, prep_sample_idx:N}."
        ),
    )
    target_group.add_argument(
        "--scope-target-json",
        help=(
            "The scope_target as a JSON object — escape hatch for"
            " non-prep_sample scope kinds (study_prep, reference). Name a reference"
            ' as \'{"kind": "reference", "reference": {"name": N, "version": V}}\'.'
        ),
    )
    p_ticket_submit.add_argument(
        "--context-json",
        help=(
            "Action context as a JSON object (validated server-side against"
            " the action's context_schema). For fastq-to-parquet, paired-end:"
            ' \'{"fastq_path": "/abs/filename_prefix_R1.fastq",'
            ' "reverse_fastq_path": "/abs/filename_prefix_R2.fastq"}\', or one'
            ' file holding both mates: \'{"fastq_path": "/abs/filename_prefix.fastq",'
            ' "interleaved": true}\' (every read id must end in /1 or /2, and reads'
            " without a mate in the file are dropped) — each"
            " fastq basename must start with the sequenced-sample's"
            " --pool-item-id. Name a reference as"
            ' \'{"sylph_reference": {"name": N, "version": V}}\', the form'
            " `ticket status` prints; it is sent as the sylph_reference_idx the"
            " action takes."
        ),
    )
    p_ticket_submit.add_argument(
        "--mem-gb",
        type=int,
        help=(
            "Per-run memory floor (GB) for this ticket's SLURM steps: raises any"
            " step whose baseline is below it, bounded by the action's mem"
            " ceiling. Requires wet_lab_admin / system_admin; omit to use each"
            " step's workflow default."
        ),
    )
    _add_follow_on_args(p_ticket_submit)
    p_ticket_submit.set_defaults(handler=_handle_ticket_submit)

    p_ticket_status = p_ticket_sub.add_parser(
        "status",
        help="Read a work-ticket's status (GET /work-ticket/{idx})",
    )
    p_ticket_status.add_argument(
        "work_ticket_idx",
        type=int,
        help="Work-ticket idx returned by `qiita ticket submit`.",
    )
    p_ticket_status.set_defaults(handler=_handle_ticket_status)

    p_ticket_run = p_ticket_sub.add_parser(
        "run",
        help="Resume/retry a work-ticket — reset a FAILED ticket and re-dispatch, "
        "skipping already-completed steps (POST /work-ticket/{idx}/run)",
    )
    p_ticket_run.add_argument(
        "work_ticket_idx",
        type=int,
        help="Work-ticket idx to resume (from `qiita ticket submit` / `status`).",
    )
    p_ticket_run.set_defaults(handler=_handle_ticket_run)

    p_ticket_list = p_ticket_sub.add_parser(
        "list",
        help="List work-tickets with their current compute placement (GET /work-ticket)",
    )
    p_ticket_list.add_argument(
        "--state",
        choices=[s.value for s in WorkTicketState],
        help="Filter to a single lifecycle state.",
    )
    p_ticket_list.add_argument(
        "--active",
        action="store_true",
        help="Only non-terminal tickets (pending / queued / processing).",
    )
    p_ticket_list.add_argument(
        "--all",
        dest="all_tickets",
        action="store_true",
        help="All originators' tickets (requires wet_lab_admin+); default is your own.",
    )
    p_ticket_list.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help=(
            "Only tickets that touch this sequenced_pool: pool-scoped, on one of its"
            " prep_samples, or on a block covering one of them."
        ),
    )
    p_ticket_list.add_argument(
        "--prep-sample-idx",
        type=int,
        help="Only tickets scoped to this prep_sample.",
    )
    p_ticket_list.add_argument(
        "--action-id",
        help="Only tickets for this action_id (e.g. read-mask), across every version.",
    )
    p_ticket_list.add_argument(
        "--failure-type",
        choices=[t.value for t in FailureType],
        help="Only FAILED tickets whose failure was of this type.",
    )
    p_ticket_list.add_argument(
        "--study",
        type=_common.study_handle_or_classic_id_arg,
        metavar=f"{STUDY_EXPORT_PREFIX}<n>|CLASSIC_ID",
        help=(
            "Only tickets whose target reaches this study: on the study itself, or on"
            " a prep_sample, pool or block whose prep_samples are linked to it."
            f" Takes the study's handle ({STUDY_EXPORT_PREFIX}<n>) or a classic study id."
            " A study that you cannot read is refused, as `GET /study/{idx}` refuses it."
        ),
    )
    p_ticket_list.add_argument(
        "--follow-on-error",
        action="store_true",
        help=(
            "Only completed tickets whose follow-on was refused (follow_on_error set),"
            " leaving out those you dismissed with `qiita ticket dismiss`. The server"
            " refuses it with --dismissed yes, --active, --failure-type, or a --state"
            " other than completed."
        ),
    )
    p_ticket_list.add_argument(
        "--dismissed",
        choices=["yes", "no"],
        help=(
            "yes: only tickets that you dismissed with `qiita ticket dismiss` in their"
            " current state; no: leave those out. Default: no filter."
        ),
    )
    p_ticket_list.add_argument(
        "--limit",
        type=int,
        help=(
            f"Max tickets to return (server default {WORK_TICKET_LIST_DEFAULT_LIMIT},"
            f" max {WORK_TICKET_LIST_MAX_LIMIT})."
        ),
    )
    p_ticket_list.set_defaults(handler=_handle_ticket_list)

    p_ticket_steps = p_ticket_sub.add_parser(
        "steps",
        help=(
            "List a work-ticket's step attempts, each with its state and, when it"
            " failed, its failure kind and reason (GET /work-ticket/{idx}/step)"
        ),
    )
    p_ticket_steps.add_argument(
        "work_ticket_idx",
        type=int,
        help="Work-ticket idx returned by `qiita ticket submit`.",
    )
    p_ticket_steps.set_defaults(handler=_handle_ticket_steps)

    p_ticket_dismiss = p_ticket_sub.add_parser(
        "dismiss",
        help=(
            'Take one of your tickets off "needs your attention": a failed ticket'
            " held for a redrive (failure_type retriable), or a completed ticket whose"
            " follow-on was refused (POST /work-ticket/{idx}/dismiss). The ticket and"
            " its failure stay readable; a rerun of a failed or canceled ticket lists"
            " it again if it fails again. Only the ticket's originator may dismiss it."
        ),
    )
    p_ticket_dismiss.add_argument(
        "work_ticket_idx",
        type=int,
        help="Work-ticket idx to dismiss.",
    )
    p_ticket_dismiss.set_defaults(handler=_handle_ticket_dismiss)

    p_ticket_summary = p_ticket_sub.add_parser(
        "summary",
        help=(
            "Print your own tickets' counts by state, the tickets running now, and the"
            " tickets that need your attention (GET /work-ticket/summary). Each list"
            f" holds at most {WORK_TICKET_LIST_MAX_LIMIT} tickets, newest first, and says"
            " when it holds fewer than its total."
        ),
    )
    p_ticket_summary.set_defaults(handler=_handle_ticket_summary)

    p_ticket_redrive = p_ticket_sub.add_parser(
        "redrive",
        help=(
            "Redrive many tickets at once, as `ticket run` does one: select FAILED"
            " (or CANCELLED) tickets with the `ticket list` filters and POST"
            " /work-ticket/{idx}/run for each, one at a time. Dry-run by default;"
            " pass --execute to redrive. Prints a JSON report on stdout, or on"
            " stderr with exit 1 when any selected ticket was not redriven."
        ),
    )
    p_ticket_redrive.add_argument(
        "--state",
        # PENDING is not offered: `/run` re-dispatches only a PENDING ticket whose
        # create-time dispatch was lost, which a selector cannot tell from one
        # that is dispatching now.
        choices=sorted(REDRIVABLE_WORK_TICKET_STATES),
        default=WorkTicketState.FAILED.value,
        help="Which state to select (default: failed).",
    )
    p_ticket_redrive.add_argument(
        "--failure-type",
        choices=[t.value for t in FailureType],
        help="Only FAILED tickets whose failure was of this type.",
    )
    p_ticket_redrive.add_argument(
        "--all",
        dest="all_tickets",
        action="store_true",
        help="All originators' tickets (requires wet_lab_admin+); default is your own.",
    )
    p_ticket_redrive.add_argument(
        "--sequenced-pool-idx",
        type=int,
        help="Only tickets that touch this sequenced_pool (as `ticket list`).",
    )
    p_ticket_redrive.add_argument(
        "--prep-sample-idx",
        type=int,
        help="Only tickets scoped to this prep_sample.",
    )
    p_ticket_redrive.add_argument(
        "--action-id",
        help="Only tickets for this action_id, across every version.",
    )
    p_ticket_redrive.add_argument(
        "--limit",
        type=int,
        help=(
            f"Max tickets to select (server default {WORK_TICKET_LIST_DEFAULT_LIMIT},"
            f" max {WORK_TICKET_LIST_MAX_LIMIT}). A selection larger than this is"
            " refused rather than redriven in part."
        ),
    )
    p_ticket_redrive.add_argument(
        "--execute",
        action="store_true",
        help="Redrive the selected tickets (default: dry-run, print the selection only).",
    )
    p_ticket_redrive.add_argument(
        "--rate",
        type=float,
        default=0.0,
        dest="rate_seconds",
        help="Seconds to sleep between redrives (default: 0).",
    )
    p_ticket_redrive.add_argument(
        "--max-inflight",
        type=int,
        default=DEFAULT_FANOUT_MAX_INFLIGHT,
        help=(
            "Redriven tickets allowed to be pending, queued or processing at once;"
            " the next waits for one to finish (default: the control plane's default"
            f" fan-out cap, {DEFAULT_FANOUT_MAX_INFLIGHT})."
        ),
    )
    p_ticket_redrive.add_argument(
        "--poll-seconds",
        type=float,
        default=10.0,
        help="Seconds between reads of the redriven tickets' states while waiting (default: 10).",
    )
    p_ticket_redrive.set_defaults(handler=_handle_ticket_redrive)

    p_ticket_logs = p_ticket_sub.add_parser(
        "logs",
        help="Read a step attempt's stdout/stderr tail "
        "(GET /work-ticket/{idx}/step/{step_index}/logs)",
    )
    p_ticket_logs.add_argument(
        "work_ticket_idx",
        type=int,
        help="Work-ticket idx returned by `qiita ticket submit`.",
    )
    p_ticket_logs.add_argument(
        "--step-index",
        type=int,
        required=True,
        help="0-based index of the step in the action's steps: list.",
    )
    p_ticket_logs.add_argument(
        "--attempt",
        type=int,
        help="Step attempt to read (default: the latest recorded attempt).",
    )
    p_ticket_logs.add_argument(
        "--tail-lines",
        type=int,
        help="Max lines of each stream to return (server default 200, max 5000).",
    )
    p_ticket_logs.set_defaults(handler=_handle_ticket_logs)

    p_action = sub.add_parser("action", help="Workflow actions")
    p_action_sub = p_action.add_subparsers(dest="action_cmd", required=True)
    p_action_list = p_action_sub.add_parser(
        "list",
        help=(
            "List the actions that you may submit a work ticket for, with the action_id"
            " and action_version that `qiita ticket submit` takes (GET /action)"
        ),
    )
    p_action_list.set_defaults(handler=_handle_action_list)

    p_reference = sub.add_parser("reference", help="Reference-data lifecycle operations")
    p_reference_sub = p_reference.add_subparsers(dest="reference_cmd", required=True)
    p_reference_list = p_reference_sub.add_parser(
        "list",
        help=(
            "List references (name/version/status/is_host + built index types),"
            " with optional filters — discover the name and version for --host-rype-reference etc."
        ),
    )
    p_reference_list.add_argument(
        "--host", action="store_true", help="Only host references (is_host=true)"
    )
    p_reference_list.add_argument(
        "--active",
        action="store_true",
        help="Only ACTIVE references (ready to use)",
    )
    p_reference_list.add_argument(
        "--index-type",
        dest="index_type",
        choices=(HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2),
        help="Only references carrying this built index type",
    )
    p_reference_list.set_defaults(handler=_handle_reference_list)
    p_reference_load = p_reference_sub.add_parser(
        "load",
        help=("Upload FASTA + optional inputs and run the reference-add workflow end-to-end"),
    )
    p_reference_load.add_argument(
        "--name", required=True, help="Reference name (paired with --version)"
    )
    p_reference_load.add_argument(
        "--version", required=True, help="Reference version (paired with --name)"
    )
    p_reference_load.add_argument(
        "--kind",
        default="sequence_reference",
        choices=("sequence_reference", "taxonomy_authority", "artifact_sequence_set"),
        help="Reference kind for newly-created references (default: sequence_reference)",
    )
    p_reference_load.add_argument(
        "--resume",
        action="store_true",
        help=(
            "Load into the existing reference named by --name/--version instead of"
            " creating it. Without --resume, a name and version already taken are refused."
        ),
    )
    p_reference_load.add_argument(
        "--host",
        action="store_true",
        help=(
            "Mark the reference as a host (is_host=true) and run host-reference-add,"
            " which builds the rype + minimap2 host-filter indexes. Requires --taxonomy."
        ),
    )
    p_reference_load.add_argument(
        "--shard-index",
        action="store_true",
        dest="shard_index",
        help=(
            "Build per-shard ANALYSIS aligner indexes (minimap2 + bowtie2) on a plain"
            " reference, plus the ONE whole-reference rype router: after ingest,"
            " plan-shards fans out one build per lineage-sorted shard (loading ->"
            " indexing -> active). Requires --taxonomy and --genome-map; mutually"
            " exclusive with --host."
        ),
    )
    # FASTA source: --fasta (remote DoPut upload) XOR --fasta-manifest (--local
    # by-path). Neither is argparse-required because exactly which one applies
    # depends on --local; the entry point enforces the XOR and the
    # per-mode requirement with clear messages.
    p_reference_load.add_argument(
        "--fasta",
        type=Path,
        help="Single FASTA to stream over DoPut (remote ingest; omit under --local)",
    )
    p_reference_load.add_argument(
        "--local",
        action="store_true",
        help=(
            "Ingest FASTA by path instead of DoPut: stage the files listed in"
            " --fasta-manifest (and pass companions as raw paths) to the"
            " local-(host-)reference-add workflow. No --data-plane-url needed."
        ),
    )
    p_reference_load.add_argument(
        "--fasta-manifest",
        type=Path,
        dest="fasta_manifest",
        help=(
            "Under --local: absolute path to a manifest listing one absolute"
            " FASTA path per line (blank lines and `#` comments ignored)."
        ),
    )
    p_reference_load.add_argument("--taxonomy", type=Path)
    p_reference_load.add_argument("--tree", type=Path)
    p_reference_load.add_argument("--jplace", type=Path)
    p_reference_load.add_argument("--genome-map", type=Path, dest="genome_map")
    p_reference_load.add_argument(
        "--allow-genome-conflicts",
        action="store_true",
        help=(
            "Write --genome-map's links even for a sequence that is already linked to"
            " genomes only under other names. Without it such a load is refused before"
            " any link is written, listing the sequences: sequences are shared across"
            " references, so the new name would become a second genome for the sequence"
            " in every reference that holds it. Use it when the new names are intended,"
            " such as a sequence shared by two organisms. To retry a refused load, pass"
            " the same --name and --version with --resume."
        ),
    )
    # Index selection + build params, scoped by index type: rype knobs apply to
    # --host ONLY (a sharded reference's routing index is the auto-built
    # whole-reference router, not a per-shard rype); minimap2 knobs to --host OR
    # --shard-index; --no-bowtie2-index to --shard-index only. Default builds
    # every applicable index; the opt-out flags skip one (the entry point rejects
    # building none). --minimap2-preset tunes the HOST builder only; a sharded
    # reference's per-shard .mmi is always built with the fixed map-hifi preset.
    # GFF3 of per-interval annotations on the FASTA's sequences (a plasmid map
    # naming each SynDNA insert's window; a genome's gene coordinates). Each
    # interval is minted its own feature_idx so it can key a feature table while
    # reads align to its parent sequence.
    p_reference_load.add_argument("--gff", type=Path)
    p_reference_load.add_argument(
        "--no-rype-index",
        action="store_true",
        help=(
            "With --host: skip the rype host-filter index. Cannot be combined with"
            " --no-minimap2-index such that neither host index is built."
        ),
    )
    p_reference_load.add_argument(
        "--no-minimap2-index",
        action="store_true",
        help=(
            "With --host/--shard-index: skip the minimap2 index. Cannot be combined"
            " with the other --no-*-index flags such that none is built."
        ),
    )
    p_reference_load.add_argument(
        "--no-bowtie2-index",
        action="store_true",
        dest="no_bowtie2_index",
        help=(
            "With --shard-index: skip the bowtie2 per-shard analysis index (bowtie2 is"
            " analysis-only, so this does not apply to --host)."
        ),
    )
    p_reference_load.add_argument(
        "--rype-w",
        type=int,
        help="With --host: rype minimizer window `w` (default 20).",
    )
    p_reference_load.add_argument(
        "--minimap2-preset",
        choices=MINIMAP2_HOST_PRESETS,
        help=(
            "With --host only: minimap2 preset baked into the host .mmi index (default"
            " sr). Not allowed with --shard-index (per-shard .mmi is fixed at map-hifi)."
        ),
    )
    p_reference_load.add_argument(
        "--data-plane-url",
        help=(
            "gRPC URL of the data plane. From off the deploy host use the public "
            "TLS edge (e.g. grpc+tls://qiita.example.com:443); grpc://<host>:50051 "
            "is the direct/on-host form. Required for remote ingest; ignored (and "
            "optional) under --local."
        ),
    )
    p_reference_load.add_argument(
        "--no-watch",
        action="store_true",
        help="Submit the work_ticket and exit without polling. Default polls until terminal.",
    )
    p_reference_load.add_argument(
        "--poll-interval",
        type=_positive_seconds_arg,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help="Seconds between work_ticket polls under --watch (default: %(default)s)",
    )
    p_reference_load.add_argument(
        "--timeout",
        type=_non_negative_seconds_arg,
        default=DEFAULT_POLL_TIMEOUT_SECONDS,
        help="Max seconds to wait for the work_ticket under --watch (default: %(default)s)",
    )
    p_reference_load.add_argument(
        "--mem-gb",
        type=int,
        help=(
            "Per-run memory floor (GB) for the workflow's SLURM steps: raises any"
            " step whose baseline is below it, bounded by the action's mem"
            " ceiling. Use for a genome-scale reference (e.g. a human host"
            " genome) that OOMs the conservative default. Requires"
            " wet_lab_admin / system_admin."
        ),
    )
    p_reference_load.set_defaults(handler=_handle_reference_load)

    # `reference export` — pull specific genomes' sequences to FASTA.gz or
    # Parquet. A user feature (reference:read — both the member route and the
    # reference DoGet ticket route accept it), and the end-to-end verification that
    # a genome round-trips with all its contigs incl. a shared plasmid. One output
    # file per genome: <name>_<version>.<genome_idx>.{fasta.gz|parquet} (`_export_file_stem`).
    p_reference_export = p_reference_sub.add_parser(
        "export",
        help="Export one or more genomes' sequences (FASTA.gz or Parquet)",
    )
    add_reference_argument(
        p_reference_export,
        "--reference",
        dest="reference",
        required=True,
        help="The reference holding the genomes, by name and version.",
    )
    p_reference_export.add_argument(
        "--genome-idx",
        type=int,
        action="append",
        required=True,
        dest="genome_idx",
        help="Genome to export; repeat for several (one file per genome).",
    )
    p_reference_export.add_argument(
        "--format",
        choices=_EXPORT_FORMATS,
        default="fasta",
        help=(
            "fasta (default) → gzipped FASTA, headers = the reference's accessions,"
            " sequences reassembled from chunks; parquet → the raw"
            " reference_sequence_chunks rows (feature_idx, chunk_index, chunk_data)."
            " Exported bytes are the stored original strand of the representative"
            " record (reverse-complement-equal inputs collapse to one feature_idx)."
        ),
    )
    p_reference_export.add_argument("--output-dir", type=Path, required=True, dest="output_dir")
    p_reference_export.add_argument(
        "--data-plane-url",
        required=True,
        help=(
            "gRPC URL of the data plane the sequence bytes stream from (e.g."
            " grpc+tls://qiita.example.com:443, or grpc://<host>:50051 on-host)."
        ),
    )
    p_reference_export.set_defaults(handler=_handle_reference_genome_export)

    # `reference exclusion list` — the reference:read query surface any user can
    # run to see what the global blocklist filtered from their feature table
    # (add/remove live under qiita-admin; see cli/_reference_exclusion.py).
    add_user_exclusion_subparsers(p_reference_sub)
    # `reference host-contig-flag list`; add/remove live under qiita-admin.
    add_user_host_contig_flag_subparsers(p_reference_sub)
    add_user_reference_derivation_subparsers(p_reference_sub)
    # `host-filter-profile list / history`; repoint lives under qiita-admin.
    add_user_host_filter_profile_subparsers(sub)

    p_prep_protocol = sub.add_parser(
        "prep-protocol", help="Prep-protocol discovery (idxes for --prep-protocol-idx)"
    )
    p_prep_protocol_sub = p_prep_protocol.add_subparsers(dest="prep_protocol_cmd", required=True)
    p_prep_protocol_list = p_prep_protocol_sub.add_parser(
        "list", help="List prep protocols (idx/name/retired) for --prep-protocol-idx"
    )
    p_prep_protocol_list.add_argument(
        "--all",
        action="store_true",
        dest="include_retired",
        help="Include retired protocols (default: only non-retired)",
    )
    p_prep_protocol_list.set_defaults(handler=_handle_prep_protocol_list)

    p_missing_value_reason = sub.add_parser(
        "missing-value-reason", help="Missing-value reason discovery (read-only)"
    )
    p_missing_value_reason_sub = p_missing_value_reason.add_subparsers(
        dest="missing_value_reason_cmd", required=True
    )
    p_missing_value_reason_list = p_missing_value_reason_sub.add_parser(
        "list",
        help="List the reasons a metadata file may write in place of a field's value",
    )
    p_missing_value_reason_list.set_defaults(
        handler=_handle_read,
        read_path=f"{PATH_MISSING_VALUE_REASON_PREFIX}{PATH_MISSING_VALUE_REASON_ROOT}",
        read_idx_arg=None,
    )

    p_submit_bcl = sub.add_parser(
        "submit-bcl-convert",
        help=(
            "Bundled operator gesture for the bcl-convert workflow: mint"
            " (or reuse) a sequencing-run row, attach a sequenced-pool"
            " with the preflight blob, and submit the work-ticket against"
            " the pool."
        ),
        description=(
            "Submit a bcl-convert work-ticket end-to-end. The instrument run"
            " ID and model are read from the --bcl-input-dir's RunInfo.xml and"
            " the serial number resolved against the vendored Illumina prefix"
            " table (qiita_common.illumina); serial numbers from unsupported"
            " families"
            " (HiSeq1500, HiSeq3000, NextSeq, NovaSeqXPlus) and from PacBio"
            " fail-fast before any server round-trip. All three server-side"
            " calls are find-or-create on their natural keys, so a re-run"
            " after a partial failure converges on the existing rows without"
            " operator cleanup."
        ),
    )
    p_submit_bcl.add_argument(
        "--bcl-input-dir",
        type=Path,
        required=True,
        help=(
            "Absolute path to the Illumina BCL run folder; it must contain a"
            " top-level RunInfo.xml so the reader can derive the"
            " instrument_run_id + instrument_model. This same path is passed"
            " through as action_context.bcl_input_dir on the resulting"
            " work-ticket; the orchestrator binds its parent directory into"
            " the bcl-convert container at submit time."
        ),
    )
    p_submit_bcl.add_argument(
        "--preflight-blob",
        type=Path,
        required=True,
        help=(
            "Path to the local kl-run-preflight SQLite file. The CLI reads"
            " it (refuses empty), base64-encodes the bytes, and attaches the"
            " blob to the sequenced-pool row. The pool find-or-create key is"
            " the preflight *content* (its SHA-256), so the same bytes"
            " re-uploaded under any filename resolve to the same pool; the"
            " file basename is stored as run_preflight_filename for reference"
            " only."
        ),
    )
    p_submit_bcl.add_argument(
        "--prep-protocol-idx",
        type=int,
        required=True,
        help=(
            "Qiita prep_protocol_idx to record on every prep_sample this"
            " submission creates. Applied uniformly across the pool."
        ),
    )
    p_submit_bcl.add_argument(
        "--force",
        action="store_true",
        help=(
            "Submit anyway when a COMPLETED demux ticket (bcl-convert, golay-demux or"
            " golay-demux-fastq, any version) already exists for this pool, instead of"
            f" being refused. {FORCE_RESUBMIT_EXPLANATION}"
        ),
    )
    _add_sequenced_pool_idx_flag(p_submit_bcl)
    p_submit_bcl.set_defaults(handler=_handle_submit_bcl_convert)

    p_submit_reads = sub.add_parser(
        "submit-reads",
        help=(
            "Load one prep_sample's reads from THIS machine: upload the FASTQ(s) or BAM"
            " to the data plane, then submit the ingest work-ticket against them."
        ),
        description=(
            "For reads that live on the machine you are typing on rather than on"
            " the cluster's filesystem. The file is streamed to the data plane over"
            " Flight, byte-exact and without decompressing a .gz, and the ticket"
            " names the resulting upload handle instead of a path. Naming a host"
            " path directly requires wet_lab_admin or system_admin, so this is the"
            " route for a regular user — and the only route for anyone whose reads"
            " are not on a filesystem the cluster mounts."
            " FASTQ goes to fastq-to-parquet, BAM to bam-to-parquet."
            " The uploaded basename must be the sequenced-sample's --pool-item-id"
            " followed by '_' or '.', the same rule a path-named submission obeys."
        ),
    )
    p_submit_reads.add_argument(
        "--prep-sample-idx",
        type=int,
        required=True,
        help="The prep_sample these reads belong to.",
    )
    reads_source = p_submit_reads.add_mutually_exclusive_group(required=True)
    reads_source.add_argument(
        "--fastq",
        type=Path,
        help="Forward (R1) FASTQ on this machine. Plain or .gz.",
    )
    reads_source.add_argument(
        "--bam",
        type=Path,
        help=(
            "Unaligned basecaller uBAM (PacBio HiFi / ONT) on this machine."
            " Declared unaligned to the loader, which trusts the declaration"
            " rather than checking it — an aligned BAM is loaded, not refused."
        ),
    )
    p_submit_reads.add_argument(
        "--reverse-fastq",
        type=Path,
        help="Reverse (R2) FASTQ for paired-end input. Not valid with --bam.",
    )
    p_submit_reads.add_argument(
        "--data-plane-url",
        help=(
            "gRPC URL of the data plane the reads are streamed to. From off the"
            " deploy host use the public TLS edge (e.g."
            " grpc+tls://qiita.example.com:443); grpc://<host>:50051 is the"
            " direct/on-host form."
        ),
    )
    p_submit_reads.add_argument(
        "--no-watch",
        action="store_true",
        help="Submit the work_ticket and exit without polling. Default polls until terminal.",
    )
    p_submit_reads.add_argument(
        "--poll-interval-seconds",
        type=_positive_seconds_arg,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help="Seconds between work_ticket polls under --watch (default: %(default)s)",
    )
    p_submit_reads.add_argument(
        "--timeout-seconds",
        type=_non_negative_seconds_arg,
        default=DEFAULT_POLL_TIMEOUT_SECONDS,
        help="Max seconds to wait for the work_ticket under --watch (default: %(default)s)",
    )
    p_submit_reads.set_defaults(handler=_handle_submit_reads)

    p_ena_import = sub.add_parser(
        "submit-ena-import",
        help="Submit a batch ENA import of studies or runs (POST /ena-import-batch)",
        description=(
            "Submit one or more INSDC STUDY accessions (PRJNA/PRJEB/PRJDB/ERP/SRP/DRP)"
            " and/or RUN accessions (SRR/ERR/DRR) for import: each study becomes one"
            " qiita.study with its runs registered and downloaded via the"
            " download-ena-study workflow, and a run accession imports only that"
            " run, into its study. Accessions may be given"
            " positionally or via --from-file (one per line; blank lines and"
            " whole-line '#' comments are skipped — a line may not carry an inline"
            " comment or more than one accession). Requires wet_lab_admin or"
            " system_admin."
        ),
    )
    p_ena_import.add_argument(
        "accessions",
        nargs="*",
        help="INSDC study or run accession(s), e.g. PRJEB11419 or ERR1074767."
        " Not valid with --from-file.",
    )
    p_ena_import.add_argument(
        "--from-file",
        type=Path,
        help="Read accessions from FILE instead of the positional arguments, one per line.",
    )
    p_ena_import.add_argument(
        "--no-watch",
        action="store_true",
        help="Submit the batch and exit without polling. Default polls until every item"
        " is terminal.",
    )
    p_ena_import.add_argument(
        "--poll-interval-seconds",
        type=_positive_seconds_arg,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help="Seconds between batch polls under --watch (default: %(default)s)",
    )
    p_ena_import.add_argument(
        "--timeout-seconds",
        type=_non_negative_seconds_arg,
        default=DEFAULT_POLL_TIMEOUT_SECONDS,
        help="Max seconds to wait for every item to reach a terminal state under --watch"
        " (default: %(default)s)",
    )
    p_ena_import.set_defaults(handler=_handle_submit_ena_import)

    p_ena_import_status = sub.add_parser(
        "ena-import-status",
        help="Read a batch ENA import's status (GET /ena-import-batch/{idx})",
    )
    p_ena_import_status.add_argument(
        "ena_import_batch_idx",
        type=int,
        help="Batch idx returned by `qiita submit-ena-import`.",
    )
    p_ena_import_status.set_defaults(handler=_handle_ena_import_status)

    p_ena_import_list = sub.add_parser(
        "ena-import-list",
        help="List batch ENA imports, newest first (GET /ena-import-batch). Use it to find"
        " a batch whose submit response was lost.",
    )
    p_ena_import_list.add_argument(
        "--mine", action="store_true", help="Only batches you submitted."
    )
    p_ena_import_list.add_argument(
        "--since",
        help="Only batches created at or after TS (ISO-8601 with timezone,"
        " e.g. 2026-11-04T10:00:00Z).",
    )
    p_ena_import_list.add_argument(
        "--limit",
        type=int,
        help=f"Max batches to return (server default {ENA_IMPORT_BATCH_LIST_DEFAULT_LIMIT},"
        f" max {ENA_IMPORT_BATCH_LIST_MAX_LIMIT}).",
    )
    p_ena_import_list.set_defaults(handler=_handle_ena_import_list)

    p_submit_pacbio = sub.add_parser(
        "submit-pacbio-ingest",
        help=(
            "Bundled operator gesture for PacBio HiFi ingest: mint (or reuse) a"
            " sequencing-run row, attach a sequenced-pool with the preflight blob,"
            " and fan out one bam-to-parquet ingest ticket per demultiplexed prep_sample."
        ),
        description=(
            "Submit PacBio HiFi ingest end-to-end. PacBio arrives already"
            " demultiplexed (one uBAM per barcode under"
            " {run_folder}/{smartcell}/hifi_reads/), so unlike bcl-convert there is"
            " no in-workflow demux: each prep_sample's BAM is located on disk by its"
            " barcode and loaded by its own bam-to-parquet ticket. A barcode reused"
            " across SMRT cells fails fast (the preflight now carries a SMRT-cell"
            " field, but until it is populated the reuse cannot be disambiguated)."
            " The run + pool are"
            " find-or-create and the per-prep_sample roster is create-missing, so"
            " re-running after a partial failure converges without cleanup —"
            " reusing what exists and retrying only the missing prep_samples/tickets."
        ),
    )
    p_submit_pacbio.add_argument(
        "--run-folder",
        type=Path,
        required=True,
        help=(
            "Absolute path to the PacBio run folder on the shared filesystem. Must"
            " contain per-SMRT-cell well subdirectories with"
            " hifi_reads/*.hifi_reads.<barcode>.bam demultiplexed reads. Each"
            " prep_sample's resolved BAM path is passed as action_context.bam_path on its"
            " bam-to-parquet ticket."
        ),
    )
    p_submit_pacbio.add_argument(
        "--preflight-blob",
        type=Path,
        required=True,
        help=(
            "Path to the local kl-run-preflight SQLite file. The CLI reads it"
            " (refuses empty), base64-encodes the bytes, and attaches the blob to"
            " the sequenced-pool row so a later read-mask submission can re-read the"
            " per-prep_sample protocol columns. Same content-addressed pool find-or-create"
            " as submit-bcl-convert."
        ),
    )
    p_submit_pacbio.add_argument(
        "--instrument-run-id",
        required=True,
        help=(
            "Instrument run identifier for the sequencing-run row (PacBio has no"
            " RunInfo.xml). The find-or-create key together with the platform."
        ),
    )
    p_submit_pacbio.add_argument(
        "--instrument-model",
        default=None,
        help=(
            "Optional PacBio instrument model (e.g. 'Revio'), recorded on the"
            " sequencing-run row. Omitted -> NULL (QC's polyG gating stays off for"
            " long reads regardless)."
        ),
    )
    p_submit_pacbio.add_argument(
        "--prep-protocol-idx",
        type=int,
        required=True,
        help=(
            "Qiita prep_protocol_idx to record on every prep_sample this"
            " submission creates. Applied uniformly across the pool (the preflight"
            " carries no Qiita prep_protocol identifier), mirroring"
            " submit-bcl-convert. NOT validated against the platform — passing a"
            " non-PacBio/short-read protocol here silently mislabels every"
            " prep_sample in the run, so double-check it is the intended long-read"
            " protocol."
        ),
    )
    p_submit_pacbio.set_defaults(handler=_handle_submit_pacbio_ingest)

    p_submit_golay = sub.add_parser(
        "submit-golay-demux",
        help=(
            "Bundled operator gesture for the golay-demux workflow (Rapid 16S):"
            " mint (or reuse) a sequencing-run row, attach a sequenced-pool with"
            " the preflight blob, and submit ONE pool-scoped golay-demux ticket"
            " over the run resolved from --instrument-run-id (or, in FASTQ mode, one"
            " golay-demux-fastq ticket over the named FASTQs)."
        ),
        description=(
            "Submit a golay-demux work-ticket end-to-end. The run folder is resolved"
            " from --instrument-run-id server-side; the ticket converts it with a"
            " dummy sheet (every decodable read to Undetermined, the Golay I1 emitted)"
            " and demuxes on the Golay barcode. In FASTQ mode (--index-reads) nothing is"
            " resolved and a golay-demux-fastq ticket demuxes the named FASTQs. The"
            " per-prep_sample Golay barcode_map is read from the preflight's"
            " amplicon_sample rows and carried in"
            " action_context; at run time the runner re-checks it against the"
            " preflight stored on the pool and fails the ticket if it differs. Run +"
            " pool are find-or-create and the per-prep_sample roster is create-missing, so a"
            " re-run after a partial failure converges without operator cleanup."
        ),
    )
    p_submit_golay.add_argument(
        "--instrument-run-id",
        required=True,
        help=(
            "The sequencing run id (the BCL run-folder name / RunInfo.xml <Run Id>)."
            " The control plane resolves it to the run folder and reads the instrument"
            " identity from RunInfo.xml, so the submitter names no host path. In FASTQ"
            " mode it is recorded as given."
        ),
    )
    p_submit_golay.add_argument(
        "--preflight-blob",
        type=Path,
        required=True,
        help=(
            "Path to the local kl-run-preflight SQLite file. The CLI reads it"
            " (refuses empty), builds the Golay barcode_map from its amplicon_sample"
            " rows, and attaches the blob to the sequenced-pool row. Same"
            " content-addressed pool find-or-create as submit-bcl-convert."
        ),
    )
    p_submit_golay.add_argument(
        "--prep-protocol-idx",
        type=int,
        required=True,
        help=(
            "Qiita prep_protocol_idx to FK every per-sample row to. Applied"
            " uniformly across the pool (the preflight carries no Qiita prep_protocol"
            " identifier), mirroring submit-bcl-convert."
        ),
    )
    p_submit_golay.add_argument(
        "--force",
        action="store_true",
        help=(
            "Re-submit even when a COMPLETED demux ticket (bcl-convert, golay-demux or"
            " golay-demux-fastq, any version) already exists for this pool (a re-run"
            " re-registers the pool's reads into the lake — DuckLake has no"
            " uniqueness). Requires wet_lab_admin or system_admin."
        ),
    )
    _add_sequenced_pool_idx_flag(p_submit_golay)
    p_submit_golay.add_argument(
        GOLAY_INDEX_READS_NOT_RC_FLAG,
        action="store_true",
        help=(
            "The run's index reads are the Golay codeword itself, not its reverse"
            " complement, so the demux matches each one as read instead of"
            " reverse-complementing it first (the ticket's index_reads_are_rc is false)."
            " Some legacy Qiita runs read the index this way. With or without this flag,"
            " the demux first checks up to a fixed number of the run's index reads, and"
            " refuses the run when more of them decode to a roster barcode in the other"
            " orientation than in the one the ticket uses, and the other orientation's"
            " count reaches a fixed minimum. The refusal says which way to resubmit."
            " Omitted: index reads are reverse-complemented."
        ),
    )
    fastq = p_submit_golay.add_argument_group(
        "FASTQ mode",
        "For a run whose multiplexed FASTQs already exist and that has no BCL folder"
        " (such as one carried over from legacy Qiita). --instrument-run-id is then"
        " taken as given rather than resolved to a run folder, and the ticket is"
        " golay-demux-fastq. The paths are absolute host paths, inside the directories"
        " that the deploy allows ingest from (PATH_INGEST_ROOTS).",
    )
    fastq.add_argument("--index-reads", default=None, help="The Golay index-read (I1) FASTQ.")
    fastq.add_argument("--forward-reads", default=None, help="The forward-read (R1) FASTQ.")
    fastq.add_argument(
        "--reverse-reads", default=None, help="The reverse-read (R2) FASTQ, if the run has one."
    )
    fastq.add_argument(
        "--instrument-model",
        default=None,
        help="The run's instrument model (e.g. 'Illumina MiSeq'); recorded on the sequencing run.",
    )
    _add_follow_on_args(p_submit_golay)
    p_submit_golay.set_defaults(handler=_handle_submit_golay_demux)

    p_delete_pool = sub.add_parser(
        "delete-sequenced-pool",
        help=(
            "Hard-delete a full sequenced_pool (one bcl-convert sample"
            " sheet's worth of prep_samples) and everything under it. Admin only."
        ),
        description=(
            "Delete a sequenced_pool: the pool row plus every"
            " sequenced_sample / prep_sample under it, their metadata, study"
            " links, and pool- and prep_sample-scoped work tickets, PLUS the DuckLake"
            " read and read_mask rows those prep_samples produced and their durable"
            " staged read copies on disk. Other DuckLake tables keep their rows for"
            " those prep_samples. The parent sequencing_run and the"
            " underlying biosamples are retained. Because each prep_sample is"
            " exclusive to this pool, deleting it removes those prep_samples from"
            " EVERY study they link to, not only one. Requires system_admin"
            " (sequenced_pool:delete). In-flight work tickets block the delete"
            " unconditionally; terminal tickets (completed/no_data/failed),"
            " published prep_samples, and ENA-submitted sequenced_samples block it unless"
            " --force is passed."
        ),
    )
    p_delete_pool.add_argument(
        "--sequencing-run-idx",
        type=int,
        required=True,
        help="The parent sequencing_run_idx the pool belongs to.",
    )
    p_delete_pool.add_argument(
        "--sequenced-pool-idx",
        type=int,
        required=True,
        help="The sequenced_pool_idx to purge.",
    )
    p_delete_pool.add_argument(
        "--force",
        action="store_true",
        help=(
            "Override the soft blocks: delete even when terminal"
            " (completed/no_data/failed) work tickets reference the pool,"
            " prep-samples are published into a study, or sequenced-samples carry an ENA"
            " accession. Does NOT override in-flight work tickets."
        ),
    )
    p_delete_pool.set_defaults(handler=_handle_delete_sequenced_pool)

    p_submit_hf = sub.add_parser(
        "submit-host-filter-pool",
        help=(
            "Bundled operator gesture: create one read mask per prep_sample over a"
            " pool's already-stored reads, host-filtering every prep_sample against"
            " the host reference(s) given on THIS submission."
        ),
        description=(
            "For every active sequenced_sample in --sequenced-pool-idx, submit a"
            " read-mask work-ticket: always-on QC (fastp-equivalent"
            " adapter/polyG/length trimming) followed by host filtering, recorded"
            " as a read_mask over the reads bcl-convert already stored — this"
            " command does NOT parse FASTQ or re-store reads. The host reference"
            " is a property of THIS filtering config, not of the prep_sample:"
            " --host-rype-reference (with optional --host-minimap2-reference)"
            " names the reference(s) every prep_sample in the pool is depleted against."
            " Omit them to run QC-only with host filtering disabled (a pass-through"
            " for the whole pool). Because reads are stored once and masks are"
            " separate, the SAME pool can be re-submitted later against a different"
            " host reference to produce a second, side-by-side mask — neither"
            " re-runs ingest. Each given reference is checked for ACTIVE status +"
            " its required index up front, so a misconfiguration aborts with zero"
            " side effects. The run's instrument_model is read once (GET"
            " /sequencing-run) and forwarded per prep_sample so QC's polyG step is"
            " gated correctly. The existing one-in-flight-per-prep_sample guard"
            " serializes concurrent masks of one prep_sample; submit a second"
            " host-reference mask once the first pool's tickets are terminal."
        ),
    )
    p_submit_hf.add_argument(
        "--sequencing-run-idx",
        type=int,
        required=True,
        help="sequencing_run_idx the pool belongs to (the route checks pool↔run).",
    )
    p_submit_hf.add_argument(
        "--sequenced-pool-idx",
        type=int,
        required=True,
        help="sequenced_pool_idx whose prep_samples to fan out over.",
    )
    add_reference_argument(
        p_submit_hf,
        "--host-rype-reference",
        dest="host_rype_reference",
        help=(
            "ACTIVE host reference whose rype (.ryxdi) index every prep_sample in"
            " the pool is depleted against for this submission. Omit to run the"
            " whole pool QC-only with host filtering disabled. Checked ACTIVE +"
            " carrying a rype index up front. Re-submitting the same pool against a"
            " different reference produces a second, side-by-side read mask."
        ),
    )
    add_reference_argument(
        p_submit_hf,
        "--host-minimap2-reference",
        dest="host_minimap2_reference",
        help=(
            "Optional ACTIVE host reference whose minimap2 (.mmi) index drives"
            " the second host-filter pass on rype's survivors. Requires"
            " --host-rype-reference. Omit for a rype-only host filter."
        ),
    )
    add_reference_argument(
        p_submit_hf,
        "--syndna-reference",
        dest="syndna_reference",
        help=(
            "ACTIVE reference whose minimap2 (.mmi) index identifies SynDNA"
            " spike-ins. REQUIRED for a PacBio absquant pool (sheet_type"
            " pacbio_absquant); rejected otherwise. Build it with --no-rype-index"
            " --minimap2-preset map-hifi (the spike-in inserts are the subject"
            " sequences; a read aligning to one is a spike-in)."
        ),
    )
    p_submit_hf.add_argument(
        "--force",
        action="store_true",
        help=(
            "Bypass per-prep_sample host-filter resolution entirely and apply the given"
            " --host-*-reference pool-wide, blanks included (with none given,"
            " disable host filtering pool-wide). The escape hatch for when a prep_sample's"
            " host_taxon_id metadata is wrong or absent and you know better."
        ),
    )
    p_submit_hf.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Resolve the pool and print what WOULD be submitted, per prep_sample, then"
            " exit without creating any ticket. The way to see a pool's host-filter"
            " plan before fanning out hundreds of tickets against it."
        ),
    )
    p_submit_hf.add_argument(
        "--only-missing",
        action="store_true",
        help=(
            "Skip prep_samples that already have a read-mask ticket (any state),"
            " submitting only those with none. Use to fill in a pool whose prior"
            " fan-out was interrupted, without duplicating already-submitted"
            " work. Off by default so re-submitting the whole pool against a"
            " different host reference still produces a side-by-side mask."
        ),
    )
    p_submit_hf.set_defaults(handler=_handle_submit_host_filter_pool)

    p_submit_block = sub.add_parser(
        "submit-block-mask-pool",
        help=(
            "Bulk-block variant of submit-host-filter-pool: mask a whole pool as"
            " fixed ~10M-read blocks (one work-ticket per block) instead of one"
            " ticket per prep_sample."
        ),
        description=(
            "Plan + submit a pool's read masking as bulk BLOCKS in a single server"
            " call. Same filtering semantics and preflight as"
            " submit-host-filter-pool — --host-rype-reference (with optional"
            " --host-minimap2-reference) names the reference(s) every prep_sample is"
            " depleted against, or omit both for a QC-only pass-through; each is"
            " checked ACTIVE + carrying its index up front — but the server"
            " partitions the pool by mask identity, tiles each partition into fixed"
            " ~10M-read blocks, and dispatches one block work-ticket per block."
            " Per-prep_sample completion is reconciled afterward. This shrinks the"
            " fan-out surface and gives each job a predictable input size. The mask"
            " a block produces is identical to the per-prep_sample read-mask of the same"
            " config, so the two paths interoperate."
        ),
    )
    p_submit_block.add_argument(
        "--sequencing-run-idx",
        type=int,
        required=True,
        help="sequencing_run_idx the pool belongs to (the route checks pool↔run).",
    )
    p_submit_block.add_argument(
        "--sequenced-pool-idx",
        type=int,
        required=True,
        help="sequenced_pool_idx whose prep_samples to tile into blocks.",
    )
    add_reference_argument(
        p_submit_block,
        "--host-rype-reference",
        dest="host_rype_reference",
        help=(
            "ACTIVE host reference whose rype (.ryxdi) index every prep_sample in the"
            " pool is depleted against. Omit to plan the whole pool QC-only."
        ),
    )
    add_reference_argument(
        p_submit_block,
        "--host-minimap2-reference",
        dest="host_minimap2_reference",
        help=(
            "Optional ACTIVE host reference whose minimap2 (.mmi) index drives"
            " the second host-filter pass. Requires --host-rype-reference."
        ),
    )
    p_submit_block.add_argument(
        "--force",
        action="store_true",
        help=(
            "Bypass per-prep_sample host-filter resolution and apply the given"
            " --host-*-reference pool-wide (with none given, disable host"
            " filtering pool-wide)."
        ),
    )
    p_submit_block.add_argument(
        "--only-missing",
        action="store_true",
        help=(
            "Skip prep_samples already carrying a completion gate for their resolved"
            " mask (applied server-side), so an interrupted plan re-runs only the"
            " gap. Off by default so a re-plan against a different host reference"
            " still tiles the whole pool."
        ),
    )
    p_submit_block.set_defaults(handler=_handle_submit_block_mask_pool)

    p_submit_align = sub.add_parser(
        "submit-align-pool",
        help=(
            "Align a whole pool against a sharded reference as bulk blocks (one"
            " work-ticket per block), in a single server call."
        ),
        description=(
            "Plan + submit a pool's bulk-block sharded alignment. Aligns the prep_samples"
            " whose reads are masked-complete under --mask-idx against the sharded"
            " --reference, tiling them into blocks and dispatching one"
            " work-ticket per block under the per-alignment fan-out throttle."
            " Alignment does NOT re-derive the mask config: you name the mask the"
            " reads were produced under, so a pool masked any way (per-prep_sample or"
            " block; any host / adapter / lima / syndna config) aligns by pointing at"
            " its mask_idx. The ALIGNER is not a caller choice either — the server"
            " derives it from the run's sequencing platform (Illumina bowtie2,"
            " PacBio HiFi / Nanopore minimap2) and reports it back, as it does the"
            " block size. prep_samples that cannot be planned are reported, not fatal."
        ),
    )
    p_submit_align.add_argument(
        "--sequencing-run-idx",
        type=int,
        required=True,
        help="sequencing_run_idx the pool belongs to (the route checks pool↔run).",
    )
    p_submit_align.add_argument(
        "--sequenced-pool-idx",
        type=int,
        required=True,
        help="sequenced_pool_idx whose masked prep_samples to align.",
    )
    add_reference_argument(
        p_submit_align,
        "--reference",
        dest="reference",
        required=True,
        help=(
            "ACTIVE reference to align against. Must be sharded (router +"
            " per-aligner shard indexes built); the server refuses with 409"
            " otherwise."
        ),
    )
    p_submit_align.add_argument(
        "--mask-idx",
        type=int,
        required=True,
        help=(
            "mask_idx the pool's reads were masked under. Only prep_samples whose"
            " mask_sample gate is 'completed' under it are aligned; the rest are"
            " reported skipped."
        ),
    )
    p_submit_align.add_argument(
        "--only-missing",
        action="store_true",
        help=(
            "Skip prep_samples already carrying an alignment gate for the resolved"
            " alignment (applied server-side), so an interrupted plan re-runs only"
            " the gap. Off by default, which makes an already-gated pool a 409"
            " rather than a silent partial re-plan."
        ),
    )
    p_submit_align.set_defaults(handler=_handle_submit_align_pool)

    p_pool_completion = sub.add_parser(
        "pool-completion",
        help=(
            "Read a sequenced-pool's end-to-end processing rollup: how many"
            " sequenced_samples are ingested, host-masked (read-mask) and processed."
        ),
        description=(
            "GET the pool's completion status. Classifies each non-retired"
            " sequenced_sample into ingest counts (`ingest_*`: completed / in-flight /"
            " no-data / canceled / failed / not-submitted) from its newest ingest"
            " ticket, and into host-masking counts (`samples_*`: completed /"
            " invalidated / in-flight / no-data / canceled / failed / not-submitted)"
            " by either masking path, the read-mask fan-out or a block-mask plan."
            " `samples_processed` counts the sequenced_samples done with their last"
            " stage: ingest for an amplicon protocol, host-masking for every other."
            " `fully_processed` is set when every sequenced_sample is ingested and"
            " processed, and at least one has stored reads; `ingest_complete` and"
            " `complete` (host-masking) report the two stages alone. `demux_state` is"
            " the state of the pool's demux ticket (bcl-convert, golay-demux or"
            " golay-demux-fastq), `not_applicable`"
            " for a pool loaded without one. Compute-on-read: it never drifts when a"
            " sequenced_sample is re-processed, withdrawn, or deleted."
        ),
    )
    p_pool_completion.add_argument(
        "--sequencing-run-idx",
        type=int,
        required=True,
        help="sequencing_run_idx the pool belongs to (the route checks pool↔run).",
    )
    p_pool_completion.add_argument(
        "--sequenced-pool-idx",
        type=int,
        required=True,
        help="sequenced_pool_idx whose completion rollup to read.",
    )
    p_pool_completion.set_defaults(handler=_handle_pool_completion)

    return parser

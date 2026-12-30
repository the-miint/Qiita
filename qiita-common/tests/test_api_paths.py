"""Cross-service path-contract tests for qiita_common.api_paths.

The Rust data plane and the Python control plane share filesystem
conventions where the data plane writes and the control plane reads.
These tests pin those conventions on the Python side so a drift in
either direction surfaces as a test failure rather than a mysterious
"file not found" at workflow run time.
"""

from pathlib import Path

from qiita_common import api_paths
from qiita_common.api_paths import compute_upload_staging_path
from qiita_common.auth_constants import API_PREFIX


def test_compute_upload_staging_path_matches_rust_layout():
    """Locked layout: ``{root}/uploads/{idx}/upload.parquet``.

    Mirrors the Rust unit test ``staging_path_for_layout`` in
    ``qiita-data-plane/src/flight_service/doput_tests.rs``. If you change one,
    change the other in the same commit; both sides will move together
    or not at all."""
    assert compute_upload_staging_path(Path("/scratch/staging"), 42) == Path(
        "/scratch/staging/uploads/42/upload.parquet"
    )


def test_compute_upload_staging_path_accepts_relative_root():
    """A relative ``staging_root`` is preserved verbatim — used by tests
    that synthesize an isolated tmpdir-rooted staging area."""
    assert compute_upload_staging_path(Path("tmp/staging"), 7) == Path(
        "tmp/staging/uploads/7/upload.parquet"
    )


# =============================================================================
# Path-constant parity
# =============================================================================
# Every URL_FOO must equal API_PREFIX + <anchor prefix> + PATH_FOO. The mapping
# from URL_FOO to its anchor isn't always "PATH_FOO_PREFIX" — biosample and
# sequenced-sample re-anchor onto /study and /sequencing-run — so we list the
# pairings explicitly. A new route added without its triple landing here will
# fall off the parity check and is the signal to add the entry.

# (URL_*, PATH_*_PREFIX-or-anchor, PATH_*-or-suffix)
_TRIPLES: list[tuple[str, str, str]] = [
    # /reference
    ("URL_REFERENCE_BY_IDX", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_BY_IDX"),
    ("URL_REFERENCE_STATUS", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_STATUS"),
    ("URL_REFERENCE_INDEX", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_INDEX"),
    (
        "URL_REFERENCE_SHARD_INDEX_STATUS",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_SHARD_INDEX_STATUS",
    ),
    ("URL_REFERENCE_DOGET", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_DOGET"),
    ("URL_REFERENCE_EXCLUSION", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_EXCLUSION"),
    (
        "URL_REFERENCE_HOST_CONTIG_FLAG",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_HOST_CONTIG_FLAG",
    ),
    (
        "URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG",
    ),
    ("URL_REFERENCE_DERIVE", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_DERIVE"),
    (
        "URL_REFERENCE_DERIVE_GENOME_SUBSET",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_DERIVE_GENOME_SUBSET",
    ),
    ("URL_REFERENCE_DERIVATION", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_DERIVATION"),
    (
        "URL_REFERENCE_EXCLUSION_SYNC",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_EXCLUSION_SYNC",
    ),
    (
        "URL_REFERENCE_EXCLUSION_BY_IDX",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_EXCLUSION_BY_IDX",
    ),
    (
        "URL_REFERENCE_PHYLOGENY_MINT_EDGE_ID",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_PHYLOGENY_MINT_EDGE_ID",
    ),
    ("URL_REFERENCE_INDEX_REMOVE", "PATH_REFERENCE_PREFIX", "PATH_REFERENCE_INDEX_REMOVE"),
    (
        "URL_REFERENCE_SYLPH_DATABASE_BY_IDX",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_SYLPH_DATABASE_BY_IDX",
    ),
    (
        "URL_REFERENCE_PLACEMENT_RUN_CURRENT",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_PLACEMENT_RUN_CURRENT",
    ),
    (
        "URL_REFERENCE_GENOME_MEMBER",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_GENOME_MEMBER",
    ),
    (
        "URL_REFERENCE_GENOME_MAP",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_GENOME_MAP",
    ),
    (
        "URL_REFERENCE_GENOME_MAP_DOGET",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_GENOME_MAP_DOGET",
    ),
    (
        "URL_REFERENCE_FEATURE_GENOME_SYNC",
        "PATH_REFERENCE_PREFIX",
        "PATH_REFERENCE_FEATURE_GENOME_SYNC",
    ),
    # /host-filter-profile
    (
        "URL_HOST_FILTER_PROFILE_LIST",
        "PATH_HOST_FILTER_PROFILE_PREFIX",
        "PATH_HOST_FILTER_PROFILE_ROOT",
    ),
    (
        "URL_HOST_FILTER_PROFILE_BY_IDX",
        "PATH_HOST_FILTER_PROFILE_PREFIX",
        "PATH_HOST_FILTER_PROFILE_BY_IDX",
    ),
    (
        "URL_HOST_FILTER_PROFILE_CHANGE",
        "PATH_HOST_FILTER_PROFILE_PREFIX",
        "PATH_HOST_FILTER_PROFILE_CHANGE",
    ),
    # /step
    ("URL_STEP_SUBMIT", "PATH_STEP_PREFIX", "PATH_STEP_SUBMIT"),
    ("URL_STEP_STATUS", "PATH_STEP_PREFIX", "PATH_STEP_STATUS"),
    ("URL_STEP_RESULT", "PATH_STEP_PREFIX", "PATH_STEP_RESULT"),
    ("URL_STEP_PLAN", "PATH_STEP_PREFIX", "PATH_STEP_PLAN"),
    ("URL_STEP_FIND_BY_NAME", "PATH_STEP_PREFIX", "PATH_STEP_FIND_BY_NAME"),
    ("URL_STEP_CANCEL", "PATH_STEP_PREFIX", "PATH_STEP_CANCEL"),
    # /reference-artifact
    (
        "URL_REFERENCE_ARTIFACT_BY_IDX",
        "PATH_REFERENCE_ARTIFACT_PREFIX",
        "PATH_REFERENCE_ARTIFACT_BY_IDX",
    ),
    (
        "URL_REFERENCE_ARTIFACT_SYLPH",
        "PATH_REFERENCE_ARTIFACT_PREFIX",
        "PATH_REFERENCE_ARTIFACT_SYLPH",
    ),
    # /work-ticket
    ("URL_WORK_TICKET_LIST", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_ROOT"),
    ("URL_WORK_TICKET_BY_IDX", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_BY_IDX"),
    ("URL_WORK_TICKET_RUN", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_RUN"),
    ("URL_WORK_TICKET_CANCEL", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_CANCEL"),
    ("URL_WORK_TICKET_STEP_LOGS", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_STEP_LOGS"),
    ("URL_WORK_TICKET_STEP", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_STEP"),
    ("URL_WORK_TICKET_DISMISS", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_DISMISS"),
    ("URL_WORK_TICKET_SUMMARY", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_SUMMARY"),
    ("URL_WORK_TICKET_FANOUT", "PATH_WORK_TICKET_PREFIX", "PATH_WORK_TICKET_FANOUT"),
    (
        "URL_WORK_TICKET_FANOUT_COHORT",
        "PATH_WORK_TICKET_PREFIX",
        "PATH_WORK_TICKET_FANOUT_COHORT",
    ),
    (
        "URL_WORK_TICKET_FANOUT_COHORT_PUMP",
        "PATH_WORK_TICKET_PREFIX",
        "PATH_WORK_TICKET_FANOUT_COHORT_PUMP",
    ),
    (
        "URL_WORK_TICKET_DISPATCH_CAP",
        "PATH_WORK_TICKET_PREFIX",
        "PATH_WORK_TICKET_DISPATCH_CAP",
    ),
    # /action
    ("URL_ACTION_LIST", "PATH_ACTION_PREFIX", "PATH_ACTION_ROOT"),
    # /upload
    ("URL_UPLOAD_BY_IDX", "PATH_UPLOAD_PREFIX", "PATH_UPLOAD_BY_IDX"),
    ("URL_UPLOAD_DONE", "PATH_UPLOAD_PREFIX", "PATH_UPLOAD_DONE"),
    # /ena-import-batch
    (
        "URL_ENA_IMPORT_BATCH_BY_IDX",
        "PATH_ENA_IMPORT_BATCH_PREFIX",
        "PATH_ENA_IMPORT_BATCH_BY_IDX",
    ),
    # /sequence-range
    (
        "URL_SEQUENCE_RANGE_BY_PREP_SAMPLE",
        "PATH_SEQUENCE_RANGE_PREFIX",
        "PATH_SEQUENCE_RANGE_BY_PREP_SAMPLE",
    ),
    # /qc-check
    (
        "URL_QC_CHECK_BY_PREP_SAMPLE",
        "PATH_QC_CHECK_PREFIX",
        "PATH_QC_CHECK_BY_PREP_SAMPLE",
    ),
    # /auth
    ("URL_AUTH_WHOAMI", "PATH_AUTH_PREFIX", "PATH_AUTH_WHOAMI"),
    ("URL_AUTH_PAT", "PATH_AUTH_PREFIX", "PATH_AUTH_PAT"),
    ("URL_AUTH_TOKEN", "PATH_AUTH_PREFIX", "PATH_AUTH_TOKEN"),
    ("URL_AUTH_TOKEN_BY_IDX", "PATH_AUTH_PREFIX", "PATH_AUTH_TOKEN_BY_IDX"),
    ("URL_AUTH_TOKEN_REVOKE_ALL", "PATH_AUTH_PREFIX", "PATH_AUTH_TOKEN_REVOKE_ALL"),
    ("URL_AUTH_TOKEN_REVOKE_CURRENT", "PATH_AUTH_PREFIX", "PATH_AUTH_TOKEN_REVOKE_CURRENT"),
    ("URL_AUTH_LOGIN", "PATH_AUTH_PREFIX", "PATH_AUTH_LOGIN"),
    ("URL_AUTH_HANDOFF", "PATH_AUTH_PREFIX", "PATH_AUTH_HANDOFF"),
    ("URL_AUTH_CLI_EXCHANGE", "PATH_AUTH_PREFIX", "PATH_AUTH_CLI_EXCHANGE"),
    # /terms
    ("URL_TERMS", "PATH_TERMS_PREFIX", "PATH_TERMS_ROOT"),
    ("URL_TERMS_ACCEPTANCE", "PATH_TERMS_PREFIX", "PATH_TERMS_ACCEPTANCE"),
    # /admin
    ("URL_ADMIN_SERVICE_ACCOUNT", "PATH_ADMIN_PREFIX", "PATH_ADMIN_SERVICE_ACCOUNT"),
    (
        "URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL",
    ),
    (
        "URL_ADMIN_PRINCIPAL_DISABLED",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_DISABLED",
    ),
    (
        "URL_ADMIN_PRINCIPAL_RETIRED",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_RETIRED",
    ),
    (
        "URL_ADMIN_PRINCIPAL_SYSTEM_ROLE",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE",
    ),
    ("URL_ADMIN_PRINCIPAL_DELETE", "PATH_ADMIN_PREFIX", "PATH_ADMIN_PRINCIPAL_DELETE"),
    (
        "URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP",
    ),
    ("URL_ADMIN_AUDIT", "PATH_ADMIN_PREFIX", "PATH_ADMIN_AUDIT"),
    (
        "URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS",
    ),
    (
        "URL_ADMIN_PRINCIPAL_REVOKE_TOKENS",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS",
    ),
    (
        "URL_ADMIN_STUDY_OWNER_BIOSAMPLE_ID",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_STUDY_OWNER_BIOSAMPLE_ID",
    ),
    (
        "URL_ADMIN_BIOSAMPLE_RETIRED",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_BIOSAMPLE_RETIRED",
    ),
    ("URL_ADMIN_OUTPUT_EQUIVALENCE", "PATH_ADMIN_PREFIX", "PATH_ADMIN_OUTPUT_EQUIVALENCE"),
    (
        "URL_ADMIN_OUTPUT_EQUIVALENCE_BY_IDX",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_OUTPUT_EQUIVALENCE_BY_IDX",
    ),
    (
        "URL_ADMIN_OUTPUT_EQUIVALENCE_DECISION",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_OUTPUT_EQUIVALENCE_DECISION",
    ),
    (
        "URL_ADMIN_OUTPUT_EQUIVALENCE_REVOKE",
        "PATH_ADMIN_PREFIX",
        "PATH_ADMIN_OUTPUT_EQUIVALENCE_REVOKE",
    ),
    ("URL_ADMIN_DEFINITION_SETTINGS", "PATH_ADMIN_PREFIX", "PATH_ADMIN_DEFINITION_SETTINGS"),
    ("URL_ADMIN_TRANSLATION", "PATH_ADMIN_PREFIX", "PATH_ADMIN_TRANSLATION"),
    # /user
    ("URL_USER_ME", "PATH_USER_PREFIX", "PATH_USER_ME"),
    # /study
    ("URL_STUDY_BY_IDX", "PATH_STUDY_PREFIX", "PATH_STUDY_BY_IDX"),
    ("URL_STUDY_LOOKUP", "PATH_STUDY_PREFIX", "PATH_STUDY_LOOKUP"),
    ("URL_STUDY_PUBLIC", "PATH_STUDY_PREFIX", "PATH_STUDY_PUBLIC"),
    ("URL_STUDY_BY_HANDLE", "PATH_STUDY_PREFIX", "PATH_STUDY_BY_HANDLE"),
    ("URL_STUDY_ACCESS", "PATH_STUDY_PREFIX", "PATH_STUDY_ACCESS"),
    (
        "URL_STUDY_ACCESS_BY_PRINCIPAL",
        "PATH_STUDY_PREFIX",
        "PATH_STUDY_ACCESS_BY_PRINCIPAL",
    ),
    (
        "URL_STUDY_TRADITIONAL_KNOWLEDGE",
        "PATH_STUDY_PREFIX",
        "PATH_STUDY_TRADITIONAL_KNOWLEDGE",
    ),
    # /run-folder
    (
        "URL_RUN_FOLDER_INSPECT",
        "PATH_RUN_FOLDER_PREFIX",
        "PATH_RUN_FOLDER_INSPECT",
    ),
    # /sequencing-run
    (
        "URL_SEQUENCING_RUN_BY_IDX",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCING_RUN_BY_IDX",
    ),
    (
        "URL_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID",
    ),
    (
        "URL_SEQUENCING_RUN_SEQUENCED_POOL",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCING_RUN_SEQUENCED_POOL",
    ),
    (
        "URL_SEQUENCED_POOL_PREFLIGHT",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_PREFLIGHT",
    ),
    (
        "URL_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE",
    ),
    (
        "URL_SEQUENCED_POOL_BY_IDX",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_BY_IDX",
    ),
    (
        "URL_SEQUENCED_POOL_QC_REPORT",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_QC_REPORT",
    ),
    (
        "URL_SEQUENCED_POOL_COMPLETION",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_COMPLETION",
    ),
    (
        "URL_SEQUENCED_POOL_BLOCK_MASK_PLAN",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_BLOCK_MASK_PLAN",
    ),
    (
        "URL_SEQUENCED_POOL_ALIGN_PLAN",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_ALIGN_PLAN",
    ),
    (
        "URL_SEQUENCED_POOL_ALIGNMENT",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_ALIGNMENT",
    ),
    (
        "URL_SEQUENCED_POOL_ALIGNMENT_COHORT",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_ALIGNMENT_COHORT",
    ),
    (
        "URL_SEQUENCED_SAMPLE_EXCEPTIONS",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_SAMPLE_EXCEPTIONS",
    ),
    (
        "URL_SEQUENCED_POOL_WORK_TICKET_SUMMARY",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_POOL_WORK_TICKET_SUMMARY",
    ),
    # /biosample — the study-scoped routes re-anchor on /study, the rest on /biosample
    ("URL_BIOSAMPLE_BY_STUDY", "PATH_STUDY_PREFIX", "PATH_BIOSAMPLE_BY_STUDY"),
    (
        "URL_BIOSAMPLE_BULK_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_BULK_BY_STUDY",
    ),
    (
        "URL_BIOSAMPLE_BULK_LINK_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_BULK_LINK_BY_STUDY",
    ),
    (
        "URL_BIOSAMPLE_LOOKUP_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_LOOKUP_BY_STUDY",
    ),
    (
        "URL_BIOSAMPLE_LIST_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_LIST_BY_STUDY",
    ),
    (
        "URL_BIOSAMPLE_BY_STUDY_AND_IDX",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_BY_STUDY_AND_IDX",
    ),
    (
        "URL_BIOSAMPLE_METADATA_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_METADATA_BY_STUDY",
    ),
    ("URL_BIOSAMPLE_STUDY_LINK", "PATH_STUDY_PREFIX", "PATH_BIOSAMPLE_STUDY_LINK"),
    (
        "URL_BIOSAMPLE_FIELD_EXCEPTION",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_FIELD_EXCEPTION",
    ),
    (
        "URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD",
    ),
    (
        "URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD",
    ),
    (
        "URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY",
    ),
    (
        "URL_BIOSAMPLE_STUDY_FIELD_BY_IDX",
        "PATH_STUDY_PREFIX",
        "PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX",
    ),
    ("URL_BIOSAMPLE_BY_IDX", "PATH_BIOSAMPLE_PREFIX", "PATH_BIOSAMPLE_BY_IDX"),
    ("URL_BIOSAMPLE_STUDY_LIST", "PATH_BIOSAMPLE_PREFIX", "PATH_BIOSAMPLE_STUDY_LIST"),
    ("URL_BIOSAMPLE_LOOKUP", "PATH_BIOSAMPLE_PREFIX", "PATH_BIOSAMPLE_LOOKUP"),
    (
        "URL_BIOSAMPLE_RESOLVE_ROSTER",
        "PATH_BIOSAMPLE_PREFIX",
        "PATH_BIOSAMPLE_RESOLVE_ROSTER",
    ),
    (
        "URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT",
        "PATH_BIOSAMPLE_PREFIX",
        "PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT",
    ),
    # /sequenced-sample — re-anchored on /sequencing-run, /study, /sequenced-sample
    (
        "URL_SEQUENCED_SAMPLE_FROM_RUN",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_SAMPLE_FROM_RUN",
    ),
    (
        "URL_SEQUENCED_SAMPLE_LIST_BY_RUN",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_SAMPLE_LIST_BY_RUN",
    ),
    (
        "URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL",
    ),
    (
        "URL_SEQUENCED_SAMPLE_LIST_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_SEQUENCED_SAMPLE_LIST_BY_STUDY",
    ),
    (
        "URL_SEQUENCED_POOL_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_SEQUENCED_POOL_BY_STUDY",
    ),
    (
        "URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX",
        "PATH_STUDY_PREFIX",
        "PATH_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX",
    ),
    (
        "URL_SEQUENCED_SAMPLE_METADATA_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_SEQUENCED_SAMPLE_METADATA_BY_STUDY",
    ),
    (
        "URL_SEQUENCED_SAMPLE_FIELD_EXCEPTION",
        "PATH_STUDY_PREFIX",
        "PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION",
    ),
    (
        "URL_SEQUENCED_SAMPLE_LIST_BY_POOL",
        "PATH_SEQUENCING_RUN_PREFIX",
        "PATH_SEQUENCED_SAMPLE_LIST_BY_POOL",
    ),
    (
        "URL_SEQUENCED_SAMPLE_BY_IDX",
        "PATH_SEQUENCED_SAMPLE_PREFIX",
        "PATH_SEQUENCED_SAMPLE_BY_IDX",
    ),
    # /sample-label
    (
        "URL_EXPORTED_IDENTIFIER",
        "PATH_EXPORTED_IDENTIFIER_PREFIX",
        "PATH_EXPORTED_IDENTIFIER_ROOT",
    ),
    # /exported-feature
    (
        "URL_EXPORTED_FEATURE",
        "PATH_EXPORTED_FEATURE_PREFIX",
        "PATH_EXPORTED_FEATURE_ROOT",
    ),
    # /exported-processing
    (
        "URL_EXPORTED_PROCESSING",
        "PATH_EXPORTED_PROCESSING_PREFIX",
        "PATH_EXPORTED_PROCESSING_ROOT",
    ),
    # /prep-sample
    (
        "URL_PREP_SAMPLE_STUDY_LIST",
        "PATH_PREP_SAMPLE_PREFIX",
        "PATH_PREP_SAMPLE_STUDY_LIST",
    ),
    (
        "URL_PREP_SAMPLE_RETIRED",
        "PATH_PREP_SAMPLE_PREFIX",
        "PATH_PREP_SAMPLE_RETIRED",
    ),
    (
        "URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY",
    ),
    (
        "URL_PREP_SAMPLE_STUDY_FIELD_BY_IDX",
        "PATH_STUDY_PREFIX",
        "PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX",
    ),
    (
        "URL_PREP_SAMPLE_BULK_LINK_BY_STUDY",
        "PATH_STUDY_PREFIX",
        "PATH_PREP_SAMPLE_BULK_LINK_BY_STUDY",
    ),
    # /biosample-global-field, /prep-sample-global-field
    (
        "URL_BIOSAMPLE_GLOBAL_FIELD_LIST",
        "PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX",
        "PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT",
    ),
    (
        "URL_BIOSAMPLE_GLOBAL_FIELD_TERM",
        "PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX",
        "PATH_BIOSAMPLE_GLOBAL_FIELD_TERM",
    ),
    (
        "URL_PREP_SAMPLE_GLOBAL_FIELD_LIST",
        "PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX",
        "PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT",
    ),
    (
        "URL_PREP_SAMPLE_GLOBAL_FIELD_TERM",
        "PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX",
        "PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM",
    ),
    # /missing-value-reason
    (
        "URL_MISSING_VALUE_REASON_LIST",
        "PATH_MISSING_VALUE_REASON_PREFIX",
        "PATH_MISSING_VALUE_REASON_ROOT",
    ),
    # /feature-table
    ("URL_FEATURE_TABLE", "PATH_FEATURE_TABLE_PREFIX", "PATH_FEATURE_TABLE_ROOT"),
    # /read-masked
    ("URL_READ_MASKED_DOGET", "PATH_READ_MASKED_PREFIX", "PATH_READ_MASKED_DOGET"),
    ("URL_READ_MASKED_EXPORT", "PATH_READ_MASKED_PREFIX", "PATH_READ_MASKED_EXPORT"),
    (
        "URL_READ_MASKED_EXPORT_TICKET",
        "PATH_READ_MASKED_PREFIX",
        "PATH_READ_MASKED_EXPORT_TICKET",
    ),
    # /read (Flight DoGet ticket for a block's reads)
    ("URL_READ_DOGET", "PATH_READ_PREFIX", "PATH_READ_DOGET"),
    # /assembly (Flight DoGet ticket for one assembly run's contigs, and that
    # run's contig -> genome map)
    ("URL_ASSEMBLY_DOGET", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_DOGET"),
    ("URL_ASSEMBLY_RUN_DOGET", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_RUN_DOGET"),
    ("URL_ASSEMBLY_GENOME_MAP", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_GENOME_MAP"),
    (
        "URL_ASSEMBLY_GENOME_MAP_DOGET",
        "PATH_ASSEMBLY_PREFIX",
        "PATH_ASSEMBLY_GENOME_MAP_DOGET",
    ),
    ("URL_ASSEMBLY_MEMBERSHIP", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_MEMBERSHIP"),
    ("URL_ASSEMBLY_PREP_SAMPLE", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_PREP_SAMPLE"),
    ("URL_ASSEMBLY_PLACEMENT_DOGET", "PATH_ASSEMBLY_PREFIX", "PATH_ASSEMBLY_PLACEMENT_DOGET"),
    # /mask-definition
    (
        "URL_MASK_DEFINITION_BY_IDX",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_BY_IDX",
    ),
    (
        "URL_MASK_DEFINITION_PREP_SAMPLE",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_PREP_SAMPLE",
    ),
    (
        "URL_MASK_DEFINITION_STATUS",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_STATUS",
    ),
    (
        "URL_MASK_DEFINITION_SAMPLE_STATUS",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_SAMPLE_STATUS",
    ),
    (
        "URL_MASK_DEFINITION_SYNDNA_READ_COUNT",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_SYNDNA_READ_COUNT",
    ),
    (
        "URL_MASK_DEFINITION_SUCCESSOR",
        "PATH_MASK_DEFINITION_PREFIX",
        "PATH_MASK_DEFINITION_SUCCESSOR",
    ),
    # /processing (assembly run identity + its lifecycle)
    (
        "URL_PROCESSING_BY_IDX",
        "PATH_PROCESSING_PREFIX",
        "PATH_PROCESSING_BY_IDX",
    ),
    (
        "URL_PROCESSING_PREP_SAMPLE",
        "PATH_PROCESSING_PREFIX",
        "PATH_PROCESSING_PREP_SAMPLE",
    ),
    (
        "URL_PROCESSING_STATUS",
        "PATH_PROCESSING_PREFIX",
        "PATH_PROCESSING_STATUS",
    ),
    (
        "URL_PROCESSING_SAMPLE_STATUS",
        "PATH_PROCESSING_PREFIX",
        "PATH_PROCESSING_SAMPLE_STATUS",
    ),
    # /alignment-definition
    (
        "URL_ALIGNMENT_DEFINITION_STATUS",
        "PATH_ALIGNMENT_DEFINITION_PREFIX",
        "PATH_ALIGNMENT_DEFINITION_STATUS",
    ),
    (
        "URL_ALIGNMENT_DEFINITION_SAMPLE_STATUS",
        "PATH_ALIGNMENT_DEFINITION_PREFIX",
        "PATH_ALIGNMENT_DEFINITION_SAMPLE_STATUS",
    ),
    (
        "URL_ALIGNMENT_DEFINITION_ABANDON_PLAN",
        "PATH_ALIGNMENT_DEFINITION_PREFIX",
        "PATH_ALIGNMENT_DEFINITION_ABANDON_PLAN",
    ),
    (
        "URL_ALIGNMENT_DEFINITION_RERUN_BLOCK",
        "PATH_ALIGNMENT_DEFINITION_PREFIX",
        "PATH_ALIGNMENT_DEFINITION_RERUN_BLOCK",
    ),
    (
        "URL_ALIGNMENT_DEFINITION_PURGE_SAMPLE_ROWS",
        "PATH_ALIGNMENT_DEFINITION_PREFIX",
        "PATH_ALIGNMENT_DEFINITION_PURGE_SAMPLE_ROWS",
    ),
    # /alignment (Flight DoGet ticket for the alignment sink)
    ("URL_ALIGNMENT_DOGET", "PATH_ALIGNMENT_PREFIX", "PATH_ALIGNMENT_DOGET"),
    ("URL_ALIGNMENT_COHORT_DOGET", "PATH_ALIGNMENT_PREFIX", "PATH_ALIGNMENT_COHORT_DOGET"),
    # /definition-group
    (
        "URL_DEFINITION_GROUP_RESOLVE",
        "PATH_DEFINITION_GROUP_PREFIX",
        "PATH_DEFINITION_GROUP_RESOLVE",
    ),
]


def test_url_path_triples_compose():
    """Every URL_* equals ``API_PREFIX + <anchor>_PREFIX + PATH_*``.

    Tripping this means either the URL_ string was written out by hand
    (not composed via f-string from the PATH_ pieces) or the routing
    anchor in ``_TRIPLES`` is wrong. Fix the composition; don't tweak
    the expectation."""
    for url_name, prefix_name, path_name in _TRIPLES:
        url_value = getattr(api_paths, url_name)
        prefix_value = getattr(api_paths, prefix_name)
        path_value = getattr(api_paths, path_name)
        expected = f"{API_PREFIX}{prefix_value}{path_value}"
        assert url_value == expected, (
            f"{url_name} = {url_value!r}, expected {expected!r} "
            f"({API_PREFIX!r} + {prefix_name}={prefix_value!r} + {path_name}={path_value!r})"
        )


def test_every_url_constant_is_registered():
    """Every non-prefix ``URL_*`` exposed by ``api_paths`` must appear in
    ``_TRIPLES`` (or be a ``URL_*_PREFIX`` covered by the sibling test).

    Without this guard, adding ``URL_NEW_ROUTE`` and forgetting to register
    its triple here silently bypasses ``test_url_path_triples_compose`` —
    the very drift mode the parity setup is supposed to catch."""
    registered = {url_name for url_name, _prefix, _path in _TRIPLES}
    declared = {
        name for name in dir(api_paths) if name.startswith("URL_") and not name.endswith("_PREFIX")
    }
    missing = declared - registered
    assert not missing, (
        f"URL_* constants exist but are not in _TRIPLES: {sorted(missing)}. "
        "Add an entry to _TRIPLES in this file so the per-route parity check "
        "exercises the new constant."
    )


def test_url_prefixes_compose():
    """Every URL_*_PREFIX equals ``API_PREFIX + PATH_*_PREFIX``.

    A simpler version of the triple check above for the "prefix itself
    is a usable URL" case (POST against the root of a router)."""
    prefix_pairs = [
        name[len("PATH_") :].removesuffix("_PREFIX")
        for name in dir(api_paths)
        if name.startswith("PATH_") and name.endswith("_PREFIX")
    ]
    for tag in prefix_pairs:
        path_prefix = getattr(api_paths, f"PATH_{tag}_PREFIX")
        url_prefix = getattr(api_paths, f"URL_{tag}_PREFIX")
        expected = f"{API_PREFIX}{path_prefix}"
        assert url_prefix == expected, (
            f"URL_{tag}_PREFIX = {url_prefix!r}, expected {expected!r} "
            f"(API_PREFIX + PATH_{tag}_PREFIX={path_prefix!r})"
        )

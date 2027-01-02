"""Centralized REST API constants — paths, primitive names, network hosts.

Shared by routes, tests, and clients so a deploy-time URL change or a
new library primitive lands in one place.

Two flavors per path:

- ``PATH_*`` — sub-path relative to the router prefix (and the router
  prefix itself, ``PATH_<TAG>_PREFIX``). Used by FastAPI route decorators
  via ``@router.post(PATH_MEMBERSHIP)`` so the handler doesn't repeat
  the prefix.

- ``URL_*`` — full path under :data:`API_PREFIX`, with ``{placeholder}``
  segments where the route is parameterized. Used by tests and clients
  via ``client.post(URL_MEMBERSHIP.format(reference_idx=42), ...)`` or
  by f-string composition for unparameterized paths.

Adding a route requires both flavors so the router and its callers
stay in lockstep; removing one without the other will surface as a name
error at import time rather than a silent route mismatch at runtime.

All control-plane routes are covered here. When a new route is added,
its PATH_/URL_ pair MUST land in this file in the same change — the
parity test in ``qiita-common/tests/test_api_paths.py`` checks that
``URL_X == API_PREFIX + PATH_X_PREFIX + PATH_X`` for every triple.

A few routers share a prefix (``/study`` is reused by biosample and
sequenced-sample; ``/sequencing-run`` is reused by sequenced-sample);
in those cases the router declares ``prefix=PATH_STUDY_PREFIX`` and the
URL_ for the foreign route composes against that same constant so a
prefix change moves every router at once.
"""

from enum import StrEnum
from pathlib import Path

from qiita_common.auth_constants import API_PREFIX

# =============================================================================
# Network constants
# =============================================================================

# IPv4 loopback. Used for test-fixture binds, CLI loopback servers (OAuth
# return URLs), and dev-mode service URLs. A future "switch to ::1" or
# "bind to 0.0.0.0 in container" change becomes a one-line edit here
# rather than a cross-cutting find/replace. A literal, not "localhost": on macOS
# "localhost" can resolve to ::1, which does not reach an IPv4-bound socket.
LOOPBACK_HOST = "127.0.0.1"
# The names of this machine's loopback interface, as a URL or a `Host` header gives
# them (IPv6 without its brackets): traffic to them does not leave the machine.
LOOPBACK_HOST_NAMES = frozenset({"localhost", LOOPBACK_HOST, "::1"})

# =============================================================================
# /reference/*
# =============================================================================

PATH_REFERENCE_PREFIX = "/reference"
PATH_REFERENCE_ROOT = ""  # POST/list against the prefix itself
PATH_REFERENCE_BY_IDX = "/{reference_idx}"
PATH_REFERENCE_STATUS = "/{reference_idx}/status"
PATH_REFERENCE_INDEX = "/{reference_idx}/index"
PATH_REFERENCE_SHARD_INDEX_STATUS = "/{reference_idx}/shard-index-status"
PATH_REFERENCE_DOGET = "/{reference_idx}/ticket/doget"
# Global exclusion-blocklist curation (POST/DELETE) — keyed on genome_idx /
# feature_idx alone, NOT scoped to a reference. Literal segment, so it must be
# registered before the `/{reference_idx}` routes (see routes/reference.py).
PATH_REFERENCE_EXCLUSION = "/exclusion"
# Operator force-resync: re-materialize the data-plane exclusion mirror from the
# current Postgres blocklist with no Postgres change (recovery after a failed
# sync / rebuilt catalog / fresh data plane). A longer literal than /exclusion, so
# unambiguous; still a literal, registered before the `/{reference_idx}` routes.
PATH_REFERENCE_EXCLUSION_SYNC = "/exclusion/sync"
# Operator force-resync of the data plane's `feature_genome` mirror from Postgres,
# the reference genome map's source, with no Postgres change. A literal, registered
# before the `/{reference_idx}` routes.
PATH_REFERENCE_FEATURE_GENOME_SYNC = "/feature-genome/sync"
# Reference-scoped read of what the blocklist filters from one reference.
PATH_REFERENCE_EXCLUSION_BY_IDX = "/{reference_idx}/exclusion"
# Contigs of one host reference curated as not-host (flag, unflag, list). Param
# path, no literal shadow.
PATH_REFERENCE_HOST_CONTIG_FLAG = "/{reference_idx}/host-contig-flag"
# Soft-unflag. A verb segment taking a body, not a DELETE with query parameters,
# because a curated list of accessions does not fit in a URL.
PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG = "/{reference_idx}/host-contig-flag/unflag"
# Derive a new host reference from this one, minus its active host contig flags (a
# verb segment: it creates a different reference), and read where one came from.
PATH_REFERENCE_DERIVE = "/{reference_idx}/derive"
# Derive a new reference holding only the named genomes of this one.
PATH_REFERENCE_DERIVE_GENOME_SUBSET = "/{reference_idx}/derive-genome-subset"
PATH_REFERENCE_DERIVATION = "/{reference_idx}/derivation"
# Resolve a genome to its member features (feature_idx + accession) within one
# reference — the inverse of export_member_genome, keyed on (reference_idx,
# genome_idx) because the accession is per-(reference, feature) and a DoGet ticket
# is per-reference. Param path, distinct 4-segment shape (no literal shadow).
PATH_REFERENCE_GENOME_MEMBER = "/{reference_idx}/genome/{genome_idx}/member"
# The whole reference's feature_idx → genome lookup, the inverse direction of
# GENOME_MEMBER: one entry per (feature, genome) pair with the genome's
# provenance. Named `genome-map` rather than `/genome` because it is not a
# listing of genomes — it is the join table a client rolls alignment rows up
# through. Param path, 2 segments, no literal shadow.
PATH_REFERENCE_GENOME_MAP = "/{reference_idx}/genome-map"
# The same pairs as GENOME_MAP, uncapped, as a DoGet ticket for the data plane's
# `reference_genome_map` surface. Param path, 3 segments, no literal shadow.
PATH_REFERENCE_GENOME_MAP_DOGET = "/{reference_idx}/genome-map/doget"
# Operator maintenance: give one reference's phylogeny rows the edge numbering
# placements join on, for a tree loaded before the loader minted it. A verb segment
# (like /revoke-all-tokens) because it is an action on the tree, not a sub-resource
# to read. Param path, 3 segments, no literal shadow.
PATH_REFERENCE_PHYLOGENY_MINT_EDGE_ID = "/{reference_idx}/phylogeny/mint-edge-id"
# Operator: mark a registered or retired krepp build removed. A verb segment on one
# index row. Param path, 4 segments, no literal shadow.
PATH_REFERENCE_INDEX_REMOVE = "/{reference_idx}/index/{reference_index_idx}/remove"
# Operator: delete one sylph database of the reference, row and file. Param path, 3
# segments, no literal shadow.
PATH_REFERENCE_SYLPH_DATABASE_BY_IDX = "/{reference_idx}/sylph-database/{reference_index_idx}"
# Operator: the assembly runs whose placement on the reference's active krepp build is
# current for the krepp that the control plane links. Param path, 3 segments, no
# literal shadow.
PATH_REFERENCE_PLACEMENT_RUN_CURRENT = "/{reference_idx}/placement-run/current"

URL_REFERENCE_PREFIX = f"{API_PREFIX}{PATH_REFERENCE_PREFIX}"
URL_REFERENCE_BY_IDX = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_BY_IDX}"
URL_REFERENCE_STATUS = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_STATUS}"
URL_REFERENCE_INDEX = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_INDEX}"
URL_REFERENCE_SHARD_INDEX_STATUS = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_SHARD_INDEX_STATUS}"
URL_REFERENCE_DOGET = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_DOGET}"
URL_REFERENCE_EXCLUSION = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_EXCLUSION}"
URL_REFERENCE_EXCLUSION_SYNC = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_EXCLUSION_SYNC}"
URL_REFERENCE_FEATURE_GENOME_SYNC = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_FEATURE_GENOME_SYNC}"
URL_REFERENCE_EXCLUSION_BY_IDX = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_EXCLUSION_BY_IDX}"
URL_REFERENCE_HOST_CONTIG_FLAG = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_HOST_CONTIG_FLAG}"
URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG = (
    f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG}"
)
URL_REFERENCE_DERIVE = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_DERIVE}"
URL_REFERENCE_DERIVE_GENOME_SUBSET = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_DERIVE_GENOME_SUBSET}"
URL_REFERENCE_DERIVATION = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_DERIVATION}"
URL_REFERENCE_GENOME_MEMBER = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_GENOME_MEMBER}"
URL_REFERENCE_GENOME_MAP = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_GENOME_MAP}"
URL_REFERENCE_GENOME_MAP_DOGET = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_GENOME_MAP_DOGET}"
URL_REFERENCE_PHYLOGENY_MINT_EDGE_ID = (
    f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_PHYLOGENY_MINT_EDGE_ID}"
)
URL_REFERENCE_INDEX_REMOVE = f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_INDEX_REMOVE}"
URL_REFERENCE_SYLPH_DATABASE_BY_IDX = (
    f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_SYLPH_DATABASE_BY_IDX}"
)
URL_REFERENCE_PLACEMENT_RUN_CURRENT = (
    f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_PLACEMENT_RUN_CURRENT}"
)

# =============================================================================
# /host-filter-profile/*
# =============================================================================

PATH_HOST_FILTER_PROFILE_PREFIX = "/host-filter-profile"
PATH_HOST_FILTER_PROFILE_ROOT = ""  # list against the prefix itself
PATH_HOST_FILTER_PROFILE_BY_IDX = "/{host_filter_profile_idx}"
PATH_HOST_FILTER_PROFILE_CHANGE = "/{host_filter_profile_idx}/change"

URL_HOST_FILTER_PROFILE_PREFIX = f"{API_PREFIX}{PATH_HOST_FILTER_PROFILE_PREFIX}"
URL_HOST_FILTER_PROFILE_LIST = f"{URL_HOST_FILTER_PROFILE_PREFIX}{PATH_HOST_FILTER_PROFILE_ROOT}"
URL_HOST_FILTER_PROFILE_BY_IDX = (
    f"{URL_HOST_FILTER_PROFILE_PREFIX}{PATH_HOST_FILTER_PROFILE_BY_IDX}"
)
URL_HOST_FILTER_PROFILE_CHANGE = (
    f"{URL_HOST_FILTER_PROFILE_PREFIX}{PATH_HOST_FILTER_PROFILE_CHANGE}"
)

# =============================================================================
# /prep-protocol/*
# =============================================================================

PATH_PREP_PROTOCOL_PREFIX = "/prep-protocol"
PATH_PREP_PROTOCOL_ROOT = ""  # list against the prefix itself

URL_PREP_PROTOCOL_PREFIX = f"{API_PREFIX}{PATH_PREP_PROTOCOL_PREFIX}"

# =============================================================================
# /missing-value-reason/*
# =============================================================================

PATH_MISSING_VALUE_REASON_PREFIX = "/missing-value-reason"
PATH_MISSING_VALUE_REASON_ROOT = ""  # list against the prefix itself

URL_MISSING_VALUE_REASON_PREFIX = f"{API_PREFIX}{PATH_MISSING_VALUE_REASON_PREFIX}"
URL_MISSING_VALUE_REASON_LIST = f"{URL_MISSING_VALUE_REASON_PREFIX}{PATH_MISSING_VALUE_REASON_ROOT}"


# =============================================================================
# Library primitive names
# =============================================================================
# The runner dispatches workflow `action:` entries to LIBRARY[name] in
# qiita_control_plane.actions.library — direct in-process call, no HTTP.
# This enum is the single declaration point so YAML and dispatch stay in
# lockstep.


class LibraryPrimitive(StrEnum):
    """Closed set of library-primitive names referenced by workflow YAML.

    StrEnum members compare equal to their string value, so dict keys built
    around bare strings (e.g. JSONB-decoded `WorkflowAction.name`) keep
    working while new code gets the typo-catching benefit of an enum.
    """

    MINT_FEATURES = "mint-features"
    # Mint a feature_idx for each ANNOTATED INTERVAL (a SynDNA insert on its plasmid)
    # and record the reference's claim on it. Deliberately NOT followed by
    # write-membership. See qiita_control_plane.actions.library.mint_annotation_features.
    MINT_ANNOTATION_FEATURES = "mint-annotation-features"
    WRITE_MEMBERSHIP = "write-membership"
    # Assembly analog of write-membership: link a prep_sample's assembly RUN
    # (processing_idx) contigs — already minted against the shared qiita.feature —
    # to qiita.assembly_membership, tagged by (kind, bin_id). See
    # qiita_control_plane.actions.library.write_assembly_membership.
    WRITE_ASSEMBLY_MEMBERSHIP = "write-assembly-membership"
    # Mint a feature_idx for each called gene's bytes, as mint-annotation-features
    # does for an annotated interval. See
    # qiita_control_plane.actions.library.mint_gene_features.
    MINT_GENE_FEATURES = "mint-gene-features"
    # One assembly run's (kind, bin_id) -> genome_idx, from qiita.assembly_membership,
    # for a job that has no database access. See
    # qiita_control_plane.actions.library.export_subject_genome_map.
    EXPORT_SUBJECT_GENOME_MAP = "export-subject-genome-map"
    # Copy a derived host reference's membership from its source, minus the flags its
    # derivation snapshotted. See
    # qiita_control_plane.actions.library.derive_host_membership.
    DERIVE_HOST_MEMBERSHIP = "derive-host-membership"
    # Copy a genome-subset derived reference's membership from its source: the members
    # linked to a genome its derivation snapshotted. See
    # qiita_control_plane.actions.library.derive_genome_subset_membership.
    DERIVE_GENOME_SUBSET_MEMBERSHIP = "derive-genome-subset-membership"
    # One assembly run's membership rows `(feature_idx, kind, bin_id, genome_idx)`, from
    # qiita.assembly_membership, for the placement steps. See
    # qiita_control_plane.actions.library.export_assembly_membership.
    EXPORT_ASSEMBLY_MEMBERSHIP = "export-assembly-membership"
    REGISTER_FILES = "register-files"
    REGISTER_INDEX = "register-index"
    ACTIVATE_KREPP_BUILD = "activate-krepp-build"
    # Reference sharding: assign a reference's genome-bearing features to N
    # lineage-sorted shards (reference_membership.shard_id). A CP-side primitive
    # (its inputs — feature_genome, reference_membership, taxonomy — are
    # Postgres/DuckLake, and it writes shard_id back), not a native compute job.
    # See qiita_control_plane.actions.library.plan_shards.
    PLAN_SHARDS = "plan-shards"
    # Reference sharding: the terminal step of each shard's build ticket.
    # Count-based, fail-closed completion — when every expected index_type has a
    # registered row for all N shards, does the guarded `indexing -> active`.
    # See qiita_control_plane.actions.library.finalize_shard.
    FINALIZE_SHARD = "finalize-shard"
    PERSIST_READ_METRICS = "persist-read-metrics"
    PERSIST_ENA_RUN_OUTCOMES = "persist-ena-run-outcomes"
    # Read-mask: the per-insert SynDNA read counts from the `syndna` step's
    # alignment, into qiita.syndna_read_count. See
    # qiita_control_plane.actions.library.persist_syndna_read_count.
    PERSIST_SYNDNA_READ_COUNT = "persist-syndna-read-count"
    PERSIST_QC_REPORT = "persist-qc-report"
    PERSIST_QC_CHECKS = "persist-qc-checks"
    # Block-compute: idempotent block replace. Runs immediately BEFORE
    # register-files in the bulk-block read-mask workflow — deletes this block's
    # exact read_mask footprint (its member sub-ranges under the ticket's
    # mask_idx) so a re-run deletes-then-re-registers without double-counting. On
    # a fresh block it deletes 0 rows. See
    # qiita_control_plane.actions.library.delete_read_mask_block_data.
    DELETE_READ_MASK_BLOCK = "delete-block-mask"
    # Block-compute: the bulk-block read-mask workflow's terminal step. Marks the
    # block completed, then finalizes each covered sample once ALL its covering
    # blocks are done (the per-sample rollup the per-sample path did via
    # persist-read-metrics, gated on block completion so a partially-masked sample
    # never finalizes). See qiita_control_plane.actions.library.reconcile_block.
    RECONCILE_BLOCK = "reconcile-block"
    # Block-compute (align): idempotent block replace, the alignment twin of
    # delete-block-mask. Runs immediately BEFORE register-files in the `align`
    # workflow — deletes this block's exact alignment footprint (its member
    # sub-ranges under the ticket's alignment_idx) from the DuckLake `alignment`
    # table so a re-run deletes-then-re-registers without double-counting. On a
    # fresh block it deletes 0 rows. See
    # qiita_control_plane.actions.library.delete_alignment_block.
    DELETE_ALIGNMENT_BLOCK = "delete-alignment-block"
    # Per-sample (align): idempotent sample replace, the per-sample twin of
    # delete-alignment-block. Its slot is the one that twin occupies — immediately
    # BEFORE register-files, on a prep_sample-scoped ticket — deleting the
    # (alignment_idx, prep_sample_idx) pair's rows so a re-run deletes-then-
    # re-registers without double-counting. See
    # qiita_control_plane.actions.library.delete_alignment_sample.
    DELETE_ALIGNMENT_SAMPLE = "delete-alignment-sample"
    # Block-compute (align): the `align` workflow's terminal step, the alignment
    # twin of reconcile-block. Marks the block completed, then finalizes each
    # covered sample's alignment_sample gate once ALL its covering blocks are done.
    # No count-assertion (alignment rows are not 1:1 with reads — cross-shard + PE
    # multiplicity). See qiita_control_plane.actions.library.reconcile_alignment_block.
    RECONCILE_ALIGNMENT_BLOCK = "reconcile-alignment-block"
    # Reference exclusion: re-materialize the GLOBAL curated blocklist onto the
    # data plane's DuckLake `reference_exclusion` mirror (a wholesale, idempotent,
    # replay-safe REPLACE). Runs as a post-load step near the end of every reference-load
    # workflow (reference-add, local-reference-add, host-reference-add,
    # local-host-reference-add) so a fresh assembly of an already-blocked genome —
    # whose newly-minted feature_idx the standing mirror can't know about — is
    # caught by the re-resolve. Also fired on every blocklist mutation by the admin
    # route. See qiita_control_plane.actions.library.sync_reference_exclusion.
    SYNC_REFERENCE_EXCLUSION = "sync-reference-exclusion"
    # Post-load `feature_genome` mirror sync: the tail step after
    # `sync-reference-exclusion` in every reference-load workflow, replacing the data
    # plane's `feature_genome` mirror with Postgres's, so the reference genome map
    # Flight surface serves the links the load wrote. See
    # qiita_control_plane.actions.library.sync_feature_genome.
    SYNC_FEATURE_GENOME = "sync-feature-genome"
    # Per-sample read-mask completion: the terminal step of the per-sample read-mask
    # workflow. Records this sample's masking as 'completed' in the qiita.mask_sample
    # gate — the per-sample twin of reconcile-block's gate flip. Per-sample masking is
    # atomic per ticket (no PENDING phase), so it upserts straight to 'completed'.
    # Runs AFTER register-files so the gate never reads 'completed' before the masked
    # reads are in DuckLake. See qiita_control_plane.actions.library.finalize_mask_sample_gate.
    FINALIZE_MASK_SAMPLE = "finalize-mask-sample"
    # Per-sample assembly completion: the terminal step of the long-read-assembly
    # workflow. Writes 'completed' into the qiita.assembly_sample gate for this
    # ticket's (processing_idx, prep_sample). See
    # qiita_control_plane.actions.library.finalize_assembly_sample_gate.
    FINALIZE_ASSEMBLY_SAMPLE = "finalize-assembly-sample"
    # Per-sample alignment completion: the terminal step of a prep_sample-scoped
    # alignment workflow (align-denovo). Writes 'completed' into the
    # qiita.alignment_sample gate for this ticket's (alignment_idx, prep_sample) — the
    # per-sample twin of reconcile-alignment-block's gate flip, and the signal the
    # runner keys its de novo alignment resolver off. See
    # qiita_control_plane.actions.library.finalize_alignment_sample_gate.
    FINALIZE_ALIGNMENT_SAMPLE = "finalize-alignment-sample"
    # Amplicon: mint the public QM identifier of every processed sample the run's
    # denoise step counted, as the ticket's originator. Runs after
    # register-files, so an identifier never names data that did not land. See
    # qiita_control_plane.actions.library.mint_amplicon_identifiers.
    MINT_AMPLICON_IDENTIFIERS = "mint-amplicon-identifiers"
    # Amplicon: close the run's qiita.amplicon_sample gate — 'completed' for each
    # sample denoise produced ASVs for, 'no_data' for the rest of the pool (state
    # only; the count is read from amplicon_membership in the lake). The runner
    # materializes the 'pending' rows for any workflow that declares it. See
    # qiita_control_plane.actions.library.finalize_amplicon_sample.
    FINALIZE_AMPLICON_SAMPLE = "finalize-amplicon-sample"
    # Per-sample sylph profile completion: the terminal step of the sylph-profile
    # workflow. Writes 'completed' into the qiita.sylph_sample gate for this ticket's
    # (processing_idx, prep_sample). The runner materializes the 'pending' row for any
    # workflow that declares it. See
    # qiita_control_plane.actions.library.finalize_sylph_sample_gate.
    FINALIZE_SYLPH_SAMPLE = "finalize-sylph-sample"
    # Sylph: mint the public QM identifier of the ticket's processed sample, as the
    # ticket's originator. See qiita_control_plane.actions.library.mint_sylph_identifiers.
    MINT_SYLPH_IDENTIFIERS = "mint-sylph-identifiers"


# =============================================================================
# /step/* — orchestrator HTTP API
# =============================================================================
# The control-plane runner dispatches each workflow `step:` entry to the
# orchestrator's ComputeBackend via the decoupled submit / status / result
# trio: submit returns a handle immediately, the CP runner polls status until
# terminal, then asks for the verified result — so the runner can drive a long
# SLURM job without holding a connection open. find-by-name closes the
# write-ahead idempotency gap. See docs/architecture/processing.md "Compute Orchestrator".

PATH_STEP_PREFIX = "/step"
PATH_STEP_SUBMIT = "/submit"
PATH_STEP_STATUS = "/status"
PATH_STEP_RESULT = "/result"
# Resource planning: a native step's optional plan() sizing hint, read by the CP
# runner BEFORE submit so it can lower a step below its YAML baseline for a
# small input (down-sizing). Advisory — a missing/failed plan degrades to the
# baseline; escalation remains the up-sizing path. Native (`module`) steps only.
PATH_STEP_PLAN = "/plan"
# Recovery / idempotency: look up live SLURM jobs by their deterministic
# name so the CP can adopt a job it submitted but never recorded the id for.
PATH_STEP_FIND_BY_NAME = "/find-by-name"
# Cancel: scancel every live SLURM job of a work_ticket (all attempts, by the
# `qiita-wt{idx}-` name prefix). The CP calls this AFTER flipping the ticket
# terminal, so no new attempt spawns between the find and the scancel.
PATH_STEP_CANCEL = "/cancel"

URL_STEP_PREFIX = f"{API_PREFIX}{PATH_STEP_PREFIX}"
URL_STEP_SUBMIT = f"{URL_STEP_PREFIX}{PATH_STEP_SUBMIT}"
URL_STEP_STATUS = f"{URL_STEP_PREFIX}{PATH_STEP_STATUS}"
URL_STEP_RESULT = f"{URL_STEP_PREFIX}{PATH_STEP_RESULT}"
URL_STEP_PLAN = f"{URL_STEP_PREFIX}{PATH_STEP_PLAN}"
URL_STEP_FIND_BY_NAME = f"{URL_STEP_PREFIX}{PATH_STEP_FIND_BY_NAME}"
URL_STEP_CANCEL = f"{URL_STEP_PREFIX}{PATH_STEP_CANCEL}"


# =============================================================================
# /reference-artifact/* — orchestrator on-disk reference-artifact cleanup
# =============================================================================
# The control-plane DELETE /reference/{idx} flow calls this so the orchestrator
# (the only side with access to PATH_DERIVED on the compute host) can remove a
# reference's persistent on-disk index artifacts —
# `{path_derived}/references/{idx}/{rype,minimap2}/...`. A direct, synchronous
# filesystem op, not a SLURM step: there is no job to schedule, just a
# best-effort idempotent rmtree. Shares the CP↔CO bearer with /step/*.

PATH_REFERENCE_ARTIFACT_PREFIX = "/reference-artifact"
PATH_REFERENCE_ARTIFACT_BY_IDX = "/{reference_idx}"
# One sylph database file, named by the ticket that built it.
PATH_REFERENCE_ARTIFACT_SYLPH = "/{reference_idx}/sylph/{build_ticket_idx}"

URL_REFERENCE_ARTIFACT_PREFIX = f"{API_PREFIX}{PATH_REFERENCE_ARTIFACT_PREFIX}"
URL_REFERENCE_ARTIFACT_BY_IDX = f"{URL_REFERENCE_ARTIFACT_PREFIX}{PATH_REFERENCE_ARTIFACT_BY_IDX}"
URL_REFERENCE_ARTIFACT_SYLPH = f"{URL_REFERENCE_ARTIFACT_PREFIX}{PATH_REFERENCE_ARTIFACT_SYLPH}"


# =============================================================================
# /work-ticket/* — control-plane work-ticket lifecycle
# =============================================================================
# Submission (POST root) creates a ticket and fires an in-process
# `asyncio.Task` calling `runner.run_workflow` (option C, in-process
# dispatch — no polling worker). The /run endpoint is the human-override
# path that resets a FAILED ticket and re-dispatches; auto-retry is not
# implemented, so /run is the only retry mechanism.

PATH_WORK_TICKET_PREFIX = "/work-ticket"
PATH_WORK_TICKET_ROOT = ""  # POST (submit) and GET (list) against the prefix itself
PATH_WORK_TICKET_BY_IDX = "/{work_ticket_idx}"
PATH_WORK_TICKET_RUN = "/{work_ticket_idx}/run"
# Operator-cancel (system_admin, work_ticket:cancel): flip the selected tickets
# terminal (`cancelled`) so the CP stops driving them AND scancel their SLURM
# job(s). Selects by an explicit idx list AND/OR an action_id (+ run/pool) filter —
# one collection-level verb path serves both single and bulk, so it hangs off the
# prefix, not `/{idx}`.
PATH_WORK_TICKET_CANCEL = "/cancel"
# Read a single step attempt's stdout/stderr tail (operator diagnosis without
# a host shell — the logs live under PATH_SCRATCH/ticket, served by the CP).
PATH_WORK_TICKET_STEP_LOGS = "/{work_ticket_idx}/step/{step_index}/logs"
# A ticket's step attempts, one row per (step_index, attempt) progress row.
PATH_WORK_TICKET_STEP = "/{work_ticket_idx}/step"
# The originator takes a ticket off "needs your attention" (`ticket_dismissal`).
# `dismiss` is a verb segment, the naming carve-out.
PATH_WORK_TICKET_DISMISS = "/{work_ticket_idx}/dismiss"
# The caller's own tickets: counts by state, those running now, and those that need
# the caller's attention.
PATH_WORK_TICKET_SUMMARY = "/summary"
# Fan-out throttle control (system_admin, work_ticket:cancel). GET the collection
# lists every cohort with held or in-flight children; PATCH one cohort retunes its
# in-flight cap AND pumps it in the same call; POST .../pump re-triggers a pump
# without touching the cap. A cohort is addressed by (kind, key) — the kinds are
# `FanoutCohortKind`, the key is the reference_idx / mask_idx / alignment_idx the
# fan-out hangs off. `pump` is a verb segment, the naming carve-out.
PATH_WORK_TICKET_FANOUT = "/fanout"
PATH_WORK_TICKET_FANOUT_COHORT = "/fanout/{kind}/{key}"
PATH_WORK_TICKET_FANOUT_COHORT_PUMP = "/fanout/{kind}/{key}/pump"
# The process-wide dispatch cap (system_admin, work_ticket:cancel). GET reads it;
# PATCH sets or clears its runtime override. One resource, no key.
PATH_WORK_TICKET_DISPATCH_CAP = "/dispatch-cap"

URL_WORK_TICKET_PREFIX = f"{API_PREFIX}{PATH_WORK_TICKET_PREFIX}"
# GET-list URL — same path as the POST root, named distinctly so clients
# and tests read intent (and so it carries its own parity triple).
URL_WORK_TICKET_LIST = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_ROOT}"
URL_WORK_TICKET_BY_IDX = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_BY_IDX}"
URL_WORK_TICKET_RUN = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_RUN}"
URL_WORK_TICKET_CANCEL = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_CANCEL}"
URL_WORK_TICKET_STEP_LOGS = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_STEP_LOGS}"
URL_WORK_TICKET_STEP = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_STEP}"
URL_WORK_TICKET_DISMISS = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_DISMISS}"
URL_WORK_TICKET_SUMMARY = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_SUMMARY}"
URL_WORK_TICKET_FANOUT = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_FANOUT}"
URL_WORK_TICKET_FANOUT_COHORT = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_FANOUT_COHORT}"
URL_WORK_TICKET_FANOUT_COHORT_PUMP = (
    f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_FANOUT_COHORT_PUMP}"
)
URL_WORK_TICKET_DISPATCH_CAP = f"{URL_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_DISPATCH_CAP}"

# =============================================================================
# /action — the workflow actions that the caller may submit a work ticket for
# =============================================================================
PATH_ACTION_PREFIX = "/action"
PATH_ACTION_ROOT = ""  # GET (list) against the prefix itself

URL_ACTION_PREFIX = f"{API_PREFIX}{PATH_ACTION_PREFIX}"
URL_ACTION_LIST = f"{URL_ACTION_PREFIX}{PATH_ACTION_ROOT}"


# =============================================================================
# /upload/* — generic Arrow-data staging slots
# =============================================================================
# POST /upload mints a row in `qiita.upload` and returns a signed DoPut
# Flight ticket. POST /upload/{idx}/done records the client's completion
# claim and transitions pending → ready. GET /upload/{idx} reads status.
# The domain is content-agnostic by design; no reference / role / consumer
# fields cross the wire.

PATH_UPLOAD_PREFIX = "/upload"
PATH_UPLOAD_ROOT = ""  # POST/list against the prefix itself
PATH_UPLOAD_BY_IDX = "/{upload_idx}"
PATH_UPLOAD_DONE = "/{upload_idx}/done"

URL_UPLOAD_PREFIX = f"{API_PREFIX}{PATH_UPLOAD_PREFIX}"
URL_UPLOAD_BY_IDX = f"{URL_UPLOAD_PREFIX}{PATH_UPLOAD_BY_IDX}"
URL_UPLOAD_DONE = f"{URL_UPLOAD_PREFIX}{PATH_UPLOAD_DONE}"


# =============================================================================
# /ena-import-batch/* — batch multi-study ENA import driver
# =============================================================================
# POST accepts a list of INSDC study or run accessions and returns a batch handle
# immediately (202); the resolve+register+download-submit work runs in a
# background task (qiita_control_plane.ena_import.batch). GET polls the
# per-item rolled-up state; GET on the prefix lists batches. ADMIN-only
# (wet_lab_admin / system_admin) — see routes/ena_import.py.

PATH_ENA_IMPORT_BATCH_PREFIX = "/ena-import-batch"
PATH_ENA_IMPORT_BATCH_ROOT = ""  # POST (submit) and GET (list) against the prefix itself
PATH_ENA_IMPORT_BATCH_BY_IDX = "/{ena_import_batch_idx}"

URL_ENA_IMPORT_BATCH_PREFIX = f"{API_PREFIX}{PATH_ENA_IMPORT_BATCH_PREFIX}"
URL_ENA_IMPORT_BATCH_BY_IDX = f"{URL_ENA_IMPORT_BATCH_PREFIX}{PATH_ENA_IMPORT_BATCH_BY_IDX}"


def compute_upload_staging_path(staging_root: Path, upload_idx: int) -> Path:
    """Canonical filesystem path for a staged DoPut upload.

    Mirrors the Rust ``staging_path_for(root, idx)`` in
    ``qiita-data-plane/src/flight_service/doput.rs``: a single source of truth
    so the data plane (writes here on DoPut) and the control-plane
    runner (reads here on workflow start) agree byte-for-byte. The
    layout — ``{root}/uploads/{idx}/upload.parquet`` — is locked by
    the Rust unit test ``staging_path_for_layout``; this Python
    function MUST stay in lockstep with that test.

    Lives here, not on the data-plane side, because the path layout is
    a cross-service contract — both sides need it, and qiita-common is
    the only place both already depend on. Not in ``qiita_common.upload``
    because there is no such module; ``api_paths`` already owns
    deploy-shape constants for the upload domain (PATH_UPLOAD_*).
    """
    return staging_root / "uploads" / str(upload_idx) / "upload.parquet"


def compute_reads_staging_path(staging_root: Path, prep_sample_idx: int) -> Path:
    """Canonical filesystem path for a prep_sample's durable staged reads.

    A read-storage job writes each prep_sample's full reads here once, as a
    directory of parts (in addition to registering them into the DuckLake
    ``read`` table). It is the input the repeatable read-mask
    workflow binds as ``reads`` — masks read the stored sequences from
    this stable, prep_sample-addressable copy rather than re-deriving
    them from FASTQ, so a second host reference is a new mask over the
    same reads, never a re-run of ingest.

    Layout — ``{root}/reads/{prep_sample_idx}/read.parquet`` — is
    deterministic in ``prep_sample_idx`` (NOT ticket-scoped): the
    ingest step (in the pool's bcl-convert ticket) writes it; a later
    read-mask ticket for the same sample reads it back. Mirrors
    ``compute_upload_staging_path``'s deterministic-by-idx shape so the
    writer (ingest) and reader (``_resolve_staged_reads`` in the
    runner) agree byte-for-byte.
    """
    return staging_root / "reads" / str(prep_sample_idx) / "read.parquet"


def compute_read_source_path(staging_root: Path, prep_sample_idx: int) -> Path:
    """Canonical filesystem path for the record of where a prep_sample's staged reads
    were downloaded from: ``read_source.json`` beside its
    ``compute_reads_staging_path`` copy, in the same directory."""
    return compute_reads_staging_path(staging_root, prep_sample_idx).with_name("read_source.json")


# =============================================================================
# /sequence-range/* — control-plane sequence_idx allocator
# =============================================================================
# Mints contiguous bigint ranges (`sequence_idx_start..stop`) the data
# plane uses to key raw sequencing reads. POST is service-account-only
# (Scope.SEQUENCE_RANGE_MINT); who may GET is on get_sequence_range_route.

PATH_SEQUENCE_RANGE_PREFIX = "/sequence-range"
PATH_SEQUENCE_RANGE_ROOT = ""  # POST against the prefix itself
PATH_SEQUENCE_RANGE_BY_PREP_SAMPLE = "/{prep_sample_idx}"

URL_SEQUENCE_RANGE_PREFIX = f"{API_PREFIX}{PATH_SEQUENCE_RANGE_PREFIX}"
URL_SEQUENCE_RANGE_BY_PREP_SAMPLE = (
    f"{URL_SEQUENCE_RANGE_PREFIX}{PATH_SEQUENCE_RANGE_BY_PREP_SAMPLE}"
)

# =============================================================================
# /qc-check/* — per-prep_sample QC check rows and verdict
# =============================================================================

PATH_QC_CHECK_PREFIX = "/qc-check"
PATH_QC_CHECK_BY_PREP_SAMPLE = "/{prep_sample_idx}"

URL_QC_CHECK_PREFIX = f"{API_PREFIX}{PATH_QC_CHECK_PREFIX}"
URL_QC_CHECK_BY_PREP_SAMPLE = f"{URL_QC_CHECK_PREFIX}{PATH_QC_CHECK_BY_PREP_SAMPLE}"

# =============================================================================
# /mask-definition/* — control-plane read-filtering config identity
# =============================================================================
# Mints (idempotently, deduped on a canonical-config hash) the mask_idx that
# tags the data plane's read_mask / read_masked rows. POST on the root is
# service-account-only (Scope.READ_MASKED_DOGET).
#
# Three GETs are the mask discovery reads: which masks exist, what config a
# mask encodes, and which prep_samples are masked-complete under it. They carry no
# read data — only filter metadata and per-prep_sample completion state — so they sit
# at Scope.PREP_SAMPLE_READ (every human role holds it), narrowed per study for a
# plain user. The privacy-sensitive pulls (read_masked:doget,
# read_masked:export) are scoped separately.

PATH_MASK_DEFINITION_PREFIX = "/mask-definition"
PATH_MASK_DEFINITION_ROOT = ""  # POST (mint) / GET (list) against the prefix itself
PATH_MASK_DEFINITION_BY_IDX = "/{mask_idx}"  # GET one mask
PATH_MASK_DEFINITION_PREP_SAMPLE = "/{mask_idx}/prep-sample"  # GET the per-sample roster
# PATCH the CONFIG's lifecycle (active <-> deprecated). Mirrors
# PATH_REFERENCE_STATUS; a deprecated config cannot be minted against.
PATH_MASK_DEFINITION_STATUS = "/{mask_idx}/status"
# PATCH specific RUNS of the config (completed <-> invalidated), naming the
# prep_samples in the body. Bulk because the judgment is made per cohort, not per
# sample. Distinct from the route above: config lifecycle and run lifecycle are
# different questions (see qiita_common.models.MaskDefinitionStatus).
PATH_MASK_DEFINITION_SAMPLE_STATUS = "/{mask_idx}/sample-status"
# GET the per-insert SynDNA read counts of the selected prep_samples under the mask.
# Who may read it is on the route (routes/read_masked.py).
PATH_MASK_DEFINITION_SYNDNA_READ_COUNT = "/{mask_idx}/syndna-read-count"
# POST: mint the mask that a submission would mint for the same config after its
# host-filter profile was repointed (system_admin; routes/read_masked.py).
PATH_MASK_DEFINITION_SUCCESSOR = "/{mask_idx}/successor"

URL_MASK_DEFINITION_PREFIX = f"{API_PREFIX}{PATH_MASK_DEFINITION_PREFIX}"
URL_MASK_DEFINITION_BY_IDX = f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_BY_IDX}"
URL_MASK_DEFINITION_PREP_SAMPLE = f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_PREP_SAMPLE}"
URL_MASK_DEFINITION_STATUS = f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_STATUS}"
URL_MASK_DEFINITION_SAMPLE_STATUS = (
    f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_SAMPLE_STATUS}"
)
URL_MASK_DEFINITION_SYNDNA_READ_COUNT = (
    f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_SYNDNA_READ_COUNT}"
)
URL_MASK_DEFINITION_SUCCESSOR = f"{URL_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_SUCCESSOR}"

# =============================================================================
# /alignment-definition/* — control-plane sharded-alignment config identity
# =============================================================================
# The alignment_idx that keys the data plane's DuckLake `alignment` rows is minted
# at plan time by the align-plan route (not a public POST here). This surface is
# the alignment lifecycle, system_admin-only. Mirrors /mask-definition's
# status and sample-status routes.

PATH_ALIGNMENT_DEFINITION_PREFIX = "/alignment-definition"
# PATCH the CONFIG's lifecycle (active <-> deprecated).
PATH_ALIGNMENT_DEFINITION_STATUS = "/{alignment_idx}/status"
# PATCH specific RUNS of the config (completed <-> invalidated).
PATH_ALIGNMENT_DEFINITION_SAMPLE_STATUS = "/{alignment_idx}/sample-status"
# POST: give up on the align plan's unfinished blocks and clear the pending gates
# they covered, so the prep_samples can be re-planned with only_missing=true.
PATH_ALIGNMENT_DEFINITION_ABANDON_PLAN = "/{alignment_idx}/abandon-plan"
# POST: re-arm one COMPLETED align block ticket (or retry a FAILED re-run under a
# deprecated mask) so the align workflow replaces the block's rows.
PATH_ALIGNMENT_DEFINITION_RERUN_BLOCK = "/{alignment_idx}/rerun-block"
# POST: delete the alignment rows of one prep_sample that has no gate under the
# alignment (rows a block wrote under a prep_sample_idx nothing tracks).
PATH_ALIGNMENT_DEFINITION_PURGE_SAMPLE_ROWS = "/{alignment_idx}/purge-sample-rows"

URL_ALIGNMENT_DEFINITION_PREFIX = f"{API_PREFIX}{PATH_ALIGNMENT_DEFINITION_PREFIX}"
URL_ALIGNMENT_DEFINITION_STATUS = (
    f"{URL_ALIGNMENT_DEFINITION_PREFIX}{PATH_ALIGNMENT_DEFINITION_STATUS}"
)
URL_ALIGNMENT_DEFINITION_SAMPLE_STATUS = (
    f"{URL_ALIGNMENT_DEFINITION_PREFIX}{PATH_ALIGNMENT_DEFINITION_SAMPLE_STATUS}"
)
URL_ALIGNMENT_DEFINITION_ABANDON_PLAN = (
    f"{URL_ALIGNMENT_DEFINITION_PREFIX}{PATH_ALIGNMENT_DEFINITION_ABANDON_PLAN}"
)
URL_ALIGNMENT_DEFINITION_RERUN_BLOCK = (
    f"{URL_ALIGNMENT_DEFINITION_PREFIX}{PATH_ALIGNMENT_DEFINITION_RERUN_BLOCK}"
)
URL_ALIGNMENT_DEFINITION_PURGE_SAMPLE_ROWS = (
    f"{URL_ALIGNMENT_DEFINITION_PREFIX}{PATH_ALIGNMENT_DEFINITION_PURGE_SAMPLE_ROWS}"
)

# =============================================================================
# /alignment/* — Flight DoGet ticket for the alignment sink (feature-table OGU)
# =============================================================================
# Signs a DoGet ticket scoped to a single alignment run + its explicit
# prep_sample_idx cohort on the data plane's `alignment` table. Distinct prefix
# from /alignment-definition (the alignment identity CRUD).
#
# TWO mint paths, differing in where the cohort comes from and therefore in how
# it is authorized:
#
#   PATH_ALIGNMENT_DOGET         service-account-only (Scope.TICKET_DOGET). The
#                                compute job mints it at runtime; the body
#                                carries only work_ticket_idx and the route
#                                reads alignment_idx + the cohort from that
#                                ticket's action_context, already validated by
#                                the runner resolver at submit (and kept CP-side,
#                                off the wire).
#   PATH_ALIGNMENT_COHORT_DOGET  human-callable (Scope.ALIGNMENT_DOGET). The
#                                caller names the alignment in the path and the
#                                cohort in the body, so the route authorizes
#                                every sample per-study before signing. Both are
#                                POSTs under /alignment but never ambiguous:
#                                one has a path parameter, the other does not.

PATH_ALIGNMENT_PREFIX = "/alignment"
PATH_ALIGNMENT_DOGET = "/ticket/doget"
PATH_ALIGNMENT_COHORT_DOGET = "/{alignment_idx}/ticket/doget"

URL_ALIGNMENT_PREFIX = f"{API_PREFIX}{PATH_ALIGNMENT_PREFIX}"
URL_ALIGNMENT_DOGET = f"{URL_ALIGNMENT_PREFIX}{PATH_ALIGNMENT_DOGET}"
URL_ALIGNMENT_COHORT_DOGET = f"{URL_ALIGNMENT_PREFIX}{PATH_ALIGNMENT_COHORT_DOGET}"

# =============================================================================
# /definition-group/* — per-sample resolution across a definition group
# =============================================================================
# POST .../resolve: the member of a mask, alignment or processing group that each
# named prep_sample resolves to (human, prep_sample:read, VIEWER on each prep_sample).

PATH_DEFINITION_GROUP_PREFIX = "/definition-group"
PATH_DEFINITION_GROUP_RESOLVE = "/resolve"

URL_DEFINITION_GROUP_PREFIX = f"{API_PREFIX}{PATH_DEFINITION_GROUP_PREFIX}"
URL_DEFINITION_GROUP_RESOLVE = f"{URL_DEFINITION_GROUP_PREFIX}{PATH_DEFINITION_GROUP_RESOLVE}"

# =============================================================================
# /read-masked/* — Flight DoGet ticket for the masked-read surface
# =============================================================================
# Signs an Ed25519 DoGet ticket scoped to a single (prep_sample_idx, mask_idx) on
# the data plane's `read_masked` macro. POST .../ticket/doget is
# service-account-only (Scope.READ_MASKED_DOGET) and names both identifiers.
# Every read_masked ticket is signed by `sign_read_masked`, in the control plane's
# auth/tickets.py.
#
# The export a person drives: GET .../export resolves public names (QS, QB, a run's
# instrument_run_id) to the prep_samples that the caller may read, and names each
# processed one by its QM; POST .../export/ticket signs a DoGet ticket for one QM.
# Both require Scope.READ_MASKED_EXPORT.

PATH_READ_MASKED_PREFIX = "/read-masked"
PATH_READ_MASKED_DOGET = "/ticket/doget"
PATH_READ_MASKED_EXPORT = "/export"
PATH_READ_MASKED_EXPORT_TICKET = "/export/ticket"

URL_READ_MASKED_PREFIX = f"{API_PREFIX}{PATH_READ_MASKED_PREFIX}"
URL_READ_MASKED_DOGET = f"{URL_READ_MASKED_PREFIX}{PATH_READ_MASKED_DOGET}"
URL_READ_MASKED_EXPORT = f"{URL_READ_MASKED_PREFIX}{PATH_READ_MASKED_EXPORT}"
URL_READ_MASKED_EXPORT_TICKET = f"{URL_READ_MASKED_PREFIX}{PATH_READ_MASKED_EXPORT_TICKET}"

# =============================================================================
# /read/* — Flight DoGet ticket for a block's reads (block-compute streaming)
# =============================================================================
# Signs a DoGet ticket scoped to ONE block's `(prep_sample_idx, sequence_idx
# sub-range)` members, so a block-scoped compute job streams its reads from the
# data plane instead of reading a Parquet the control plane materialized onto
# shared scratch. POST is service-account-only (Scope.READ_DOGET — its own scope,
# not the generic ticket:doget; routes/read.py carries why) — the job mints it at
# runtime (short TTL; a SLURM queue can outlive a submit-time ticket), the same
# shape as /alignment/ticket/doget.
#
# The body carries only work_ticket_idx. The route reads the block's members
# from qiita.block_member (keeping a large member list CP-side, off the wire)
# and picks the selector — raw `read_block` for a read-mask block, mask-scoped
# `read_masked_block` for an align block — from the ticket's action_context (see
# block_read.resolve_block_read_scope).

PATH_READ_PREFIX = "/read"
PATH_READ_DOGET = "/ticket/doget"

URL_READ_PREFIX = f"{API_PREFIX}{PATH_READ_PREFIX}"
URL_READ_DOGET = f"{URL_READ_PREFIX}{PATH_READ_DOGET}"

# =============================================================================
# /assembly/* — one assembly run's contigs, and its feature -> genome map
# =============================================================================
# The two DoGet routes sign the same ticket for the data plane surfaces
# (`assembled_sequence` / `assembled_sequence_chunks`, and on the human route
# `bin_quality`), scoped to ONE assembly run — a `(prep_sample_idx,
# processing_idx)` pair — and differ in who may ask and how the pair is
# authorized. The split mirrors /alignment's exactly, for
# the reason Scope.ALIGNMENT_DOGET states there.
#
#   PATH_ASSEMBLY_DOGET      service-account-only (Scope.TICKET_DOGET). The job
#                            mints it at runtime; the pair rides the body.
#   PATH_ASSEMBLY_RUN_DOGET  human-callable (Scope.ASSEMBLY_DOGET). The caller
#                            names the run in the path, so the route authorizes
#                            that prep_sample against the caller's studies before
#                            signing.
#
# Either way the pair is what is signed; the data plane resolves that run's
# contigs through the lake's own assembly_membership. Why the resolution lives
# there is at the route (routes/assembly.py).
#
# PATH_ASSEMBLY_GENOME_MAP is not a ticket at all — `genome_idx` exists only in
# Postgres, so it is a control-plane read, the assembly twin of
# PATH_REFERENCE_GENOME_MAP. PATH_ASSEMBLY_MEMBERSHIP is its sibling over every
# kind, carrying the assembler's per-contig attributes instead of the genome.
#
# PATH_ASSEMBLY_PREP_SAMPLE is the export roster: the samples assembled under one
# run that the caller may READ, at the tier the reads above check. The
# /processing roster answers a different question (which samples the caller may
# submit against) at a higher tier.

PATH_ASSEMBLY_PREFIX = "/assembly"
PATH_ASSEMBLY_DOGET = "/ticket/doget"
PATH_ASSEMBLY_RUN_DOGET = "/{prep_sample_idx}/{processing_idx}/ticket/doget"
PATH_ASSEMBLY_GENOME_MAP = "/{prep_sample_idx}/{processing_idx}/genome-map"
# The tickets for one run's genome map and its CheckM rows, uncapped: the streamed
# twin of PATH_ASSEMBLY_GENOME_MAP, behind its gates.
PATH_ASSEMBLY_GENOME_MAP_DOGET = "/{prep_sample_idx}/{processing_idx}/genome-map/doget"
PATH_ASSEMBLY_MEMBERSHIP = "/{prep_sample_idx}/{processing_idx}/membership"
PATH_ASSEMBLY_PREP_SAMPLE = "/{processing_idx}/prep-sample"
# The ticket for the placements of one assembly processing's subjects over a cohort, on
# a reference's active krepp build, for a feature table's tree.
PATH_ASSEMBLY_PLACEMENT_DOGET = "/{processing_idx}/placement/doget"

URL_ASSEMBLY_PREFIX = f"{API_PREFIX}{PATH_ASSEMBLY_PREFIX}"
URL_ASSEMBLY_DOGET = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_DOGET}"
URL_ASSEMBLY_RUN_DOGET = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_RUN_DOGET}"
URL_ASSEMBLY_GENOME_MAP = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_GENOME_MAP}"
URL_ASSEMBLY_GENOME_MAP_DOGET = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_GENOME_MAP_DOGET}"
URL_ASSEMBLY_MEMBERSHIP = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_MEMBERSHIP}"
URL_ASSEMBLY_PREP_SAMPLE = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_PREP_SAMPLE}"
URL_ASSEMBLY_PLACEMENT_DOGET = f"{URL_ASSEMBLY_PREFIX}{PATH_ASSEMBLY_PLACEMENT_DOGET}"


# =============================================================================
# /processing/* — assembly run identity and its lifecycle
# =============================================================================
# A processing_idx is minted by the runner, not by a route: it is the
# canonical-params hash over {workflow, version, mask_idx, assembler}, and there
# is nothing to key on at HTTP submit. So this surface has no POST — only the
# reads and the two lifecycle PATCHes.
#
# The three GETs are the human read surface, at Scope.PREP_SAMPLE_READ and
# narrowed per study for a plain user, matching /mask-definition; the two PATCHes
# sit at Scope.PROCESSING_LIFECYCLE. Contig bytes stay on the assembly DoGet
# ticket (POST /assembly/ticket/doget, service-account-only). routes/processing.py
# carries what each gating rests on.

PATH_PROCESSING_PREFIX = "/processing"
PATH_PROCESSING_ROOT = ""  # GET (list) against the prefix itself
PATH_PROCESSING_BY_IDX = "/{processing_idx}"
PATH_PROCESSING_PREP_SAMPLE = "/{processing_idx}/prep-sample"  # GET the per-sample roster
# PATCH the run CONFIG's lifecycle (active <-> deprecated). Mirrors
# PATH_MASK_DEFINITION_STATUS; a deprecated run cannot be minted against.
PATH_PROCESSING_STATUS = "/{processing_idx}/status"
# PATCH specific RUNS of the config (completed <-> invalidated), naming the
# prep_samples in the body. Bulk because the judgment is made per cohort, not
# per sample. Distinct from the route above, which is the CONFIG's lifecycle.
PATH_PROCESSING_SAMPLE_STATUS = "/{processing_idx}/sample-status"

URL_PROCESSING_PREFIX = f"{API_PREFIX}{PATH_PROCESSING_PREFIX}"
URL_PROCESSING_BY_IDX = f"{URL_PROCESSING_PREFIX}{PATH_PROCESSING_BY_IDX}"
URL_PROCESSING_PREP_SAMPLE = f"{URL_PROCESSING_PREFIX}{PATH_PROCESSING_PREP_SAMPLE}"
URL_PROCESSING_STATUS = f"{URL_PROCESSING_PREFIX}{PATH_PROCESSING_STATUS}"
URL_PROCESSING_SAMPLE_STATUS = f"{URL_PROCESSING_PREFIX}{PATH_PROCESSING_SAMPLE_STATUS}"


# =============================================================================
# /auth/* — OIDC handoff, PAT mint/list/revoke, CLI device flow
# =============================================================================

PATH_AUTH_PREFIX = "/auth"
PATH_AUTH_WHOAMI = "/whoami"
PATH_AUTH_PAT = "/pat"
PATH_AUTH_TOKEN = "/token"
PATH_AUTH_TOKEN_BY_IDX = "/token/{token_idx}"
# Revoke the caller's own tokens of one origin (POST, `?origin=` required).
PATH_AUTH_TOKEN_REVOKE_ALL = "/token/revoke-all"
# Revoke the token the request is sent with (POST); a browser's sign-out.
PATH_AUTH_TOKEN_REVOKE_CURRENT = "/token/revoke-current"
PATH_AUTH_LOGIN = "/login"
PATH_AUTH_HANDOFF = "/handoff"
PATH_AUTH_CLI_EXCHANGE = "/cli-exchange"

URL_AUTH_PREFIX = f"{API_PREFIX}{PATH_AUTH_PREFIX}"
URL_AUTH_WHOAMI = f"{URL_AUTH_PREFIX}{PATH_AUTH_WHOAMI}"
URL_AUTH_PAT = f"{URL_AUTH_PREFIX}{PATH_AUTH_PAT}"
URL_AUTH_TOKEN = f"{URL_AUTH_PREFIX}{PATH_AUTH_TOKEN}"
URL_AUTH_TOKEN_BY_IDX = f"{URL_AUTH_PREFIX}{PATH_AUTH_TOKEN_BY_IDX}"
URL_AUTH_TOKEN_REVOKE_ALL = f"{URL_AUTH_PREFIX}{PATH_AUTH_TOKEN_REVOKE_ALL}"
URL_AUTH_TOKEN_REVOKE_CURRENT = f"{URL_AUTH_PREFIX}{PATH_AUTH_TOKEN_REVOKE_CURRENT}"
URL_AUTH_LOGIN = f"{URL_AUTH_PREFIX}{PATH_AUTH_LOGIN}"
URL_AUTH_HANDOFF = f"{URL_AUTH_PREFIX}{PATH_AUTH_HANDOFF}"
URL_AUTH_CLI_EXCHANGE = f"{URL_AUTH_PREFIX}{PATH_AUTH_CLI_EXCHANGE}"


# =============================================================================
# /terms — the terms of use (anonymous read) and the caller's acceptance
# =============================================================================

PATH_TERMS_PREFIX = "/terms"
PATH_TERMS_ROOT = ""  # GET against the prefix itself
PATH_TERMS_ACCEPTANCE = "/acceptance"

URL_TERMS_PREFIX = f"{API_PREFIX}{PATH_TERMS_PREFIX}"
URL_TERMS = f"{URL_TERMS_PREFIX}{PATH_TERMS_ROOT}"
URL_TERMS_ACCEPTANCE = f"{URL_TERMS_PREFIX}{PATH_TERMS_ACCEPTANCE}"


# =============================================================================
# /admin/* — service-account mint, principal lifecycle, audit feed
# =============================================================================

PATH_ADMIN_PREFIX = "/admin"
PATH_ADMIN_SERVICE_ACCOUNT = "/service-account"
# Resolve a human principal by email (POST body) to the handle the role/status
# routes below take.
PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL = "/principal/lookup-by-email"
PATH_ADMIN_PRINCIPAL_DISABLED = "/principal/{principal_idx}/disabled"
PATH_ADMIN_PRINCIPAL_RETIRED = "/principal/{principal_idx}/retired"
PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE = "/principal/{principal_idx}/system-role"
# Delete a user's account (system_admin). POST: the body carries the reason.
PATH_ADMIN_PRINCIPAL_DELETE = "/principal/{principal_idx}/delete"
# Move a user's studies and biosamples to another user (system_admin): POST.
PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP = "/principal/{principal_idx}/transfer-ownership"
PATH_ADMIN_AUDIT = "/audit"
PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS = "/principal/{principal_idx}/revoke-all-tokens"
# Revoke one principal's tokens of one origin (POST, `?origin=` required).
PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS = "/principal/{principal_idx}/revoke-tokens"
# Re-identification export: owner-submitted sample names for a study (optionally
# filtered to one sequenced_pool via ?sequenced_pool_idx=). system_admin only.
PATH_ADMIN_STUDY_OWNER_BIOSAMPLE_ID = "/study/{study_idx}/owner-biosample-id"
# Set or clear a biosample's retired flag (system_admin): PATCH.
PATH_ADMIN_BIOSAMPLE_RETIRED = "/biosample/{biosample_idx}/retired"
# Output equivalences between two definitions of one kind (system_admin, the kind's
# lifecycle scope): list (GET) and open (POST) on the root, show one, decide, revoke.
PATH_ADMIN_OUTPUT_EQUIVALENCE = "/output-equivalence"
PATH_ADMIN_OUTPUT_EQUIVALENCE_BY_IDX = "/output-equivalence/{output_equivalence_idx}"
PATH_ADMIN_OUTPUT_EQUIVALENCE_DECISION = "/output-equivalence/{output_equivalence_idx}/decision"
PATH_ADMIN_OUTPUT_EQUIVALENCE_REVOKE = "/output-equivalence/{output_equivalence_idx}/revoke"
# The audited edit of a definition's locked settings (system_admin, the kind's
# lifecycle scope): PATCH.
PATH_ADMIN_DEFINITION_SETTINGS = "/definition-settings/{definition_kind}/{definition_idx}"
# The web interface's catalog messages that a language lacks, and the placeholder
# mismatches between languages (wet_lab_admin+): GET.
PATH_ADMIN_TRANSLATION = "/translation"

URL_ADMIN_PREFIX = f"{API_PREFIX}{PATH_ADMIN_PREFIX}"
URL_ADMIN_SERVICE_ACCOUNT = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_SERVICE_ACCOUNT}"
URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL}"
URL_ADMIN_PRINCIPAL_DISABLED = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_DISABLED}"
URL_ADMIN_PRINCIPAL_RETIRED = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_RETIRED}"
URL_ADMIN_PRINCIPAL_SYSTEM_ROLE = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_SYSTEM_ROLE}"
URL_ADMIN_PRINCIPAL_DELETE = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_DELETE}"
URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP = (
    f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP}"
)
URL_ADMIN_AUDIT = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_AUDIT}"
URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS = (
    f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS}"
)
URL_ADMIN_PRINCIPAL_REVOKE_TOKENS = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS}"
URL_ADMIN_STUDY_OWNER_BIOSAMPLE_ID = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_STUDY_OWNER_BIOSAMPLE_ID}"
URL_ADMIN_BIOSAMPLE_RETIRED = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_BIOSAMPLE_RETIRED}"
URL_ADMIN_OUTPUT_EQUIVALENCE = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_OUTPUT_EQUIVALENCE}"
URL_ADMIN_OUTPUT_EQUIVALENCE_BY_IDX = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_OUTPUT_EQUIVALENCE_BY_IDX}"
URL_ADMIN_OUTPUT_EQUIVALENCE_DECISION = (
    f"{URL_ADMIN_PREFIX}{PATH_ADMIN_OUTPUT_EQUIVALENCE_DECISION}"
)
URL_ADMIN_OUTPUT_EQUIVALENCE_REVOKE = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_OUTPUT_EQUIVALENCE_REVOKE}"
URL_ADMIN_DEFINITION_SETTINGS = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_DEFINITION_SETTINGS}"
URL_ADMIN_TRANSLATION = f"{URL_ADMIN_PREFIX}{PATH_ADMIN_TRANSLATION}"


# =============================================================================
# /user/* — self-service profile (create, GET /me, PATCH /me)
# =============================================================================

PATH_USER_PREFIX = "/user"
PATH_USER_ROOT = ""  # POST against the prefix itself
PATH_USER_ME = "/me"

URL_USER_PREFIX = f"{API_PREFIX}{PATH_USER_PREFIX}"
URL_USER_ME = f"{URL_USER_PREFIX}{PATH_USER_ME}"


# =============================================================================
# /study/* — study CRUD, plus biosample + sequenced-sample under /study
# =============================================================================
# PATH_STUDY_PREFIX is the shared anchor for three routers: study itself,
# the biosample router whose paths are scoped under /study/{study_idx}/...,
# and the sequenced-sample list-by-study endpoint. URL_BIOSAMPLE_BY_STUDY
# / URL_SEQUENCED_SAMPLE_LIST_BY_STUDY below compose against this prefix.

PATH_STUDY_PREFIX = "/study"
PATH_STUDY_ROOT = ""  # POST (create) and GET (list) against the prefix itself
PATH_STUDY_BY_IDX = "/{study_idx}"
# Bulk lookup by the natural key that the body names. POST (not GET) so the value
# list rides in the body, which has no URL-line cap.
PATH_STUDY_LOOKUP = "/lookup"
# The public studies, for any caller including an anonymous one, paged by a study
# handle cursor (GET).
PATH_STUDY_PUBLIC = "/public"
# One study by its handle (QS<n>) or a classic study id, for any caller including an
# anonymous one (GET).
PATH_STUDY_BY_HANDLE = "/handle/{handle}"
# Per-study access rows (qiita.study_access): list/grant against the study,
# change-tier/revoke against one grantee's row.
PATH_STUDY_ACCESS = "/{study_idx}/access"
PATH_STUDY_ACCESS_BY_PRINCIPAL = "/{study_idx}/access/{principal_idx}"
# The owner's traditional-knowledge answer (PUT).
PATH_STUDY_TRADITIONAL_KNOWLEDGE = "/{study_idx}/traditional-knowledge"

URL_STUDY_PREFIX = f"{API_PREFIX}{PATH_STUDY_PREFIX}"
URL_STUDY_BY_IDX = f"{URL_STUDY_PREFIX}{PATH_STUDY_BY_IDX}"
URL_STUDY_LOOKUP = f"{URL_STUDY_PREFIX}{PATH_STUDY_LOOKUP}"
URL_STUDY_PUBLIC = f"{URL_STUDY_PREFIX}{PATH_STUDY_PUBLIC}"
URL_STUDY_BY_HANDLE = f"{URL_STUDY_PREFIX}{PATH_STUDY_BY_HANDLE}"
URL_STUDY_ACCESS = f"{URL_STUDY_PREFIX}{PATH_STUDY_ACCESS}"
URL_STUDY_ACCESS_BY_PRINCIPAL = f"{URL_STUDY_PREFIX}{PATH_STUDY_ACCESS_BY_PRINCIPAL}"
URL_STUDY_TRADITIONAL_KNOWLEDGE = f"{URL_STUDY_PREFIX}{PATH_STUDY_TRADITIONAL_KNOWLEDGE}"


# =============================================================================
# /run-folder/* — read-only inspection of a sequencing run folder on the cluster
# =============================================================================
# The bundled submit gestures need two facts that only exist on the filesystem:
# an Illumina run's instrument_run_id / model (from RunInfo.xml) and a PacBio
# run's barcode -> HiFi BAM index. Reading them server-side is what lets a
# submit run from a machine that does not mount the cluster.
#
# Not a resource under /sequencing-run: no run row exists yet at inspect time —
# the gesture inspects the folder in order to mint one.

PATH_RUN_FOLDER_PREFIX = "/run-folder"
# POST, not GET: the body carries an absolute path, and a path in a querystring
# lands in access logs and proxy caches. `inspect` is a verb, which the naming
# rule allows as a path segment.
PATH_RUN_FOLDER_INSPECT = "/inspect"


# =============================================================================
# /sequencing-run/* — run CRUD + sequenced-pool POST + sequenced-sample
# =============================================================================
# Like /study, this prefix is shared. The sequenced-sample router with
# prefix="/sequencing-run" composes URL_SEQUENCED_SAMPLE_FROM_RUN /
# URL_SEQUENCED_SAMPLE_LIST_BY_RUN below against PATH_SEQUENCING_RUN_PREFIX.

PATH_SEQUENCING_RUN_PREFIX = "/sequencing-run"
PATH_SEQUENCING_RUN_ROOT = ""  # POST against the prefix itself
# GET one sequencing_run by idx (run metadata incl. instrument_model).
PATH_SEQUENCING_RUN_BY_IDX = "/{sequencing_run_idx}"
# Bulk lookup of sequencing_run_idx by instrument_run_id; POST for the reason
# PATH_STUDY_LOOKUP gives.
PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID = "/lookup-by-instrument-run-id"
PATH_SEQUENCING_RUN_SEQUENCED_POOL = "/{sequencing_run_idx}/sequenced-pool"
PATH_SEQUENCED_POOL_PREFLIGHT = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/preflight"
)
# POST action: bulk-reassign the lane on the pool's run-preflight SQLite blob
# (wet_lab_admin+). A verb sub-path (not PATCH) because the preflight is not
# human-readable — there is no ETag to mint an If-Match from — and the operation
# is a server-side command (load blob -> run_preflight.update_lane -> store).
PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/preflight/update-lane"
)
# DELETE target: full hard-delete of one sequenced_pool (system_admin only).
PATH_SEQUENCED_POOL_BY_IDX = "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}"
# GET the pool's merged (multiqc-equivalent) QC report: read-metric rollup +
# per-sample reports + the run-level merged aggregate.
PATH_SEQUENCED_POOL_QC_REPORT = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/qc-report"
)
# GET the pool's end-to-end processing rollup (`PoolCompletionStatus`).
PATH_SEQUENCED_POOL_COMPLETION = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/completion"
)
# POST action: plan + submit the pool's bulk-block read masking. One call tiles
# the pool's samples into fixed ~10M-read blocks (partitioned by mask identity),
# persists the block cover-map + per-sample completion gate, and dispatches one
# block work ticket per block. A verb sub-path (not a resource) — it is a
# server-side command (resolve masks -> tile -> persist -> dispatch), replacing
# the per-sample fan-out of the CLI's submit-host-filter-pool.
PATH_SEQUENCED_POOL_BLOCK_MASK_PLAN = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/block-mask-plan"
)
# POST action: plan + submit the pool's bulk-block ALIGNMENT against a sharded
# reference. The align analog of block-mask-plan — one call resolves each sample's
# already-minted mask, mints an alignment_idx per mask partition, tiles the pool's
# masked reads into fixed ~10M-read blocks, persists the block cover-map +
# per-sample alignment gate, and dispatches one block work ticket per block. A verb
# sub-path (a server-side command), not a resource.
PATH_SEQUENCED_POOL_ALIGN_PLAN = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/align-plan"
)
# GET the alignments over this pool's samples: per alignment_idx, its config
# params and completed/total sample counts. Counts are scoped to the samples the
# CALLER may read, so they agree with what the alignment DoGet mint will sign.
PATH_SEQUENCED_POOL_ALIGNMENT = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/alignment"
)
# GET the cohort to mint an alignment DoGet ticket for: the pool's prep_samples
# that are BOTH readable by the caller and 'completed' for this alignment. The
# list this returns is a valid mint body by construction.
PATH_SEQUENCED_POOL_ALIGNMENT_COHORT = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/alignment/{alignment_idx}/cohort"
)
# GET the pool's exception drill-down: only the anomalous non-retired
# sequenced_samples — no usable reads (unprocessed or zero survived), missing any
# of the four submission accessions, or a genuinely-failed read-mask ticket (failed
# with no completed) — each with the flags naming why. The actionable subset of the
# roster, so an operator sees what needs attention without scanning every sample.
PATH_SEQUENCED_SAMPLE_EXCEPTIONS = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/sequenced-sample/exceptions"
)
# GET the pool's work-ticket state rollup: read-mask ticket coverage
# (samples with / without a ticket) plus per-STATE ticket counts (tickets as the
# denominator, no per-sample precedence collapse — distinct from the completion
# rollup's per-sample buckets).
PATH_SEQUENCED_POOL_WORK_TICKET_SUMMARY = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/work-ticket/summary"
)

URL_RUN_FOLDER_PREFIX = f"{API_PREFIX}{PATH_RUN_FOLDER_PREFIX}"
URL_RUN_FOLDER_INSPECT = f"{URL_RUN_FOLDER_PREFIX}{PATH_RUN_FOLDER_INSPECT}"

URL_SEQUENCING_RUN_PREFIX = f"{API_PREFIX}{PATH_SEQUENCING_RUN_PREFIX}"
URL_SEQUENCING_RUN_BY_IDX = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_BY_IDX}"
URL_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID}"
)
URL_SEQUENCING_RUN_SEQUENCED_POOL = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCING_RUN_SEQUENCED_POOL}"
)
URL_SEQUENCED_POOL_PREFLIGHT = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_PREFLIGHT}"
URL_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE}"
)
URL_SEQUENCED_POOL_BY_IDX = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_BY_IDX}"
URL_SEQUENCED_POOL_QC_REPORT = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_QC_REPORT}"
URL_SEQUENCED_POOL_COMPLETION = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_COMPLETION}"
URL_SEQUENCED_POOL_BLOCK_MASK_PLAN = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_BLOCK_MASK_PLAN}"
)
URL_SEQUENCED_POOL_ALIGN_PLAN = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_ALIGN_PLAN}"
URL_SEQUENCED_POOL_ALIGNMENT = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_ALIGNMENT}"
URL_SEQUENCED_POOL_ALIGNMENT_COHORT = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_ALIGNMENT_COHORT}"
)
URL_SEQUENCED_SAMPLE_EXCEPTIONS = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_EXCEPTIONS}"
URL_SEQUENCED_POOL_WORK_TICKET_SUMMARY = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_POOL_WORK_TICKET_SUMMARY}"
)


# =============================================================================
# /biosample/* — direct biosample GET/PATCH (study-scoped POST is above)
# =============================================================================
# Two routers, one prefix anchor each:
#   • POST/list under /study/{study_idx}/biosample  → composes on PATH_STUDY_PREFIX
#   • GET/PATCH /biosample/{biosample_idx}          → its own prefix

PATH_BIOSAMPLE_BY_STUDY = "/{study_idx}/biosample"
# Bulk import: a sheet's biosamples in one all-or-nothing POST.
PATH_BIOSAMPLE_BULK_BY_STUDY = "/{study_idx}/biosample/bulk"
# Bulk link: existing biosamples, named by the identifier kind that the body names,
# linked into the study in one all-or-nothing POST.
PATH_BIOSAMPLE_BULK_LINK_BY_STUDY = "/{study_idx}/biosample/bulk-link"
PATH_BIOSAMPLE_LIST_BY_STUDY = "/{study_idx}/biosample/list-idxs"
# Bulk lookup of the study's biosamples by the identifier kind that the body names;
# POST for the reason PATH_STUDY_LOOKUP gives.
PATH_BIOSAMPLE_LOOKUP_BY_STUDY = "/{study_idx}/biosample/lookup"
# Study-scoped single biosample: a GET view carrying this study's local
# metadata alongside the global metadata, and a metadata upsert PATCH. Both
# anchor on the /study router (the caller is authorized on the study).
PATH_BIOSAMPLE_BY_STUDY_AND_IDX = "/{study_idx}/biosample/{biosample_idx}"
PATH_BIOSAMPLE_METADATA_BY_STUDY = "/{study_idx}/biosample/{biosample_idx}/metadata"
# Link an existing biosample into the study (POST).
PATH_BIOSAMPLE_STUDY_LINK = "/{study_idx}/biosample/{biosample_idx}/link"
# The field exception on one biosample's value of one of the study's
# fields: read (GET), set (PUT), clear (DELETE).
PATH_BIOSAMPLE_FIELD_EXCEPTION = (
    "/{study_idx}/biosample/{biosample_idx}/field-exception/{study_field_idx}"
)
# The same study-scoped view, for a caller holding a study's own unique id for the
# sample instead of its idx: a unique-in-study field's display_name and the
# value it carries. POST (not GET) because the identifying value lives in the
# body — it can be the owner's own sample name, which is restricted and
# sometimes carries PII, so it must stay out of URLs and access logs.
PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD = "/{study_idx}/biosample/by-unique-field"
# The metadata upsert under that same addressing, so a caller who never holds an
# idx can complete a read-modify-write. It must be declared to FastAPI ahead of
# the {biosample_idx} form above: both are PATCH on the same path shape, and the
# literal segment is unreachable if the parameterized route registers first.
PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD = "/{study_idx}/biosample/by-unique-field/metadata"
# Create a study-local biosample field definition (POST). The study-scoped mint
# hangs off the /study router (the caller is authorized on the study); the
# by-idx path addresses a single definition under it, to read (GET) or edit
# (PATCH).
PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY = "/{study_idx}/biosample-field"
PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX = "/{study_idx}/biosample-field/{study_field_idx}"

PATH_BIOSAMPLE_PREFIX = "/biosample"
PATH_BIOSAMPLE_BY_IDX = "/{biosample_idx}"
# The studies that a biosample is actively linked to and the caller may read.
PATH_BIOSAMPLE_STUDY_LIST = "/{biosample_idx}/study/list"
# Bulk lookup by the natural key that the body names; POST for the reason
# PATH_STUDY_LOOKUP gives.
PATH_BIOSAMPLE_LOOKUP = "/lookup"
# Resolve a pool roster (one row per pool item, naming its biosample and projects by
# their identifiers) to biosample_idx + study links in one round trip; 422 lists
# every row's problem.
PATH_BIOSAMPLE_RESOLVE_ROSTER = "/resolve-roster"
# Presubmit a preflight (POST action); presubmit_preflight_route's docstring says
# what happens to each input sample.
PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT = "/presubmit-preflight"

URL_BIOSAMPLE_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_BY_STUDY}"
URL_BIOSAMPLE_BULK_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_BULK_BY_STUDY}"
URL_BIOSAMPLE_BULK_LINK_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_BULK_LINK_BY_STUDY}"
URL_BIOSAMPLE_LIST_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_LIST_BY_STUDY}"
URL_BIOSAMPLE_LOOKUP_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_LOOKUP_BY_STUDY}"
URL_BIOSAMPLE_BY_STUDY_AND_IDX = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_BY_STUDY_AND_IDX}"
URL_BIOSAMPLE_METADATA_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_METADATA_BY_STUDY}"
URL_BIOSAMPLE_STUDY_LINK = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_STUDY_LINK}"
URL_BIOSAMPLE_FIELD_EXCEPTION = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_FIELD_EXCEPTION}"
URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD}"
URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD = (
    f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD}"
)
URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY}"
URL_BIOSAMPLE_STUDY_FIELD_BY_IDX = f"{URL_STUDY_PREFIX}{PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX}"
URL_BIOSAMPLE_PREFIX = f"{API_PREFIX}{PATH_BIOSAMPLE_PREFIX}"
URL_BIOSAMPLE_BY_IDX = f"{URL_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_BY_IDX}"
URL_BIOSAMPLE_STUDY_LIST = f"{URL_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_STUDY_LIST}"
URL_BIOSAMPLE_LOOKUP = f"{URL_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_LOOKUP}"
URL_BIOSAMPLE_RESOLVE_ROSTER = f"{URL_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_RESOLVE_ROSTER}"
URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT = f"{URL_BIOSAMPLE_PREFIX}{PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT}"


# =============================================================================
# /sequenced-sample/* — direct GET/PATCH + run/study-scoped list endpoints
# =============================================================================
# Three routers anchored at three different prefixes:
#   • POST /sequencing-run/{run}/sequenced-pool/{pool}/sequenced-sample
#   • GET  /sequencing-run/{run}/sequenced-sample/list-idxs
#   • GET  /study/{study}/sequenced-sample/list-idxs
#   • GET/PATCH /sequenced-sample/{sequenced_sample_idx}

PATH_SEQUENCED_SAMPLE_FROM_RUN = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/sequenced-sample"
)
PATH_SEQUENCED_SAMPLE_LIST_BY_RUN = "/{sequencing_run_idx}/sequenced-sample/list-idxs"
# Run-scoped sibling of LIST_BY_RUN that returns the richer per-sample rows
# (SequencedSampleListResponse), not bare idxs — hence the `list` segment
# rather than `list-idxs`, paralleling LIST_BY_POOL.
PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL = "/{sequencing_run_idx}/sequenced-sample/list"
PATH_SEQUENCED_SAMPLE_LIST_BY_STUDY = "/{study_idx}/sequenced-sample/list-idxs"
PATH_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX = "/{study_idx}/sequenced-sample/{sequenced_sample_idx}"
PATH_SEQUENCED_SAMPLE_METADATA_BY_STUDY = (
    "/{study_idx}/sequenced-sample/{sequenced_sample_idx}/metadata"
)
# The field exception on one sequenced sample's (its prep_sample's) value
# of one of the study's fields: read (GET), set (PUT), clear (DELETE).
PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION = (
    "/{study_idx}/sequenced-sample/{sequenced_sample_idx}/field-exception/{study_field_idx}"
)
# The distinct sequenced_pools a study's samples sit in — the study-first join
# the run-centric pool routes never expose. Composes under PATH_STUDY_PREFIX.
PATH_SEQUENCED_POOL_BY_STUDY = "/{study_idx}/sequenced-pool"
# Pool-scoped sibling of LIST_BY_RUN. Returns richer per-sample rows
# (prep_sample_idx + sequenced_pool_item_id), hence the `list` segment rather
# than `list-idxs`. Anchored on /sequencing-run so require_sequenced_pool_in_run
# can check both ids in one round trip.
PATH_SEQUENCED_SAMPLE_LIST_BY_POOL = (
    "/{sequencing_run_idx}/sequenced-pool/{sequenced_pool_idx}/sequenced-sample/list"
)

PATH_SEQUENCED_SAMPLE_PREFIX = "/sequenced-sample"
PATH_SEQUENCED_SAMPLE_BY_IDX = "/{sequenced_sample_idx}"

URL_SEQUENCED_SAMPLE_FROM_RUN = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_FROM_RUN}"
URL_SEQUENCED_SAMPLE_LIST_BY_RUN = f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_LIST_BY_RUN}"
URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL}"
)
URL_SEQUENCED_SAMPLE_LIST_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_SEQUENCED_SAMPLE_LIST_BY_STUDY}"
URL_SEQUENCED_POOL_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_SEQUENCED_POOL_BY_STUDY}"
URL_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX = (
    f"{URL_STUDY_PREFIX}{PATH_SEQUENCED_SAMPLE_BY_STUDY_AND_IDX}"
)
URL_SEQUENCED_SAMPLE_METADATA_BY_STUDY = (
    f"{URL_STUDY_PREFIX}{PATH_SEQUENCED_SAMPLE_METADATA_BY_STUDY}"
)
URL_SEQUENCED_SAMPLE_FIELD_EXCEPTION = f"{URL_STUDY_PREFIX}{PATH_SEQUENCED_SAMPLE_FIELD_EXCEPTION}"
URL_SEQUENCED_SAMPLE_LIST_BY_POOL = (
    f"{URL_SEQUENCING_RUN_PREFIX}{PATH_SEQUENCED_SAMPLE_LIST_BY_POOL}"
)
URL_SEQUENCED_SAMPLE_PREFIX = f"{API_PREFIX}{PATH_SEQUENCED_SAMPLE_PREFIX}"
URL_SEQUENCED_SAMPLE_BY_IDX = f"{URL_SEQUENCED_SAMPLE_PREFIX}{PATH_SEQUENCED_SAMPLE_BY_IDX}"


# =============================================================================
# /prep-sample/* — prep-sample reads (study membership)
# =============================================================================
# The study list returns richer per-study rows (study_idx + both accessions)
# as StudyListResponse, hence the `list` segment rather than `list-idxs`.

PATH_PREP_SAMPLE_PREFIX = "/prep-sample"
PATH_PREP_SAMPLE_STUDY_LIST = "/{prep_sample_idx}/study/list"
# Reversible operator disposition of a prep_sample: PATCH the `retired` flag so
# an empty / failed-yield well drops out of (or returns to) a pool's active set
# without a raw production UPDATE. Reversible by design (a misclassified well
# must be recoverable), unlike the terminal principal retire.
PATH_PREP_SAMPLE_RETIRED = "/{prep_sample_idx}/retired"
# Create a study-local prep_sample field definition (POST). The study-scoped mint
# hangs off the /study router (the caller is authorized on the study); the
# by-idx path addresses a single definition under it, to read (GET) or edit
# (PATCH).
PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY = "/{study_idx}/prep-sample-field"
PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX = "/{study_idx}/prep-sample-field/{study_field_idx}"
# Link existing prep_samples into the study, all or nothing (POST). Hangs off the
# /study router, like the biosample bulk link it follows.
PATH_PREP_SAMPLE_BULK_LINK_BY_STUDY = "/{study_idx}/prep-sample/bulk-link"

# =============================================================================
# /exported-identifier — the public handle a published table carries per sample
# =============================================================================
# POST, and not only because it writes: the cohort has to ride the body, like
# /study/lookup, because a feature table's cohort is a pool's or a study's worth
# of prep_samples and routinely spans pools, neither of which a query string can carry.

PATH_EXPORTED_IDENTIFIER_PREFIX = "/exported-identifier"
PATH_EXPORTED_IDENTIFIER_ROOT = ""  # POST against the prefix itself

URL_EXPORTED_IDENTIFIER_PREFIX = f"{API_PREFIX}{PATH_EXPORTED_IDENTIFIER_PREFIX}"
URL_EXPORTED_IDENTIFIER = f"{URL_EXPORTED_IDENTIFIER_PREFIX}{PATH_EXPORTED_IDENTIFIER_ROOT}"


# =============================================================================
# /exported-feature — the public handle a published table carries per ROW
# =============================================================================
# The other axis of the same artifact: /exported-identifier names the columns
# (processed samples), this names the rows (genomes and features). POST for the
# same two reasons — it mints, and the entity set has to ride the body.

PATH_EXPORTED_FEATURE_PREFIX = "/exported-feature"
PATH_EXPORTED_FEATURE_ROOT = ""  # POST against the prefix itself

URL_EXPORTED_FEATURE_PREFIX = f"{API_PREFIX}{PATH_EXPORTED_FEATURE_PREFIX}"
URL_EXPORTED_FEATURE = f"{URL_EXPORTED_FEATURE_PREFIX}{PATH_EXPORTED_FEATURE_ROOT}"


# =============================================================================
# /exported-processing — the public handle a published bundle's manifest cites
# =============================================================================
# The third axis: /exported-identifier names a table's columns, /exported-feature
# its rows, and this names what was DONE to produce it. POST because it mints, and
# against the prefix like its two siblings.

PATH_EXPORTED_PROCESSING_PREFIX = "/exported-processing"
PATH_EXPORTED_PROCESSING_ROOT = ""  # POST against the prefix itself

URL_EXPORTED_PROCESSING_PREFIX = f"{API_PREFIX}{PATH_EXPORTED_PROCESSING_PREFIX}"
URL_EXPORTED_PROCESSING = f"{URL_EXPORTED_PROCESSING_PREFIX}{PATH_EXPORTED_PROCESSING_ROOT}"


URL_PREP_SAMPLE_PREFIX = f"{API_PREFIX}{PATH_PREP_SAMPLE_PREFIX}"
URL_PREP_SAMPLE_STUDY_LIST = f"{URL_PREP_SAMPLE_PREFIX}{PATH_PREP_SAMPLE_STUDY_LIST}"
URL_PREP_SAMPLE_RETIRED = f"{URL_PREP_SAMPLE_PREFIX}{PATH_PREP_SAMPLE_RETIRED}"
URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY}"
URL_PREP_SAMPLE_STUDY_FIELD_BY_IDX = f"{URL_STUDY_PREFIX}{PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX}"
URL_PREP_SAMPLE_BULK_LINK_BY_STUDY = f"{URL_STUDY_PREFIX}{PATH_PREP_SAMPLE_BULK_LINK_BY_STUDY}"


# =============================================================================
# /biosample-global-field, /prep-sample-global-field — the global field registries
# =============================================================================
# A registry is global, so it hangs off its own prefix rather than a segment
# under /biosample: a literal GET sub-path there is shadowed by that router's
# GET /{biosample_idx}, which coerces the segment to int and 422s unless it is
# registered first. Having its own prefix removes any ordering constraint.

PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX = "/biosample-global-field"
PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT = ""  # list against the prefix itself
PATH_BIOSAMPLE_GLOBAL_FIELD_TERM = "/{internal_name}/term"
PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX = "/prep-sample-global-field"
PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT = ""  # list against the prefix itself
PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM = "/{internal_name}/term"

URL_BIOSAMPLE_GLOBAL_FIELD_PREFIX = f"{API_PREFIX}{PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX}"
URL_BIOSAMPLE_GLOBAL_FIELD_LIST = (
    f"{URL_BIOSAMPLE_GLOBAL_FIELD_PREFIX}{PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT}"
)
URL_BIOSAMPLE_GLOBAL_FIELD_TERM = (
    f"{URL_BIOSAMPLE_GLOBAL_FIELD_PREFIX}{PATH_BIOSAMPLE_GLOBAL_FIELD_TERM}"
)
URL_PREP_SAMPLE_GLOBAL_FIELD_PREFIX = f"{API_PREFIX}{PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX}"
URL_PREP_SAMPLE_GLOBAL_FIELD_LIST = (
    f"{URL_PREP_SAMPLE_GLOBAL_FIELD_PREFIX}{PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT}"
)
URL_PREP_SAMPLE_GLOBAL_FIELD_TERM = (
    f"{URL_PREP_SAMPLE_GLOBAL_FIELD_PREFIX}{PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM}"
)

# =============================================================================
# /feature-table — a feature table of stored values over a cohort
# =============================================================================
PATH_FEATURE_TABLE_PREFIX = "/feature-table"
PATH_FEATURE_TABLE_ROOT = ""  # POST against the prefix itself
URL_FEATURE_TABLE_PREFIX = f"{API_PREFIX}{PATH_FEATURE_TABLE_PREFIX}"
URL_FEATURE_TABLE = f"{URL_FEATURE_TABLE_PREFIX}{PATH_FEATURE_TABLE_ROOT}"

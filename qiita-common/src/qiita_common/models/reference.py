"""Reference-database models: staging lifecycle, reference metadata, indexes,
field-data enums, and the closed sequencing-platform and access-tier enums
shared with the biosample, study, and sequencing surfaces."""

from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from qiita_common.auth_constants import MAX_NAME_LENGTH, MAX_REASON_LENGTH, MAX_VERSION_LENGTH


class ReferenceStatus(StrEnum):
    """Lifecycle states of a reference database during staging.

    Mirrored DB-side by the `status` column on `qiita.reference`, which is a
    plain `TEXT` + `CHECK` column (not a Postgres `CREATE TYPE` ENUM) — so this
    enum is intentionally not covered by the parity tests. Keep this set and
    the matching `CHECK` list in sync by hand.
    """

    PENDING = "pending"
    HASHING = "hashing"
    MINTING = "minting"
    LOADING = "loading"
    # `indexing` is entered only by the host-reference-add workflow, after
    # `loading`, while the rype index is built. Regular references skip it
    # (loading → active directly), so `loading` keeps both outgoing edges.
    INDEXING = "indexing"
    ACTIVE = "active"
    FAILED = "failed"


# The statuses whose data is servable over Flight: `active` (loaded) or `indexing` (a
# sharded reference whose data is loaded while its per-shard indexes build). Any other
# status may hold partial or stale rows.
SERVABLE_REFERENCE_STATUSES = (ReferenceStatus.ACTIVE, ReferenceStatus.INDEXING)


class ReferenceHandle(BaseModel):
    """A reference by its public `(name, version)` handle, as `GET /reference` lists it
    and as someone reproducing a result would cite it."""

    model_config = ConfigDict(extra="forbid")

    name: Annotated[str, Field(min_length=1, max_length=MAX_NAME_LENGTH)]
    version: Annotated[str, Field(min_length=1, max_length=MAX_VERSION_LENGTH)]

    def label(self) -> str:
        """`name version`, how a message names the reference."""
        return f"{self.name} {self.version}"


# How a message names a reference_idx no row holds: a deleted reference, or an idx that
# never named one.
MISSING_REFERENCE_LABEL = "(no such reference)"


class ReadMaskReason(StrEnum):
    """Why a read is kept or dropped by a read mask.

    One value per row of the DuckLake `read_mask` table (the `reason` column).
    `pass` survives the mask (its recorded trims are applied by the `read_masked`
    macro); every other value excludes the read from `read_masked`. The `qc_*`
    values come from the `qc` step's `filter_read` fail reasons; the `host_*`
    values come from the `host_filter` step's rype / minimap2 hits;
    `twist_no_adaptor` comes from the long-read `lima` adapter chain.

    Reason precedence (privacy-critical): a read that both fails QC and hits the
    host filter records the `host_*` hit, so a host/human read can never leak
    through a code path that only inspects `qc_*`. Host classification runs only
    on the QC-pass subset, so `host_*` only ever overrides `pass`. Each step in
    the chain classifies only rows still `pass` and falls through to the incoming
    reason, so an earlier verdict is never overwritten by a later step.

    `twist_no_adaptor` marks a HiFi read in which lima found no Twist adaptor. Such
    a read is not a library molecule from this run — it is artifactual, not a real
    read whose adapter ligation merely failed. It therefore counts toward `raw`
    only, and is excluded from the biological bucket along with the `qc_*` values.

    `spikein_syndna` marks a SynDNA spike-in: added in the lab, so not a molecule
    from the sample. It is excluded from `biological` and carries its OWN count
    bucket — so the read accounting balances, since a spike-in read leaves
    `biological` and must be accounted somewhere. Its rows are RETAINED in
    `read_mask`, so a later per-insert quantification can re-derive exactly those
    reads without a re-ingest. (That quantification is COVERAGE DEPTH, not this
    count — see the SynDNA cell-count issue.)

    Note the biological predicate is a WHITELIST (`pass` + `host_*`), not
    `NOT LIKE 'qc_%'`: a new reason must be classified explicitly, never bucketed
    as biological by default.

    Backs a DuckLake VARCHAR column, NOT a Postgres `CREATE TYPE ... AS ENUM`.
    Per the enum-parity carve-out in CLAUDE.md (a StrEnum backed by a
    non-Postgres column is a valid, deliberate choice), it has no `ENUM_PAIRS`
    entry and is out of scope for the parity test.
    """

    PASS = "pass"
    QC_TOO_SHORT = "qc_too_short"
    QC_TOO_LONG = "qc_too_long"
    QC_LOW_QUALITY = "qc_low_quality"
    QC_TOO_MANY_N = "qc_too_many_n"
    HOST_RYPE = "host_rype"
    HOST_MINIMAP2 = "host_minimap2"
    TWIST_NO_ADAPTOR = "twist_no_adaptor"
    SPIKEIN_SYNDNA = "spikein_syndna"


class ReadMaskBucket(StrEnum):
    """Which `sequenced_sample` read-count column a `ReadMaskReason` contributes to.

    Every reason counts toward `raw` (it is a row in the mask). Beyond that:

    * `BIOLOGICAL` — a molecule from the sample that survived the technical
      filters. `pass` plus the `host_*` hits: a human read is still a biological
      read, just one we deplete. `quality_filtered` is the `pass` SUBSET of this
      bucket, not a bucket of its own.
    * `SPIKEIN` — added in the lab. Disjoint from BIOLOGICAL, with its own column,
      so the accounting balances: a spike-in read leaves BIOLOGICAL and has to be
      counted somewhere. (This is a MASKING metric. The cell-count model consumes
      per-insert COVERAGE DEPTH, not this read count.)
    * `RAW_ONLY` — counted nowhere else. QC failures, and `twist_no_adaptor`
      (a read with no Twist adaptor is artifactual, not a library molecule).

    This map is a WHITELIST, deliberately. The predicate it replaced was
    `reason NOT LIKE 'qc_%'` — fail-OPEN, so every reason added since would have
    been silently counted as biological. `test_read_mask_buckets` fails on any
    unclassified reason, so a new one must be placed here on purpose.
    """

    BIOLOGICAL = "biological"
    SPIKEIN = "spikein"
    RAW_ONLY = "raw_only"


READ_MASK_BUCKET: dict[ReadMaskReason, ReadMaskBucket] = {
    ReadMaskReason.PASS: ReadMaskBucket.BIOLOGICAL,
    ReadMaskReason.HOST_RYPE: ReadMaskBucket.BIOLOGICAL,
    ReadMaskReason.HOST_MINIMAP2: ReadMaskBucket.BIOLOGICAL,
    ReadMaskReason.SPIKEIN_SYNDNA: ReadMaskBucket.SPIKEIN,
    ReadMaskReason.QC_TOO_SHORT: ReadMaskBucket.RAW_ONLY,
    ReadMaskReason.QC_TOO_LONG: ReadMaskBucket.RAW_ONLY,
    ReadMaskReason.QC_LOW_QUALITY: ReadMaskBucket.RAW_ONLY,
    ReadMaskReason.QC_TOO_MANY_N: ReadMaskBucket.RAW_ONLY,
    ReadMaskReason.TWIST_NO_ADAPTOR: ReadMaskBucket.RAW_ONLY,
}


def read_mask_reason_sql_list(bucket: ReadMaskBucket) -> str:
    """A SQL `IN (...)` list of the reasons in `bucket`, sorted for determinism.

    The single source of truth for the count predicates in
    `qiita_control_plane.actions.library._read_mask_counts`. The data plane's
    `mask_metrics_counts` (Rust) MUST emit the same lists — it cannot import this,
    so the two are kept in lockstep by `test_rust_reason_lists_match_the_python_bucket_map`
    (NOT the block e2e test, whose fixture emits no `spikein_syndna` rows), which asserts
    both paths produce identical counts."""
    reasons = sorted(r.value for r, b in READ_MASK_BUCKET.items() if b is bucket)
    return ", ".join(f"'{r}'" for r in reasons)


class GenomeSource(StrEnum):
    """Controlled vocabulary for a genome's provenance (`qiita.genome.source`).

    `genbank` / `refseq` are the two NCBI assembly repositories; `qiita` marks a
    genome derived from a qiita sample itself — those rows additionally carry
    the originating `prep_sample_idx` on `qiita.genome` (enforced by the
    `genome_qiita_origin_check` biconditional CHECK: prep_sample_idx set iff
    source = 'qiita'). Extend deliberately (a new migration + a new value here);
    ingest rejects anything outside the set.

    Backs the `qiita.genome.source` column, which is plain `TEXT` + `CHECK`
    (`genome_source_check`), NOT a Postgres `CREATE TYPE ... AS ENUM`. Per the
    enum-parity carve-out in CLAUDE.md, it has no `ENUM_PAIRS` entry and is out
    of scope for the parity test; the light `test_genome_schema` CHECK↔StrEnum
    guard catches drift instead. Keep this set and the CHECK list in sync by hand.
    """

    GENBANK = "genbank"
    REFSEQ = "refseq"
    QIITA = "qiita"


class FieldDataType(StrEnum):
    """Closed set of value kinds a biosample/prep_sample field may carry.

    Mirrors the Postgres `qiita.field_data_type` enum. Members map 1:1 to the
    value_* columns on the EAV metadata tables: a field with this data_type
    must have its value written into the matching value_* column. The match
    is enforced at write time by the biosample_metadata_apply_field_contract
    trigger (and its prep-sample twin).
    """

    TEXT = "text"
    NUMERIC = "numeric"
    BOOLEAN = "boolean"
    DATE = "date"
    TERMINOLOGY = "terminology"


class Platform(StrEnum):
    """Closed set of sequencing platforms recognized by the system.

    Mirrors the Postgres `qiita.platform` enum. Values are the canonical
    platform names from ENA's SRA XSD, lowercased for Postgres convention,
    so downstream submission paths can map 1:1 without a translation
    table. New values may be added as additional platforms come online;
    existing values cannot be removed once any row references them.
    """

    ILLUMINA = "illumina"
    PACBIO_SMRT = "pacbio_smrt"
    OXFORD_NANOPORE = "oxford_nanopore"
    DNBSEQ = "dnbseq"
    LS454 = "ls454"
    ION_TORRENT = "ion_torrent"
    COMPLETE_GENOMICS = "complete_genomics"


class Tier(StrEnum):
    """Closed set of access-tier values used for user-to-study access levels
    and for data-visibility requirements.

    Mirrors the Postgres `qiita.tier` enum. Members are listed in ascending
    privilege order; a higher tier implies all lower tiers' privileges.
    `study_access` rows cannot carry `'public'` — a principal with no
    `study_access` row has effective tier `'public'` by absence.
    """

    PUBLIC = "public"
    VIEWER = "viewer"
    MEMBER = "member"
    ADMIN = "admin"


# The tiers a `study_access` row can carry (`study_access_no_public_tier`).
STORABLE_ACCESS_TIERS: frozenset[Tier] = frozenset({Tier.VIEWER, Tier.MEMBER, Tier.ADMIN})


ReferenceKind = Literal["sequence_reference", "taxonomy_authority", "artifact_sequence_set"]
"""Kinds of reference, mirroring the `qiita.reference.kind` TEXT/CHECK column
(NOT a Postgres ENUM — see the reference migrations). `artifact_sequence_set` is
an indexless set of artifact sequences (e.g. the canonical adapter set the QC
step trims against): ingested through the same kind-agnostic reference-add flow,
but carries no taxonomy and builds no rype/minimap2 index."""

# The kinds whose reference carries a taxonomy keyed by feature: a sequence reference's
# own, and a taxonomy authority's (NCBI, GTDB, …). An allowlist, so a kind added later is
# refused until someone says it classifies.
CLASSIFYING_REFERENCE_KINDS: frozenset[ReferenceKind] = frozenset(
    {"sequence_reference", "taxonomy_authority"}
)


class ReferenceCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    version: str = Field(min_length=1, max_length=MAX_VERSION_LENGTH)
    kind: ReferenceKind
    # Orthogonal to `kind`: a host reference is still a sequence_reference,
    # but is used as a negative filter (reads matching it are removed). The
    # rype index built for it is wired in as rype's `negative_index`.
    is_host: bool = False


class ReferenceResponse(BaseModel):
    reference_idx: Annotated[int, Field(gt=0)]
    name: str
    version: str
    kind: ReferenceKind
    status: ReferenceStatus
    is_host: bool
    # `created_by_idx` is the canonical owner reference, FK to qiita.principal.
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime


class PrepProtocolResponse(BaseModel):
    """A prep protocol an operator picks for `submit-bcl-convert
    --prep-protocol-idx`. Mirrors a `qiita.prep_protocol` row; the table's PK
    column is `idx`, surfaced here as `prep_protocol_idx` to match the FK column
    name on `prep_sample`."""

    prep_protocol_idx: Annotated[int, Field(gt=0)]
    name: str
    description: str | None
    retired: bool
    # `created_by_idx` is the canonical owner reference, FK to qiita.principal.
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime


# The minimap2 `.mmi` subject index. DUAL-PURPOSE: the second host-filter pass AND a
# per-shard analysis-alignment index the sharded aligner consumes. Use this neutral
# name in the analysis-reference (sharding / alignment) context;
# HOST_FILTER_INDEX_TYPE_MINIMAP2 below is the SAME value, aliased for the
# host-filter context so that code reads in host-filter terms.
INDEX_TYPE_MINIMAP2 = "minimap2"

# The two search-index types a host reference must carry to host-filter: a rype
# `.ryxdi` minimizer index (first pass) and a minimap2 `.mmi` (second pass). Shared
# so the runner's "must carry both" gate (_resolve_host_filter_indexes) and the
# CLI's submit-host-filter-pool pre-check resolve the same pair instead of pinning
# the literals independently and drifting.
HOST_FILTER_INDEX_TYPE_RYPE = "rype"
HOST_FILTER_INDEX_TYPE_MINIMAP2 = INDEX_TYPE_MINIMAP2
HOST_FILTER_REQUIRED_INDEX_TYPES = frozenset(
    {HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2}
)

# The minimap2 presets a host `.mmi` may be built with: the CLI's choices, which the
# host workflows' `minimap2_preset` enum must equal (pinned in the control plane's
# loader tests).
MINIMAP2_HOST_PRESETS = ("sr", "map-ont", "map-pb", "map-hifi", "asm5", "asm10", "asm20")

# The bowtie2 subject index (`.bt2` set), an ANALYSIS-alignment index the sharded
# aligner consumes. bowtie2 is analysis-only (unlike dual-purpose rype/minimap2), so
# it is deliberately NOT in HOST_FILTER_REQUIRED_INDEX_TYPES. Mirrors the
# `reference_index.index_type` CHECK allow-list (plain TEXT+CHECK, no Postgres ENUM
# twin — see CLAUDE.md "Enum parity").
INDEX_TYPE_BOWTIE2 = "bowtie2"

# The whole-reference rype ROUTER `.ryxdi`: a single multi-bucket rype index
# over the entire reference, one bucket per shard (`bucket_name = str(shard_id)`),
# that one `rype_classify` pass turns into the `read_to_shard` table the sharded
# aligners need. Analysis-only (like bowtie2) — NOT in
# HOST_FILTER_REQUIRED_INDEX_TYPES. Written by the `build_routing_index` native
# job with `shard_id` NULL (whole-reference, not per-shard).
#
# Admitted into the `reference_index.index_type` CHECK allow-list by
# 20260711000000_reference_index_rype_router_type.sql: the sharded reference-add
# path builds the router and registers the row. Previously the router was
# native-job-only and its path passed directly to the align job, so no row
# carried it yet.
INDEX_TYPE_RYPE_ROUTER = "rype_router"

# A krepp phylogenetic-placement index, built outside Qiita and registered onto an
# existing reference. Not a host-filter index (HOST_FILTER_REQUIRED_INDEX_TYPES);
# mirrors the index_type CHECK allow-list. Its state moves through ReferenceIndexState;
# the reference_index_lifecycle_is_krepp CHECK keeps every other type `active`.
INDEX_TYPE_KREPP = "krepp"

# A sylph two-stage `.syl2db` database for assembly-free taxonomic profiling (miint's
# `sylph_profile`), one genome per `genome_idx`. Whole-reference (shard_id NULL), not a
# host-filter index; mirrors the index_type CHECK allow-list. Written by the
# `build_sylph_index` native job.
INDEX_TYPE_SYLPH = "sylph"

# A SortMeRNA index of a 16S `sequence_reference` (`qiita_common.sortmerna_constants`
# says what the folder holds). Whole-reference (shard_id NULL); mirrors the index_type
# CHECK allow-list.
INDEX_TYPE_SORTMERNA = "sortmerna"

# Index types whose `fs_path` is relative to PATH_DERIVED and names a sealed folder
# (SHA256SUMS + manifest.json) that jobs read through the orchestrator's node cache
# (qiita_compute_orchestrator.node_cache). Every other type's `fs_path` is a host path.
# A `reference_index_<type>_path_is_relative` CHECK enforces the relative path; a type
# added here needs one (a test checks every type here).
NODE_CACHED_INDEX_TYPES = frozenset({INDEX_TYPE_KREPP, INDEX_TYPE_SORTMERNA})
# The key in a NODE_CACHED_INDEX_TYPES row's `params` holding the sha256 of its
# folder's SHA256SUMS file.
SHA256SUMS_SHA256_PARAM = "sha256sums_sha256"
# The `params` key holding the work ticket that built a `sylph` or `sortmerna` row. Of a
# reference's rows of one of those types, the one built by the newest ticket is read
# (`repositories.reference_index.current_index_by_build_ticket`): a redrive of an older
# build ticket registers later, and a sylph build's exclusion set is the one its first
# dispatch took, so registration order does not say which build is current.
INDEX_BUILD_TICKET_PARAM = "work_ticket_idx"


class ReferenceIndexState(StrEnum):
    """`qiita.reference_index.state` (TEXT + CHECK, no Postgres ENUM).

    Every index type but krepp is written `active` and stays there. A krepp build is
    written `registered`, becomes `active` when it is activated (retiring the
    reference's previous active build in the same transaction), and is marked `removed`
    by an admin, which is refused while a ticket fixed to it may still read it. A
    retired build stays usable by the tickets already fixed to it
    (work_ticket.reference_index_idx); a removed one is refused to them."""

    REGISTERED = "registered"
    ACTIVE = "active"
    RETIRED = "retired"
    REMOVED = "removed"


class PlacementRunKey(BaseModel):
    """One placement run: the placement's processing applied to one prep_sample, and
    the assembly processing it placed."""

    prep_sample_idx: int
    processing_idx: int
    assembly_processing_idx: int


class CurrentPlacementRuns(BaseModel):
    """The placement runs that are current for one reference: placed on its active
    krepp build (`reference_index_idx`) by `placer` `placer_version` (the version the
    control plane's miint links) at `cap_fraction`, over the membership the lake holds
    now. `processing_idxs` are the placements (`qiita.processing`) those settings name,
    one per assembly processing placed with them."""

    reference_idx: int
    reference_index_idx: int
    placer: str
    placer_version: str
    cap_fraction: float
    processing_idxs: list[int]
    runs: list[PlacementRunKey]


class ReferenceIndex(BaseModel):
    """A built search index for a reference (e.g. a rype `.ryxdi` directory).

    The control plane tracks *where* the index lives and *how* it was built;
    the authoritative manifest (buckets, minimizer params, etc.) lives inside
    the index artifact itself. Mirrors the `qiita.reference_index` row. There
    may be more than one index per reference (different `index_type`, or — once
    references can grow — newer generations of the same type).

    A sharded *analysis* index writes one row per shard (`shard_id` 0..N-1); an
    unsharded whole-reference index (a host `rype`/`minimap2`) has `shard_id`
    None. Like `index_type`, `shard_id` carries no allow-list here — the DB
    CHECK (`shard_id IS NULL OR shard_id >= 0`) is authoritative."""

    reference_index_idx: Annotated[int, Field(gt=0)]
    reference_idx: Annotated[int, Field(gt=0)]
    index_type: str
    fs_path: str
    params: dict[str, Any]
    created_at: AwareDatetime
    shard_id: int | None = None
    state: ReferenceIndexState = ReferenceIndexState.ACTIVE


class ReferenceShardIndexStatus(BaseModel):
    """Returned by GET /api/v1/reference/{idx}/shard-index-status.

    Observability for a sharded analysis reference's fan-out build (the
    `plan-shards` -> N x `build-shard-index` -> `finalize-shard` pipeline).
    Makes a reference wedged in `indexing` on a permanently-failed shard
    visible so an operator can redrive the offending ticket.

    `expected_shards` is N, the shard count the planner assigned (COUNT(DISTINCT
    shard_id) over `reference_membership`). `registered_shards` maps each
    expected `index_type` to how many of the N shards have a registered
    `reference_index` row: a type whose shards all completed reads `N`, a wedged
    type reads `< N`, and a wholly-failed type reads `0` (still keyed, so it is
    visible rather than silently absent). The reference reaches `active` only
    once every expected type reaches N — the same count `finalize_shard` gates
    on. `failed_shard_tickets` counts this reference's build-shard-index work
    tickets in `failed`; those are what an operator redrives to unwedge the
    build (its `finalize_shard` re-counts and, as the last observer, flips
    `active`).

    An unsharded reference — or one whose sharding fanned out zero shards (no
    genome-bearing features) — reads `expected_shards=0`, empty
    `registered_shards`, and zero `failed_shard_tickets`."""

    reference_idx: Annotated[int, Field(gt=0)]
    expected_shards: Annotated[int, Field(ge=0)]
    registered_shards: dict[str, Annotated[int, Field(ge=0)]]
    failed_shard_tickets: Annotated[int, Field(ge=0)]


class ReferenceArtifactPurgeResponse(BaseModel):
    """Result of the orchestrator's on-disk reference-artifact cleanup.

    `removed` is True when a `{path_derived}/references/{idx}` directory was
    found and deleted, False when nothing was there (idempotent no-op). `path`
    echoes the directory the orchestrator targeted so the control plane can log
    exactly what was removed."""

    reference_idx: Annotated[int, Field(gt=0)]
    path: str
    removed: bool


class SylphDatabaseDeleteResponse(BaseModel):
    """A sylph database deleted from its reference: the row is gone and the
    orchestrator deleted the file at `fs_path`."""

    model_config = ConfigDict(extra="forbid")

    reference_idx: int
    reference_index_idx: int
    fs_path: str


class ReferenceDeleteResponse(BaseModel):
    """Summary of a full reference purge across Postgres, DuckLake, and disk.

    The `*_deleted` counts are the Postgres rows removed by the cascade;
    `orphan_feature_count` counts this reference's features that no other reference
    and no assembly claims; their genome links were removed (see
    `delete_reference_cascade`). No `qiita.feature` row is deleted.
    `artifacts_removed` reflects the orchestrator cleanup.

    `annotation_term_deleted` counts ORPHANED terms — a term is global, shared across
    every reference that cites it, so it goes only once no surviving annotation
    anywhere still links to it. Same orphan rule `orphan_feature_count` reports.
    `host_contig_flag_deleted` counts the reference's host contig flags, active and
    unflagged alike."""

    reference_idx: Annotated[int, Field(gt=0)]
    host_contig_flag_deleted: int
    membership_deleted: int
    annotation_deleted: int
    annotation_term_link_deleted: int
    annotation_term_deleted: int
    index_deleted: int
    work_ticket_deleted: int
    orphan_feature_count: int
    artifacts_removed: bool


# `genome_source` / `genome_source_id` and the `genome_fields_consistent`
# validator predate the Parquet refactor (commit 3cac813); under the
# path-based contract genome metadata flows through `genome_map.parquet`
# and the half-set check is enforced at the qiita.genome NOT NULL
# constraint instead (covered by
# test_library_mint_features_genome_map_with_null_source_id_fails). The
# fields and validator are kept so any caller that builds the model with
# genome data still gets the validator's protection.
class FeatureHashEntry(BaseModel):
    sequence_hash: UUID
    genome_source: GenomeSource | None = None
    genome_source_id: str | None = None

    @model_validator(mode="after")
    def genome_fields_consistent(self):
        if (self.genome_source is None) != (self.genome_source_id is None):
            raise ValueError("genome_source and genome_source_id must both be set or both be null")
        return self


# Valid status transitions for references.
VALID_STATUS_TRANSITIONS: dict[ReferenceStatus, set[ReferenceStatus]] = {
    # `pending → loading` is a derived reference's edge and `pending → hashing` every
    # other reference's; transition_reference_status (actions/reference.py) holds
    # each to its kind.
    ReferenceStatus.PENDING: {
        ReferenceStatus.HASHING,
        ReferenceStatus.LOADING,
        ReferenceStatus.FAILED,
    },
    ReferenceStatus.HASHING: {ReferenceStatus.MINTING, ReferenceStatus.FAILED},
    ReferenceStatus.MINTING: {ReferenceStatus.LOADING, ReferenceStatus.FAILED},
    # `loading` keeps its direct `→ active` edge for regular references (which
    # never build an index); the host-reference-add workflow instead routes
    # `loading → indexing → active` while it builds the rype index.
    ReferenceStatus.LOADING: {
        ReferenceStatus.INDEXING,
        ReferenceStatus.ACTIVE,
        ReferenceStatus.FAILED,
    },
    ReferenceStatus.INDEXING: {ReferenceStatus.ACTIVE, ReferenceStatus.FAILED},
    # ACTIVE is a terminal success state. To remediate a broken active reference,
    # delete it and re-create. No direct transition to FAILED — that path is only
    # for in-progress references that encounter errors during ingestion.
    ReferenceStatus.ACTIVE: set(),
    ReferenceStatus.FAILED: {ReferenceStatus.PENDING},
}


class ReferenceStatusUpdate(BaseModel):
    status: ReferenceStatus


class ReferenceExclusionCreateRequest(BaseModel):
    """Block exactly one of genome_idx / feature_idx (the DB CHECK enforces the
    same invariant). `reason` is a required free-text curator note, bounded
    1..MAX_REASON_LENGTH chars (matched by the DB CHECK). The block is GLOBAL — not scoped to a
    reference — so no reference_idx here."""

    genome_idx: Annotated[int, Field(gt=0)] | None = None
    feature_idx: Annotated[int, Field(gt=0)] | None = None
    reason: str = Field(min_length=1, max_length=MAX_REASON_LENGTH)

    @model_validator(mode="after")
    def _exactly_one_target(self):
        if (self.genome_idx is None) == (self.feature_idx is None):
            raise ValueError("exactly one of genome_idx / feature_idx must be given")
        return self


class ReferenceExclusionMutationResponse(BaseModel):
    """Result of a block (POST) / unblock (DELETE). `target_kind` names which id
    was targeted; `changed` is whether the blocklist actually changed — False for
    a no-op re-block (already blocked) or an unblock that found nothing.
    `synced_feature_count` is the number of excluded feature_idx now materialized
    in the data plane's exclusion mirror after the wholesale re-sync."""

    target_kind: Literal["genome", "feature"]
    genome_idx: int | None = None
    feature_idx: int | None = None
    reason: str | None = None
    changed: bool
    synced_feature_count: int


class ReferenceFeatureGenomeSyncResponse(BaseModel):
    """Result of POST /reference/feature-genome/sync: the rows of the data plane's
    `feature_genome` mirror after it was replaced from `qiita.feature_genome`."""

    synced_row_count: int


class ReferenceGenomeMapTicketResponse(BaseModel):
    """POST /reference/{reference_idx}/genome-map/doget: a DoGet ticket for the
    reference's `reference_genome_map` surface, and how many `(feature_idx,
    genome_idx)` pairs Postgres holds for it with their checksum, which a reader checks
    the stream against (`qiita_common.genome_map` says how).

    `pair_checksum` is `sum(feature_idx * genome_idx)` over the pairs, in decimal
    digits. A string, not a JSON number: the sum passes 2**63 on a large reference
    (feature_idx and genome_idx each run past 10**7), and a JSON reader that parses
    numbers as doubles, as many do, would round it."""

    ticket: str
    pair_count: int
    pair_checksum: str = Field(pattern=r"^[0-9]+$")


class ReferenceExclusionSyncResponse(BaseModel):
    """Result of a force-resync (POST /reference/exclusion/sync): the number of
    excluded feature_idx now materialized in the data plane's exclusion mirror
    after re-resolving the current Postgres blocklist and re-writing the mirror
    wholesale. Carries no target — a force-resync makes no Postgres change, it just
    reconciles a drifted mirror back to the committed blocklist (operator recovery
    after a failed sync, a rebuilt DuckLake catalog, or a fresh data plane)."""

    synced_feature_count: int


class ReferencePhylogenyEdgeIdMintResponse(BaseModel):
    """Result of POST /reference/{idx}/phylogeny/mint-edge-id.

    `already_numbered_rows` counts what carried an `edge_id` before the call, so the
    two 200 outcomes are distinguishable: `minted_rows == phylogeny_rows` numbered a
    tree that had none, and `already_numbered_rows == phylogeny_rows` with
    `minted_rows == 0` is a tree that already had one (a replay, or a tree loaded
    from a decorated Newick). Anything between the two is refused, not reported —
    see the route."""

    reference_idx: Annotated[int, Field(gt=0)]
    phylogeny_rows: Annotated[int, Field(ge=0)]
    already_numbered_rows: Annotated[int, Field(ge=0)]
    minted_rows: Annotated[int, Field(ge=0)]

    @model_validator(mode="after")
    def _counts_must_add_up(self) -> ReferencePhylogenyEdgeIdMintResponse:
        """Neither count may exceed the tree, and the two together may not exceed it.

        The route's own checks read the counts to choose a status; these bound what
        the counts can be at all, so an arithmetically impossible reply raises here
        and reaches the caller as the route's 502 rather than as a 200 whose body
        does not add up.
        """
        if self.already_numbered_rows > self.phylogeny_rows:
            raise ValueError(
                f"already_numbered_rows {self.already_numbered_rows} exceeds"
                f" phylogeny_rows {self.phylogeny_rows}"
            )
        if self.already_numbered_rows + self.minted_rows > self.phylogeny_rows:
            raise ValueError(
                f"already_numbered_rows {self.already_numbered_rows} +"
                f" minted_rows {self.minted_rows} exceeds phylogeny_rows"
                f" {self.phylogeny_rows}"
            )
        return self


class ReferenceExclusionListItem(BaseModel):
    """One actively-blocked feature that appears in a given reference, with why +
    external ids. `direct_block` / `via_genome` are reported as MUTUALLY EXCLUSIVE:
    the listing keeps one row per feature and prefers the direct feature-level
    block, so a feature blocked BOTH directly and through its genome reports
    `direct_block=true, via_genome=false` (the direct block is the operative one).
    `source`/`source_id` are the genome's external provenance; `accession` is the
    reference's own FASTA-header id for the feature. Unblocked (soft-deleted)
    history and global blocks that touch no feature in the queried reference are
    absent."""

    feature_idx: int
    genome_idx: int | None = None
    reason: str
    excluded_by_idx: int
    excluded_at: AwareDatetime
    source: str | None = None
    source_id: str | None = None
    accession: str | None = None
    direct_block: bool
    via_genome: bool


class ReferenceGenomeMember(BaseModel):
    """One member feature of a genome within a reference: the feature_idx and the
    reference's own FASTA-header accession for it. Returned by
    GET /reference/{reference_idx}/genome/{genome_idx}/member (the inverse of
    export_member_genome), feature_idx-ordered. A feature shared across genomes
    (a plasmid → one content-hash-global feature_idx) appears in each of its
    genomes' member lists. `accession` is nullable — a feature with no FASTA-header
    accession for this reference (a non-FASTA ingest path, or a load whose manifest
    had no match for it) carries none. The sequence
    bytes / length live in the data plane (DuckLake), not here; the genome-export
    CLI pairs this resolution with a DoGet for the bytes."""

    feature_idx: int
    accession: str | None = None


class GenomeMapEntry(BaseModel):
    """One (feature, genome) pair of a reference's genome map, with the genome's
    provenance. Both `source` and `source_id` ship because `qiita.genome`'s
    uniqueness is the composite `(source, source_id)` — `source_id` alone is
    unique only within a source, so a consumer relabeling `genome_idx` to a
    public id needs the pair to assert no collision."""

    feature_idx: int
    genome_idx: int
    source: str
    source_id: str


class GenomeMapResponse(BaseModel):
    """Returned by GET /reference/{reference_idx}/genome-map: the whole
    reference's feature_idx → genome lookup, rolling alignment rows up to genomes.

    The same pairs are streamed uncapped, without the provenance columns, on the
    ticket `POST .../genome-map/doget` answers, which is what a caller refused by the
    413 below should call instead — and what the client-side feature-table recipe
    reads.

    One entry per (feature, genome) pair, ordered by (feature_idx, genome_idx). A
    feature shared across genomes (a plasmid) contributes one entry per genome, so
    `count` is the number of PAIRS and exceeds the number of distinct features.
    Features with no genome are absent — they cannot be rolled up.

    Deliberately has no `truncated`, unlike every other capped read: this route
    refuses over its cap with a 413 rather than truncating, because a silently
    short lookup table yields a WRONG feature table rather than a partial one. A
    200 is always the complete map, so the field could only ever be False — and a
    boolean that never varies is one a caller checks instead of the status
    code. The streamed form has no cap at all: `routes/_helpers.GENOME_MAP_HARD_CAP`
    bounds this representation, not the data."""

    reference_idx: Annotated[int, Field(gt=0)]
    entries: list[GenomeMapEntry]
    count: Annotated[int, Field(ge=0)]


class AssemblyGenomeMapResponse(BaseModel):
    """Returned by GET /assembly/{prep_sample_idx}/{processing_idx}/genome-map: one
    assembly run's contig → genome lookup, the de novo arm's counterpart to
    `GenomeMapResponse`.

    Reuses `GenomeMapEntry`, because a qiita genome is a `qiita.genome` row like
    any other and a consumer rolls both maps up the same way. What differs is the
    SCOPE, and it is in the path rather than the entries: this map covers exactly
    one `(prep_sample_idx, processing_idx)` run, so a caller building a cohort's
    map holds one response per prep_sample and knows which one each came from. A
    contig two prep_samples assembled is one content-addressed `feature_idx` under
    two genomes, so that key is what keeps their reads apart — it is not a label,
    and a consumer that flattened these responses into one unkeyed map would credit
    each prep_sample's reads to both genomes.

    Refuses over its cap the way its reference twin does, for the same reason, and
    has the same kind of uncapped streamed twin, at `POST .../genome-map/doget`, and
    carries no `truncated` for the same reason. 404s a run that never assembled —
    an unknown prep_sample, an unknown processing_idx, and a real pair that
    assembled nothing are one answer, matching the assembly DoGet routes."""

    prep_sample_idx: Annotated[int, Field(gt=0)]
    processing_idx: Annotated[int, Field(gt=0)]
    entries: list[GenomeMapEntry]
    count: Annotated[int, Field(ge=0)]


class AssemblyMembershipEntry(BaseModel):
    """One `qiita.assembly_membership` row of one assembly run: which subject
    (`kind`, `bin_id`) a contig belongs to, and the assembler's report on it.

    The four attributes are NULL for a run assembled before the assembler's report
    was captured. Their meaning is the COMMENT ON COLUMN of the Postgres table.
    """

    feature_idx: int
    kind: str
    bin_id: str
    raw_name: str | None = None
    circularity: str | None = None
    depth: float | None = None
    mult: float | None = None


class AssemblyMembershipResponse(BaseModel):
    """Returned by GET /assembly/{prep_sample_idx}/{processing_idx}/membership:
    every membership row of one run, every kind included, ordered by
    (kind, bin_id, feature_idx).

    The genome map's sibling, over a wider row set: the map admits only the kinds
    a feature table rolls up and needs every row genome-minted, while this one
    serves UNBINNED contigs too and does not read `genome_idx` at all. A contig in
    two subjects of the run is two entries.

    Refuses over its cap with a 413 rather than truncating, for the reason
    `AssemblyGenomeMapResponse` gives; the uncapped form is the human assembly run
    mint's `assembly_membership` DoGet.
    """

    prep_sample_idx: Annotated[int, Field(gt=0)]
    processing_idx: Annotated[int, Field(gt=0)]
    entries: list[AssemblyMembershipEntry]
    count: Annotated[int, Field(ge=0)]


# Upper bound on the entities a caller names in one exported-feature request,
# counted ACROSS both kinds. Chosen for the same reason as the prep_sample cohort
# cap in models/_base.py — request-payload size — but not shared with it: that one
# is also sized by the width of a refusal's disclosure, and this route discloses
# nothing about who may read what. A published feature set can be far larger than
# this; minting is idempotent, so a caller batches.
MAX_EXPORTED_FEATURE_ENTITIES = 10_000


class ExportedFeatureRequest(BaseModel):
    """Body for POST /api/v1/exported-feature — mint (or recover) the public handle
    for each feature-axis entity a published artifact will name.

    Two kinds, because the axis is not uniform. A **genome** is named by
    `genome_idx` alone: its accession (`qiita.genome.source_id`) is a property of
    the genome, reference-independent. A **feature** is named by `(reference_idx,
    feature_idx)`, because the accession that names it is
    `reference_membership.accession` — the FASTA header *that* reference used — and
    one content-hashed feature can be named differently in two references.

    Both lists may be empty individually but not together, and their combined
    length is what the cap bounds: a caller asking for nothing has no answer to
    receive, and the payload cost is the total either way.
    """

    model_config = ConfigDict(extra="forbid")

    genome_idx: Annotated[
        list[Annotated[int, Field(gt=0)]], Field(max_length=MAX_EXPORTED_FEATURE_ENTITIES)
    ] = []
    reference_idx: Annotated[int, Field(gt=0)] | None = None
    feature_idx: Annotated[
        list[Annotated[int, Field(gt=0)]], Field(max_length=MAX_EXPORTED_FEATURE_ENTITIES)
    ] = []

    @model_validator(mode="after")
    def _coherent_entity_set(self) -> ExportedFeatureRequest:
        if not self.genome_idx and not self.feature_idx:
            raise ValueError("name at least one genome_idx or feature_idx")
        # Dedup before the cap, and in input order. A repeated entity is one entity:
        # the mint is idempotent, so leaving duplicates in would spend the cap on
        # work Postgres then collapses anyway, and would refuse a request that names
        # nothing like 10 000 distinct things. `Field(max_length=…)` above still
        # bounds the raw payload, which is the other thing the cap is for.
        self.genome_idx = list(dict.fromkeys(self.genome_idx))
        self.feature_idx = list(dict.fromkeys(self.feature_idx))
        total = len(self.genome_idx) + len(self.feature_idx)
        if total > MAX_EXPORTED_FEATURE_ENTITIES:
            raise ValueError(
                f"{total} entities exceeds the {MAX_EXPORTED_FEATURE_ENTITIES} per-request"
                " limit; minting is idempotent, so send several requests"
            )
        # A feature is only identifiable together with the reference that
        # accessioned it, so neither half of that pair is optional. The reverse is
        # rejected too: a reference_idx with no feature_idx would silently do
        # nothing, and a caller who wrote it meant something.
        if self.feature_idx and self.reference_idx is None:
            raise ValueError("feature_idx requires reference_idx — an accession belongs to a pair")
        if self.reference_idx is not None and not self.feature_idx:
            raise ValueError("reference_idx names no feature_idx")
        return self


class ExportedFeature(BaseModel):
    """One published entity's public handle.

    `export_feature_id` is the label the table, its taxonomy sidecar and its tree
    all carry, and it is minted by Postgres as a generated column — nothing in
    Python composes one and no caller can supply one. It is the accession when
    `accession_published`, and a `QF<n>` handle otherwise.

    Exactly one of `genome_idx` or `(reference_idx, feature_idx)` is set, echoing
    back the identifier the caller sent so the map can be joined to their rows.
    Those are ours and belong in this map only, never in the artifact beside it.

    `accession` rides along even when it lost: a caller who sees a `QF` handle for
    an entity that plainly has an accession needs to be able to tell the difference
    between "there was none" and "another entity published it first".
    """

    genome_idx: Annotated[int, Field(gt=0)] | None = None
    reference_idx: Annotated[int, Field(gt=0)] | None = None
    feature_idx: Annotated[int, Field(gt=0)] | None = None
    export_feature_id: str
    accession: str | None = None
    accession_published: bool


class ExportedFeatureResponse(BaseModel):
    """Returned by POST /api/v1/exported-feature: one entry per requested entity,
    genome entries first ascending by `genome_idx`, then feature entries ascending
    by `feature_idx`.

    Every requested entity is present or the whole request failed, so there is no
    partial answer to signal and no `truncated` — the request body's own cap already
    bounds the size.
    """

    identifiers: list[ExportedFeature]
    count: Annotated[int, Field(ge=0)]

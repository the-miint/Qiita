"""Study create / patch / response models."""

from enum import StrEnum
from typing import Annotated, ClassVar, Literal, get_args

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    TypeAdapter,
    ValidationError,
    field_validator,
)

from qiita_common.models._base import (
    LookupEmail,
    NaturalKeyLookupRequest,
    PatchRequestModel,
)
from qiita_common.models.reference import STORABLE_ACCESS_TIERS, Tier

# Column-length budgets mirror the qiita.study schema; keeping the limits
# here lets Pydantic reject oversized inputs before they hit Postgres.
_STUDY_TITLE_MAX = 500
_STUDY_ALIAS_MAX = 255
_STUDY_FUNDING_MAX = 500
_STUDY_ACCESSION_MAX = 50

# study.idx, prep_sample.idx and sequenced_pool.idx below this value are
# reserved for rows carried over from the legacy Qiita installation, which keep
# their original id; each identity mints from here up. It must equal the
# start the column comments on those idx columns record.
LEGACY_IDX_RESERVED_CEILING = 25_000


# An explicit idx in the reserved band, as a request body carries it: a JSON integer,
# not a bool, float or numeric string.
LegacyIdx = Annotated[StrictInt, Field(gt=0, lt=LEGACY_IDX_RESERVED_CEILING)]
_LEGACY_IDX = TypeAdapter(LegacyIdx)


def check_legacy_idx(entity: str, idx: int | None) -> None:
    """Raise ValueError when an explicit `idx` lies outside the reserved band
    [1, LEGACY_IDX_RESERVED_CEILING); None (mint one) passes. The database does
    not enforce the band, so a writer of an explicit idx calls this."""
    if idx is None:
        return
    try:
        _LEGACY_IDX.validate_python(idx)
    except ValidationError:
        raise ValueError(
            f"explicit {entity} idx must be in [1, {LEGACY_IDX_RESERVED_CEILING}), got {idx}"
        ) from None


class StudyCreate(BaseModel):
    """Body for POST /api/v1/study — create a study.

    `owner_idx=None` means "default to the calling principal_idx" (caller-
    creates-own-study). When supplied as a different principal, the route
    enforces wet_lab_admin or higher (the lab-tech-on-behalf rule). The
    study row's `created_by_idx` is always the caller; only `owner_idx` is
    transferred. `default_tier=None` gives the study the 'member' tier.

    `study_idx` places the study at an explicit idx in the reserved band
    below LEGACY_IDX_RESERVED_CEILING, for a study carried over from legacy
    Qiita under its original id; who may send it is the route's decision.
    `study_idx=None` mints one from the identity.
    """

    # An unknown key is refused rather than dropped, so a 201 never answers a
    # body the server did not read in full.
    model_config = ConfigDict(extra="forbid")

    study_idx: LegacyIdx | None = None
    title: str = Field(min_length=1, max_length=_STUDY_TITLE_MAX)
    owner_idx: Annotated[int, Field(gt=0)] | None = None
    principal_investigator_idx: Annotated[int, Field(gt=0)] | None = None
    alias: str | None = Field(default=None, max_length=_STUDY_ALIAS_MAX)
    description: str | None = None
    abstract: str | None = None
    funding: str | None = Field(default=None, max_length=_STUDY_FUNDING_MAX)
    ena_study_accession: str | None = Field(
        default=None, min_length=1, max_length=_STUDY_ACCESSION_MAX
    )
    bioproject_accession: str | None = Field(
        default=None, min_length=1, max_length=_STUDY_ACCESSION_MAX
    )
    notes: str | None = None
    extra_metadata: dict[str, object] | None = None
    default_tier: Tier | None = None


class StudyPatchRequest(PatchRequestModel):
    """Body for PATCH /api/v1/study/{study_idx}.

    Carries the editable post-create columns. Field constraints follow
    StudyCreate so a PATCH cannot smuggle in a value that POST would
    reject. owner_idx is intentionally not patchable (a transfer moves
    the access rows with it: POST /admin/principal/{idx}/transfer-ownership)
    and default_tier is intentionally not
    patchable (its policy-shape needs its own design). The
    submission-tracking columns (last_submission_at, submission_error)
    are likewise omitted: this route is owner-accessible, and those
    columns are written by the submission subsystem, not by humans
    editing a study. Inherits extra="forbid", the at_least_one_field
    rule, and the NOT_NULL_FIELDS explicit-null guard from
    PatchRequestModel.
    """

    NOT_NULL_FIELDS: ClassVar[frozenset[str]] = frozenset({"title"})

    title: str | None = Field(default=None, min_length=1, max_length=_STUDY_TITLE_MAX)
    principal_investigator_idx: Annotated[int, Field(gt=0)] | None = None
    alias: str | None = Field(default=None, max_length=_STUDY_ALIAS_MAX)
    description: str | None = None
    abstract: str | None = None
    funding: str | None = Field(default=None, max_length=_STUDY_FUNDING_MAX)
    ena_study_accession: str | None = Field(
        default=None, min_length=1, max_length=_STUDY_ACCESSION_MAX
    )
    bioproject_accession: str | None = Field(
        default=None, min_length=1, max_length=_STUDY_ACCESSION_MAX
    )
    notes: str | None = None
    extra_metadata: dict[str, object] | None = None


class TraditionalKnowledgeAnswer(StrEnum):
    """The owner's answer to whether traditional knowledge associated with the
    study's genetic resources was used (CBD Decision 16/2, paragraph 10(c)).

    Mirrored by the CHECK `study_traditional_knowledge_check` on
    `qiita.study.traditional_knowledge`; stored as TEXT/CHECK, not a Postgres ENUM
    (see CLAUDE.md "Enum parity"). Change both sides together; the
    TEXT/CHECK parity test fails when they differ.
    """

    UNANSWERED = "unanswered"
    USED = "used"
    NOT_USED = "not_used"


# The answers an owner can give; `unanswered` is only the state before they do.
ANSWERED_TRADITIONAL_KNOWLEDGE: tuple[TraditionalKnowledgeAnswer, ...] = tuple(
    a for a in TraditionalKnowledgeAnswer if a is not TraditionalKnowledgeAnswer.UNANSWERED
)


class TraditionalKnowledgeUpdate(BaseModel):
    """Body for PUT /api/v1/study/{study_idx}/traditional-knowledge. It never
    accepts `unanswered` (422, on any study, answered or not). A separate rule,
    the `study_traditional_knowledge_no_reset` trigger, refuses setting an answered
    study back to `unanswered` for every writer."""

    model_config = ConfigDict(extra="forbid")

    answer: Literal[TraditionalKnowledgeAnswer.USED, TraditionalKnowledgeAnswer.NOT_USED]


class StudyRecordView(StrEnum):
    """How much of a study's record a caller may read (see
    docs/architecture/data-model.md, "What a tier reads of a study's own
    record"). No Postgres twin: derived per request."""

    FULL = "full"
    SUMMARY = "summary"
    PUBLIC = "public"


class StudyResponse(BaseModel):
    """Returned by POST /api/v1/study on success, and by GET and PATCH
    /api/v1/study/{study_idx} to a caller who may read the full record
    (`view` = full; see `StudyRecordSummary` and `StudyRecordPublic` for the
    other views).

    Mirrors the qiita.study row's caller-visible columns, with the
    generated search_vector and parent_study_idx (not exposed in v1)
    omitted, plus the study's export_entity_id from qiita.exported_entity.
    """

    view: Literal[StudyRecordView.FULL] = StudyRecordView.FULL
    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    owner_idx: Annotated[int, Field(gt=0)]
    principal_investigator_idx: int | None
    title: str
    alias: str | None
    description: str | None
    abstract: str | None
    funding: str | None
    ena_study_accession: str | None
    bioproject_accession: str | None
    notes: str | None
    last_submission_at: AwareDatetime | None
    submission_error: str | None
    extra_metadata: dict[str, object] | None
    default_tier: Tier
    traditional_knowledge: TraditionalKnowledgeAnswer
    traditional_knowledge_answered_by_idx: Annotated[int, Field(gt=0)] | None
    traditional_knowledge_answered_at: AwareDatetime | None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    updated_at: AwareDatetime


class StudyAccessVia(StrEnum):
    """Why a caller can read a study, as GET /api/v1/study reports it.

    Strongest reason first: `owner` (they own it), `grant` (they hold a
    qiita.study_access row), `public` (its default_tier is public), `role`
    (wet_lab_admin+ reads every study). No Postgres twin: derived per request.
    """

    OWNER = "owner"
    GRANT = "grant"
    PUBLIC = "public"
    ROLE = "role"


class StudySummary(BaseModel):
    """One row of GET /api/v1/study: a study the caller may read through
    ownership, a grant or a role. A study that only its public default admits
    them to is a `StudyPublicSummary` row instead; `record_view` tells the two
    apart.

    `caller_tier` is the caller's own tier on the study: `admin` for its
    owner, else their qiita.study_access row, or `public` when they hold none.
    `access_via` says why they can read it, which `caller_tier` alone cannot:
    a wet_lab_admin with no grant has `caller_tier` public, as the reader of a
    `StudyPublicSummary` row does.
    """

    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    title: str
    alias: str | None
    bioproject_accession: str | None
    ena_study_accession: str | None
    default_tier: Tier
    caller_tier: Tier
    access_via: StudyAccessVia
    # What GET /study/{study_idx} would return this caller.
    record_view: Literal[StudyRecordView.FULL, StudyRecordView.SUMMARY]
    updated_at: AwareDatetime


class StudyPublicSummary(BaseModel):
    """One row of GET /api/v1/study for a study that only its public default
    admits the caller to: its handle, `export_entity_id`, with its title, alias,
    accessions and tiers, and no `study_idx` or `updated_at`.
    `default_tier`, `caller_tier` and `access_via` are always `public` here, and
    are kept so that every row reads the same way.

    Its fields are listed here rather than shared with `StudySummary` through a
    base class, so that a field added for callers with a grant cannot reach it.
    """

    export_entity_id: str
    title: str
    alias: str | None
    bioproject_accession: str | None
    ena_study_accession: str | None
    default_tier: Tier
    caller_tier: Tier
    access_via: StudyAccessVia
    record_view: Literal[StudyRecordView.PUBLIC] = StudyRecordView.PUBLIC


# The largest `limit` GET /api/v1/study and GET /api/v1/study/public accept. A page
# costs what `fetch_study_list_candidates` says (control plane, `repositories.study`).
STUDY_LIST_MAX_LIMIT = 500
# The longest `q` (search) GET /api/v1/study accepts.
STUDY_LIST_MAX_QUERY_LENGTH = 200


class StudySummaryListResponse(BaseModel):
    """GET /api/v1/study — the studies the caller may read, highest study_idx
    first.

    `next_after_study_idx` is the cursor for the next page (pass it back as
    `after_study_idx`), or None on the last page. A page can hold fewer than
    `limit` rows and still not be the last: the cursor advances over every
    study the page considered, including ones the `min_tier` filter dropped.
    """

    studies: list[Annotated[StudySummary | StudyPublicSummary, Field(discriminator="record_view")]]
    next_after_study_idx: int | None


class StudyPublicListResponse(BaseModel):
    """GET /api/v1/study/public — the public studies, as any caller (an anonymous
    one included) reads them, highest study first. Each row is the
    `StudyPublicSummary` that GET /api/v1/study gives a caller with no grant.

    `next_after` is the cursor for the next page, the handle of this page's last
    study (pass it back as `after`), or None on the last page. Every page holds
    `limit` rows except the last.
    """

    studies: list[StudyPublicSummary]
    next_after: str | None


class StudyRecordSummary(BaseModel):
    """GET /api/v1/study/{study_idx} for a caller who may read only the
    study's summary: a grant below the study's default_tier. The full record
    is `StudyResponse`; `view` tells the two apart."""

    view: Literal[StudyRecordView.SUMMARY] = StudyRecordView.SUMMARY
    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    title: str
    alias: str | None
    bioproject_accession: str | None
    ena_study_accession: str | None
    default_tier: Tier
    updated_at: AwareDatetime


class StudyRecordPublic(BaseModel):
    """GET /api/v1/study/{study_idx} for a caller whom only the study's public
    default admits: no grant, not the owner, no bypass role. Which fields it
    holds is defined in docs/architecture/data-model.md ("What a tier reads of
    a study's own record"); the full record is `StudyResponse`.

    Its fields are listed here rather than shared with the other views through
    a base class, so that a field added for callers with a grant cannot reach
    it.
    """

    view: Literal[StudyRecordView.PUBLIC] = StudyRecordView.PUBLIC
    export_entity_id: str
    title: str
    alias: str | None
    description: str | None
    abstract: str | None
    funding: str | None
    bioproject_accession: str | None
    ena_study_accession: str | None
    default_tier: Tier


def _reject_public_tier(tier: Tier) -> Tier:
    """`public` is the implicit tier of a caller with no row, never a stored
    value; reject it before the DB."""
    if tier not in STORABLE_ACCESS_TIERS:
        raise ValueError("access_tier cannot be 'public'; revoke the row instead")
    return tier


class StudyAccessGrant(BaseModel):
    """Body for POST /api/v1/study/{study_idx}/access — grant a tier.

    The grantee is named by the email on their qiita.user row; they must
    have logged in once so that row exists.
    """

    model_config = ConfigDict(extra="forbid")

    email: LookupEmail
    access_tier: Tier

    _no_public = field_validator("access_tier")(_reject_public_tier)


class StudyAccessTierUpdate(BaseModel):
    """Body for PATCH /api/v1/study/{study_idx}/access/{principal_idx}."""

    model_config = ConfigDict(extra="forbid")

    access_tier: Tier

    _no_public = field_validator("access_tier")(_reject_public_tier)


class StudyAccessResponse(BaseModel):
    """One qiita.study_access row, with the grantee's email (None when the
    grantee is not a user-kind principal)."""

    study_idx: Annotated[int, Field(gt=0)]
    principal_idx: Annotated[int, Field(gt=0)]
    email: str | None
    access_tier: Tier
    granted_by_idx: int | None
    granted_at: AwareDatetime


class StudyDeleteResponse(BaseModel):
    """Summary of a whole-study delete (DELETE /study/{study_idx}).

    `export_entity_id` and `biosample_export_entity_ids` are the public handles
    (QS<n>, QB<n>) the delete removed with their entities; nothing resolves them
    afterwards, and identity columns never mint them again. `sequenced_pool_idxs`
    are the pools purged with the study, each as DELETE on the pool would purge it.
    The `*_deleted` counts are rows the Postgres teardown removed;
    `read_rows_deleted` / `read_mask_rows_deleted` are the DuckLake rows the data
    plane purged for the pools' prep_samples, and `staged_reads_reaped` the
    on-disk staged read copies removed. `ena_import_item_detached` counts the ENA
    import items that named the study and now name none, marked failed with the
    reason."""

    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    sequenced_pool_idxs: list[int]
    prep_sample_deleted: int
    biosample_deleted: int
    biosample_export_entity_ids: list[str]
    work_ticket_deleted: int
    ena_import_item_detached: int
    read_rows_deleted: int = 0
    read_mask_rows_deleted: int = 0
    staged_reads_reaped: int = 0


# The two qiita.study accession columns a lookup may key on; each value is the
# literal Postgres column name it selects.
StudyAccessionField = Literal["ena_study_accession", "bioproject_accession"]

# The natural keys a study lookup may key on: the accession columns plus
# export_entity_id.
StudyLookupKey = Literal[*get_args(StudyAccessionField), "export_entity_id"]


class StudyLookupRequest(NaturalKeyLookupRequest):
    """Resolves a list of values of the study natural key named by `key`, each
    to the study identifier that `return_key` names.
    """

    key: StudyLookupKey

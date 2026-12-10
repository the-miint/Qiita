"""Biosample import models, metadata value shapes, natural-key lookups, the
shared bulk-idx / list response envelopes, and the biosample PATCH body."""

import re
from collections import Counter
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, ClassVar, Literal, get_args

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
    model_validator,
)
from pydantic.types import Base64Bytes

from qiita_common.auth_constants import SystemRole
from qiita_common.models._base import (
    IDX_KEY,
    MAX_NATURAL_KEY_LOOKUP_VALUES,
    AccessionText,
    AllOrNothingFailure,
    MetadataRequestModel,
    NaturalKeyLookupRequest,
    NaturalKeyLookupResponse,
    NonBlankName,
    NonBlankText,
    PatchRequestModel,
    ReadCounts,
    RequestItemProblem,
    RequestItemWarning,
    check_no_repeats,
)
from qiita_common.models.host_filter_profile import HostFilterResolution
from qiita_common.models.reference import FieldDataType
from qiita_common.models.sample_field import (
    FieldKeyColumn,
    FieldNearMatch,
    MetadataFieldScope,
    SampleGlobalFieldResponse,
    SampleStudyFieldCreateRequest,
    SampleStudyFieldResponse,
    derive_metadata_field_scope,
)
from qiita_common.models.study import StudyRecordView

# matrix_tube_id values are digit-only (per local convention) and may carry
# leading zeros; the width fixes the length at exactly ten digits and rejects
# the empty string.
#
# Deliberately duplicated with the column-level CHECK on
# qiita.biosample.matrix_tube_id: the Pydantic side fails at the wire
# boundary with a per-field 422; the DB side is the last line of defense.
# Change one and you must change the other in the same PR.
MATRIX_TUBE_ID_WIDTH = 10
MATRIX_TUBE_ID_PATTERN = (
    rf"^[0-9]{{{MATRIX_TUBE_ID_WIDTH}}}$"  # same-pattern-ok: DB CHECK parity (see above)
)
MatrixTubeIdText = Annotated[str, Field(pattern=MATRIX_TUBE_ID_PATTERN)]

# A biosample idx given as text: a positive whole number of at most 18 digits,
# so it always fits the BIGINT column it is compared against.
LOOKUP_IDX_PATTERN = r"^[1-9][0-9]{0,17}$"

# The name of a study-scoped lookup by a unique field of the study, outside a Literal type.
UNIQUE_FIELD_KEY = "unique_field"

# The name of a lookup by matrix tube id, outside a Literal type.
MATRIX_TUBE_ID_KEY = "matrix_tube_id"

# The lookup keys whose values must match a pattern, and that pattern; a key
# not named here takes any non-blank text.
_LOOKUP_VALUE_PATTERNS: dict[str, str] = {
    MATRIX_TUBE_ID_KEY: MATRIX_TUBE_ID_PATTERN,
    IDX_KEY: LOOKUP_IDX_PATTERN,
}

# The request fields that set a biosample attribute directly, named as
# BiosampleImportRequest names them; every other biosample value is metadata.
BIOSAMPLE_ATTRIBUTE_FIELDS = (
    "biosample_accession",
    "ena_sample_accession",
    "matrix_tube_id",
    "metadata_checklist_name",
)

# The wire spellings of the idx fields the biosample field shapes re-declare
# with an entity-qualified alias. Named so a caller writing or reading one of
# those payload keys resolves it here instead of retyping it.
BIOSAMPLE_STUDY_FIELD_IDX_WIRE = "biosample_study_field_idx"
BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE = "biosample_global_field_idx"


class FieldWriteOutcome(StrEnum):
    """What a single metadata upsert did to one field's slot: created a new
    row, overwrote an existing value in place, or left an already-identical
    value untouched. Reported per field by the metadata-write surface. Not a
    stored value, so it has no Postgres twin.
    """

    INSERTED = "inserted"
    UPDATED = "updated"
    UNCHANGED = "unchanged"


class BiosampleImportRequest(MetadataRequestModel):
    """Body for POST /api/v1/study/{study_idx}/biosample.

    The route gates on `Tier.ADMIN` access to the path's study
    (study owner, an ADMIN study_access row, or wet_lab_admin+ via the
    role bypass). owner_idx names the user the biosample is being
    created for and must be supplied explicitly. The metadata dict
    carries text values keyed on a biosample field's display_name — or,
    when global_internal_names is set, on a biosample_global_field's
    internal_name for global fields (local fields stay display-name-keyed);
    the route parses each value into the field's data type before insert.
    An empty dict is allowed. Every key and value strips on the way in and
    must still carry content, so the field a key names and the value stored
    under it are both the stripped form.
    """

    owner_idx: Annotated[int, Field(gt=0)]
    owner_biosample_id_field_name: NonBlankName
    owner_biosample_id_value: NonBlankText
    metadata: dict[NonBlankText, NonBlankText] = Field(default_factory=dict)
    global_internal_names: bool = False
    metadata_checklist_name: NonBlankText | None = None
    biosample_accession: AccessionText | None = None
    ena_sample_accession: AccessionText | None = None
    matrix_tube_id: MatrixTubeIdText | None = None


class BiosampleImportResponse(BaseModel):
    """Returned by POST /api/v1/study/{study_idx}/biosample on success.

    `owner_id_biosample_study_field_*` name the biosample_study_field row
    that holds the owner-biosample-id for this study — the purely-local,
    member-tier-restricted field flagged is_owner_biosample_id=True on the
    associated biosample_metadata row.
    """

    biosample_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    owner_id_biosample_study_field_idx: Annotated[int, Field(gt=0)]
    owner_id_biosample_study_field_created: bool


class BiosampleStudyLinkResponse(BaseModel):
    """One qiita.biosample_to_study row."""

    biosample_idx: Annotated[int, Field(gt=0)]
    study_idx: Annotated[int, Field(gt=0)]
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime


# Size caps for one bulk biosample import. A batch runs in one request and one
# transaction, so it must fit nginx's default 1 MiB request body on the REST
# location, finish well inside the gateway's 60 s read timeout, and not hold the
# per-owner insert lock (taken by each biosample INSERT until commit) past the
# pool's 10 s command timeout, which would fail other imports for that owner.
# The request body binds first: a real file runs ~34 bytes per metadata value,
# so 25,000 values is ~0.85 MiB. With the batch writing its metadata in a few
# statements, a 75-column file imports at ~9 ms per row, so that is ~3 s. The
# row cap bounds batches of very narrow rows. A file over either cap is sent
# in several requests.
BIOSAMPLE_BULK_IMPORT_MAX_ROWS = 2_000
BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES = 25_000

# A batch's column list is capped too, since a column blank in every row costs
# nothing in `rows`. The limit is set based on what a realistic user could
# manually review, not on technical limits: each new column costs ~1 ms
# (classified, then created as a study field) and ~26 bytes of the request body
# (test-measured with 14 global biosample fields), so 200 columns add ~0.2 s and
# ~5 KB, well inside the time and body limits above.
BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS = 200

BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH = 12
_BULK_IMPORT_APPROVAL_CODE_PATTERN = rf"^[0-9a-f]{{{BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH}}}$"
BIOSAMPLE_BULK_IMPORT_STALE_CODE = (
    "Approval code {old_code} does not match the file's current report."
)

# The row settings that every row of one bulk biosample import must share.
_BULK_IMPORT_SHARED_ROW_SETTINGS = (
    "owner_idx",
    "owner_biosample_id_field_name",
    "global_internal_names",
)


class BiosampleBulkImportRequest(BaseModel):
    """Body for POST /api/v1/study/{study_idx}/biosample/bulk.

    One `rows` entry per biosample, each the SAME shape as the single-biosample
    import — so a file of N biosamples loads in one call instead of N, one row per
    biosample and one text cell per (biosample, field). The route applies the rows
    in ONE transaction — all succeed or nothing is written — and a failing row is
    named by its index (counting from 0) so the caller can fix the file and
    resubmit. See `BiosampleImportRequest` for the per-row contract (text-valued
    metadata keyed on a field display_name, owner id, accessions,
    matrix_tube_id).

    A batch is one file from one owner: every row names the same `owner_idx`,
    the same `owner_biosample_id_field_name` and the same `global_internal_names`.
    One owner means the batch takes one per-owner insert lock, so two concurrent
    batches cannot take two owners' locks in opposite orders and deadlock; one
    id field means a file's id column becomes one unique field on the study,
    not several. A batch's rows and metadata values are capped by
    `BIOSAMPLE_BULK_IMPORT_MAX_ROWS` and `BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES`,
    and its columns by `BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS`.

    `columns` names every metadata and attribute column of the file, in file
    order and without the owner_biosample_id column; every metadata key and
    attribute that a row carries is among them, so a column that no row carries
    was blank in every row. A column that a row carries as a metadata key is a
    metadata column even when it is named like an attribute, and no row may then
    set that attribute; a column named like an attribute that no row carries as
    a metadata key is that attribute's column. `approval_code`, when given, is
    the `approval_code` of a `BiosampleBulkImportPreview` that an earlier
    request was answered with; it approves that preview's report, so any file
    that produces the same report on the same study, with the same
    `global_internal_names` setting, is approved by it.
    """

    model_config = ConfigDict(extra="forbid")

    rows: list[BiosampleImportRequest] = Field(min_length=1)
    columns: list[NonBlankName] = Field(max_length=BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS)
    approval_code: Annotated[str, Field(pattern=_BULK_IMPORT_APPROVAL_CODE_PATTERN)] | None = None

    @field_validator("rows", mode="before")
    @classmethod
    def _cap_batch_size(cls, rows: object) -> object:
        """Refuse an oversized batch on counts alone, before any row is parsed."""
        if not isinstance(rows, list):
            return rows
        if len(rows) > BIOSAMPLE_BULK_IMPORT_MAX_ROWS:
            raise ValueError(
                f"at most {BIOSAMPLE_BULK_IMPORT_MAX_ROWS} rows per request, got"
                f" {len(rows)}; send the file in several requests"
            )
        values = sum(
            len(row["metadata"])
            for row in rows
            if isinstance(row, dict) and isinstance(row.get("metadata"), dict)
        )
        if values > BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES:
            raise ValueError(
                f"at most {BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES} metadata values"
                f" per request, got {values} across {len(rows)} rows; send the file"
                " in several requests"
            )
        return rows

    @model_validator(mode="after")
    def _rows_share_batch_settings(self) -> BiosampleBulkImportRequest:
        first = self.rows[0]
        for i, row in enumerate(self.rows):
            for setting in _BULK_IMPORT_SHARED_ROW_SETTINGS:
                first_value, row_value = getattr(first, setting), getattr(row, setting)
                if row_value != first_value:
                    raise ValueError(
                        f"every row must name the same {setting}: row 0 has"
                        f" {first_value!r}, row {i} has {row_value!r} (rows count from 0)"
                    )
        return self

    @model_validator(mode="after")
    def _rows_within_columns(self) -> BiosampleBulkImportRequest:
        check_no_repeats(self.columns, field="columns")
        id_field = self.rows[0].owner_biosample_id_field_name
        if id_field in self.columns:
            raise ValueError(f"columns must not list the owner_biosample_id field {id_field!r}")

        # A row's columns are its metadata keys and the attributes that it sets.
        listed = set(self.columns)
        attribute_row_for: dict[str, int] = {}
        metadata_row_for: dict[str, int] = {}
        for i, row in enumerate(self.rows):
            set_attributes = [a for a in BIOSAMPLE_ATTRIBUTE_FIELDS if getattr(row, a) is not None]
            unlisted = [c for c in [*row.metadata, *set_attributes] if c not in listed]
            if unlisted:
                raise ValueError(
                    f"row {i} (rows count from 0) has column(s) not in columns: {unlisted}"
                )
            for attribute in set_attributes:
                attribute_row_for.setdefault(attribute, i)
            for key in row.metadata:
                metadata_row_for.setdefault(key, i)

        # A column is one kind throughout, since the report gives it one entry.
        for column, i in attribute_row_for.items():
            if column in metadata_row_for:
                raise ValueError(
                    f"column {column!r} is set as a biosample attribute in row {i} and"
                    f" carried as a metadata key in row {metadata_row_for[column]} (rows"
                    " count from 0); a column must be one or the other"
                )
        return self

    @property
    def attribute_columns(self) -> list[str]:
        """Return the attribute columns, in file order: a column named like a
        biosample attribute that no row carries as a metadata key. Every other
        column is a metadata column."""
        metadata_keys = {key for row in self.rows for key in row.metadata}
        attribute_columns = [
            c for c in self.columns if c in BIOSAMPLE_ATTRIBUTE_FIELDS and c not in metadata_keys
        ]
        return attribute_columns


class BiosampleBulkImportGlobalFieldColumn(BaseModel):
    """A column that fills a global field, matched on the field's `matched_on` name."""

    model_config = ConfigDict(extra="forbid")

    column: str
    matched_on: FieldKeyColumn
    internal_name: str
    display_name: str
    data_type: FieldDataType


class BiosampleBulkImportStudyFieldColumn(BaseModel):
    """A column that fills an existing study field, with the internal_name of the
    global field that the study field is linked to, or None when it is purely
    local."""

    model_config = ConfigDict(extra="forbid")

    column: str
    data_type: FieldDataType
    linked_global_internal_name: str | None


class BiosampleBulkImportNewStudyFieldColumn(BaseModel):
    """A name that matches no field and would become a new study-local text
    field (a metadata column, or the owner_biosample_id field, which is created
    unique), with the field names that it resembles."""

    model_config = ConfigDict(extra="forbid")

    column: str
    near_matches: list[FieldNearMatch]


class BiosampleBulkImportBlankCells(BaseModel):
    """How many of a column's `row_count` cells are blank."""

    model_config = ConfigDict(extra="forbid")

    column: str
    blank_count: Annotated[int, Field(ge=1)]
    row_count: Annotated[int, Field(ge=1)]


class BiosampleBulkImportReport(BaseModel):
    """How a bulk biosample import would use each column of its file: the
    metadata columns that fill a global field, fill an existing study field, or
    would become new local text fields; the metadata and attribute columns with
    blank cells; the metadata columns blank in every row, which are skipped; and
    the owner_biosample_id field when the import would create it, or None when
    the study already has it."""

    model_config = ConfigDict(extra="forbid")

    global_field_columns: list[BiosampleBulkImportGlobalFieldColumn]
    study_field_columns: list[BiosampleBulkImportStudyFieldColumn]
    new_study_local_field_columns: list[BiosampleBulkImportNewStudyFieldColumn]
    blank_cells: list[BiosampleBulkImportBlankCells]
    blank_attribute_cells: list[BiosampleBulkImportBlankCells]
    empty_columns: list[str]
    new_owner_biosample_id_field: BiosampleBulkImportNewStudyFieldColumn | None


class BiosampleBulkImportPreview(BaseModel):
    """The `detail` of a bulk biosample import that needs approval and created
    nothing: the report, and the approval code that approves that report and
    no other."""

    model_config = ConfigDict(extra="forbid")

    message: str
    approval_code: str
    report: BiosampleBulkImportReport


class BiosampleBulkImportResponse(BaseModel):
    """Returned by the bulk import on success: one `BiosampleImportResponse` per
    input row, in request order (the batch is all-or-nothing, so a 2xx means every
    row was created)."""

    model_config = ConfigDict(extra="forbid")

    results: list[BiosampleImportResponse]


class OwnerBiosampleIdRow(BaseModel):
    """One row of the owner-id re-identification export.

    Pairs a biosample's stable minted idx and public accession with the
    owner-submitted original sample name — biosample_metadata.value_text on
    the row flagged is_owner_biosample_id=True. That value is the owner's
    own name for their sample; the owner legitimately needs to recover it.
    Its visibility is restricted to authorized study members rather than
    exposed on the general read path, because submitters sometimes
    incautiously place PII in sample names; this export is the
    system_admin-gated path for recovering it across studies.

    `biosample_accession` is None until the biosample is submitted to NCBI.
    `owner_biosample_id` is None only when the biosample has no owner-id
    metadata row at all — surfaced rather than silently dropped.

    The sequencing-pathway fields (prep_sample_idx, ena_experiment_accession,
    ena_run_accession) are populated only when the export was filtered to a
    sequenced_pool; they stay None in the study-wide export.
    """

    biosample_idx: Annotated[int, Field(gt=0)]
    biosample_accession: str | None
    owner_biosample_id: str | None
    prep_sample_idx: Annotated[int | None, Field(gt=0)] = None
    ena_experiment_accession: str | None = None
    ena_run_accession: str | None = None


class OwnerBiosampleIdExportResponse(BaseModel):
    """Returned by GET /admin/study/{study_idx}/owner-biosample-id.

    Re-identification export mapping each biosample's idx + public accession
    back to the owner-submitted original name. When `sequenced_pool_idx` is
    set, rows are restricted to that pool's sequenced_samples that belong to
    the study (active prep_sample_to_study links) and carry the prep_sample_idx
    + ENA experiment/run accessions; otherwise rows cover the study's active
    biosamples. system_admin + admin:biosample_owner_id_read only.
    """

    study_idx: Annotated[int, Field(gt=0)]
    sequenced_pool_idx: Annotated[int | None, Field(gt=0)]
    row_count: Annotated[int, Field(ge=0)]
    rows: list[OwnerBiosampleIdRow]


# SQL column name on biosample_metadata / prep_sample_metadata that holds
# an intentionally-missing entry's qiita.missing_value_reason FK. Exposed
# here so MissingReasonRef.value_column has one source of truth and the
# repository-side write dispatch can import it from one place.
MISSING_REASON_VALUE_COLUMN = "value_missing_reason_idx"

# SQL column name on biosample_metadata / prep_sample_metadata that holds
# a terminology-term entry's qiita.terminology_term FK. Mirrors
# MISSING_REASON_VALUE_COLUMN for the terminology variant of the resolved
# value sentinels.
TERMINOLOGY_TERM_VALUE_COLUMN = "value_terminology_term_idx"

# `biosample_global_field.internal_name` values the host-filter arc reads. Both
# are terminology-typed against NCBI Taxonomy, and they are NOT the same fact:
#
#   TAXON_ID      — the sample's OWN organism. For a metagenome, the environment
#                   it came from ('human gut metagenome', 'seawater metagenome').
#   HOST_TAXON_ID — the organism the sample was taken FROM. Absent for an
#                   environmental sample; a missing-reason for a control.
#
# Shared so that every reader of either field spells it the same way.
BIOSAMPLE_FIELD_TAXON_ID = "taxon_id"
BIOSAMPLE_FIELD_HOST_TAXON_ID = "host_taxon_id"
BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE = "qiita_sample_type"
BIOSAMPLE_FIELD_CONTROL_SOURCE = "control_source"

# `biosample_global_field.internal_name` values of the two coordinate fields.
BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE = "geographic_location_latitude"
BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LONGITUDE = "geographic_location_longitude"

# Seeded `biosample_global_field.display_name` values -- NOT the `internal_name`s above.
BIOSAMPLE_DISPLAY_COLLECTION_DATE = "collection date"
BIOSAMPLE_DISPLAY_GEOGRAPHIC_LOCATION_COUNTRY_OR_SEA = "geographic location (country and/or sea)"
BIOSAMPLE_DISPLAY_GEOGRAPHIC_LOCATION_LATITUDE = "geographic location (latitude)"
BIOSAMPLE_DISPLAY_GEOGRAPHIC_LOCATION_LONGITUDE = "geographic location (longitude)"
BIOSAMPLE_DISPLAY_DEPTH = "depth"
BIOSAMPLE_DISPLAY_HOST_TAXON_ID = "host taxon id"
BIOSAMPLE_DISPLAY_TAXON_ID = "taxon id"
BIOSAMPLE_DISPLAY_QIITA_SAMPLE_TYPE = "qiita sample type"

# The two `qiita.missing_value_reason` names the host-filter resolver RECOGNIZES
# — i.e. the two that say something definite about whether a host exists.
#
# Deliberately not an exhaustive enum of the INSDC vocabulary. The other reasons
# ('not collected', 'restricted access', …) exist in the DB and
# have no constant here ON PURPOSE: recognizing a reason is an explicit act that
# promotes it from "abort" to "proceed", and an enum listing every reason would
# invite exactly the mechanical widening the fail-closed rule is there to stop.
MISSING_REASON_NOT_APPLICABLE = "not applicable"
MISSING_REASON_CONTROL_SAMPLE = "missing: control sample"

# Written by the ENA import for a taxon it cannot fill; the resolver does not recognize it.
MISSING_REASON_NOT_PROVIDED = "not provided"

# The terminology `taxon_id` / `host_taxon_id` name their terms in, and the term_ids of
# the human and mouse hosts and the bare `metagenome` root (seeded by the NCBI Taxonomy
# seed migration). Shared so production code and the test seeds spell them the same
# way — production must not reach into `testing/` for them.
#
# `NCBI_TAXONOMY_HUMAN_TERM_ID` is a STRING even though an NCBI taxon id is a number,
# and that is not an oversight. It is a `qiita.terminology_term.term_id`, whose column
# is `VARCHAR(255)` because that table is generic across terminologies — the same column
# holds ENVO ids like 'ENVO:01000249', which are never going to be integers. Typing it
# as an int here would mean casting back to text at every lookup.
#
# Nothing stores this string against a biosample. What a biosample carries is
# `value_terminology_term_idx BIGINT` — the surrogate `terminology_term.idx` — so every
# join and every comparison downstream (`host_filter_resolver.host_term_idx`) is already
# a BIGINT. The string is the natural key, used once, at the boundary, to resolve TO
# that BIGINT.
NCBI_TAXONOMY_NAME = "NCBI Taxonomy"
NCBI_TAXONOMY_HUMAN_TERM_ID = "9606"
NCBI_TAXONOMY_MOUSE_TERM_ID = "10090"
NCBI_TAXONOMY_METAGENOME_TERM_ID = "256318"


class MissingReasonRef(BaseModel):
    """Resolved-once shape for a metadata text value recognized as a marker
    for an intentionally-missing entry. Carries the qiita.missing_value_reason
    row's idx (the FK target on *_metadata.value_missing_reason_idx) and
    the matched reason name. `kind` discriminates this variant from other
    dict-shaped value variants on MetadataEntry.value. value_column
    is the target value_* column for a missing-reason write.
    """

    kind: Literal["missing_reason"] = "missing_reason"
    idx: Annotated[int, Field(gt=0)]
    name: Annotated[str, Field(min_length=1)]

    @property
    def value_column(self) -> str:
        return MISSING_REASON_VALUE_COLUMN


class TerminologyTermRef(BaseModel):
    """Resolved-once shape for a metadata text value matched against a
    qiita.terminology_term row scoped to the field's terminology_idx.
    Carries the term's idx (the FK target on
    *_metadata.value_terminology_term_idx), its term_id (the CURIE the
    caller passed), its label (the human-readable term name), and its
    alternate_label (a second name the source vocabulary supplies, None
    when it supplies none). `kind` discriminates this variant from other
    dict-shaped value variants on MetadataEntry.value. value_column is
    the target value_* column for a terminology-term write.
    """

    kind: Literal["terminology_term"] = "terminology_term"
    idx: Annotated[int, Field(gt=0)]
    term_id: Annotated[str, Field(min_length=1)]
    label: Annotated[str, Field(min_length=1)]
    alternate_label: Annotated[str, Field(min_length=1)] | None = None

    @property
    def value_column(self) -> str:
        return TERMINOLOGY_TERM_VALUE_COLUMN


# One resolved metadata value: a scalar, an intentionally-missing marker, or a
# terminology term; the two Ref variants discriminate on `kind`. bool sits after
# Decimal so an int-shaped value still resolves to Decimal; a genuine bool wins
# on exact type either way.
SampleMetadataValue = (
    str
    | Decimal
    | date
    | bool
    | Annotated[MissingReasonRef | TerminologyTermRef, Field(discriminator="kind")]
)


class MetadataChecklistRef(BaseModel):
    """The metadata_checklist a biosample/sequenced_sample claims
    conformance to, carrying both the idx and the name (= the ENA
    checklist accession). Mirrors MissingReasonRef's idx+name shape.
    """

    idx: Annotated[int, Field(gt=0)]
    name: Annotated[str, Field(min_length=1)]

    @classmethod
    def from_row(cls, idx: int | None, name: str | None) -> MetadataChecklistRef | None:
        """Build the ref from a read row's nullable (idx, name); None idx
        (no checklist on the row) yields None."""
        if idx is None:
            return None
        return cls(idx=idx, name=name)


class MetadataEntry(BaseModel):
    """One resolved metadata value for a biosample or prep_sample, with
    cosmetic context.

    Returned as a value inside a response's metadata dict. On the
    globally-linked read the dict is keyed on the field's `internal_name` and
    display_name / description are the canonical *_global_field values; on a
    study-scoped local read the dict is keyed on `display_name` and both come
    from the study-local field. data_type identifies which Python type carries
    the value: TEXT -> str, NUMERIC -> Decimal, DATE -> date,
    BOOLEAN -> bool; a MissingReasonRef
    carries an intentionally-missing entry's reason idx + name; a
    TerminologyTermRef carries the entry's resolved terminology term.
    Both Ref variants supersede data_type-driven decoding.
    """

    display_name: str
    description: str | None
    data_type: FieldDataType
    value: SampleMetadataValue


class BiosampleResponse(BaseModel):
    """Returned by GET /api/v1/biosample/{biosample_idx}.

    Mirrors qiita.biosample's caller-visible columns, adds the biosample's
    export_entity_id from qiita.exported_entity, and embeds a dict
    of the biosample's globally-linked metadata values that the caller may
    read, by their tier on the study that wrote each (the rest are absent),
    keyed on biosample_global_field.internal_name.
    Purely-local metadata (including the owner-biosample-id row) is
    excluded: its biosample_metadata.global_field_idx is NULL. A biosample
    holds one value per global field, shared by every study that reads the
    field, whichever study wrote it; so retiring the link to the study that
    wrote a global value does not remove it from this response.
    Intentionally-missing entries (value_missing_reason_idx populated)
    surface via a MissingReasonRef in the entry's `value` field;
    terminology-term entries (value_terminology_term_idx populated)
    surface via a TerminologyTermRef. `caller_system_role` carries the
    caller's principal.system_role verbatim from the database.

    `last_metadata_change_at` is when the metadata values in this response
    last changed (None when it carries none). `updated_at` is when the
    biosample's own record last changed; a metadata write does not move it.
    The ETag header is the later of the two.
    """

    biosample_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    owner_idx: Annotated[int, Field(gt=0)]
    metadata_checklist: MetadataChecklistRef | None
    biosample_accession: str | None
    ena_sample_accession: str | None
    matrix_tube_id: str | None
    last_submission_at: AwareDatetime | None
    submission_error: str | None
    last_metadata_change_at: AwareDatetime | None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    updated_at: AwareDatetime
    retired: bool
    retired_by_idx: int | None
    retired_at: AwareDatetime | None
    retire_reason: str | None
    global_metadata: dict[str, MetadataEntry]
    caller_system_role: SystemRole


class StudyScopedBiosampleResponse(BiosampleResponse):
    """Returned by GET /api/v1/study/{study_idx}/biosample/{biosample_idx}.

    A study-scoped view: every field of the biosample-level BiosampleResponse
    (core columns, caller_system_role, and the globally-linked global_metadata
    keyed by internal_name) plus this study's purely-local metadata, keyed by
    display_name. local_metadata is returned only on a study-scoped response,
    where the caller is already authorized on the study. Both maps carry only
    the values the caller's tier reaches; the rest are absent.
    """

    local_metadata: dict[str, MetadataEntry]


class MetadataFieldWriteResult(BaseModel):
    """What a metadata write did to one field's slot: the key the value reads
    back under, the write outcome, and the value that now occupies the slot.

    internal_name is the field's globally unique identifier when the write
    resolved to a globally-linked field, and None when it resolved to a
    purely-local one. It is what a subsequent read is keyed on: a global value
    appears in a response's global_metadata under internal_name, a local value
    in local_metadata under the key the caller sent. The two differ for a
    global field, so a caller verifying its own write needs this rather than
    the key it supplied. A numeric value comes back in the form it is stored
    as, which keeps the caller's scale but resolves exponent notation into
    plain digits.
    """

    model_config = ConfigDict(extra="forbid")

    internal_name: str | None
    outcome: FieldWriteOutcome
    value: SampleMetadataValue

    @model_validator(mode="before")
    @classmethod
    def _reject_contradicting_scope(cls, data: object) -> object:
        """Accept a supplied scope only when it matches the derived value.

        Permitting the matching case keeps a serialized result parseable by this
        model; a contradiction raises rather than letting either side win
        silently. The key is dropped from the returned copy so extra="forbid"
        does not then reject the derived field as an unknown input.
        """
        if not isinstance(data, dict) or "scope" not in data:
            return data
        # An absent internal_name is its own error. Deriving from the missing
        # key would report a contradiction against a value never supplied,
        # naming the wrong field as the one to fix.
        if "internal_name" in data:
            derived = derive_metadata_field_scope(data["internal_name"])
            if data["scope"] != derived:
                raise ValueError(
                    f"scope {data['scope']!r} contradicts internal_name; scope is derived"
                    f" and must be omitted or {derived!r}"
                )
        return {key: value for key, value in data.items() if key != "scope"}

    @computed_field  # type: ignore[prop-decorator]
    @property
    def scope(self) -> MetadataFieldScope:
        """Whether the write went through a globally-linked or a purely-local
        field. Computed on read from internal_name, never stored, so the two
        can't drift."""
        return derive_metadata_field_scope(self.internal_name)


class SampleMetadataWriteRequest(MetadataRequestModel):
    """Body for a study-scoped sample-family metadata write (the
    PATCH .../{entity}/metadata routes, e.g. biosample and sequenced-sample).

    metadata carries text values keyed on field display_name — or, when
    global_internal_names is set, on a global field's internal_name (study-local
    fields stay display-name-keyed either way). The route resolves each key
    against the study's existing global or study-local fields and upserts it. At
    least one entry is required — an empty write is almost certainly a client
    error — and every key and value strips on the way in and must still carry
    content, so a name written with stray padding resolves to the same field as
    its unpadded spelling. Unknown field names are rejected by the route rather
    than created.

    Under global_internal_names, a key matching a global field's internal_name
    reads back under that same key, because the globally-linked read is
    internal-name-keyed. A key matching no global internal_name is still resolved
    against the study's local fields by display_name; if that field is an alias
    of a global one, the value goes to the global slot and reads back under the
    global's internal_name rather than the key sent. So the flag aligns the two
    keys for a direct global match, not for every key. Each result's
    internal_name reports the read key in both cases.
    """

    model_config = ConfigDict(extra="forbid")

    metadata: dict[NonBlankText, NonBlankText] = Field(min_length=1)
    global_internal_names: bool = False


class SampleMetadataWriteResponse(BaseModel):
    """Returned by a study-scoped sample-family metadata write route.

    results maps each key the caller sent to what the write did to that field,
    in the caller's input order. The keys are the caller's own in their stripped
    form, since keys strip at the wire — a key sent with surrounding whitespace
    comes back without it. For a globally-linked field the caller's key is also
    not the key the value reads back under; each result's internal_name carries
    that.
    """

    results: dict[str, MetadataFieldWriteResult]


class SampleUniqueFieldRef(BaseModel):
    """The (field, value) pair naming one biosample inside a study.

    unique_field_display_name is a biosample_study_field display_name as the
    study spells it; unique_field_value is the value that field carries on the
    sample being named. The field must declare unique_in_study, which is what
    makes the pair resolve to at most one biosample — a field without it is
    refused rather than resolved arbitrarily. Both strip on the way in and must
    still carry content, so a name or value written with stray padding resolves
    the same as its unpadded spelling.

    unique_field_display_name matches the stored name exactly, case included,
    and unique_field_value matches the stored value the same way.
    """

    model_config = ConfigDict(extra="forbid")

    unique_field_display_name: NonBlankText
    unique_field_value: NonBlankText


class SampleMetadataWriteByUniqueFieldRequest(SampleUniqueFieldRef, SampleMetadataWriteRequest):
    """Body for a study-scoped metadata write that names its sample by a
    unique-in-study field rather than by an idx.

    Carries the identifying pair alongside the metadata to write, under the
    same rules each half already has: the pair resolves the sample, and the
    metadata dict is upserted against the study's existing fields.

    The identifying field may itself appear in metadata, but only carrying the
    value it already holds, which changes nothing. Offering a different one is
    refused: a value stored through a unique_in_study field is what names the
    sample, and handing that name to another sample is not a write this surface
    performs. The owner-biosample-id field is refused either way, being changed
    only through its own surface.
    """


class BiosampleMetadataWriteByUniqueFieldResponse(SampleMetadataWriteResponse):
    """Returned by the biosample metadata write addressed by a unique field.

    Adds the biosample_idx the identifying pair resolved to, so a caller that
    named its sample by the study's own id learns the idx the write landed on
    and can address the idx-keyed routes with it.
    """

    biosample_idx: Annotated[int, Field(gt=0)]


# The two qiita.biosample accession columns a lookup may key on; each value is
# the literal Postgres column name it selects.
BiosampleAccessionField = Literal["biosample_accession", "ena_sample_accession"]


# The natural keys a biosample lookup may key on: the accession columns,
# matrix_tube_id, and export_entity_id.
BiosampleLookupKey = Literal[
    *get_args(BiosampleAccessionField), "matrix_tube_id", "export_entity_id"
]


def check_lookup_value_pattern(key: str, values: list[str]) -> None:
    """Raise ValueError naming every one of `values` that does not match the
    pattern that `key`'s values must match; a key with no pattern accepts any."""
    pattern = _LOOKUP_VALUE_PATTERNS.get(key)
    if pattern is None:
        return
    malformed = [value for value in values if re.fullmatch(pattern, value) is None]
    if malformed:
        raise ValueError(f"{key} values must match {pattern}: {malformed}")


class BiosampleLookupRequest(NaturalKeyLookupRequest):
    """Resolves a list of values of the biosample natural key named by `key`,
    each to the biosample identifier that `return_key` names. Under
    `matrix_tube_id`, every value must be a matrix tube id.
    """

    key: BiosampleLookupKey

    @model_validator(mode="after")
    def _check_value_pattern(self) -> BiosampleLookupRequest:
        check_lookup_value_pattern(self.key, self.values)
        return self


# The kinds of identifier that name a biosample whatever study it is in: the natural
# keys and the biosample's idx.
BiosampleIdentifierKey = Literal[*get_args(BiosampleLookupKey), "idx"]

# The kinds of identifier that a study-scoped biosample lookup accepts: those that
# name a biosample in any study, and a unique-in-study field of the study.
BiosampleStudyLookupKey = Literal[*get_args(BiosampleIdentifierKey), "unique_field"]


class BiosampleStudyLookupRequest(BiosampleLookupRequest):
    """Resolves a list of values of the identifier kind named by `key`, among the
    biosamples of one study, each to the biosample identifier that `return_key`
    names. Under `idx`, every value must be a positive whole number that fits
    an idx. Under `unique_field`, `unique_field_display_name` names the study's
    field.
    """

    key: BiosampleStudyLookupKey
    unique_field_display_name: NonBlankText | None = None

    @model_validator(mode="after")
    def _check_unique_field_display_name(self) -> BiosampleStudyLookupRequest:
        named = self.unique_field_display_name is not None
        if self.key == UNIQUE_FIELD_KEY and not named:
            raise ValueError("unique_field_display_name is required when key is unique_field")
        if self.key != UNIQUE_FIELD_KEY and named:
            raise ValueError("unique_field_display_name is allowed only when key is unique_field")
        return self


BIOSAMPLE_BULK_LINK_MAX_VALUES = 2_000


class BiosampleBulkLinkRequest(BaseModel):
    """Links the biosamples named by `values`, each a value of the identifier
    kind that `key` names, into one study. No value may repeat. Under
    `matrix_tube_id`, every value must be a matrix tube id; under `idx`, a
    positive whole number that fits an idx.
    """

    model_config = ConfigDict(extra="forbid")

    key: BiosampleIdentifierKey
    values: list[NonBlankText] = Field(min_length=1, max_length=BIOSAMPLE_BULK_LINK_MAX_VALUES)

    @model_validator(mode="after")
    def _check_values(self) -> BiosampleBulkLinkRequest:
        check_lookup_value_pattern(self.key, self.values)
        check_no_repeats(self.values, field="values")
        return self


class BiosampleBulkLinkResponse(BaseModel):
    """The values of a bulk biosample link, by outcome: `linked` names a biosample
    that the request linked, `already_linked` one whose link already existed."""

    model_config = ConfigDict(extra="forbid")

    linked: list[str]
    already_linked: list[str]


class BiosampleLookupByAccessionRequest(BaseModel):
    """Body for the deprecated POST /api/v1/biosample/lookup-by-accession, which
    BiosampleLookupRequest supersedes: resolves biosample accession values keyed
    on the column named by `accession_field` (default biosample_accession).
    """

    model_config = ConfigDict(extra="forbid")

    accessions: list[NonBlankText] = Field(min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES)
    accession_field: BiosampleAccessionField = "biosample_accession"


# same-pattern-ok: per-key wire shape; parallels BiosampleLookupByAccessionRequest
class BiosampleLookupByMatrixTubeIdRequest(BaseModel):
    """Body for the deprecated POST /api/v1/biosample/lookup-by-matrix-tube-id,
    which BiosampleLookupRequest supersedes.
    """

    model_config = ConfigDict(extra="forbid")

    matrix_tube_ids: list[MatrixTubeIdText] = Field(
        min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES
    )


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


# same-pattern-ok: per-key wire shape; parallels BiosampleLookupByAccessionRequest
class StudyLookupByAccessionRequest(BaseModel):
    """Body for the deprecated POST /api/v1/study/lookup-by-accession, which
    StudyLookupRequest supersedes: resolves study accession values keyed on
    the column named by `accession_field` (default bioproject_accession).
    """

    model_config = ConfigDict(extra="forbid")

    accessions: list[NonBlankText] = Field(min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES)
    accession_field: StudyAccessionField = "bioproject_accession"


# The deprecated lookups' former response names; each is NaturalKeyLookupResponse.
BiosampleLookupByAccessionResponse = NaturalKeyLookupResponse
BiosampleLookupByMatrixTubeIdResponse = NaturalKeyLookupResponse
StudyLookupByAccessionResponse = NaturalKeyLookupResponse


def normalize_matrix_tube_id(raw: str) -> str:
    """The stored form of a matrix tube id: digits only, left-padded to the
    width MATRIX_TUBE_ID_PATTERN fixes.

    Sheets that pass through a spreadsheet lose the leading zero, so a tube
    written with fewer digits is the same tube. RAISES ValueError for anything
    that is not 1 to MATRIX_TUBE_ID_WIDTH digits once surrounding whitespace is
    stripped.
    """
    value = raw.strip()
    if not value.isascii() or not value.isdigit() or len(value) > MATRIX_TUBE_ID_WIDTH:
        raise ValueError(f"{raw!r} is not a matrix tube id (1 to {MATRIX_TUBE_ID_WIDTH} digits)")
    return value.zfill(MATRIX_TUBE_ID_WIDTH)


# A roster's tube arrives as free text so a malformed one is reported per row;
# this only bounds what a row may carry, well above any real tube.
MAX_ROSTER_TUBE_TEXT_LENGTH = 50


class _ExternalRef(BaseModel):
    """An entity named by one or more external identifiers.

    Every field of a subclass is an identifier; the validator requires at least
    one to be set.
    """

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="after")
    def _requires_an_identifier(self) -> _ExternalRef:
        fields = type(self).model_fields
        if all(getattr(self, name) is None for name in fields):
            raise ValueError(f"at least one of {', '.join(fields)} is required")
        return self


class BiosampleRef(_ExternalRef):
    """A biosample named by any of its external identifiers. `matrix_tube_id` is
    free text so a malformed tube is reported as its row's problem."""

    biosample_accession: AccessionText | None = None
    ena_sample_accession: AccessionText | None = None
    export_entity_id: NonBlankText | None = None
    matrix_tube_id: (
        Annotated[NonBlankText, Field(max_length=MAX_ROSTER_TUBE_TEXT_LENGTH)] | None
    ) = None


class StudyRef(_ExternalRef):
    """A study named by any of its external identifiers."""

    bioproject_accession: AccessionText | None = None
    ena_study_accession: AccessionText | None = None
    export_entity_id: NonBlankText | None = None


class RosterResolveRow(BaseModel):
    """One pool row to resolve to a biosample and its studies.

    Every identifier given for an entity must name the same one, every study must
    be among the biosample's active study links, and no secondary project may name
    the primary's study.
    """

    model_config = ConfigDict(extra="forbid")

    item_id: NonBlankText
    biosample: BiosampleRef
    primary_project: StudyRef
    secondary_projects: list[StudyRef] = Field(default_factory=list)


class RosterResolveRequest(BaseModel):
    """Body for POST /api/v1/biosample/resolve-roster."""

    model_config = ConfigDict(extra="forbid")

    rows: list[RosterResolveRow] = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def _unique_item_ids(self) -> RosterResolveRequest:
        counts = Counter(r.item_id for r in self.rows)
        dups = sorted(item_id for item_id, n in counts.items() if n > 1)
        if dups:
            raise ValueError(f"duplicate item_id(s): {dups}")
        return self


class RosterResolvedRow(BaseModel):
    """One row's resolution: the biosample and the studies its prep_sample
    links to."""

    model_config = ConfigDict(extra="forbid")

    item_id: str
    biosample_idx: Annotated[int, Field(gt=0)]
    primary_study_idx: Annotated[int, Field(gt=0)]
    secondary_study_idxs: list[Annotated[int, Field(gt=0)]]


class RosterResolveResponse(BaseModel):
    """Returned by POST /api/v1/biosample/resolve-roster when every row
    resolved, in request order."""

    model_config = ConfigDict(extra="forbid")

    rows: list[RosterResolvedRow]


class PreflightPresubmitRequest(BaseModel):
    """Body for POST /api/v1/biosample/presubmit-preflight.

    `preflight` is the preflight SQLite file, base64-encoded in the JSON and
    decoded by Pydantic. `check_legacy_sample_name` turns on the legacy lookup:
    each standard input sample that has no biosample identifier is looked up by
    its sample_name in its primary project's study. That lookup is a legacy
    fallback whose use is discouraged.
    """

    model_config = ConfigDict(extra="forbid")

    preflight: Base64Bytes = Field(min_length=1)
    check_legacy_sample_name: bool = False


class PreflightPresubmitResponse(BaseModel):
    """Returned by POST /api/v1/biosample/presubmit-preflight when presubmit
    found no problems.

    `presubmitted_preflight` is the uploaded preflight with a
    biosample_export_entity_id written into two kinds of input sample: each
    control whose biosample presubmit created, and each standard input sample
    whose biosample the legacy sample_name lookup found.
    `warnings` names each input sample flagged do-not-use, which presubmit
    skipped, and each study that a control's existing biosample was not linked
    to because that biosample is retired.
    """

    model_config = ConfigDict(extra="forbid")

    presubmitted_preflight: Base64Bytes
    warnings: list[RequestItemWarning]


# Roster-specific names for the shared all-or-nothing models.
RosterProblem = RequestItemProblem
RosterResolveFailure = AllOrNothingFailure


class BiosamplePatchRequest(PatchRequestModel):
    """Body for PATCH /api/v1/biosample/{biosample_idx}.

    Inherits extra="forbid", the at_least_one_field rule, and the
    NOT_NULL_FIELDS explicit-null guard from PatchRequestModel; lists
    owner_idx as the not-null field.
    """

    NOT_NULL_FIELDS: ClassVar[frozenset[str]] = frozenset({"owner_idx"})

    metadata_checklist_name: NonBlankText | None = None
    owner_idx: Annotated[int, Field(gt=0)] | None = None
    biosample_accession: AccessionText | None = None
    ena_sample_accession: AccessionText | None = None
    matrix_tube_id: MatrixTubeIdText | None = None
    last_submission_at: AwareDatetime | None = None
    submission_error: str | None = None


class BiosampleStudyFieldCreateRequest(SampleStudyFieldCreateRequest):
    """Body for POST /api/v1/study/{study_idx}/biosample-field."""

    global_field_idx: Annotated[int, Field(gt=0)] | None = Field(
        default=None, alias=BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE
    )


class BiosampleStudyFieldResponse(SampleStudyFieldResponse):
    """Returned by POST /api/v1/study/{study_idx}/biosample-field (201 body is
    the created resource), carrying every qiita.biosample_study_field column.
    """

    study_field_idx: Annotated[int, Field(gt=0)] = Field(alias=BIOSAMPLE_STUDY_FIELD_IDX_WIRE)
    global_field_idx: Annotated[int, Field(gt=0)] | None = Field(
        alias=BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE
    )


class BiosampleGlobalFieldResponse(SampleGlobalFieldResponse):
    """One row of GET /api/v1/biosample-global-field, carrying every
    qiita.biosample_global_field column.
    """

    global_field_idx: Annotated[int, Field(gt=0)] = Field(alias=BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE)


class IdxsListResponse(BaseModel):
    """Returned by every bulk-id GET that emits a hard-capped list of idxs.

    `truncated` is true when the underlying set exceeded the route's cap;
    clients seeing it should narrow their scope. `caller_system_role`
    carries the caller's principal.system_role verbatim from the database.
    The generic `idxs` field name lets the same envelope serve every
    resource family without a per-resource class.
    """

    idxs: list[int]
    count: Annotated[int, Field(ge=0)]
    truncated: bool
    caller_system_role: SystemRole


class SequencedSampleListItem(ReadCounts):
    """One active sequenced_sample in a pool- or run-scoped sample list.

    Carries the subtype idx, its supertype prep_sample_idx and biosample_idx,
    the sequenced_pool_item_id (which equals the bcl-convert per-sample FASTQ
    basename prefix), the ENA experiment/run plus biosample/ena-sample
    accessions, and the sample's four per-stage read counts (`ReadCounts`).
    Lets a caller fan out per-sample work — the pool host-filter
    fan-out matches each sample's FASTQs by sequenced_pool_item_id, and ENA
    experiment submission needs the biosample's BioSample accession as the
    sample_descriptor — without an N+1 of per-idx GETs. The accession columns
    are nullable until their submissions succeed. Host references are not a
    sample property: they parameterize the read mask and are supplied at
    human-filter submission, not carried here.

    The read counts are columns of the SAMPLE, so the list carries them for a
    sample with no work ticket, and for one masked through the block path whose
    tickets are block-scoped and span many samples. One pool-scoped call is
    therefore the pool's whole per-sample read table.

    `has_read_mask_ticket` is True when at least one `read-mask` work ticket
    (any state) already exists for the sample's prep_sample_idx. Both list
    routes populate it. It lets `submit-host-filter-pool --only-missing` skip
    samples a prior (possibly interrupted) fan-out already submitted, and gives
    operators per-sample visibility into host-processing coverage without an
    N+1 of work-ticket lookups.

    `host_filter` is what host filtering the sample WOULD get, resolved at
    request time from its `host_taxon_id` metadata plus the run's platform. It
    is the read-only preview of a submission's plan — nothing acts on it yet.
    Only the pool-scoped list route populates it (it needs the run's platform,
    and the resolution is per-pool work); the run-scoped list leaves it None.

    A sample's host is a property of the SAMPLE, not of the project it was booked
    under, so the decision comes from its own metadata.
    """

    sequenced_sample_idx: int
    prep_sample_idx: int
    biosample_idx: int
    sequenced_pool_item_id: str
    ena_experiment_accession: str | None
    ena_run_accession: str | None
    biosample_accession: str | None
    ena_sample_accession: str | None
    host_filter: HostFilterResolution | None = None
    # PacBio protocol facts, None for an Illumina pool (or when the blob omits the
    # row). Derived at request time from the pool's stored run-preflight blob, the
    # same single-source-of-truth path `human_filtering` uses — none of these is a
    # stored sequenced_sample column. The read-mask submit derives its per-sample
    # gates from them:
    #     syndna_enabled = sheet_type == 'pacbio_absquant'
    #     lima_enabled   = twist_adaptor_id filled AND NOT syndna_is_twisted
    sheet_type: str | None = None
    twist_adaptor_id: str | None = None
    syndna_is_twisted: bool | None = None
    has_read_mask_ticket: bool = False


class SequencedSampleListResponse(BaseModel):
    """Returned by the pool- and run-scoped sequenced-sample list routes
    (GET /sequencing-run/{run}/sequenced-pool/{pool}/sequenced-sample/list
    and GET /sequencing-run/{run}/sequenced-sample/list).

    Unlike IdxsListResponse this carries richer per-sample rows
    (prep_sample_idx + sequenced_pool_item_id), so the segment is `list`
    rather than `list-idxs`. `truncated` mirrors IdxsListResponse semantics:
    true when the underlying set exceeded the route's hard cap.
    """

    samples: list[SequencedSampleListItem]
    count: Annotated[int, Field(ge=0)]
    truncated: bool
    caller_system_role: SystemRole


class StudyListItem(BaseModel):
    """One study a biosample or prep_sample is actively linked to: its public
    handle, its title, and its BioProject and ENA study accessions. Both
    accession columns are nullable until their submissions succeed. A study the
    caller can read only through its public default is a `StudyListPublicItem`
    instead; `record_view` tells the two apart.
    """

    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    title: str
    bioproject_accession: str | None
    ena_study_accession: str | None
    record_view: Literal[StudyRecordView.FULL, StudyRecordView.SUMMARY]


class StudyListPublicItem(BaseModel):
    """A `StudyListItem` for a study the caller can read only through its public
    default (the public view, docs/architecture/data-model.md): no `study_idx`.

    Its fields are listed here, not inherited, for the reason `StudyPublicSummary`
    gives.
    """

    export_entity_id: str
    title: str
    bioproject_accession: str | None
    ena_study_accession: str | None
    record_view: Literal[StudyRecordView.PUBLIC] = StudyRecordView.PUBLIC


class StudyListResponse(BaseModel):
    """Returned by the biosample and prep-sample study lists (GET
    /biosample/{biosample_idx}/study/list, /prep-sample/{prep_sample_idx}/study/list).

    Carries richer per-study rows (StudyListItem or StudyListPublicItem), so the
    segment is `list` rather than `list-idxs`. `truncated` mirrors
    IdxsListResponse semantics: true when the underlying set exceeded the
    route's hard cap.
    """

    studies: list[
        Annotated[StudyListItem | StudyListPublicItem, Field(discriminator="record_view")]
    ]
    count: Annotated[int, Field(ge=0)]
    truncated: bool
    caller_system_role: SystemRole

"""Sample-family (biosample + prep_sample) cross-entity helpers."""

import asyncio
import difflib
import heapq
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Literal, NamedTuple

import asyncpg
from qiita_common.models import (
    MISSING_REASON_VALUE_COLUMN,
    TERMINOLOGY_TERM_VALUE_COLUMN,
    FieldDataType,
    FieldKeyColumn,
    FieldNearMatch,
    FieldWriteOutcome,
    GlobalFieldTermsRefusal,
    MetadataFieldScope,
    MissingReasonRef,
    SampleMetadataValue,
    TerminologyTermRef,
    Tier,
    derive_metadata_field_scope,
)
from qiita_common.models.biosample import (
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE,
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LONGITUDE,
)

from . import require_transaction, update_row
from .exported_entity import EntityKind, export_entity_id_select
from .study_access import CallerMetadataTiers

# Whether a colliding metadata write overwrites the existing value or raises.
type MetadataConflictMode = Literal["raise", "upsert"]

# Whether a colliding (entity, study) link row raises or is silently kept. A
# link row has no value to overwrite — only existence — so its non-raising
# mode is ON CONFLICT DO NOTHING, not "upsert".
type LinkConflictMode = Literal["raise", "ignore"]

# How the existing occupant of a metadata slot relates to an attempted write:
# the two same-kind verdicts, then the two cross-kind ones (a typed value
# attempted against a missing-reason slot and the reverse), which are not
# comparable and so carry no same/different answer.
type SlotCompareResult = Literal["same", "different", "occupied_by_missing", "occupied_by_typed"]

# The only two texts a BOOLEAN-typed metadata value accepts, compared after
# outer-whitespace stripping and case folding. Anything else is a parse error:
# the stored value is a real boolean, so admitting a wider vocabulary would
# rewrite the caller's token into one of these two on read.
BOOLEAN_TRUE_TEXT = "true"
BOOLEAN_FALSE_TEXT = "false"

# The widest unconstrained NUMERIC Postgres stores: past either bound it
# rejects the value as overflowing the numeric format, so a value beyond them
# has nowhere to land.
MAX_PG_NUMERIC_INTEGER_DIGITS = 131072
MAX_PG_NUMERIC_SCALE_DIGITS = 16383

# The lowest similarity ratio (difflib.SequenceMatcher, between normalized names)
# at which a field name is offered as a near match for a column header that names
# no field. At this value `colection_date` is offered for `collection_date`, and
# `sample_time` is not offered for `sample_type`.
NEAR_MATCH_MIN_SIMILARITY = 0.85

# The most near matches offered for one name, the closest kept. A bulk import may
# carry thousands of new columns, each compared with every field of the study, so
# without a bound a file of similarly named columns against a study of similarly
# named fields gets a report listing every field under every column.
# `docs/runbooks/getting-started.md` gives the number to users.
NEAR_MATCH_MAX_PER_NAME = 5

# Maps each data_type to the qiita.*_metadata.value_* column carrying its typed
# value. Every member of FieldDataType must appear: a data_type absent here has
# no column to read or write, so it reaches the closed-set guards as a
# NotImplementedError instead of silently writing or reading NULL.
GLOBAL_METADATA_VALUE_COLUMN: dict[FieldDataType, str] = {
    FieldDataType.TEXT: "value_text",
    FieldDataType.NUMERIC: "value_numeric",
    FieldDataType.DATE: "value_date",
    FieldDataType.BOOLEAN: "value_boolean",
    FieldDataType.TERMINOLOGY: TERMINOLOGY_TERM_VALUE_COLUMN,
}

# SELECT fragment naming every value_* column a metadata row may populate,
# aliased to `m`. Derived from the column map so a data_type added there reaches
# every read that decodes a row; a hand-listed copy is how a column goes
# missing from one read and not another.
METADATA_VALUE_COLUMNS_SELECT = ", ".join(
    f"m.{column}"
    for column in (*GLOBAL_METADATA_VALUE_COLUMN.values(), MISSING_REASON_VALUE_COLUMN)
)

# The display payload for a row whose value is a missing-reason or a terminology
# term (the reason name; the term's term_id, label, and alternate label), and the
# two LEFT JOINs supplying it. Split because the two halves sit in different
# clauses of the statement, and neither works without the other.
METADATA_REF_PAYLOAD_SELECT = (
    "mvr.name AS missing_reason_name,"
    " tt.term_id AS terminology_term_id,"
    " tt.label AS terminology_term_label,"
    " tt.alternate_label AS terminology_term_alternate_label"
)
METADATA_REF_JOIN_CLAUSES = (
    f" LEFT JOIN qiita.missing_value_reason mvr"
    f"   ON mvr.idx = m.{MISSING_REASON_VALUE_COLUMN}"
    f" LEFT JOIN qiita.terminology_term tt"
    f"   ON tt.idx = m.{TERMINOLOGY_TERM_VALUE_COLUMN}"
)


class SampleEntityKind(StrEnum):
    """Discriminator for the entity domain a sample-family operation targets.
    Values match the table-name prefix (biosample_*, prep_sample_*) used
    throughout the schema.
    """

    BIOSAMPLE = "biosample"
    PREP_SAMPLE = "prep_sample"


# Decimal-degree bound per coordinate global, keyed by internal_name; a value
# past it (or non-finite) names no place, so it is a parse error, not a number.
BIOSAMPLE_COORDINATE_DEGREE_BOUNDS: dict[str, Decimal] = {
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE: Decimal(90),
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LONGITUDE: Decimal(180),
}


def coordinate_degree_bound(
    entity_kind: SampleEntityKind, internal_name: str | None
) -> Decimal | None:
    """The degree bound `parse_text_for_data_type` applies to a value written to
    this global field, or None when the field is not a coordinate."""
    if entity_kind is not SampleEntityKind.BIOSAMPLE or internal_name is None:
        return None
    return BIOSAMPLE_COORDINATE_DEGREE_BOUNDS.get(internal_name)


def _study_field_location(study_idx: int, display_name: str) -> str:
    """Render the (study_idx, display_name) pair that uniquely keys one
    *_study_field row, for embedding in a diagnostic message.
    """
    return f"study_idx={study_idx}, display_name={display_name!r}"


def _assert_global_link_consistent(global_field_idx: int | None, internal_name: str | None) -> None:
    """Reject a field row whose two global-linkage markers disagree.

    A globally-linked field carries both the FK to its global field and that
    field's internal_name; a purely-local field carries neither. One populated
    without the other means the row was assembled from mismatched sources, and
    every scope derived from it downstream would be arbitrary.
    """
    if (global_field_idx is None) != (internal_name is None):
        raise ValueError(
            "global_field_idx and internal_name must both be set or both be None;"
            f" got global_field_idx={global_field_idx!r}, internal_name={internal_name!r}"
        )


@dataclass(frozen=True, kw_only=True)
class FieldRow:
    """Subset of field columns used by metadata pre-flight reads, for both a
    *_global_field row and a study-local *_study_field row.

    data_type is the field's effective type (a globally-linked study-local row
    inherits it from the global field). terminology_idx is non-None iff
    data_type is TERMINOLOGY and scopes any term-id lookup. global_field_idx is
    the global field this row represents or links to: its own idx for a
    *_global_field row, the FK for a *_study_field row (None on a purely-local
    field). internal_name is that global field's stable identifier — its own for
    a *_global_field row, the linked global's for a globally-linked *_study_field
    row, and None on a purely-local field.

    unique_in_study is None on a *_global_field row: the column lives on
    *_study_field only, because the guarantee it names is scoped to one study
    and a global field spans every study linked to it.
    """

    idx: int
    display_name: str
    data_type: FieldDataType
    terminology_idx: int | None
    # Nullness decides globally-linked vs purely-local. Never test that with
    # idx == global_field_idx: the two tables number independently, so a study
    # field can equal its own FK by coincidence.
    global_field_idx: int | None
    internal_name: str | None
    unique_in_study: bool | None = None

    def __post_init__(self) -> None:
        _assert_global_link_consistent(self.global_field_idx, self.internal_name)


@dataclass(frozen=True, kw_only=True)
class ResolvedField:
    """One metadata column resolved to the field it will be written against.

    caller_key is the key the caller keyed the column on: a display_name, or a
    global field's internal_name under global-internal-name resolution. scope is
    the write path — "global" writes through global_field_idx, "local" against
    study_field_idx. study_field_idx is the existing study-local row when one was
    matched, None on a direct global match (the row is minted at write under
    canonical_display). canonical_display is that study-local field's
    display_name, equal to caller_key except when a global was keyed by
    internal_name. internal_name is the resolved global field's stable
    identifier, None for a purely-local field, and is the key a globally-linked
    value reads back under. data_type / terminology_idx are the field's
    effective type.
    """

    caller_key: str
    global_field_idx: int | None
    study_field_idx: int | None
    canonical_display: str
    data_type: FieldDataType
    terminology_idx: int | None
    internal_name: str | None

    def __post_init__(self) -> None:
        _assert_global_link_consistent(self.global_field_idx, self.internal_name)

    @property
    def scope(self) -> MetadataFieldScope:
        """Which write path this column takes. Derived from global_field_idx —
        the value the global path writes through — so it can't disagree with it."""
        return derive_metadata_field_scope(self.global_field_idx)


# One resolved metadata column paired with the parsed value to write into it.
type ResolvedFieldValue = tuple[ResolvedField, SampleMetadataValue]


@dataclass(frozen=True, kw_only=True)
class MetadataColumnClassification:
    """How each metadata column of an import would be used on one study.

    resolved maps each column that names an existing field to that field, and
    new_columns maps each column that names no field to the closest of the
    field names that it resembles (possibly none); both keep the columns' input
    order.
    """

    resolved: dict[str, ResolvedField]
    new_columns: dict[str, list[FieldNearMatch]]


@dataclass(frozen=True)
class MetadataRow:
    """One row of resolved metadata for a biosample or prep_sample: the
    cosmetic display_name and description, its data_type, and the value
    extracted from the row — either the typed Python value from the matching
    value_* column, a MissingReasonRef carrying an intentionally-missing
    reason's idx + name, or a TerminologyTermRef carrying the resolved
    terminology term.
    """

    display_name: str
    description: str | None
    data_type: FieldDataType
    value: SampleMetadataValue


@dataclass(frozen=True)
class GlobalMetadataRow(MetadataRow):
    """A globally-linked MetadataRow that also carries the field's stable
    internal_name from the *_global_field row. display_name and description
    are the canonical global-field values, not study-scoped. internal_name is
    retained on the row (not only as the dict key) so a value separated from
    its keyed dict still identifies its field.
    """

    internal_name: str


# ---------------------------------------------------------------------------
# Shared metadata parse error and text-to-typed coercion
# ---------------------------------------------------------------------------


class MetadataUnknownFieldsError(Exception):
    """Raised when metadata input names field keys with no matching
    {entity_kind} field. Carries every unknown key in one list so the full set
    can be surfaced together. A key is whatever the caller keyed the column on
    (a display_name, or a global field's internal_name under internal-name
    resolution), so this stays namespace-neutral.
    """

    def __init__(self, entity_kind: SampleEntityKind, field_keys: list[str]) -> None:
        self.field_keys = field_keys
        super().__init__(f"unknown {entity_kind} metadata field keys: {field_keys!r}")


class MetadataFieldTierError(Exception):
    """Raised when metadata input names fields whose tier is above the
    caller's tier on the study being written. `refused` maps each such key,
    as the caller keyed it, to the tier its field requires.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        study_idx: int,
        refused: dict[str, Tier],
        caller_tier: Tier,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.refused = refused
        self.caller_tier = caller_tier
        super().__init__(
            f"{entity_kind} metadata fields {refused!r} on study {study_idx} require more"
            f" than the caller's tier {caller_tier.value!r}"
        )


class MetadataValueTierError(Exception):
    """Raised when a metadata write would touch a value that the caller may not
    read. A `*_field_exception` row on that one value can put it above the
    caller's tier even when its field is within it. Carries only the keys that
    the caller sent, never the value or the study that wrote it.
    """

    def __init__(self, *, entity_kind: SampleEntityKind, field_keys: list[str]) -> None:
        self.entity_kind = entity_kind
        self.field_keys = field_keys
        super().__init__(
            f"{entity_kind} metadata fields {field_keys!r} hold a value above the caller's tier"
        )


class UniqueInStudyViolation(StrEnum):
    """Which study-local uniqueness rule a database error broke."""

    DUPLICATE_VALUE = "duplicate_value"
    MISSING_VALUE_MARKER = "missing_value_marker"


# Columns a caller may edit on a {entity}_study_field row through the plain
# column write. Narrower than the edit body: data_type is settable on the wire
# but is carried by qiita.widen_study_field_to_text, which states why it cannot
# be written here. The global-field link is on neither.
STUDY_FIELD_PATCHABLE_COLUMNS: frozenset[str] = frozenset(
    {"display_name", "description", "required", "tier_override", "unique_in_study"}
)


class StudyUniqueValueConflictError(Exception):
    """Raised when a *_metadata write would repeat a value already held
    through the same unique_in_study field. Carries the field and the
    rejected value so the caller learns which of its inputs collided.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        display_name: str,
        study_field_idx: int,
        attempted_value: SampleMetadataValue,
    ) -> None:
        self.entity_kind = entity_kind
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        self.attempted_value = attempted_value
        super().__init__(
            f"{entity_kind} field {display_name!r} is unique within its study and"
            f" already holds value {attempted_value!r}"
        )


class MissingValueOnUniqueFieldError(Exception):
    """Raised when a *_metadata write would put a missing-value marker on a
    unique_in_study field. Carries the field; there is no value to carry.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        display_name: str,
        study_field_idx: int,
    ) -> None:
        self.entity_kind = entity_kind
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        super().__init__(
            f"{entity_kind} field {display_name!r} is unique within its study and"
            f" cannot hold a missing-value marker"
        )


class ValueRewriteOnUniqueFieldError(Exception):
    """Raised when a *_metadata write would change a value already stored
    through a unique_in_study field. Carries the field, what it holds, and
    what the write offered.
    """

    # same-pattern-ok: one refusal condition per type, so the type-dispatched
    # HTTP mapping stays one-to-one
    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        display_name: str,
        study_field_idx: int,
        existing_metadata_idx: int,
        stored_value: object,
        attempted_value: object,
    ) -> None:
        self.entity_kind = entity_kind
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        self.existing_metadata_idx = existing_metadata_idx
        self.stored_value = stored_value
        self.attempted_value = attempted_value
        super().__init__(
            f"{entity_kind} field {display_name!r} declares unique_in_study;"
            f" the value {stored_value!r} stored through it cannot be changed"
            f" to {attempted_value!r}"
        )


class StudyFieldNotUniqueInStudyError(Exception):
    """Raised when a write or a lookup that only makes sense against a
    study-locally unique field resolves an existing field that does not declare
    the policy.

    Carries the field so a caller can name it: the fix is to make that field
    unique within its study, or to name a different field, and neither is a
    decision this layer can take.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
        study_field_idx: int,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        super().__init__(
            f"{entity_kind} field {display_name!r} on study {study_idx} is not unique"
            f" within the study"
        )


class StudyFieldUniqueInStudyError(Exception):
    """Raised when a write whose value repeats across the study's entities
    resolves an existing field that declares unique_in_study.

    Carries the field so a caller can name it: the fix is to clear the policy
    or to name a different field, and neither is a decision this layer can take.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
        study_field_idx: int,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        super().__init__(
            f"{entity_kind} field {display_name!r} on study {study_idx} declares its"
            f" values unique within the study, so the same value cannot be written"
            f" for every {entity_kind}"
        )


class StudyFieldDataTypeNotTextError(Exception):
    """Raised when a write that can only put text through a field resolves an
    existing field declaring some other data_type.

    Carries the field so a caller can name it: the fix is to name a field that
    stores text, and choosing one is not a decision this layer can take. The
    value is never coerced into the declared type -- an identifier that has
    been through a numeric round-trip is a different identifier.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
        study_field_idx: int,
        data_type: str,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        self.data_type = data_type
        super().__init__(
            f"{entity_kind} field {display_name!r} on study {study_idx} declares"
            f" data_type {data_type!r}, not text"
        )


class MetadataChecklistUnknownError(Exception):
    """Raised when a metadata_checklist lookup matches no row. Carries the
    value looked up, which is a name or an idx depending on the lookup.
    """

    def __init__(self, identifier: str | int) -> None:
        self.identifier = identifier
        super().__init__(f"unknown metadata_checklist: {identifier!r}")


class StudyFieldConflictError(Exception):
    """Raised when a {entity_kind}_study_field row at (study_idx, display_name)
    already exists but is purely-local (found_global_field_idx is None) or is
    globally linked to a different global field than the one requested.
    """

    def __init__(
        self,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
        expected_global_field_idx: int,
        found_global_field_idx: int | None,
        caller_key: str | None = None,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        self.caller_key = caller_key
        self.expected_global_field_idx = expected_global_field_idx
        self.found_global_field_idx = found_global_field_idx
        super().__init__(
            f"{entity_kind}_study_field at {_study_field_location(study_idx, display_name)}"
            f" is bound to global {found_global_field_idx!r},"
            f" expected {expected_global_field_idx!r}"
        )


class StudyFieldAlreadyExistsError(Exception):
    """A create collided with a {entity_kind}_study_field row already present
    at (study_idx, display_name); the create does not reuse that row, so it
    reports the name as taken rather than minting a duplicate.

    A globally-linked create instead raises StudyFieldConflictError when the
    colliding row is bound to a *different* global field than the create requested
    (or is purely-local) since reusing that one would attach the value to the wrong field.
    """

    def __init__(
        self,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        super().__init__(
            f"{entity_kind}_study_field at {_study_field_location(study_idx, display_name)}"
            f" already exists"
        )


class DuplicateGlobalFieldTargetError(Exception):
    """Raised when two or more input metadata columns resolve to the same
    global field — directly, or through a study-local alias. One entity's
    value for a single global field cannot come from multiple columns. Carries
    the shared global_field_idx and the colliding field keys (each whatever the
    caller keyed that column on).
    """

    def __init__(
        self,
        entity_kind: SampleEntityKind,
        global_field_idx: int,
        field_keys: list[str],
    ) -> None:
        self.entity_kind = entity_kind
        self.global_field_idx = global_field_idx
        self.field_keys = field_keys
        super().__init__(
            f"multiple {entity_kind} columns target global field {global_field_idx}: {field_keys!r}"
        )


class MetadataParseError(Exception):
    """Raised when a metadata text value cannot be coerced into the Python
    type matching its field's data_type. Carries the failing field key
    (whatever the caller keyed the column on) plus the raw inputs for
    field-scoped diagnostics.
    """

    def __init__(
        self,
        field_key: str,
        data_type: FieldDataType,
        text_value: str,
        reason: str,
    ) -> None:
        self.field_key = field_key
        self.data_type = data_type
        self.text_value = text_value
        self.reason = reason
        super().__init__(
            f"could not parse {field_key!r} value {text_value!r} as {data_type}: {reason}"
        )


class TransientWriteRaceError(Exception):
    """Raised when an INSERT-then-diagnostic-SELECT pair lost the row it
    expected to inspect: a concurrent transaction deleted-and-committed
    the colliding occupant between the unique-violation signal and the
    follow-up SELECT. The slot is free again — a benign lost race, not
    schema corruption — and the right answer is to retry the identical
    request. row_label and slot_summary are caller-supplied so this class
    stays agnostic to which table or slot kind it describes.
    """

    def __init__(
        self,
        *,
        row_label: str,
        slot_summary: str,
    ) -> None:
        self.row_label = row_label
        self.slot_summary = slot_summary
        super().__init__(
            f"{row_label} write raced a concurrent delete on slot"
            f" {slot_summary}; the occupant vanished before it could be"
            f" diagnosed — retry"
        )


def _fits_pg_numeric(value: Decimal) -> bool:
    """Report whether a Decimal falls within the digit bounds Postgres stores.

    Callers must clear a value through here before rendering it: the rendered
    form carries one character per digit, and the exponent setting that count
    arrives as caller text, so a value of a few bytes can name a width of
    gigabytes.
    """
    # Infinity and every NaN flavor render to a fixed token, and carry a
    # string exponent that no digit bound can be compared against.
    if not value.is_finite():
        return True
    exponent = value.as_tuple().exponent
    integer_digits = value.adjusted() + 1
    scale_digits = -exponent if exponent < 0 else 0
    return (
        integer_digits <= MAX_PG_NUMERIC_INTEGER_DIGITS
        and scale_digits <= MAX_PG_NUMERIC_SCALE_DIGITS
    )


def _pg_numeric_text(value: Decimal) -> str:
    """Render a Decimal in the exact text form an unconstrained Postgres
    NUMERIC column stores it as. The value must already have cleared
    _fits_pg_numeric, which bounds how wide this render can run.

    Postgres expands exponent notation into plain digits and keeps whatever
    scale those digits carry, so fixed-point formatting matches it — except
    that every NaN flavor collapses to one, and a negative zero loses its
    sign while keeping its scale.
    """
    # Quiet, signaling, and signed NaN all store as the one unsigned form.
    if value.is_nan():
        return "NaN"
    text = format(value, "f")
    # is_zero rather than == 0: a signaling NaN raises on comparison.
    if value.is_signed() and value.is_zero():
        return text.lstrip("-")
    return text


def parse_text_for_data_type(
    field_key: str,
    data_type: FieldDataType,
    text_value: str,
    *,
    degree_bound: Decimal | None = None,
) -> str | Decimal | date | bool:
    """Coerce a text input into the Python type matching data_type.

    Outer whitespace is stripped before parsing. TEXT returns the stripped
    string; NUMERIC returns a Decimal in the representation Postgres stores,
    so the value written, compared, and reported back are one and the same
    form; DATE returns datetime.date; BOOLEAN accepts only the two boolean
    texts, case-insensitively. TERMINOLOGY has no text coercion — its value is
    a terminology-term lookup — and raises NotImplementedError. Conversion
    failures raise MetadataParseError carrying field_key, data_type, raw text,
    and reason. degree_bound (see `coordinate_degree_bound`) additionally turns
    away a NUMERIC value outside [-degree_bound, degree_bound] or not finite.
    """
    # Normalize once; all parse arms see the stripped value.
    stripped = text_value.strip()
    if data_type is FieldDataType.TEXT:
        return stripped
    if data_type is FieldDataType.NUMERIC:
        try:
            parsed_decimal = Decimal(stripped)
        except InvalidOperation as exc:
            raise MetadataParseError(
                field_key=field_key,
                data_type=data_type,
                text_value=text_value,
                reason="not a valid decimal number",
            ) from exc
        # Turn away what the database has no room for before rendering it,
        # since rendering is what pays for every digit the exponent names.
        if not _fits_pg_numeric(parsed_decimal):
            raise MetadataParseError(
                field_key=field_key,
                data_type=data_type,
                text_value=text_value,
                reason="more digits than a numeric column can store",
            )
        # Adopt the stored representation here, so no later step has to know
        # which of the two forms it is holding.
        stored_form = _pg_numeric_text(parsed_decimal)
        if degree_bound is not None and not (
            parsed_decimal.is_finite() and -degree_bound <= parsed_decimal <= degree_bound
        ):
            raise MetadataParseError(
                field_key=field_key,
                data_type=data_type,
                text_value=text_value,
                reason=f"not a coordinate between -{degree_bound} and {degree_bound} degrees",
            )
        return Decimal(stored_form)
    if data_type is FieldDataType.DATE:
        try:
            return date.fromisoformat(stripped)
        except ValueError as exc:
            raise MetadataParseError(
                field_key=field_key,
                data_type=data_type,
                text_value=text_value,
                reason="not a valid ISO date (YYYY-MM-DD)",
            ) from exc
    if data_type is FieldDataType.BOOLEAN:
        folded = stripped.casefold()
        if folded == BOOLEAN_TRUE_TEXT:
            return True
        if folded == BOOLEAN_FALSE_TEXT:
            return False
        raise MetadataParseError(
            field_key=field_key,
            data_type=data_type,
            text_value=text_value,
            reason=f"not {BOOLEAN_TRUE_TEXT!r} or {BOOLEAN_FALSE_TEXT!r} (case-insensitive)",
        )
    # Closed-set fallback: no arm above matched. TERMINOLOGY is the one member
    # that never will — its value is a term lookup, not a coercion — and a
    # member added without an arm lands here too, loudly.
    raise NotImplementedError(f"no text coercion for data_type={data_type}")


# ---------------------------------------------------------------------------
# Cross-entity metadata-write dispatch: spec + shared read/write helpers
# ---------------------------------------------------------------------------


class SampleMetadataWriteResult(NamedTuple):
    """Successful sample-family metadata write: the metadata row's idx, the
    study_field idx the value was attached to, whether that study_field row
    was created (versus reused from a get-or-create lookup), and what the
    write did to the value slot (inserted a new row, overwrote an existing
    one, or left an already-identical value untouched). On an UNCHANGED
    upsert metadata_idx is the pre-existing row's idx and nothing was written.
    """

    metadata_idx: int
    study_field_idx: int
    study_field_created: bool
    outcome: FieldWriteOutcome


class SampleMetadataFieldResult(NamedTuple):
    """Per-field outcome of one sample-metadata write: the key the caller
    keyed the value on (its display_name, or a global's internal_name under
    global-internal-name resolution), whether it resolved to a globally-linked
    or a purely-local field, what the write did to the slot, and the value that
    now occupies it. Emitted one per input field in the caller's input order.

    internal_name is the resolved global field's stable identifier, None for a
    purely-local field. It is the key a globally-linked value reads back under,
    which differs from field_key unless the caller keyed on it.
    """

    field_key: str
    outcome: FieldWriteOutcome
    value: SampleMetadataValue
    internal_name: str | None

    @property
    def scope(self) -> MetadataFieldScope:
        """Whether the value landed in a globally-linked or a purely-local slot.
        Derived from internal_name, the only global-linkage marker this type
        carries, so it can't disagree with it."""
        return derive_metadata_field_scope(self.internal_name)


@dataclass(frozen=True)
class EntityMetadataSpec:
    """Per-entity SQL-identifier binding for the sample-family helpers.

    Holds the entity discriminator plus the table, column, and constraint
    identifiers that differ between the biosample and prep_sample stacks,
    so the shared helpers stay agnostic. Bindings cover the metadata table,
    the global-field and study-field tables, the constraint names the
    diagnostic paths key on, the per-study link table, and — for an entity
    that has one — the boolean column flagging an owner-sample-id row.
    """

    entity_kind: SampleEntityKind
    metadata_table: str
    # The *_global_field table (biosample_global_field / prep_sample_global_field)
    # the globally-linked reads resolve display_name and data_type against.
    global_field_table: str
    entity_key_column: str
    study_field_table: str
    study_field_idx_column: str
    # The FK column on study_field_table pointing at the *_global_field
    # table (biosample_global_field_idx / prep_sample_global_field_idx).
    # NULL on a purely-local row, non-NULL on a globally-linked one.
    study_field_global_fk_column: str
    # UNIQUE (study_idx, display_name) on study_field_table.
    study_field_display_name_unique_constraint: str
    global_field_unique_index_name: str
    local_unique_per_field_index_name: str
    # The partial unique indexes enforcing a unique_in_study field's
    # distinctness, one per eligible value column. A set rather than one field
    # per column: which typed index caught a collision tells a caller nothing
    # the field name and value do not already say.
    unique_in_study_index_names: frozenset[str]
    # The row CHECK refusing a missing-value marker on a unique_in_study field.
    unique_in_study_no_missing_constraint: str
    # The per-study link table (biosample_to_study / prep_sample_to_study)
    # and the entity-id column on it (biosample_idx / prep_sample_idx).
    link_table: str
    link_entity_key_column: str
    # Name of the DB function the metadata table's retired-link triggers run.
    # It tags its error DETAIL with `trigger=<this value>`, which is how a
    # caller tells that rejection from any other trigger sharing its SQLSTATE.
    # Renaming the function in a migration means changing this in lockstep.
    metadata_retired_link_trigger: str
    # Name of the DB function the metadata table's field-contract triggers run,
    # tagged and kept in lockstep the same way. It rejects a row whose
    # populated value column does not match its field's declared type.
    metadata_field_contract_trigger: str
    # The set-returning function that checks every metadata row against a
    # caller's tiers (qiita.biosample_metadata_visibility / ...); reads use it
    # only through `visible_metadata_source`.
    visibility_function: str
    # The per-(entity, field) exception table (biosample_field_exception /
    # prep_sample_field_exception), keyed on the entity, on
    # `study_field_idx_column`, or on global_field_idx.
    field_exception_table: str
    # The names of the two rules that the database raises as a check_violation's
    # constraint: one when an exception would key on a unique_in_study field, one
    # when unique_in_study would be declared over a field that exceptions key on.
    # The migration that creates the two triggers names them; kept in lockstep.
    exception_on_unique_field_constraint: str
    unique_over_exceptions_constraint: str
    # The boolean *_metadata column marking an owner-sample-id row, for
    # entities that carry one (is_owner_biosample_id on biosample); None when
    # the entity has no owner-sample-id concept. When set, generic metadata
    # writes refuse to target a field holding such a row.
    owner_sample_id_flag_column: str | None = None


# SQL identifiers are interpolated into the queries below only from frozen
# constants and closed in-code mappings, never from caller input; values always
# bind as $N placeholders.


def visible_metadata_source(spec: EntityMetadataSpec) -> str:
    """The entity's visibility function as a FROM item aliased `m`, to use in
    place of `spec.metadata_table`.

    It takes `CallerMetadataTiers.sql_args()` as $1-$3, so the query's own
    parameters start at $4. The function is written to be inlined (see the
    migration that creates it).
    """
    return f"{spec.visibility_function}($1::bigint[], $2::text[]::qiita.tier[], $3::qiita.tier) m"


# The {entity}_study_field columns a globally-linked row leaves NULL because
# they live on the global-field row, so every read COALESCEs them into their
# effective values. tier_override is deliberately absent: the global row
# carries default_tier, a distinct concept, so tier_override reads as stored.
_STUDY_FIELD_INHERITED_COLUMNS: frozenset[str] = frozenset(
    {"data_type", "required", "terminology_idx"}
)

# The columns a global-field lookup may key on. A closed mapping from the
# public Literal to its SQL column name, so the interpolated identifier is
# never reached by caller input (the value is unbindable as a placeholder).
_GLOBAL_FIELD_KEY_COLUMN: dict[FieldKeyColumn, str] = {
    "display_name": "display_name",
    "internal_name": "internal_name",
}


def global_field_key_column(global_internal_names: bool) -> FieldKeyColumn:
    """Return the name that a metadata key matches a global field on: its
    internal_name when global_internal_names is set, else its display_name."""
    return "internal_name" if global_internal_names else "display_name"


def _field_rows_by_key(
    rows: list[asyncpg.Record], *, key_column: str = "display_name"
) -> dict[str, FieldRow]:
    """Key field-lookup rows by the named column, wrapping each in FieldRow.
    Each row must carry key_column plus idx, display_name, data_type,
    terminology_idx, global_field_idx, and internal_name columns.

    unique_in_study is read with a default because only the study-field read
    selects it; a global-field row leaves it None, which is the value that
    column's absence means.
    """
    return {
        r[key_column]: FieldRow(
            idx=r["idx"],
            display_name=r["display_name"],
            data_type=FieldDataType(r["data_type"]),
            terminology_idx=r["terminology_idx"],
            global_field_idx=r["global_field_idx"],
            internal_name=r["internal_name"],
            unique_in_study=r.get("unique_in_study"),
        )
        for r in rows
    }


async def fetch_global_fields_by_keys(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    keys: Iterable[str],
    key_column: FieldKeyColumn = "display_name",
) -> dict[str, FieldRow]:
    """Return a dict of key -> FieldRow for the matching rows in the
    *_global_field table named by spec.global_field_table.

    key_column selects which column the keys match against — display_name
    (default) or the machine-facing internal_name; the returned dict is keyed
    on that same column while FieldRow.display_name always carries the row's
    canonical display_name. Keys with no matching row are absent from the
    returned dict; callers detect "unknown field" by checking dict membership.
    Empty input short-circuits with no DB call.
    """
    # Materialize so emptiness is detectable and the param can be passed as ANY.
    lookup_keys = list(keys)
    if not lookup_keys:
        return {}

    # A global field is its own reference, so idx doubles as global_field_idx;
    # internal_name is selected so it can serve as the dict key.
    key_sql_column = _GLOBAL_FIELD_KEY_COLUMN[key_column]
    rows = await pool_or_conn.fetch(
        f"SELECT idx, internal_name, display_name, data_type, terminology_idx,"
        f" idx AS global_field_idx"
        f" FROM {spec.global_field_table}"
        f" WHERE {key_sql_column} = ANY($1::text[])",
        lookup_keys,
    )
    return _field_rows_by_key(rows, key_column=key_sql_column)


async def fetch_study_fields_by_display_names(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_names: Iterable[str],
) -> dict[str, FieldRow]:
    """Return a dict of display_name -> FieldRow for the study's *_study_field
    rows matching the given display_names.

    Scoped to study_idx (the *_study_field unique key is
    (study_idx, display_name)). data_type / terminology_idx are the effective
    values: a globally-linked row stores them NULL and inherits from its global
    field, so the query COALESCEs against *_global_field. global_field_idx is
    the row's FK, None on a purely-local field, and internal_name comes from the
    linked global field, None for the same reason. Names with no matching row are
    absent from the returned dict; empty input short-circuits with no DB call.

    unique_in_study comes back as the row stores it, so a caller can tell
    whether the field's values are guaranteed distinct within the study.
    """
    # Materialize so emptiness is detectable and the param can be passed as ANY.
    names = list(display_names)
    if not names:
        return {}

    # The LEFT JOIN resolves the inherited data_type / terminology_idx for
    # globally-linked rows, which store those columns NULL, and carries the
    # linked global's internal_name (NULL for a purely-local row).
    fk_column = spec.study_field_global_fk_column
    rows = await pool_or_conn.fetch(
        f"SELECT sf.idx, sf.display_name,"
        f" COALESCE(sf.data_type, gf.data_type) AS data_type,"
        f" COALESCE(sf.terminology_idx, gf.terminology_idx) AS terminology_idx,"
        f" sf.{fk_column} AS global_field_idx, gf.internal_name,"
        f" sf.unique_in_study"
        f" FROM {spec.study_field_table} sf"
        f" LEFT JOIN {spec.global_field_table} gf ON gf.idx = sf.{fk_column}"
        f" WHERE sf.study_idx = $1 AND sf.display_name = ANY($2::text[])",
        study_idx,
        names,
    )
    return _field_rows_by_key(rows, key_column="display_name")


async def fetch_entity_idxs_by_unique_field_values(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_field_idx: int,
    data_type: FieldDataType,
    values: Sequence[str | Decimal | date | bool],
    tiers: CallerMetadataTiers,
) -> dict[str | Decimal | date | bool, int]:
    """Return `{value: entity_idx}` for each of `values` that an entity carries
    through the given study field and that `tiers` may read.

    A value that no row carries and a value whose match is hidden from `tiers` are
    both absent from the result, so the lookup cannot confirm a hidden value.

    The caller must have established that the field declares unique_in_study.
    Without it every row under the field carries the flag false, so the term
    below filters them all out and the result is empty rather than a match.
    Under the flag the partial unique index over (study_field_idx, value_<type>)
    makes at most one row match each value, so the answer is total.

    No study_idx term is needed: a study field belongs to exactly one study, so
    naming the field already scopes the search to it. Matching is whatever the
    value column's type does — case-sensitive for text, typed equality for
    numeric and date — which is the same comparison the unique index enforces.

    Retired entities and retired study links are NOT excluded: they keep
    holding their value, and the index keeps enforcing it, so resolution stays
    total and retirement is the caller's decision to make afterwards.
    """
    # Closed-set lookup; a data_type with no typed column reaches the write and
    # read guards as NotImplementedError rather than matching NULL here.
    value_column = GLOBAL_METADATA_VALUE_COLUMN[data_type]
    # The match reads the base table, because the visibility function's value
    # columns are CASE expressions, which no index serves. The unique_in_study
    # term spells the partial index's own predicate, which the planner needs in
    # order to use that index. The join on m.idx then checks each matched row's
    # visibility. `= ANY($5)` takes the value column's own array type.
    rows = await pool_or_conn.fetch(
        f"SELECT raw.{value_column} AS matched_value, raw.{spec.entity_key_column}"
        f" FROM {spec.metadata_table} raw"
        f" JOIN {visible_metadata_source(spec)} ON m.idx = raw.idx"
        f" WHERE raw.{spec.study_field_idx_column} = $4"
        f"   AND raw.{value_column} = ANY($5)"
        f"   AND raw.unique_in_study"
        f"   AND m.visible",
        *tiers.sql_args(),
        study_field_idx,
        list(values),
    )
    matched = {r["matched_value"]: r[spec.entity_key_column] for r in rows}
    return matched


async def resolve_unique_field_values(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    values: list[str],
    tiers: CallerMetadataTiers,
) -> dict[str, int]:
    """Resolve values of one of the study's fields to the entities that carry
    them, keyed by each value as sent.

    display_name names one of the study's fields, which must declare
    unique_in_study: a name the study does not use raises
    MetadataUnknownFieldsError, and a field without the flag raises
    StudyFieldNotUniqueInStudyError. A value that no entity carries, and one
    whose match is hidden from `tiers`, are both absent from the result.
    Retirement is not consulted; the caller decides what it means for its
    operation.
    """
    field_rows = await fetch_study_fields_by_display_names(
        pool_or_conn, spec=spec, study_idx=study_idx, display_names=[display_name]
    )
    field_row = field_rows.get(display_name)
    if field_row is None:
        raise MetadataUnknownFieldsError(spec.entity_kind, [display_name])

    # Without the flag the value may repeat, and picking one of the matches
    # would silently act on a sample the caller did not mean.
    if not field_row.unique_in_study:
        raise StudyFieldNotUniqueInStudyError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
            study_field_idx=field_row.idx,
        )

    # Parse against the field's type so each value handed to the query below is
    # in the form the column stores. The API lets only a text field declare
    # unique_in_study, and text parses to itself; a wider type, which the
    # schema allows, would let one unparseable value fail the whole request.
    # Two values sent may parse alike.
    sent_by_parsed: dict[str | Decimal | date | bool, list[str]] = {}
    for value in values:
        parsed = parse_text_for_data_type(display_name, field_row.data_type, value)
        sent_by_parsed[parsed] = [*sent_by_parsed.get(parsed, []), value]

    entity_idxs = await fetch_entity_idxs_by_unique_field_values(
        pool_or_conn,
        spec=spec,
        study_field_idx=field_row.idx,
        data_type=field_row.data_type,
        values=list(sent_by_parsed),
        tiers=tiers,
    )

    # Key each match by the value or values as sent
    resolved = {
        sent: entity_idx
        for parsed, entity_idx in entity_idxs.items()
        for sent in sent_by_parsed[parsed]
    }
    return resolved


async def fetch_missing_value_reason_idxs_by_names(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    names: Iterable[str],
) -> dict[str, int]:
    """Return a dict of name -> idx for every qiita.missing_value_reason row
    whose name appears in `names`.

    Names absent from the table are absent from the returned dict. Empty
    input short-circuits with no DB call. No is_obsolete filter — any row
    in the table is treated as a valid marker; the obsoletion lifecycle is
    not yet exercised.
    """
    # Materialize so emptiness is detectable and the param can be passed as ANY.
    candidate_names = list(names)
    if not candidate_names:
        return {}

    # Single batch SELECT keyed on name; the column is UNIQUE NOT NULL so
    # the row count is bounded by len(candidate_names).
    rows = await pool_or_conn.fetch(
        "SELECT idx, name FROM qiita.missing_value_reason WHERE name = ANY($1::text[])",
        candidate_names,
    )
    return {r["name"]: r["idx"] for r in rows}


async def fetch_missing_value_reason_names(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
) -> frozenset[str]:
    """Every qiita.missing_value_reason name -- a small, closed vocabulary. Same
    no-is_obsolete-filter stance as `fetch_missing_value_reason_idxs_by_names`."""
    rows = await pool_or_conn.fetch("SELECT name FROM qiita.missing_value_reason")
    return frozenset(r["name"] for r in rows)


async def fetch_missing_value_reasons(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
) -> list[asyncpg.Record]:
    """Return (name, description, is_obsolete) for every qiita.missing_value_reason
    row, in byte order of name."""
    return await pool_or_conn.fetch(
        "SELECT name, description, is_obsolete FROM qiita.missing_value_reason"
        ' ORDER BY name COLLATE "C"'
    )


async def fetch_terminology_term_idxs_by_term_ids(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    terminology_idx: int,
    term_ids: Iterable[str],
) -> dict[str, tuple[int, str, str | None]]:
    """Return a dict of term_id -> (idx, label, alternate_label) for every
    qiita.terminology_term row whose term_id appears in `term_ids` AND whose
    terminology_idx matches. alternate_label is None for a term the source
    supplies no second name for.

    Term ids absent from the table are absent from the returned dict. Empty
    input short-circuits with no DB call. No is_obsolete filter — any row
    scoped to this terminology counts as a valid marker; nothing exercises the
    obsoletion lifecycle yet. Scoped to one terminology_idx because
    (terminology_idx, term_id) is the table's unique key — the same term_id can
    recur across different terminologies.
    """
    # Materialize so emptiness is detectable and the param can be passed as ANY.
    candidate_term_ids = list(term_ids)
    if not candidate_term_ids:
        return {}

    # Single batch SELECT keyed on term_id and scoped to terminology_idx.
    # The (terminology_idx, term_id) UNIQUE constraint bounds the row count
    # by len(candidate_term_ids).
    rows = await pool_or_conn.fetch(
        "SELECT idx, term_id, label, alternate_label FROM qiita.terminology_term"
        " WHERE terminology_idx = $1 AND term_id = ANY($2::text[])",
        terminology_idx,
        candidate_term_ids,
    )
    return {r["term_id"]: (r["idx"], r["label"], r["alternate_label"]) for r in rows}


async def fetch_metadata_checklist_idx_by_name(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    name: str | None,
) -> int | None:
    """Resolve a metadata_checklist name to its idx.

    None passes through as None (no checklist requested). A non-null name
    with no matching row raises MetadataChecklistUnknownError so the caller
    surfaces a clean error instead of a downstream FK violation.
    metadata_checklist.name is UNIQUE, so at most one row matches.
    """
    if name is None:
        return None
    idx = await pool_or_conn.fetchval(
        "SELECT idx FROM qiita.metadata_checklist WHERE name = $1", name
    )
    if idx is None:
        raise MetadataChecklistUnknownError(name)
    return idx


@dataclass(frozen=True)
class ChecklistRequirementRow:
    """One field a checklist requires, paired with the biosample field holding it.

    `checklist_field_name` is the publisher's own name for the field and is
    what goes on the wire; `internal_name` is the Qiita global field supplying
    the value. `unit` is the unit that value is submitted in, None for a field
    that takes none.
    """

    checklist_field_name: str
    internal_name: str
    unit: str | None


async def fetch_biosample_checklist_requirements(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    metadata_checklist_idx: int,
) -> list[ChecklistRequirementRow]:
    """Return the biosample-side fields `metadata_checklist_idx` requires.

    Resolves the checklist's own rows only. Prep-sample-side requirements are
    excluded. An idx matching no checklist raises rather than returning empty.
    """
    # Driven from metadata_checklist so a missing checklist and a checklist with
    # no biosample-side requirement are told apart in one round trip: no rows at
    # all versus rows whose requirement columns are null.
    rows = await pool_or_conn.fetch(
        "SELECT cf.name AS checklist_field_name,"
        "       bgf.internal_name,"
        "       r.unit"
        "  FROM qiita.metadata_checklist mc"
        "  LEFT JOIN qiita.metadata_checklist_requirement r"
        "         ON r.metadata_checklist_idx = mc.idx"
        "        AND r.biosample_global_field_idx IS NOT NULL"
        "  LEFT JOIN qiita.checklist_field cf ON cf.idx = r.checklist_field_idx"
        "  LEFT JOIN qiita.biosample_global_field bgf"
        "         ON bgf.idx = r.biosample_global_field_idx"
        " WHERE mc.idx = $1",
        metadata_checklist_idx,
    )
    if not rows:
        raise MetadataChecklistUnknownError(metadata_checklist_idx)
    requirements = [
        ChecklistRequirementRow(**dict(r)) for r in rows if r["checklist_field_name"] is not None
    ]
    return requirements


def _decode_metadata_value(
    row: Mapping[str, object], data_type: FieldDataType, *, read_label: str
) -> SampleMetadataValue:
    """Decode one metadata row's value-column set into a SampleMetadataValue.

    A populated value_missing_reason_idx yields a MissingReasonRef and a
    populated value_terminology_term_idx a TerminologyTermRef, both superseding
    data_type-driven decoding; otherwise the value_* column the data_type names
    is read. A data_type absent from GLOBAL_METADATA_VALUE_COLUMN raises
    NotImplementedError (labeled by read_label) so it cannot silently surface
    a NULL value. The row must carry the METADATA_VALUE_COLUMNS_SELECT columns
    plus the METADATA_REF_PAYLOAD_SELECT aliases.
    """
    # Ref kinds take precedence over data_type; the typed branch is reached
    # only when neither Ref column is populated.
    missing_reason_idx = row[MISSING_REASON_VALUE_COLUMN]
    if missing_reason_idx is not None:
        return MissingReasonRef(idx=missing_reason_idx, name=row["missing_reason_name"])
    terminology_term_idx = row[TERMINOLOGY_TERM_VALUE_COLUMN]
    if terminology_term_idx is not None:
        return TerminologyTermRef(
            idx=terminology_term_idx,
            term_id=row["terminology_term_id"],
            label=row["terminology_term_label"],
            alternate_label=row["terminology_term_alternate_label"],
        )
    column = GLOBAL_METADATA_VALUE_COLUMN.get(data_type)
    if column is None:
        raise NotImplementedError(f"{read_label} for data_type={data_type} is not yet implemented")
    return row[column]


async def fetch_global_metadata(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    tiers: CallerMetadataTiers,
) -> dict[str, GlobalMetadataRow]:
    """Return internal_name -> GlobalMetadataRow for every globally-linked
    metadata value the entity carries that is visible at `tiers`; a hidden
    value is absent.

    Filters on global_field_idx IS NOT NULL (purely-local rows are
    excluded). Intentionally-missing entries (value_missing_reason_idx
    populated) surface as MissingReasonRef in the row's `value`;
    terminology-term entries (value_terminology_term_idx populated)
    surface as TerminologyTermRef. Both Ref kinds supersede
    data_type-driven decoding. Any other row is decoded from the value
    column its data_type maps to. Not study-scoped: the canonical global
    value persists across link retirement.
    """
    # f-string interpolation of the table identifiers is safe: all
    # (including spec fields) are frozen constants, never reached by caller input.
    # LEFT JOINs on qiita.missing_value_reason and qiita.terminology_term so a
    # missing-reason or terminology-term row's display payload comes back in one
    # round trip; rows carrying a scalar value have both join keys NULL.
    rows = await pool_or_conn.fetch(
        f"SELECT gf.internal_name, gf.display_name, gf.description, gf.data_type,"
        f" {METADATA_VALUE_COLUMNS_SELECT}, {METADATA_REF_PAYLOAD_SELECT}"
        f" FROM {visible_metadata_source(spec)}"
        f" JOIN {spec.global_field_table} gf ON gf.idx = m.global_field_idx"
        f"{METADATA_REF_JOIN_CLAUSES}"
        f" WHERE m.{spec.entity_key_column} = $4"
        f"   AND m.global_field_idx IS NOT NULL"
        f"   AND m.visible",
        *tiers.sql_args(),
        entity_idx,
    )

    # One GlobalMetadataRow per row, keyed by internal_name; the shared decoder
    # resolves the value column (Ref kinds supersede data_type).
    result: dict[str, GlobalMetadataRow] = {}
    for r in rows:
        data_type = FieldDataType(r["data_type"])
        value = _decode_metadata_value(r, data_type, read_label="global metadata read")
        result[r["internal_name"]] = GlobalMetadataRow(
            internal_name=r["internal_name"],
            display_name=r["display_name"],
            description=r["description"],
            data_type=data_type,
            value=value,
        )
    return result


async def fetch_local_metadata(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    tiers: CallerMetadataTiers,
) -> dict[str, MetadataRow]:
    """Return display_name -> MetadataRow for every purely-local metadata value
    the entity carries on study_idx that is visible at `tiers`; a hidden value
    is absent.

    Filters on global_field_idx IS NULL (globally-linked rows are excluded) and
    on the value's study_field belonging to study_idx, so the read is scoped to
    one study's local fields; display_name, description, and data_type come from
    that study_field (a purely-local field owns its own type). Intentionally-
    missing and terminology-term entries surface as MissingReasonRef /
    TerminologyTermRef; any other row is decoded from the value column its
    data_type maps to. An owner-sample-id row (where the spec has one) is a
    study-local value like any other, under the same rule.
    """
    # The study_field join scopes to one study and supplies the field's
    # display_name + data_type; the LEFT JOINs recover a missing-reason or
    # terminology-term row's display payload in one round trip.
    # m.global_field_idx IS NULL selects only purely-local values.
    rows = await pool_or_conn.fetch(
        f"SELECT sf.display_name, sf.description, sf.data_type,"
        f" {METADATA_VALUE_COLUMNS_SELECT}, {METADATA_REF_PAYLOAD_SELECT}"
        f" FROM {visible_metadata_source(spec)}"
        f" JOIN {spec.study_field_table} sf ON sf.idx = m.{spec.study_field_idx_column}"
        f"{METADATA_REF_JOIN_CLAUSES}"
        f" WHERE m.{spec.entity_key_column} = $4"
        f"   AND m.global_field_idx IS NULL"
        f"   AND sf.study_idx = $5"
        f"   AND m.visible",
        *tiers.sql_args(),
        entity_idx,
        study_idx,
    )

    # One MetadataRow per row, keyed by display_name; the shared decoder
    # resolves the value column (Ref kinds supersede data_type).
    result: dict[str, MetadataRow] = {}
    for r in rows:
        data_type = FieldDataType(r["data_type"])
        value = _decode_metadata_value(r, data_type, read_label="local metadata read")
        result[r["display_name"]] = MetadataRow(
            display_name=r["display_name"],
            description=r["description"],
            data_type=data_type,
            value=value,
        )
    return result


async def fetch_visible_metadata_last_change(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    tiers: CallerMetadataTiers,
    study_idx: int | None = None,
) -> datetime | None:
    """The latest updated_at among the entity's metadata values that a caller
    at `tiers` may read: its globally-linked values, plus its purely-local
    values on study_idx when one is given. None when there is no such value.

    A read reports this in place of the entity's own last_metadata_change_at,
    which moves on every write and so would show a caller that hidden values
    exist and when they change.
    """
    # A NULL study_idx matches no local row, leaving only the global values.
    return await pool_or_conn.fetchval(
        f"SELECT max(m.updated_at)"
        f" FROM {visible_metadata_source(spec)}"
        f" WHERE m.{spec.entity_key_column} = $4"
        f"   AND m.visible"
        f"   AND (m.global_field_idx IS NOT NULL OR m.study_idx = $5)",
        *tiers.sql_args(),
        entity_idx,
        study_idx,
    )


def require_tiers_read_every_value(tiers: CallerMetadataTiers, *, study_idx: int) -> None:
    """Raise RuntimeError unless `tiers` holds admin on study_idx, the tier at
    which every metadata value there is readable.

    An import calls this first. Creating a biosample or a prep_sample with its
    metadata requires admin on the study, so an import writes only values that
    its caller can read, including those that it writes without a tier check.
    Tiers below admin here mean that the calling code skipped the gate that its
    route applies, which is a defect rather than a refusal.
    """
    held = tiers.tier_on(study_idx)
    if held is not Tier.ADMIN:
        raise RuntimeError(
            f"an import needs {Tier.ADMIN.value!r} on study {study_idx};"
            f" the tiers given hold {held.value!r} there"
        )


async def fetch_hidden_metadata_idxs(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    tiers: CallerMetadataTiers,
    metadata_idxs: Sequence[int],
) -> set[int]:
    """The members of metadata_idxs that a caller at `tiers` may not read.

    An idx naming no row is reported too, so a value deleted since its idx was
    taken counts as hidden rather than as readable.
    """
    if not metadata_idxs:
        return set()
    rows = await conn.fetch(
        f"SELECT m.idx FROM {visible_metadata_source(spec)}"
        f" WHERE m.idx = ANY($4::bigint[]) AND m.visible",
        *tiers.sql_args(),
        list(metadata_idxs),
    )
    return set(metadata_idxs) - {row["idx"] for row in rows}


# ---------------------------------------------------------------------------
# Metadata slot-collision exception family
# ---------------------------------------------------------------------------
#
# SlotOccupiedError is a plain Exception, not an
# asyncpg.UniqueViolationError subclass: it is raised only after the
# triggering UniqueViolationError has been caught and the slot occupant
# diagnosed, so it carries diagnostic payload rather than raw Postgres
# attributes. Both globally-linked and purely-local writes raise from
# this hierarchy; global_field_idx is non-None for the global-path
# discriminator and None for the local path.
# ---------------------------------------------------------------------------


class SlotOccupiedError(Exception):
    """Base class: a *_metadata write failed because the entity already has
    a row for the same field. global_field_idx is non-None when the slot
    was rejected by the cross-study partial unique index; None when it was
    rejected by the per-field unique constraint on a purely-local field.
    The concrete subclass names which sub-case applies; subclass bodies
    are empty by design — the discriminator is the type. For local-path
    writes attempted_study_idx and contributing_study_idx are equal by
    construction, so the *DifferentStudy leaves are unreachable.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        entity_idx: int,
        display_name: str,
        study_field_idx: int,
        attempted_study_idx: int,
        contributing_study_idx: int,
        attempted_value: SampleMetadataValue,
        data_type: FieldDataType,
        existing_metadata_idx: int,
        # int arm is the terminology_term.idx FK (read from the typed value
        # column of a TERMINOLOGY-typed row); the scalar arms cover
        # str/Decimal/date/bool.
        existing_value: str | Decimal | date | bool | int | None,
        existing_missing_reason_idx: int | None,
        global_field_idx: int | None = None,
    ) -> None:
        self.entity_kind = entity_kind
        self.entity_idx = entity_idx
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        self.attempted_study_idx = attempted_study_idx
        self.contributing_study_idx = contributing_study_idx
        self.attempted_value = attempted_value
        self.data_type = data_type
        self.existing_metadata_idx = existing_metadata_idx
        self.existing_value = existing_value
        self.existing_missing_reason_idx = existing_missing_reason_idx
        self.global_field_idx = global_field_idx
        # Lead with the caller-facing display_name; idxs follow as
        # parenthetical operator context. The slot identifier varies by
        # path: the global path is keyed by global_field_idx, the local
        # path by the entity-scoped study_field_idx.
        slot_id = (
            f"global_field_idx={global_field_idx}"
            if global_field_idx is not None
            else f"{entity_kind}_study_field_idx={study_field_idx}"
        )
        super().__init__(
            f"{entity_kind}_metadata slot for {display_name!r}"
            f" ({entity_kind}_idx={entity_idx}, {slot_id})"
            f" is already occupied by"
            f" {entity_kind}_metadata_idx={existing_metadata_idx}"
        )


class DuplicateValueSameStudyError(SlotOccupiedError):
    """Existing row's value equals the attempted value; the caller's study is
    the contributing study. Idempotent confirm — no write was performed."""


class ConflictingValueSameStudyError(SlotOccupiedError):
    """Existing row's value differs from the attempted value; the caller's
    study is the contributing study. The caller asked to INSERT but a row
    already exists; correction requires an explicit PATCH or DELETE+INSERT."""


class DuplicateValueDifferentStudyError(SlotOccupiedError):
    """Existing row's value equals the attempted value; another study
    contributed it. The desired global state already exists — but the
    caller's study does not own the row. Unreachable from the local
    write path (single-study by construction)."""


class ConflictingValueDifferentStudyError(SlotOccupiedError):
    """Existing row's value differs from the attempted value; another study
    contributed it. The real cross-study conflict — the global field's
    canonical value is in dispute. Unreachable from the local write
    path (single-study by construction)."""


class SlotOccupiedByMissingReasonError(SlotOccupiedError):
    """The slot holds a row recorded as intentionally missing
    (value_missing_reason_idx populated); the caller attempted to write
    something other than a missing-reason marker (a typed value or a
    terminology term). The missing-reason row must be deleted before a
    non-missing value can be written."""


class SlotOccupiedByTypedValueError(SlotOccupiedError):
    """The slot holds a typed value (incl. a terminology-term idx); the
    caller attempted to record an intentionally-missing marker. The
    typed row must be deleted before a missing-reason can be written."""


# ---------------------------------------------------------------------------
# Diagnostic helpers (private)
# ---------------------------------------------------------------------------


def _resolve_typed_value_column(data_type: FieldDataType) -> str:
    """Map data_type to the qiita.*_metadata.value_* column holding its typed
    value, via GLOBAL_METADATA_VALUE_COLUMN. Raises NotImplementedError for a
    data_type absent from the mapping, which has no column to read or write.
    """
    column = GLOBAL_METADATA_VALUE_COLUMN.get(data_type)
    if column is None:
        raise NotImplementedError(
            f"metadata value column for data_type={data_type} is not yet implemented"
        )
    return column


def _resolve_value_column_and_bind(
    value: SampleMetadataValue, data_type: FieldDataType
) -> tuple[str, int | str | Decimal | date | bool]:
    """Resolve the value_* column and the parameter to bind for one metadata
    value. A resolved Ref (missing-reason or terminology-term) names its own
    target column and binds its idx; a bare typed value takes the column its
    data_type maps to and binds the value itself. A data_type absent from the
    map raises NotImplementedError via _resolve_typed_value_column.
    """
    if isinstance(value, (MissingReasonRef, TerminologyTermRef)):
        return value.value_column, value.idx
    return _resolve_typed_value_column(data_type), value


def _compare_slot_occupant(
    value_column: str,
    existing_row: Mapping[str, object],
    attempted_value: SampleMetadataValue,
) -> SlotCompareResult:
    """Classify the existing slot occupant vs the attempted write.

    - "same" / "different" — both sides typed (incl. terminology-term-idx
      equality), or both missing-reason; discriminator is value equality
      (scalar equality, terminology-term idx equality, or missing-reason
      idx equality). A NUMERIC slot is the exception: it discriminates on
      the stored representation, so a rewrite differing only in scale is
      "different".
    - "occupied_by_missing" — slot holds missing-reason; attempted is typed
      or terminology-term.
    - "occupied_by_typed" — slot holds typed (incl. terminology-term);
      attempted is missing-reason.

    The cross-kind cases trump same/different because no typed value can
    be compared across kinds.
    """
    existing_missing_reason_idx = existing_row[MISSING_REASON_VALUE_COLUMN]
    attempted_is_missing = isinstance(attempted_value, MissingReasonRef)
    # Terminology-term writes carry a Ref, not the raw idx; extract the
    # idx so the typed-vs-typed equality below compares int-to-int.
    attempted_comparable = (
        attempted_value.idx if isinstance(attempted_value, TerminologyTermRef) else attempted_value
    )

    # Existing-missing slot: both sides may agree on missing kind, or the
    # caller attempted a non-missing write against a missing slot.
    if existing_missing_reason_idx is not None:
        if attempted_is_missing:
            return "same" if existing_missing_reason_idx == attempted_value.idx else "different"
        return "occupied_by_missing"

    # Existing-typed slot (incl. terminology-term-idx): a missing-reason
    # attempt cannot compare against a typed value, so it is the symmetric
    # twin of the case above.
    if attempted_is_missing:
        return "occupied_by_typed"

    # Both sides typed (or both terminology-term-idx). A NUMERIC slot
    # discriminates on the stored representation: scale carries measurement
    # precision, so a 5.0-over-5 rewrite is a real change that numeric equality
    # would call identical. Both sides already hold the stored form, which also
    # makes NaN compare equal to NaN as the database does. Every other type has
    # one representation per value, so equality is the whole story.
    existing_comparable = existing_row[value_column]
    if isinstance(attempted_comparable, Decimal):
        stored_matches = _pg_numeric_text(existing_comparable) == _pg_numeric_text(
            attempted_comparable
        )
    else:
        stored_matches = existing_comparable == attempted_comparable
    return "same" if stored_matches else "different"


async def _fetch_slot_occupant(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    global_field_idx: int | None = None,
    study_field_idx: int | None = None,
    missing_ok: bool = False,
) -> Mapping[str, object] | None:
    """Read the existing row occupying the metadata slot rejected by the
    unique constraint, joined to its source study_field to recover the
    contributing study and that field's own idx. Exactly one of
    global_field_idx / study_field_idx must be passed: the non-None one
    selects the WHERE column (the global partial-unique-index path filters
    by m.global_field_idx; the per-field unique-constraint path filters by
    m.{study_field_idx_column}) and the slot identifier embedded in any
    TransientWriteRaceError raised when the occupant has been concurrently
    deleted. Returns every value column, so the caller can diagnose the
    occupant whatever its data_type.
    """
    # XOR check: exactly one of the two idx kwargs must be passed.
    if (global_field_idx is None) == (study_field_idx is None):
        raise ValueError("exactly one of global_field_idx / study_field_idx must be passed")

    # The non-None idx selects both the WHERE column and the slot label
    # used in any TransientWriteRaceError raised below.
    if global_field_idx is not None:
        filter_column = "global_field_idx"
        slot_value: int = global_field_idx
    else:
        filter_column = spec.study_field_idx_column
        slot_value = study_field_idx  # type: ignore[assignment]

    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants and filter_column is a closed in-code choice,
    # never reached by caller input.
    sql = (
        f"SELECT m.idx AS existing_metadata_idx,"
        f" {METADATA_VALUE_COLUMNS_SELECT},"
        f" f.study_idx AS contributing_study_idx,"
        f" f.idx AS contributing_study_field_idx,"
        f" f.unique_in_study"
        f" FROM {spec.metadata_table} m"
        f" JOIN {spec.study_field_table} f"
        f" ON f.idx = m.{spec.study_field_idx_column}"
        f" WHERE m.{spec.entity_key_column} = $1"
        f" AND m.{filter_column} = $2"
    )
    row = await conn.fetchrow(sql, entity_idx, slot_value)
    if row is None:
        # An empty slot means one of two things, and only the caller knows
        # which. Under missing_ok it is expected: the rejection came from a
        # rule about the value rather than about the slot, so the caller's own
        # slot was never occupied and None is the answer. Otherwise the slot
        # index itself rejected the INSERT, so the occupant existed moments ago
        # and a concurrent transaction deleted-and-committed it in the window
        # between the savepoint rollback and this read — a benign lost race,
        # not schema corruption, so signal a retry rather than masquerading it
        # as an invariant violation.
        if missing_ok:
            return None
        raise TransientWriteRaceError(
            row_label=f"{spec.entity_kind}_metadata",
            slot_summary=(f"{spec.entity_kind}_idx={entity_idx}, {filter_column}={slot_value}"),
        )
    return row


def _diagnose_slot_occupant(
    data_type: FieldDataType,
    existing_row: Mapping[str, object],
    attempted_value: SampleMetadataValue,
) -> tuple[SlotCompareResult, str | Decimal | date | bool | int | None, int | None]:
    """Resolve the typed value column, classify the slot occupant vs the
    attempted write, and extract the existing typed value (or None when
    the slot holds a missing reason). Returns (compare_result,
    existing_value, existing_missing_reason_idx). For a terminology-typed
    field the existing_value is the int FK to qiita.terminology_term.
    """
    # Resolve the value_* column once; reused for the typed compare and
    # the existing-value extraction below.
    existing_value_column = _resolve_typed_value_column(data_type)
    compare_result = _compare_slot_occupant(existing_value_column, existing_row, attempted_value)

    # Typed slot surfaces the typed column; missing-reason slot has no
    # typed value (None).
    missing_reason_idx = existing_row[MISSING_REASON_VALUE_COLUMN]
    existing_value = None if missing_reason_idx is not None else existing_row[existing_value_column]
    return compare_result, existing_value, missing_reason_idx


def _make_collision_error(
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    display_name: str,
    study_field_idx: int,
    attempted_study_idx: int,
    attempted_value: SampleMetadataValue,
    data_type: FieldDataType,
    compare_result: SlotCompareResult,
    existing_metadata_idx: int,
    existing_value: str | Decimal | date | bool | int | None,
    existing_missing_reason_idx: int | None,
    contributing_study_idx: int,
    global_field_idx: int | None = None,
) -> SlotOccupiedError:
    """Pick the right SlotOccupiedError subclass from an already-computed slot
    diagnosis and the attempted write's identity. global_field_idx
    discriminates global-path (non-None) vs local-path (None) callers; on the
    local path contributing_study_idx equals attempted_study_idx by
    construction, so only the same-study leaves are reachable there.

    Caller is expected to `raise` the returned instance; this function
    does not raise itself so the call site stays readable.
    """
    same_study = contributing_study_idx == attempted_study_idx

    # Common kwargs for whichever subclass fires.
    kwargs = {
        "entity_kind": spec.entity_kind,
        "entity_idx": entity_idx,
        "display_name": display_name,
        "study_field_idx": study_field_idx,
        "attempted_study_idx": attempted_study_idx,
        "contributing_study_idx": contributing_study_idx,
        "attempted_value": attempted_value,
        "data_type": data_type,
        "existing_metadata_idx": existing_metadata_idx,
        "existing_value": existing_value,
        "existing_missing_reason_idx": existing_missing_reason_idx,
        "global_field_idx": global_field_idx,
    }

    # Cross-kind cases trump the same/different axis (no comparable values).
    if compare_result == "occupied_by_missing":
        return SlotOccupiedByMissingReasonError(**kwargs)
    if compare_result == "occupied_by_typed":
        return SlotOccupiedByTypedValueError(**kwargs)
    if same_study and compare_result == "same":
        return DuplicateValueSameStudyError(**kwargs)
    if same_study and compare_result == "different":
        return ConflictingValueSameStudyError(**kwargs)
    if compare_result == "same":
        return DuplicateValueDifferentStudyError(**kwargs)
    return ConflictingValueDifferentStudyError(**kwargs)


async def _refetch_conflicting_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
) -> asyncpg.Record:
    """Re-read the *_study_field row at (study_idx, display_name) whose presence
    made an ON CONFLICT DO NOTHING insert return nothing, in the shape every
    study-field read returns.

    Raises TransientWriteRaceError when the row is already gone: a concurrent
    transaction deleted-and-committed it between the conflict and this read, so
    the slot is free again — a benign lost race, not schema corruption. That
    miss-is-an-error contract is what separates this from fetch_study_field,
    which reports an absent row as None.
    """
    sql = f"{_study_field_read_sql(spec)} WHERE sf.study_idx = $1 AND sf.display_name = $2"
    row = await conn.fetchrow(sql, study_idx, display_name)
    if row is None:
        raise TransientWriteRaceError(
            row_label=f"{spec.entity_kind}_study_field",
            slot_summary=_study_field_location(study_idx, display_name),
        )
    return row


async def _get_or_create_globally_linked_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    global_field_idx: int,
    display_name: str,
    created_by_idx: int,
    description: str | None = None,
) -> tuple[int, bool]:
    """Find a {entity}_study_field linked to global_field_idx; create on miss.

    Returns (idx, created). created is True when this call inserted the row;
    False on the lookup fallback. A created row populates the global FK
    column and leaves the inheritance columns NULL per the
    *_study_field_inheritance_consistent CHECK.

    Resolution keys on (study_idx, display_name), not on global_field_idx: a
    new display_name bound to an already-linked global field mints an
    additional study-local field for that global rather than reusing the
    existing one. This multi-field-per-global aliasing capability within
    a single study is intentional; see docs/architecture/data-model.md.

    Raises StudyFieldConflictError when an existing row at
    (study_idx, display_name) is purely-local or bound to a different
    global field — silently reusing it would attach the value to the wrong
    field. Race-free under READ COMMITTED via INSERT ... ON CONFLICT DO
    NOTHING + fallback SELECT.
    """
    # Both branches must observe the same snapshot; require a wrapping
    # transaction so the INSERT and the fallback SELECT cannot straddle
    # an implicit-commit boundary.
    require_transaction(conn)

    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    fk_column = spec.study_field_global_fk_column

    # Create branch — globally-linked row leaves the inherited columns NULL.
    # ON CONFLICT DO NOTHING absorbs the unique-constraint hit so the
    # concurrent loser of the race does not raise.
    idx = await conn.fetchval(
        f"INSERT INTO {spec.study_field_table} ("
        f"    study_idx, {fk_column},"
        f"    display_name, description, created_by_idx"
        f") VALUES ($1, $2, $3, $4, $5)"
        f" ON CONFLICT (study_idx, display_name) DO NOTHING"
        f" RETURNING idx",
        study_idx,
        global_field_idx,
        display_name,
        description,
        created_by_idx,
    )
    if idx is not None:
        return idx, True

    # Fallback branch — existing row at (study_idx, display_name). Verify
    # its global link matches what the caller asked for; otherwise the row
    # is bound to a different global field (or none) and reusing it would
    # attach the value to the wrong field.
    row = await _refetch_conflicting_study_field(
        conn, spec=spec, study_idx=study_idx, display_name=display_name
    )
    found_global_field_idx = row[spec.study_field_global_fk_column]
    if found_global_field_idx != global_field_idx:
        raise StudyFieldConflictError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
            expected_global_field_idx=global_field_idx,
            found_global_field_idx=found_global_field_idx,
        )
    return row["idx"], False


async def _insert_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_field_idx: int,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    created_by_idx: int,
) -> int:
    """Insert one metadata row into spec.metadata_table and return its idx.

    Populates exactly one value column: the typed value column for a bare
    typed value (via GLOBAL_METADATA_VALUE_COLUMN), value_missing_reason_idx
    for a MissingReasonRef, or value_terminology_term_idx for a
    TerminologyTermRef. global_field_idx is populated by trigger from the
    source field row.
    """
    # Resolve which value column to populate and what to bind into it; the
    # shared resolver handles the Ref-vs-typed dispatch and the closed-set guard.
    value_column, bound_value = _resolve_value_column_and_bind(value, data_type)

    # f-string interpolation of identifiers is safe: spec fields and
    # GLOBAL_METADATA_VALUE_COLUMN values are frozen module-level
    # constants, never reached by caller input.
    return await conn.fetchval(
        f"INSERT INTO {spec.metadata_table} ("
        f"    {spec.entity_key_column}, {spec.study_field_idx_column},"
        f"    {value_column}, created_by_idx"
        f") VALUES ($1, $2, $3, $4)"
        f" RETURNING idx",
        entity_idx,
        study_field_idx,
        bound_value,
        created_by_idx,
    )


async def _update_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    metadata_idx: int,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    existing_value_column: str,
) -> None:
    """Overwrite the value of an existing metadata row in place.

    existing_value_column is the value_* column the row currently populates
    (the caller derives it from the occupant diagnosis). The new value's
    target column is resolved from `value`; when it differs from the existing
    one the old column is set NULL in the same statement so the
    exactly-one-value CHECK still holds across a kind change (missing↔typed).
    The (entity, study_field) key columns are immutable and untouched.
    Raises TransientWriteRaceError if no row matched — a concurrent delete
    removed the occupant between the diagnostic read and this overwrite.
    """
    new_column, bound_value = _resolve_value_column_and_bind(value, data_type)

    # Same kind: overwrite the one column. Kind change: clear the old column
    # and set the new one so exactly one value column stays populated.
    if new_column == existing_value_column:
        set_clause = f"{new_column} = $1"
    else:
        set_clause = f"{existing_value_column} = NULL, {new_column} = $1"

    updated_idx = await conn.fetchval(
        f"UPDATE {spec.metadata_table} SET {set_clause} WHERE idx = $2 RETURNING idx",
        bound_value,
        metadata_idx,
    )
    if updated_idx is None:
        raise TransientWriteRaceError(
            row_label=f"{spec.entity_kind}_metadata",
            slot_summary=f"{spec.entity_kind}_metadata_idx={metadata_idx}",
        )


def _raise_for_unique_in_study_violation(
    exc: asyncpg.PostgresError,
    *,
    spec: EntityMetadataSpec,
    display_name: str,
    study_field_idx: int,
    attempted_value: SampleMetadataValue,
) -> None:
    """Translate a study-local uniqueness rejection into its typed error.

    Returns without raising when the rejection is neither uniqueness rule,
    leaving the caller to decide what the exception means.
    """
    violation = classify_unique_in_study_violation(exc, spec=spec)
    if violation is UniqueInStudyViolation.DUPLICATE_VALUE:
        raise StudyUniqueValueConflictError(
            entity_kind=spec.entity_kind,
            display_name=display_name,
            study_field_idx=study_field_idx,
            attempted_value=attempted_value,
        ) from exc
    if violation is UniqueInStudyViolation.MISSING_VALUE_MARKER:
        raise MissingValueOnUniqueFieldError(
            entity_kind=spec.entity_kind,
            display_name=display_name,
            study_field_idx=study_field_idx,
        ) from exc


async def _insert_metadata_or_diagnose(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    study_field_idx: int | None = None,
    study_field_created: bool = False,
    display_name: str,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    caller_idx: int,
    global_field_idx: int | None = None,
    on_conflict: MetadataConflictMode = "raise",
) -> SampleMetadataWriteResult:
    """Insert one metadata row inside a SAVEPOINT. On the collision-diagnostic
    unique violation, diagnose the slot occupant, then either overwrite it
    (on_conflict="upsert", when the caller's study is the slot's contributing
    study) or raise the typed SlotOccupiedError subclass (on_conflict="raise",
    or a foreign contributing study even under upsert). The nested transaction
    isolates the INSERT so the caller's outer transaction survives to run the
    diagnostic SELECT and any overwrite. global_field_idx discriminates the two
    write paths: non-None routes the diagnostic constraint and the slot lookup
    through the cross-study partial index and mints the globally-linked
    study_field here; None routes through the per-field constraint and requires
    study_field_idx, the row the caller already resolved. Returns
    SampleMetadataWriteResult carrying the outcome: INSERTED on a clean insert,
    UPDATED on an upsert overwrite, UNCHANGED when the same-study slot already
    held exactly this value (no write performed). Every collision result names
    the study_field the value is attached to, which on the global path may be a
    different alias of that global field than the caller keyed on.

    A foreign study's value is never overwritten: its cross-study conflict
    raises even under upsert, so one study cannot claim or clobber another's
    contribution to a global field.
    """
    # global_field_idx selects the path: the slot lookup key follows from it,
    # as does which unique violation(s) route into diagnosis.
    if global_field_idx is not None:
        slot_kwargs: dict[str, int] = {"global_field_idx": global_field_idx}
        # The global path's diagnostic trigger is the cross-study slot index.
        # Re-writing through the *same* study_field (same display_name) instead
        # trips the per-field constraint; under upsert that must also route
        # into diagnosis so the caller's own value is overwritten, but under
        # raise it stays a raw propagation.
        diagnostic_constraint_names = {spec.global_field_unique_index_name}
        if on_conflict == "upsert":
            diagnostic_constraint_names.add(spec.local_unique_per_field_index_name)
    else:
        slot_kwargs = {"study_field_idx": study_field_idx}
        diagnostic_constraint_names = {spec.local_unique_per_field_index_name}

    # Bound before the try: the except arms name it, and on the global path the
    # mint inside the try can itself raise before the assignment is reached.
    target_field_idx = study_field_idx

    # Typed INSERT inside a SAVEPOINT so a unique violation rolls back only the
    # nested savepoint, leaving the caller's outer transaction alive to
    # diagnose and (under upsert) overwrite the occupant below.
    try:
        async with conn.transaction():
            # The global path mints its study_field here, inside the savepoint:
            # the mint resolves on display_name while the slot is keyed on the
            # global field, so a mint that turns out to be unnecessary rolls
            # back with the rejected INSERT below instead of surviving as a
            # value-less alias. The purely-local path arrives with the row it
            # already resolved, which is itself the slot.
            if global_field_idx is not None:
                (
                    target_field_idx,
                    study_field_created,
                ) = await _get_or_create_globally_linked_study_field(
                    conn,
                    spec=spec,
                    study_idx=study_idx,
                    global_field_idx=global_field_idx,
                    display_name=display_name,
                    created_by_idx=caller_idx,
                )
            elif study_field_idx is None:
                raise ValueError("study_field_idx is required when global_field_idx is None")
            else:
                target_field_idx = study_field_idx

            metadata_idx = await _insert_metadata(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_field_idx=target_field_idx,
                data_type=data_type,
                value=value,
                created_by_idx=caller_idx,
            )
        return SampleMetadataWriteResult(
            metadata_idx=metadata_idx,
            study_field_idx=target_field_idx,
            study_field_created=study_field_created,
            outcome=FieldWriteOutcome.INSERTED,
        )
    except asyncpg.UniqueViolationError as exc:
        # One INSERT can break the slot index and a study-local uniqueness
        # index at once -- re-sending the value the caller's own row already
        # holds breaks both -- and PostgreSQL reports only one of them, in an
        # order it does not promise (index OID order, an artifact of the order
        # the indexes were created in). So the reported name is not read as
        # proof of what happened: both families fall through to the diagnosis
        # below, which reads the slot and answers from what is actually there.
        # The global path is unaffected either way, a globally-linked field
        # being pinned to unique_in_study = false by its inheritance CHECK.
        unique_in_study_rejected = classify_unique_in_study_violation(exc, spec=spec) is not None
        if not unique_in_study_rejected and exc.constraint_name not in diagnostic_constraint_names:
            # Neither family: the caller's problem, propagating unchanged.
            raise
        insert_violation = exc
    except asyncpg.CheckViolationError as exc:
        # No ambiguity to resolve here: a CHECK is evaluated ahead of index
        # insertion, so nothing else got the chance to reject as well.
        _raise_for_unique_in_study_violation(
            exc,
            spec=spec,
            display_name=display_name,
            study_field_idx=target_field_idx,
            attempted_value=value,
        )
        raise

    # Diagnose the occupant once; both the upsert decision and any raised error
    # read from this single diagnosis. Reached only via the controlled path
    # above; the outer transaction is alive because the savepoint rolled back.
    existing_row = await _fetch_slot_occupant(
        conn,
        spec=spec,
        entity_idx=entity_idx,
        missing_ok=unique_in_study_rejected,
        **slot_kwargs,
    )
    if existing_row is None:
        # Nothing in the caller's own slot, so the rejection was about the
        # value rather than the slot: another entity in the study holds it.
        _raise_for_unique_in_study_violation(
            insert_violation,
            spec=spec,
            display_name=display_name,
            study_field_idx=target_field_idx,
            attempted_value=value,
        )
        raise insert_violation
    compare_result, existing_value, existing_missing_reason_idx = _diagnose_slot_occupant(
        data_type, existing_row, value
    )
    contributing_study_idx = existing_row["contributing_study_idx"]
    existing_metadata_idx = existing_row["existing_metadata_idx"]
    # The value is attached to the occupant's own study_field, which the global
    # path's mint has just rolled back past: report that row, never "created".
    occupant_field_idx = existing_row["contributing_study_field_idx"]

    # Upsert overwrites only the caller's own study's value; a foreign study's
    # value falls through to the raised cross-study conflict below.
    if on_conflict == "upsert" and contributing_study_idx == study_idx:
        if compare_result == "same":
            # Slot already holds exactly this value — no write; report untouched.
            return SampleMetadataWriteResult(
                metadata_idx=existing_metadata_idx,
                study_field_idx=occupant_field_idx,
                study_field_created=False,
                outcome=FieldWriteOutcome.UNCHANGED,
            )
        # A value stored through a unique_in_study field is what identifies the
        # sample within the study, so changing it moves that identity onto
        # another row and mis-targets every write addressed by the old value.
        if existing_row["unique_in_study"]:
            raise ValueRewriteOnUniqueFieldError(
                entity_kind=spec.entity_kind,
                display_name=display_name,
                study_field_idx=occupant_field_idx,
                existing_metadata_idx=existing_metadata_idx,
                stored_value=existing_value,
                attempted_value=value,
            )

        # Different value, or a missing↔typed kind change: overwrite in place.
        # The occupant's populated column is the missing-reason column when it
        # holds a missing reason, otherwise the field's typed column.
        existing_value_column = (
            MISSING_REASON_VALUE_COLUMN
            if existing_missing_reason_idx is not None
            else _resolve_typed_value_column(data_type)
        )
        # Only a field carrying no uniqueness policy reaches here, the refusal
        # above having taken the rest, so the study-local uniqueness index has
        # nothing to say about this overwrite. The handler below stays for a
        # caller that reaches this write by some other route. The
        # no-missing-value CHECK is likewise unreachable, being evaluated ahead
        # of any index, so a missing marker always fails at the INSERT.
        try:
            await _update_metadata(
                conn,
                spec=spec,
                metadata_idx=existing_metadata_idx,
                data_type=data_type,
                value=value,
                existing_value_column=existing_value_column,
            )
        except asyncpg.UniqueViolationError as exc:
            _raise_for_unique_in_study_violation(
                exc,
                spec=spec,
                display_name=display_name,
                study_field_idx=occupant_field_idx,
                attempted_value=value,
            )
            raise
        return SampleMetadataWriteResult(
            metadata_idx=existing_metadata_idx,
            study_field_idx=occupant_field_idx,
            study_field_created=False,
            outcome=FieldWriteOutcome.UPDATED,
        )

    raise _make_collision_error(
        spec=spec,
        entity_idx=entity_idx,
        display_name=display_name,
        study_field_idx=occupant_field_idx,
        attempted_study_idx=study_idx,
        attempted_value=value,
        data_type=data_type,
        compare_result=compare_result,
        existing_metadata_idx=existing_metadata_idx,
        existing_value=existing_value,
        existing_missing_reason_idx=existing_missing_reason_idx,
        contributing_study_idx=contributing_study_idx,
        global_field_idx=global_field_idx,
    )


async def write_global_metadata_or_diagnose(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    global_field_idx: int,
    display_name: str,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    caller_idx: int,
    on_conflict: MetadataConflictMode = "raise",
) -> SampleMetadataWriteResult:
    """Write one globally-linked metadata row; on cross-study slot collision,
    diagnose the existing occupant and either overwrite it (on_conflict=
    "upsert", caller's study owns the slot) or raise a typed exception.

    Returns SampleMetadataWriteResult (carrying the write outcome) on success.
    The caller owns the outer transaction. A study_field minted for this write
    never outlives a write that does not use it: it is created inside the same
    savepoint as the INSERT, so it rolls back both on a raised exception and on
    an upsert that resolves to a value held through another alias of the same
    global field. UniqueViolations whose constraint_name is NOT
    spec.global_field_unique_index_name propagate unchanged.
    StudyFieldConflictError and TransientWriteRaceError also propagate. Under
    upsert a foreign study's value still raises rather than being overwritten.
    """
    # Fail-fast: the caller must own the transaction so the whole write, mint
    # included, rolls back atomically.
    require_transaction(conn)

    # The study_field bound to global_field_idx is resolved (and minted on
    # first use) inside the insert-and-diagnose savepoint.
    return await _insert_metadata_or_diagnose(
        conn,
        spec=spec,
        entity_idx=entity_idx,
        study_idx=study_idx,
        display_name=display_name,
        data_type=data_type,
        value=value,
        caller_idx=caller_idx,
        global_field_idx=global_field_idx,
        on_conflict=on_conflict,
    )


class LocalWriteOnGloballyLinkedFieldError(Exception):
    """Raised when a local-only write resolves a {entity_kind}_study_field
    at (study_idx, display_name) that is currently bound to a global field.
    Writing through it would let the value compete in the cross-study
    global slot, which is the opposite of local-only intent.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        study_idx: int,
        display_name: str,
        study_field_idx: int,
        found_global_field_idx: int,
    ) -> None:
        self.entity_kind = entity_kind
        self.study_idx = study_idx
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        self.found_global_field_idx = found_global_field_idx
        super().__init__(
            f"{entity_kind}_study_field at study_idx={study_idx},"
            f" display_name={display_name!r} is bound to global field"
            f" {found_global_field_idx}; cannot write a local-only value"
            f" through it"
        )


# ---------------------------------------------------------------------------
# Local study-field upsert (private)
# ---------------------------------------------------------------------------


async def _get_or_create_local_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    created_by_idx: int,
    description: str | None = None,
    data_type: FieldDataType = FieldDataType.TEXT,
    required: bool = False,
    terminology_idx: int | None = None,
    tier_override: Tier | None = None,
    unique_in_study: bool = False,
) -> tuple[int, bool, asyncpg.Record]:
    """Find a {entity}_study_field by (study_idx, display_name); create
    purely-local on miss.

    Returns (idx, created, row). created is True on the insert branch (always
    purely-local). row is the resolved definition in the shape every
    study-field read returns, identical whichever branch produced it, so a
    caller can judge what it got — whether the row is globally linked, what
    type it carries, what policies it declares — rather than being told only
    what this call asked for. A caller needing strict local-only semantics
    rejects a linked resolution by reading the global FK off it. Race-free
    under READ COMMITTED via INSERT ... ON CONFLICT DO NOTHING + fallback
    SELECT.
    """
    # Both branches must observe the same snapshot; require a wrapping
    # transaction so the INSERT and the fallback SELECT cannot straddle
    # an implicit-commit boundary.
    require_transaction(conn)

    # Create branch — purely-local row, FK column left NULL. ON CONFLICT
    # DO NOTHING absorbs the unique-constraint hit so the concurrent loser
    # of the race does not raise. f-string interpolation of identifiers is
    # safe: spec fields are frozen module-level constants, never reached by
    # caller input.
    created_row = await conn.fetchrow(
        f"INSERT INTO {spec.study_field_table} ("
        f"    study_idx, display_name, description,"
        f"    data_type, required, terminology_idx, tier_override,"
        f"    unique_in_study, created_by_idx"
        f") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
        f" ON CONFLICT (study_idx, display_name) DO NOTHING"
        f" RETURNING {', '.join(_study_field_output_columns(spec))}",
        study_idx,
        display_name,
        description,
        data_type,
        required,
        terminology_idx,
        tier_override,
        unique_in_study,
        created_by_idx,
    )
    if created_row is not None:
        # Create branch — the row is purely-local by construction, so the
        # values RETURNING gives are already the effective ones and need none
        # of the resolution a read performs.
        return created_row["idx"], True, created_row

    # Lookup branch — fallback fires only on conflict; takes a fresh
    # snapshot under READ COMMITTED so it sees the row the concurrent
    # winner committed. The whole resolved row travels back so a caller can
    # judge the definition it got, rather than only the link it carries.
    row = await _refetch_conflicting_study_field(
        conn, spec=spec, study_idx=study_idx, display_name=display_name
    )
    return row["idx"], False, row


def _study_field_output_columns(spec: EntityMetadataSpec) -> tuple[str, ...]:
    """The column names every {entity}_study_field row arrives under, in order.

    One list drives two renderings: a read SELECTs them from the study-field
    table, COALESCEing the inherited ones against the linked global field, and
    a create RETURNINGs them straight off the new row. Both must produce the
    same keys, so a column added here reaches both.
    """
    return (
        "idx",
        "study_idx",
        spec.study_field_global_fk_column,
        "display_name",
        "description",
        "data_type",
        "required",
        "terminology_idx",
        "tier_override",
        "unique_in_study",
        "created_by_idx",
        "created_at",
        "updated_at",
    )


def _study_field_read_sql(spec: EntityMetadataSpec) -> str:
    """Compose the SELECT/FROM/JOIN prefix every {entity}_study_field read shares,
    for the caller to append its own WHERE to.

    A globally-linked row leaves data_type / required / terminology_idx NULL
    (they live on the global-field row), so the read LEFT JOINs the global field
    and COALESCEs those three into their effective values. tier_override has no
    global counterpart (the global row carries default_tier, a distinct concept),
    so it comes through as stored (NULL on a linked row). The global FK column
    keeps its entity-specific name (spec.study_field_global_fk_column);
    the row's own idx comes through as `idx`.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    fk_column = spec.study_field_global_fk_column
    selected = ", ".join(
        f"COALESCE(sf.{col}, gf.{col}) AS {col}"
        if col in _STUDY_FIELD_INHERITED_COLUMNS
        else f"sf.{col}"
        for col in _study_field_output_columns(spec)
    )
    return (
        f"SELECT {selected}"
        f" FROM {spec.study_field_table} sf"
        f" LEFT JOIN {spec.global_field_table} gf"
        f"     ON gf.idx = sf.{fk_column}"
    )


async def fetch_study_field_tier(
    conn: asyncpg.Connection, *, spec: EntityMetadataSpec, study_field_idx: int
) -> Tier:
    """The tier a {entity}_study_field requires before any field exception,
    as `qiita.metadata_field_tier` computes it. Raises LookupError when the row
    does not exist.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    tier = await conn.fetchval(
        f"SELECT qiita.metadata_field_tier(gf.default_tier, sf.tier_override, s.default_tier)"
        f"  FROM {spec.study_field_table} sf"
        f"  JOIN qiita.study s ON s.idx = sf.study_idx"
        f"  LEFT JOIN {spec.global_field_table} gf"
        f"         ON gf.idx = sf.{spec.study_field_global_fk_column}"
        f" WHERE sf.idx = $1",
        study_field_idx,
    )
    if tier is None:
        raise LookupError(f"{spec.study_field_table} row {study_field_idx} does not exist")
    return Tier(tier)


# ---------------------------------------------------------------------------
# Field exceptions
# ---------------------------------------------------------------------------


@dataclass(frozen=True, kw_only=True)
class FieldExceptionSlot:
    """The (entity, field) that one field exception keys on.

    A field linked to a global field keys on global_field_idx, so the exception
    follows the value into every study that links the global field; a
    purely-local field keys on its study_field_idx. Exactly one is set, as the
    exception table's CHECK requires.
    """

    entity_idx: int
    global_field_idx: int | None
    study_field_idx: int | None

    def __post_init__(self) -> None:
        if (self.global_field_idx is None) == (self.study_field_idx is None):
            raise ValueError(
                "a field exception keys on exactly one of global_field_idx and"
                f" study_field_idx; got {self.global_field_idx!r} and {self.study_field_idx!r}"
            )

    @property
    def keyed_on(self) -> MetadataFieldScope:
        return derive_metadata_field_scope(self.global_field_idx)

    def key_column(self, spec: EntityMetadataSpec) -> tuple[str, int]:
        """The exception table's key column for this slot, and its value."""
        if self.global_field_idx is not None:
            return "global_field_idx", self.global_field_idx
        if self.study_field_idx is not None:
            return spec.study_field_idx_column, self.study_field_idx
        raise RuntimeError("FieldExceptionSlot holds no key, which __post_init__ refuses")


_FIELD_EXCEPTION_COLUMNS = (
    "tier_override, reason, created_by_idx, updated_by_idx, created_at, updated_at"
)


async def fetch_field_exception(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    slot: FieldExceptionSlot,
    for_update: bool = False,
) -> asyncpg.Record | None:
    """Return the exception on slot, or None. for_update locks it to commit."""
    column, key = slot.key_column(spec)
    lock = " FOR UPDATE" if for_update else ""
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await conn.fetchrow(
        f"SELECT {_FIELD_EXCEPTION_COLUMNS} FROM {spec.field_exception_table}"
        f" WHERE {spec.entity_key_column} = $1 AND {column} = $2{lock}",
        slot.entity_idx,
        key,
    )


async def insert_field_exception(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    slot: FieldExceptionSlot,
    tier_override: Tier,
    reason: str,
    created_by_idx: int,
) -> asyncpg.Record | None:
    """Insert the exception on slot and return it, or None when the slot already
    holds one, which this never replaces.

    A study field that declares unique_in_study refuses the row: the database
    raises check_violation naming `spec.exception_on_unique_field_constraint`.
    """
    column, _ = slot.key_column(spec)
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input. The conflict target
    # names the slot's own partial unique index, so no other constraint is
    # answered as "already set".
    return await conn.fetchrow(
        f"INSERT INTO {spec.field_exception_table} ("
        f"    {spec.entity_key_column}, {spec.study_field_idx_column}, global_field_idx,"
        f"    tier_override, reason, created_by_idx, updated_by_idx"
        f") VALUES ($1, $2, $3, $4::qiita.tier, $5, $6, $6)"
        f" ON CONFLICT ({spec.entity_key_column}, {column}) WHERE {column} IS NOT NULL"
        f" DO NOTHING"
        f" RETURNING {_FIELD_EXCEPTION_COLUMNS}",
        slot.entity_idx,
        slot.study_field_idx,
        slot.global_field_idx,
        tier_override,
        reason,
        created_by_idx,
    )


async def update_field_exception(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    slot: FieldExceptionSlot,
    tier_override: Tier,
    reason: str,
    updated_by_idx: int,
) -> asyncpg.Record | None:
    """Replace the tier and reason of the exception on slot, recording who set
    them, and return it, or None when the slot holds none."""
    column, key = slot.key_column(spec)
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await conn.fetchrow(
        f"UPDATE {spec.field_exception_table}"
        f"   SET tier_override = $3::qiita.tier, reason = $4, updated_by_idx = $5"
        f" WHERE {spec.entity_key_column} = $1 AND {column} = $2"
        f" RETURNING {_FIELD_EXCEPTION_COLUMNS}",
        slot.entity_idx,
        key,
        tier_override,
        reason,
        updated_by_idx,
    )


async def delete_field_exception(
    conn: asyncpg.Connection, *, spec: EntityMetadataSpec, slot: FieldExceptionSlot
) -> bool:
    """Delete the exception on slot; return whether there was one."""
    column, key = slot.key_column(spec)
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    status = await conn.execute(
        f"DELETE FROM {spec.field_exception_table}"
        f" WHERE {spec.entity_key_column} = $1 AND {column} = $2",
        slot.entity_idx,
        key,
    )
    return status != "DELETE 0"


async def fetch_global_value_study_idx(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    global_field_idx: int,
) -> int | None:
    """The study whose field wrote entity_idx's value of global_field_idx, or
    None when no value is stored there. That study is fixed once the value is
    written: no other study may overwrite it.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await conn.fetchval(
        f"SELECT sf.study_idx FROM {spec.metadata_table} m"
        f"  JOIN {spec.study_field_table} sf ON sf.idx = m.{spec.study_field_idx_column}"
        f" WHERE m.{spec.entity_key_column} = $1 AND m.global_field_idx = $2",
        entity_idx,
        global_field_idx,
    )


async def fetch_study_field_has_exceptions(
    conn: asyncpg.Connection, *, spec: EntityMetadataSpec, study_field_idx: int
) -> bool:
    """Whether any field exception keys on this study field."""
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await conn.fetchval(
        f"SELECT EXISTS (SELECT 1 FROM {spec.field_exception_table}"
        f"  WHERE {spec.study_field_idx_column} = $1)",
        study_field_idx,
    )


async def fetch_study_field(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    idx: int,
    for_update: bool = False,
) -> asyncpg.Record | None:
    """Return one {entity}_study_field row by idx, or None on miss.

    Values inherited from a linked global field arrive already resolved. The row
    names the global FK by its entity-specific column and the row's own idx as
    `idx`. Accepts either a pool or a connection.

    for_update claims the study-field row for the rest of the caller's
    transaction, excluding another edit of it, and a delete of it, so two edits
    cannot both clear the same ETag. It deliberately does not exclude a
    concurrent metadata write through the field: why that matters is stated on
    the same lock in qiita.widen_study_field_to_text. It locks only the
    study-field row, not the joined global field, and requires a connection
    inside a transaction, which it enforces rather than assuming.
    """
    if for_update:
        # A lock taken outside a transaction is released by the autocommit that
        # ends the statement, leaving the caller unprotected and uninformed.
        require_transaction(pool_or_conn)
    lock_clause = " FOR NO KEY UPDATE OF sf" if for_update else ""
    sql = f"{_study_field_read_sql(spec)} WHERE sf.idx = $1{lock_clause}"
    row = await pool_or_conn.fetchrow(sql, idx)
    return row


async def update_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    idx: int,
    fields: dict[str, object],
) -> asyncpg.Record | None:
    """Update the named columns on one {entity}_study_field row and return the
    stored row, or None when no row matches.

    Writes through the shared update composer, then re-reads: the composer's
    RETURNING is a flat column list and cannot reproduce the join that resolves
    a linked row's inherited values, so the returned Record comes from
    fetch_study_field and carries the same shape every other read does.

    The caller owns the transaction; the write and the re-read must see one
    snapshot.
    """
    require_transaction(conn)
    written_idx = await update_row(
        conn,
        table=spec.study_field_table,
        row_idx=idx,
        fields=fields,
        allowlist=STUDY_FIELD_PATCHABLE_COLUMNS,
        returning_cols="idx",
        repo_name="update_study_field",
    )
    if written_idx is None:
        return None
    updated_row = await fetch_study_field(conn, spec=spec, idx=written_idx["idx"])
    return updated_row


async def widen_study_field_to_text(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_field_idx: int,
) -> int:
    """Declare one study-local field `text`, moving every value stored through
    it into value_text, and return how many metadata rows moved.

    Thin wrapper over qiita.widen_study_field_to_text, which owns the ordering
    the two writes require and decides for itself whether the field may be
    widened, having read the stored row under a lock. A field already declared
    text is already in the target state: nothing is written and the count is
    zero. A field whose type is not the study's to change, or whose values have
    no text form, is refused by an asyncpg.RaiseError whose DETAIL carries a
    `widen` key naming which; anything else it raises propagates unclassified.

    A move excludes concurrent metadata writers, so the caller must have bounded
    its wait for them: with lock_timeout unset the move raises
    ObjectNotInPrerequisiteStateError and writes nothing, and when the bound
    expires it raises LockNotAvailableError, likewise leaving the field as it
    was. The second is a subclass of the first, so a caller telling the two
    apart must catch it first or match on SQLSTATE. Neither the no-op nor a
    refusal takes the lock or needs the bound.

    The caller owns the transaction, and must still be in it when the returned
    count is acted on: a move holds the field row, the metadata table against
    concurrent writers, and up to two rows per value moved -- the metadata row
    and its parent sample -- all for its remainder.
    """
    require_transaction(conn)
    # The two tables bind as regclass, so a name that resolves to no table is
    # refused by the cast rather than reaching a statement.
    n_moved = await conn.fetchval(
        "SELECT qiita.widen_study_field_to_text($1::regclass, $2::regclass, $3, $4)",
        spec.study_field_table,
        spec.metadata_table,
        spec.study_field_idx_column,
        study_field_idx,
    )
    return n_moved


def classify_unique_in_study_violation(
    exc: asyncpg.PostgresError, *, spec: EntityMetadataSpec
) -> UniqueInStudyViolation | None:
    """Name which study-local uniqueness rule a database error broke, or None
    when it broke neither.

    Dispatches on the constraint name, never on message prose: these tables
    carry several unique indexes and CHECKs, and answering for the wrong one
    would name the wrong cause. Callers word their own response — the same
    constraint means "this value is taken" to a write and "this field's existing
    values are not distinct" to a policy change.
    """
    constraint_name = getattr(exc, "constraint_name", None)
    if constraint_name in spec.unique_in_study_index_names:
        return UniqueInStudyViolation.DUPLICATE_VALUE
    if constraint_name == spec.unique_in_study_no_missing_constraint:
        return UniqueInStudyViolation.MISSING_VALUE_MARKER
    return None


async def fetch_study_fields_for_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
) -> list[asyncpg.Record]:
    """Return every {entity}_study_field row on study_idx, ordered by display_name.

    Values inherited from a linked global field arrive already resolved; each row
    names the global FK by its entity-specific column and its own idx as `idx`. A
    study with no fields yields an empty list. Unbounded by design: the row count
    is the study's curated field vocabulary, not a per-sample roster. Accepts
    either a pool or a connection.
    """
    sql = f"{_study_field_read_sql(spec)} WHERE sf.study_idx = $1 ORDER BY sf.display_name"
    rows = await pool_or_conn.fetch(sql, study_idx)
    return rows


async def fetch_global_fields(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
) -> list[asyncpg.Record]:
    """Return every row of the *_global_field table named by
    spec.global_field_table, ordered by internal_name.

    The stored row names its own idx as `idx`. Unbounded by design
    since the row count is the deployment's curated field vocabulary, not a
    per-sample roster. Accepts either a pool or a connection.
    """
    rows = await pool_or_conn.fetch(
        "SELECT idx, internal_name, display_name, description, data_type,"
        " default_tier, required, terminology_idx, created_by_idx, created_at"
        f" FROM {spec.global_field_table}"
        " ORDER BY internal_name"
    )
    return rows


# The most terms one response lists; a terminology holding more (a full NCBI
# Taxonomy load holds millions) is refused. At this cap a request takes 15 to
# 20 ms on the event loop for 2.1 MB, measured on an Apple-silicon laptop.
MAX_GLOBAL_FIELD_TERMS = 20_000


class TerminologyGlobalFieldNotFoundError(Exception):
    """No terminology-typed *_global_field row has this internal_name."""

    def __init__(self, entity_kind: SampleEntityKind, internal_name: str) -> None:
        self.internal_name = internal_name
        super().__init__(f"no terminology-typed {entity_kind} global field {internal_name!r}")


class GlobalFieldTermsRefused(Exception):
    """The global field exists, but its terms cannot be listed; `reason` is the
    wire code saying why."""

    def __init__(self, reason: GlobalFieldTermsRefusal, message: str) -> None:
        super().__init__(message)
        self.reason = reason


async def fetch_global_field_terms(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    internal_name: str,
) -> list[asyncpg.Record]:
    """Return (term_id, label, alternate_label, is_obsolete) for every term in
    the terminology bound to the global field `internal_name`.

    Raises TerminologyGlobalFieldNotFoundError when no row has the name or the
    field is not terminology-typed (one error for both), and
    GlobalFieldTermsRefused when the terminology holds more than
    MAX_GLOBAL_FIELD_TERMS terms.
    """
    terminology_idx = await conn.fetchval(
        f"SELECT terminology_idx FROM {spec.global_field_table} WHERE internal_name = $1",
        internal_name,
    )
    if terminology_idx is None:
        raise TerminologyGlobalFieldNotFoundError(spec.entity_kind, internal_name)

    # No is_obsolete filter: an import accepts an obsolete term, so the list a
    # user writes a file from has to hold it too.
    rows = await conn.fetch(
        "WITH capped AS ("
        " SELECT term_id, label, alternate_label, is_obsolete FROM qiita.terminology_term"
        " WHERE terminology_idx = $1 LIMIT $2)"
        # Byte order, not the server's locale: the changelog promises it and a test pins it.
        ' SELECT * FROM capped ORDER BY term_id COLLATE "C"',
        terminology_idx,
        MAX_GLOBAL_FIELD_TERMS + 1,
    )
    if len(rows) > MAX_GLOBAL_FIELD_TERMS:
        raise GlobalFieldTermsRefused(
            GlobalFieldTermsRefusal.TOO_MANY_TERMS,
            f"global field {internal_name!r} has more than {MAX_GLOBAL_FIELD_TERMS}"
            " terms, the most a response lists",
        )
    return rows


async def create_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    created_by_idx: int,
    description: str | None = None,
    global_field_idx: int | None = None,
    data_type: FieldDataType | None = None,
    required: bool | None = None,
    terminology_idx: int | None = None,
    tier_override: Tier | None = None,
    unique_in_study: bool | None = None,
) -> int:
    """Create one {entity}_study_field and return its idx, failing if the name
    is already used on the study.

    Dispatches on global_field_idx: non-None mints a globally-linked row
    (inherited columns must be omitted); None mints a purely-local row and
    requires data_type. Unlike the get-or-create write entry points, a row
    already at (study_idx, display_name) is not reused — it raises
    StudyFieldAlreadyExistsError. StudyFieldConflictError (a globally-linked
    create hitting a same-name row bound to a different global field) and
    TransientWriteRaceError propagate from the underlying primitive. The
    caller owns the transaction; a raised exception rolls the row back.
    """
    # Both branches INSERT-then-diagnose across two statements; require a
    # wrapping transaction so a raised exception rolls the row back.
    require_transaction(conn)

    # Globally-linked mode: the inherited columns live on the global-field row,
    # so the caller must omit them here — reject rather than silently drop.
    if global_field_idx is not None:
        if any(
            x is not None
            for x in (data_type, required, terminology_idx, tier_override, unique_in_study)
        ):
            raise ValueError(
                "data_type/required/terminology_idx/tier_override/unique_in_study must be "
                "omitted for a globally-linked study field"
            )
        idx, created = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=global_field_idx,
            display_name=display_name,
            created_by_idx=created_by_idx,
            description=description,
        )
    else:
        # Purely-local mode: data_type is mandatory here (the DB defaults it,
        # but this create requires the caller to state it); required
        # defaults to False.
        if data_type is None:
            raise ValueError("data_type is required for a purely-local study field")
        # A display_name that already names a global field is accepted here on
        # purpose, as it is for the single import's owner-biosample-id field:
        # creating one field at a time lets a user who means it do so, though
        # writes keyed on that global's own names are then refused as shadowed on
        # the study (a study field linked to the global still fills it). The bulk
        # import refuses such a name, since it exists to keep standard users from
        # that mistake. A delete surface for study fields is not built yet.
        idx, created, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=display_name,
            created_by_idx=created_by_idx,
            description=description,
            data_type=data_type,
            required=required if required is not None else False,
            terminology_idx=terminology_idx,
            tier_override=tier_override,
            unique_in_study=unique_in_study if unique_in_study is not None else False,
        )

    # A row already at this name is an error here, not a silent reuse.
    if not created:
        raise StudyFieldAlreadyExistsError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
        )
    return idx


async def create_study_field_and_read_back(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    created_by_idx: int,
    description: str | None = None,
    global_field_idx: int | None = None,
    data_type: FieldDataType | None = None,
    required: bool | None = None,
    terminology_idx: int | None = None,
    tier_override: Tier | None = None,
    unique_in_study: bool | None = None,
) -> asyncpg.Record:
    """Create one {entity}_study_field and return the stored row, failing if
    the name is already used on the study.

    Mints the row via create_study_field (which rejects a name already in use
    and enforces the local/linked mode rules), then re-reads it through
    fetch_study_field so the returned Record carries the resolved,
    inheritance-aware column values. Returns a Record. The caller owns the
    transaction; StudyFieldAlreadyExistsError / StudyFieldConflictError /
    TransientWriteRaceError propagate from the create primitive.
    """
    # The mint and the read-back span two statements against the same row;
    # require a wrapping transaction so the read sees the just-minted row.
    require_transaction(conn)
    created_idx = await create_study_field(
        conn,
        spec=spec,
        study_idx=study_idx,
        display_name=display_name,
        created_by_idx=created_by_idx,
        description=description,
        global_field_idx=global_field_idx,
        data_type=data_type,
        required=required,
        terminology_idx=terminology_idx,
        tier_override=tier_override,
        unique_in_study=unique_in_study,
    )
    created_row = await fetch_study_field(conn, spec=spec, idx=created_idx)
    # The row was just inserted inside this transaction, so a miss here means
    # corruption, not an ordinary absence; fail loud rather than returning None
    # up a Record-typed contract.
    if created_row is None:
        raise RuntimeError(
            f"{spec.study_field_table} idx={created_idx} vanished immediately after insert"
        )
    return created_row


def require_local_study_field_fit(
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    study_field_idx: int,
    found_global_field_idx: int | None,
    found_data_type: str,
    found_unique_in_study: bool,
    data_type: FieldDataType,
    unique_in_study: bool,
    enforce_unique_in_study: bool,
) -> None:
    """Raise unless the study field found at display_name, described by the
    found_* values, can take a purely-local write of data_type under the
    unique_in_study policy, with the typed error naming the field:

      - a globally-linked row raises LocalWriteOnGloballyLinkedFieldError:
        writing a local-only value through it would let the value compete in
        the cross-study global slot, the opposite of local-only intent.
      - when the caller writes text, a row declaring another data_type raises
        StudyFieldDataTypeNotTextError: refused rather than coerced, because a
        value that has been through a type round-trip is a different value.
        (The field-contract trigger would reject the value anyway; this turns
        its raw error into a typed one naming the field.)
      - enforce_unique_in_study pins the row's unique_in_study to
        unique_in_study: a value whose meaning needs the policy raises
        StudyFieldNotUniqueInStudyError when the row lacks it, a value every
        entity of the study may share raises StudyFieldUniqueInStudyError when
        the row declares it.
    """
    if found_global_field_idx is not None:
        raise LocalWriteOnGloballyLinkedFieldError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
            study_field_idx=study_field_idx,
            found_global_field_idx=found_global_field_idx,
        )
    if data_type == FieldDataType.TEXT and found_data_type != FieldDataType.TEXT:
        raise StudyFieldDataTypeNotTextError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
            study_field_idx=study_field_idx,
            data_type=str(found_data_type),
        )
    if enforce_unique_in_study and found_unique_in_study != unique_in_study:
        if unique_in_study:
            raise StudyFieldNotUniqueInStudyError(
                entity_kind=spec.entity_kind,
                study_idx=study_idx,
                display_name=display_name,
                study_field_idx=study_field_idx,
            )
        raise StudyFieldUniqueInStudyError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            display_name=display_name,
            study_field_idx=study_field_idx,
        )


async def resolve_local_study_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    created_by_idx: int,
    description: str | None = None,
    data_type: FieldDataType = FieldDataType.TEXT,
    required: bool = False,
    terminology_idx: int | None = None,
    tier_override: Tier | None = None,
    unique_in_study: bool = False,
    enforce_unique_in_study: bool = False,
) -> tuple[int, bool, asyncpg.Record]:
    """Get-or-create a purely-local study field fit to receive the caller's
    writes; return (study_field_idx, created, resolved row).

    The row comes back resolved whichever branch produced it, so the caller can
    judge what it got rather than being told only what this call asked for. A
    resolution that contradicts the write (a globally-linked row; a row of
    another data_type when the caller writes text; with enforce_unique_in_study,
    a row whose unique_in_study differs from unique_in_study) is refused here,
    before any value INSERT, with a typed error naming the field.

    Requires a wrapping transaction: both get-or-create branches must share
    one snapshot (see _get_or_create_local_study_field).
    """
    (
        study_field_idx,
        created,
        resolved_row,
    ) = await _get_or_create_local_study_field(
        conn,
        spec=spec,
        study_idx=study_idx,
        display_name=display_name,
        created_by_idx=created_by_idx,
        description=description,
        data_type=data_type,
        required=required,
        terminology_idx=terminology_idx,
        tier_override=tier_override,
        unique_in_study=unique_in_study,
    )
    require_local_study_field_fit(
        spec=spec,
        study_idx=study_idx,
        display_name=display_name,
        study_field_idx=study_field_idx,
        found_global_field_idx=resolved_row[spec.study_field_global_fk_column],
        found_data_type=resolved_row["data_type"],
        found_unique_in_study=resolved_row["unique_in_study"],
        data_type=data_type,
        unique_in_study=unique_in_study,
        enforce_unique_in_study=enforce_unique_in_study,
    )
    return study_field_idx, created, resolved_row


async def write_local_metadata_on_resolved_field(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    study_field_idx: int,
    display_name: str,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    caller_idx: int,
    study_field_created: bool = False,
    on_conflict: MetadataConflictMode = "raise",
) -> SampleMetadataWriteResult:
    """Write one value against an already-resolved purely-local study field:
    the per-value half of write_local_metadata_or_diagnose, for a caller that
    resolved the field once (resolve_local_study_field) and writes it many
    times, so the get-or-create runs once instead of per write.

    The field's shape was judged at resolution; only the value slot is
    diagnosed here, under the same on_conflict rules. The caller owns the
    transaction. study_field_created is reported back in the result only --
    write_local_metadata_or_diagnose forwards the flag its own get-or-create
    returned.

    No metadata tier is checked here, so the caller must hold what
    `require_tiers_read_every_value` requires on study_idx.
    """
    require_transaction(conn)
    # Insert-and-diagnose; the local path has no cross-study slot key, so
    # global_field_idx stays None (which selects the per-field constraint).
    return await _insert_metadata_or_diagnose(
        conn,
        spec=spec,
        entity_idx=entity_idx,
        study_idx=study_idx,
        study_field_idx=study_field_idx,
        study_field_created=study_field_created,
        display_name=display_name,
        data_type=data_type,
        value=value,
        caller_idx=caller_idx,
        on_conflict=on_conflict,
    )


async def write_local_metadata_or_diagnose(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    display_name: str,
    data_type: FieldDataType,
    value: SampleMetadataValue,
    caller_idx: int,
    required: bool = False,
    terminology_idx: int | None = None,
    tier_override: Tier | None = None,
    on_conflict: MetadataConflictMode = "raise",
) -> SampleMetadataWriteResult:
    """Resolve the local study_field, then write one metadata row against it;
    on a value-slot collision, diagnose the existing occupant and either
    overwrite it (on_conflict="upsert") or raise a typed exception.

    Returns SampleMetadataWriteResult (carrying the write outcome) on success.
    The caller owns the outer transaction: any study_field row created here
    rolls back with it on a raised exception. required, terminology_idx, and
    tier_override are forwarded to the study_field create branch only.
    UniqueViolations whose constraint_name is NOT
    spec.local_unique_per_field_index_name propagate unchanged.
    LocalWriteOnGloballyLinkedFieldError, StudyFieldDataTypeNotTextError (a
    text write against a non-text field, refused here rather than by the
    contract trigger), and TransientWriteRaceError also propagate. A
    purely-local slot is single-study by construction, so upsert always
    overwrites the caller's own value here (no foreign-study case). Like
    write_local_metadata_on_resolved_field, it checks no metadata tier.
    """
    # Fail-fast: the caller must own the transaction so the typed exception
    # rolls back any study_field row this function created before raising.
    require_transaction(conn)

    study_field_idx, study_field_created, _ = await resolve_local_study_field(
        conn,
        spec=spec,
        study_idx=study_idx,
        display_name=display_name,
        created_by_idx=caller_idx,
        data_type=data_type,
        required=required,
        terminology_idx=terminology_idx,
        tier_override=tier_override,
    )
    return await write_local_metadata_on_resolved_field(
        conn,
        spec=spec,
        entity_idx=entity_idx,
        study_idx=study_idx,
        study_field_idx=study_field_idx,
        display_name=display_name,
        data_type=data_type,
        value=value,
        caller_idx=caller_idx,
        study_field_created=study_field_created,
        on_conflict=on_conflict,
    )


# ---------------------------------------------------------------------------
# Sample-import composer building blocks
# ---------------------------------------------------------------------------


def validate_primary_secondary_studies(
    primary_study_idx: int,
    secondary_study_idxs: Sequence[int],
) -> None:
    """Reject when primary_study_idx also appears in secondary_study_idxs.
    Raises ValueError.
    """
    # Single membership test; secondary_study_idxs is small so the linear
    # scan is cheaper than building a set.
    if primary_study_idx in secondary_study_idxs:
        raise ValueError(
            f"primary_study_idx ({primary_study_idx}) must not appear in secondary_study_idxs"
        )


async def _resolve_and_parse_metadata_values(
    conn: asyncpg.Connection,
    *,
    entity_kind: SampleEntityKind,
    metadata: Mapping[str, str],
    fields: Mapping[str, ResolvedField],
    reason_lookup: Mapping[str, int],
) -> dict[str, SampleMetadataValue]:
    """Parse each metadata text value against its already-resolved field,
    returning caller_key -> parsed value.

    fields maps every caller_key in metadata to its ResolvedField
    (data_type + terminology_idx). A value matching a reason_lookup key
    (compared after outer-whitespace stripping) becomes a MissingReasonRef; a
    TERMINOLOGY-typed field routes to a TerminologyTermRef on hit or raises
    MetadataParseError on miss; any other value goes through the typed parser.
    An empty reason_lookup disables marker recognition.
    """
    # Group terminology candidates by terminology_idx so the lookups batch per
    # terminology. Missing-reason markers take precedence, so a text already
    # matching a known reason name is excluded from the candidate set.
    terminology_candidates: dict[int, set[str]] = {}
    for caller_key, text_value in metadata.items():
        resolved_field = fields[caller_key]
        if resolved_field.data_type is not FieldDataType.TERMINOLOGY:
            continue
        stripped = text_value.strip()
        if stripped in reason_lookup:
            continue
        # terminology_idx is non-None for TERMINOLOGY-typed rows by the
        # *_global_field CHECK; assert rather than guard so a CHECK violation
        # surfaces loudly instead of silently dropping the row.
        assert resolved_field.terminology_idx is not None
        terminology_candidates.setdefault(resolved_field.terminology_idx, set()).add(stripped)

    # One round trip per distinct terminology_idx; the helper short-circuits
    # on empty inputs so a no-terminology import pays nothing.
    terminology_lookup: dict[tuple[int, str], tuple[int, str, str | None]] = {}
    for terminology_idx, term_ids in terminology_candidates.items():
        resolved = await fetch_terminology_term_idxs_by_term_ids(
            conn, terminology_idx=terminology_idx, term_ids=term_ids
        )
        for term_id, resolved_term in resolved.items():
            terminology_lookup[(terminology_idx, term_id)] = resolved_term

    # Parse each text value: missing-reason markers route to MissingReasonRef
    # first; TERMINOLOGY-typed fields then route to TerminologyTermRef on hit
    # or raise MetadataParseError on miss; other values dispatch to the typed
    # parser.
    parsed: dict[str, SampleMetadataValue] = {}
    for caller_key, text_value in metadata.items():
        resolved_field = fields[caller_key]
        stripped = text_value.strip()
        if stripped in reason_lookup:
            parsed[caller_key] = MissingReasonRef(idx=reason_lookup[stripped], name=stripped)
            continue
        if resolved_field.data_type is FieldDataType.TERMINOLOGY:
            # terminology_idx is non-None for TERMINOLOGY-typed rows by the
            # *_global_field CHECK; assert rather than guard so a CHECK violation
            # surfaces loudly instead of silently dropping the row.
            assert resolved_field.terminology_idx is not None
            resolved_term = terminology_lookup.get((resolved_field.terminology_idx, stripped))
            if resolved_term is None:
                raise MetadataParseError(
                    field_key=caller_key,
                    data_type=resolved_field.data_type,
                    text_value=text_value,
                    reason="no matching terminology term",
                )
            term_idx, term_label, term_alternate_label = resolved_term
            parsed[caller_key] = TerminologyTermRef(
                idx=term_idx,
                term_id=stripped,
                label=term_label,
                alternate_label=term_alternate_label,
            )
            continue
        parsed[caller_key] = parse_text_for_data_type(
            caller_key,
            resolved_field.data_type,
            text_value,
            degree_bound=coordinate_degree_bound(entity_kind, resolved_field.internal_name),
        )
    return parsed


class OwnerSampleIdMetadataWriteError(Exception):
    """Raised when metadata input names a display_name that resolves to a
    study-local field serving as an owner-sample-id field (a metadata row
    flagged via spec.owner_sample_id_flag_column). That value is written and
    changed only through its dedicated import/admin path, never as ordinary
    metadata, so a generic write to it is refused.
    """

    def __init__(
        self,
        *,
        entity_kind: SampleEntityKind,
        display_name: str,
        study_field_idx: int,
    ) -> None:
        self.entity_kind = entity_kind
        self.display_name = display_name
        self.study_field_idx = study_field_idx
        super().__init__(
            f"{entity_kind} metadata field {display_name!r}"
            f" ({entity_kind}_study_field_idx={study_field_idx}) is an"
            f" owner-sample-id field; it cannot be written as ordinary metadata"
        )


async def fetch_owner_sample_id_study_field_idxs(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_field_idxs: Sequence[int],
) -> set[int]:
    """Return the subset of study_field_idxs that serve as owner-sample-id
    fields — those carrying at least one metadata row flagged via
    spec.owner_sample_id_flag_column.

    A spec without that column, or empty input, short-circuits with no DB call.
    Study-field-scoped, not entity-scoped: a field used as an owner-sample-id
    field for any entity in the study counts, since that field name is reserved
    for the owner-sample-id and must not take ordinary values for any entity.
    """
    if spec.owner_sample_id_flag_column is None or not study_field_idxs:
        return set()
    idxs = list(study_field_idxs)
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    rows = await conn.fetch(
        f"SELECT DISTINCT {spec.study_field_idx_column} AS study_field_idx"
        f" FROM {spec.metadata_table}"
        f" WHERE {spec.study_field_idx_column} = ANY($1::bigint[])"
        f"   AND {spec.owner_sample_id_flag_column} = true",
        idxs,
    )
    return {r["study_field_idx"] for r in rows}


async def fetch_fields_above_tier(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    resolved: Sequence[ResolvedField],
    caller_tier: Tier,
) -> dict[str, Tier]:
    """Map each resolved field whose tier on study_idx is above caller_tier,
    keyed as the caller keyed it, to that tier, in input order.

    A global field the study has not linked yet is judged on the global's own
    tier, which is the tier its value would require once written.
    """
    if not resolved:
        return {}
    rows = await conn.fetch(
        f"SELECT k.key, t.field_tier"
        f"  FROM unnest($1::text[], $2::bigint[], $3::bigint[]) WITH ORDINALITY"
        f"       AS k(key, global_field_idx, study_field_idx, position)"
        f"  JOIN qiita.study s ON s.idx = $4"
        f"  LEFT JOIN {spec.global_field_table} gf ON gf.idx = k.global_field_idx"
        f"  LEFT JOIN {spec.study_field_table} sf ON sf.idx = k.study_field_idx"
        f" CROSS JOIN LATERAL (VALUES ("
        f"           qiita.metadata_field_tier(gf.default_tier, sf.tier_override, s.default_tier)"
        f"       )) AS t(field_tier)"
        f" WHERE t.field_tier > $5::qiita.tier"
        f" ORDER BY k.position",
        [rf.caller_key for rf in resolved],
        [rf.global_field_idx for rf in resolved],
        [rf.study_field_idx for rf in resolved],
        study_idx,
        caller_tier.value,
    )
    return {row["key"]: Tier(row["field_tier"]) for row in rows}


async def _resolve_metadata_field_keys(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    keys: Sequence[str],
    allow_local: bool,
    global_internal_names: bool,
) -> tuple[dict[str, ResolvedField], list[str]]:
    """Resolve each metadata key to the existing field that it names on study_idx;
    return the resolved keys and the keys that name no field, each in input order.

    A key matches a global field on display_name, or on internal_name when
    global_internal_names is set (only globals have one), before a study-local
    field on display_name. With allow_local False only global fields match, and
    any other key raises MetadataUnknownFieldsError at once. A global match raises
    StudyFieldConflictError, naming the key, when the study already has a field of
    the global's display_name that is purely local or linked to a different global
    field, under either keying.
    """
    # Resolve names against global fields first, on internal_name when the
    # caller keyed globals that way, else on display_name.
    global_key_column = global_field_key_column(global_internal_names)
    global_field_rows = await fetch_global_fields_by_keys(
        conn, spec=spec, keys=keys, key_column=global_key_column
    )
    non_global_names = [name for name in keys if name not in global_field_rows]

    # Strict mode (no local writes): reject any non-global names up front,
    # collecting every name into one error.
    if not allow_local and non_global_names:
        raise MetadataUnknownFieldsError(spec.entity_kind, non_global_names)

    # Local write mode: resolve names against the study's *existing* study-local fields.
    study_field_rows = await fetch_study_fields_by_display_names(
        conn, spec=spec, study_idx=study_idx, display_names=keys
    )

    # A global's values are written through a study field named for its
    # display_name, so look that name up; under display_name keying it is the key.
    if global_internal_names:
        display_name_field_rows = await fetch_study_fields_by_display_names(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_names=[row.display_name for row in global_field_rows.values()],
        )
    else:
        display_name_field_rows = study_field_rows

    # Partition each name into a ResolvedField carrying its write path. A direct
    # global match routes through the global (study_field minted at write, so
    # study_field_idx stays None); a study-local alias routes through its global
    # but records the existing alias row; a purely-local field writes locally.
    resolved: dict[str, ResolvedField] = {}
    unknown: list[str] = []
    for curr_name in keys:
        curr_global_field = global_field_rows.get(curr_name)
        curr_study_field = study_field_rows.get(curr_name)
        if curr_global_field is not None:
            # A study field holding the global's display_name but not linked to it
            # would take the global's values, so the key cannot be written. Under
            # internal-name keying, a study field named like the key itself is a
            # different name and does not collide.
            curr_display_name_field = display_name_field_rows.get(curr_global_field.display_name)
            if (
                curr_display_name_field is not None
                and curr_display_name_field.global_field_idx != curr_global_field.global_field_idx
            ):
                raise StudyFieldConflictError(
                    entity_kind=spec.entity_kind,
                    study_idx=study_idx,
                    display_name=curr_global_field.display_name,
                    expected_global_field_idx=curr_global_field.global_field_idx,
                    found_global_field_idx=curr_display_name_field.global_field_idx,
                    caller_key=curr_name,
                )
            resolved[curr_name] = ResolvedField(
                caller_key=curr_name,
                global_field_idx=curr_global_field.global_field_idx,
                study_field_idx=None,
                canonical_display=curr_global_field.display_name,
                data_type=curr_global_field.data_type,
                terminology_idx=curr_global_field.terminology_idx,
                internal_name=curr_global_field.internal_name,
            )
        elif curr_study_field is not None:
            resolved[curr_name] = ResolvedField(
                caller_key=curr_name,
                # A globally-linked alias writes through its global field; a
                # purely-local field (global_field_idx None) writes locally, and
                # the derived scope follows that same nullness.
                global_field_idx=curr_study_field.global_field_idx,
                study_field_idx=curr_study_field.idx,
                canonical_display=curr_study_field.display_name,
                data_type=curr_study_field.data_type,
                terminology_idx=curr_study_field.terminology_idx,
                internal_name=curr_study_field.internal_name,
            )
        else:
            unknown.append(curr_name)

    return resolved, unknown


async def _require_resolved_fields_writable(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    resolved: Mapping[str, ResolvedField],
    tiers: CallerMetadataTiers,
) -> None:
    """Raise unless every resolved field may take ordinary metadata from this
    caller on study_idx: MetadataFieldTierError for a field above the caller's
    tier there, per `tiers`; OwnerSampleIdMetadataWriteError for a study-local
    field that holds owner-sample-id values, for a spec that has them; and
    DuplicateGlobalFieldTargetError for two keys targeting one global field."""
    caller_tier = tiers.tier_on(study_idx)
    refused = await fetch_fields_above_tier(
        conn,
        spec=spec,
        study_idx=study_idx,
        resolved=list(resolved.values()),
        caller_tier=caller_tier,
    )
    if refused:
        raise MetadataFieldTierError(
            entity_kind=spec.entity_kind,
            study_idx=study_idx,
            refused=refused,
            caller_tier=caller_tier,
        )

    # Refuse a write that targets an owner-sample-id field: that value is owned
    # by the dedicated import/admin path, never written as ordinary metadata.
    # The lookup short-circuits when the spec has no owner-sample-id flag column
    # or no local fields were resolved.
    local_field_idxs = [rf.study_field_idx for rf in resolved.values() if rf.scope == "local"]
    owner_id_field_idxs = await fetch_owner_sample_id_study_field_idxs(
        conn, spec=spec, study_field_idxs=local_field_idxs
    )
    for curr_name, rf in resolved.items():
        if rf.scope == "local" and rf.study_field_idx in owner_id_field_idxs:
            raise OwnerSampleIdMetadataWriteError(
                entity_kind=spec.entity_kind,
                display_name=curr_name,
                study_field_idx=rf.study_field_idx,
            )

    # No two input columns may target the same global field: one entity's value
    # for a global field cannot come from multiple columns.
    global_field_sources: dict[int, list[str]] = {}
    for name, rf in resolved.items():
        if rf.scope == "global":
            global_field_sources.setdefault(rf.global_field_idx, []).append(name)
    for target_global_field_idx, source_names in global_field_sources.items():
        if len(source_names) > 1:
            raise DuplicateGlobalFieldTargetError(
                entity_kind=spec.entity_kind,
                global_field_idx=target_global_field_idx,
                field_keys=source_names,
            )


async def preflight_sample_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    metadata: Mapping[str, str],
    tiers: CallerMetadataTiers,
    known_missing_reasons: Mapping[str, int] | None = None,
    allow_local: bool = False,
    global_internal_names: bool = False,
) -> list[ResolvedFieldValue]:
    """Resolve, check and parse metadata into one ordered list of
    (ResolvedField, parsed_value) in caller input order; each entry's scope
    selects its write path.

    known_missing_reasons maps reason name -> idx; None or empty disables
    marker recognition. Raises MetadataUnknownFieldsError for a key that names
    no field, MetadataParseError for a value that will not coerce to its
    field's data_type, and any error from resolving or checking the keys'
    fields.
    """
    resolved, unknown = await _resolve_metadata_field_keys(
        conn,
        spec=spec,
        study_idx=study_idx,
        keys=list(metadata),
        allow_local=allow_local,
        global_internal_names=global_internal_names,
    )
    if unknown:
        raise MetadataUnknownFieldsError(spec.entity_kind, unknown)
    # Check the fields' tiers before any value is parsed or written, so that no
    # error about a field above the caller's tier names its type (as a parse
    # error does) or what it holds (as a uniqueness or slot collision does).
    await _require_resolved_fields_writable(
        conn, spec=spec, study_idx=study_idx, resolved=resolved, tiers=tiers
    )

    parsed_values = await _resolve_and_parse_metadata_values(
        conn,
        entity_kind=spec.entity_kind,
        metadata=metadata,
        fields=resolved,
        reason_lookup=known_missing_reasons or {},
    )

    # Emit one list in caller input order; scope on each ResolvedField carries
    # the global-vs-local discriminator.
    return [(resolved[name], parsed_values[name]) for name in metadata]


def _near_match_key(name: str) -> str:
    """Return `name` as near matching compares it: case ignored, and underscores
    and runs of whitespace each read as one space."""
    spaced = name.replace("_", " ").casefold()
    key = " ".join(spaced.split())
    return key


def _near_matches_by_column(
    columns: Sequence[str], candidates: Sequence[FieldNearMatch]
) -> dict[str, list[FieldNearMatch]]:
    """Map each of `columns`, in input order, to the `candidates` that it
    resembles, in candidate order: the NEAR_MATCH_MAX_PER_NAME closest, the
    earlier candidate kept on a tie. A candidate resembles a column when the
    difflib.SequenceMatcher ratio of their `_near_match_key`s, column first, is
    at least NEAR_MATCH_MIN_SIMILARITY."""
    column_keys = [_near_match_key(column) for column in columns]
    # Per column, a min-heap of (ratio, -position) holding its closest so far, so
    # its root is the match that a closer candidate would displace.
    closest: list[list[tuple[float, int]]] = [[] for _ in columns]
    for position, candidate in enumerate(candidates):
        name_key = _near_match_key(candidate.name)
        # SequenceMatcher caches its analysis of the second sequence, so each
        # candidate is analyzed once and compared with every column.
        matcher = difflib.SequenceMatcher(None, b=name_key)
        for heap, column_key in zip(closest, column_keys, strict=True):
            # A later candidate displaces a kept match only with a higher ratio, and
            # each bound below is an upper bound on the ratio (real_quick_ratio's
            # is computed from the lengths), so a pair whose bound is no higher
            # than the cutoff, or than the farthest kept match once the heap is
            # full, is skipped before the ratio is computed.
            floor = heap[0][0] if len(heap) == NEAR_MATCH_MAX_PER_NAME else None
            total_length = len(column_key) + len(name_key)
            shorter = min(len(column_key), len(name_key))
            # As difflib does, two empty keys are identical.
            length_bound = 2 * shorter / total_length if total_length else 1.0
            if length_bound < NEAR_MATCH_MIN_SIMILARITY or (
                floor is not None and length_bound <= floor
            ):
                continue
            matcher.set_seq1(column_key)
            quick = matcher.quick_ratio()
            if quick < NEAR_MATCH_MIN_SIMILARITY or (floor is not None and quick <= floor):
                continue
            ratio = matcher.ratio()
            if ratio < NEAR_MATCH_MIN_SIMILARITY or (floor is not None and ratio <= floor):
                continue
            if floor is None:
                heapq.heappush(heap, (ratio, -position))
            else:
                heapq.heapreplace(heap, (ratio, -position))
    near_matches = {
        column: [candidates[-negated] for _, negated in sorted(heap, key=lambda kept: -kept[1])]
        for column, heap in zip(columns, closest, strict=True)
    }
    return near_matches


async def fetch_near_matches(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    columns: Sequence[str],
) -> dict[str, list[FieldNearMatch]]:
    """Map each of `columns`, in input order, to the field names that it
    resembles, at most NEAR_MATCH_MAX_PER_NAME, the closest kept. The candidates
    are every global field's display_name and internal_name, then every
    study_idx field's display_name, and a column's matches are listed in that
    candidate order."""
    if not columns:
        return {}
    global_rows = await fetch_global_fields(conn, spec=spec)
    study_rows = await fetch_study_fields_for_study(conn, spec=spec, study_idx=study_idx)

    # Every name a column could resemble, labeled by namespace.
    candidates: list[FieldNearMatch] = []
    for row in global_rows:
        candidates.append(
            FieldNearMatch(name=row["display_name"], source="global", name_kind="display_name")
        )
        candidates.append(
            FieldNearMatch(name=row["internal_name"], source="global", name_kind="internal_name")
        )
    for row in study_rows:
        candidates.append(
            FieldNearMatch(name=row["display_name"], source="study", name_kind="display_name")
        )

    # The comparison grows with the file's new columns times the field catalog,
    # so it runs off the event loop.
    near_matches = await asyncio.to_thread(_near_matches_by_column, columns, candidates)
    return near_matches


async def classify_metadata_columns(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    columns: Sequence[str],
    tiers: CallerMetadataTiers,
    global_internal_names: bool = False,
) -> MetadataColumnClassification:
    """Classify metadata `columns` against the fields of study_idx: a column
    that names a field, global or study-local, resolves to it, and any other
    column is new, with the field names that it resembles. Raises ValueError
    for a repeated column, and StudyFieldConflictError, MetadataFieldTierError,
    OwnerSampleIdMetadataWriteError or DuplicateGlobalFieldTargetError for a
    column that cannot take ordinary metadata."""
    # A repeated column would collapse into one entry of each mapping below.
    repeated = [column for column, count in Counter(columns).items() if count > 1]
    if repeated:
        raise ValueError(f"metadata columns must not repeat: {repeated}")

    resolved, unknown = await _resolve_metadata_field_keys(
        conn,
        spec=spec,
        study_idx=study_idx,
        keys=columns,
        allow_local=True,
        global_internal_names=global_internal_names,
    )
    await _require_resolved_fields_writable(
        conn, spec=spec, study_idx=study_idx, resolved=resolved, tiers=tiers
    )
    new_columns = await fetch_near_matches(conn, spec=spec, study_idx=study_idx, columns=unknown)
    classification = MetadataColumnClassification(resolved=resolved, new_columns=new_columns)
    return classification


async def fetch_entity_is_linked_to_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
) -> bool:
    """Return True iff entity_idx has a non-retired link to study_idx.

    Checks only spec.link_table's own retirement (retired = false); the
    entity's own retirement is a separate row the caller checks itself.
    Accepts either a pool or a connection so the read composes inside an
    open transaction or stands alone.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await pool_or_conn.fetchval(
        f"SELECT EXISTS ("
        f"    SELECT 1 FROM {spec.link_table}"
        f"     WHERE {spec.link_entity_key_column} = $1"
        f"       AND study_idx = $2"
        f"       AND retired = false"
        f")",
        entity_idx,
        study_idx,
    )


async def fetch_entity_to_study_links_by_entity_idxs(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    entity_idxs: Sequence[int],
) -> dict[int, asyncpg.Record]:
    """Return a dict of entity_idx -> link row for each of entity_idxs that has a
    spec.link_table row to study_idx, retired links included; each row carries
    entity_idx, created_by_idx, created_at and retired. The entity's own
    retirement is not consulted.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    key_column = spec.link_entity_key_column
    rows = await pool_or_conn.fetch(
        f"SELECT {key_column} AS entity_idx, created_by_idx, created_at, retired"
        f" FROM {spec.link_table}"
        f" WHERE study_idx = $1 AND {key_column} = ANY($2::bigint[])",
        study_idx,
        list(entity_idxs),
    )
    links = {row["entity_idx"]: row for row in rows}
    return links


async def fetch_active_studies_for_entity(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    limit: int,
    among_study_idxs: Sequence[int] | None = None,
) -> list[asyncpg.Record]:
    """Return up to `limit` studies that entity_idx has a non-retired link to,
    each with idx, export_entity_id, title and both study accessions, ordered by
    idx. With `among_study_idxs`, only those studies are considered.

    Callers that need to detect truncation pass `limit = cap + 1`; a returned
    length > cap means the underlying set exceeded the cap.
    """
    among = None if among_study_idxs is None else list(among_study_idxs)
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    rows = await pool_or_conn.fetch(
        "SELECT study.idx, study.title, study.bioproject_accession,"
        f" study.ena_study_accession, {export_entity_id_select(EntityKind.STUDY)}"
        f" FROM {spec.link_table} link"
        " JOIN qiita.study ON study.idx = link.study_idx"
        f" WHERE link.{spec.link_entity_key_column} = $1 AND link.retired = false"
        "   AND ($3::bigint[] IS NULL OR link.study_idx = ANY($3::bigint[]))"
        " ORDER BY study.idx"
        " LIMIT $2",
        entity_idx,
        limit,
        among,
    )
    studies = list(rows)
    return studies


async def fetch_study_idxs_by_entity_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idxs: Sequence[int],
    include_retired: bool,
) -> dict[int, list[int]]:
    """Return `{entity_idx: [study_idx, ...]}` (study_idxs ascending) over the
    spec.link_table links of entity_idxs.

    With include_retired False, only links whose own retired flag is false
    count; the entity's own retirement is not consulted either way. An entity
    with no counted link is absent from the mapping, not present with an empty
    list.
    """
    if not entity_idxs:
        return {}

    # Pick one of two fixed predicates; f-string identifiers come from the
    # frozen spec, never from caller input
    retired_predicate = "" if include_retired else " AND retired = false"
    key_column = spec.link_entity_key_column
    rows = await pool_or_conn.fetch(
        f"SELECT {key_column} AS entity_idx, study_idx FROM {spec.link_table}"
        f" WHERE {key_column} = ANY($1::bigint[]){retired_predicate}"
        f" ORDER BY {key_column}, study_idx",
        list(entity_idxs),
    )

    # Group the ordered rows by entity, keeping study_idxs ascending
    links: dict[int, list[int]] = {}
    for row in rows:
        links.setdefault(row["entity_idx"], []).append(row["study_idx"])
    return links


async def insert_entity_to_study(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    created_by_idx: int,
    on_conflict: LinkConflictMode = "raise",
) -> datetime | None:
    """Insert one (entity, study) link row into spec.link_table and return its
    created_at, or None when "ignore" skipped an existing row.

    Retirement columns are CHECK-pinned to NULL/false on a fresh row, so
    they have no place in a create call; created_at defaults to now().
    Prep-sample inserts may be rejected (asyncpg.RaiseError) if the
    underlying biosample is not linked to the same study.

    on_conflict: "raise" (default) surfaces asyncpg.UniqueViolationError on
    an existing (entity_idx, study_idx) row; "ignore" is ON CONFLICT DO
    NOTHING against that same key. Either mode raises
    asyncpg.ForeignKeyViolationError on bad refs.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    conflict_clause = (
        f" ON CONFLICT ({spec.link_entity_key_column}, study_idx) DO NOTHING"
        if on_conflict == "ignore"
        else ""
    )
    created_at = await conn.fetchval(
        f"INSERT INTO {spec.link_table} ("
        f"    {spec.link_entity_key_column}, study_idx, created_by_idx"
        f") VALUES ($1, $2, $3)" + conflict_clause + " RETURNING created_at",
        entity_idx,
        study_idx,
        created_by_idx,
    )
    return created_at


async def link_entity_to_studies(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    primary_study_idx: int,
    secondary_study_idxs: Sequence[int],
    caller_idx: int,
) -> None:
    """Link entity_idx to primary_study_idx plus every entry in
    secondary_study_idxs.

    Deduplicates secondary_study_idxs before iterating so a caller that
    passes a repeated study idx does not trip the link table's primary
    key. Primary first so its link row carries the smallest created_at
    ordering; secondaries sorted ascending so a failing study idx is
    reproducible if any per-row trigger fires.
    """
    unique_secondaries = list(dict.fromkeys(secondary_study_idxs))

    # Primary first; sorted secondaries after, for deterministic ordering.
    for study_idx in [primary_study_idx, *sorted(unique_secondaries)]:
        await insert_entity_to_study(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=study_idx,
            created_by_idx=caller_idx,
        )


async def write_resolved_metadata_entries(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    caller_idx: int,
    resolved_metadata: Sequence[ResolvedFieldValue],
    tiers: CallerMetadataTiers,
    on_conflict: MetadataConflictMode = "raise",
) -> list[SampleMetadataFieldResult]:
    """Write each resolved entry against study_idx, dispatched by scope, and
    return one SampleMetadataFieldResult per entry in caller input order.

    A "global" entry writes through its global field (its study-local row minted
    on first use); a "local" entry writes against its existing study_field. Each
    result is keyed on the caller's key. on_conflict: "raise" fails on a slot
    collision, "upsert" overwrites the caller's own study's value. The first
    collision or rollback signal propagates, and the caller's outer transaction
    rolls partial state back.

    Every value that the write would touch must be one that a caller at `tiers`
    may read once it is written. Otherwise MetadataValueTierError names the
    caller's keys for the values that fail, and no write persists. Every entry
    is checked before the first write (_fetch_keys_restricted_on_entity says
    what that answer depends on). The values are checked again once written,
    which catches a tier that a concurrent transaction changed in between; the
    caller's transaction then rolls every write back. A collision with a value
    that the caller cannot read, stored by a concurrent transaction, is refused
    the same way.
    """
    require_transaction(conn)
    restricted_keys = await _fetch_keys_restricted_on_entity(
        conn,
        spec=spec,
        tiers=tiers,
        entity_idx=entity_idx,
        study_idx=study_idx,
        resolved=[resolved_field for resolved_field, _ in resolved_metadata],
    )
    if restricted_keys:
        raise MetadataValueTierError(entity_kind=spec.entity_kind, field_keys=restricted_keys)

    # One write per entry, sequentially; the outer transaction is the atomicity
    # boundary. The global path writes through the global field (minting the
    # study-local row as needed); the local path writes against the resolved
    # study_field with global_field_idx omitted, selecting the per-field slot.
    results: list[SampleMetadataFieldResult] = []
    written_keys: dict[int, str] = {}
    for resolved_field, parsed_value in resolved_metadata:
        try:
            if resolved_field.scope == "global":
                write_result = await write_global_metadata_or_diagnose(
                    conn,
                    spec=spec,
                    entity_idx=entity_idx,
                    study_idx=study_idx,
                    global_field_idx=resolved_field.global_field_idx,
                    display_name=resolved_field.canonical_display,
                    data_type=resolved_field.data_type,
                    value=parsed_value,
                    caller_idx=caller_idx,
                    on_conflict=on_conflict,
                )
            else:
                write_result = await _insert_metadata_or_diagnose(
                    conn,
                    spec=spec,
                    entity_idx=entity_idx,
                    study_idx=study_idx,
                    study_field_idx=resolved_field.study_field_idx,
                    study_field_created=False,
                    display_name=resolved_field.canonical_display,
                    data_type=resolved_field.data_type,
                    value=parsed_value,
                    caller_idx=caller_idx,
                    on_conflict=on_conflict,
                )
        except (SlotOccupiedError, ValueRewriteOnUniqueFieldError) as exc:
            # Either error would quote the stored value or the study that wrote
            # it. A value that the caller cannot read gets the same refusal as
            # the check above, under the caller's own key.
            if await fetch_hidden_metadata_idxs(
                conn, spec=spec, tiers=tiers, metadata_idxs=[exc.existing_metadata_idx]
            ):
                raise MetadataValueTierError(
                    entity_kind=spec.entity_kind, field_keys=[resolved_field.caller_key]
                ) from exc
            raise
        written_keys[write_result.metadata_idx] = resolved_field.caller_key
        results.append(
            SampleMetadataFieldResult(
                field_key=resolved_field.caller_key,
                internal_name=resolved_field.internal_name,
                outcome=write_result.outcome,
                value=parsed_value,
            )
        )
    hidden = await fetch_hidden_metadata_idxs(
        conn, spec=spec, tiers=tiers, metadata_idxs=list(written_keys)
    )
    if hidden:
        raise MetadataValueTierError(
            entity_kind=spec.entity_kind,
            field_keys=[key for idx, key in written_keys.items() if idx in hidden],
        )
    return results


async def _fetch_keys_restricted_on_entity(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    tiers: CallerMetadataTiers,
    entity_idx: int,
    study_idx: int,
    resolved: Sequence[ResolvedField],
) -> list[str]:
    """The caller's keys, in input order, whose value on entity_idx a caller at
    `tiers` may not read, either as it is stored now or once a write through
    study_idx stores it.

    A key is named for either of two reasons. Its slot already holds a value
    that the caller cannot read. Or an exception on its slot requires more than
    the caller's tier on study_idx, whether or not the slot holds a value yet.
    The second restates, for a slot that may hold no row yet, the exception
    joins of `spec.visibility_function`. For a local entry, that is an
    exception on its field. For a global entry, it is an exception on the
    global field or on any of study_idx's fields linked to it: the study's
    value may be held through any of them, and an exception on one that the
    write would not land on refuses too, which errs toward refusing. It does
    not check the field's own tier.

    An exception names its key whether or not a value is stored, so for the
    study's own values the answer does not show whether a value under an
    exception exists. Another study's hidden value in a global field does show,
    whatever hides it; docs/architecture/data-model.md lists it under "What a
    refused write can still reveal".

    A global entry's slot is the entity's one value for that global field,
    whichever study wrote it; a local entry's is the value through its
    study-local field.
    """
    if not resolved:
        return []
    # MATERIALIZED evaluates each set once for the statement, not once per key.
    rows = await conn.fetch(
        f"WITH hidden AS MATERIALIZED ("
        f"         SELECT m.global_field_idx, m.{spec.study_field_idx_column} AS study_field_idx"
        f"           FROM {visible_metadata_source(spec)}"
        f"          WHERE m.{spec.entity_key_column} = $7 AND NOT m.visible),"
        f"     restricted AS MATERIALIZED ("
        f"         SELECT e.global_field_idx,"
        f"                e.{spec.study_field_idx_column} AS study_field_idx,"
        f"                sf.{spec.study_field_global_fk_column} AS linked_global_field_idx"
        f"           FROM {spec.field_exception_table} e"
        f"           LEFT JOIN {spec.study_field_table} sf"
        f"                  ON sf.idx = e.{spec.study_field_idx_column} AND sf.study_idx = $9"
        f"          WHERE e.{spec.entity_key_column} = $7 AND e.tier_override > $8::qiita.tier)"
        f" SELECT k.key"
        f"   FROM unnest($4::text[], $5::bigint[], $6::bigint[]) WITH ORDINALITY"
        f"        AS k(key, global_field_idx, study_field_idx, position)"
        f"  WHERE EXISTS (SELECT 1 FROM hidden h"
        f"                 WHERE h.global_field_idx = k.global_field_idx"
        f"                    OR (k.global_field_idx IS NULL"
        f"                        AND h.study_field_idx = k.study_field_idx))"
        f"     OR EXISTS (SELECT 1 FROM restricted r"
        f"                 WHERE r.global_field_idx = k.global_field_idx"
        f"                    OR r.linked_global_field_idx = k.global_field_idx"
        f"                    OR r.study_field_idx = k.study_field_idx)"
        f"  ORDER BY k.position",
        *tiers.sql_args(),
        [rf.caller_key for rf in resolved],
        [rf.global_field_idx for rf in resolved],
        [rf.study_field_idx for rf in resolved],
        entity_idx,
        tiers.tier_on(study_idx).value,
        study_idx,
    )
    return [row["key"] for row in rows]


async def insert_new_entities_metadata_batch(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    caller_idx: int,
    entries: Sequence[tuple[int, Sequence[ResolvedFieldValue]]],
) -> bool:
    """Write the resolved metadata of many entities CREATED IN THIS TRANSACTION
    in a few statements, instead of a savepoint and an INSERT per value.

    Every entry must have passed `preflight_sample_metadata` under the caller's
    tiers. No value is checked here: an entity created in this transaction has
    no field exception row that could hide one of its values.

    `write_resolved_metadata_entries` wraps every value in its own SAVEPOINT so
    a rejected INSERT can be diagnosed field by field; that is ~1.4 ms per value,
    where one batched INSERT of the same rows is ~0.04 ms with every trigger
    still firing. This is the batched write, inside ONE savepoint: each global
    field's study-local row is minted once, then one executemany per value
    column. Entities created in this transaction cannot already hold a value in
    any slot, so the batch needs no per-slot diagnosis on its success path.

    Returns True when everything was written. On a database error that is not
    transient, the savepoint rolls back -- the mints and every inserted value
    -- and this returns False; the caller then writes entity by entity through
    `write_resolved_metadata_entries`, whose per-value savepoints raise the
    same diagnosed error, for the same value, that the batch would otherwise
    have hidden. A transient error (deadlock, serialization, a cancelled
    statement) re-raises: replaying slowly would not make it go away.
    """
    require_transaction(conn)
    try:
        async with conn.transaction():
            minted: dict[tuple[int, str], int] = {}
            rows_by_column: dict[str, list[tuple[int, int, object, int]]] = {}
            for entity_idx, resolved_metadata in entries:
                for resolved_field, parsed_value in resolved_metadata:
                    if resolved_field.scope == "global":
                        key = (resolved_field.global_field_idx, resolved_field.canonical_display)
                        if key not in minted:
                            minted[key], _ = await _get_or_create_globally_linked_study_field(
                                conn,
                                spec=spec,
                                study_idx=study_idx,
                                global_field_idx=resolved_field.global_field_idx,
                                display_name=resolved_field.canonical_display,
                                created_by_idx=caller_idx,
                            )
                        field_idx = minted[key]
                    else:
                        field_idx = resolved_field.study_field_idx
                    value_column, bound_value = _resolve_value_column_and_bind(
                        parsed_value, resolved_field.data_type
                    )
                    rows_by_column.setdefault(value_column, []).append(
                        (entity_idx, field_idx, bound_value, caller_idx)
                    )
            # Identifiers are module constants (spec fields, value-column names
            # from _resolve_value_column_and_bind), never caller input.
            for value_column, rows in rows_by_column.items():
                await conn.executemany(
                    f"INSERT INTO {spec.metadata_table} ("
                    f"    {spec.entity_key_column}, {spec.study_field_idx_column},"
                    f"    {value_column}, created_by_idx"
                    f") VALUES ($1, $2, $3, $4)",
                    rows,
                )
    except asyncpg.TransactionRollbackError, asyncpg.QueryCanceledError:
        raise
    except asyncpg.PostgresError:
        return False
    return True


async def write_sample_metadata(
    conn: asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    metadata: Mapping[str, str],
    caller_idx: int,
    allow_local: bool,
    tiers: CallerMetadataTiers,
    known_missing_reasons: Mapping[str, int] | None = None,
    on_conflict: MetadataConflictMode = "raise",
    global_internal_names: bool = False,
) -> list[SampleMetadataFieldResult]:
    """Resolve, validate, and write one entity's metadata against study_idx.

    Writes globally-linked entries always, and — when allow_local — values into
    *existing* study-local fields; no study field is created here beyond the
    study-local row a global write mints on first use. Returns one
    SampleMetadataFieldResult per input field in the caller's metadata key
    order, each carrying whether the field resolved global vs local and what the
    write did to its slot.

    known_missing_reasons pre-supplies the marker set when the caller has
    already resolved a superset for other text; None resolves it here from
    the metadata values alone. allow_local False accepts only global fields,
    True also writes existing local ones. global_internal_names keys global
    fields on internal_name rather than display_name (globals only; local fields
    are always keyed on display_name). on_conflict: "raise" (default) fails on a
    slot collision, "upsert" overwrites the caller's own study's value. tiers
    is the caller's, which bounds the fields and values the write may touch.

    Caller owns the transaction (require_transaction raises otherwise) so
    every validation and write error propagates and rolls partial state back.
    """
    # Fail-fast: the batched writes must share one transaction so a partial
    # failure rolls back atomically.
    require_transaction(conn)

    # Resolve missing-reason markers from the metadata values unless the
    # caller already resolved a superset for its own text (e.g. an owner-id).
    if known_missing_reasons is None:
        candidate_texts = {v.strip() for v in metadata.values()}
        known_missing_reasons = await fetch_missing_value_reason_idxs_by_names(
            conn, candidate_texts
        )

    # Validate + parse every entry against the study's global and existing
    # study-local fields; any unresolvable/conflicting case raises pre-write.
    # The returned list is already in caller input order.
    resolved_metadata = await preflight_sample_metadata(
        conn,
        spec=spec,
        study_idx=study_idx,
        metadata=metadata,
        known_missing_reasons=known_missing_reasons,
        allow_local=allow_local,
        global_internal_names=global_internal_names,
        tiers=tiers,
    )

    return await write_resolved_metadata_entries(
        conn,
        spec=spec,
        entity_idx=entity_idx,
        study_idx=study_idx,
        caller_idx=caller_idx,
        resolved_metadata=resolved_metadata,
        tiers=tiers,
        on_conflict=on_conflict,
    )

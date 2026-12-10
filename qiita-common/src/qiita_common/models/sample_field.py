"""Entity-agnostic wire shapes for the sample field surfaces — the study-local
field create/read shapes and the global field registry read shape.

Each sample-family-specific entity specializes these by redeclaring only the idx
fields that carry its entity-qualified name on the wire; every other column,
and the purely-local vs globally-linked mode coupling, lives here.
"""

from enum import StrEnum
from typing import Annotated, ClassVar, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models._base import NonBlankName, NonBlankText, PatchRequestModel
from qiita_common.models.reference import FieldDataType, Tier

# Attribute names of the two idx fields each entity subclass re-declares with
# its own wire alias.
STUDY_FIELD_IDX_ATTR = "study_field_idx"
GLOBAL_FIELD_IDX_ATTR = "global_field_idx"

# The *_global_field.internal_name CHECK.
GLOBAL_FIELD_INTERNAL_NAME_PATTERN = r"^[a-z][a-z0-9_]*$"

# The value kinds a unique-in-study field may carry through the wire
# (not necessarily the same as what the database may store)
UNIQUE_IN_STUDY_DATA_TYPES = frozenset({FieldDataType.TEXT})

# Attributes a globally-linked study field may not carry, for three different
# reasons: data_type / required / terminology_idx live on the global-field row
# and resolve from it at read time; tier_override has no global counterpart to
# inherit, the global row carrying default_tier instead; unique_in_study is
# unavailable, no single study owning the grouping it would enforce. A tuple,
# not a set, because the order is the order a rejection lists them in.
NOT_SETTABLE_ON_LINKED_FIELD = (
    "data_type",
    "required",
    "terminology_idx",
    "tier_override",
    "unique_in_study",
)


# Defined here so the wire models and the repository layer share one definition.
type MetadataFieldScope = Literal["global", "local"]

# The name a metadata key is matched on for a global field.
type FieldKeyColumn = Literal["display_name", "internal_name"]

# Which catalog a near-match name came from: the global fields' names, or the
# study's own field names. Not MetadataFieldScope, though the values look alike:
# a scope says which kind of field a value is written through, so a study field
# linked to a global has scope "global", whereas a study field's display_name is
# the study's own name for it, whatever the field is linked to.
type FieldNameSource = Literal["global", "study"]


class FieldNearMatch(BaseModel):
    """A field name that a name matching no field resembles (a column header, or
    an owner_biosample_id field name): a global field's display_name or
    internal_name, or a study field's display_name."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    source: FieldNameSource
    name_kind: FieldKeyColumn


def derive_metadata_field_scope(global_link: object) -> MetadataFieldScope:
    """Map a nullable global-linkage marker to the scope it implies.

    A global-linkage marker is a value that is populated when the field is
    globally linked and null when it is purely local: a row's FK to a global
    field, or the linked global field's internal_name carried alongside it.
    Callers pass whichever one their own type holds. A global field's own idx is
    not such a marker -- it is never null, so it distinguishes nothing.
    """
    return "global" if global_link is not None else "local"


def field_wire_name(model: type[BaseModel], attr: str) -> str:
    """Return the wire spelling of one of model's fields: the alias it declares
    for that field, or the attribute name itself when it declares none.

    Callers naming a field on the wire must resolve it through here rather than
    reading .alias directly — a model that leaves a field unaliased carries
    alias None, which is usable neither as a payload key nor as a message
    token.
    """
    declared_alias = model.model_fields[attr].alias
    return declared_alias or attr


def unique_in_study_rejection_reason(
    *, data_type: FieldDataType | None, is_globally_linked: bool
) -> str | None:
    """Return why a field of this shape may not carry unique_in_study, or None
    when it may.

    A globally-linked field is refused because one metadata row through a global
    field is shared by every study linked to it, so no single study owns the
    grouping the flag would enforce. Types not included in UNIQUE_IN_STUDY_DATA_TYPES
    are ineligible.

    Callers supply the shape from wherever they hold it — a request body on a
    create, and on an edit the type the field ends that request at, which the
    stored row gives unless the same body redeclared it — so the rule is stated
    here and nowhere else.
    """
    if is_globally_linked:
        return "unique_in_study is unavailable on a globally-linked field"
    if data_type not in UNIQUE_IN_STUDY_DATA_TYPES:
        eligible = ", ".join(sorted(t.value for t in UNIQUE_IN_STUDY_DATA_TYPES))
        return f"unique_in_study requires data_type to be one of: {eligible}"
    return None


class SampleStudyFieldCreateRequest(BaseModel):
    """Body for a study-local field create — mints a field definition on one
    study (no metadata value is written).

    The global-field link discriminates two mutually-exclusive modes.
    If omitted, purely-local: data_type is required, plus optional required /
    terminology_idx / tier_override / unique_in_study. If set, globally-linked:
    only display_name (+ optional description); every attribute named by
    NOT_SETTABLE_ON_LINKED_FIELD must be omitted, each for the reason given
    there. data_type / required / terminology_idx come back on the response
    resolved to the global field's values.
    """

    model_config = ConfigDict(extra="forbid")

    display_name: NonBlankName
    description: NonBlankText | None = None
    global_field_idx: Annotated[int, Field(gt=0)] | None = None
    data_type: FieldDataType | None = None
    required: bool | None = None
    terminology_idx: Annotated[int, Field(gt=0)] | None = None
    tier_override: Tier | None = None
    unique_in_study: bool | None = None

    @model_validator(mode="after")
    def _validate_mode_coupling(self) -> SampleStudyFieldCreateRequest:
        global_fk_name = field_wire_name(type(self), GLOBAL_FIELD_IDX_ATTR)

        # Linked mode: the inherited columns live on the global-field row and
        # must be NULL on the study-field row, so reject them at the wire.
        if self.global_field_idx is not None:
            forbidden = [
                name for name in NOT_SETTABLE_ON_LINKED_FIELD if getattr(self, name) is not None
            ]
            if forbidden:
                raise ValueError(
                    f"{global_fk_name} links to a global field; "
                    f"{', '.join(forbidden)} must be omitted"
                )
            return self

        # Local mode: data_type is required here (stricter than the DB default)
        # and terminology_idx is present iff the type is terminology.
        if self.data_type is None:
            raise ValueError(f"data_type is required when {global_fk_name} is omitted")
        if (self.data_type is FieldDataType.TERMINOLOGY) != (self.terminology_idx is not None):
            raise ValueError("terminology_idx must be set iff data_type is 'terminology'")
        if self.unique_in_study:
            reason = unique_in_study_rejection_reason(
                data_type=self.data_type, is_globally_linked=False
            )
            if reason is not None:
                raise ValueError(reason)
        return self


class SampleStudyFieldResponse(BaseModel):
    """One study-local field definition.

    Carries every stored column. For a globally-linked row, data_type /
    required / terminology_idx are the values inherited from the global-field
    row (resolved at read time), so they are always populated even though the
    study-field columns are NULL. tier_override is instead always None on a
    linked row: a global field carries default_tier, so there is nothing per-study
    to override. internal_name and default_tier belong to the global field, not
    to this row, and are excluded. unique_in_study is always False on a linked
    row, which is the stored value rather than a resolved one.
    """

    study_field_idx: Annotated[int, Field(gt=0)]
    study_idx: Annotated[int, Field(gt=0)]
    global_field_idx: Annotated[int, Field(gt=0)] | None
    display_name: str
    description: str | None
    data_type: FieldDataType
    required: bool
    terminology_idx: Annotated[int, Field(gt=0)] | None
    tier_override: Tier | None
    unique_in_study: bool
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    updated_at: AwareDatetime


class SampleGlobalFieldResponse(BaseModel):
    """One global field definition.

    Carries every stored column. terminology_idx is populated exactly when
    data_type is terminology.
    """

    global_field_idx: Annotated[int, Field(gt=0)]
    internal_name: str
    display_name: str
    description: str | None
    data_type: FieldDataType
    default_tier: Tier
    required: bool
    terminology_idx: Annotated[int, Field(gt=0)] | None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime


class SampleStudyFieldPatchRequest(PatchRequestModel):
    """Body for a study-local field edit — the columns a study may change on a
    definition it already minted.

    The global-field link is absent on purpose: changing it rewrites the
    meaning of every value already stored through the field. data_type admits
    exactly one target, text; the route moves the stored values as it changes
    the declaration, and qiita.widen_study_field_to_text states why the two are
    inseparable and why no other target is offered. A terminology value has no
    text form and is refused there.

    unique_in_study is checked against the type the field ends this request at,
    which a widen in the same body may have changed. required and tier_override
    are only meaningful on a purely-local row, which the route establishes from
    the row it read.
    """

    # Not "columns declared NOT NULL": required is nullable on a study-field
    # row, holding NULL when the value is inherited from a linked global field.
    # These are the fields an explicit null says nothing with, so sending one
    # is a malformed request rather than an erasure.
    NOT_NULL_FIELDS: ClassVar[frozenset[str]] = frozenset(
        {"display_name", "required", "unique_in_study", "data_type"}
    )

    display_name: NonBlankName | None = None
    description: NonBlankText | None = None
    required: bool | None = None
    tier_override: Tier | None = None
    unique_in_study: bool | None = None
    data_type: Literal[FieldDataType.TEXT] | None = None


class SampleFieldExceptionPutRequest(BaseModel):
    """Body for setting the field exception on one biosample's or prep_sample's
    value of one field: the tier that the value then requires, and why.

    A full replacement: both attributes are required, on a create and on a
    replace alike. The route says when If-Match is needed and what tier an
    exception must exceed.
    """

    model_config = ConfigDict(extra="forbid")

    tier_override: Tier
    reason: Annotated[NonBlankText, Field(max_length=MAX_REASON_LENGTH)]


class SampleFieldExceptionResponse(BaseModel):
    """One field exception.

    keyed_on says what it follows: "global" for a field linked to a global
    field, where it restricts the value in every study that links that field,
    and "local" for a purely-local field. The table admits a NULL reason on a
    row that something other than the route wrote.
    created_by_idx names who first set the exception, and updated_by_idx who set
    its current tier and reason.
    """

    tier_override: Tier
    reason: str | None
    keyed_on: MetadataFieldScope
    created_by_idx: Annotated[int, Field(gt=0)]
    updated_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    updated_at: AwareDatetime


class GlobalFieldTermsRefusal(StrEnum):
    """The `reason` code of the 409 refusing to list a global field's terms."""

    # The field's data type is not terminology, so it has no terms.
    NO_TERMINOLOGY = "no_terminology"
    # The field's terminology holds more terms than one response lists.
    TOO_MANY_TERMS = "too_many_terms"

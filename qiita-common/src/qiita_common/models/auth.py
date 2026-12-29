"""Auth surface models: API-token mint / list, the CLI login exchange, the
admin service-account and principal-management bodies, the /auth/whoami
discriminated union, and the audit-event / revoke responses."""

from typing import Annotated, Final, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

from qiita_common.auth_constants import (
    MAX_NAME_LENGTH,
    PAT_MAX_TTL_DAYS,
    SERVICE_TOKEN_MAX_TTL_DAYS,
    SystemRole,
    TokenOrigin,
)
from qiita_common.models._base import MAX_NATURAL_KEY_LOOKUP_VALUES, LookupEmail
from qiita_common.models.terms import TermsAcceptanceState

# ============================================================================
# Auth: API token mint / list models
# ============================================================================


class ApiTokenMintRequest(BaseModel):
    """Body for POST /api/v1/auth/pat (humans) and POST /api/v1/admin/service-account (workers).

    `scopes=None` means "default to the principal's full role ceiling" (humans
    only — service accounts must always specify scopes explicitly).
    `ttl_days=None` means "default to QIITA_TOKEN_DEFAULT_TTL_DAYS"; max 365.
    """

    label: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    scopes: list[str] | None = None
    ttl_days: Annotated[int, Field(gt=0, le=PAT_MAX_TTL_DAYS)] | None = None


class ApiTokenMintResponse(BaseModel):
    """Returned exactly once at mint time. The `token` field is the plaintext;
    capture it now and never log it. Subsequent requests retrieve only metadata
    via ApiTokenSummary."""

    token: str  # plaintext qk_... — shown once, never persisted past this response
    token_idx: Annotated[int, Field(gt=0)]
    label: str
    scopes: list[str]
    expires_at: AwareDatetime | None
    created_at: AwareDatetime


class ApiTokenSummary(BaseModel):
    """Returned by GET /api/v1/auth/token — metadata only, no plaintext or hash."""

    token_idx: Annotated[int, Field(gt=0)]
    label: str
    scopes: list[str]
    # The mint path (`qiita.api_token.origin`; see `TokenOrigin`).
    origin: TokenOrigin
    expires_at: AwareDatetime | None
    revoked_at: AwareDatetime | None
    last_used_at: AwareDatetime | None
    created_at: AwareDatetime


class CliLoginExchangeRequest(BaseModel):
    """Body for POST /api/v1/auth/cli-exchange.

    The CLI redeems a one-time `ot_code` it captured from the AuthRocket
    handoff redirect. Server consumes the row atomically and returns the
    PAT plaintext exactly once via ApiTokenMintResponse.
    """

    ot_code: str = Field(min_length=16, max_length=128)


# ============================================================================
# Auth: admin-surface models
# ============================================================================


class ServiceAccountCreate(BaseModel):
    """Body for POST /api/v1/admin/service-account.

    Scopes are required (no implicit ceiling for service kind) — admins
    must explicitly state what the worker is allowed to do. ttl_days=None
    means no expiry; service tokens are typically long-lived and rotated
    by an out-of-band runbook.
    """

    name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    description: str | None = None
    scopes: list[str] = Field(min_length=1)
    ttl_days: Annotated[int, Field(gt=0, le=SERVICE_TOKEN_MAX_TTL_DAYS)] | None = None
    label: str = Field(min_length=1, max_length=MAX_NAME_LENGTH, default="initial")


class ServiceAccountCreateResponse(BaseModel):
    """Returned exactly once at service-account creation. Captures both the
    new principal/service identity and the freshly-minted token."""

    principal_idx: Annotated[int, Field(gt=0)]
    name: str
    description: str | None
    token: str  # plaintext qk_... — shown once
    token_idx: Annotated[int, Field(gt=0)]
    scopes: list[str]
    expires_at: AwareDatetime | None
    created_at: AwareDatetime


# ---------------------------------------------------------------------------
# /auth/whoami — discriminated union over principal kind
# ---------------------------------------------------------------------------


class WhoAmIHumanResponse(BaseModel):
    """`/auth/whoami` response when a HumanUser is authenticated."""

    kind: Literal["human"]
    principal_idx: Annotated[int, Field(gt=0)]
    email: str
    system_role: str
    scopes: list[str]
    profile_complete: bool
    # Whether this caller has accepted the current terms of use; the API refuses a
    # human's other requests until they have (`auth.terms_gate`).
    terms_acceptance: TermsAcceptanceState


class WhoAmIServiceResponse(BaseModel):
    """`/auth/whoami` response when a ServiceAccount is authenticated."""

    kind: Literal["service"]
    principal_idx: Annotated[int, Field(gt=0)]
    name: str
    scopes: list[str]


class WhoAmIAnonymousResponse(BaseModel):
    """`/auth/whoami` response for an unauthenticated caller."""

    kind: Literal["anonymous"]


# Discriminated union — Pydantic / OpenAPI dispatch on the `kind` field.
WhoAmIResponse = Annotated[
    WhoAmIHumanResponse | WhoAmIServiceResponse | WhoAmIAnonymousResponse,
    Field(discriminator="kind"),
]


class PrincipalDisabledUpdate(BaseModel):
    """Body for PATCH /api/v1/admin/principal/{idx}/disabled.

    `disabled=true` requires `reason` (audit-trail). `disabled=false` is
    the round-trip back to active and leaves the audit columns NULL via
    the principal_disabled_consistent CHECK.
    """

    disabled: bool
    reason: str | None = None


class PrincipalRetiredUpdate(BaseModel):
    """Body for PATCH /api/v1/admin/principal/{idx}/retired.

    Retirement is terminal (CHECK forbids active → retired → active);
    `reason` is required for the audit trail.
    """

    reason: str = Field(min_length=1)


class PrepSampleRetiredUpdate(BaseModel):
    """Body for PATCH /api/v1/prep-sample/{idx}/retired.

    Reversible operator disposition (unlike the terminal principal retire): set
    `retired=true` to drop an empty / failed-yield well out of a pool's active
    set, or `retired=false` to un-retire a misclassified one. `reason` is the
    optional retire_reason (only meaningful when retiring; the DB CHECK requires
    retired_by_idx/retired_at when retired=true and forbids them otherwise, both
    populated/cleared by the route).
    """

    retired: bool
    reason: str | None = None


class PrincipalSystemRoleUpdate(BaseModel):
    """Body for PATCH /api/v1/admin/principal/{idx}/system-role.

    `use_enum_values=True` so `model_dump()` returns the lowercase string
    (e.g. `"user"`) rather than the `SystemRole` member — preserves the
    JSON-serialized contract that pre-dated the StrEnum migration.
    """

    model_config = ConfigDict(use_enum_values=True)

    system_role: SystemRole
    reason: str | None = None


class PrincipalDeleteRequest(BaseModel):
    """Body for POST /api/v1/admin/principal/{idx}/delete. `reason` must not be
    blank; it is recorded in the audit event, which cannot be edited or deleted
    afterwards, so it should not identify the person."""

    model_config = ConfigDict(extra="forbid")

    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class PrincipalDeleteResponse(BaseModel):
    """What POST /api/v1/admin/principal/{idx}/delete removed."""

    principal_idx: Annotated[int, Field(gt=0)]
    revoked_token_idxs: list[int]
    removed_study_access_count: Annotated[int, Field(ge=0)]


# The value of `study_idxs` that selects every study.
ALL_STUDIES: Final = "all"

# The studies a transfer takes: every one, or a list.
StudySelection = (
    Literal["all"]
    | Annotated[
        list[Annotated[int, Field(gt=0)]],
        Field(min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES),
    ]
)


class PrincipalTransferOwnershipRequest(BaseModel):
    """Body for POST /api/v1/admin/principal/{idx}/transfer-ownership. The path names
    the user the studies are taken from, `to_principal_idx` the recipient.
    `study_idxs` is "all" or the studies to move, and has no default. `reason` must not
    be blank; it is recorded in the audit event, which cannot be edited or deleted
    afterwards, so it should not identify the person."""

    model_config = ConfigDict(extra="forbid")

    to_principal_idx: Annotated[int, Field(gt=0)]
    study_idxs: StudySelection
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class TransferredStudyResponse(BaseModel):
    """A study a transfer moved. `was_owner` is false when the user was `admin` on a
    study someone else owns: that right moved, and the study's owner did not change."""

    study_idx: Annotated[int, Field(gt=0)]
    export_entity_id: str
    was_owner: bool


class PrincipalBlockerResponse(BaseModel):
    """Records of one kind that refuse the delete of a user's account: how many, and
    the lowest idxs."""

    count: Annotated[int, Field(gt=0)]
    idxs: list[int]


class PrincipalTransferOwnershipResponse(BaseModel):
    """What POST /api/v1/admin/principal/{idx}/transfer-ownership moved. `remaining` is
    what the user still holds that refuses the delete of their account, by the kinds
    that delete's 409 names. It includes the studies whose principal investigator they
    are."""

    from_principal_idx: Annotated[int, Field(gt=0)]
    to_principal_idx: Annotated[int, Field(gt=0)]
    studies: list[TransferredStudyResponse]
    biosample_count: Annotated[int, Field(ge=0)]
    remaining: dict[str, PrincipalBlockerResponse]


class PrincipalLookupRequest(BaseModel):
    """Body for POST /api/v1/admin/principal/lookup-by-email. A body, not a
    query parameter, so the email stays out of access logs."""

    model_config = ConfigDict(extra="forbid")

    email: LookupEmail


class PrincipalLookupResponse(BaseModel):
    """Response for POST /api/v1/admin/principal/lookup-by-email."""

    principal_idx: Annotated[int, Field(gt=0)]
    system_role: SystemRole
    disabled: bool
    retired: bool


class AuthEventResponse(BaseModel):
    """One row from GET /api/v1/admin/audit."""

    event_idx: Annotated[int, Field(gt=0)]
    event_type: str
    principal_idx: int | None
    actor_principal_idx: int | None
    detail: dict
    occurred_at: AwareDatetime


class RevokeAllTokensResponse(BaseModel):
    """The outcome of revoking a principal's tokens over one selection (every
    token, or those of one origin): the tokens this call revoked, and how many
    tokens of the same selection were revoked before it."""

    revoked_token_idxs: list[int]
    already_revoked_count: int

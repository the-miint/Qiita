"""Auth: user-management models."""

from enum import StrEnum
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, EmailStr, Field, field_validator
from pydantic.json_schema import SkipJsonSchema

from qiita_common.auth_constants import MAX_NAME_LENGTH

# ORCID iD format: four groups of four digits separated by hyphens, with the
# final character optionally being 'X' (the ISO 7064 mod-11-2 checksum).
# See https://orcid.org/.
ORCID_PATTERN = r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$"


# The three StrEnums below hold the values the web interface's Settings store
# in the profile; nothing else in Qiita reads them. Each mirrors a CHECK on
# qiita.user (`user_ui_language_check`, `user_ui_color_scheme_check`,
# `user_ui_density_check`), and a db-tier test compares them. They are
# TEXT/CHECK, not Postgres ENUMs: see CLAUDE.md "Enum parity". Each has an
# explicit '' member, the column default, meaning not set, so a fresh user's
# row validates.

# What a user sees for UiColorScheme.UNSET.
UI_COLOR_SCHEME_UNSET_LABEL = "Match my device"


class UiLanguage(StrEnum):
    """The interface language; mirrors `user_ui_language_check`."""

    UNSET = ""
    EN_US = "en-US"
    ES_MX = "es-MX"


class UiColorScheme(StrEnum):
    """The color scheme; mirrors `user_ui_color_scheme_check`. UNSET is shown
    as UI_COLOR_SCHEME_UNSET_LABEL."""

    UNSET = ""
    LIGHT = "light"
    DARK = "dark"
    HIGH_CONTRAST = "high_contrast"
    CLASSIC = "classic"


class UiDensity(StrEnum):
    """The layout density; mirrors `user_ui_density_check`."""

    UNSET = ""
    COMFORTABLE = "comfortable"
    COMPACT = "compact"


class UserCreate(BaseModel):
    """Body for POST /api/v1/user — admin creates a user."""

    display_name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    email: EmailStr
    affiliation: str = ""
    address: str = ""
    phone: str = ""
    orcid: Annotated[str | None, Field(pattern=ORCID_PATTERN)] = None
    receive_processing_emails: bool = True


class UserUpdate(BaseModel):
    """Body for PATCH /api/v1/user/me. Excludes email and status — those are
    immutable through the self-service path. Email-change requires a separate
    flow (re-verify via OIDC); status changes are admin-only."""

    # orcid is the one nullable column: null clears it. For every other field
    # None is the omitted-field default, never a value the caller may send
    # (the validator below refuses it), so the JSON schema leaves it out.
    affiliation: str | SkipJsonSchema[None] = None
    address: str | SkipJsonSchema[None] = None
    phone: str | SkipJsonSchema[None] = None
    orcid: Annotated[str | None, Field(pattern=ORCID_PATTERN)] = None
    receive_processing_emails: bool | SkipJsonSchema[None] = None
    ui_language: UiLanguage | SkipJsonSchema[None] = None
    ui_color_scheme: UiColorScheme | SkipJsonSchema[None] = None
    ui_density: UiDensity | SkipJsonSchema[None] = None
    ui_show_cli_commands: bool | SkipJsonSchema[None] = None

    @field_validator(
        "affiliation",
        "address",
        "phone",
        "receive_processing_emails",
        "ui_language",
        "ui_color_scheme",
        "ui_density",
        "ui_show_cli_commands",
        mode="before",
    )
    @classmethod
    def _not_null(cls, value: object) -> object:
        """None means "leave unchanged" only by omission: the columns are NOT
        NULL, so an explicit null is refused here as a 422 instead of reaching
        the UPDATE. '' clears a text field."""
        if value is None:
            raise ValueError("must not be null; omit the field to leave it unchanged")
        return value


class UserResponse(BaseModel):
    """Returned by user-management endpoints."""

    principal_idx: Annotated[int, Field(gt=0)]
    display_name: str
    email: EmailStr
    affiliation: str
    address: str
    phone: str
    orcid: str | None
    receive_processing_emails: bool
    profile_complete: bool
    ui_language: UiLanguage
    ui_color_scheme: UiColorScheme
    ui_density: UiDensity
    ui_show_cli_commands: bool
    created_at: AwareDatetime
    updated_at: AwareDatetime

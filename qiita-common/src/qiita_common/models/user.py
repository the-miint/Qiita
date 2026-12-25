"""Auth: user-management models."""

from enum import StrEnum
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, EmailStr, Field, field_validator

from qiita_common.auth_constants import MAX_NAME_LENGTH

# ORCID iD format: four groups of four digits separated by hyphens, with the
# final character optionally being 'X' (the ISO 7064 mod-11-2 checksum).
# See https://orcid.org/.
ORCID_PATTERN = r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$"


# The three display-preference StrEnums below mirror the CHECK constraints
# on `qiita.user.ui_language`, `ui_color_scheme` and `ui_density` in
# db/migrations/20261225000002_user_ui_preferences.sql. Stored as TEXT/CHECK,
# not a Postgres ENUM; see CLAUDE.md "Enum parity". Keep both sides in sync by
# hand (qiita-control-plane/tests/test_user_ui_preferences_schema.py compares
# them). Each has an explicit '' member, the column default, meaning the user
# has not chosen one, so a fresh user's row validates.


class UiLanguage(StrEnum):
    """The web UI's language; mirrors the `user_ui_language_check` CHECK."""

    UNSET = ""
    EN_US = "en-US"
    ES_MX = "es-MX"


class UiColorScheme(StrEnum):
    """The web UI's color scheme; mirrors the `user_ui_color_scheme_check`
    CHECK. UNSET is shown as "Match my device"."""

    UNSET = ""
    LIGHT = "light"
    DARK = "dark"
    HIGH_CONTRAST = "high_contrast"
    CLASSIC = "classic"


class UiDensity(StrEnum):
    """The web UI's layout density; mirrors the `user_ui_density_check` CHECK."""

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

    affiliation: str | None = None
    address: str | None = None
    phone: str | None = None
    orcid: Annotated[str | None, Field(pattern=ORCID_PATTERN)] = None
    receive_processing_emails: bool | None = None
    ui_language: UiLanguage | None = None
    ui_color_scheme: UiColorScheme | None = None
    ui_density: UiDensity | None = None
    ui_show_cli_commands: bool | None = None

    @field_validator(
        "ui_language", "ui_color_scheme", "ui_density", "ui_show_cli_commands", mode="before"
    )
    @classmethod
    def _preference_not_null(cls, value: object) -> object:
        """None means "leave unchanged" only by omission: the columns are NOT
        NULL, so an explicit null is refused here as a 422 instead of reaching
        the UPDATE. '' clears a text preference."""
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

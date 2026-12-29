"""Auth: user-management models."""

from enum import StrEnum
from typing import Annotated, Any

from pydantic import AwareDatetime, BaseModel, EmailStr, Field, field_validator, model_validator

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


class UiLanguage(StrEnum):
    """The interface language; mirrors `user_ui_language_check`."""

    UNSET = ""
    EN_US = "en-US"
    ES_MX = "es-MX"


class UiColorScheme(StrEnum):
    """The color scheme; mirrors `user_ui_color_scheme_check`."""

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


def _drop_default(schema: dict[str, Any]) -> None:
    schema.pop("default", None)


def _omitted() -> Any:
    """A None default that marks the field as omitted (exclude_unset leaves it
    out of the UPDATE) and that the JSON schema does not show, since a caller
    may not send null."""
    return Field(default=None, json_schema_extra=_drop_default)


# The name of `UserUpdate.fill_empty`, the flag that asks for the once-only fill of
# the UI settings (`qiita_control_plane.routes.user._fill_empty`).
FILL_EMPTY_FIELD = "fill_empty"

# The fields `UserUpdate.fill_empty` may come with: the Settings a visitor can choose
# before signing in.
UI_FILL_FIELDS = frozenset({"ui_language", "ui_color_scheme", "ui_density"})


class UserUpdate(BaseModel):
    """Body for PATCH /api/v1/user/me. Excludes email and status — those are
    immutable through the self-service path. Email-change requires a separate
    flow (re-verify via OIDC); status changes are admin-only.

    `fill_empty: true` asks for the once-only copy of the Settings chosen before
    sign-in (`routes.user.patch_me` says what it does); it comes only with fields in
    `UI_FILL_FIELDS`, or none. `fill_empty: false` is the same as leaving it out."""

    # orcid is the one nullable column: null clears it. Every other field is
    # typed without None, so a bad value gets one error at its own loc; None is
    # only the omitted-field default (see _omitted), and _not_null refuses an
    # explicit null.
    affiliation: str = _omitted()
    address: str = _omitted()
    phone: str = _omitted()
    orcid: Annotated[str | None, Field(pattern=ORCID_PATTERN)] = None
    receive_processing_emails: bool = _omitted()
    ui_language: UiLanguage = _omitted()
    ui_color_scheme: UiColorScheme = _omitted()
    ui_density: UiDensity = _omitted()
    ui_show_cli_commands: bool = _omitted()
    fill_empty: bool = _omitted()

    @field_validator(
        "affiliation",
        "address",
        "phone",
        "receive_processing_emails",
        "ui_language",
        "ui_color_scheme",
        "ui_density",
        "ui_show_cli_commands",
        FILL_EMPTY_FIELD,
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

    @model_validator(mode="after")
    def _fill_empty_takes_only_ui_fields(self) -> UserUpdate:
        if self.fill_empty:
            others = self.model_fields_set - {FILL_EMPTY_FIELD} - UI_FILL_FIELDS
            if others:
                raise ValueError(
                    f"{FILL_EMPTY_FIELD} takes only {sorted(UI_FILL_FIELDS)};"
                    f" also got {sorted(others)}"
                )
        return self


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
    # When the Settings chosen before sign-in stopped being able to fill the
    # profile: when their once-only fill of the UI settings ran
    # (`UserUpdate.fill_empty`), set even when it filled nothing, or when the user
    # first set a UI setting themselves (`qiita_control_plane.routes.user.patch_me`),
    # or, for a user whose profile held one when the column was added, when it was
    # added; None until then. Once set, no fill runs.
    ui_preferences_settled_at: AwareDatetime | None
    created_at: AwareDatetime
    updated_at: AwareDatetime

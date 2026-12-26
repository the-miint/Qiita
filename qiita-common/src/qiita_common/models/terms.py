"""Terms-of-use models: the anonymous terms route's answer, the acceptance body
and answer, and the three-valued acceptance state `whoami` reports."""

from enum import StrEnum

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class TermsAcceptanceState(StrEnum):
    """Whether a human principal has accepted the current terms of use.

    `terms_unavailable` means the control plane could not read a usable terms
    file at startup, so no version exists to have accepted. No Postgres twin: it
    is derived per request from `qiita.terms_acceptance` and the loaded file.
    """

    ACCEPTED = "accepted"
    NOT_ACCEPTED = "not_accepted"
    TERMS_UNAVAILABLE = "terms_unavailable"


class TermsResponse(BaseModel):
    """GET /api/v1/terms: the terms page's link, the wording version, and the terms'
    body, ENA's access-and-benefit-sharing statement and the notice for data users,
    each read from the terms file's marked sections."""

    version: str
    terms_url: str
    terms: str
    abs_statement: str
    data_user_notice: str


# The longest version a caller may send. A control-plane test holds the packaged
# terms file's version to it. The version is a date; the margin leaves room for
# another scheme.
TERMS_VERSION_MAX_LENGTH = 64


class TermsAcceptanceRequest(BaseModel):
    """Body for POST /api/v1/terms/acceptance: the version the user was shown."""

    model_config = ConfigDict(extra="forbid")

    version: str = Field(min_length=1, max_length=TERMS_VERSION_MAX_LENGTH)


class TermsAcceptanceResponse(BaseModel):
    """POST /api/v1/terms/acceptance: the acceptance on record for the caller and
    the current version. `accepted_at` is the first acceptance of that version; a
    repeat acceptance leaves it unchanged."""

    version: str
    accepted_at: AwareDatetime

"""The terms-of-use gate: whether a human has accepted the current terms
(`terms_acceptance_state`), and how a request by a human who has not proceeds on
each route that resolves a principal (`gate_human`). Which work is outside the
gate is in `docs/auth.md`, "Terms of use".
"""

from enum import StrEnum

import asyncpg
from fastapi import HTTPException, Request
from qiita_common.api_paths import (
    PATH_PREP_PROTOCOL_ROOT,
    PATH_REFERENCE_ROOT,
    URL_AUTH_CLI_EXCHANGE,
    URL_AUTH_HANDOFF,
    URL_AUTH_LOGIN,
    URL_AUTH_PAT,
    URL_AUTH_TOKEN,
    URL_AUTH_TOKEN_BY_IDX,
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_TOKEN_REVOKE_CURRENT,
    URL_AUTH_WHOAMI,
    URL_BIOSAMPLE_GLOBAL_FIELD_TERM,
    URL_MISSING_VALUE_REASON_LIST,
    URL_PREP_PROTOCOL_PREFIX,
    URL_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_PREFIX,
    URL_STUDY_BY_HANDLE,
    URL_STUDY_PUBLIC,
    URL_TERMS,
    URL_TERMS_ACCEPTANCE,
)
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND
from qiita_common.models import TermsAcceptanceState
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_ADMIN_TRANSLATION,
    PAGE_HOME,
    PAGE_LOGOUT,
    PAGE_REFERENCE,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STAY_SIGNED_IN,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_LIST,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
    PAGE_TERMS,
    PAGE_TERMS_ACCEPT,
    PAGE_TICKET,
    PAGE_TICKET_DISMISS,
    PAGE_TICKET_LIST,
    PAGE_TICKET_RERUN,
    PAGE_TICKET_STATUS,
    PAGE_WORKFLOW,
)

from ..config import Settings
from ..deps import get_db_pool, get_settings
from ..root_paths import (
    DOCS_OAUTH2_REDIRECT_PATH,
    DOCS_PATH,
    HEALTH_PATH,
    HEALTHZ_PATH,
    OPENAPI_PATH,
    REDOC_PATH,
)
from ..route_walk import dispatched_route_path
from ..terms import Terms, TermsUnavailable, load_app_terms


class TermsRoutePolicy(StrEnum):
    """How a route that resolves a principal answers a human who has not accepted.

    `caller`: as that human, because the route is how they accept, read their own
    state, or list and revoke their tokens. `anonymous`: as an anonymous caller,
    because the route also answers anonymous callers. Every other route refuses
    them.
    """

    CALLER = "caller"
    ANONYMOUS = "anonymous"


# (method, path) of each route that resolves a principal and does not refuse a
# human who has not accepted. A route added here must resolve a principal; one that
# does not belongs in TERMS_ROUTES_WITHOUT_PRINCIPAL. A route-coverage test walks
# every route of the app and fails on a route that resolves no principal and is in
# neither list.
TERMS_ROUTE_EXCEPTIONS: dict[tuple[str, str], TermsRoutePolicy] = {
    ("GET", URL_AUTH_WHOAMI): TermsRoutePolicy.CALLER,
    ("POST", URL_TERMS_ACCEPTANCE): TermsRoutePolicy.CALLER,
    ("GET", URL_AUTH_TOKEN): TermsRoutePolicy.CALLER,
    ("DELETE", URL_AUTH_TOKEN_BY_IDX): TermsRoutePolicy.CALLER,
    ("POST", URL_AUTH_TOKEN_REVOKE_ALL): TermsRoutePolicy.CALLER,
    ("POST", URL_AUTH_TOKEN_REVOKE_CURRENT): TermsRoutePolicy.CALLER,
    ("GET", f"{URL_REFERENCE_PREFIX}{PATH_REFERENCE_ROOT}"): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_REFERENCE_BY_IDX): TermsRoutePolicy.ANONYMOUS,
    ("GET", f"{URL_PREP_PROTOCOL_PREFIX}{PATH_PREP_PROTOCOL_ROOT}"): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_MISSING_VALUE_REASON_LIST): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_BIOSAMPLE_GLOBAL_FIELD_TERM): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_PREP_SAMPLE_GLOBAL_FIELD_TERM): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_STUDY_PUBLIC): TermsRoutePolicy.ANONYMOUS,
    ("GET", URL_STUDY_BY_HANDLE): TermsRoutePolicy.ANONYMOUS,
}

# Routes that never resolve a principal, so the gate never runs for them: the
# terms themselves; the sign-in routes, which read a JWT or a one-time code in their
# own body; and the pages and probes outside the API. A page reaches the API
# through in-process calls, which the gate covers; which pages a user who has not
# accepted may open is `pages.access`. `POST /auth/pat` mints a token
# before acceptance as the sign-in handoff does; the token it mints is refused like
# any other until the user accepts.
TERMS_ROUTES_WITHOUT_PRINCIPAL: frozenset[tuple[str, str]] = frozenset(
    {
        ("GET", URL_TERMS),
        ("POST", URL_AUTH_PAT),
        ("GET", URL_AUTH_LOGIN),
        ("GET", URL_AUTH_HANDOFF),
        ("POST", URL_AUTH_CLI_EXCHANGE),
        ("GET", PAGE_HOME),
        ("GET", PAGE_SETTINGS),
        ("POST", PAGE_SETTINGS),
        ("POST", PAGE_SETTINGS_PROFILE),
        ("GET", PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS),
        ("POST", PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS),
        ("GET", PAGE_TERMS),
        ("GET", PAGE_TERMS_ACCEPT),
        ("POST", PAGE_TERMS_ACCEPT),
        ("POST", PAGE_LOGOUT),
        ("POST", PAGE_STAY_SIGNED_IN),
        ("GET", PAGE_TICKET_LIST),
        ("GET", PAGE_TICKET),
        ("GET", PAGE_TICKET_STATUS),
        ("GET", PAGE_TICKET_RERUN),
        ("POST", PAGE_TICKET_RERUN),
        ("POST", PAGE_TICKET_DISMISS),
        ("GET", PAGE_STUDY_LIST),
        ("GET", PAGE_STUDY),
        ("POST", PAGE_STUDY_ACCESS),
        ("POST", PAGE_STUDY_TRADITIONAL_KNOWLEDGE),
        ("GET", PAGE_REFERENCE),
        ("GET", PAGE_WORKFLOW),
        ("GET", PAGE_ABOUT),
        ("GET", PAGE_ADMIN_TRANSLATION),
        ("GET", DOCS_PATH),
        ("GET", DOCS_OAUTH2_REDIRECT_PATH),
        ("GET", REDOC_PATH),
        ("GET", OPENAPI_PATH),
        ("GET", HEALTH_PATH),
        ("GET", HEALTHZ_PATH),
    }
)


async def terms_acceptance_state(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    terms: Terms | TermsUnavailable,
    principal_idx: int,
) -> TermsAcceptanceState:
    """Whether this human principal has accepted the current terms version.

    `terms_unavailable` when the terms file could not be used: no version exists to
    have accepted, so no one has accepted it.
    """
    if isinstance(terms, TermsUnavailable):
        return TermsAcceptanceState.TERMS_UNAVAILABLE
    accepted = await pool_or_conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.terms_acceptance"
        " WHERE principal_idx = $1 AND version = $2)",
        principal_idx,
        terms.version,
    )
    return TermsAcceptanceState.ACCEPTED if accepted else TermsAcceptanceState.NOT_ACCEPTED


def terms_contact_clause(settings: Settings) -> str:
    """The clause that ends every message about unavailable terms: where to write."""
    return f"write to {settings.require_contact_email()}"


def terms_unavailable_detail(settings: Settings) -> str:
    """What a caller is told while the terms are unavailable."""
    return (
        "the terms of use are unavailable on this deployment, so Qiita cannot record"
        f" or check their acceptance; {terms_contact_clause(settings)}"
    )


def not_accepted_detail(terms: Terms) -> str:
    """What a human who has not accepted the current terms is told."""
    return (
        f"accept the terms of use (version {terms.version}) before using Qiita:"
        f" run `{TERMS_ACCEPT_COMMAND}`"
    )


class TermsGateOutcome(StrEnum):
    """How a request by a human proceeds past the gate."""

    AS_CALLER = "as_caller"
    AS_ANONYMOUS = "as_anonymous"


def _route_policy(request: Request) -> TermsRoutePolicy | None:
    """The route's entry in TERMS_ROUTE_EXCEPTIONS. A request with no matched route
    has none, so it is refused."""
    path = dispatched_route_path(request)
    if path is None:
        return None
    return TERMS_ROUTE_EXCEPTIONS.get((request.method, path))


async def gate_human(request: Request, principal_idx: int) -> TermsGateOutcome:
    """How a request by this human proceeds, or a 403 when they have not accepted
    the current terms. While the terms are unavailable no one has accepted them, so
    every route the gate covers refuses every human."""
    policy = _route_policy(request)
    if policy is TermsRoutePolicy.CALLER:
        return TermsGateOutcome.AS_CALLER
    terms = load_app_terms(request.app)
    state = await terms_acceptance_state(get_db_pool(request), terms, principal_idx)
    if state is TermsAcceptanceState.ACCEPTED:
        return TermsGateOutcome.AS_CALLER
    if policy is TermsRoutePolicy.ANONYMOUS:
        return TermsGateOutcome.AS_ANONYMOUS
    if isinstance(terms, TermsUnavailable):
        raise HTTPException(status_code=403, detail=terms_unavailable_detail(get_settings(request)))
    raise HTTPException(status_code=403, detail=not_accepted_detail(terms))

"""The terms of use pages.

  - `GET /terms` shows the terms, ENA's access-and-benefit-sharing (ABS)
    statement, the notice for data users and the wording version, read from
    `GET /api/v1/terms` without a token. Anyone may open it.
  - `GET /terms/accept` is the prompt a session's user sees until they accept the
    current terms: the same text, and a form that confirms the ABS statement and
    accepts the version shown. Its language follows the preferences cookie, then
    the browser (the profile's setting applies only once they have accepted).
  - `POST /terms/accept` records the acceptance through `POST /api/v1/terms/acceptance`
    with the version the form showed and goes on to `next` (checked as a path on
    this host) or `/`. In the user's first browser session it also fills the
    profile from the preferences cookie (`merge_preferences_into_profile`).

While the terms are unavailable the API answers 503, and each page says so with the
server's reason, which names `CONTACT_EMAIL`.
"""

import logging
from typing import Any

from fastapi import Query
from markupsafe import Markup
from qiita_common.api_paths import URL_TERMS, URL_TERMS_ACCEPTANCE, URL_USER_ME
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from qiita_common.page_paths import PAGE_HOME, PAGE_TERMS, PAGE_TERMS_ACCEPT
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from .access import PageAccess
from .api_client import ApiAnswer, call_api
from .forms import read_page_form
from .i18n import page_text
from .locations import TERMS_NEXT_QUERY
from .preferences import Preferences, read_preferences
from .rendering import render_page
from .return_path import safe_return_path
from .routing import page_router
from .session import cached_viewer

_log = logging.getLogger(__name__)

router = page_router(PageAccess.PUBLIC)
# The prompt serves a session whether or not its user has accepted.
session_router = page_router(PageAccess.SESSION)

# The prompt form's fields beside the CSRF value.
FIELD_VERSION = "version"
FIELD_NEXT = "next"
FIELD_CONFIRM_ABS = "confirm_abs"
CONFIRM_ABS_VALUE = "yes"

# csrf_token, version, next, confirm_abs, with room for one more.
_MAX_ACCEPT_FIELDS = 6


def paragraphs(text: str) -> list[str]:
    """The text's paragraphs: runs of lines separated by a blank line."""
    return [block.strip() for block in text.split("\n\n") if block.strip()]


def _terms_context(terms: dict[str, Any]) -> dict[str, object]:
    return {
        "terms_version": terms["version"],
        "terms_paragraphs": paragraphs(terms["terms"]),
        "abs_paragraphs": paragraphs(terms["abs_statement"]),
        "notice_paragraphs": paragraphs(terms["data_user_notice"]),
    }


async def _read_terms(request: Request) -> ApiAnswer:
    return await call_api(request, "GET", URL_TERMS)


async def _unavailable(request: Request, answer: ApiAnswer, *, nav: str | None) -> HTMLResponse:
    """The terms page or prompt while the API cannot serve the terms."""
    return await render_page(
        request,
        "terms_unavailable.html",
        {"nav_current": nav, "reason": answer.error_message(), "requires_js": False},
        status_code=answer.status_code if answer.status_code >= 400 else 503,
    )


@router.get(PAGE_TERMS, response_class=HTMLResponse)
async def terms_page(request: Request) -> HTMLResponse:
    answer = await _read_terms(request)
    if not answer.ok or not isinstance(answer.body, dict):
        return await _unavailable(request, answer, nav=None)
    # The terms carry nothing session-specific, so they show without JavaScript.
    return await render_page(
        request, "terms.html", {**_terms_context(answer.body), "requires_js": False}
    )


async def _prompt(
    request: Request,
    terms: dict[str, Any],
    next_path: str | None,
    *,
    message: Markup | None = None,
    status_code: int = 200,
) -> HTMLResponse:
    return await render_page(
        request,
        "terms_accept.html",
        {
            **_terms_context(terms),
            "live_message": message,
            "field_version": FIELD_VERSION,
            "field_next": FIELD_NEXT,
            "field_confirm_abs": FIELD_CONFIRM_ABS,
            "confirm_abs_value": CONFIRM_ABS_VALUE,
            "next_path": next_path or "",
        },
        status_code=status_code,
    )


@session_router.get(PAGE_TERMS_ACCEPT, response_class=HTMLResponse)
async def terms_prompt(
    request: Request, next_path: str | None = Query(None, alias=TERMS_NEXT_QUERY)
) -> Response:
    checked_next = safe_return_path(next_path)
    if cached_viewer(request).signed_in:
        return RedirectResponse(checked_next or PAGE_HOME, status_code=303)
    answer = await _read_terms(request)
    if not answer.ok or not isinstance(answer.body, dict):
        return await _unavailable(request, answer, nav=None)
    return await _prompt(request, answer.body, checked_next)


@session_router.post(PAGE_TERMS_ACCEPT)
async def accept_terms(request: Request) -> Response:
    session = cached_viewer(request).session
    if session is None:
        raise RuntimeError("the route needs a session (pages.access)")
    form = await read_page_form(request, max_fields=_MAX_ACCEPT_FIELDS)
    checked_next = safe_return_path(form.get(FIELD_NEXT) or None)
    if form.get(FIELD_CONFIRM_ABS) != CONFIRM_ABS_VALUE:
        terms = await _read_terms(request)
        if not terms.ok or not isinstance(terms.body, dict):
            return await _unavailable(request, terms, nav=None)
        return await _prompt(
            request,
            terms.body,
            checked_next,
            message=page_text("Confirm the access and benefit-sharing statement to accept."),
            status_code=400,
        )
    version = form.get(FIELD_VERSION)
    answer = await call_api(
        request,
        "POST",
        URL_TERMS_ACCEPTANCE,
        token=session.token,
        json={"version": version if isinstance(version, str) else ""},
    )
    if not answer.ok:
        terms = await _read_terms(request)
        if not terms.ok or not isinstance(terms.body, dict):
            return await _unavailable(request, terms, nav=None)
        # A 409 means the wording changed since the prompt was shown: show the new
        # one with the server's reason.
        return await _prompt(
            request,
            terms.body,
            checked_next,
            message=answer.error_message(),
            status_code=answer.status_code,
        )
    # The viewer was read before this acceptance, and `first_browser_session` is
    # False for a session that had already accepted (a second tab, a resubmitted
    # prompt), so the merge runs once.
    if session.first_browser_session:
        await merge_preferences_into_profile(request, session.token, read_preferences(request))
    return RedirectResponse(checked_next or PAGE_HOME, status_code=303)


def profile_fill(profile: dict[str, Any], cookie: Preferences) -> dict[str, str]:
    """The profile fields the preferences cookie fills: each of language, color
    scheme and density the cookie sets (a value outside the allowed set reads as
    unset) and the profile leaves empty."""
    fill: dict[str, str] = {}
    if profile.get("ui_language") == UiLanguage.UNSET and cookie.language is not UiLanguage.UNSET:
        fill["ui_language"] = cookie.language.value
    if (
        profile.get("ui_color_scheme") == UiColorScheme.UNSET
        and cookie.color_scheme is not UiColorScheme.UNSET
    ):
        fill["ui_color_scheme"] = cookie.color_scheme.value
    if profile.get("ui_density") == UiDensity.UNSET and cookie.density is not UiDensity.UNSET:
        fill["ui_density"] = cookie.density.value
    return fill


async def merge_preferences_into_profile(request: Request, token: str, cookie: Preferences) -> None:
    """Copy the anonymous choices into the profile where it has none (`profile_fill`),
    calling the API with the session's `token`.

    This runs once per user, in their first browser session: at the sign-in handoff
    when they have already accepted the current terms (`routes.auth`), otherwise at
    their acceptance in that session (`accept_terms`). Later, an empty profile field
    may be a choice to follow the browser or the default, which a cookie from before
    a sign-in must not overwrite. A failure leaves the sign-in or the acceptance
    standing; it is logged and the profile keeps its values."""
    if cookie == Preferences(csrf_value=cookie.csrf_value):
        return
    try:
        await _merge(request, token, cookie)
    except Exception:
        _log.exception("preferences merge into the profile raised")


async def _merge(request: Request, token: str, cookie: Preferences) -> None:
    profile = await call_api(request, "GET", URL_USER_ME, token=token)
    if not profile.ok or not isinstance(profile.body, dict):
        _log.warning("profile read for the preferences merge failed: %s", profile.status_code)
        return
    fill = profile_fill(profile.body, cookie)
    if not fill:
        return
    answer = await call_api(request, "PATCH", URL_USER_ME, token=token, json=fill)
    if not answer.ok:
        _log.warning(
            "preferences merge into the profile failed: %s %s",
            answer.status_code,
            answer.server_detail,
        )

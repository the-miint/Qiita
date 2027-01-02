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
    this host) or `/`.

While the terms are unavailable the API answers 503, and each page says so with the
server's reason, which names `CONTACT_EMAIL`.
"""

from typing import Any

from fastapi import Query
from markupsafe import Markup
from qiita_common.api_paths import URL_TERMS, URL_TERMS_ACCEPTANCE
from qiita_common.page_paths import PAGE_HOME, PAGE_TERMS, PAGE_TERMS_ACCEPT
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from .access import PageAccess
from .api_client import ApiAnswer, call_api
from .forms import read_page_form
from .i18n import page_text
from .locations import TERMS_NEXT_QUERY, terms_prompt_location
from .markdown import render_markdown
from .rendering import render_page, set_form_page
from .return_path import safe_return_path
from .routing import page_router
from .session import cached_viewer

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


def _terms_context(terms: dict[str, Any]) -> dict[str, object]:
    """Each section rendered from Markdown as the About page's references are
    (`markdown.render_markdown`, raw HTML shown as text)."""
    return {
        "terms_version": terms["version"],
        "terms_html": render_markdown(terms["terms"]),
        "abs_html": render_markdown(terms["abs_statement"]),
        "notice_html": render_markdown(terms["data_user_notice"]),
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
    set_form_page(request, PAGE_TERMS_ACCEPT)
    form = await read_page_form(request, max_fields=_MAX_ACCEPT_FIELDS)
    checked_next = safe_return_path(form.get(FIELD_NEXT) or None)
    set_form_page(request, terms_prompt_location(checked_next))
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
    return RedirectResponse(checked_next or PAGE_HOME, status_code=303)

"""The two pages a browser sign-in can end on instead of a session, answered by
`/auth/handoff` (`routes.auth`) under the API's path but rendered as pages: the
page language, layout, Content-Security-Policy and headers.

  - The sign-in took too long: a genuine login cookie past the sign-in window
    (`AUTH_HANDOFF_FRESHNESS_SECONDS`). "Sign in again" keeps the page the sign-in
    was to return to.
  - The sign-in could not be completed: a login cookie that is forged, malformed
    or dated in the future, or a return address whose `n` is missing or not the
    cookie's. Nothing in it is trusted, so "Sign in again" carries no return page.

A request that also carries a live browser session gets the page in that session's
language and with its header, as an error page does (`errors.render_error_page`).
"""

import logging
from enum import StrEnum

from markupsafe import Markup
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .i18n import page_language, page_text, resolve_page_language
from .locations import sign_in_location
from .rendering import render_page
from .session import cached_viewer, load_page_viewer

_log = logging.getLogger(__name__)


class SignInProblem(StrEnum):
    TOO_SLOW = "too_slow"
    NOT_COMPLETED = "not_completed"


def _texts(problem: SignInProblem, window_seconds: int) -> tuple[Markup, Markup]:
    if problem is SignInProblem.TOO_SLOW:
        return (
            page_text("The sign-in took too long"),
            page_text(
                "For your security, a sign-in must finish within %(seconds)s seconds of"
                " starting. Sign in again to continue.",
                seconds=window_seconds,
            ),
        )
    return (
        page_text("The sign-in could not be completed"),
        page_text(
            "This sign-in did not start from this browser, or its details were changed"
            " on the way. Sign in again from the start."
        ),
    )


async def render_sign_in_problem(
    request: Request,
    problem: SignInProblem,
    *,
    return_path: str | None,
    window_seconds: int,
) -> HTMLResponse:
    """The page for `problem`, status 401. `return_path` is the page "Sign in again"
    returns to (already checked; None for none)."""
    try:
        viewer = await load_page_viewer(request)
    except Exception:
        _log.exception("sign-in problem page: reading the session failed")
        viewer = cached_viewer(request)
    with page_language(resolve_page_language(request, viewer)):
        heading, explanation = _texts(problem, window_seconds)
        return await render_page(
            request,
            "sign_in_problem.html",
            {
                "heading": heading,
                "explanation": explanation,
                "sign_in_again_href": sign_in_location(return_path),
                "requires_js": False,
            },
            status_code=401,
            issue_csrf_value=False,
        )

"""The pages a browser sign-in ends on, answered by `/auth/handoff` (`routes.auth`)
under the API's path but rendered as pages: the page language, layout,
Content-Security-Policy and headers.

A sign-in that succeeds ends on `render_sign_in_continue`, which sets the session
cookie and moves on to the page the sign-in returns to. It ends instead on one of
two problem pages:

  - The sign-in took too long: a genuine login cookie past the sign-in window
    (`AUTH_HANDOFF_FRESHNESS_SECONDS`). "Sign in again" keeps the page the sign-in
    was to return to.
  - The sign-in could not be completed: a login cookie that is forged, malformed
    or dated in the future, or a return address whose `n` is missing or not the
    cookie's. Nothing in it is trusted, so "Sign in again" carries no return page.

A request that also carries a live browser session gets the page in that session's
language and with its header (`rendering.render_without_page_handler`).
"""

from enum import StrEnum

from markupsafe import Markup
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .i18n import page_text
from .locations import sign_in_location
from .rendering import SESSION_PAGE_CACHE_CONTROL, render_without_page_handler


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

    def context() -> dict[str, object]:
        heading, explanation = _texts(problem, window_seconds)
        return {
            "heading": heading,
            "explanation": explanation,
            "sign_in_again_href": sign_in_location(return_path),
        }

    return await render_without_page_handler(
        request, "sign_in_problem.html", context, status_code=401
    )


async def render_sign_in_continue(request: Request, location: str) -> HTMLResponse:
    """The page a successful browser sign-in ends on, status 200: it moves on to
    `location` (a path on this host, already checked) at once by a meta refresh,
    which takes the handoff's address (it carries the sign-in's JWT) out of the
    history, with a link to it for a browser that does not follow one. The caller
    sets the session cookie on it.

    The handoff does not redirect there instead: the handoff is reached by a
    cross-site navigation (from LoginRocket), and Firefox 162 and WebKit 27.2 do not
    send the SameSite=Strict session cookie that the handoff's response sets on that
    response's own redirect, so the page would see no session. They send it on a
    navigation the page starts (a meta refresh, a script, a click), as Chromium 161
    does on both. Measured with Playwright 1.66.1; `tests/browser/test_sign_in.py`
    pins it in the three engines."""
    return await render_without_page_handler(
        request,
        "sign_in_continue.html",
        lambda: {"location": location},
        status_code=200,
        # It carries the new session's cookie, as a session's page does.
        headers={"Cache-Control": SESSION_PAGE_CACHE_CONTROL},
    )

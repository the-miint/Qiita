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

A problem page for a request that also carries a live browser session is shown in
that session's language and with its header (`rendering.render_without_page_handler`).

Every page here is answered at the handoff's address, which carries the sign-in's
JWT, so each goes through `_keep_the_handoff_address_private`.
"""

from enum import StrEnum

from markupsafe import Markup
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .i18n import page_text
from .locations import sign_in_location
from .rendering import SESSION_PAGE_CACHE_CONTROL, render_without_page_handler
from .security import REFERRER_POLICY, REFERRER_POLICY_NO_REFERRER
from .session import set_anonymous_viewer


def _keep_the_handoff_address_private(response: HTMLResponse) -> HTMLResponse:
    """Mark a page answered at the handoff's address so that the address, which
    carries the sign-in's JWT, leaves the browser only in the request itself: the
    page sends no referrer, so neither its stylesheet and icon requests, nor its
    links, nor a meta refresh carry the address, and neither the browser nor a
    proxy stores the page."""
    response.headers["Cache-Control"] = SESSION_PAGE_CACHE_CONTROL
    response.headers[REFERRER_POLICY] = REFERRER_POLICY_NO_REFERRER
    return response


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

    return _keep_the_handoff_address_private(
        await render_without_page_handler(request, "sign_in_problem.html", context, status_code=401)
    )


async def render_sign_in_continue(request: Request, location: str) -> HTMLResponse:
    """The page a successful browser sign-in ends on, status 200: it moves on to
    `location` (a path on this host, already checked) at once by a meta refresh,
    which takes the handoff's address out of the history, with a link to it for a
    browser that does not follow one. The caller sets the session cookie on it.

    The handoff does not redirect there instead. It is reached by a cross-site
    navigation (from LoginRocket), and on a redirect that the handoff's own
    response gives, Firefox and WebKit do not send the SameSite=Strict session
    cookie that the same response sets, so the next page would see no session.
    They send it on a navigation that the page starts (a meta refresh, a script, a
    click). Chromium sends it in both cases. The browser tier runs the same
    response once as this page and once as a 303 in the three engines, and fails
    when an engine stops behaving this way.

    The page is rendered as anonymous, without the header's session controls: the
    request may still carry an earlier session's cookie, which is not verified and
    whose user is not shown. It also carries the new session's cookie."""
    set_anonymous_viewer(request)
    return _keep_the_handoff_address_private(
        await render_without_page_handler(
            request,
            "sign_in_continue.html",
            lambda: {"location": location, "show_session_controls": False},
            status_code=200,
        )
    )

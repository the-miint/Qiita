"""Ending and extending a browser session.

  - `POST /logout` revokes the session's token (`POST /auth/token/revoke-current`,
    in process), clears the session and preferences cookies and the origin's cache
    and storage, and goes to `/`.
  - `POST /settings/sign-out-all-browsers`, after the confirmation page its GET
    shows, revokes every browser token of the user's
    (`POST /auth/token/revoke-all?origin=browser`) and answers as `/logout`.
  - `POST /stay-signed-in` writes nothing itself. The CSRF check before it
    verifies the session cookie (`pages.session.load_page_viewer`), and that verify
    records the token's use, which moves the idle clock
    (`auth.token.BROWSER_SESSION_IDLE_LIMIT`). The handler makes an in-process
    `whoami` with the session's token to answer whether the session lives. The idle
    warning (`static/pages/session.js`) posts it with the CSRF header and gets 204
    while the session lives; once it has ended, 401 while the browser still sends the
    ended session's cookie (`pages.csrf._session_ended_status` answers that before
    the handler runs), else the 403 page (`pages.session.session_ended`); a plain
    form post goes back to its return page.

Each POST passes the pages' CSRF check (`pages.csrf`) before its handler runs. A
sign-out form posted with the cookie of a session that has ended since
(`pages.session.session_ended`) is not refused: it signs the browser out
(`ended_sign_out`). Any other signed-in form posted then gets a page that says the
session ended and moves on to sign in (`pages.csrf._sign_in_again`).
"""

from qiita_common.api_paths import (
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_TOKEN_REVOKE_CURRENT,
    URL_AUTH_WHOAMI,
)
from qiita_common.auth_constants import TokenOrigin
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_LOGOUT,
    PAGE_SETTINGS,
    PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS,
    PAGE_STAY_SIGNED_IN,
)
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from ..auth.browser_session import CSRF_HEADER
from .access import PageAccess
from .api_client import ApiAnswer, call_api
from .csrf import refused_form_answer
from .forms import is_form, read_page_form
from .locations import sign_in_location
from .names import FIELD_RETURN_TO
from .rendering import render_page
from .return_path import safe_return_path
from .routing import page_router
from .session import cached_viewer, clear_browser_cookies, session_ended

# Sign-out and "Stay signed in" act on the session's own token whether or not its
# user has accepted the terms (the API lets them: `auth.terms_gate`), and answer a
# visitor without a session too.
router = page_router(PageAccess.PUBLIC)
signed_in_router = page_router()

# What sign-out asks the browser to clear for this origin. "cookies" is left out:
# the Clear Site Data spec scopes it to the whole registered domain (every site
# under the parent domain), and the two cookies are cleared by name instead.
CLEAR_SITE_DATA = '"cache", "storage"'

# The return path is the only field the "Stay signed in" form sends beside the
# CSRF value.
_MAX_STAY_FIELDS = 4


class SignOutFailedError(RuntimeError):
    """The API refused to revoke the session's token(s); the page answers 500 and
    keeps the cookies, so signing out again retries."""


def _signed_out(response: Response) -> Response:
    clear_browser_cookies(response)
    response.headers["Clear-Site-Data"] = CLEAR_SITE_DATA
    return response


def _require_ok(answer: ApiAnswer, what: str) -> None:
    if not answer.ok:
        raise SignOutFailedError(f"{what} answered {answer.status_code}: {answer.server_detail}")


async def ended_sign_out(request: Request) -> Response | None:
    """Sign-out's answer to a form that the CSRF check refused (`csrf.refused_form_answer`):
    when its session has ended since the page was loaded (`session.session_ended`),
    there is no token left to revoke and the form carries the ended session's value,
    so the browser is signed out as `sign_out` does it, cookies and site data
    cleared, and goes to `/`. None otherwise (the 403 page): a live session's post
    with the wrong value, or a post without the session cookie, as any post that
    another site starts is (`session.session_ended` says when a form from a page of
    an ended session is either)."""
    if not await session_ended(request):
        return None
    return _signed_out(RedirectResponse(PAGE_HOME, status_code=303))


@router.post(PAGE_LOGOUT)
@refused_form_answer(ended_sign_out)
async def sign_out(request: Request) -> Response:
    session = cached_viewer(request).session
    if session is not None:
        answer = await call_api(request, "POST", URL_AUTH_TOKEN_REVOKE_CURRENT, token=session.token)
        _require_ok(answer, "revoke-current")
    return _signed_out(RedirectResponse(PAGE_HOME, status_code=303))


@signed_in_router.get(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS, response_class=HTMLResponse)
async def sign_out_all_browsers_page(request: Request) -> HTMLResponse:
    return await render_page(request, "sign_out_all_browsers.html", {"nav_current": PAGE_SETTINGS})


@signed_in_router.post(PAGE_SETTINGS_SIGN_OUT_ALL_BROWSERS)
async def sign_out_all_browsers(request: Request) -> Response:
    session = cached_viewer(request).session
    if session is None:
        raise RuntimeError("the route needs a signed-in session (pages.access)")
    answer = await call_api(
        request,
        "POST",
        URL_AUTH_TOKEN_REVOKE_ALL,
        token=session.token,
        params={"origin": TokenOrigin.BROWSER.value},
    )
    _require_ok(answer, "revoke-all")
    return _signed_out(RedirectResponse(PAGE_HOME, status_code=303))


@router.post(PAGE_STAY_SIGNED_IN)
async def stay_signed_in(request: Request) -> Response:
    from_script = CSRF_HEADER in request.headers
    session = cached_viewer(request).session
    alive = False
    if session is not None:
        answer = await call_api(request, "GET", URL_AUTH_WHOAMI, token=session.token)
        alive = answer.ok
    if from_script:
        return Response(status_code=204 if alive else 401)
    return_path = None
    if is_form(request.headers):
        form = await read_page_form(request, max_fields=_MAX_STAY_FIELDS)
        return_path = safe_return_path(form.get(FIELD_RETURN_TO))
    if not alive:
        return RedirectResponse(sign_in_location(return_path), status_code=303)
    return RedirectResponse(return_path or PAGE_HOME, status_code=303)

"""The pages' CSRF check: one middleware in front of every page route.

Every request on a page path whose method is not GET, HEAD or OPTIONS must carry
the browser's CSRF value, in the `csrf_token` form field or the `X-Qiita-CSRF`
header, compared in constant time. The value is the browser session's when the
session cookie names a live session (`session.load_page_viewer`), otherwise the
preferences cookie's (`preferences`); a browser with neither has none, so its post
is refused. A refusal is the 403 page, except an anonymous Settings form whose
value is not the cookie's although the cookie has one, which gets the form again
with the cookie's value (`settings.render_form_again`; two pages loaded before the
browser had the cookie). A body that is not a form, or is over the form limits, is
the 400 page. A method and path no route answers pass through to
the router's 404 or 405 page, since no handler runs.

A page route cannot opt out: the middleware runs before routing, on every page path.
Under `/api/v1` the session cookie counts only with the header carrying the
session's value, on every method (`auth.browser_session`), and a request with an
`Authorization` header never reads the cookie, so the API needs no form check.
"""

import logging

from qiita_common.page_paths import PAGE_SETTINGS
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..auth.browser_session import CSRF_HEADER, csrf_values_match
from .errors import render_error_page
from .forms import is_form, parse_form_body, read_bounded_body
from .names import CSRF_FORM_FIELD
from .paths import is_page_path
from .preferences import read_preferences
from .session import cached_viewer, load_page_viewer
from .settings import render_form_again

_log = logging.getLogger(__name__)

SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})

# The most fields a page form may send for this check to read it. Each page reads
# its own form again with its own, lower limit (`forms.read_page_form`).
_MAX_CHECKED_FORM_FIELDS = 32


def csrf_checked(method: str, path: str) -> bool:
    """Whether the middleware checks a request: an unsafe method on a page path."""
    return method not in SAFE_METHODS and is_page_path(path)


async def expected_csrf_value(request: Request) -> str | None:
    """The value this browser's forms carry: the session's, else the preferences
    cookie's, else None."""
    viewer = await load_page_viewer(request)
    if viewer.session is not None:
        return viewer.session.csrf_value
    return read_preferences(request).csrf_value


class CsrfMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or not csrf_checked(scope["method"], scope["path"])
            or not _a_route_matches(scope)
        ):
            await self.app(scope, receive, send)
            return
        request = Request(scope, receive)
        try:
            expected = await expected_csrf_value(request)
        except Exception:
            _log.exception(
                "CSRF check of %s %s: reading the session failed", request.method, request.url.path
            )
            response = await render_error_page(request, 500)
            await response(scope, receive, send)
            return
        header_value = request.headers.get(CSRF_HEADER)
        if header_value is not None:
            if csrf_values_match(expected, header_value):
                await self.app(scope, receive, send)
            else:
                await self._refuse(request, scope, receive, send)
            return
        if not is_form(request.headers):
            response = await render_error_page(request, 400)
            await response(scope, receive, send)
            return
        try:
            body = await read_bounded_body(request)
            form = await parse_form_body(request.headers, body, max_fields=_MAX_CHECKED_FORM_FIELDS)
        except StarletteHTTPException as exc:
            response = await render_error_page(request, exc.status_code)
            await response(scope, receive, send)
            return
        if not csrf_values_match(expected, form.get(CSRF_FORM_FIELD)):
            if (
                request.url.path == PAGE_SETTINGS
                and expected is not None
                and cached_viewer(request).session is None
            ):
                response = await render_form_again(request)
                await response(scope, receive, send)
                return
            await self._refuse(request, scope, receive, send)
            return
        await self.app(scope, _replay(body, receive), send)

    @staticmethod
    async def _refuse(request: Request, scope: Scope, receive: Receive, send: Send) -> None:
        response = await render_error_page(request, 403, headers={"Cache-Control": "no-store"})
        await response(scope, receive, send)


def _a_route_matches(scope: Scope) -> bool:
    """Whether a route of the app answers this method and path. With none, the
    router answers 404 or 405 and no handler runs, so there is nothing to check."""
    return any(route.matches(scope)[0] is Match.FULL for route in scope["app"].router.routes)


def _replay(body: bytes, receive: Receive) -> Receive:
    """A `receive` that hands the route the body the check already read, then
    passes through (a disconnect)."""
    sent = False

    async def replay() -> Message:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return await receive()

    return replay

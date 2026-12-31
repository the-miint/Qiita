"""The pages' CSRF check: one middleware in front of every page route.

Every request on a page path whose method is not GET, HEAD or OPTIONS must carry
the browser's CSRF value, in the `csrf_token` form field or the `X-Qiita-CSRF`
header, compared in constant time. The value is the browser session's when the
session cookie names a live session (`session.load_page_viewer`), otherwise the
preferences cookie's (`preferences`); a browser with neither has none, so its post
is refused. A refusal is the 403 page, with two exceptions for a form whose field
carries the wrong value: the route's own answer, when it declares one
(`refused_form_answer`) and that answer applies (sign-out: `sign_out.ended_sign_out`;
Settings: `settings.render_form_again`); else, when the request still carries the
cookie of a session that has ended since (`session.session_ended`), a page that says
so and moves on to sign in, coming back to the page that the form was on when a GET
answers it (`_sign_in_again`). A request whose header carries the wrong value gets
the 403 page, or a 401 when it carries such a cookie (`_session_ended_status`). A
body that is not a form, or is over the form limits, is the 400 page. A method and
path that no route answers pass through to the router's 404 or 405 page, since no
handler runs.

A page route cannot opt out: the middleware runs before routing, on every page path.
Under `/api/v1` the session cookie counts only with the header carrying the
session's value, on every method (`auth.browser_session`), and a request with an
`Authorization` header never reads the cookie, so the API needs no form check.
"""

import logging
from collections.abc import Awaitable, Callable
from urllib.parse import unquote, urlsplit

from fastapi.routing import RouteContext
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..auth.browser_session import CSRF_HEADER, csrf_values_match
from ..route_walk import walk_routes
from .errors import render_error_page
from .forms import is_form, parse_form_body, read_bounded_body
from .locations import sign_in_location
from .names import CSRF_FORM_FIELD, FIELD_RETURN_TO
from .paths import is_page_path
from .preferences import read_preferences
from .rendering import render_without_page_handler
from .return_path import return_path_to, safe_return_path
from .session import clear_session_cookie, load_page_viewer, session_ended

_log = logging.getLogger(__name__)

SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})

# The most fields a page form may send for this check to read it. Each page reads
# its own form again with its own, lower limit (`forms.read_page_form`).
_MAX_CHECKED_FORM_FIELDS = 32


# A route's answer to a form the check refused for its `csrf_token` field: a
# response that processes nothing, or None for the 403 page.
RefusedFormAnswer = Callable[[Request], Awaitable[Response | None]]

_REFUSED_FORM_ANSWER = "refused_form_answer"


def refused_form_answer[E: Callable[..., object]](answer: RefusedFormAnswer) -> Callable[[E], E]:
    """Declare, on a page route's endpoint, what the check answers when the route's
    form carries a wrong or no `csrf_token` (a wrong header is answered without it).
    The check runs before the route, so the answer must not act on the form."""

    def declare(endpoint: E) -> E:
        setattr(endpoint, _REFUSED_FORM_ANSWER, answer)
        return endpoint

    return declare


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
        if scope["type"] != "http" or not csrf_checked(scope["method"], scope["path"]):
            await self.app(scope, receive, send)
            return
        route = _matching_route(scope)
        if route is None:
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
            elif await session_ended(request):
                await _session_ended_status()(scope, receive, send)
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
            answer: RefusedFormAnswer | None = getattr(route.endpoint, _REFUSED_FORM_ANSWER, None)
            response = await answer(request) if answer is not None else None
            if response is None and await session_ended(request):
                response = await _sign_in_again(request, form.get(FIELD_RETURN_TO))
            if response is not None:
                await response(scope, receive, send)
                return
            await self._refuse(request, scope, receive, send)
            return
        await self.app(scope, _replay(body, receive), send)

    @staticmethod
    async def _refuse(request: Request, scope: Scope, receive: Receive, send: Send) -> None:
        response = await render_error_page(request, 403, headers={"Cache-Control": "no-store"})
        await response(scope, receive, send)


def _session_ended_status() -> Response:
    """The answer to a header-sent request (a page's script) posted with the cookie
    of a session that has ended since (`session.session_ended`): 401 with no body,
    nothing processed. A script does not go to sign in as a form does
    (`_sign_in_again`); it reads the status, as it reads an `/api/v1` answer."""
    return Response(status_code=401, headers={"Cache-Control": "no-store"})


async def _sign_in_again(request: Request, form_return_to: object) -> Response:
    """The answer to a form posted with the cookie of a session that has ended since
    (`session.session_ended`): nothing is processed. It is a page that drops the
    dead session cookie, says the session ended, and moves on at once by a meta
    refresh (with a link, for a browser that does not follow one) to sign in. The
    sign-in comes back to the form's return field (`rendering.page_return_path`),
    else to the page that the form was on (`_referring_page`), else to the sign-in's
    default.

    Its status is 200: the page is a step on the way to sign in, as the page that a
    sign-in ends on is (`sign_in.render_sign_in_continue`).

    It is not a redirect to sign in: `/auth/login` redirects on to AuthRocket,
    another origin, and Chromium and WebKit check each redirect of a form submission
    against the page's `form-action 'self'` (`security.py`), so they stop the
    submission there and the page that the form was on stays as it was. Firefox
    follows the redirect. A meta refresh is a navigation that the page starts,
    which `form-action` does not govern. The browser tier posts such a form in the
    three engines, answered once by this page and once by a 303 to sign in, and
    fails when an engine stops behaving this way."""
    return_path = safe_return_path(form_return_to) or _referring_page(request)
    location = sign_in_location(return_path)
    response = await render_without_page_handler(
        request,
        "session_ended.html",
        lambda: {"location": location, "show_session_controls": False},
        status_code=200,
        headers={"Cache-Control": "no-store"},
    )
    clear_session_cookie(response)
    return response


def _referring_page(request: Request) -> str | None:
    """The page that the request's `Referer` names (`Referrer-Policy: same-origin` sends
    it with a same-origin post), as `return_path.return_path_to` gives it, when it is
    on this host and a GET route answers its path; else None. A page rendered in
    answer to a post has the post's path, which may answer only the post
    (`rendering.page_return_path`)."""
    referer = urlsplit(request.headers.get("referer", ""))
    if referer.netloc != request.headers.get("host"):
        return None
    get_scope = {**request.scope, "method": "GET", "path": unquote(referer.path)}
    if _matching_route(get_scope) is None:
        return None
    return return_path_to(referer.path, referer.query)


def _matching_route(scope: Scope) -> RouteContext | None:
    """The app's route that answers this method and path, or None. With none, the
    router answers 404 or 405 and no handler runs, so there is nothing to check."""
    for route in walk_routes(scope["app"]):
        if route.matches(scope)[0] is Match.FULL:
            return route
    return None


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

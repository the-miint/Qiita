"""The route class every page route uses.

Before the handler runs it reads who the page is for (`session.load_page_viewer`),
on a GET of a full page has the API fill a signed-in user's empty profile settings
from the preferences cookie if that has not run yet (`session.merge_preferences_once`,
`sends_profile_fill`), applies the route's access
(`access_redirect`: sign-in or the terms prompt for a viewer the route does not
serve), and sets the page language for the request (`i18n.page_language` says
what else sets it). It turns an exception the handler does
not handle into the 500 page, except `api_client.UnreadableAnswer`, a success
whose body the page cannot read, which gets the 502 page. An exception raised inside
an in-process `/api/v1` call reaches the handler (`api_client`) and ends here too.
HTTP and validation errors pass through to the app's handlers, which answer a page
path with an error page.
"""

import logging
from collections.abc import Awaitable, Callable

from fastapi import APIRouter
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import RedirectResponse, Response

from ..route_class import DeclaredMethodsRoute
from .access import PageAccess, serves
from .api_client import ApiAnswer, UnreadableAnswer
from .errors import render_api_error_page, render_error_page
from .i18n import page_language, resolve_page_language
from .locations import sign_in_location, terms_prompt_location
from .rendering import page_return_path
from .session import PageViewer, load_page_viewer, merge_preferences_once

_log = logging.getLogger(__name__)

_FRAGMENT_ATTRIBUTE = "qiita_page_fragment"


def page_fragment[E: Callable[..., object]](endpoint: E) -> E:
    """Mark a page route's endpoint as answering a fragment, a part of a page that a
    page's script fetches (a ticket's status), not a full page. It may sit on either
    side of the route decorator: a page router is included into the app
    (`include_router`), which builds each route from the endpoint after its
    decorators have run. A fragment sends no profile fill (`sends_profile_fill`)."""
    setattr(endpoint, _FRAGMENT_ATTRIBUTE, True)
    return endpoint


def sends_profile_fill(request: Request, *, fragment: bool) -> bool:
    """Whether the page route sends the once-only fill of the profile's UI settings
    (`session.merge_preferences_once`) before its handler: on a GET of a full page
    only. The fill settles the language, color scheme and density of the page it
    runs for, so it runs where that page is shown, and not on a request whose result
    the user does not see: a HEAD, a fragment, or a POST page route ("Stay signed
    in", which a tab's idle script also posts in the background from a tab left open
    since before they accepted the terms). A POST page route that writes the
    profile sends the fill itself before its write, as `settings._save` does."""
    return request.method == "GET" and not fragment


def access_redirect(
    request: Request, access: PageAccess, viewer: PageViewer
) -> RedirectResponse | None:
    """Where the route sends this viewer instead of serving it (`access.serves`), or
    None to serve it: a visitor without a session to sign in, one who has not
    accepted the terms to the terms prompt.

    The page to come back to is `rendering.page_return_path`'s: the handler has not
    run, so a form post has none and goes on to the home page afterwards."""
    if serves(access, viewer):
        return None
    return_path = page_return_path(request)
    if viewer.session is None:
        return RedirectResponse(sign_in_location(return_path), status_code=303)
    return RedirectResponse(terms_prompt_location(return_path), status_code=303)


class PageRoute(DeclaredMethodsRoute):
    # Set per router by `page_router`.
    access: PageAccess = PageAccess.SIGNED_IN

    def get_route_handler(self) -> Callable[[Request], Awaitable[Response]]:
        handler = super().get_route_handler()
        route_path = self.path
        access = self.access
        fragment = getattr(self.endpoint, _FRAGMENT_ATTRIBUTE, False)

        async def page_handler(request: Request) -> Response:
            try:
                viewer = await load_page_viewer(request)
                if sends_profile_fill(request, fragment=fragment):
                    viewer = await merge_preferences_once(request, viewer)
            except Exception:
                _log.exception("page %s %s: reading the session failed", request.method, route_path)
                return await render_error_page(request, 500)
            with page_language(resolve_page_language(request, viewer)):
                redirect = access_redirect(request, access, viewer)
                if redirect is not None:
                    return redirect
                try:
                    return await handler(request)
                except StarletteHTTPException, RequestValidationError:
                    raise
                except UnreadableAnswer:
                    _log.exception(
                        "page %s %s: an API answer it cannot read", request.method, request.url.path
                    )
                    return await render_api_error_page(request, ApiAnswer(200, body=None))
                except Exception:
                    _log.exception("page %s %s failed", request.method, request.url.path)
            return await render_error_page(request, 500)

        return page_handler


def page_router(access: PageAccess = PageAccess.SIGNED_IN) -> APIRouter:
    """A router for page routes that serve the viewers `access` names
    (`access.PageAccess`). Pages stay out of the OpenAPI schema, as the landing page
    always has."""
    route_class = type(f"PageRoute_{access.value}", (PageRoute,), {"access": access})
    return APIRouter(route_class=route_class, include_in_schema=False)

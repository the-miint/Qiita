"""The route class every page route uses.

Before the handler runs it reads who the page is for (`session.load_page_viewer`),
fills a signed-in user's empty profile settings from the preferences cookie once
(`session.merge_preferences_once`), applies the route's access
(`access.access_redirect`: sign-in or the terms prompt for a viewer the route does
not serve), and sets the page language for the request (page routes are the only
place it is set, with the error handlers). It turns an exception the handler does
not handle into the 500 page. An exception raised inside an in-process `/api/v1`
call reaches the handler (`api_client`) and ends here too.
HTTP and validation errors pass through to the app's handlers, which answer a page
path with an error page.
"""

import logging
from collections.abc import Awaitable, Callable

from fastapi import APIRouter
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import Response

from .access import PageAccess, access_redirect
from .errors import render_error_page
from .i18n import page_language, resolve_page_language
from .session import load_page_viewer, merge_preferences_once

_log = logging.getLogger(__name__)


class PageRoute(APIRoute):
    # Set per router by `page_router`.
    access: PageAccess = PageAccess.SIGNED_IN

    def get_route_handler(self) -> Callable[[Request], Awaitable[Response]]:
        handler = super().get_route_handler()
        route_path = self.path
        access = self.access

        async def page_handler(request: Request) -> Response:
            try:
                viewer = await merge_preferences_once(request, await load_page_viewer(request))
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

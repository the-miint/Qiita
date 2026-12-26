"""The route class every page route uses.

It sets the page language for the request before the handler runs (page routes
are the only place it is set, with the error handlers), and turns an exception the
handler does not handle into the 500 page. An exception raised inside an
in-process `/api/v1` call reaches the handler (`api_client`) and ends here too.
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

from .errors import render_error_page
from .i18n import page_language, resolve_page_language

_log = logging.getLogger(__name__)


class PageRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Awaitable[Response]]:
        handler = super().get_route_handler()

        async def page_handler(request: Request) -> Response:
            with page_language(resolve_page_language(request)):
                try:
                    return await handler(request)
                except StarletteHTTPException, RequestValidationError:
                    raise
                except Exception:
                    _log.exception("page %s %s failed", request.method, request.url.path)
            return await render_error_page(request, 500)

        return page_handler


def page_router() -> APIRouter:
    """A router for page routes. Pages stay out of the OpenAPI schema, as the
    landing page always has."""
    return APIRouter(route_class=PageRoute, include_in_schema=False)

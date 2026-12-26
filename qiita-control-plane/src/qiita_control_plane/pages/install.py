"""Wire the pages into an app: their routes, their security headers on every HTML
response, and the error handlers that answer a page path with an error page."""

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import landing, settings
from .errors import ValidationErrorHandler, handle_http_exception, validation_error_handler
from .rendering import startup_static_hash
from .security import PageHeadersMiddleware

PAGE_ROUTERS = (landing.router, settings.router)


def install_pages(app: FastAPI, *, api_validation_handler: ValidationErrorHandler | None) -> None:
    """`api_validation_handler` answers a `RequestValidationError` on a non-page
    path (FastAPI's default when None)."""
    # Taken now, so every page of this process names the same asset version.
    startup_static_hash()
    for router in PAGE_ROUTERS:
        app.include_router(router)
    app.add_middleware(PageHeadersMiddleware)
    app.add_exception_handler(StarletteHTTPException, handle_http_exception)
    app.add_exception_handler(
        RequestValidationError, validation_error_handler(api_validation_handler)
    )

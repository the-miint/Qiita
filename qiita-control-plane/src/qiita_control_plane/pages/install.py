"""Wire the pages into an app: their routes, their security headers on every HTML
response, and the error handlers that answer a page path with an error page."""

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import (
    about,
    admin_translation,
    landing,
    reference,
    settings,
    sign_out,
    study,
    terms,
    ticket,
    workflow,
)
from .csrf import CsrfMiddleware
from .errors import ValidationErrorHandler, handle_http_exception, validation_error_handler
from .rendering import load_page_templates, startup_static_hash
from .security import PageHeadersMiddleware

PAGE_ROUTERS = (
    landing.router,
    study.router,
    study.signed_in_router,
    reference.router,
    workflow.router,
    about.router,
    admin_translation.router,
    settings.router,
    settings.profile_router,
    terms.router,
    terms.session_router,
    sign_out.router,
    sign_out.signed_in_router,
    ticket.router,
)


def install_pages(app: FastAPI, *, api_validation_handler: ValidationErrorHandler | None) -> None:
    """`api_validation_handler` answers a `RequestValidationError` on a non-page
    path (FastAPI's default when None)."""
    # Taken now, so every page of this process names the same asset version.
    startup_static_hash()
    load_page_templates()
    for router in PAGE_ROUTERS:
        app.include_router(router)
    # Added first, so it runs inside the headers middleware: its refusal pages get
    # the headers too.
    app.add_middleware(CsrfMiddleware)
    app.add_middleware(PageHeadersMiddleware)
    app.add_exception_handler(StarletteHTTPException, handle_http_exception)
    app.add_exception_handler(
        RequestValidationError, validation_error_handler(api_validation_handler)
    )

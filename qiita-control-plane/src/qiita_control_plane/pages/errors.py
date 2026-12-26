"""Error pages: what a page path answers when it is unknown, called with the wrong
method, fails validation, refuses a form, or fails.

`/api/v1` and the other non-page paths keep their JSON (or plain-text) answers;
`is_page_path` decides which side a request is on.
"""

from collections.abc import Awaitable, Callable, Mapping

from fastapi.exception_handlers import (
    http_exception_handler,
    request_validation_exception_handler,
)
from fastapi.exceptions import RequestValidationError
from markupsafe import Markup
from qiita_common.page_paths import API_FIRST_SEGMENT
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import HTMLResponse, Response

from ..deps import get_settings
from ..root_paths import (
    DOCS_OAUTH2_REDIRECT_PATH,
    DOCS_PATH,
    HEALTH_PATH,
    HEALTHZ_PATH,
    OPENAPI_PATH,
    REDOC_PATH,
    STATIC_PATH,
)
from .i18n import page_language, page_text, resolve_page_language
from .rendering import render_page

ERROR_TEMPLATE = "error.html"

# Paths outside the pages, whose errors keep FastAPI's and Starlette's own answers.
_NON_PAGE_PATHS = frozenset(
    {
        DOCS_PATH,
        DOCS_OAUTH2_REDIRECT_PATH,
        REDOC_PATH,
        OPENAPI_PATH,
        HEALTH_PATH,
        HEALTHZ_PATH,
        STATIC_PATH,
    }
)
_NON_PAGE_PREFIXES = (f"{STATIC_PATH}/",)

ValidationErrorHandler = Callable[[Request, RequestValidationError], Awaitable[Response]]


def is_page_path(path: str) -> bool:
    """Whether a request path is answered as a page: everything outside the REST
    API, the API documentation, the static files and the health probes. An
    unknown path is a page path, except one whose first segment is the API's
    (`/api`, `/api/v2/...`), which keeps the API's JSON errors."""
    if path.split("/")[1] == API_FIRST_SEGMENT:
        return False
    return not (path in _NON_PAGE_PATHS or path.startswith(_NON_PAGE_PREFIXES))


def _error_text(status_code: int, contact_email: str) -> tuple[Markup, Markup]:
    """The heading and explanation an error page shows for a status."""
    if status_code == 400:
        return (
            page_text("This form cannot be read"),
            page_text(
                "The form sent more than this page accepts. Open the page again and resubmit it."
            ),
        )
    if status_code == 403:
        return (
            page_text("This form cannot be accepted"),
            page_text(
                "The form expired or was sent from another site. Open the page again and"
                " resubmit it."
            ),
        )
    if status_code == 404:
        return (
            page_text("Page not found"),
            page_text(
                "There is no page at this address. Check the address, or start again from"
                " the home page."
            ),
        )
    if status_code == 405:
        return (
            page_text("This page cannot be used this way"),
            page_text("The page exists, but it does not accept this kind of request."),
        )
    if status_code == 422:
        return (
            page_text("This address is not valid"),
            page_text("Part of the address or of the form is not in the form this page expects."),
        )
    if status_code >= 500:
        return (
            page_text("Something went wrong"),
            page_text(
                "The server could not show this page. Try again later. If it keeps"
                " happening, write to %(contact)s.",
                contact=Markup('<a href="mailto:{0}">{0}</a>').format(contact_email),
            ),
        )
    return (
        page_text("This page cannot be shown"),
        page_text("The server answered with status %(status)s.", status=status_code),
    )


async def render_error_page(
    request: Request, status_code: int, *, headers: Mapping[str, str] | None = None
) -> HTMLResponse:
    """An error page in the request's page language, with the pages' layout."""
    with page_language(resolve_page_language(request)):
        heading, explanation = _error_text(
            status_code, get_settings(request).require_contact_email()
        )
        return await render_page(
            request,
            ERROR_TEMPLATE,
            {
                "heading": heading,
                "explanation": explanation,
            },
            status_code=status_code,
            headers=headers,
            issue_csrf_value=False,
        )


async def handle_http_exception(request: Request, exc: StarletteHTTPException) -> Response:
    if not is_page_path(request.url.path):
        return await http_exception_handler(request, exc)
    return await render_error_page(request, exc.status_code, headers=exc.headers)


def validation_error_handler(api_handler: ValidationErrorHandler | None) -> ValidationErrorHandler:
    """The app's `RequestValidationError` handler: a page path gets the 422 page,
    any other path `api_handler` (FastAPI's default when None)."""

    async def handle(request: Request, exc: RequestValidationError) -> Response:
        if is_page_path(request.url.path):
            return await render_error_page(request, 422)
        if api_handler is None:
            return await request_validation_exception_handler(request, exc)
        return await api_handler(request, exc)

    return handle

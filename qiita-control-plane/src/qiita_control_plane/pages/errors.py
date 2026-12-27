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
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import HTMLResponse, Response

from ..deps import get_settings
from .api_client import ApiAnswer
from .i18n import page_text
from .paths import is_page_path
from .refusal import Refusal
from .rendering import failed_read_status, render_page, render_without_page_handler

ERROR_TEMPLATE = "error.html"

ValidationErrorHandler = Callable[[Request, RequestValidationError], Awaitable[Response]]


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
    request: Request,
    status_code: int,
    *,
    headers: Mapping[str, str] | None = None,
    refusal: Refusal | None = None,
) -> HTMLResponse:
    """An error page in the request's page language, with the pages' layout and,
    for a browser session, its header (`rendering.render_without_page_handler`).
    `refusal` is a change the request asked for and the API refused, shown above
    the error's explanation."""

    def context() -> dict[str, object]:
        heading, explanation = _error_text(
            status_code, get_settings(request).require_contact_email()
        )
        return {"heading": heading, "explanation": explanation, "refusal": refusal}

    return await render_without_page_handler(
        request, ERROR_TEMPLATE, context, status_code=status_code, headers=headers
    )


def _refusal_text(status_code: int, contact_email: str) -> tuple[Markup, Markup]:
    """The heading and explanation of a page whose API read was refused or failed.
    A 403 here is the API's refusal of the reader, not the pages' form check, so it
    has its own words."""
    if status_code == 401:
        return (
            page_text("Sign in to see this page"),
            page_text("This page is shown only to someone who is signed in."),
        )
    if status_code == 403:
        return (
            page_text("You cannot see this page"),
            page_text("Your account does not have access to what this page shows."),
        )
    return _error_text(status_code, contact_email)


async def render_api_error_page(
    request: Request, answer: ApiAnswer, *, refusal: Refusal | None = None
) -> HTMLResponse:
    """The page for an in-process API read the page cannot be shown without: the
    API's status (502 for a success whose body the page cannot read), a heading for
    it, and the server's reason when it gave one. On a 401 it links to sign-in,
    returning to the page `rendering.page_return_path` names (the header's link,
    `rendering._session_context`): the header shows the session that the page route
    read, which may have ended since, so the header shows no sign-in link.
    `refusal` is as in `render_error_page`. Called inside a page route, so the
    page language is set."""
    status_code = failed_read_status(answer)
    heading, explanation = _refusal_text(status_code, get_settings(request).require_contact_email())
    return await render_page(
        request,
        ERROR_TEMPLATE,
        {
            "heading": heading,
            "explanation": explanation,
            "detail": answer.error_message() if not answer.ok else None,
            "refusal": refusal,
            "offer_sign_in": status_code == 401,
        },
        status_code=status_code,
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

"""Which viewers each page route serves, and where it sends the others.

Every page route has a `PageAccess`, given by its router (`routing.page_router`);
the default is `SIGNED_IN`, so a page added later needs a signed-in user who has
accepted the current terms unless its router says otherwise. The page route class
(`routing.PageRoute`) applies it before the handler runs.
"""

from enum import StrEnum

from starlette.requests import Request
from starlette.responses import RedirectResponse

from .locations import sign_in_location, terms_prompt_location
from .rendering import request_page_path
from .session import PageViewer


class PageAccess(StrEnum):
    """`PUBLIC`: every visitor; a session whose user has not accepted the terms gets
    the anonymous view. `SESSION`: a session, accepted or not; a visitor without
    one is sent to sign in. `SIGNED_IN`: a session whose user has accepted; a
    visitor without a session is sent to sign in, one who has not accepted to the
    terms prompt."""

    PUBLIC = "public"
    SESSION = "session"
    SIGNED_IN = "signed_in"


def access_redirect(
    request: Request, access: PageAccess, viewer: PageViewer
) -> RedirectResponse | None:
    """Where the route sends this viewer instead of serving it, or None to serve it.

    The page to come back to is the request's own path for a GET; a form post has
    none to return to, so it goes on to the home page afterwards."""
    if access is PageAccess.PUBLIC:
        return None
    return_path = request_page_path(request) if request.method in ("GET", "HEAD") else None
    if viewer.session is None:
        return RedirectResponse(sign_in_location(return_path), status_code=303)
    if access is PageAccess.SIGNED_IN and not viewer.session.accepted:
        return RedirectResponse(terms_prompt_location(return_path), status_code=303)
    return None

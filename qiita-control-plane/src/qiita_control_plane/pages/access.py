"""Which viewers each page route serves.

Every page route has a `PageAccess`, given by its router (`routing.page_router`);
the default is `SIGNED_IN`, so a page added later needs a signed-in user who has
accepted the current terms unless its router says otherwise. The page route class
(`routing.PageRoute`) applies it before the handler runs, and the header links only
to the pages whose route serves the viewer (`page_access_at`).
"""

from enum import StrEnum
from typing import assert_never

from fastapi import FastAPI

from ..route_walk import walk_routes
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


def serves(access: PageAccess, viewer: PageViewer) -> bool:
    """Whether a page route with `access` serves `viewer` rather than sending them
    on (`routing.access_redirect`)."""
    match access:
        case PageAccess.PUBLIC:
            return True
        case PageAccess.SESSION:
            return viewer.session is not None
        case PageAccess.SIGNED_IN:
            return viewer.signed_in
    assert_never(access)


# The attribute of an app's `state` that holds the access of each page path the app
# answers GET at (`page_access_at`). Kept on the app, as `route_walk` keeps its walk.
_STATE_ATTRIBUTE = "page_access_by_path"


def page_access_at(app: FastAPI, path: str) -> PageAccess:
    """The access of the page route that answers GET at `path` in `app`: the first
    one the walk yields (`route_walk.walk_routes`), which is the one the router runs.
    Raises LookupError when no page route answers it."""
    found = _access_by_path(app, rewalk=False).get(path)
    if found is None:
        # A router included since the app's routes were walked.
        found = _access_by_path(app, rewalk=True).get(path)
    if found is None:
        raise LookupError(f"no page route answers GET {path}")
    return found


def _access_by_path(app: FastAPI, *, rewalk: bool) -> dict[str, PageAccess]:
    by_path = None if rewalk else getattr(app.state, _STATE_ATTRIBUTE, None)
    if by_path is None:
        by_path = {}
        for route in walk_routes(app):
            # A page route's class carries its router's access (`routing.page_router`).
            access = getattr(route.original_route, "access", None)
            if isinstance(access, PageAccess) and "GET" in (route.methods or ()):
                by_path.setdefault(route.path, access)
        setattr(app.state, _STATE_ATTRIBUTE, by_path)
    return by_path

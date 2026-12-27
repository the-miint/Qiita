"""`GET /reference`: the reference databases, from the anonymous-OK
`GET /api/v1/reference`. Anyone may open it, and it works without JavaScript.

A reference is named by its name and version (`CLAUDE.md`). The page leaves out
`reference_idx`, which `qiita reference list` does not print either (the user CLI
rewrites it to the name and version, `cli/_reference_handle.py`), and
`created_by_idx`, since people are not shown by their idx. The CLI's built index
types come from a route that needs `reference:read`, so an anonymous page has none.

The page asks for the largest list the route gives (`REFERENCE_LIST_MAX_LIMIT`). The
route has no cursor and no sign that rows were left out, so an answer of exactly
that many rows shows a notice that the list may be cut short.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import assert_never

from pydantic import TypeAdapter
from qiita_common.api_paths import URL_REFERENCE_PREFIX
from qiita_common.models import REFERENCE_LIST_MAX_LIMIT, ReferenceStatus
from qiita_common.models.reference import ReferenceResponse
from qiita_common.page_paths import PAGE_REFERENCE
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .access import PageAccess
from .api_client import call_api
from .badge import Badge
from .formatting import template_helpers
from .i18n import page_text
from .rendering import render_page, render_read_error
from .routing import page_router
from .session import cached_viewer

router = page_router(PageAccess.PUBLIC)

REFERENCE_LIST_COMMAND = "qiita reference list"

_REFERENCES = TypeAdapter(list[ReferenceResponse])


def reference_status_badge(status: ReferenceStatus) -> Badge:
    """A reference's status, in the colors of the ticket state it resembles."""
    match status:
        case ReferenceStatus.PENDING:
            return Badge(css="s-pending", icon="○", label=page_text("Pending"))
        case ReferenceStatus.HASHING:
            return Badge(css="s-processing", icon="◑", label=page_text("Hashing"))
        case ReferenceStatus.MINTING:
            return Badge(css="s-processing", icon="◑", label=page_text("Minting"))
        case ReferenceStatus.LOADING:
            return Badge(css="s-processing", icon="◑", label=page_text("Loading"))
        case ReferenceStatus.INDEXING:
            return Badge(css="s-processing", icon="◑", label=page_text("Indexing"))
        case ReferenceStatus.ACTIVE:
            return Badge(css="s-completed", icon="✓", label=page_text("Active"))
        case ReferenceStatus.FAILED:
            return Badge(css="s-failed", icon="✕", label=page_text("Failed"))
    assert_never(status)


@dataclass(frozen=True)
class ReferenceRow:
    name: str
    version: str
    kind: str
    badge: Badge
    is_host: bool
    created_at: datetime


def _row(reference: ReferenceResponse) -> ReferenceRow:
    return ReferenceRow(
        name=reference.name,
        version=reference.version,
        kind=reference.kind,
        badge=reference_status_badge(reference.status),
        is_host=reference.is_host,
        created_at=reference.created_at,
    )


@router.get(PAGE_REFERENCE, response_class=HTMLResponse)
async def reference_list(request: Request) -> HTMLResponse:
    viewer = cached_viewer(request)
    answer = await call_api(
        request,
        "GET",
        URL_REFERENCE_PREFIX,
        token=viewer.api_token,
        params={"limit": REFERENCE_LIST_MAX_LIMIT},
    )
    context: dict[str, object] = {
        **template_helpers(),
        "nav_current": PAGE_REFERENCE,
        "show_cli": viewer.shows_cli_commands,
        "commands": [REFERENCE_LIST_COMMAND],
        # Nothing on it is session-specific, so it works without JavaScript for a
        # signed-in user too.
        "requires_js": False,
    }
    if not answer.ok or not isinstance(answer.body, list):
        return await render_read_error(
            request, "reference_list.html", {**context, "rows": []}, answer
        )
    rows = [_row(reference) for reference in _REFERENCES.validate_python(answer.body)]
    return await render_page(
        request,
        "reference_list.html",
        {
            **context,
            "read_error": None,
            "rows": rows,
            # The route gave as many rows as it can: there may be more.
            "list_limit": (
                REFERENCE_LIST_MAX_LIMIT if len(rows) >= REFERENCE_LIST_MAX_LIMIT else None
            ),
        },
    )

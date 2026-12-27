"""The home path (`GET /`), e.g. https://qiita-miint.ucsd.edu/: the landing page for
a visitor without a session, and Home (`home.render_home`) for a signed-in user who
has accepted the terms. A session whose user has not yet accepted sees the landing
page with a link to the terms prompt. The landing page says how to sign in here or with the `qiita`
command-line tool, and the session limits, from the constants that set them.

Its mailto links read `Settings.contact_email`; changing the address is an
env-file edit + restart, no code change.

`landing.js` fills the three service pills from `/health`. Their words come from
the page, one `<template id="status-text-<status>">` per `HealthStatus` plus
`STATUS_TEXT_UNKNOWN` for a value the page does not know, so they are in the page
language and marked `lang="en"` where untranslated. Without JavaScript the pills
are hidden (`static/pages/noscript.css`).
"""

from typing import assert_never

from markupsafe import Markup
from qiita_common.models import HealthStatus
from qiita_common.page_paths import PAGE_HOME
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..auth.token import BROWSER_SESSION_LIFETIME
from ..root_paths import DOCS_PATH, HEALTH_PATH
from .access import PageAccess
from .home import render_home
from .i18n import page_text
from .rendering import render_page
from .routing import page_router
from .session import cached_viewer

router = page_router(PageAccess.PUBLIC)

# The `<template>` id suffix for a status value outside `HealthStatus`.
STATUS_TEXT_UNKNOWN = "unknown"


def health_status_label(status: HealthStatus) -> Markup:
    match status:
        case HealthStatus.OK:
            return page_text("ok")
        case HealthStatus.DEGRADED:
            return page_text("degraded")
        case HealthStatus.UNREACHABLE:
            return page_text("unreachable")
        case HealthStatus.UNCONFIGURED:
            return page_text("not configured")
    assert_never(status)


@router.get(PAGE_HOME, response_class=HTMLResponse)
async def landing(request: Request) -> HTMLResponse:
    if cached_viewer(request).signed_in:
        return await render_home(request)
    status_texts = [(status.value, health_status_label(status)) for status in HealthStatus]
    status_texts.append((STATUS_TEXT_UNKNOWN, page_text("unknown")))
    return await render_page(
        request,
        "landing.html",
        {
            "nav_current": PAGE_HOME,
            "docs_path": DOCS_PATH,
            "health_path": HEALTH_PATH,
            "status_texts": status_texts,
            "session_lifetime_hours": int(BROWSER_SESSION_LIFETIME.total_seconds() // 3600),
        },
    )

"""The landing page (`GET /`): what a browser sees at the bare host, e.g.
https://qiita-miint.ucsd.edu/. Every visitor gets the same content, in their page
language and look.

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

from ..root_paths import DOCS_PATH, HEALTH_PATH
from .i18n import page_text
from .rendering import render_page
from .routing import page_router

router = page_router()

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
        },
    )

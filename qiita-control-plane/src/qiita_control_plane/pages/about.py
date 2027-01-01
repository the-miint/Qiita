"""`GET /about`: what the site is, a list of its sections, the design references and
the logo's provenance (`docs/web-ui-bibliography.md`, rendered at startup,
`pages.bibliography`), and the accessibility statement. Anyone may open it, and it
works without JavaScript. It shows no command panel.

The statement carries what WCAG 2.2 §5.3.1 asks of a conformance claim (its date, the
guidelines and their address, the level, the pages covered, the technologies relied
upon), the pages the claim leaves out and why, the time limits of a signed-in
session, and the address for accessibility problems. Every limit is rendered from the
value the server enforces: the session's lifetime and idle limit (`auth.token`), the
idle warning's lead (`rendering.IDLE_WARNING_LEAD`), all three as every page prints
them (`rendering.whole_units`), and the sign-in window
(`Settings.auth_handoff_freshness_seconds`).
"""

from datetime import date

from babel.dates import format_date
from qiita_common.page_paths import PAGE_ABOUT
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..deps import get_settings
from ..languages import catalog_dir_name
from .access import PageAccess
from .bibliography import Bibliography, load_app_bibliography
from .i18n import current_translations
from .rendering import render_page
from .routing import page_router

router = page_router(PageAccess.PUBLIC)

# The date of the accessibility claim (WCAG 2.2 §5.3.1): the UTC day on which the
# evaluation it rests on ended, a passing run of the browser tier (`make test-browser`,
# docs/testing.md, "Browser tier") over the pages it covers. A change to those pages or
# to the claim's level is evaluated again, and the new run's UTC day replaces this one.
ACCESSIBILITY_CLAIM_DATE = date(2027, 1, 1)
WCAG_URL = "https://www.w3.org/TR/WCAG22/"


@router.get(PAGE_ABOUT, response_class=HTMLResponse)
async def about_page(request: Request) -> HTMLResponse:
    bibliography = load_app_bibliography(request.app)
    settings = get_settings(request)
    locale = catalog_dir_name(current_translations().language)
    return await render_page(
        request,
        "about.html",
        {
            "nav_current": PAGE_ABOUT,
            # Nothing on it is session-specific, so it works without JavaScript for a
            # signed-in user too.
            "requires_js": False,
            "bibliography": bibliography.html if isinstance(bibliography, Bibliography) else None,
            "claim_date": format_date(ACCESSIBILITY_CLAIM_DATE, format="long", locale=locale),
            "claim_date_iso": ACCESSIBILITY_CLAIM_DATE.isoformat(),
            "wcag_url": WCAG_URL,
            "sign_in_window_seconds": settings.auth_handoff_freshness_seconds,
        },
    )

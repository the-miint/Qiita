"""`GET /about`: what the site is, the design references and the logo's provenance
(`docs/web-ui-bibliography.md`, rendered at startup, `pages.bibliography`),
and the accessibility statement. Anyone may open it, and it works without JavaScript.
It shows no command panel.

The statement carries what WCAG 2.2 §5.3.1 asks of a conformance claim (its date, the
guidelines and their address, the level, the pages covered, the technologies relied
upon), the pages the claim leaves out and why, the time limits of a signed-in
session, and the address for accessibility problems. Every limit is rendered from the
value the server enforces: the session's lifetime and idle limit (`auth.token`), the
idle warning's lead (`rendering.IDLE_WARNING_LEAD`) and the sign-in window
(`Settings.auth_handoff_freshness_seconds`).
"""

from datetime import date, timedelta

from babel.dates import format_date
from qiita_common.page_paths import PAGE_ABOUT
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..auth.token import BROWSER_SESSION_IDLE_LIMIT, BROWSER_SESSION_LIFETIME
from ..deps import get_settings
from ..languages import catalog_dir_name
from .access import PageAccess
from .bibliography import Bibliography, load_app_bibliography
from .i18n import current_translations
from .rendering import IDLE_WARNING_LEAD, render_page
from .routing import page_router

router = page_router(PageAccess.PUBLIC)

# The date of the accessibility claim (WCAG 2.2 §5.3.1): the day of the evaluation it
# rests on, a passing run of the browser tier (`make test-browser`, docs/testing.md,
# "Browser tier") over the pages it covers. A change to those pages or to the claim's
# level is evaluated again, and the new run's day replaces this one.
ACCESSIBILITY_CLAIM_DATE = date(2026, 12, 29)
WCAG_URL = "https://www.w3.org/TR/WCAG22/"


_HOUR = timedelta(hours=1)
_MINUTE = timedelta(minutes=1)


def whole_units(limit: timedelta, unit: timedelta) -> int:
    """`limit` as a count of `unit`; raises ValueError when it is not a whole count,
    since the statement would then print a limit shorter than the one enforced."""
    count, rest = divmod(limit, unit)
    if rest:
        raise ValueError(f"{limit} is not a whole number of {unit}")
    return count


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
            "session_hours": whole_units(BROWSER_SESSION_LIFETIME, _HOUR),
            "sign_in_window_seconds": settings.auth_handoff_freshness_seconds,
            "idle_minutes": whole_units(BROWSER_SESSION_IDLE_LIMIT, _MINUTE),
            "idle_warning_minutes": whole_units(IDLE_WARNING_LEAD, _MINUTE),
        },
    )

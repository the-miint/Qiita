"""The pages' Jinja environment and the one function that renders a page.

Rendering runs through `asyncio.to_thread`: Jinja renders synchronously on the
calling thread (its async mode still runs template code on the loop), and the
control plane is one process, so a large render on the loop would hold every
request, dispatch included. `to_thread` copies the task's context, so the
render reads the page language set for the request.
"""

import asyncio
import hashlib
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import timedelta
from functools import cache
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import assert_never

from babel import Locale
from jinja2 import Environment, StrictUndefined, Template
from qiita_common import page_paths
from qiita_common.api_paths import URL_AUTH_WHOAMI
from qiita_common.auth_constants import LAST_USED_AT_COALESCE_INTERVAL
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..auth.browser_session import CSRF_HEADER, REFRESH_HEADER
from ..auth.token import BROWSER_SESSION_IDLE_LIMIT, BROWSER_SESSION_LIFETIME
from ..config import Settings
from ..deps import get_settings
from ..languages import INTERFACE_LANGUAGES, catalog_dir_name
from ..root_paths import STATIC_PATH
from ..template_loading import build_template_environment, load_templates
from .access import page_access_at, serves
from .api_client import ApiAnswer
from .i18n import current_translations, install_page_gettext, page_language, resolve_page_language
from .locations import sign_in_location, terms_prompt_location
from .names import CSRF_FORM_FIELD, FIELD_LANGUAGE, FIELD_RETURN_TO
from .preferences import (
    Preferences,
    parse_color_scheme,
    parse_density,
    read_preferences,
    set_preferences_cookie,
    with_csrf_value,
)
from .return_path import return_path_to, safe_return_path
from .session import PageViewer, cached_viewer, load_page_viewer

_log = logging.getLogger(__name__)

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates" / "pages"
# Every page template's file name ends `.html`.
PAGE_TEMPLATE_EXTENSION = "html"
STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

# Anonymous pages render from the preferences cookie and Accept-Language. Only a
# page with no CSRF value (an error page for a visitor without the cookie) may be
# stored; every other page is sent `no-store` (`render_page`).
ANONYMOUS_PAGE_VARY = "Cookie, Accept-Language"
# A page rendered for a browser session carries its sign-out form and CSRF value,
# so neither the browser nor a proxy keeps it.
SESSION_PAGE_CACHE_CONTROL = "private, no-store"
SESSION_PAGE_VARY = "Cookie"

# How long before the idle limit the idle warning appears (`static/pages/session.js`).
# WCAG 2.2.1 asks for at least 20 seconds to extend a time limit; the warning comes
# this long before the earliest moment the server can refuse.
IDLE_WARNING_LEAD = timedelta(minutes=2)

_HOUR = timedelta(hours=1)
_MINUTE = timedelta(minutes=1)


def whole_units(limit: timedelta, unit: timedelta) -> int:
    """`limit` as a count of `unit`; raises ValueError when it is not a whole count,
    since a page would then print a limit shorter than the one enforced."""
    count, rest = divmod(limit, unit)
    if rest:
        raise ValueError(f"{limit} is not a whole number of {unit}")
    return count


# `<html data-scheme>` for a visitor who chose none: the stylesheet follows the
# device's `prefers-color-scheme`.
SCHEME_MATCH_DEVICE = "system"


def _autoescape(template_name: str | None) -> bool:
    """Jinja's per-template autoescape hook, answering True for every name: every
    page template is HTML, and every value is escaped, free text included (titles,
    abstracts, failure reasons, logs). The effect is that of `autoescape=True`; the
    hook form lets a test ask `Environment.autoescape(name)` for a given template
    name, as with Jinja's `select_autoescape`."""
    return True


def build_environment(templates_dir: Path = TEMPLATES_DIR) -> Environment:
    """The pages' environment (`template_loading.build_template_environment`), with
    the page gettext installed."""
    environment = build_template_environment(
        templates_dir,
        autoescape=_autoescape,
        undefined=StrictUndefined,
        extensions=["jinja2.ext.i18n"],
    )
    install_page_gettext(environment)
    return environment


PAGE_ENVIRONMENT = build_environment()


def load_page_templates(environment: Environment = PAGE_ENVIRONMENT) -> None:
    """Load every page template (`template_loading.load_templates`)."""
    load_templates(environment, extensions=[PAGE_TEMPLATE_EXTENSION])


try:
    _PACKAGE_VERSION = version("qiita-control-plane")
except PackageNotFoundError:
    _PACKAGE_VERSION = "unknown"


def static_files_hash(directory: Path = STATIC_DIR) -> str:
    """A hash of every file under the static directory, names and bytes."""
    digest = hashlib.sha256()
    for path in sorted(p for p in directory.rglob("*") if p.is_file()):
        digest.update(path.relative_to(directory).as_posix().encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()[:12]


@cache
def startup_static_hash() -> str:
    return static_files_hash()


def asset_version(settings: Settings) -> str:
    """The `?v=` on asset URLs, so a browser cache never pairs a new page with an
    old stylesheet or script: the deployed commit, or, when the deploy wrote none,
    a hash of the static files taken once per process."""
    return settings.build_sha or startup_static_hash()


def asset_url(settings: Settings, name: str) -> str:
    return f"{STATIC_PATH}/{name}?v={asset_version(settings)}"


def scheme_attribute(color_scheme: UiColorScheme) -> str:
    return color_scheme.value or SCHEME_MATCH_DEVICE


# The logo on a light background, and the one for a dark background.
LOGO = "pages/logo.png"
LOGO_ON_DARK = "pages/logo-clear.png"


def color_scheme_meta(color_scheme: UiColorScheme) -> str:
    """`<meta name="color-scheme">`: the schemes the browser may draw its own
    controls in."""
    match color_scheme:
        case UiColorScheme.UNSET:
            return "light dark"
        case UiColorScheme.DARK:
            return "dark"
        case UiColorScheme.LIGHT | UiColorScheme.HIGH_CONTRAST | UiColorScheme.CLASSIC:
            return "light"
    assert_never(color_scheme)


def logo_sources(color_scheme: UiColorScheme) -> tuple[str, str]:
    """The header logo, and the one a device in dark mode swaps in: the logo for a
    dark background when the visitor chose no scheme, else the same logo, so that
    every page's logo is one `<picture>` whose sources the Settings preview sets
    (`static/pages/settings_preview.js`). Classic's header is dark."""
    match color_scheme:
        case UiColorScheme.UNSET:
            return LOGO, LOGO_ON_DARK
        case UiColorScheme.DARK | UiColorScheme.CLASSIC:
            return LOGO_ON_DARK, LOGO_ON_DARK
        case UiColorScheme.LIGHT | UiColorScheme.HIGH_CONTRAST:
            return LOGO, LOGO
    assert_never(color_scheme)


@dataclass(frozen=True)
class SchemeLook:
    """What a page takes from its color scheme: `<html data-scheme>`, `<meta
    name="color-scheme">`, and the header logo and the one a device in dark mode
    swaps in (`logo_sources`), as static asset names."""

    scheme: str
    color_scheme_meta: str
    logo: str
    logo_dark_device: str


def scheme_look(color_scheme: UiColorScheme) -> SchemeLook:
    logo, logo_dark_device = logo_sources(color_scheme)
    return SchemeLook(
        scheme=scheme_attribute(color_scheme),
        color_scheme_meta=color_scheme_meta(color_scheme),
        logo=logo,
        logo_dark_device=logo_dark_device,
    )


def density_attribute(density: UiDensity) -> str:
    return density.value or UiDensity.COMFORTABLE.value


def language_flag(option: UiLanguage) -> str:
    """The flag shown beside a page language's name (hidden from screen readers)."""
    match option:
        case UiLanguage.EN_US:
            return "🇺🇸"
        case UiLanguage.ES_MX:
            return "🇲🇽"
        case UiLanguage.UNSET:
            raise ValueError("an unset language is not a page language")
    assert_never(option)


def page_preferences(stored: Preferences, viewer: PageViewer) -> Preferences:
    """The language, color scheme and density: `stored` (the preferences cookie's)
    when the viewer has no profile. With a profile, each setting the profile sets;
    for one it leaves unset, `stored`'s, or unset when the profile alone applies
    (`session.PageViewer.profile_only`). The language is
    `PageViewer.chosen_language`; the CSRF value is `stored`'s."""
    profile = viewer.profile
    if profile is None:
        return stored
    fallback = Preferences() if viewer.profile_only else stored
    color_scheme = parse_color_scheme(profile.get("ui_color_scheme"))
    density = parse_density(profile.get("ui_density"))
    return Preferences(
        language=viewer.chosen_language(stored),
        color_scheme=(
            color_scheme if color_scheme is not UiColorScheme.UNSET else fallback.color_scheme
        ),
        density=density if density is not UiDensity.UNSET else fallback.density,
        csrf_value=stored.csrf_value,
    )


# The `request.state` attribute naming the page a form was sent from (`set_form_page`).
_STATE_FORM_PAGE = "page_form_page"


def set_form_page(request: Request, page_path: str) -> None:
    """Name the page whose form sent this request, for the pages rendered in answer
    to it to return to (`page_return_path`). Called by a page route that answers a
    method other than GET."""
    setattr(request.state, _STATE_FORM_PAGE, page_path)


def page_return_path(request: Request) -> str | None:
    """The page to come back to, checked by `safe_return_path`, or None for the home
    page. For a GET or HEAD it is the request's path and query, without a notice of
    an earlier post (`return_path.return_path_to`). For another method it is the
    page `set_form_page` named, else None: the request's own path may answer only
    that method, and the browser comes back to a page with a GET, which such a path
    answers with 405.

    Every value a page carries from its own URL (the sign-in and terms links, the
    forms' return field) comes from here: a page rendered under the API (the
    sign-in handoff's) has a query, the sign-in's token included, that must not be
    copied into the page."""
    if request.method in ("GET", "HEAD"):
        return return_path_to(request.url.path, request.url.query)
    return safe_return_path(getattr(request.state, _STATE_FORM_PAGE, None))


def _session_context(viewer: PageViewer, return_to: str | None) -> dict[str, object]:
    """What the header and the idle warning need: the sign-in link without a
    session; with one, the sign-out form, the terms prompt link before acceptance,
    and the idle limit for `session.js`, from the constants the server enforces.
    Also the session's limits as a page prints them, in whole hours and minutes
    (`whole_units`)."""
    session = viewer.session
    return {
        # The header's sign-in link or sign-out form; a page may leave them out.
        "show_session_controls": True,
        "session_active": session is not None,
        "signed_in": viewer.signed_in,
        "sign_in_href": sign_in_location(return_to),
        "terms_prompt_href": terms_prompt_location(return_to),
        "csrf_header": CSRF_HEADER,
        "refresh_header": REFRESH_HEADER,
        "whoami_url": URL_AUTH_WHOAMI,
        "idle_limit_seconds": int(BROWSER_SESSION_IDLE_LIMIT.total_seconds()),
        "idle_slack_seconds": int(LAST_USED_AT_COALESCE_INTERVAL.total_seconds()),
        "idle_warning_lead_seconds": int(IDLE_WARNING_LEAD.total_seconds()),
        "session_lifetime_hours": whole_units(BROWSER_SESSION_LIFETIME, _HOUR),
        "idle_limit_minutes": whole_units(BROWSER_SESSION_IDLE_LIMIT, _MINUTE),
        "idle_warning_lead_minutes": whole_units(IDLE_WARNING_LEAD, _MINUTE),
    }


def _base_context(
    request: Request, settings: Settings, preferences: Preferences, viewer: PageViewer
) -> dict[str, object]:
    language = current_translations().language
    look = scheme_look(preferences.color_scheme)
    return_to = page_return_path(request)
    return {
        **_session_context(viewer, return_to),
        "page_lang": language.value,
        "page_language": language,
        "scheme": look.scheme,
        "color_scheme_meta": look.color_scheme_meta,
        "logo": look.logo,
        "logo_dark_device": look.logo_dark_device,
        "density": density_attribute(preferences.density),
        # The header links only to the pages the viewer may open.
        "viewer_can_open": lambda path: serves(page_access_at(request.app, path), viewer),
        "paths": page_paths,
        "asset_url": lambda name: asset_url(settings, name),
        "contact_email": settings.require_contact_email(),
        # The `lang` of user-entered text: study titles, abstracts and descriptions.
        "content_lang": settings.content_language.value,
        "version": settings.build_version or _PACKAGE_VERSION,
        "build_sha": settings.build_sha,
        "nav_current": None,
        "live_message": None,
        # A page in its signed-in view needs JavaScript (the idle warning); without
        # it the page shows only the no-JavaScript message and the header.
        "requires_js": viewer.signed_in,
        "csrf_field": CSRF_FORM_FIELD,
        "csrf_value": preferences.csrf_value,
        "field_language": FIELD_LANGUAGE,
        "field_return_to": FIELD_RETURN_TO,
        "return_to": return_to or page_paths.PAGE_HOME,
        "language_switch": [
            (option, language_name(option), language_flag(option)) for option in INTERFACE_LANGUAGES
        ],
    }


@cache
def language_name(language: UiLanguage) -> str:
    """A language's name in that language, from Babel's CLDR data, first letter
    capitalized: "Español (México)"."""
    name = Locale.parse(catalog_dir_name(language)).get_display_name(catalog_dir_name(language))
    return name[:1].upper() + name[1:]


async def render_page(
    request: Request,
    template: str | Template,
    context: Mapping[str, object] | None = None,
    *,
    status_code: int = 200,
    headers: Mapping[str, str] | None = None,
    issue_csrf_value: bool = True,
) -> HTMLResponse:
    """Render a page template off the event loop into an HTML response. The page
    language must already be set (`i18n.page_language`), and the viewer read
    (`session.load_page_viewer`; a page rendered before then is anonymous).

    Every page carries a CSRF value for its forms (the header's language switch
    among them). A browser session's is the session's, and its page is
    `private, no-store`. An anonymous visitor's is the preferences cookie's, and a
    cookie without one gets one here, set on the response, unless
    `issue_csrf_value` is False (an error page); then a visitor without a value
    gets no forms that need it. A page carrying the value is `no-store`, since it
    is tied to one browser.
    """
    settings = get_settings(request)
    viewer = cached_viewer(request)
    stored = read_preferences(request)
    if viewer.session is not None:
        preferences = replace(
            page_preferences(stored, viewer), csrf_value=viewer.session.csrf_value
        )
    else:
        preferences = with_csrf_value(stored) if issue_csrf_value else stored
    full_context = _base_context(request, settings, preferences, viewer)
    full_context.update(context or {})
    compiled = PAGE_ENVIRONMENT.get_template(template)
    body = await asyncio.to_thread(compiled.render, full_context)
    response = HTMLResponse(body, status_code=status_code, headers=dict(headers or {}))
    if viewer.session is not None:
        response.headers["Vary"] = SESSION_PAGE_VARY
        response.headers["Cache-Control"] = SESSION_PAGE_CACHE_CONTROL
        return response
    response.headers["Vary"] = ANONYMOUS_PAGE_VARY
    if preferences.csrf_value is not None:
        response.headers["Cache-Control"] = "no-store"
    if preferences.csrf_value != stored.csrf_value:
        set_preferences_cookie(response, preferences)
    return response


def failed_read_status(answer: ApiAnswer) -> int:
    """The status a page answers for an in-process read it could not show: the API's,
    or 502 for a success whose body the page cannot read."""
    return answer.status_code if not answer.ok else 502


async def render_read_error(
    request: Request,
    template: str,
    context: Mapping[str, object],
    answer: ApiAnswer,
    *,
    error_key: str = "read_error",
) -> HTMLResponse:
    """`template` with the failed read's message (`ApiAnswer.error_message`) under
    `error_key`, at `failed_read_status`."""
    return await render_page(
        request,
        template,
        {**context, error_key: answer.error_message()},
        status_code=failed_read_status(answer),
    )


async def render_without_page_handler(
    request: Request,
    template: str,
    build_context: Callable[[], Mapping[str, object]],
    *,
    status_code: int,
    headers: Mapping[str, str] | None = None,
) -> HTMLResponse:
    """Render a page without a page route's handler (`routing.PageRoute`). It reads
    the viewer itself (a failure is logged, and the viewer kept on the request, else
    anonymous, is used), sets the page language from it, and calls `build_context`
    inside that language, so the text it builds is translated. The page shows
    without JavaScript (`requires_js` False) and issues no CSRF value
    (`render_page`'s `issue_csrf_value`)."""
    try:
        viewer = await load_page_viewer(request)
    except Exception:
        _log.exception(
            "page without a page route's handler, %s: reading the session failed",
            request.url.path,
        )
        viewer = cached_viewer(request)
    with page_language(resolve_page_language(request, viewer)):
        return await render_page(
            request,
            template,
            {**build_context(), "requires_js": False},
            status_code=status_code,
            headers=headers,
            issue_csrf_value=False,
        )

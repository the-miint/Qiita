"""The pages' Jinja environment and the one function that renders a page.

Rendering runs through `asyncio.to_thread`: Jinja renders synchronously on the
calling thread (its async mode still runs template code on the loop), and the
control plane is one process, so a large render on the loop would hold every
request, dispatch included. `to_thread` copies the task's context, so the
render reads the page language set for the request.
"""

import asyncio
import hashlib
from collections.abc import Mapping
from functools import cache
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import assert_never

from babel import Locale
from jinja2 import Environment, FileSystemLoader, StrictUndefined, Template
from qiita_common import page_paths
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from starlette.requests import Request
from starlette.responses import HTMLResponse

from ..config import Settings
from ..deps import get_settings
from ..languages import INTERFACE_LANGUAGES, catalog_dir_name
from ..root_paths import STATIC_PATH
from .i18n import current_translations, install_page_gettext
from .names import CSRF_FORM_FIELD, FIELD_LANGUAGE, FIELD_RETURN_TO
from .preferences import Preferences, read_preferences, set_preferences_cookie, with_csrf_value

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates" / "pages"
STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

# Anonymous pages render from the preferences cookie and Accept-Language. Only a
# page with no CSRF value (an error page for a visitor without the cookie) may be
# stored; every other page is sent `no-store` (`render_page`).
ANONYMOUS_PAGE_VARY = "Cookie, Accept-Language"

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


def build_environment() -> Environment:
    environment = Environment(
        loader=FileSystemLoader(str(TEMPLATES_DIR)),
        autoescape=_autoescape,
        undefined=StrictUndefined,
        extensions=["jinja2.ext.i18n"],
        trim_blocks=True,
        lstrip_blocks=True,
    )
    install_page_gettext(environment)
    return environment


PAGE_ENVIRONMENT = build_environment()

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


def logo_sources(color_scheme: UiColorScheme) -> tuple[str, str | None]:
    """The header logo, and the one a device in dark mode swaps in when the visitor
    chose no scheme (None otherwise). Classic's header is dark."""
    match color_scheme:
        case UiColorScheme.UNSET:
            return LOGO, LOGO_ON_DARK
        case UiColorScheme.DARK | UiColorScheme.CLASSIC:
            return LOGO_ON_DARK, None
        case UiColorScheme.LIGHT | UiColorScheme.HIGH_CONTRAST:
            return LOGO, None
    assert_never(color_scheme)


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


def request_page_path(request: Request) -> str:
    """The path and query the request asked for, which a form on the page returns
    to."""
    query = request.url.query
    return f"{request.url.path}?{query}" if query else request.url.path


def _base_context(
    request: Request, settings: Settings, preferences: Preferences
) -> dict[str, object]:
    language = current_translations().language
    logo, logo_dark_device = logo_sources(preferences.color_scheme)
    return {
        "page_lang": language.value,
        "page_language": language,
        "scheme": scheme_attribute(preferences.color_scheme),
        "color_scheme_meta": color_scheme_meta(preferences.color_scheme),
        "logo": logo,
        "logo_dark_device": logo_dark_device,
        "density": density_attribute(preferences.density),
        "paths": page_paths,
        "asset_url": lambda name: asset_url(settings, name),
        "contact_email": settings.require_contact_email(),
        "version": settings.build_version or _PACKAGE_VERSION,
        "build_sha": settings.build_sha,
        "nav_current": None,
        "live_message": None,
        "requires_js": False,
        "csrf_field": CSRF_FORM_FIELD,
        "csrf_value": preferences.csrf_value,
        "field_language": FIELD_LANGUAGE,
        "field_return_to": FIELD_RETURN_TO,
        "return_to": request_page_path(request),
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
    language must already be set (`i18n.page_language`).

    Every page carries a CSRF value for its forms (the header's language switch
    among them): an anonymous visitor's is the preferences cookie's, and a cookie
    without one gets one here, set on the response, unless `issue_csrf_value` is
    False (an error page); then a visitor without a value gets no forms that need
    it. A page carrying the value is `no-store`, since it is tied to one browser.
    """
    settings = get_settings(request)
    stored = read_preferences(request)
    preferences = with_csrf_value(stored) if issue_csrf_value else stored
    full_context = _base_context(request, settings, preferences)
    full_context.update(context or {})
    compiled = PAGE_ENVIRONMENT.get_template(template)
    body = await asyncio.to_thread(compiled.render, full_context)
    response = HTMLResponse(body, status_code=status_code, headers=dict(headers or {}))
    response.headers["Vary"] = ANONYMOUS_PAGE_VARY
    if preferences.csrf_value is not None:
        response.headers["Cache-Control"] = "no-store"
    if preferences.csrf_value != stored.csrf_value:
        set_preferences_cookie(response, preferences)
    return response

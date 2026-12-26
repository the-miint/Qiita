"""Settings for an anonymous visitor: language, color scheme and density, kept in
the preferences cookie (`pages.preferences`).

Every page sets the cookie with a random CSRF value when it has none
(`rendering.render_page`), so the form's hidden field has a value to match. The
POST refuses a form whose field does not match the cookie's value (a post from
another site cannot read it), saves the choices, renews the cookie and redirects:
back to Settings with a "saved" notice, or, for the header's language switch, to
the page it was sent from.

Each setting offers an unset choice, preselected when nothing is stored: the
language then follows the browser's `Accept-Language`, and the density is
Comfortable.
"""

import hmac
from typing import assert_never
from urllib.parse import unquote, urlsplit

from fastapi import Query
from markupsafe import Markup
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from qiita_common.page_paths import PAGE_SETTINGS
from starlette.datastructures import FormData
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from ..languages import INTERFACE_LANGUAGES
from .errors import is_page_path, render_error_page
from .forms import read_page_form
from .i18n import page_text
from .names import (
    CSRF_FORM_FIELD,
    FIELD_COLOR_SCHEME,
    FIELD_DENSITY,
    FIELD_LANGUAGE,
    FIELD_RETURN_TO,
)
from .preferences import (
    Preferences,
    parse_color_scheme,
    parse_density,
    parse_language,
    read_preferences,
    set_preferences_cookie,
)
from .rendering import language_flag, language_name, render_page
from .routing import page_router

router = page_router()

# The query parameter the redirect after a save carries, which shows the notice.
SAVED_QUERY = "saved"
SAVED_LOCATION = f"{PAGE_SETTINGS}?{SAVED_QUERY}=true"

# The Settings form sends four fields (`csrf_token`, language, color scheme,
# density), the language switch three (`csrf_token`, language, return path); the
# limit leaves room for a field a later release adds before the page changes.
_MAX_FORM_FIELDS = 8

# A return path longer than this falls back to Settings.
_MAX_RETURN_PATH_LENGTH = 2048
# How many times a return path is percent-decoded and checked again, for a path
# encoded more than once.
_DECODE_ROUNDS = 3


def color_scheme_label(option: UiColorScheme) -> Markup:
    match option:
        case UiColorScheme.UNSET:
            return page_text("Match my device")
        case UiColorScheme.LIGHT:
            return page_text("Light")
        case UiColorScheme.DARK:
            return page_text("Dark")
        case UiColorScheme.HIGH_CONTRAST:
            return page_text("High contrast")
        case UiColorScheme.CLASSIC:
            return page_text("Classic")
    assert_never(option)


def density_label(option: UiDensity) -> Markup:
    match option:
        case UiDensity.UNSET:
            return page_text("Default")
        case UiDensity.COMFORTABLE:
            return page_text("Comfortable")
        case UiDensity.COMPACT:
            return page_text("Compact")
    assert_never(option)


def safe_return_path(value: object) -> str | None:
    """`value` when it is a path on this host that a page answers, else None.

    Refused: anything not starting with one `/` (an absolute URL, `//host`), a
    backslash or control character anywhere (the WHATWG URL parser reads `\\` as
    `/` in an http(s) URL, so `/\\host` is `//host`), and the same forms
    percent-encoded (`/%2F%2Fhost`, `/%5Chost`)."""
    if not isinstance(value, str) or len(value) > _MAX_RETURN_PATH_LENGTH:
        return None
    decoded = value
    for _ in range(_DECODE_ROUNDS + 1):
        if (
            not decoded.startswith("/")
            or decoded.startswith("//")
            or "\\" in decoded
            or any(ord(c) < 0x20 or ord(c) == 0x7F for c in decoded)
        ):
            return None
        decoded = unquote(decoded)
    parts = urlsplit(value)
    if parts.scheme or parts.netloc or not is_page_path(parts.path):
        return None
    return value


def _submitted_preferences(form: FormData, stored: Preferences) -> Preferences:
    """The choices a form saves: a field it carries, parsed; one it leaves out
    (the language switch sends only the language), the stored value."""

    return Preferences(
        language=(
            parse_language(form.get(FIELD_LANGUAGE)) if FIELD_LANGUAGE in form else stored.language
        ),
        color_scheme=(
            parse_color_scheme(form.get(FIELD_COLOR_SCHEME))
            if FIELD_COLOR_SCHEME in form
            else stored.color_scheme
        ),
        density=(
            parse_density(form.get(FIELD_DENSITY)) if FIELD_DENSITY in form else stored.density
        ),
        csrf_value=stored.csrf_value,
    )


def _save(response: Response, preferences: Preferences) -> None:
    """Keep an anonymous visitor's choices in the preferences cookie. (A signed-in
    visitor's choices belong in their profile; that save goes here too, so both
    forms keep one save path.)"""
    set_preferences_cookie(response, preferences)


@router.get(PAGE_SETTINGS, response_class=HTMLResponse)
async def settings_page(request: Request, saved: bool = Query(False)) -> HTMLResponse:
    stored = read_preferences(request)
    return await render_page(
        request,
        "settings.html",
        {
            "nav_current": PAGE_SETTINGS,
            "live_message": page_text("Settings saved.") if saved else None,
            "field_color_scheme": FIELD_COLOR_SCHEME,
            "field_density": FIELD_DENSITY,
            "languages": [
                (UiLanguage.UNSET, page_text("Match my browser"), None),
                *(
                    (option, language_name(option), language_flag(option))
                    for option in INTERFACE_LANGUAGES
                ),
            ],
            "selected_language": stored.language,
            "color_schemes": [(option, color_scheme_label(option)) for option in UiColorScheme],
            "selected_color_scheme": stored.color_scheme,
            "densities": [(option, density_label(option)) for option in UiDensity],
            "selected_density": stored.density,
        },
    )


@router.post(PAGE_SETTINGS)
async def save_settings(request: Request) -> Response:
    stored = read_preferences(request)
    form = await read_page_form(request, max_fields=_MAX_FORM_FIELDS)
    submitted = form.get(CSRF_FORM_FIELD)
    if (
        stored.csrf_value is None
        or not isinstance(submitted, str)
        or not hmac.compare_digest(submitted.encode(), stored.csrf_value.encode())
    ):
        return await render_error_page(request, 403, headers={"Cache-Control": "no-store"})
    location = SAVED_LOCATION
    if FIELD_RETURN_TO in form:
        location = safe_return_path(form.get(FIELD_RETURN_TO)) or SAVED_LOCATION
    response = RedirectResponse(location, status_code=303)
    _save(response, _submitted_preferences(form, stored))
    return response

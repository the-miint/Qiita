"""The anonymous preferences cookie, `__Host-qiita_prefs`.

It holds an anonymous visitor's language, color scheme and density, which the
server reads when it renders, and a random value the Settings form echoes back as
its CSRF token. It carries no credential. Value: `key:value` pairs joined by `|`,
characters a cookie carries unquoted, e.g. `lang:es-MX|scheme:dark|csrf:…`. A value
outside a setting's allowed set (an edited cookie, a language a later release
removes) reads as unset.
"""

import re
import secrets
from dataclasses import dataclass, replace
from typing import Any

from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from starlette.requests import Request
from starlette.responses import Response

from ..languages import INTERFACE_LANGUAGES
from .names import PREFERENCES_COOKIE_NAME

PREFERENCES_COOKIE_MAX_AGE_SECONDS = 365 * 24 * 60 * 60

# `secrets.token_urlsafe(32)`: 43 characters of the URL-safe base64 alphabet.
_CSRF_VALUE_BYTES = 32
_CSRF_VALUE_RE = re.compile(r"^[A-Za-z0-9_-]{43}$")

_KEY_LANGUAGE = "lang"
_KEY_COLOR_SCHEME = "scheme"
_KEY_DENSITY = "density"
_KEY_CSRF = "csrf"


@dataclass(frozen=True)
class Preferences:
    language: UiLanguage = UiLanguage.UNSET
    color_scheme: UiColorScheme = UiColorScheme.UNSET
    density: UiDensity = UiDensity.UNSET
    csrf_value: str | None = None


def new_csrf_value() -> str:
    return secrets.token_urlsafe(_CSRF_VALUE_BYTES)


def parse_language(value: object) -> UiLanguage:
    """A submitted or stored language, or UNSET when it is not a page language."""
    if isinstance(value, str):
        for language in INTERFACE_LANGUAGES:
            if value == language.value:
                return language
    return UiLanguage.UNSET


def parse_color_scheme(value: object) -> UiColorScheme:
    if isinstance(value, str):
        try:
            return UiColorScheme(value)
        except ValueError:
            pass
    return UiColorScheme.UNSET


def parse_density(value: object) -> UiDensity:
    if isinstance(value, str):
        try:
            return UiDensity(value)
        except ValueError:
            pass
    return UiDensity.UNSET


def parse_preferences_cookie(value: str | None) -> Preferences:
    if not value:
        return Preferences()
    fields: dict[str, str] = {}
    for pair in value.split("|"):
        key, separator, item = pair.partition(":")
        if separator:
            fields[key] = item
    csrf_value = fields.get(_KEY_CSRF)
    return Preferences(
        language=parse_language(fields.get(_KEY_LANGUAGE)),
        color_scheme=parse_color_scheme(fields.get(_KEY_COLOR_SCHEME)),
        density=parse_density(fields.get(_KEY_DENSITY)),
        csrf_value=csrf_value if csrf_value and _CSRF_VALUE_RE.match(csrf_value) else None,
    )


def read_preferences(request: Request) -> Preferences:
    return parse_preferences_cookie(request.cookies.get(PREFERENCES_COOKIE_NAME))


def with_csrf_value(preferences: Preferences) -> Preferences:
    """The same preferences, with a new CSRF value if they had none."""
    if preferences.csrf_value is not None:
        return preferences
    return replace(preferences, csrf_value=new_csrf_value())


def preferences_cookie_value(preferences: Preferences) -> str:
    pairs = [
        (_KEY_LANGUAGE, preferences.language.value),
        (_KEY_COLOR_SCHEME, preferences.color_scheme.value),
        (_KEY_DENSITY, preferences.density.value),
        (_KEY_CSRF, preferences.csrf_value or ""),
    ]
    return "|".join(f"{key}:{value}" for key, value in pairs if value)


# The cookie's attributes. `__Host-` makes browsers refuse it unless it is
# `Secure`, `Path=/` and has no `Domain`.
PREFERENCES_COOKIE_TRANSPORT: dict[str, Any] = {
    "path": "/",
    "secure": True,
    "httponly": True,
    "samesite": "lax",
}


def set_preferences_cookie(response: Response, preferences: Preferences) -> None:
    """Write the cookie for another year."""
    response.set_cookie(
        PREFERENCES_COOKIE_NAME,
        preferences_cookie_value(preferences),
        max_age=PREFERENCES_COOKIE_MAX_AGE_SECONDS,
        **PREFERENCES_COOKIE_TRANSPORT,
    )


def clear_preferences_cookie(response: Response) -> None:
    """Delete the cookie: empty, `Max-Age=0`, with the attributes it was set with."""
    response.set_cookie(PREFERENCES_COOKIE_NAME, "", max_age=0, **PREFERENCES_COOKIE_TRANSPORT)

"""Numbers and times in the page language (CLDR, through Babel).

A time is shown in UTC with the zone named: the server does not know the
reader's time zone, and the `<time datetime>` attribute carries the exact
instant for any tool that reads it.
"""

from datetime import UTC, datetime

from babel.dates import format_datetime
from babel.numbers import format_decimal

from ..languages import catalog_dir_name
from .i18n import current_translations


def _locale() -> str:
    return catalog_dir_name(current_translations().language)


def format_number(value: int) -> str:
    """A count in the page language's digits and grouping."""
    return format_decimal(value, locale=_locale())


def format_time(value: datetime) -> str:
    """A date and time in the page language, in UTC, followed by "UTC"."""
    return f"{format_datetime(value, format='medium', tzinfo=UTC, locale=_locale())} UTC"


def iso_time(value: datetime) -> str:
    """The `datetime` attribute of a `<time>` element: ISO 8601 in UTC."""
    return value.astimezone(UTC).isoformat()


def template_helpers() -> dict[str, object]:
    """The formatting functions the page templates call."""
    return {"format_number": format_number, "format_time": format_time, "iso_time": iso_time}

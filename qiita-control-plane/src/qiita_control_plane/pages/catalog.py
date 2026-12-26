"""The pages' message catalogs as data: the strings the templates and page modules
use, and how each language's catalog covers them.

`extract_messages` runs the same extraction as `pybabel extract` (the method map in
`babel.cfg`, the keywords below). To refresh the catalogs after changing a page's
text, from `qiita-control-plane/`:

    uv run pybabel extract -F babel.cfg -k page_text -k attribute_text -k _attr \\
        --no-location --omit-header -o messages.pot .
    uv run pybabel update -i messages.pot -d src/qiita_control_plane/locale \\
        -D messages --no-fuzzy-matching --ignore-obsolete
    rm messages.pot

then translate the new es-MX entries and run `make build-control-plane`, which
compiles them.
"""

import re
from dataclasses import dataclass
from pathlib import Path

from babel.messages.catalog import Catalog
from babel.messages.extract import extract_from_dir
from babel.messages.frontend import parse_mapping_cfg
from babel.messages.pofile import read_po
from qiita_common.models.user import UiLanguage

from .i18n import CATALOG_DOMAIN, LOCALE_DIR, SOURCE_LANGUAGE, catalog_dir_name

PACKAGE_ROOT = Path(__file__).resolve().parents[3]
BABEL_CONFIG = PACKAGE_ROOT / "babel.cfg"
# `pybabel extract`'s default keywords plus the pages' own: `i18n.page_text`, and
# `i18n.attribute_text`, which templates call as `_attr`.
EXTRACT_KEYWORDS = {
    "_": None,
    "gettext": None,
    "ngettext": (1, 2),
    "page_text": None,
    "attribute_text": None,
    "_attr": None,
}

# A `%(name)s` placeholder, as Jinja's newstyle gettext and `page_text` fill them.
_PLACEHOLDER_RE = re.compile(r"%\((\w+)\)")


def extract_messages() -> set[str]:
    """Every message id the page templates and page modules use (the singular id
    of a plural message)."""
    with BABEL_CONFIG.open() as handle:
        method_map, options_map = parse_mapping_cfg(handle)
    return {
        message if isinstance(message, str) else message[0]
        for _filename, _lineno, message, _comments, _context in extract_from_dir(
            str(PACKAGE_ROOT), method_map, options_map, keywords=EXTRACT_KEYWORDS
        )
    }


def catalog_path(language: UiLanguage) -> Path:
    return LOCALE_DIR / catalog_dir_name(language) / "LC_MESSAGES" / f"{CATALOG_DOMAIN}.po"


def read_catalog(language: UiLanguage) -> Catalog:
    with catalog_path(language).open("rb") as handle:
        return read_po(handle, locale=catalog_dir_name(language), domain=CATALOG_DOMAIN)


def placeholders(text: str) -> set[str]:
    return set(_PLACEHOLDER_RE.findall(text))


@dataclass(frozen=True)
class CatalogGaps:
    """How a translated catalog covers the source catalog."""

    language: UiLanguage
    # Source ids with no translation; they render in en-US.
    missing: tuple[str, ...]
    # Source ids whose translation names other placeholders than the source.
    placeholder_mismatches: tuple[str, ...]


def catalog_gaps(language: UiLanguage) -> CatalogGaps:
    if language is SOURCE_LANGUAGE:
        raise ValueError("the source catalog is the reference, not a translation")
    source = read_catalog(SOURCE_LANGUAGE)
    translated = read_catalog(language)
    missing: list[str] = []
    mismatches: list[str] = []
    for message in source:
        if not message.id:
            continue
        key = message.id if isinstance(message.id, str) else message.id[0]
        entry = translated.get(message.id)
        strings = (
            ()
            if entry is None
            else (entry.string if isinstance(entry.string, tuple) else (entry.string,))
        )
        if not strings or not all(strings):
            missing.append(key)
            continue
        ids = message.id if isinstance(message.id, tuple) else (message.id,)
        expected = set().union(*(placeholders(i) for i in ids))
        if any(placeholders(s) != expected for s in strings):
            mismatches.append(key)
    return CatalogGaps(
        language=language,
        missing=tuple(sorted(missing)),
        placeholder_mismatches=tuple(sorted(mismatches)),
    )

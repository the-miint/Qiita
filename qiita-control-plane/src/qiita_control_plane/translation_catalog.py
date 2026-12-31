"""The web interface's gettext catalogs as data: the strings the pages use, and how
each language's catalog covers them.

The source language's catalog (`languages.SOURCE_LANGUAGE`) is the reference: its
messages are every string the interface writes. Each other interface language is
compared against it, message by message, keyed by msgid and msgctxt: a message the
language's catalog lacks, leaves empty in any plural form, or marks fuzzy is
missing. A translation is a placeholder mismatch when it names other placeholders
than the reference text does, or names one fewer or more times (compared by name,
`placeholder_names`), or when it fails to format the way the pages format it
(`format_error`), or when it formats but renders a value another way
(`conversion_change`). The format check fills each placeholder with a value of the
kind the reference's conversion implies: `%(contact)s` translated as `%(contact)d`
raises on text. Every change of conversion is reported except the allowed ones:
`d` to `i` or back, a number conversion to `s` (which may render the number
differently: `%(n).2f` as `%(n)s`), and, for a plural message's `num`, a change
among `s`, `d` and `i`. `%(n)d` translated as `%(n)x` or `%(n)f`, or `%(name)s` as
`%(name)r`, formats and is reported. A translation that fails to format renders the
reference text instead (`pages.i18n`); one that drops a placeholder renders without
its value.

`extract_messages` runs the same extraction as `pybabel extract` (the method map in
`babel.cfg`, the keywords below). To refresh the catalogs after changing a page's
text, run `make update-catalogs` (`update_catalogs`), then translate the new es-MX
entries and run `make build-control-plane`, which compiles them.
"""

import io
import logging
import re
import sys
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from babel.messages.catalog import Catalog, Message
from babel.messages.extract import extract_from_dir
from babel.messages.frontend import parse_mapping_cfg
from babel.messages.pofile import PoFileError, read_po, write_po
from fastapi import FastAPI
from qiita_common.models import (
    LanguageTranslationGaps,
    TranslationMessage,
    TranslationPlaceholderMismatch,
    TranslationReportResponse,
    UiLanguage,
)

from .languages import INTERFACE_LANGUAGES, LOCALE_DIR, SOURCE_LANGUAGE, catalog_file
from .pages.i18n import TRANSLATION_FORMAT_ERRORS

log = logging.getLogger(__name__)

PACKAGE_ROOT = Path(__file__).resolve().parents[2]
BABEL_CONFIG = PACKAGE_ROOT / "babel.cfg"
# `pybabel extract`'s default keywords plus the pages' own: `i18n.page_text`,
# `i18n.attribute_text`, which templates call as `_attr`, `i18n.glossed_text`, which
# templates call as `_glossed`, and `i18n.gettext_noop`.
EXTRACT_KEYWORDS = {
    "_": None,
    "gettext": None,
    "ngettext": (1, 2),
    "page_text": None,
    "attribute_text": None,
    "_attr": None,
    "glossed_text": None,
    "_glossed": None,
    "gettext_noop": None,
}

# A printf-style conversion as Python's `%` operator reads it: `%(name)s` or `%s`.
# `%%` is a literal percent sign, not a placeholder. The space flag (`% d`) is left
# out, so a stray `%` before a space ("el 100% de") is not listed as a placeholder;
# the format check (`format_error`) reports it.
_PLACEHOLDER_RE = re.compile(
    r"%(?:\((?P<name>[^)]*)\))?[#0\-+]*(?:\*|\d+)?(?:\.(?:\*|\d+))?[hlL]?"
    r"(?P<conversion>[diouxXeEfFgGcrsa%])"
)

# The variable Jinja's newstyle `ngettext` adds to every plural message's variables.
_PLURAL_COUNT_VARIABLE = "num"


def extracted_catalog() -> Catalog:
    """Every message the page templates and page modules use, as a template catalog
    (what `pybabel extract` writes to a `.pot`). Reads the source tree (`babel.cfg`),
    not the wheel."""
    with BABEL_CONFIG.open() as handle:
        method_map, options_map = parse_mapping_cfg(handle)
    template = Catalog()
    for filename, lineno, message, comments, context in extract_from_dir(
        str(PACKAGE_ROOT), method_map, options_map, keywords=EXTRACT_KEYWORDS
    ):
        template.add(message, None, [(filename, lineno)], auto_comments=comments, context=context)
    return template


def extract_messages() -> set[str]:
    """Every message id the page templates and page modules use (the singular id
    of a plural message)."""
    return {_forms(message.id)[0] for message in extracted_catalog() if message.id}


def catalog_path(locale_dir: Path, language: UiLanguage) -> Path:
    """Where `language`'s `.po` catalog lives under `locale_dir`."""
    return catalog_file(language, ".po", locale_dir)


# How `update_catalogs` writes a catalog: sorted by message id, without source
# locations, wrapped at this width.
CATALOG_LINE_WIDTH = 88


def update_catalogs(locale_dir: Path = LOCALE_DIR) -> list[Path]:
    """Bring every interface language's catalog under `locale_dir` up to date with
    the messages the pages use (`extracted_catalog`), as `pybabel update
    --no-fuzzy-matching --ignore-obsolete` does: a new message is added untranslated,
    one no page uses is dropped, every other translation is kept. Returns the
    catalogs whose file changed; a catalog already current is not written."""
    template = extracted_catalog()
    changed: list[Path] = []
    for language in INTERFACE_LANGUAGES:
        path = catalog_path(locale_dir, language)
        catalog = read_catalog(path)
        catalog.update(template, no_fuzzy_matching=True, update_creation_date=False)
        out = io.BytesIO()
        write_po(
            out,
            catalog,
            width=CATALOG_LINE_WIDTH,
            no_location=True,
            sort_output=True,
            ignore_obsolete=True,
        )
        # `write_po` ends the file with a blank line; the end-of-file-fixer hook
        # (`.pre-commit-config.yaml`) leaves one newline, which is what is written.
        text = out.getvalue().rstrip(b"\n") + b"\n"
        if path.read_bytes() != text:
            path.write_bytes(text)
            changed.append(path)
    return changed


class TranslationCatalogError(RuntimeError):
    """A catalog that could not be read: missing, unreadable, or not a `.po` file."""


def read_catalog(path: Path) -> Catalog:
    """The catalog at `path`. Raises TranslationCatalogError, naming the path and the
    cause, when it cannot be read or parsed."""
    try:
        with path.open("rb") as handle:
            # Without abort_invalid, Babel logs a line it cannot parse (a merge
            # conflict marker, text that is not a `.po` entry) and skips it.
            return read_po(handle, abort_invalid=True)
    except (OSError, ValueError, PoFileError) as exc:
        raise TranslationCatalogError(f"{path}: {type(exc).__name__}: {exc}") from exc


def _conversions(text: str) -> Iterator[tuple[str | None, str]]:
    """Each placeholder of `text` as (name, conversion character); name None for an
    unnamed one. `%%` is skipped."""
    for match in _PLACEHOLDER_RE.finditer(text):
        if match["conversion"] != "%":
            yield match["name"], match["conversion"]


def placeholders(text: str) -> Counter[str]:
    """The placeholders `text` names, each with how many times, written as name and
    conversion (`%(count)s`, `%(rate)f`; an unnamed one `%s`), as the report shows
    them. Flags, width and precision are left out."""
    found: Counter[str] = Counter()
    for name, conversion in _conversions(text):
        found[f"%({name}){conversion}" if name is not None else f"%{conversion}"] += 1
    return found


def placeholder_names(text: str) -> Counter[str | None]:
    """The placeholders `text` names, each with how many times, by name alone (None
    for an unnamed one): what a translation is compared on."""
    return Counter(name for name, _conversion in _conversions(text))


def _message_placeholders[K](
    forms: tuple[str, ...], read: Callable[[str], Counter[K]]
) -> Counter[K]:
    """The placeholders `read` finds in a message's forms: each at the most times any
    one form names it, so a plural form that leaves out the count (`"one study"`) and
    a language with another number of forms compare alike."""
    found: Counter[K] = Counter()
    for text in forms:
        found |= read(text)
    return found


# The conversions that format any value (`str()`, `repr()`, `ascii()`); every other
# one needs a number.
_TEXT_CONVERSIONS = frozenset("sra")
# The conversions that render a number as a number (`%c` renders the character with
# that code point).
_NUMBER_CONVERSIONS = frozenset("diouxXeEfFgG")
# Two spellings of the same decimal integer.
_INTEGER_CONVERSIONS = frozenset("di")
# The conversions a plural message's `num`, always an integer, may change among:
# each renders it as the same decimal.
_PLURAL_COUNT_CONVERSIONS = frozenset("sdi")


def _allowed_conversion(was: str, now: str, *, plural_count: bool) -> bool:
    """Whether a translation may convert with `now` a placeholder the reference
    converts with `was`: the same conversion, `d` and `i`, a number conversion to `s`
    (which may render the number differently), or, for a plural message's `num`, any
    change among `s`, `d` and `i`."""
    return (
        was == now
        or {was, now} <= _INTEGER_CONVERSIONS
        or (was in _NUMBER_CONVERSIONS and now == "s")
        or (plural_count and {was, now} <= _PLURAL_COUNT_CONVERSIONS)
    )


def conversion_change(
    reference: tuple[str, ...], strings: tuple[str, ...], *, plural: bool
) -> str | None:
    """The first placeholder of the translated forms `strings` whose conversion is
    not one the reference text uses for it nor an allowed change
    (`_allowed_conversion`: within `d` and `i`, a number conversion to `s`, and for a
    plural message's `num` only among `s`, `d` and `i`), as "`%(name)d` translated
    as `%(name)x`"; None when there is none. Any other change is reported, `d` to
    `x`, `f` or `e` and `s` to `r` among them. A placeholder the reference uses with
    several conversions is compared with each, and is not reported when one of them
    allows the change. Unnamed placeholders are compared as one group."""
    used: dict[str | None, set[str]] = {}
    for text in reference:
        for name, conversion in _conversions(text):
            used.setdefault(name, set()).add(conversion)
    for text in strings:
        for name, conversion in _conversions(text):
            before = used.get(name)
            if not before:
                continue
            plural_count = plural and name == _PLURAL_COUNT_VARIABLE
            if any(
                _allowed_conversion(was, conversion, plural_count=plural_count) for was in before
            ):
                continue
            label = f"%({name})" if name is not None else "%"
            was = "/".join(f"`{label}{c}`" for c in sorted(before))
            return f"{was} translated as `{label}{conversion}`"
    return None


def _format_variables(reference: tuple[str, ...], plural: bool) -> dict[str, object]:
    """Values like the ones the pages fill a message with: one per named placeholder
    of the reference text, text where the reference formats it only as text (the
    pages pass `Markup` there, such as the contact link) and a number otherwise,
    plus the number `num` for a plural message (Jinja's `ngettext`)."""
    conversions: dict[str, set[str]] = {}
    for text in reference:
        for name, conversion in _conversions(text):
            if name is not None:
                conversions.setdefault(name, set()).add(conversion)
    variables: dict[str, object] = {
        name: "text" if used <= _TEXT_CONVERSIONS else 1 for name, used in conversions.items()
    }
    if plural:
        variables[_PLURAL_COUNT_VARIABLE] = 1
    return variables


def format_error(text: str, variables: Mapping[str, object]) -> str | None:
    """Why `text % variables` raises, as the pages format every translation (Jinja's
    newstyle gettext, `i18n.page_text`, `i18n.attribute_text`), or None when it
    formats. A `%` that is neither `%%` nor a complete conversion raises."""
    try:
        text % variables
    except TRANSLATION_FORMAT_ERRORS as exc:
        return f"{type(exc).__name__}: {exc}"
    return None


def _forms(value: str | tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """A message's id or string as a tuple of its forms (one for a singular)."""
    return (value,) if isinstance(value, str) else tuple(value)


def _message_key(message: Message) -> tuple[str, str | None]:
    return _forms(message.id)[0], message.context


def _translation_message(message: Message) -> TranslationMessage:
    forms = _forms(message.id)
    return TranslationMessage(
        msgid=forms[0],
        msgid_plural=forms[1] if len(forms) > 1 else None,
        context=message.context,
    )


def _reference_text(message: Message) -> tuple[str, ...]:
    """The reference language's text of a message: its translation where one is
    written, else the msgid itself, form by form."""
    ids = _forms(message.id)
    strings = _forms(message.string) if message.string else ()
    if len(strings) != len(ids) or not all(strings):
        return ids
    return strings


def _translation_format_error(
    reference: tuple[str, ...], strings: tuple[str, ...], *, plural: bool
) -> str | None:
    """The first translated form that fails to format with the variables the
    reference text formats with, as `format_error` words it. None when every form
    formats, or when the reference text itself does not: that raises at render in
    every language, a page bug rather than a translation gap."""
    variables = _format_variables(reference, plural)
    if any(format_error(text, variables) is not None for text in reference):
        return None
    for text in strings:
        error = format_error(text, variables)
        if error is not None:
            return error
    return None


def _language_gaps(
    language: UiLanguage, reference: Catalog, catalog: Catalog
) -> LanguageTranslationGaps:
    by_key = {_message_key(message): message for message in catalog if message.id}
    missing: list[TranslationMessage] = []
    mismatches: list[TranslationPlaceholderMismatch] = []
    for ref in reference:
        if not ref.id:  # the header entry
            continue
        translated = by_key.get(_message_key(ref))
        strings = _forms(translated.string) if translated and translated.string else ()
        if translated is None or translated.fuzzy or not strings or not all(strings):
            missing.append(_translation_message(ref))
            continue
        reference_text = _reference_text(ref)
        error = _translation_format_error(reference_text, strings, plural=ref.pluralizable)
        changed = conversion_change(reference_text, strings, plural=ref.pluralizable)
        if (
            error is not None
            or changed is not None
            or _message_placeholders(reference_text, placeholder_names)
            != _message_placeholders(strings, placeholder_names)
        ):
            mismatches.append(
                TranslationPlaceholderMismatch(
                    message=_translation_message(ref),
                    reference_placeholders=sorted(
                        _message_placeholders(reference_text, placeholders).elements()
                    ),
                    placeholders=sorted(_message_placeholders(strings, placeholders).elements()),
                    format_error=error,
                    conversion_change=changed,
                )
            )
    return LanguageTranslationGaps(
        language=language, missing=missing, placeholder_mismatches=mismatches
    )


def translation_report(locale_dir: Path = LOCALE_DIR) -> TranslationReportResponse:
    """Compare every interface language's catalog under `locale_dir` with the
    reference language's. Raises TranslationCatalogError when any catalog cannot be
    read."""
    reference = read_catalog(catalog_path(locale_dir, SOURCE_LANGUAGE))
    languages = [
        _language_gaps(language, reference, read_catalog(catalog_path(locale_dir, language)))
        for language in INTERFACE_LANGUAGES
        if language is not SOURCE_LANGUAGE
    ]
    return TranslationReportResponse(reference_language=SOURCE_LANGUAGE, languages=languages)


@dataclass(frozen=True, slots=True)
class TranslationReportUnavailable:
    """Why the report could not be built: a catalog that could not be read."""

    detail: str


def load_translation_report(
    locale_dir: Path,
) -> TranslationReportResponse | TranslationReportUnavailable:
    """`translation_report`, or why it could not be built, logging the outcome. An
    unreadable catalog does not stop the boot: the admin route answers 503 until it is
    fixed and the control plane restarted."""
    try:
        report = translation_report(locale_dir)
    except TranslationCatalogError as exc:
        log.error("translation report unavailable: %s", exc)
        return TranslationReportUnavailable(str(exc))
    for gaps in report.languages:
        log.info(
            "translations %s: %d missing, %d placeholder mismatches",
            gaps.language,
            len(gaps.missing),
            len(gaps.placeholder_mismatches),
        )
    return report


def load_app_translation_report(
    app: FastAPI,
) -> TranslationReportResponse | TranslationReportUnavailable:
    """The report this process serves: built from the packaged catalogs on first use
    and kept on `app.state.translation_report`."""
    report = getattr(app.state, "translation_report", None)
    if report is None:
        report = load_translation_report(LOCALE_DIR)
        app.state.translation_report = report
    return report


def main() -> int:
    """`make update-catalogs`: update the catalogs, then print each file it rewrote
    and each message a language has yet to translate."""
    for path in update_catalogs():
        print(f"updated {path}")
    for gaps in translation_report().languages:
        for message in gaps.missing:
            print(f"{gaps.language}: not translated: {message.msgid!r}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""The web interface's gettext catalogs, compared once at startup into the
missing-translations report (`GET /admin/translation`).

The `en-US` catalog is the reference: its messages are every string the interface
writes. Each other interface language (`UiLanguage`) is compared against it, message
by message: a message the language's catalog lacks, leaves empty in any plural form,
or marks fuzzy is missing; one whose translation names other placeholders than the
reference text does, or names one fewer or more times, is a placeholder mismatch. A
renamed placeholder makes the translated string raise at render, so the page falls
back to the reference text; a dropped one renders without its value.
"""

import logging
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from babel.messages.catalog import Catalog, Message
from babel.messages.pofile import PoFileError, read_po
from fastapi import FastAPI
from qiita_common.models import (
    LanguageTranslationGaps,
    TranslationMessage,
    TranslationPlaceholderMismatch,
    TranslationReportResponse,
    UiLanguage,
)

log = logging.getLogger(__name__)

# The packaged catalogs: `<LOCALE_DIR>/<language with "_">/LC_MESSAGES/messages.po`,
# the layout `pybabel init` and `pybabel compile` use.
LOCALE_DIR = Path(__file__).parent / "locale"
CATALOG_DOMAIN = "messages"
REFERENCE_LANGUAGE = UiLanguage.EN_US

# A printf-style conversion as Python's `%` operator reads it: `%(name)s` or `%s`.
# `%%` is a literal percent sign, not a placeholder. The space flag (`% d`) is left
# out, so a `%` followed by a space or ending the text ("100% of samples") is literal
# text rather than a conversion.
_PLACEHOLDER_RE = re.compile(
    r"%(?:\((?P<name>[^)]*)\))?[#0\-+]*(?:\*|\d+)?(?:\.(?:\*|\d+))?[hlL]?"
    r"(?P<conversion>[diouxXeEfFgGcrsa%])"
)


def catalog_path(locale_dir: Path, language: UiLanguage) -> Path:
    """Where `language`'s `.po` catalog lives under `locale_dir`."""
    if language is UiLanguage.UNSET:
        raise ValueError("UiLanguage.UNSET has no catalog")
    return locale_dir / language.value.replace("-", "_") / "LC_MESSAGES" / f"{CATALOG_DOMAIN}.po"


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


def placeholders(text: str) -> Counter[str]:
    """The placeholders `text` names, each with how many times: a named one by its
    name, an unnamed one as written (`%s`)."""
    found: Counter[str] = Counter()
    for match in _PLACEHOLDER_RE.finditer(text):
        if match["conversion"] == "%":
            continue
        found[match["name"] if match["name"] is not None else match[0]] += 1
    return found


def _message_placeholders(forms: tuple[str, ...]) -> Counter[str]:
    """The placeholders of a message's forms: each at the most times any one form
    names it, so a plural form that leaves out the count (`"one study"`) and a
    language with another number of forms compare alike."""
    found: Counter[str] = Counter()
    for text in forms:
        found |= placeholders(text)
    return found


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
        expected = _message_placeholders(_reference_text(ref))
        found = _message_placeholders(strings)
        if expected != found:
            mismatches.append(
                TranslationPlaceholderMismatch(
                    message=_translation_message(ref),
                    reference_placeholders=sorted(expected.elements()),
                    placeholders=sorted(found.elements()),
                )
            )
    return LanguageTranslationGaps(
        language=language, missing=missing, placeholder_mismatches=mismatches
    )


def translation_report(locale_dir: Path) -> TranslationReportResponse:
    """Compare every interface language's catalog under `locale_dir` with the
    reference language's. Raises TranslationCatalogError when any catalog cannot be
    read."""
    reference = read_catalog(catalog_path(locale_dir, REFERENCE_LANGUAGE))
    languages = [
        _language_gaps(language, reference, read_catalog(catalog_path(locale_dir, language)))
        for language in UiLanguage
        if language not in (UiLanguage.UNSET, REFERENCE_LANGUAGE)
    ]
    return TranslationReportResponse(reference_language=REFERENCE_LANGUAGE, languages=languages)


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

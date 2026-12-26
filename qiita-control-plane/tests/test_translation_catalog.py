"""The missing-translations report: which messages a language's catalog lacks, and
which translations name other placeholders than en-US, read from small `.po`
fixtures."""

import pytest
from qiita_common.models import TranslationMessage, UiLanguage

from qiita_control_plane.translation_catalog import (
    LOCALE_DIR,
    REFERENCE_LANGUAGE,
    TranslationCatalogError,
    TranslationReportUnavailable,
    catalog_path,
    load_translation_report,
    placeholders,
    translation_report,
)

_HEADER = """msgid ""
msgstr ""
"Language: {locale}\\n"
"Plural-Forms: {plural}\\n"
"Content-Type: text/plain; charset=utf-8\\n"

"""
_EN_PLURAL = "nplurals=2; plural=(n != 1);"
_ES_PLURAL = "nplurals=3; plural=(n == 1 ? 0 : n != 0 && n % 1000000 == 0 ? 1 : 2);"

_EN_US = """msgid "Studies"
msgstr ""

msgid "Hello %(name)s"
msgstr ""

msgid "Open"
msgstr ""

msgctxt "menu"
msgid "Open"
msgstr ""

msgid "%(count)s study"
msgid_plural "%(count)s studies"
msgstr[0] ""
msgstr[1] ""

msgid "100%% done, %s left"
msgstr ""

msgid "Not in Spanish"
msgstr ""

msgid "Fuzzy in Spanish"
msgstr ""

msgid "Empty in Spanish"
msgstr ""

msgid "Signed in as %(email)s"
msgstr ""
"""

_ES_MX = """msgid "Studies"
msgstr "Estudios"

msgid "Hello %(name)s"
msgstr "Hola %(nombre)s"

msgid "Open"
msgstr "Abrir"

msgctxt "menu"
msgid "Open"
msgstr ""

msgid "%(count)s study"
msgid_plural "%(count)s studies"
msgstr[0] "%(count)s estudio"
msgstr[1] ""
msgstr[2] "%(count)s estudios"

msgid "100%% done, %s left"
msgstr "100%% listo, faltan %s"

#, fuzzy
msgid "Fuzzy in Spanish"
msgstr "Borroso"

msgid "Empty in Spanish"
msgstr ""

msgid "Signed in as %(email)s"
msgstr "Sesión iniciada"

msgid "Only in Spanish"
msgstr "Solo en español"
"""


def _write(locale_dir, language: UiLanguage, body: str, plural: str) -> None:
    path = catalog_path(locale_dir, language)
    path.parent.mkdir(parents=True)
    locale = language.value.replace("-", "_")
    path.write_text(_HEADER.format(locale=locale, plural=plural) + body, encoding="utf-8")


@pytest.fixture
def locale_dir(tmp_path):
    _write(tmp_path, UiLanguage.EN_US, _EN_US, _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, _ES_MX, _ES_PLURAL)
    return tmp_path


def _msg(msgid: str, *, plural: str | None = None, context: str | None = None):
    return TranslationMessage(msgid=msgid, msgid_plural=plural, context=context)


def test_the_report_lists_missing_messages_and_placeholder_mismatches(locale_dir):
    report = translation_report(locale_dir)
    assert report.reference_language == UiLanguage.EN_US
    assert [gaps.language for gaps in report.languages] == [UiLanguage.ES_MX]
    gaps = report.languages[0]
    # Absent, fuzzy, empty, empty in one plural form, and keyed by context: the
    # untranslated "menu" Open is missing although the plain Open is translated.
    assert gaps.missing == [
        _msg("Open", context="menu"),
        _msg("%(count)s study", plural="%(count)s studies"),
        _msg("Not in Spanish"),
        _msg("Fuzzy in Spanish"),
        _msg("Empty in Spanish"),
    ]
    # A renamed placeholder and a dropped one; `%%` is not a placeholder, and the
    # unnamed `%s` matches.
    assert [
        (m.message.msgid, m.reference_placeholders, m.placeholders)
        for m in gaps.placeholder_mismatches
    ] == [
        ("Hello %(name)s", ["name"], ["nombre"]),
        ("Signed in as %(email)s", ["email"], []),
    ]


def test_a_message_only_the_other_language_holds_is_not_reported(locale_dir):
    gaps = translation_report(locale_dir).languages[0]
    reported = {m.msgid for m in gaps.missing} | {
        m.message.msgid for m in gaps.placeholder_mismatches
    }
    assert "Only in Spanish" not in reported


def test_a_plural_translation_is_compared_across_its_forms(tmp_path):
    _write(
        tmp_path,
        UiLanguage.EN_US,
        'msgid "%(count)s study"\nmsgid_plural "%(count)s studies"\nmsgstr[0] ""\nmsgstr[1] ""\n',
        _EN_PLURAL,
    )
    _write(
        tmp_path,
        UiLanguage.ES_MX,
        'msgid "%(count)s study"\nmsgid_plural "%(count)s studies"\n'
        'msgstr[0] "un estudio"\nmsgstr[1] "%(n)s de estudios"\nmsgstr[2] "%(count)s estudios"\n',
        _ES_PLURAL,
    )
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (["count"], ["count", "n"])


def test_the_reference_text_is_its_translation_where_one_is_written(tmp_path):
    """An en-US msgstr replaces the msgid as the text the placeholders are read from."""
    _write(tmp_path, UiLanguage.EN_US, 'msgid "greeting"\nmsgstr "Hello %(name)s"\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, 'msgid "greeting"\nmsgstr "Hola"\n', _ES_PLURAL)
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (["name"], [])


def test_a_dropped_repeat_of_a_placeholder_is_a_mismatch(tmp_path):
    """Placeholders are counted: a translation that writes one `%s` of two is
    reported, though both name the same placeholder."""
    _write(tmp_path, UiLanguage.EN_US, 'msgid "%s and %s"\nmsgstr ""\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, 'msgid "%s and %s"\nmsgstr "%s y"\n', _ES_PLURAL)
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (["%s", "%s"], ["%s"])


def test_a_literal_percent_sign_is_not_a_placeholder(tmp_path):
    _write(tmp_path, UiLanguage.EN_US, 'msgid "100% of samples"\nmsgstr ""\n', _EN_PLURAL)
    _write(
        tmp_path,
        UiLanguage.ES_MX,
        'msgid "100% of samples"\nmsgstr "el 100% de las muestras"\n',
        _ES_PLURAL,
    )
    gaps = translation_report(tmp_path).languages[0]
    assert (gaps.missing, gaps.placeholder_mismatches) == ([], [])


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("plain", {}),
        ("%(a)s and %(b)d", {"a": 1, "b": 1}),
        ("%s of %d", {"%s": 1, "%d": 1}),
        ("%s and %s", {"%s": 2}),
        ("100%% sure", {}),
        ("%(rate).2f%%", {"rate": 1}),
        ("100% of samples", {}),
        ("el 100% de las muestras", {}),
        ("all 100%", {}),
    ],
)
def test_placeholders(text, expected):
    assert placeholders(text) == expected


_CONFLICTED_ES_MX = """msgid "Studies"
<<<<<<< HEAD
msgstr "Estudios"
=======
msgstr "Los estudios"
>>>>>>> other
"""


@pytest.mark.parametrize(
    ("language", "body"),
    [
        (UiLanguage.ES_MX, _CONFLICTED_ES_MX),
        (UiLanguage.EN_US, "this is not a po file at all\n"),
    ],
    ids=["conflict-markers", "not-a-po-file"],
)
def test_a_malformed_catalog_is_an_error_naming_its_path(tmp_path, language, body):
    """A line Babel cannot parse fails the report rather than being skipped, which
    would leave the gaps it hides unreported."""
    _write(tmp_path, UiLanguage.EN_US, 'msgid "Studies"\nmsgstr ""\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, 'msgid "Studies"\nmsgstr "Estudios"\n', _ES_PLURAL)
    path = catalog_path(tmp_path, language)
    path.write_text(body, encoding="utf-8")
    with pytest.raises(TranslationCatalogError, match=str(path)):
        translation_report(tmp_path)
    unavailable = load_translation_report(tmp_path)
    assert isinstance(unavailable, TranslationReportUnavailable)
    assert str(path) in unavailable.detail


def test_a_missing_catalog_is_an_error_naming_its_path(tmp_path):
    _write(tmp_path, UiLanguage.EN_US, _EN_US, _EN_PLURAL)
    missing = catalog_path(tmp_path, UiLanguage.ES_MX)
    with pytest.raises(TranslationCatalogError, match=str(missing)):
        translation_report(tmp_path)
    unavailable = load_translation_report(tmp_path)
    assert isinstance(unavailable, TranslationReportUnavailable)
    assert str(missing) in unavailable.detail


def test_catalog_path_uses_the_pybabel_layout():
    assert catalog_path(LOCALE_DIR, REFERENCE_LANGUAGE) == (
        LOCALE_DIR / "en_US" / "LC_MESSAGES" / "messages.po"
    )
    with pytest.raises(ValueError, match="UNSET"):
        catalog_path(LOCALE_DIR, UiLanguage.UNSET)

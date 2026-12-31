"""The missing-translations report: which messages a language's catalog lacks, and
which translations name other placeholders than en-US, read from small `.po`
fixtures; and `update_catalogs`, on copies of the packaged catalogs."""

import pytest
from babel.messages.pofile import write_po
from qiita_common.models import TranslationMessage, UiLanguage

from qiita_control_plane.languages import LOCALE_DIR, SOURCE_LANGUAGE
from qiita_control_plane.translation_catalog import (
    TranslationCatalogError,
    TranslationReportUnavailable,
    catalog_path,
    conversion_change,
    format_error,
    load_translation_report,
    placeholder_names,
    placeholders,
    read_catalog,
    translation_report,
    update_catalogs,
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
        (m.message.msgid, m.reference_placeholders, m.placeholders, m.format_error)
        for m in gaps.placeholder_mismatches
    ] == [
        ("Hello %(name)s", ["%(name)s"], ["%(nombre)s"], "KeyError: 'nombre'"),
        ("Signed in as %(email)s", ["%(email)s"], [], None),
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
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (
        ["%(count)s"],
        ["%(count)s", "%(n)s"],
    )


def test_the_reference_text_is_its_translation_where_one_is_written(tmp_path):
    """An en-US msgstr replaces the msgid as the text the placeholders are read from."""
    _write(tmp_path, UiLanguage.EN_US, 'msgid "greeting"\nmsgstr "Hello %(name)s"\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, 'msgid "greeting"\nmsgstr "Hola"\n', _ES_PLURAL)
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (["%(name)s"], [])


def test_a_dropped_repeat_of_a_placeholder_is_a_mismatch(tmp_path):
    """Placeholders are counted: a translation that writes one `%s` of two is
    reported, though both name the same placeholder."""
    _write(tmp_path, UiLanguage.EN_US, 'msgid "%s and %s"\nmsgstr ""\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, 'msgid "%s and %s"\nmsgstr "%s y"\n', _ES_PLURAL)
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (["%s", "%s"], ["%s"])


def test_a_translation_that_drops_the_gloss_placeholder_is_a_mismatch(tmp_path):
    """A translation without `%(english_term)s` formats, and its page shows no
    English gloss (`i18n.glossed_text`); the report lists it."""
    msgid = "Traditional knowledge was used%(english_term)s"
    _write(tmp_path, UiLanguage.EN_US, f'msgid "{msgid}"\nmsgstr ""\n', _EN_PLURAL)
    _write(
        tmp_path,
        UiLanguage.ES_MX,
        f'msgid "{msgid}"\nmsgstr "Se usaron conocimientos tradicionales"\n',
        _ES_PLURAL,
    )
    (mismatch,) = translation_report(tmp_path).languages[0].placeholder_mismatches
    assert (
        mismatch.message.msgid,
        mismatch.reference_placeholders,
        mismatch.placeholders,
        mismatch.format_error,
    ) == (msgid, ["%(english_term)s"], [], None)


def _single_mismatch(tmp_path, msgid: str, msgstr: str):
    _write(tmp_path, UiLanguage.EN_US, f'msgid "{msgid}"\nmsgstr ""\n', _EN_PLURAL)
    _write(tmp_path, UiLanguage.ES_MX, f'msgid "{msgid}"\nmsgstr "{msgstr}"\n', _ES_PLURAL)
    gaps = translation_report(tmp_path).languages[0]
    assert gaps.missing == []
    return gaps.placeholder_mismatches


@pytest.mark.parametrize(
    ("msgid", "msgstr"),
    [
        ("100%% of samples", "el 100% de las muestras"),
        ("%(n)s%% done", "%(n)s% listo"),
        ("50%% or more", "50% o más"),
        ("all 100%%, ok", "al 100%, ok"),
        ("all 100%%", "todo 50%"),
    ],
)
def test_a_bare_percent_sign_in_a_translation_is_a_mismatch(tmp_path, msgid, msgstr):
    """The pages format every translation with `%` (Jinja's newstyle gettext), so a
    `%` that is neither `%%` nor a complete conversion raises and the page falls back
    to en-US; the report names the error."""
    (mismatch,) = _single_mismatch(tmp_path, msgid, msgstr)
    assert mismatch.format_error is not None
    assert mismatch.format_error.split(":")[0] in {"TypeError", "ValueError"}


def test_a_changed_conversion_is_a_mismatch_and_fails_to_format(tmp_path):
    """The pages pass text (`Markup`) where the reference formats `%(contact)s`; a
    translation with `%(contact)d` raises on it at render and falls back to en-US."""
    (mismatch,) = _single_mismatch(tmp_path, "write to %(contact)s.", "escribe a %(contact)d.")
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (
        ["%(contact)s"],
        ["%(contact)d"],
    )
    assert mismatch.format_error is not None
    assert mismatch.format_error.startswith("TypeError")


def test_a_number_placeholder_formats_with_a_number(tmp_path):
    assert _single_mismatch(tmp_path, "%(n)d samples", "%(n)d muestras") == []


@pytest.mark.parametrize(
    ("msgid", "msgstr"),
    [
        ("%(n)d samples", "%(n)i muestras"),
        ("%(n)d samples", "%(n)s muestras"),
        ("%(rate).1f%% done", "%(rate)s%% listo"),
    ],
)
def test_a_changed_conversion_that_formats_is_not_a_mismatch(tmp_path, msgid, msgstr):
    """Placeholders are compared by name; a conversion that formats the value the
    pages pass for it (a number for the reference's `%d`) renders correctly."""
    assert _single_mismatch(tmp_path, msgid, msgstr) == []


@pytest.mark.parametrize(
    ("msgid", "msgstr", "change"),
    [
        ("Hello %(name)s", "Hola %(name)r", "`%(name)s` translated as `%(name)r`"),
        ("Hello %(name)s", "Hola %(name)a", "`%(name)s` translated as `%(name)a`"),
        ("%(n)d samples", "%(n)c muestras", "`%(n)d` translated as `%(n)c`"),
        ("%(n)d samples", "%(n)r muestras", "`%(n)d` translated as `%(n)r`"),
        ("%s and %s", "%s y %r", "`%s` translated as `%r`"),
    ],
)
def test_a_conversion_that_formats_but_renders_differently_is_a_mismatch(
    tmp_path, msgid, msgstr, change
):
    """`repr()`, `ascii()` and `%c` format the value the pages pass, but render it
    quoted or as a character."""
    (mismatch,) = _single_mismatch(tmp_path, msgid, msgstr)
    assert mismatch.format_error is None
    assert mismatch.conversion_change == change


def test_a_text_conversion_replaced_by_a_number_one_is_reported():
    """Whatever the value, a placeholder the reference formats only as text and the
    translation as a number is named, as well as failing to format on text."""
    assert conversion_change(("%(contact)s",), ("%(contact)d",), plural=False) == (
        "`%(contact)s` translated as `%(contact)d`"
    )
    assert conversion_change(("%(n)s",), ("%(n)f",), plural=False) is not None


@pytest.mark.parametrize(
    ("reference", "translated", "plural"),
    [
        ("%(n)d", "%(n)i", False),
        ("%(n)d", "%(n)s", False),
        ("%(n)r", "%(n)r", False),
        ("%(n)s and %(n)r", "%(n)r", False),
        ("%(num)s studies", "%(num)d estudios", True),
        ("%s", "%s", False),
    ],
)
def test_a_change_within_a_class_is_not_a_conversion_change(reference, translated, plural):
    assert conversion_change((reference,), (translated,), plural=plural) is None


def test_the_count_of_a_singular_message_named_num_is_not_exempt():
    assert conversion_change(("%(num)s",), ("%(num)d",), plural=False) is not None


@pytest.mark.parametrize(
    ("reference", "translated", "plural", "change"),
    [
        ("%(n)d", "%(n)x", False, "`%(n)d` translated as `%(n)x`"),
        ("%(n)d", "%(n)f", False, "`%(n)d` translated as `%(n)f`"),
        ("%(n)d", "%(n)e", False, "`%(n)d` translated as `%(n)e`"),
        ("%(n)f", "%(n)d", False, "`%(n)f` translated as `%(n)d`"),
        ("%(n)r", "%(n)s", False, "`%(n)r` translated as `%(n)s`"),
        ("%(n)c", "%(n)s", False, "`%(n)c` translated as `%(n)s`"),
        # A plural message's `num` may change only among `s`, `d` and `i`.
        ("%(num)d studies", "%(num)x estudios", True, "`%(num)d` translated as `%(num)x`"),
        ("%(num)s studies", "%(num)f estudios", True, "`%(num)s` translated as `%(num)f`"),
        ("%(num)x studies", "%(num)d estudios", True, "`%(num)x` translated as `%(num)d`"),
    ],
)
def test_any_other_change_of_conversion_is_reported(reference, translated, plural, change):
    """Only `d`/`i`, a number conversion to `s`, and a plural `num` among `s`, `d`
    and `i` count as rendering the same; a number shown in hex, as a float or in
    exponent form does not."""
    assert conversion_change((reference,), (translated,), plural=plural) == change


@pytest.mark.parametrize(
    ("reference", "translated"),
    [
        ("%(n)i", "%(n)d"),
        ("%(n)x", "%(n)s"),
        ("%(n).1f", "%(n)s"),
    ],
)
def test_the_allowed_changes_are_not_reported(reference, translated):
    assert conversion_change((reference,), (translated,), plural=False) is None


def test_a_plural_num_changed_among_s_d_and_i_is_not_reported():
    for was, now in (("s", "d"), ("s", "i"), ("d", "s"), ("i", "s"), ("d", "i")):
        assert conversion_change((f"%(num){was}",), (f"%(num){now}",), plural=True) is None


def test_a_renamed_placeholder_is_a_mismatch_whatever_its_conversion(tmp_path):
    (mismatch,) = _single_mismatch(tmp_path, "%(n)d samples", "%(count)d muestras")
    assert (mismatch.reference_placeholders, mismatch.placeholders) == (
        ["%(n)d"],
        ["%(count)d"],
    )


def test_an_escaped_percent_sign_in_a_translation_is_not_a_mismatch(tmp_path):
    assert _single_mismatch(tmp_path, "100%% of samples", "el 100%% de las muestras") == []


def test_a_plural_translation_is_formatted_with_num(tmp_path):
    """Jinja's `ngettext` adds `num` to a plural message's variables, so a
    translation naming it formats."""
    _write(
        tmp_path,
        UiLanguage.EN_US,
        'msgid "one study"\nmsgid_plural "%(num)s studies"\nmsgstr[0] ""\nmsgstr[1] ""\n',
        _EN_PLURAL,
    )
    _write(
        tmp_path,
        UiLanguage.ES_MX,
        'msgid "one study"\nmsgid_plural "%(num)s studies"\n'
        'msgstr[0] "un estudio"\nmsgstr[1] "%(num)s estudios"\nmsgstr[2] "%(num)s%% estudios"\n',
        _ES_PLURAL,
    )
    assert translation_report(tmp_path).languages[0].placeholder_mismatches == []


@pytest.mark.parametrize(
    ("text", "variables", "error"),
    [
        ("el 100%% de", {}, None),
        ("%(n)s listo", {"n": 1}, None),
        ("el 100% de", {}, "TypeError"),
        ("50%", {}, "ValueError"),
        ("%(m)s listo", {"n": 1}, "KeyError"),
    ],
)
def test_format_error(text, variables, error):
    found = format_error(text, variables)
    assert (found.split(":")[0] if found else None) == error


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("plain", {}),
        ("%(a)s and %(b)d", {"%(a)s": 1, "%(b)d": 1}),
        ("%s of %d", {"%s": 1, "%d": 1}),
        ("%s and %s", {"%s": 2}),
        ("100%% sure", {}),
        ("%(rate).2f%%", {"%(rate)f": 1}),
        ("%(n)s and %(n)d", {"%(n)s": 1, "%(n)d": 1}),
    ],
)
def test_placeholders(text, expected):
    assert placeholders(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("plain", {}),
        ("%(a)s and %(b)d", {"a": 1, "b": 1}),
        ("%s of %d", {None: 2}),
        ("%(n)s and %(n)d", {"n": 2}),
        ("100%% sure", {}),
    ],
)
def test_placeholder_names(text, expected):
    assert placeholder_names(text) == expected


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
    assert catalog_path(LOCALE_DIR, SOURCE_LANGUAGE) == (
        LOCALE_DIR / "en_US" / "LC_MESSAGES" / "messages.po"
    )
    with pytest.raises(ValueError, match="UNSET"):
        catalog_path(LOCALE_DIR, UiLanguage.UNSET)


def _copy_packaged_catalogs(tmp_path):
    """The packaged `.po` catalogs, copied to `tmp_path` in the same layout."""
    for language in (UiLanguage.EN_US, UiLanguage.ES_MX):
        target = catalog_path(tmp_path, language)
        target.parent.mkdir(parents=True)
        target.write_bytes(catalog_path(LOCALE_DIR, language).read_bytes())
    return tmp_path


def _messages(locale_dir, language: UiLanguage) -> dict[str, object]:
    return {
        m.id if isinstance(m.id, str) else m.id[0]: m.string
        for m in read_catalog(catalog_path(locale_dir, language))
        if m.id
    }


def test_the_packaged_catalogs_are_as_update_catalogs_writes_them(tmp_path):
    """`make update-catalogs` on the packaged catalogs changes nothing: they list
    every message that the pages use and no other, in the form it writes. That form
    includes the header's `Generated-By` line, which names the Babel version that
    wrote the catalog, so a change of Babel's version (pinned exactly in
    `pyproject.toml`) also needs `make update-catalogs`."""
    locale_dir = _copy_packaged_catalogs(tmp_path)
    assert update_catalogs(locale_dir) == [], (
        "the catalogs differ from what `make update-catalogs` writes; run it"
    )


def test_update_catalogs_adds_a_used_message_drops_an_unused_one_and_keeps_translations(
    tmp_path,
):
    """A message the pages use but a catalog lacks is added untranslated, the glossed
    ones (`_glossed`) included; a message no page uses is dropped; every other
    translation is kept."""
    locale_dir = _copy_packaged_catalogs(tmp_path)
    glossed = "Traditional knowledge%(english_term)s"
    before = _messages(locale_dir, UiLanguage.ES_MX)
    assert glossed in before
    for language in (UiLanguage.EN_US, UiLanguage.ES_MX):
        path = catalog_path(locale_dir, language)
        catalog = read_catalog(path)
        catalog.delete(glossed)
        catalog.add("No page uses this", "Ninguna página usa esto")
        with path.open("wb") as handle:
            write_po(handle, catalog)
    assert update_catalogs(locale_dir) == [
        catalog_path(locale_dir, UiLanguage.EN_US),
        catalog_path(locale_dir, UiLanguage.ES_MX),
    ]
    after = _messages(locale_dir, UiLanguage.ES_MX)
    assert after.pop(glossed) == ""
    assert "No page uses this" not in after
    assert after == {msgid: text for msgid, text in before.items() if msgid != glossed}
    assert _messages(locale_dir, UiLanguage.EN_US)[glossed] == ""
    assert update_catalogs(locale_dir) == []

"""Choosing a page's language, and the catalogs that translate it."""

import warnings

import pytest
from qiita_common.models.user import UiLanguage
from qiita_common.page_paths import PAGE_SETTINGS

from qiita_control_plane import languages
from qiita_control_plane.languages import SOURCE_LANGUAGE
from qiita_control_plane.pages import i18n
from qiita_control_plane.pages.i18n import language_from_accept_language
from qiita_control_plane.pages.names import PREFERENCES_COOKIE_NAME
from qiita_control_plane.translation_catalog import (
    catalog_path,
    extract_messages,
    read_catalog,
    translation_report,
)

from .conftest import client_for

EN, ES = UiLanguage.EN_US, UiLanguage.ES_MX


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (None, EN),
        ("", EN),
        ("es-MX", ES),
        ("es-AR", ES),
        ("es", ES),
        ("ES-mx", ES),
        ("de-DE", EN),
        ("en-GB", EN),
        ("fr-FR, es-ES", ES),
        ("es;q=0, en", EN),
        ("es;q=0", EN),
        ("es-MX;q=0, fr-FR", EN),
        ("es;q=0.0, de", EN),
        ("en;q=0, es", ES),
        ("en;q=0.5, es;q=0.9", ES),
        ("es;q=0.5, en;q=0.9", EN),
        ("es;q=0.8, en;q=0.8", ES),
        ("*", EN),
        ("de, *;q=0.5", EN),
        ("es;q=abc, en", EN),
        ("es;q=2, en", EN),
        ("es;q=nan, en", EN),
        (" , es-MX ;q=0.7 ", ES),
    ],
)
def test_accept_language(header, expected):
    assert language_from_accept_language(header) is expected


async def test_the_browser_language_sets_the_page_language(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "es-MX, en;q=0.5"})
    assert '<html lang="es-MX"' in response.text
    assert "<h1>Configuración</h1>" in response.text


async def test_the_preferences_cookie_wins_over_the_browser(main_app):
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:en-US")
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "es-MX"})
    assert '<html lang="en-US"' in response.text
    assert "<h1>Settings</h1>" in response.text


async def test_a_cookie_language_outside_the_set_reads_as_unset(main_app):
    async with client_for(main_app) as client:
        client.cookies.set(PREFERENCES_COOKIE_NAME, "lang:fr-FR")
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "es-MX"})
    assert '<html lang="es-MX"' in response.text


async def test_identifiers_and_server_text_are_marked(main_app):
    """The footer's commit and address are not translated."""
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, headers={"accept-language": "es-MX"})
    assert 'translate="no">qiita-help@example.org</a>' in response.text


def test_a_missing_compiled_catalog_raises(monkeypatch, tmp_path):
    monkeypatch.setattr(languages, "LOCALE_DIR", tmp_path)
    i18n.load_translations.cache_clear()
    try:
        with pytest.raises(RuntimeError, match="make build-control-plane"):
            i18n.load_translations(ES)
    finally:
        monkeypatch.undo()
        i18n.load_translations.cache_clear()


def test_every_page_string_is_in_the_en_us_catalog():
    """Fails when a template or page module uses a string the source catalog does
    not list; `translation_catalog.py` has the commands that refresh the catalogs."""
    extracted = extract_messages()
    assert extracted, "extraction found no page strings"
    source = read_catalog(catalog_path(languages.LOCALE_DIR, EN))
    listed = {m.id if isinstance(m.id, str) else m.id[0] for m in source if m.id}
    missing = sorted(extracted - listed)
    assert not missing, f"page strings missing from the en-US catalog: {missing}"


def test_the_en_us_catalog_lists_no_string_the_pages_do_not_use():
    source = read_catalog(catalog_path(languages.LOCALE_DIR, EN))
    listed = {m.id if isinstance(m.id, str) else m.id[0] for m in source if m.id}
    unused = sorted(listed - extract_messages())
    assert not unused, f"en-US catalog entries no page uses: {unused}"


def test_the_en_us_catalog_carries_no_translation():
    """en-US is the source language: its entries render their message ids."""
    translated = [
        m.id
        for m in read_catalog(catalog_path(languages.LOCALE_DIR, EN))
        if m.id and (any(m.string) if isinstance(m.string, tuple) else m.string)
    ]
    assert not translated


def test_translation_gaps_and_placeholder_mismatches_are_reported_not_failed():
    """A string a language lacks renders in en-US, and one whose placeholders differ
    or that fails to format falls back at render; both are reported here as a
    warning, not a failure (`translation_catalog`). A catalog that cannot be read
    raises: it is not a gap, and the admin route answers 503 for it."""
    report = translation_report()
    assert report.reference_language is SOURCE_LANGUAGE
    for gaps in report.languages:
        if gaps.missing or gaps.placeholder_mismatches:
            warnings.warn(
                f"{gaps.language} catalog: {len(gaps.missing)} untranslated"
                f" {[m.msgid for m in gaps.missing]};"
                f" {len(gaps.placeholder_mismatches)} placeholder mismatches"
                f" {[m.message.msgid for m in gaps.placeholder_mismatches]}",
                stacklevel=1,
            )

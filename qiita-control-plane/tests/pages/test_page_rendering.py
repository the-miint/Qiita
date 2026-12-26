"""The pages' Jinja environment: escaping, rendering off the event loop, and the
per-request translation callables."""

import asyncio
import logging
import threading
from html.parser import HTMLParser

import pytest
from jinja2 import DictLoader, UndefinedError
from qiita_common.models.user import UiLanguage
from starlette.requests import Request
from starlette.responses import HTMLResponse

from qiita_control_plane.pages import i18n
from qiita_control_plane.pages.i18n import PageTranslations, page_language
from qiita_control_plane.pages.rendering import PAGE_ENVIRONMENT, TEMPLATES_DIR, render_page
from qiita_control_plane.testing.html_checks import assert_no_inline_style_or_script

from .conftest import client_for

_HOSTILE = '<script>alert("x")</script>'


def test_every_page_template_autoescapes():
    names = PAGE_ENVIRONMENT.list_templates()
    assert {"base.html", "landing.html", "settings.html", "error.html"} <= set(names)
    for name in [*names, "added-later.txt", None]:
        assert PAGE_ENVIRONMENT.autoescape(name) is True  # type: ignore[operator]


def test_a_value_renders_escaped():
    with page_language(UiLanguage.EN_US):
        out = PAGE_ENVIRONMENT.from_string("<p>{{ value }}</p>").render(value=_HOSTILE)
    assert out == "<p>&lt;script&gt;alert(&#34;x&#34;)&lt;/script&gt;</p>"


def test_a_translation_variable_renders_escaped():
    """Newstyle gettext escapes the values it formats in."""
    with page_language(UiLanguage.EN_US):
        out = PAGE_ENVIRONMENT.from_string(
            '{{ _("The server answered with status %(status)s.", status=value) }}'
        ).render(value=_HOSTILE)
    assert "<script>" not in out
    assert "&lt;script&gt;" in out


def test_an_undefined_variable_raises():
    with page_language(UiLanguage.EN_US), pytest.raises(UndefinedError):
        PAGE_ENVIRONMENT.from_string("{{ missing }}").render()


def test_translating_outside_a_page_raises():
    with pytest.raises(RuntimeError, match="no page language is set"):
        PAGE_ENVIRONMENT.from_string('{{ _("Home") }}').render()


async def test_render_page_runs_the_template_off_the_event_loop(page_app):
    loop_thread = threading.get_ident()
    seen: list[int] = []

    @page_app.pages.get("/probe-thread")
    async def probe(request: Request) -> HTMLResponse:
        template = PAGE_ENVIRONMENT.from_string("{{ record() }}")
        record = lambda: seen.append(threading.get_ident()) or ""  # noqa: E731
        return await render_page(request, template, {"record": record})

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-thread")
    assert response.status_code == 200
    assert seen and seen[0] != loop_thread


def _translations(language: UiLanguage, catalog: dict[str, str]) -> PageTranslations:
    """A catalog built in memory, so a test controls what is translated."""

    class _Catalog(i18n.stdlib_gettext.NullTranslations):
        def gettext(self, message: str) -> str:
            return catalog.get(message, message)

        def ngettext(self, singular: str, plural: str, n: int) -> str:
            return catalog.get(singular, singular if n == 1 else plural)

    return PageTranslations(
        language=language,
        translations=_Catalog(),  # type: ignore[arg-type]
        translated=frozenset(catalog),
    )


def _render_with(translations: PageTranslations, source: str, **context: object) -> str:
    token = i18n._page_translations.set(translations)
    try:
        return PAGE_ENVIRONMENT.from_string(source).render(**context)
    finally:
        i18n._page_translations.reset(token)


def test_a_translation_whose_placeholder_is_renamed_falls_back_to_en_us(caplog):
    es = _translations(
        UiLanguage.ES_MX,
        {"The server answered with status %(status)s.": "El servidor: %(estado)s."},
    )
    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.pages.i18n"):
        out = _render_with(es, '{{ _("The server answered with status %(status)s.", status=502) }}')
    assert out == '<span lang="en">The server answered with status 502.</span>'
    assert "failed to format" in caplog.text


def test_a_translation_that_formats_renders_translated():
    es = _translations(
        UiLanguage.ES_MX,
        {"The server answered with status %(status)s.": "El servidor respondió %(status)s."},
    )
    out = _render_with(es, '{{ _("The server answered with status %(status)s.", status=502) }}')
    assert out == "El servidor respondió 502."


def test_a_broken_en_us_string_raises():
    en = _translations(UiLanguage.EN_US, {})
    with pytest.raises(KeyError):
        _render_with(en, '{{ _("status %(status)s") }}')


def test_an_untranslated_string_is_marked_english_in_text_and_plain_in_attributes():
    es = _translations(UiLanguage.ES_MX, {})
    out = _render_with(es, '<a title="{{ _attr("Home") }}">{{ _("Home") }}</a>')
    assert out == '<a title="Home"><span lang="en">Home</span></a>'


def test_en_us_text_is_not_marked():
    en = _translations(UiLanguage.EN_US, {})
    assert _render_with(en, '{{ _("Home") }}') == "Home"


async def test_concurrent_renders_keep_their_own_language():
    """Each task's ContextVar is its own, through `to_thread` too."""
    en = _translations(UiLanguage.EN_US, {})
    es = _translations(UiLanguage.ES_MX, {"Home": "Inicio"})
    environment = PAGE_ENVIRONMENT.overlay(
        loader=DictLoader({"probe_macro": '{% macro label() %}{{ _("Home") }}{% endmacro %}'})
    )
    template = environment.from_string('{% import "probe_macro" as m %}{{ m.label() }}')

    async def render(translations: PageTranslations) -> str:
        token = i18n._page_translations.set(translations)
        try:
            return await asyncio.to_thread(template.render)
        finally:
            i18n._page_translations.reset(token)

    outputs = await asyncio.gather(*(render(es if i % 2 else en) for i in range(200)))
    for i, out in enumerate(outputs):
        assert out.strip() == ("Inicio" if i % 2 else "Home")


class _MarkupCheck(HTMLParser):
    """Collects `lang="en"` spans that land where markup cannot go."""

    _TEXT_ONLY = {"title", "option", "textarea"}

    def __init__(self) -> None:
        super().__init__()
        self.stack: list[str] = []
        self.problems: list[str] = []

    def handle_starttag(self, tag, attrs):  # type: ignore[no-untyped-def]
        for name, value in attrs:
            if value and "<span" in value:
                self.problems.append(f"<{tag} {name}> holds markup: {value!r}")
        if tag not in {"meta", "link", "input", "img", "source", "br"}:
            self.stack.append(tag)

    def handle_endtag(self, tag):  # type: ignore[no-untyped-def]
        if tag in self.stack:
            while self.stack.pop() != tag:
                pass

    def handle_data(self, data):  # type: ignore[no-untyped-def]
        if self.stack and self.stack[-1] in self._TEXT_ONLY and "<span" in data:
            self.problems.append(f"<{self.stack[-1]}> holds markup: {data!r}")


async def test_no_page_puts_untranslated_markup_in_an_attribute_or_text_only_element(
    main_app, monkeypatch
):
    """With nothing translated, every string renders marked; the marks must land
    only where an element can hold markup."""
    empty = _translations(UiLanguage.ES_MX, {})
    original = i18n.load_translations
    monkeypatch.setattr(
        i18n,
        "load_translations",
        lambda language: empty if language is UiLanguage.ES_MX else original(language),
    )
    async with client_for(main_app, raise_app_exceptions=False) as client:
        pages = [
            await client.get(path, headers={"accept-language": "es-MX"})
            for path in ("/", "/settings", "/no-such-page")
        ]
    for response in pages:
        assert '<span lang="en">' in response.text, response.url
        check = _MarkupCheck()
        check.feed(response.text)
        assert not check.problems, (response.url, check.problems)


def test_templates_carry_no_inline_style_script_or_handler():
    """The CSP refuses inline styles and scripts (`pages.security`)."""
    for path in TEMPLATES_DIR.rglob("*.html"):
        assert_no_inline_style_or_script(path.read_text(), path)


def test_the_browser_handoff_page_carries_no_inline_style_or_script():
    """The browser sign-in's token page is HTML under `/api/v1`, so the CSP covers
    it too; the DB-tier handoff test checks the served page the same way."""
    from qiita_control_plane.routes.auth import _HANDOFF_BROWSER_HTML

    assert_no_inline_style_or_script(_HANDOFF_BROWSER_HTML)
    assert '<link rel="stylesheet" href="{stylesheet}">' in _HANDOFF_BROWSER_HTML


def test_python_and_attribute_text_fall_back_to_marked_en_us_on_a_format_error(caplog):
    from qiita_control_plane.pages.i18n import attribute_text, page_text

    es = _translations(UiLanguage.ES_MX, {"status %(status)s": "estado %(estado)s"})
    token = i18n._page_translations.set(es)
    try:
        with caplog.at_level(logging.WARNING, logger="qiita_control_plane.pages.i18n"):
            assert page_text("status %(status)s", status="<b>") == (
                '<span lang="en">status &lt;b&gt;</span>'
            )
            assert attribute_text("status %(status)s", status=7) == "status 7"
    finally:
        i18n._page_translations.reset(token)
    assert caplog.text.count("failed to format") == 2

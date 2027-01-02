"""The pages' Jinja environment: escaping, rendering off the event loop, and the
per-request translation callables."""

import asyncio
import logging
import os
import re
import threading
from html.parser import HTMLParser
from pathlib import Path

import pytest
from jinja2 import DictLoader, TemplateSyntaxError, UndefinedError
from qiita_common.auth_constants import API_PREFIX
from qiita_common.models.user import UiLanguage
from starlette.requests import Request
from starlette.responses import HTMLResponse

from qiita_control_plane.pages import i18n
from qiita_control_plane.pages.i18n import PageTranslations, page_language
from qiita_control_plane.pages.rendering import (
    PAGE_ENVIRONMENT,
    TEMPLATES_DIR,
    build_environment,
    load_page_templates,
    render_page,
)
from qiita_control_plane.pages.sign_in import render_sign_in_continue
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


@pytest.fixture
def nothing_translated_in_es_mx(monkeypatch):
    """es-MX with nothing translated, so every string on an es-MX page renders marked
    as English."""
    empty = _translations(UiLanguage.ES_MX, {})
    original = i18n.load_translations
    monkeypatch.setattr(
        i18n,
        "load_translations",
        lambda language: empty if language is UiLanguage.ES_MX else original(language),
    )


def _assert_marks_only_where_markup_goes(response) -> None:
    assert '<span lang="en">' in response.text, response.url
    check = _MarkupCheck()
    check.feed(response.text)
    assert not check.problems, (response.url, check.problems)


async def test_no_page_puts_untranslated_markup_in_an_attribute_or_text_only_element(
    main_app, nothing_translated_in_es_mx
):
    """With nothing translated, every string renders marked; the marks must land
    only where an element can hold markup."""
    async with client_for(main_app, raise_app_exceptions=False) as client:
        pages = [
            await client.get(path, headers={"accept-language": "es-MX"})
            for path in ("/", "/settings", "/no-such-page")
        ]
    for response in pages:
        _assert_marks_only_where_markup_goes(response)


async def test_the_page_a_sign_in_ends_on_puts_no_untranslated_markup_in_its_title(
    page_app, nothing_translated_in_es_mx
):
    """The page that a browser sign-in ends on (`sign_in.render_sign_in_continue`),
    rendered under the API as the handoff renders it, with nothing translated."""

    @page_app.api.get("/probe-sign-in-continue")
    async def probe(request: Request) -> HTMLResponse:
        return await render_sign_in_continue(request, "/")

    async with client_for(page_app.build()) as client:
        response = await client.get(
            f"{API_PREFIX}/probe-sign-in-continue", headers={"accept-language": "es-MX"}
        )
    assert response.status_code == 200
    _assert_marks_only_where_markup_goes(response)


def test_templates_carry_no_inline_style_script_or_handler():
    """The CSP refuses inline styles and scripts (`pages.security`)."""
    for path in TEMPLATES_DIR.rglob("*.html"):
        assert_no_inline_style_or_script(path.read_text(), path)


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


def test_a_loaded_template_is_not_read_from_disk_again(tmp_path):
    """A deploy writes new templates under the running process before its restart;
    the process keeps the ones it loaded at startup."""
    template = tmp_path / "page.html"
    template.write_text("old")
    environment = build_environment(tmp_path)
    load_page_templates(environment)
    template.write_text("new")
    later = template.stat().st_mtime + 10
    os.utime(template, (later, later))
    assert environment.get_template("page.html").render() == "old"
    assert PAGE_ENVIRONMENT.auto_reload is False


def test_a_template_that_does_not_parse_fails_the_load(tmp_path):
    (tmp_path / "good.html").write_text("fine")
    (tmp_path / "broken.html").write_text("{% if %}")
    with pytest.raises(TemplateSyntaxError):
        load_page_templates(build_environment(tmp_path))


def test_an_empty_template_directory_fails_the_load(tmp_path):
    with pytest.raises(RuntimeError, match="no templates ending in"):
        load_page_templates(build_environment(tmp_path))


def test_a_file_that_is_not_a_template_does_not_stop_the_load(tmp_path):
    """A `.DS_Store`, an editor's backup or lock file, or a macOS resource fork
    (`._<name>`, which keeps the extension), at the top or in a subdirectory, is not
    read."""
    (tmp_path / "page.html").write_text("fine")
    (tmp_path / ".DS_Store").write_bytes(b"\x00\x05\x16\x07\x00\x02\xff")
    (tmp_path / "page.html~").write_bytes(b"\xff\xfe")
    (tmp_path / "._page.html").write_bytes(b"\x00\x05\x16\x07\xff\xfe")
    (tmp_path / ".#page.html").write_bytes(b"\xff\xfe")
    (tmp_path / "part").mkdir()
    (tmp_path / "part" / "._row.html").write_bytes(b"\x00\x05\x16\x07\xff\xfe")
    environment = build_environment(tmp_path)
    load_page_templates(environment)
    assert environment.get_template("page.html").render() == "fine"


def test_every_template_a_page_module_names_exists():
    """The page modules name their templates as string literals; each is a file the
    startup load reads."""
    pages_dir = Path(__file__).resolve().parents[2] / "src" / "qiita_control_plane" / "pages"
    named = {
        name
        for module in pages_dir.glob("*.py")
        for name in re.findall(r'"([a-z_]+\.html)"', module.read_text())
    }
    assert named
    assert named <= set(PAGE_ENVIRONMENT.list_templates())

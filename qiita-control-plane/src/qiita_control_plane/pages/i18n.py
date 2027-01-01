"""The pages' languages: choosing one per request, and translating into it.

Catalogs are gettext `.po` files (`languages.catalog_file`), compiled to `.mo` by
`compile_catalogs`. en-US is the source language: its catalog lists every
string with no translation, and a string the es-MX catalog lacks renders in
en-US, marked `lang="en"`.

The translations a render uses come from a `ContextVar` that `page_language` sets
for the length of a block; its docstring says which code enters it.
"""

import gettext as stdlib_gettext
import io
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cache
from typing import TYPE_CHECKING

from babel.messages.mofile import read_mo
from jinja2 import Environment, pass_context
from jinja2.runtime import Context
from markupsafe import Markup
from qiita_common.models.user import UiLanguage
from starlette.requests import Request

from ..languages import LANGUAGE_BY_PRIMARY_SUBTAG, SOURCE_LANGUAGE, catalog_file
from .preferences import read_preferences

if TYPE_CHECKING:
    from .session import PageViewer

_log = logging.getLogger(__name__)

# What a translated string's `%` formatting raises when its placeholders do not
# match the call's (a renamed placeholder, a stray `%`); the en-US text renders
# instead.
TRANSLATION_FORMAT_ERRORS = (KeyError, ValueError, TypeError)


def language_from_accept_language(header: str | None) -> UiLanguage:
    """The page language an `Accept-Language` header asks for.

    Tags are taken in q-order (ties keep header order); a tag with `q=0` ("not
    acceptable") or an unreadable q is skipped. The first tag whose primary subtag
    is a page language wins; with none, en-US.
    """
    if not header:
        return SOURCE_LANGUAGE
    candidates: list[tuple[float, int, str]] = []
    for position, item in enumerate(header.split(",")):
        tag, *params = (part.strip() for part in item.split(";"))
        if not tag:
            continue
        quality = 1.0
        for param in params:
            key, _, value = param.partition("=")
            if key.strip().lower() == "q":
                try:
                    quality = float(value.strip())
                except ValueError:
                    quality = -1.0
        if not 0.0 < quality <= 1.0:
            continue
        candidates.append((-quality, position, tag))
    for _, _, tag in sorted(candidates):
        language = LANGUAGE_BY_PRIMARY_SUBTAG.get(tag.split("-")[0].lower())
        if language is not None:
            return language
    return SOURCE_LANGUAGE


@dataclass(frozen=True)
class PageTranslations:
    """One language's compiled catalog."""

    language: UiLanguage
    translations: stdlib_gettext.GNUTranslations
    # Message ids (the singular id of a plural message) that have a translation.
    translated: frozenset[str]

    def translates(self, message: str) -> bool:
        return self.language is not SOURCE_LANGUAGE and message in self.translated


@cache
def load_translations(language: UiLanguage) -> PageTranslations:
    """Read a language's compiled catalog; raises when it was not compiled."""
    path = catalog_file(language, ".mo")
    try:
        data = path.read_bytes()
    except FileNotFoundError as exc:
        raise RuntimeError(
            f"compiled catalog {path} is missing: run `make build-control-plane`, which"
            " compiles it (`pages/compile_catalogs.py`)"
        ) from exc
    translated = frozenset(
        message.id if isinstance(message.id, str) else message.id[0]
        for message in read_mo(io.BytesIO(data))
        if message.id
        and (all(message.string) if isinstance(message.string, tuple) else message.string)
    )
    return PageTranslations(
        language=language,
        translations=stdlib_gettext.GNUTranslations(io.BytesIO(data)),
        translated=translated,
    )


_page_translations: ContextVar[PageTranslations | None] = ContextVar(
    "page_translations", default=None
)
# Set while a string is re-rendered in en-US after its translation failed to format.
_source_only: ContextVar[bool] = ContextVar("page_translation_source_only", default=False)


def resolve_page_language(request: Request, viewer: PageViewer | None = None) -> UiLanguage:
    """The language a page renders in: the one the viewer chose
    (`session.PageViewer.chosen_language`: the profile's, read only once the user has
    accepted the terms, then the preferences cookie's), else the browser's
    `Accept-Language`."""
    cookie = read_preferences(request)
    chosen = viewer.chosen_language(cookie) if viewer is not None else cookie.language
    if chosen is not UiLanguage.UNSET:
        return chosen
    return language_from_accept_language(request.headers.get("accept-language"))


@contextmanager
def page_language(language: UiLanguage) -> Iterator[PageTranslations]:
    """Make `language` the one this task's page renders in, until the block ends.

    Entered by `routing.PageRoute` around a page route's handler (a handler may enter
    it again, as `settings._save` does); by `rendering.render_without_page_handler`,
    which renders the error pages (`errors.render_error_page`), the handoff's sign-in
    pages on `/api/v1/auth/handoff` (`sign_in`) and the session-ended page
    (`csrf._sign_in_again`); and by `settings.render_form_again`, the Settings form
    that the CSRF check answers with."""
    translations = load_translations(language)
    token = _page_translations.set(translations)
    try:
        yield translations
    finally:
        _page_translations.reset(token)


def current_translations() -> PageTranslations:
    translations = _page_translations.get()
    if translations is None:
        raise RuntimeError(
            "no page language is set: page text is translated only inside a `page_language` block"
        )
    return translations


def _lookup(message: str) -> tuple[PageTranslations, str | None]:
    """The current catalog, and the message's translation (None when it has none
    or a format failure asked for the en-US text)."""
    translations = current_translations()
    if _source_only.get() or not translations.translates(message):
        return translations, None
    return translations, translations.translations.gettext(message)


def _lookup_plural(singular: str, plural: str, n: int) -> tuple[PageTranslations, str | None]:
    translations = current_translations()
    if _source_only.get() or not translations.translates(singular):
        return translations, None
    return translations, translations.translations.ngettext(singular, plural, n)


def _mark_source(text: str, translations: PageTranslations) -> str:
    """en-US text shown on a page in another language carries `lang="en"`."""
    if translations.language is SOURCE_LANGUAGE:
        return text
    return f'<span lang="en">{text}</span>'


def _template_gettext(message: str) -> str:
    translations, translated = _lookup(message)
    return translated if translated is not None else _mark_source(message, translations)


def _template_ngettext(singular: str, plural: str, n: int) -> str:
    translations, translated = _lookup_plural(singular, plural, n)
    if translated is not None:
        return translated
    return _mark_source(singular if n == 1 else plural, translations)


def _log_format_failure(message: str, exc: Exception) -> None:
    _log.warning(
        "page text %r: its %s translation failed to format (%s: %s); rendering the en-US text",
        message,
        current_translations().language.value,
        type(exc).__name__,
        exc,
    )


def _with_format_fallback(inner: Callable[..., str]) -> Callable[..., str]:
    """Wrap a Jinja newstyle gettext so a translation whose formatting raises
    renders the en-US string instead, logged. A failure of the en-US string itself
    is a template bug and raises."""

    @pass_context
    def wrapper(__context: Context, *args: object, **variables: object) -> str:
        try:
            return inner(__context, *args, **variables)
        except TRANSLATION_FORMAT_ERRORS as exc:
            if _source_only.get() or current_translations().language is SOURCE_LANGUAGE:
                raise
            _log_format_failure(str(args[0]), exc)
            token = _source_only.set(True)
            try:
                return inner(__context, *args, **variables)
            finally:
                _source_only.reset(token)

    return wrapper


def gettext_noop(message: str) -> str:
    """`message` unchanged. Marks a message id for extraction where the text is kept
    in a table and translated later, by `page_text` or `attribute_text`, at the
    place that shows it."""
    return message


# The placeholder a message carries where its translation gives a term's English
# name beside the translated term (`glossed_text`).
GLOSS_VARIABLE = "english_term"


def glossed_text(message: str, term: str) -> Markup:
    """`page_text` for a message whose translation gives `term`'s English name
    beside the translated term, at the `%(english_term)s` placeholder: in
    parentheses and marked `lang="en"`. The en-US text names the term itself, so
    wherever the en-US text is shown (on an en-US page, for a message the catalog
    does not translate, or for a translation that fails to format) the placeholder
    is filled with nothing. Templates call it as `_glossed`."""
    translations, translated = _lookup(message)
    if translated is not None:
        gloss = Markup(' <span lang="en">({})</span>').format(term)
        try:
            return Markup(translated) % {GLOSS_VARIABLE: gloss}
        except TRANSLATION_FORMAT_ERRORS as exc:
            _log_format_failure(message, exc)
    return Markup(_mark_source(message, translations)) % {GLOSS_VARIABLE: Markup("")}


def attribute_text(message: str, **variables: object) -> str:
    """A translated string for a place markup cannot go: an attribute value, the
    `<title>`, an `<option>`. Untranslated text is not marked; the result is plain
    text, escaped where the template outputs it. Templates call it as `_attr`."""
    _, translated = _lookup(message)
    if translated is not None:
        try:
            return translated % variables
        except TRANSLATION_FORMAT_ERRORS as exc:
            _log_format_failure(message, exc)
    return message % variables


def page_text(message: str, **variables: object) -> Markup:
    """A translated string built in Python for a page (an error message, a notice):
    marked `lang="en"` when it renders in en-US on another language's page, its
    variables escaped."""
    translations, translated = _lookup(message)
    if translated is not None:
        try:
            return Markup(translated) % variables
        except TRANSLATION_FORMAT_ERRORS as exc:
            _log_format_failure(message, exc)
    return Markup(_mark_source(message, translations)) % variables


def install_page_gettext(environment: Environment) -> None:
    """Install the translation callables once on the pages' Environment. They read
    the current request's catalog from the `ContextVar`, so one Environment serves
    every language at once (installing a catalog per request would be
    Environment-wide)."""
    environment.install_gettext_callables(  # type: ignore[attr-defined]
        gettext=_template_gettext, ngettext=_template_ngettext, newstyle=True
    )
    for name in ("gettext", "ngettext"):
        environment.globals[name] = _with_format_fallback(environment.globals[name])
    environment.globals["_attr"] = attribute_text
    environment.globals["_glossed"] = glossed_text

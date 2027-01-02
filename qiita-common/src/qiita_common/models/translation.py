"""The missing-translations report: GET /api/v1/admin/translation and
`qiita-admin translation list`."""

from pydantic import BaseModel

from qiita_common.models.user import UiLanguage


class TranslationMessage(BaseModel):
    """One catalog message, as gettext keys it: its `msgid`, the `msgid_plural` of a
    plural message, and its `msgctxt` (`context`) when it has one."""

    msgid: str
    msgid_plural: str | None
    context: str | None


class TranslationPlaceholderMismatch(BaseModel):
    """A message whose translation names other placeholders than the reference
    language's text does, names one a different number of times (compared by name),
    or fails to format. `reference_placeholders` are the reference language's,
    `placeholders` this language's, each sorted, across every plural form, written
    as name and conversion character (`%(count)s`, an unnamed one `%s`); a
    placeholder appears as many times as the form that names it most often does.
    `format_error` is what formatting the translation the way the web pages do raised
    (a `%` that is neither `%%` nor a complete conversion, such as "el 100% de", or a
    number conversion where the pages pass text), or None. `conversion_change` names
    the first placeholder whose translation changes its conversion other than `d`
    to `i` or back or a number conversion to `s` (for a plural message's `num`, any
    change among `s`, `d` and `i` is allowed too), such as `%(name)s` translated as
    `%(name)r` or `%(n)d` as `%(n)x`, or None."""

    message: TranslationMessage
    reference_placeholders: list[str]
    placeholders: list[str]
    format_error: str | None
    conversion_change: str | None = None


class LanguageTranslationGaps(BaseModel):
    """What one language's catalog lacks against the reference language's: the
    messages with no translation (absent, empty in any plural form, or marked
    fuzzy) and the messages whose placeholders differ."""

    language: UiLanguage
    missing: list[TranslationMessage]
    placeholder_mismatches: list[TranslationPlaceholderMismatch]


class TranslationReportResponse(BaseModel):
    """GET /api/v1/admin/translation: for each language other than
    `reference_language`, the gaps in its catalog. The reference language's
    catalog holds every message the web interface writes."""

    reference_language: UiLanguage
    languages: list[LanguageTranslationGaps]

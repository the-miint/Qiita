"""The interface languages and where their gettext catalogs live.

The pages (`pages.i18n`), the catalog compile (`pages.compile_catalogs`), the
missing-translations report (`translation_catalog`) and CONTENT_LANGUAGE
(`config`) all read the language set and the catalog layout from here.
"""

from pathlib import Path

from qiita_common.models.user import UiLanguage

# The packaged catalogs: `<LOCALE_DIR>/<ll_CC>/LC_MESSAGES/<CATALOG_DOMAIN>.po`, the
# layout `pybabel init`, `update` and `compile` use, with each `.mo` beside its `.po`.
LOCALE_DIR = Path(__file__).resolve().parent / "locale"
CATALOG_DOMAIN = "messages"

# The language the interface's strings are written in. Its catalog lists every
# string with no translation; the other languages are compared against it.
SOURCE_LANGUAGE = UiLanguage.EN_US

# Every language the interface offers: `UiLanguage` without its "not set" member.
# Each has a catalog under LOCALE_DIR (`tests/test_languages.py`).
INTERFACE_LANGUAGES: tuple[UiLanguage, ...] = tuple(
    language for language in UiLanguage if language is not UiLanguage.UNSET
)


def catalog_dir_name(language: UiLanguage) -> str:
    """`es-MX` → `es_MX`, the directory name gettext uses."""
    if language is UiLanguage.UNSET:
        raise ValueError("UiLanguage.UNSET has no catalog")
    return language.value.replace("-", "_")


def catalog_file(language: UiLanguage, suffix: str, locale_dir: Path | None = None) -> Path:
    """`language`'s catalog under `locale_dir` (LOCALE_DIR when None): `suffix` is
    `.po` for the source, `.mo` for the compiled file."""
    root = LOCALE_DIR if locale_dir is None else locale_dir
    return root / catalog_dir_name(language) / "LC_MESSAGES" / f"{CATALOG_DOMAIN}{suffix}"


def _by_primary_subtag() -> dict[str, UiLanguage]:
    found: dict[str, UiLanguage] = {}
    for language in INTERFACE_LANGUAGES:
        subtag = language.value.split("-")[0].lower()
        if subtag in found:
            raise RuntimeError(
                f"{found[subtag]} and {language} share the primary subtag {subtag!r}:"
                " an Accept-Language tag like it cannot choose between them"
            )
        found[subtag] = language
    return found


# An `Accept-Language` tag's primary subtag → the interface language it selects
# (`es-AR` → es-MX).
LANGUAGE_BY_PRIMARY_SUBTAG: dict[str, UiLanguage] = _by_primary_subtag()

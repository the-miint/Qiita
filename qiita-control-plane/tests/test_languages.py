"""The interface language set and the catalog layout (`languages`)."""

import pytest
from qiita_common.models.user import UiLanguage

from qiita_control_plane.languages import (
    CATALOG_DOMAIN,
    INTERFACE_LANGUAGES,
    LANGUAGE_BY_PRIMARY_SUBTAG,
    LOCALE_DIR,
    catalog_dir_name,
    catalog_file,
)


def test_the_packaged_catalogs_are_the_interface_languages():
    """A language added to `UiLanguage` without a catalog, or a catalog left for a
    language the interface does not offer, fails here."""
    on_disk = {
        path.parent.parent.name for path in LOCALE_DIR.glob(f"*/LC_MESSAGES/{CATALOG_DOMAIN}.po")
    }
    assert on_disk == {catalog_dir_name(language) for language in INTERFACE_LANGUAGES}


def test_the_interface_languages_leave_out_unset():
    assert UiLanguage.UNSET not in INTERFACE_LANGUAGES
    assert set(INTERFACE_LANGUAGES) == set(UiLanguage) - {UiLanguage.UNSET}


def test_each_interface_language_has_its_own_primary_subtag():
    assert LANGUAGE_BY_PRIMARY_SUBTAG == {"en": UiLanguage.EN_US, "es": UiLanguage.ES_MX}


def test_catalog_file_uses_the_gettext_layout(tmp_path):
    assert (
        catalog_file(UiLanguage.ES_MX, ".mo")
        == LOCALE_DIR / "es_MX" / "LC_MESSAGES" / "messages.mo"
    )
    assert catalog_file(UiLanguage.EN_US, ".po", tmp_path) == (
        tmp_path / "en_US" / "LC_MESSAGES" / "messages.po"
    )
    with pytest.raises(ValueError, match="UNSET"):
        catalog_dir_name(UiLanguage.UNSET)

"""`compile_catalogs`: a placeholder mismatch is reported and the build goes on;
a catalog left without a `.mo` fails it."""

import shutil
from pathlib import Path

import pytest

from qiita_control_plane.pages.compile_catalogs import compile_catalogs
from qiita_control_plane.pages.i18n import LOCALE_DIR

_ES = Path("es_MX") / "LC_MESSAGES"


@pytest.fixture
def locale_copy(tmp_path: Path) -> Path:
    target = tmp_path / "locale"
    shutil.copytree(LOCALE_DIR, target, ignore=shutil.ignore_patterns("*.mo"))
    return target


def _append(po: Path, entry: str) -> None:
    po.write_text(po.read_text() + "\n" + entry)


def test_the_shipped_catalogs_compile(locale_copy):
    assert compile_catalogs(locale_copy) == 0
    assert sorted(p.relative_to(locale_copy).as_posix() for p in locale_copy.rglob("*.mo")) == [
        "en_US/LC_MESSAGES/messages.mo",
        "es_MX/LC_MESSAGES/messages.mo",
    ]


def test_a_renamed_placeholder_is_reported_and_does_not_fail(locale_copy, capsys):
    """`pybabel compile` exits 1 for it; the page renders that string in en-US."""
    _append(
        locale_copy / _ES / "messages.po",
        '#, python-format\nmsgid "status %(status)s"\nmsgstr "estado %(estado)s"\n',
    )
    assert compile_catalogs(locale_copy) == 0
    assert (locale_copy / _ES / "messages.mo").is_file()
    assert "translation errors" in capsys.readouterr().err


def test_a_catalog_marked_fuzzy_fails(locale_copy, capsys):
    """`pybabel compile` skips it with exit status 0 and writes no `.mo`."""
    po = locale_copy / _ES / "messages.po"
    po.write_text('#, fuzzy\nmsgid ""\n' + po.read_text().split('msgid ""\n', 1)[1])
    assert compile_catalogs(locale_copy) == 1
    assert not (locale_copy / _ES / "messages.mo").exists()
    assert "es_MX/LC_MESSAGES/messages.po was not compiled" in capsys.readouterr().err


def test_a_mo_left_by_an_earlier_build_does_not_hide_a_skipped_catalog(locale_copy):
    assert compile_catalogs(locale_copy) == 0
    po = locale_copy / _ES / "messages.po"
    po.write_text('#, fuzzy\nmsgid ""\n' + po.read_text().split('msgid ""\n', 1)[1])
    assert compile_catalogs(locale_copy) == 1
    assert not (locale_copy / _ES / "messages.mo").exists()


def test_no_catalog_fails(tmp_path):
    assert compile_catalogs(tmp_path) == 1

"""The terms-of-use file: the packaged copy, the parser and the startup load.

Each way the file can be unusable answers `TermsUnavailable` with its cause and the
path, logs both, and leaves the control plane up (the gate's refusal while it is
unavailable is tested with the terms routes).
"""

import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest
from qiita_common.models import TERMS_VERSION_MAX_LENGTH

from qiita_control_plane.terms import (
    Terms,
    TermsUnavailable,
    TermsUnavailableCause,
    load_app_terms,
    load_terms,
    packaged_terms_file,
    parse_terms,
)
from qiita_control_plane.terms.__main__ import main as terms_check_main

# ENA's ABS statement and the notice for data users, as the terms file must carry them.
# Pinned here so an edit to the terms file that changes either is a test failure.
_ENA_ABS_STATEMENT = (
    "I confirm that, to the best of my knowledge, the data being submitted are not"
    " subject to any restrictions that prohibit their open sharing and are submitted in"
    " compliance with applicable national and international access and benefit-sharing"
    " obligations, in accordance with the EMBL-EBI Terms of Use."
)
_DATA_USER_NOTICE = (
    "Benefit-sharing from the use of digital sequence information (DSI) is handled"
    " collectively through the multilateral mechanism agreed by the Parties to the UN"
    " Convention on Biological Diversity (CBD) in Decision 16/2, rather than by"
    " restricting access to data. Data accessed through Qiita may therefore be subject"
    " to benefit-sharing obligations, including monetary contributions to the Cali Fund"
    " by commercial users."
)

_VALID = """Version: 2027-01-01

# Title

<!-- section: terms -->
The body.
<!-- end section: terms -->

<!-- section: abs-statement -->
The statement.
<!-- end section: abs-statement -->

<!-- section: data-user-notice -->
The notice.
<!-- end section: data-user-notice -->
"""


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "terms-of-use.md"
    path.write_text(text, encoding="utf-8")
    return path


def test_the_packaged_file_carries_the_wording_the_issues_fix():
    terms = load_terms(packaged_terms_file())
    assert isinstance(terms, Terms), terms
    assert terms.abs_statement == _ENA_ABS_STATEMENT
    assert terms.data_user_notice == _DATA_USER_NOTICE
    assert terms.version


def test_a_valid_file_parses_into_its_sections(tmp_path):
    terms = load_terms(_write(tmp_path, _VALID))
    assert terms == Terms(
        version="2027-01-01",
        body="The body.",
        abs_statement="The statement.",
        data_user_notice="The notice.",
        path=str(tmp_path / "terms-of-use.md"),
    )


def test_a_missing_file_is_logged_with_its_cause_and_path(tmp_path, caplog):
    path = tmp_path / "absent.md"
    with caplog.at_level(logging.ERROR, logger="qiita_control_plane.terms"):
        terms = load_terms(path)
    assert isinstance(terms, TermsUnavailable)
    assert terms.cause is TermsUnavailableCause.MISSING
    assert terms.path == str(path)
    assert "missing" in caplog.text
    assert str(path) in caplog.text


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a mode-000 file")
def test_an_unreadable_file_is_not_reported_as_missing(tmp_path, caplog):
    """A permission error is its own cause: an `exists()` probe would call it missing."""
    path = _write(tmp_path, _VALID)
    path.chmod(0)
    try:
        with caplog.at_level(logging.ERROR, logger="qiita_control_plane.terms"):
            terms = load_terms(path)
    finally:
        path.chmod(0o600)
    assert isinstance(terms, TermsUnavailable)
    assert terms.cause is TermsUnavailableCause.UNREADABLE
    assert "PermissionError" in terms.detail
    assert "unreadable" in caplog.text
    assert str(path) in caplog.text


def test_a_file_that_is_not_utf8_is_unreadable(tmp_path):
    path = tmp_path / "terms-of-use.md"
    path.write_bytes(b"Version: 1\n\xff\xfe")
    terms = load_terms(path)
    assert isinstance(terms, TermsUnavailable)
    assert terms.cause is TermsUnavailableCause.UNREADABLE


def test_the_packaged_version_is_one_a_caller_may_send():
    """A caller sends the version back on acceptance, and the body model caps its
    length; the packaged file may not carry a version no caller could send."""
    terms = load_terms(packaged_terms_file())
    assert isinstance(terms, Terms)
    assert len(terms.version) <= TERMS_VERSION_MAX_LENGTH


def test_importing_the_terms_loader_imports_no_qiita_common():
    """Preflight runs the loader beside a `qiita_common` that may predate this checkout
    (the package docstring says why), so the loader may not import it."""
    probe = (
        "import sys, qiita_control_plane.terms, qiita_control_plane.terms.__main__\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] == 'qiita_common'))"
    )
    done = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


@pytest.mark.parametrize(
    "text",
    [
        "",
        "# Title\nVersion: 1\n",
        "Version:\n",
        "Version: two words\n",
        "version: 1\n",
    ],
)
def test_no_version_on_the_first_line_is_refused(text):
    terms = parse_terms(text, path="p")
    assert isinstance(terms, TermsUnavailable)
    assert terms.cause is TermsUnavailableCause.NO_VERSION_LINE


@pytest.mark.parametrize(
    ("text", "names"),
    [
        (_VALID.replace("<!-- section: abs-statement -->\nThe statement.\n", ""), "closes"),
        (
            _VALID.replace(
                "<!-- section: data-user-notice -->\nThe notice.\n"
                "<!-- end section: data-user-notice -->\n",
                "",
            ),
            "'data-user-notice' is missing",
        ),
        (_VALID.replace("The notice.", ""), "'data-user-notice' is missing or empty"),
        (_VALID.replace("<!-- end section: terms -->\n", ""), "inside 'terms'"),
        (_VALID + "<!-- section: terms -->\nagain\n<!-- end section: terms -->\n", "second"),
        (_VALID + "<!-- section: other -->\nx\n<!-- end section: other -->\n", "unknown"),
        (_VALID + "<!-- section: other -->\nx\n", "never closed"),
    ],
)
def test_a_missing_or_malformed_section_is_refused(text, names):
    terms = parse_terms(text, path="p")
    assert isinstance(terms, TermsUnavailable)
    assert terms.cause is TermsUnavailableCause.BAD_SECTION
    assert names in terms.detail


def test_the_app_loads_the_packaged_file_once_and_keeps_it():
    from fastapi import FastAPI

    app = FastAPI()
    first = load_app_terms(app)
    assert isinstance(first, Terms)
    assert load_app_terms(app) is first


def test_the_check_command_exits_0_on_a_good_file_and_1_otherwise(tmp_path, capsys):
    assert terms_check_main([str(_write(tmp_path, _VALID))]) == 0
    assert "terms version 2027-01-01" in capsys.readouterr().out
    assert terms_check_main([str(tmp_path / "absent.md")]) == 1
    out = capsys.readouterr().out
    assert "missing" in out
    assert "absent.md" in out
    assert terms_check_main([]) == 0

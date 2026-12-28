"""The vendored axe-core is the file its README names, and it finds a violation
when there is one (so a page it passes was checked)."""

from __future__ import annotations

import hashlib
import re

from checks import VENDOR, run_axe
from qiita_common.page_paths import PAGE_ABOUT


def test_axe_is_the_file_the_readme_names():
    readme = (VENDOR / "README.md").read_text()
    expected = re.search(r"`axe\.min\.js` sha256 \| `([0-9a-f]{64})`", readme).group(1)
    version = re.search(r"axe-core (\d+\.\d+\.\d+) \(npm\)", readme).group(1)
    source = (VENDOR / "axe.min.js").read_bytes()
    assert hashlib.sha256(source).hexdigest() == expected
    assert source.startswith(f"/*! axe v{version}\n".encode())
    assert (
        (VENDOR / "axe-core-LICENSE.txt")
        .read_text()
        .startswith("Mozilla Public License, version 2.0")
    )


def test_axe_reports_an_image_without_a_text_alternative(stack, new_context):
    page = new_context().new_page()
    page.goto(stack.url(PAGE_ABOUT))
    assert run_axe(page) == []
    page.evaluate(
        "() => document.querySelector('main').appendChild(document.createElement('img')).src"
        " = '/static/pages/logo.png'"
    )
    assert [v["id"] for v in run_axe(page)] == ["image-alt"]

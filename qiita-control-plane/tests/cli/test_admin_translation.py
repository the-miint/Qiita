"""`qiita-admin translation list`: GET /admin/translation, printed as answered."""

import json

import httpx
from qiita_common.api_paths import URL_ADMIN_TRANSLATION
from qiita_common.auth_constants import BEARER_PREFIX

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV

_BASE = "http://localhost:8080"


def test_translation_list_gets_the_report_with_the_token(monkeypatch, capsys):
    from qiita_control_plane.cli.admin import main

    seen: list = []
    report = {"reference_language": "en-US", "languages": []}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        seen.append((method, url, headers["Authorization"]))
        return httpx.Response(200, json=report, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    assert main(["--base-url", _BASE, "translation", "list"]) == 0
    assert seen == [("GET", f"{_BASE}{URL_ADMIN_TRANSLATION}", f"{BEARER_PREFIX}qk_test")]
    assert json.loads(capsys.readouterr().out) == report

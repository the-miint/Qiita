"""`qiita-admin reference list`: the operator's view of references, with reference_idx."""

import json

import httpx
from qiita_common.api_paths import URL_REFERENCE_PREFIX

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV

_BASE = "http://localhost:8080"


def test_admin_reference_list_prints_reference_idx_and_sends_the_filters(monkeypatch, capsys):
    from qiita_control_plane.cli.admin import main

    seen: list = []
    row = {"reference_idx": 22, "name": "web-of-life", "version": "3-rc4-ani95"}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        seen.append((method, url, params))
        return httpx.Response(200, json=[row], request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", _BASE, "reference", "list", "--active", "--name", "web-of-life"])
    assert rc == 0
    assert seen == [
        ("GET", f"{_BASE}{URL_REFERENCE_PREFIX}", {"status": "active", "name": "web-of-life"})
    ]
    assert json.loads(capsys.readouterr().out) == [row]

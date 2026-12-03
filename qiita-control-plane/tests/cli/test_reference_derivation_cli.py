"""Unit tests for `qiita reference derivation` (no DB, no server)."""

import httpx
from qiita_common.api_paths import URL_REFERENCE_DERIVATION


def test_derivation_gets_the_route(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _reference_derivation as rd

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured.update(method=method, url=url)
        return httpx.Response(200, json={"excluded": []}, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    assert rd._derivation_via_route("http://cp", "qk", 9) == {"excluded": []}
    assert captured == {
        "method": "GET",
        "url": f"http://cp{URL_REFERENCE_DERIVATION.format(reference_idx=9)}",
    }


def test_user_parser_wires_derivation():
    from qiita_control_plane.cli import _reference_derivation as rd
    from qiita_control_plane.cli.user._parser import _build_parser

    args = _build_parser().parse_args(["reference", "derivation", "--reference-idx", "9"])
    assert args.handler is rd._handle_derivation
    assert args.reference_idx == 9

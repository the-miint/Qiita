"""Unit tests for the host-contig-flag CLI (no DB, no server).

`add` / `remove` (system_admin `reference:exclusion:write`) live under
`qiita-admin reference host-contig-flag`; `list` (`reference:read`) lives under
`qiita reference host-contig-flag`. httpx.request is patched to assert each
subcommand's method, URL, and body.
"""

import httpx
import pytest
from qiita_common.api_paths import (
    URL_REFERENCE_HOST_CONTIG_FLAG,
    URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
)


def _fake_request_capturing(captured, response_json):
    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        captured["params"] = params
        return httpx.Response(200, json=response_json, request=httpx.Request(method, url))

    return fake_request


def _url(reference_idx: int) -> str:
    return f"http://cp{URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=reference_idx)}"


def test_add_posts_accessions(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._flag_via_route(
        "http://cp",
        "qk_admin",
        reference_idx=4,
        accessions=["chrEBV", "HG02738#2#JBJXQK010000057.1"],
        feature_idxs=None,
        reason="EBV",
    )
    assert captured["method"] == "POST"
    assert captured["url"] == _url(4)
    assert captured["json"] == {
        "accessions": ["chrEBV", "HG02738#2#JBJXQK010000057.1"],
        "reason": "EBV",
    }


def test_add_posts_feature_idxs(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._flag_via_route(
        "http://cp", "qk_admin", reference_idx=4, accessions=None, feature_idxs=[7], reason="r"
    )
    assert captured["json"] == {"feature_idxs": [7], "reason": "r"}


def test_remove_posts_to_unflag(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, {}))
    hcf._unflag_via_route(
        "http://cp", "qk_admin", reference_idx=4, accessions=["chrEBV"], feature_idxs=None
    )
    assert captured["method"] == "POST"
    assert captured["url"] == (
        f"http://cp{URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=4)}"
    )
    assert captured["json"] == {"accessions": ["chrEBV"]}


def test_list_gets_with_history_flag(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import _host_contig_flag as hcf

    captured: dict = {}
    monkeypatch.setattr(_common.httpx, "request", _fake_request_capturing(captured, []))
    assert hcf._list_via_route("http://cp", "qk_admin", 4, include_unflagged=True) == []
    assert captured["method"] == "GET"
    assert captured["url"] == _url(4)
    assert captured["params"] == {"include_unflagged": "true"}


def test_accession_file_is_read_one_per_line(tmp_path):
    from qiita_control_plane.cli import _host_contig_flag as hcf

    path = tmp_path / "flags.txt"
    path.write_text("# EBV screen 2026-12\nchrEBV\n\nHG02738#2#JBJXQK010000057.1\n")
    assert hcf._read_accession_file(path) == ["chrEBV", "HG02738#2#JBJXQK010000057.1"]


def test_admin_parser_wires_add_and_remove():
    from qiita_control_plane.cli import _host_contig_flag as hcf
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    add = parser.parse_args(
        [
            "reference",
            "host-contig-flag",
            "add",
            "--reference-idx",
            "4",
            "--accession",
            "chrEBV",
            "--accession",
            "HG02738#2#JBJXQK010000057.1",
            "--reason",
            "EBV",
        ]
    )
    assert add.handler is hcf._handle_add
    assert add.accessions == ["chrEBV", "HG02738#2#JBJXQK010000057.1"]
    assert add.reference_idx == 4 and add.reason == "EBV"

    remove = parser.parse_args(
        ["reference", "host-contig-flag", "remove", "--reference-idx", "4", "--feature-idx", "7"]
    )
    assert remove.handler is hcf._handle_remove
    assert remove.feature_idxs == [7]


@pytest.mark.parametrize(
    "argv",
    [
        # no target
        ["--reference-idx", "4", "--reason", "r"],
        # two target kinds
        ["--reference-idx", "4", "--accession", "a", "--feature-idx", "7", "--reason", "r"],
        # no reason
        ["--reference-idx", "4", "--accession", "a"],
    ],
)
def test_admin_add_rejects_bad_argv(argv):
    from qiita_control_plane.cli.admin import _build_parser

    with pytest.raises(SystemExit):
        _build_parser().parse_args(["reference", "host-contig-flag", "add", *argv])


def test_user_parser_wires_list_only():
    from qiita_control_plane.cli import _host_contig_flag as hcf
    from qiita_control_plane.cli.user._parser import _build_parser

    parser = _build_parser()
    lst = parser.parse_args(["reference", "host-contig-flag", "list", "--reference-idx", "4"])
    assert lst.handler is hcf._handle_list
    assert lst.include_unflagged is False

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "reference",
                "host-contig-flag",
                "add",
                "--reference-idx",
                "4",
                "--accession",
                "a",
                "--reason",
                "r",
            ]
        )


def _parse_add_with_file(path):
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    args = parser.parse_args(
        [
            "reference",
            "host-contig-flag",
            "add",
            "--reference-idx",
            "4",
            "--accession-file",
            str(path),
            "--reason",
            "EBV",
        ]
    )
    return args, parser


def test_add_with_missing_accession_file_is_a_usage_error(tmp_path, monkeypatch, capsys):
    from qiita_control_plane.cli import _common

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    args, parser = _parse_add_with_file(tmp_path / "absent.txt")
    with pytest.raises(SystemExit) as exc:
        args.handler(args, parser)
    assert exc.value.code == 2
    assert "absent.txt" in capsys.readouterr().err


def test_add_with_comment_only_accession_file_is_a_usage_error(tmp_path, monkeypatch, capsys):
    from qiita_control_plane.cli import _common

    def _never(*_a, **_k):
        raise AssertionError("no HTTP call may be made")

    monkeypatch.setattr(_common.httpx, "request", _never)
    path = tmp_path / "flags.txt"
    path.write_text("# nothing yet\n\n")
    args, parser = _parse_add_with_file(path)
    with pytest.raises(SystemExit):
        args.handler(args, parser)
    assert "names no accession" in capsys.readouterr().err

"""Unit tests for the host-filter profile CLI: `qiita-admin host-filter-profile
repoint|mask-successor` and `qiita host-filter-profile list|history` (no DB, no
server)."""

import httpx
import pytest
from qiita_common.api_paths import (
    URL_HOST_FILTER_PROFILE_BY_IDX,
    URL_HOST_FILTER_PROFILE_CHANGE,
    URL_HOST_FILTER_PROFILE_LIST,
    URL_MASK_DEFINITION_SUCCESSOR,
)
from qiita_common.models import Platform

_PROFILES = [
    {
        "idx": 3,
        "host_term_idx": 11,
        "platform": Platform.ILLUMINA,
        "rype_reference_idx": 40,
        "minimap2_reference_idx": 41,
    },
    {
        "idx": 5,
        "host_term_idx": 11,
        "platform": Platform.PACBIO_SMRT,
        "rype_reference_idx": 40,
        "minimap2_reference_idx": None,
    },
]


@pytest.fixture
def http(monkeypatch):
    """Record every request and answer the list GET with `_PROFILES`."""
    from qiita_control_plane.cli import _common

    calls: list[tuple] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append((method, url.removeprefix("http://cp"), json, params))
        body = _PROFILES if url.endswith(URL_HOST_FILTER_PROFILE_LIST) else {"ok": True}
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    return calls


def _repoint(**kwargs):
    from qiita_control_plane.cli import _host_filter_profile as hfp

    return hfp._repoint_via_route("http://cp", "qk", **kwargs)


def test_repoint_patches_the_profile(http):
    _repoint(profile_idx=3, rype_reference_idx=90, minimap2_reference_idx=91, reason="EBV")
    assert http == [
        (
            "PATCH",
            URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=3),
            {"rype_reference_idx": 90, "minimap2_reference_idx": 91, "reason": "EBV"},
            None,
        )
    ]


def test_repoint_without_a_minimap2_flag_omits_it_so_the_route_keeps_stage_2(http):
    _repoint(profile_idx=3, rype_reference_idx=90, reason="EBV")
    assert http == [
        (
            "PATCH",
            URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=3),
            {"rype_reference_idx": 90, "reason": "EBV"},
            None,
        )
    ]


def test_repoint_with_no_minimap2_sends_null_to_clear_stage_2(http):
    _repoint(profile_idx=3, rype_reference_idx=90, minimap2_reference_idx=None, reason="EBV")
    assert http[0][2] == {"rype_reference_idx": 90, "minimap2_reference_idx": None, "reason": "EBV"}


def test_mask_successor_posts_the_body_to_the_mask(http):
    from qiita_control_plane.cli import _host_filter_profile as hfp

    hfp._mask_successor_via_route(
        "http://cp", "qk", mask_idx=12, body={"host_filter_profile_idx": 3}
    )
    assert http == [
        (
            "POST",
            URL_MASK_DEFINITION_SUCCESSOR.format(mask_idx=12),
            {"host_filter_profile_idx": 3},
            None,
        )
    ]


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        pytest.param(["--profile-idx", "3"], {"host_filter_profile_idx": 3}, id="profile"),
        pytest.param(
            ["--rype-reference-idx", "90", "--minimap2-reference-idx", "2"],
            {"host_rype_reference_idx": 90, "host_minimap2_reference_idx": 2},
            id="explicit-both-stages",
        ),
        pytest.param(
            ["--rype-reference-idx", "90", "--no-minimap2"],
            {"host_rype_reference_idx": 90, "host_minimap2_reference_idx": None},
            id="explicit-rype-only",
        ),
    ],
)
def test_admin_parser_wires_mask_successor(argv, expected):
    from qiita_control_plane.cli import _host_filter_profile as hfp
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    args = parser.parse_args(["host-filter-profile", "mask-successor", "--mask-idx", "12", *argv])
    assert args.handler is hfp._handle_mask_successor
    assert args.mask_idx == 12
    assert hfp._mask_successor_body(args, parser) == expected


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param([], id="neither"),
        pytest.param(["--profile-idx", "3", "--rype-reference-idx", "90"], id="both"),
        pytest.param(["--rype-reference-idx", "90"], id="second-stage-left-implied"),
        pytest.param(["--profile-idx", "3", "--no-minimap2"], id="profile-with-minimap2"),
    ],
)
def test_admin_parser_refuses_an_ambiguous_mask_successor(argv):
    from qiita_control_plane.cli import _host_filter_profile as hfp
    from qiita_control_plane.cli.admin import _build_parser

    parser = _build_parser()
    with pytest.raises(SystemExit):
        args = parser.parse_args(
            ["host-filter-profile", "mask-successor", "--mask-idx", "12", *argv]
        )
        hfp._mask_successor_body(args, parser)


def test_history_gets_the_change_route(http):
    from qiita_control_plane.cli import _host_filter_profile as hfp

    hfp._history_via_route("http://cp", "qk", 3)
    assert http == [
        ("GET", URL_HOST_FILTER_PROFILE_CHANGE.format(host_filter_profile_idx=3), None, None)
    ]


def test_list_passes_the_platform(http):
    from qiita_control_plane.cli import _host_filter_profile as hfp

    assert hfp._list_via_route("http://cp", "qk", Platform.ILLUMINA) == _PROFILES
    assert http == [("GET", URL_HOST_FILTER_PROFILE_LIST, None, {"platform": Platform.ILLUMINA})]


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        pytest.param(
            ["--rype-reference-idx", "90", "--reason", "EBV"], ("keep", "EBV"), id="keep-minimap2"
        ),
        pytest.param(
            ["--rype-reference-idx", "90", "--minimap2-reference-idx", "91", "--reason", "EBV"],
            (91, "EBV"),
            id="set-minimap2",
        ),
        pytest.param(
            ["--rype-reference-idx", "90", "--no-minimap2", "--reason", "EBV"],
            (None, "EBV"),
            id="clear-minimap2",
        ),
    ],
)
def test_admin_parser_wires_repoint(argv, expected):
    from qiita_control_plane.cli import _host_filter_profile as hfp
    from qiita_control_plane.cli.admin import _build_parser

    args = _build_parser().parse_args(
        ["host-filter-profile", "repoint", "--profile-idx", "3", *argv]
    )
    assert args.handler is hfp._handle_repoint
    assert (args.profile_idx, args.rype_reference_idx) == (3, 90)
    minimap2 = hfp._minimap2_arg(args)
    assert (minimap2 if minimap2 is not hfp.KEEP else "keep", args.reason) == expected


def test_admin_parser_refuses_two_minimap2_choices():
    from qiita_control_plane.cli.admin import _build_parser

    with pytest.raises(SystemExit):
        _build_parser().parse_args(
            [
                "host-filter-profile",
                "repoint",
                "--profile-idx",
                "3",
                "--rype-reference-idx",
                "90",
                "--minimap2-reference-idx",
                "91",
                "--no-minimap2",
                "--reason",
                "EBV",
            ]
        )


def test_user_parser_wires_list_and_history():
    from qiita_control_plane.cli import _host_filter_profile as hfp
    from qiita_control_plane.cli.user._parser import _build_parser

    parser = _build_parser()
    listed = parser.parse_args(
        ["host-filter-profile", "list", "--platform", Platform.ILLUMINA.value]
    )
    assert (listed.handler, listed.platform) == (hfp._handle_list, Platform.ILLUMINA)
    history = parser.parse_args(["host-filter-profile", "history", "--profile-idx", "3"])
    assert (history.handler, history.profile_idx) == (hfp._handle_history, 3)

"""The user CLI's reference handles: `--reference NAME VERSION` in, `{name, version}` out."""

import argparse

import httpx
import pytest
from qiita_common.api_paths import URL_REFERENCE_BY_IDX, URL_REFERENCE_PREFIX

from qiita_control_plane.cli import _common, _reference_handle
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV

_BASE = "http://cp"


@pytest.fixture
def fake_reference_handles():
    """Overrides the conftest fake: these tests exercise the real lookups."""


@pytest.fixture(autouse=True)
def fresh_registry(monkeypatch):
    """Keep this file's test flags out of the registry the real parser fills."""
    monkeypatch.setattr(_reference_handle, "_REFERENCE_DESTS", {})


def _serve(monkeypatch, routes: dict[tuple[str, frozenset], tuple[int, object]]) -> list:
    """Patch httpx.request to answer GETs from `routes`, keyed on (url, params)."""
    calls: list = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        key = (url, frozenset((params or {}).items()))
        calls.append(key)
        status, body = routes[key]
        return httpx.Response(status, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return calls


def _list_key(name: str, version: str):
    return (
        f"{_BASE}{URL_REFERENCE_PREFIX}",
        frozenset({"name": name, "version": version}.items()),
    )


def _row(idx: int, name: str, version: str) -> dict:
    return {"reference_idx": idx, "name": name, "version": version}


def test_lookup_finds_the_one_reference_holding_the_pair(monkeypatch):
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(22, "wol", "3")])})
    assert _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "3") == 22


def test_lookup_of_an_unknown_pair_is_none(monkeypatch):
    _serve(monkeypatch, {_list_key("wol", "9"): (200, [])})
    assert _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "9") is None


def test_lookup_refuses_more_than_one_row(monkeypatch):
    """Two rows for one pair means the server did not apply the filter; taking the
    first would act on whichever reference sorted first."""
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(1, "a", "1"), _row(2, "b", "1")])})
    with pytest.raises(RuntimeError, match="ignored the filter"):
        _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "3")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", dest="base_url", default=_BASE)
    _reference_handle.add_reference_argument(
        parser, "--rype-ref-test", dest="rype_test_reference", help="h"
    )
    _reference_handle.add_reference_argument(
        parser, "--other-ref-test", dest="other_test_reference", help="h"
    )
    return parser


def test_resolve_sets_the_idx_of_each_given_flag_and_none_for_the_rest(monkeypatch):
    _serve(monkeypatch, {_list_key("GRCh38", "p14"): (200, [_row(5, "GRCh38", "p14")])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "GRCh38", "p14"])
    _reference_handle.resolve_reference_args(args, parser)
    assert args.rype_test_reference_idx == 5
    assert args.other_test_reference_idx is None


def test_resolve_of_an_unknown_pair_is_a_usage_error(monkeypatch, capsys):
    _serve(monkeypatch, {_list_key("GRCh38", "p99"): (200, [])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "GRCh38", "p99"])
    with pytest.raises(SystemExit) as exc_info:
        _reference_handle.resolve_reference_args(args, parser)
    assert exc_info.value.code == 2
    assert "--rype-ref-test GRCh38 p99: no reference has this name and version" in (
        capsys.readouterr().err
    )


def test_resolve_with_no_flag_given_makes_no_call(monkeypatch):
    calls = _serve(monkeypatch, {})
    parser = _parser()
    args = parser.parse_args([])
    _reference_handle.resolve_reference_args(args, parser)
    assert calls == []
    assert args.rype_test_reference_idx is None


def test_a_dest_not_ending_in_reference_is_refused():
    with pytest.raises(ValueError, match="must end in 'reference'"):
        _reference_handle.add_reference_argument(
            argparse.ArgumentParser(), "--x", dest="x_reference_idx", help="h"
        )


def test_public_body_names_every_reference_and_drops_no_other_key(monkeypatch):
    """Every `*reference_idx` key becomes `*reference` with `{name, version}`, at any
    depth; one GET per distinct idx; a deleted reference prints as None."""
    calls = _serve(
        monkeypatch,
        {
            (f"{_BASE}{URL_REFERENCE_BY_IDX.format(reference_idx=5)}", frozenset()): (
                200,
                _row(5, "GRCh38", "p14"),
            ),
            (f"{_BASE}{URL_REFERENCE_BY_IDX.format(reference_idx=6)}", frozenset()): (
                404,
                {"detail": "not found"},
            ),
        },
    )
    body = {
        "work_ticket_idx": 9,
        "scope_target": {"kind": "reference", "reference_idx": 5},
        "action_context": {
            "host_rype_reference_idx": 5,
            "host_minimap2_reference_idx": None,
            "source_reference_idx": 6,
            "mask_idx": 3,
        },
    }
    public = _reference_handle.public_body(body, _reference_handle.ReferenceHandles(_BASE, "t"))
    assert public == {
        "work_ticket_idx": 9,
        "scope_target": {"kind": "reference", "reference": {"name": "GRCh38", "version": "p14"}},
        "action_context": {
            "host_rype_reference": {"name": "GRCh38", "version": "p14"},
            "host_minimap2_reference": None,
            "source_reference": None,
            "mask_idx": 3,
        },
    }
    assert len(calls) == 2


def test_public_body_drops_the_idx_of_a_reference_row(monkeypatch):
    """A reference row already names itself; it only loses its reference_idx."""
    calls = _serve(monkeypatch, {})
    rows = [_row(5, "GRCh38", "p14")]
    public = _reference_handle.public_body(rows, _reference_handle.ReferenceHandles(_BASE, "t"))
    assert public == [{"name": "GRCh38", "version": "p14"}]
    assert calls == []


def test_resolve_reports_a_filter_the_server_ignored_on_one_line(monkeypatch, capsys):
    """More than one row for one pair exits 1 with an error line, not a traceback."""
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(1, "a", "1"), _row(2, "b", "1")])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "wol", "3"])
    with pytest.raises(SystemExit) as exc_info:
        _reference_handle.resolve_reference_args(args, parser)
    assert exc_info.value.code == 1
    assert "ignored the filter" in capsys.readouterr().err


def test_reference_label_names_a_reference_or_a_deleted_one():
    assert _reference_handle.reference_label({"name": "wol", "version": "3"}) == "wol 3"
    assert _reference_handle.reference_label(None) == "(deleted reference)"

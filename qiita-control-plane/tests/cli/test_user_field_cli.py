"""Unit tests for the `qiita <entity> list-fields` / `list-global-fields` / `list-terms` verbs.

Each verb is one GET with no body and no filters, so what these lock in is the
wiring rather than any request shaping. Both entities are driven off one
surface, since the two differ only in their bindings.
"""

import json

import pytest

from qiita_control_plane.cli.user import main

from .test_user_cli import _BASE, _FIELD_CLI_SURFACES, _run

_LIST_BODY: list[dict] = []


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_global_fields_gets_the_registry_with_no_parameters(monkeypatch, surface):
    """Tests the case where the registry list runs with no flags: it dials its
    own top-level route, and neither a body nor query params reach the wire."""
    captured = _run(
        monkeypatch, [surface.subcommand, "list-global-fields"], response_json=_LIST_BODY
    )

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{surface.global_field_url}"
    assert captured["json"] is None
    assert captured["params"] is None


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_terms_fills_the_path_from_field_and_prints_the_terms(monkeypatch, capsys, surface):
    """Tests the case where `list-terms` runs with --field: the internal_name
    fills the path template rather than traveling as a query param, and every
    term the route returns is printed."""
    body = [
        {"term_id": "control_blank", "label": "control blank", "is_obsolete": False},
        {"term_id": "feces", "label": "feces", "is_obsolete": False},
    ]

    captured = _run(
        monkeypatch,
        [surface.subcommand, "list-terms", "--field", "qiita_sample_type"],
        response_json=body,
    )

    assert captured["method"] == "GET"
    expected_path = surface.global_field_term_url.format(internal_name="qiita_sample_type")
    assert captured["url"] == f"{_BASE}{expected_path}"
    assert captured["json"] is None
    assert captured["params"] is None
    assert json.loads(capsys.readouterr().out) == body


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_terms_requires_field(surface):
    """Tests the case where `list-terms` omits --field: argparse rejects the
    invocation with exit 2, before any request."""
    with pytest.raises(SystemExit) as exc_info:
        main([surface.subcommand, "list-terms"])
    assert exc_info.value.code == 2


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_fields_fills_the_path_from_study_idx(monkeypatch, surface):
    """Tests the case where the study-scoped list runs with --study-idx: the idx
    fills the path template rather than traveling as a query param."""
    captured = _run(
        monkeypatch,
        [surface.subcommand, "list-fields", "--study-idx", "5"],
        response_json=_LIST_BODY,
    )

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{surface.url_template.format(study_idx=5)}"
    assert captured["json"] is None
    assert captured["params"] is None


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_fields_requires_study_flag(surface):
    """Tests the case where the study-scoped list is given neither study flag
    (--study-export-id nor --study-idx): argparse rejects the invocation with
    exit 2, before any request."""
    with pytest.raises(SystemExit) as exc_info:
        main([surface.subcommand, "list-fields"])
    assert exc_info.value.code == 2

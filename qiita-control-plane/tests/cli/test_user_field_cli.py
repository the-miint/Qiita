"""Unit tests for the `qiita <entity> list-fields` / `list-global-fields` / `list-terms`
verbs and `qiita missing-value-reason list`.

Each verb is one GET with no body and no filters, so what these lock in is the
wiring rather than any request shaping. Both entities are driven off one
surface, since the two differ only in their bindings.
"""

import json

import pytest
from qiita_common.api_paths import URL_BIOSAMPLE_GLOBAL_FIELD_TERM, URL_MISSING_VALUE_REASON_LIST
from qiita_common.models import BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE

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


_TERMS_BODY = [
    {
        "term_id": "control_blank",
        "label": "control blank",
        "alternate_label": None,
        "is_obsolete": False,
    },
    {"term_id": "feces", "label": "feces", "alternate_label": None, "is_obsolete": False},
]


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_list_terms_fills_the_path_from_field_and_prints_the_terms(monkeypatch, capsys, surface):
    """Tests the case where `list-terms` runs with --field: the internal_name
    fills the path template rather than traveling as a query param, and the
    route's body is printed as it came."""
    captured = _run(
        monkeypatch,
        [surface.subcommand, "list-terms", "--field", "host_taxon_id"],
        response_json=_TERMS_BODY,
    )

    assert captured["method"] == "GET"
    expected_path = surface.global_field_term_url.format(internal_name="host_taxon_id")
    assert captured["url"] == f"{_BASE}{expected_path}"
    assert captured["json"] is None
    assert captured["params"] is None
    assert json.loads(capsys.readouterr().out) == _TERMS_BODY


def test_biosample_list_terms_with_no_arguments_reads_qiita_sample_type(monkeypatch, capsys):
    """Tests the case where `qiita biosample list-terms` runs with no arguments:
    it reads the `qiita sample type` field's terms and prints them."""
    captured = _run(monkeypatch, ["biosample", "list-terms"], response_json=_TERMS_BODY)

    expected_path = URL_BIOSAMPLE_GLOBAL_FIELD_TERM.format(
        internal_name=BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE
    )
    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{expected_path}"
    assert captured["params"] is None
    assert json.loads(capsys.readouterr().out) == _TERMS_BODY


def test_prep_sample_list_terms_requires_field():
    """Tests the case where `qiita prep-sample list-terms` omits --field: with no
    default field for the entity, argparse rejects it with exit 2, before any
    request."""
    with pytest.raises(SystemExit) as exc_info:
        main(["prep-sample", "list-terms"])
    assert exc_info.value.code == 2


@pytest.mark.parametrize("field", ["a?b", "a/b", "..", "a#b", "Upper"])
def test_list_terms_rejects_a_field_that_is_not_an_internal_name(field):
    """Tests the case where --field could rewrite the request path: argparse
    rejects it with exit 2, before any request."""
    with pytest.raises(SystemExit) as exc_info:
        main(["biosample", "list-terms", "--field", field])
    assert exc_info.value.code == 2


def test_missing_value_reason_list_gets_the_catalog(monkeypatch, capsys):
    """Tests the case where `qiita missing-value-reason list` runs: it GETs the
    catalog with no parameters and prints the body as it came."""
    body = [{"name": "not provided", "description": "given later", "is_obsolete": False}]

    captured = _run(monkeypatch, ["missing-value-reason", "list"], response_json=body)

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_MISSING_VALUE_REASON_LIST}"
    assert captured["json"] is None
    assert captured["params"] is None
    assert json.loads(capsys.readouterr().out) == body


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

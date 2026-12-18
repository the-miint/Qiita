"""Invariants of `control_types.yml` and its loaders."""

import pytest

from qiita_common.control_types import (
    ControlKind,
    PreflightControlTemplate,
    load_control_types,
    load_preflight_control_templates,
    parse_control_types,
)

# A minimal valid file in the current shape, for the refusal cases to perturb.
_VALID_TEXT = """\
negative:
  a:
    preflight_sample_types:
      blank_x:
        metadata_checklist: C1
        metadata:
          fixed:
            f: v
positive: {}
not_control: [n]
"""


def _terms(kind):
    return {term_id for term_id, k in load_control_types().items() if k is kind}


def test_the_file_classifies_negative_positive_and_not_control():
    assert set(load_control_types().values()) == set(ControlKind)
    assert _terms(ControlKind.NEGATIVE) == {
        "control_blank",
        "control_sterile_water",
        "control_sea_water",
    }
    assert _terms(ControlKind.POSITIVE) == {
        "control_spike_in",
        "control_katharoseq",
        "control_mock_community",
    }


@pytest.mark.parametrize("loader", [load_control_types, load_preflight_control_templates])
def test_load_control_types_loaders_are_cached(loader):
    """Tests the case where a loader is called twice: the parsed file is reused."""
    assert loader() is loader()


def test_parse_control_types():
    """Tests the case where a valid file is parsed: every term maps to its kind,
    whether or not it carries preflight templates."""
    assert parse_control_types(_VALID_TEXT) == {
        "a": ControlKind.NEGATIVE,
        "n": ControlKind.NOT_CONTROL,
    }


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("negative: {a: {}, a: {}}\npositive: {}\nnot_control: []\n", "'a'.*twice"),
        ("negative: {}\npositive: {}\nnot_control: [a, a]\n", "'a'.*'not_control'"),
    ],
)
def test_parse_control_types_term_listed_twice_raises(text, match):
    """Tests the case where a term appears twice within one kind, whether that
    kind maps its terms or lists them: the file is refused, naming the term."""
    with pytest.raises(ValueError, match=match):
        parse_control_types(text)


def test_term_listed_under_two_kinds_raises():
    with pytest.raises(ValueError, match="'a'.*'negative'.*'positive'"):
        parse_control_types("negative: {a: {}}\npositive: {a: {}}\nnot_control: []\n")


@pytest.mark.parametrize("text", ["negative: {}\npositive: {}\n", "negative: {}\nother: {}\n"])
def test_wrong_keys_raise(text):
    with pytest.raises(ValueError, match="keys must be"):
        parse_control_types(text)


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        # A preflight sample_type claimed by two control terms
        ("positive: {}", "positive: {b: {preflight_sample_types: {blank_x: {}}}}", "blank_x"),
        # An unknown key on a control term
        ("    preflight_sample_types:", "    other: 1\n    preflight_sample_types:", "other"),
        # An unknown key on a template
        ("        metadata_checklist: C1", "        metadata_checklist: C1\n        x: 1", "'x'"),
        # A template whose metadata has no fixed values
        ("          fixed:\n            f: v", "          from_preflight: {}", "fixed"),
        # A template that sets the qiita_sample_type its term key implies
        ("            f: v", "            qiita_sample_type: a", "qiita_sample_type"),
        # A template that sets the control_source presubmit writes
        ("            f: v", "            control_source: a", "control_source"),
        # A fixed value that is not text
        ("            f: v", "            f: 1", "'f'"),
        # not_control given as text, not a list
        ("not_control: [n]", "not_control: n", "not_control"),
        # A not_control term that is not text
        ("not_control: [n]", "not_control: [1]", "1"),
        # A control term key that is not text
        ("positive: {}", "positive: {1: {}}", "1"),
        # A preflight sample_type key that is not text
        ("      blank_x:", "      1:", "1"),
    ],
)
def test_parse_control_types_malformed_raises(old, new, match):
    """Tests the case where a term or a preflight template is malformed: the
    whole file is refused, naming the offending item."""
    text = _VALID_TEXT.replace(old, new)
    assert text != _VALID_TEXT
    with pytest.raises(ValueError, match=match):
        parse_control_types(text)


def test_load_preflight_control_templates():
    """Tests the case where the packaged file is read for templates: only the
    preflight sample_types it gives a template appear, each with its term."""
    expected = {
        "extraction_blank": PreflightControlTemplate(
            qiita_sample_type_term_id="control_blank",
            metadata_checklist="ERC000011",
            fixed_metadata={
                "taxon_id": "256318",
                "collection_date": "missing: control sample",
                "geographic_location_country_or_sea": "missing: control sample",
            },
        ),
        "katharoseq_cells_positive_control": PreflightControlTemplate(
            qiita_sample_type_term_id="control_katharoseq",
            metadata_checklist="ERC000011",
            fixed_metadata={
                "taxon_id": "256318",
                "collection_date": "missing: control sample",
                "geographic_location_country_or_sea": "missing: control sample",
            },
        ),
    }
    assert load_preflight_control_templates() == expected

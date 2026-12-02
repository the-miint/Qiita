"""The cap fraction a placing ticket runs at: its context's, else the workflow's
declared default, refused outside (0, 1]."""

from __future__ import annotations

from pathlib import Path

import pytest
from qiita_common.backend_failure import BackendFailure
from qiita_common.placement_constants import CAP_FRACTION_BINDING

from qiita_control_plane.actions.context_validator import validate_context
from qiita_control_plane.actions.loader import load_actions
from qiita_control_plane.runner._placement import _resolve_cap_fraction

_SCHEMA = {"properties": {CAP_FRACTION_BINDING: {"type": "number", "default": 0.33}}}
_WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"


def test_an_unset_fraction_is_the_declared_default():
    assert _resolve_cap_fraction({}, _SCHEMA) == 0.33


def test_the_tickets_fraction_wins():
    assert _resolve_cap_fraction({CAP_FRACTION_BINDING: 0.5}, _SCHEMA) == 0.5


@pytest.mark.parametrize("value", [0, -0.2, 1.01, "x"])
def test_a_fraction_outside_the_range_is_refused(value):
    with pytest.raises(BackendFailure):
        _resolve_cap_fraction({CAP_FRACTION_BINDING: value}, _SCHEMA)


def test_no_fraction_and_no_default_is_refused():
    with pytest.raises(BackendFailure, match="cap_fraction"):
        _resolve_cap_fraction({}, {"properties": {}})


@pytest.mark.parametrize(
    "action_id,version", [("assembly-placement", "1.0.0"), ("long-read-assembly", "1.0.3")]
)
def test_the_workflows_declare_and_bound_the_fraction(action_id, version):
    """Both placing workflows default to 0.33 and refuse at submit a fraction outside
    (0, 1]."""
    (action,) = [
        a for a in load_actions(_WORKFLOWS) if (a.action_id, a.version) == (action_id, version)
    ]
    schema = action.context_schema
    assert schema["properties"][CAP_FRACTION_BINDING]["default"] == 0.33
    base = {k: 1 for k in schema.get("required", [])}
    assert not validate_context(schema, {**base, CAP_FRACTION_BINDING: 1})
    for bad in (0, 1.5, "a"):
        assert validate_context(schema, {**base, CAP_FRACTION_BINDING: bad}), bad

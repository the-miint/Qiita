"""The cap fraction a placing ticket runs at: its context's, else the workflow's
declared default, refused outside (0, 1]; and the placement bindings the placing
workflows thread."""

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


@pytest.mark.parametrize(
    "action_id,version", [("assembly-placement", "1.0.0"), ("long-read-assembly", "1.0.3")]
)
def test_the_workflows_thread_the_placements_identity(action_id, version):
    """Each placement step gets the minted settings it records or checks (contig_place
    all but the N-join gap), and the loader gets the placement's processing_idx, which
    keys its rows."""
    from qiita_common.actions import WorkflowStep
    from qiita_common.placement_constants import (
        NJOIN_GAP_BASES_BINDING,
        PLACEMENT_PROCESSING_IDX_BINDING,
        PLACEMENT_SETTING_BINDINGS,
    )

    (action,) = [
        a for a in load_actions(_WORKFLOWS) if (a.action_id, a.version) == (action_id, version)
    ]
    steps = {e.name: e for e in action.steps if isinstance(e, WorkflowStep)}
    for name in ("contig_place", "njoin_place", "placement_load"):
        for binding in PLACEMENT_SETTING_BINDINGS:
            if name == "contig_place" and binding == NJOIN_GAP_BASES_BINDING:
                assert binding not in steps[name].params
                continue
            assert steps[name].params[binding] == binding, (name, binding)
    assert (
        steps["placement_load"].params[PLACEMENT_PROCESSING_IDX_BINDING]
        == PLACEMENT_PROCESSING_IDX_BINDING
    )


def test_the_backfills_default_is_the_workflows():
    from qiita_control_plane.cli.admin.backfill_assembly_placement import DEFAULT_CAP_FRACTION

    for action in load_actions(_WORKFLOWS):
        if CAP_FRACTION_BINDING in action.context_schema.get("properties", {}):
            default = action.context_schema["properties"][CAP_FRACTION_BINDING]["default"]
            assert default == DEFAULT_CAP_FRACTION, (action.action_id, action.version)


def _args(**kw):
    import argparse

    from qiita_control_plane.cli.admin.backfill_assembly_placement import (
        DEFAULT_CAP_FRACTION,
        DEFAULT_PLACEMENT_REFERENCE_IDX,
    )

    base = dict(
        reference_idx=DEFAULT_PLACEMENT_REFERENCE_IDX,
        cap_fraction=DEFAULT_CAP_FRACTION,
        execute=False,
        limit=None,
        rate_seconds=0.0,
        base_url="https://cp.example",
    )
    return argparse.Namespace(**{**base, **kw})


@pytest.mark.parametrize("fraction", [0.0, 1.5])
def test_the_backfill_refuses_a_cap_fraction_out_of_range(fraction, monkeypatch, capsys):
    from qiita_control_plane.cli.admin import backfill_assembly_placement as cli

    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setattr(cli._common, "read_token", lambda: pytest.fail("read a token"))
    assert cli._handle(_args(cap_fraction=fraction), None) == cli.EXIT_PRECONDITION_FAILED
    assert "--cap-fraction" in capsys.readouterr().err


def test_the_backfill_asks_for_the_runs_current_at_its_fraction(monkeypatch):
    from qiita_control_plane.cli.admin import backfill_assembly_placement as cli

    asked = {}

    def call(method, base_url, token, path, **kw):
        asked.update(path=path, **kw)
        raise RuntimeError("stop here")

    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setattr(cli._common, "read_token", lambda: "t")
    monkeypatch.setattr(cli._common, "call", call)
    assert cli._handle(_args(cap_fraction=0.5), None) == 1
    assert asked["params"] == {CAP_FRACTION_BINDING: 0.5}
    assert asked["path"].endswith("/18/placement-run/current")

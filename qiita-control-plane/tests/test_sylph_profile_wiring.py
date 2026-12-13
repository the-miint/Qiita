"""Non-DB tests for the sylph-profile wiring: the workflow file, the processing params
shape, and the finalize arm. The resolver and the gate are in
`test_sylph_profile_runner.py`."""

from __future__ import annotations

from pathlib import Path

import pytest
from qiita_common.actions import (
    PROCESSING_IDX_BINDING,
    SYLPH_PROFILE_ACTION_ID,
    WorkflowAction,
    WorkflowStep,
)
from qiita_common.api_paths import LibraryPrimitive
from qiita_common.sylph_constants import (
    SYLPH_INDEX_PATH_BINDING,
    SYLPH_MASK_IDX_BINDING,
    SYLPH_PROFILE_SETTINGS,
    SYLPH_PROFILE_TABLE,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from qiita_control_plane.actions import library
from qiita_control_plane.actions.context_validator import validate_context
from qiita_control_plane.actions.loader import load_actions
from qiita_control_plane.runner import _run_action_primitive
from qiita_control_plane.runner._processing import _build_processing_params
from qiita_control_plane.runner._sylph import _workflow_profiles_sylph
from qiita_control_plane.testing.run_context import run_context

_WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"


def _sylph_profile_action():
    [action] = [a for a in load_actions(_WORKFLOWS) if a.action_id == SYLPH_PROFILE_ACTION_ID]
    return action


def test_context_refuses_an_undeclared_key():
    """A key another workflow hashes (`trim`, `mask_idx`) would otherwise reach this
    run's processing identity through the bound context."""
    schema = _sylph_profile_action().context_schema
    base = {"sylph_mask_idx": 3, "sylph_reference_idx": 7}
    assert validate_context(schema, base) == []
    for extra in ({"trim": 150}, {"mask_idx": 3}):
        assert validate_context(schema, {**base, **extra}), extra


def test_workflow_is_prep_sample_scoped_and_gated():
    action = _sylph_profile_action()
    assert action.target_kind == "prep_sample"
    assert _workflow_profiles_sylph(action.steps)
    assert set(action.context_schema["required"]) == {
        SYLPH_MASK_IDX_BINDING,
        SYLPH_REFERENCE_IDX_BINDING,
    }


def test_workflow_profiles_then_registers_then_finalizes():
    """The profile step reads the runner's bindings, its staging dir is what
    register-files loads, and the gate flips last, after the rows are in the lake."""
    steps = _sylph_profile_action().steps
    profile, register, finalize = steps
    assert isinstance(profile, WorkflowStep)
    assert profile.module == "qiita_compute_orchestrator.jobs.sylph_profile"
    assert profile.inputs == [SYLPH_INDEX_PATH_BINDING]
    assert profile.params == {
        PROCESSING_IDX_BINDING: PROCESSING_IDX_BINDING,
        SYLPH_MASK_IDX_BINDING: SYLPH_MASK_IDX_BINDING,
    }
    assert isinstance(register, WorkflowAction)
    assert register.name == LibraryPrimitive.REGISTER_FILES
    assert register.inputs == ["sylph_profile_staging_dir"]
    assert "sylph_profile_staging_dir" in profile.outputs
    assert SYLPH_PROFILE_TABLE in profile.outputs
    assert isinstance(finalize, WorkflowAction)
    assert finalize.name == LibraryPrimitive.FINALIZE_SYLPH_SAMPLE


def test_processing_params_carry_sylph_inputs_only_for_a_sylph_ticket():
    sylph = _build_processing_params(
        SYLPH_PROFILE_ACTION_ID,
        "1.0.0",
        {
            SYLPH_MASK_IDX_BINDING: 3,
            SYLPH_REFERENCE_IDX_BINDING: 7,
            SYLPH_REFERENCE_INDEX_IDX_BINDING: 11,
            SYLPH_INDEX_PATH_BINDING: "/derived/x.syl2db",
        },
        profiles_sylph=True,
    )
    assert sylph == {
        "workflow": SYLPH_PROFILE_ACTION_ID,
        "version": "1.0.0",
        SYLPH_MASK_IDX_BINDING: 3,
        SYLPH_REFERENCE_IDX_BINDING: 7,
        SYLPH_REFERENCE_INDEX_IDX_BINDING: 11,
        **SYLPH_PROFILE_SETTINGS,
    }
    # The path is not identity: the database row names it.
    assert SYLPH_INDEX_PATH_BINDING not in sylph
    # An assembly ticket's params gain none of the sylph keys, even when its
    # action_context carries them.
    assembly = _build_processing_params(
        "long-read-assembly",
        "1.0.3",
        {"mask_idx": 3, SYLPH_REFERENCE_IDX_BINDING: 7, SYLPH_REFERENCE_INDEX_IDX_BINDING: 11},
        assembler_default="hifiasm_meta",
    )
    assert assembly == {
        "workflow": "long-read-assembly",
        "version": "1.0.3",
        "mask_idx": 3,
        "assembler": "hifiasm_meta",
    }


def test_library_maps_the_finalize_primitive():
    assert (
        library.LIBRARY[LibraryPrimitive.FINALIZE_SYLPH_SAMPLE]
        is library.finalize_sylph_sample_gate
    )


async def test_finalize_arm_dispatches_with_the_minted_processing(monkeypatch, tmp_path):
    recorded: dict = {}

    async def fake_finalize(pool, *, processing_idx, prep_sample_idx):
        recorded.update(processing_idx=processing_idx, prep_sample_idx=prep_sample_idx)

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.FINALIZE_SYLPH_SAMPLE, fake_finalize)
    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.FINALIZE_SYLPH_SAMPLE, inputs=[], outputs=[]
    )
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {PROCESSING_IDX_BINDING: 31},
        tmp_path,
    )
    assert out == {}
    assert recorded == {"processing_idx": 31, "prep_sample_idx": 5}


async def test_finalize_arm_refuses_a_non_prep_sample_scope(tmp_path):
    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.FINALIZE_SYLPH_SAMPLE, inputs=[], outputs=[]
    )
    with pytest.raises(Exception, match="prep_sample"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "sequenced_pool", "sequenced_pool_idx": 5},
                work_ticket_idx=9,
                signing_key=b"sekret",
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {PROCESSING_IDX_BINDING: 31},
            tmp_path,
        )

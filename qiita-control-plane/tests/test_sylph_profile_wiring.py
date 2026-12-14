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


_VERSIONS = ("1.0.0", "1.1.0")


def _sylph_profile_action(version: str):
    [action] = [
        a
        for a in load_actions(_WORKFLOWS)
        if a.action_id == SYLPH_PROFILE_ACTION_ID and a.version == version
    ]
    return action


@pytest.mark.parametrize("version", _VERSIONS)
def test_context_refuses_an_undeclared_key(version):
    """`trim` and `mask_idx` are keys other workflows put into their identity."""
    schema = _sylph_profile_action(version).context_schema
    base = {"sylph_mask_idx": 3, "sylph_reference_idx": 7}
    assert validate_context(schema, base) == []
    for extra in ({"trim": 150}, {"mask_idx": 3}):
        assert validate_context(schema, {**base, **extra}), extra


@pytest.mark.parametrize("version", _VERSIONS)
def test_workflow_is_prep_sample_scoped_and_gated(version):
    action = _sylph_profile_action(version)
    assert action.target_kind == "prep_sample"
    assert _workflow_profiles_sylph(action.steps)
    assert set(action.context_schema["required"]) == {
        SYLPH_MASK_IDX_BINDING,
        SYLPH_REFERENCE_IDX_BINDING,
    }


@pytest.mark.parametrize("version", _VERSIONS)
def test_workflow_profiles_then_registers_then_finalizes(version):
    """The profile step reads the runner's bindings, its staging dir is what
    register-files loads, and the gate flips after the rows are in the lake; from 1.1.0
    the processed sample's QM is minted last, after the gate is 'completed'."""
    steps = _sylph_profile_action(version).steps
    profile, register, finalize, *rest = steps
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
    if version == "1.0.0":
        assert rest == []
    else:
        [mint] = rest
        assert isinstance(mint, WorkflowAction)
        assert mint.name == LibraryPrimitive.MINT_SYLPH_IDENTIFIERS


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


def test_library_maps_the_finalize_and_mint_primitives():
    assert (
        library.LIBRARY[LibraryPrimitive.FINALIZE_SYLPH_SAMPLE]
        is library.finalize_sylph_sample_gate
    )
    assert (
        library.LIBRARY[LibraryPrimitive.MINT_SYLPH_IDENTIFIERS] is library.mint_sylph_identifiers
    )


class _OriginatorPool:
    """A pool whose only query is the ticket's originator lookup."""

    def __init__(self, originator: int | None) -> None:
        self.originator = originator

    async def fetchval(self, query, *args):
        assert "originator_principal_idx" in query
        return self.originator


async def test_mint_arm_dispatches_with_the_minted_processing_and_the_originator(
    monkeypatch, tmp_path
):
    recorded: dict = {}

    async def fake_mint(pool, *, processing_idx, prep_sample_idx, created_by_idx):
        recorded.update(
            processing_idx=processing_idx,
            prep_sample_idx=prep_sample_idx,
            created_by_idx=created_by_idx,
        )

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.MINT_SYLPH_IDENTIFIERS, fake_mint)
    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.MINT_SYLPH_IDENTIFIERS, inputs=[], outputs=[]
    )
    out = await _run_action_primitive(
        run_context(
            pool=_OriginatorPool(4),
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
    assert recorded == {"processing_idx": 31, "prep_sample_idx": 5, "created_by_idx": 4}


async def test_mint_arm_refuses_a_non_prep_sample_scope(tmp_path):
    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.MINT_SYLPH_IDENTIFIERS, inputs=[], outputs=[]
    )
    with pytest.raises(Exception, match="prep_sample"):
        await _run_action_primitive(
            run_context(
                pool=_OriginatorPool(4),
                scope_target={"kind": "sequenced_pool", "sequenced_pool_idx": 5},
                work_ticket_idx=9,
                signing_key=b"sekret",
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {PROCESSING_IDX_BINDING: 31},
            tmp_path,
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


async def test_a_mint_for_a_ticket_with_no_row_fails_loud(tmp_path):
    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.MINT_SYLPH_IDENTIFIERS, inputs=[], outputs=[]
    )
    with pytest.raises(RuntimeError, match="work_ticket 9 not found"):
        await _run_action_primitive(
            run_context(
                pool=_OriginatorPool(None),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
                work_ticket_idx=9,
                signing_key=b"sekret",
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {PROCESSING_IDX_BINDING: 31},
            tmp_path,
        )

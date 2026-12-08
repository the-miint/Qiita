"""The runner's dispatch and resume arms for derive-host-membership: the source comes
from the ticket's context, the target from its scope, and a resumed ticket rebuilds
the roster binding where the primitive wrote it."""

from types import SimpleNamespace

import pytest
from qiita_common.actions import WorkflowAction
from qiita_common.api_paths import LibraryPrimitive

from qiita_control_plane.actions import library
from qiita_control_plane.actions.library import DERIVATION_ROSTER_OUTPUT_BASENAME
from qiita_control_plane.runner._reconstruct import (
    _reconstruct_action_outputs,
    _run_action_primitive,
)

_ENTRY = WorkflowAction(
    kind="action", name=LibraryPrimitive.DERIVE_HOST_MEMBERSHIP, outputs=["derivation_roster"]
)


def test_resume_rebuilds_the_roster_where_the_primitive_wrote_it(tmp_path):
    assert _reconstruct_action_outputs(_ENTRY, tmp_path) == {
        "derivation_roster": tmp_path / DERIVATION_ROSTER_OUTPUT_BASENAME
    }


async def test_dispatch_reads_the_source_from_the_context(tmp_path, monkeypatch):
    calls = []

    async def _fake(pool, reference_idx, source_reference_idx, output_dir):
        calls.append((pool, reference_idx, source_reference_idx, output_dir))
        return output_dir / DERIVATION_ROSTER_OUTPUT_BASENAME

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.DERIVE_HOST_MEMBERSHIP, _fake)
    ctx = SimpleNamespace(pool="pool", scope_target={"reference_idx": 9})

    out = await _run_action_primitive(ctx, _ENTRY, {"source_reference_idx": 4}, tmp_path)

    assert calls == [("pool", 9, 4, tmp_path)]
    assert out == {"derivation_roster": tmp_path / DERIVATION_ROSTER_OUTPUT_BASENAME}


async def test_dispatch_refuses_declared_inputs(tmp_path):
    entry = WorkflowAction(
        kind="action",
        name=LibraryPrimitive.DERIVE_HOST_MEMBERSHIP,
        inputs=["manifest"],
        outputs=["derivation_roster"],
    )
    ctx = SimpleNamespace(pool="pool", scope_target={"reference_idx": 9})
    with pytest.raises(RuntimeError, match="takes no inputs"):
        await _run_action_primitive(ctx, entry, {"source_reference_idx": 4}, tmp_path)

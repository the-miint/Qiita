"""Pure-unit tests for `align_planner`'s per-platform sizing tables.

The planner's HTTP wiring, mask selection, and 4xx behavior are covered by the
DB-tier route tests (`tests/routes/test_align_plan.py`). What lives here needs no
database: the two platform→(aligner, block size) maps and their resolvers, which are
plain dicts and would otherwise only be exercised incidentally.

Both maps are keyed on `qiita.platform` values and must stay in step — a platform
that can be aligned needs a block size, and the *reason* it needs one is that the
short-read default is wrong for long reads by more than an order of magnitude.
"""

from pathlib import Path

import pytest

from qiita_control_plane.align_planner import (
    _ALIGNER_BY_PLATFORM,
    _BLOCK_TARGET_READS_BY_PLATFORM,
    _LONG_READ_BLOCK_TARGET_READS,
    ALIGN_ACTION_ID,
    ALIGN_ACTION_VERSION,
    AlignUnsupportedPlatform,
    _aligner_for_platform,
    _block_target_for_platform,
    align_action_context,
)
from qiita_control_plane.block_planner import _BLOCK_TARGET_READS


def test_block_target_covers_every_aligned_platform():
    """Every alignable platform must declare a block size.

    If the two maps drift, `_block_target_for_platform` raises rather than falling
    back to the short-read 10M — but that is a runtime failure on a real plan
    request. This is the check that makes adding a platform force the decision at
    edit time instead."""
    assert set(_BLOCK_TARGET_READS_BY_PLATFORM) == set(_ALIGNER_BY_PLATFORM)


def test_long_read_platforms_get_the_smaller_block_target():
    """The long-read platforms tile at 1M reads, short-read Illumina at 10M.

    Not a cosmetic difference: the sharded aligner re-reads a block's reads once per
    touched shard, so the per-job cost follows BYTES. At ~15 kb/read a 10M-read HiFi
    block is ~150 GB and its re-scan alone exceeds the align step's PT4H baseline, so
    the ticket cannot finish; ~1M reads (~15 GB) brings it to ~27 min. Both timings are
    FLOORS (measured warm, on local disk, with idle cores), so what the choice rests on
    is the ordering, not the absolute numbers. Illumina reads are ~100x shorter, so 10M
    stays right there."""
    assert _block_target_for_platform("pacbio_smrt") == _LONG_READ_BLOCK_TARGET_READS
    assert _block_target_for_platform("oxford_nanopore") == _LONG_READ_BLOCK_TARGET_READS
    assert _block_target_for_platform("illumina") == _BLOCK_TARGET_READS
    # The whole point is that long-read blocks are SMALLER; an equal or larger value
    # would make the two-map split pointless while still looking deliberate.
    assert _LONG_READ_BLOCK_TARGET_READS < _BLOCK_TARGET_READS


def test_small_block_platforms_still_coincide_with_minimap2_today():
    """Tripwire, NOT an invariant: today the small-block platforms happen to be exactly
    the minimap2 ones.

    Aligner choice and block size are independent axes and the source keeps them as
    separate maps on purpose — this asserts a coincidence in the current platform set,
    so that a future platform which breaks it gets NOTICED rather than silently
    inheriting an assumption. When that happens, update this test to name the exception;
    do not treat the failure as a bug in the maps."""
    small_block = {p for p, t in _BLOCK_TARGET_READS_BY_PLATFORM.items() if t < _BLOCK_TARGET_READS}
    minimap2 = {p for p, a in _ALIGNER_BY_PLATFORM.items() if a == "minimap2"}
    assert small_block == minimap2


def test_block_target_for_unknown_platform_raises_a_server_error():
    """Map drift fails loud as a bare `RuntimeError`, never a silent short-read default.

    The type matters as much as the raise: `AlignUnsupportedPlatform` is mapped by the
    route to 422, which would blame the caller for a valid request and echo our private
    constant names back in the response body. Drift is a server-side config bug, so it
    must reach the client as a 500 — hence `RuntimeError`, and hence this test asserts
    it is NOT the typed platform error."""
    with pytest.raises(RuntimeError, match="no align block-read target") as excinfo:
        _block_target_for_platform("ls454")
    assert not isinstance(excinfo.value, AlignUnsupportedPlatform)


def test_unsupported_platform_has_no_aligner():
    """The precondition the above relies on: an unalignable platform is rejected at
    the aligner lookup, before any sizing question is asked."""
    with pytest.raises(AlignUnsupportedPlatform, match="no sharded aligner"):
        _aligner_for_platform("ls454")


@pytest.mark.parametrize("aligner", sorted(set(_ALIGNER_BY_PLATFORM.values())))
async def test_a_planned_align_ticket_passes_the_submit_gates(aligner):
    """The planner inserts an align block ticket without the submit gate, and
    rerun-block and `/run` apply the gate to it. The planner's context, on a block
    target, must pass the gate under the align action this planner pins, as a
    system_admin redrives it."""
    from qiita_common.auth_constants import SystemRole
    from qiita_common.models import BlockScopeTarget, ScopeTargetKind, WorkTicketCreateRequest

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.auth.principal import HumanUser
    from qiita_control_plane.config import Settings
    from qiita_control_plane.work_ticket_submit import _gate_submission

    (defn,) = [
        a
        for a in load_actions(Path(__file__).resolve().parents[2] / "workflows")
        if (a.action_id, a.version) == (ALIGN_ACTION_ID, ALIGN_ACTION_VERSION)
    ]
    action = {
        "target_kind": defn.target_kind.value,
        "target_processing_kinds": [k.value for k in defn.target_processing_kinds],
        "scopes": defn.scopes,
        "audience": defn.audience,
        "context_schema": defn.context_schema,
        "enabled": True,
        "mem_ceiling_gb": defn.action_ceiling.mem_gb,
    }
    admin = HumanUser(
        principal_idx=1,
        email="admin@example.com",
        system_role=SystemRole.SYSTEM_ADMIN,
        scopes=frozenset(defn.scopes),
        profile_complete=True,
        disabled=False,
        retired=False,
    )
    body = WorkTicketCreateRequest(
        action_id=ALIGN_ACTION_ID,
        action_version=ALIGN_ACTION_VERSION,
        scope_target=BlockScopeTarget(kind=ScopeTargetKind.BLOCK, block_idx=1),
        action_context=align_action_context(
            reference_idx=1, aligner=aligner, alignment_idx=2, mask_idx=3
        ),
    )
    await _gate_submission(
        pool=None,
        settings=Settings(
            database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
        ),
        principal=admin,
        body=body,
        action=action,
    )

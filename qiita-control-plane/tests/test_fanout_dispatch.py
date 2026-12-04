"""Tests for the fan-out dispatch throttle (the "pump").

`qiita_control_plane.fanout_dispatch.top_up_dispatch` releases fan-out child
work_tickets that were INSERTed `dispatch_held` a capped number at a time:

  * it releases at most `max_inflight - running` per call (slot cap), where
    "running" is a cohort ticket that is non-terminal AND not held;
  * one failed ticket in the cohort fail-stops it (releases nothing);
  * `cohort_for_ticket_row` routes a ticket to its cohort by its columns;
  * `held_cohorts` enumerates cohorts that still have held tickets (for the
    startup reconcile re-pump);
  * a runtime override (`set_override`) retunes one cohort's cap, and lowering
    it drains rather than recalling work already in flight.

The pure-column-routing tests need no DB; the release-semantics tests do.
"""

import logging
import secrets

import pytest
from qiita_common.actions import ALIGN_ACTION_ID, BLOCK_MASK_ACTION_ID, READ_MASK_ACTION_ID
from qiita_common.models import FanoutCohortKind, WorkTicketState

from qiita_control_plane import fanout_dispatch
from qiita_control_plane.align_planner import ALIGN_ACTION_VERSION
from qiita_control_plane.block_planner import BLOCK_MASK_ACTION_VERSION
from qiita_control_plane.fanout_dispatch import (
    MAX_FANOUT_OVERRIDE,
    active_cohorts,
    align_block_cohort,
    clear_override,
    cohort_for_ticket_row,
    cohort_status,
    get_override,
    held_cohorts,
    read_mask_block_cohort,
    set_override,
    shard_cohort,
    top_up_dispatch,
)
from qiita_control_plane.repositories.alignment_definition import mint_alignment_definition
from qiita_control_plane.repositories.block import create_block
from qiita_control_plane.repositories.mask_definition import mint_mask_definition
from qiita_control_plane.testing.db_seeds import (
    delete_action_if_created,
    seed_action_if_absent,
)
from qiita_control_plane.testing.dispatch import opened_data_plane_gate

# The (action_id -> version) pairs these fixtures seed. Taken from the planners
# that actually mint these tickets, so a submitter version bump reaches the tests
# instead of leaving them exercising a version production no longer submits.
_BLOCK_ACTION_VERSIONS = {
    BLOCK_MASK_ACTION_ID: BLOCK_MASK_ACTION_VERSION,
    ALIGN_ACTION_ID: ALIGN_ACTION_VERSION,
}


@pytest.fixture(autouse=True)
def _no_leaked_overrides():
    """The override registry is process-global; a leak would silently retune an
    unrelated test's cohort."""
    yield
    fanout_dispatch._OVERRIDES.clear()


# ---------------------------------------------------------------------------
# cohort_for_ticket_row — pure column routing (no DB)
# ---------------------------------------------------------------------------


def _row(**overrides):
    base = {
        "reference_idx": None,
        "shard_id": None,
        "block_idx": None,
        "mask_idx": None,
        "alignment_idx": None,
        "action_id": None,
    }
    base.update(overrides)
    return base


def test_cohort_for_ticket_row_shard():
    cohort = cohort_for_ticket_row(_row(reference_idx=7, shard_id=3))
    assert cohort is not None
    assert cohort.label == shard_cohort(7).label


def test_cohort_for_ticket_row_align_block():
    # A block ticket running the align action is an align cohort (keyed by alignment).
    cohort = cohort_for_ticket_row(
        _row(block_idx=5, mask_idx=9, alignment_idx=4, action_id=ALIGN_ACTION_ID)
    )
    assert cohort is not None
    assert cohort.label == align_block_cohort(4).label


def test_cohort_for_ticket_row_read_mask_block():
    # A block ticket running the bulk-masking action is a read-mask cohort (by mask).
    cohort = cohort_for_ticket_row(_row(block_idx=5, mask_idx=9, action_id=BLOCK_MASK_ACTION_ID))
    assert cohort is not None
    assert cohort.label == read_mask_block_cohort(9).label


def test_cohort_for_ticket_row_detached_align_block_is_not_a_read_mask_block():
    """A detached align block ticket must NOT route into the read-mask cohort.

    Deleting the alignment_definition row NULLs `work_ticket.alignment_idx` but
    leaves the ticket's `mask_idx` and `block_idx`, so on the column shape alone it is
    indistinguishable from a read-mask block. Routing it there puts it in the wrong
    fan-out: a `failed` one fail-stops the read-mask cohort for that mask_idx, and the
    whole cohort then releases nothing. It routes by action instead, so a detached
    align ticket belongs to no cohort at all.
    """
    detached = _row(block_idx=5, mask_idx=9, alignment_idx=None, action_id=ALIGN_ACTION_ID)
    assert cohort_for_ticket_row(detached) is None


def test_cohort_for_ticket_row_non_fanout_is_none():
    # A plain reference-scoped ticket (no shard_id) is not a fan-out child.
    assert cohort_for_ticket_row(_row(reference_idx=7)) is None
    # An entirely unscoped row is not either.
    assert cohort_for_ticket_row(_row()) is None
    # Nor is a block ticket running some other action — the per-sample read-mask
    # here, which is a real action but not one that fans out into blocks.
    assert (
        cohort_for_ticket_row(_row(block_idx=5, mask_idx=9, action_id=READ_MASK_ACTION_ID)) is None
    )


# ---------------------------------------------------------------------------
# Cohort identity — the (kind, key) the override registry is keyed by (no DB)
# ---------------------------------------------------------------------------


def test_cohort_kind_and_key_identify_the_cohort():
    # `lock_key` is masked into int4 and so is lossy; `key` is the exact idx.
    assert (shard_cohort(7).kind, shard_cohort(7).key) == ("shard", 7)
    assert (read_mask_block_cohort(9).kind, read_mask_block_cohort(9).key) == (
        "read_mask_block",
        9,
    )
    assert (align_block_cohort(4).kind, align_block_cohort(4).key) == ("align_block", 4)


def test_cohort_kinds_are_distinct():
    kinds = {shard_cohort(1).kind, read_mask_block_cohort(1).kind, align_block_cohort(1).kind}
    assert len(kinds) == 3


# ---------------------------------------------------------------------------
# Override registry — in-memory, per cohort (no DB)
# ---------------------------------------------------------------------------


def test_override_round_trips_and_clears():
    cohort = align_block_cohort(2)
    assert get_override(cohort) is None
    set_override(cohort, 16)
    assert get_override(cohort) == 16
    clear_override(cohort)
    assert get_override(cohort) is None


def test_clear_override_is_idempotent():
    clear_override(align_block_cohort(2))  # never set — must not raise


@pytest.mark.parametrize("bad", [0, -1, MAX_FANOUT_OVERRIDE + 1])
def test_set_override_rejects_out_of_range(bad):
    # Fail at the registry, not only at the route: a typo'd 1000 is the WOL3 incident.
    with pytest.raises(ValueError):
        set_override(align_block_cohort(2), bad)
    assert get_override(align_block_cohort(2)) is None


def test_set_override_accepts_the_ceiling():
    set_override(align_block_cohort(2), MAX_FANOUT_OVERRIDE)
    assert get_override(align_block_cohort(2)) == MAX_FANOUT_OVERRIDE


def test_override_does_not_leak_across_kinds_sharing_a_key():
    """The registry keys on (kind, key), not key alone.

    The three idx spaces are independent, so reference_idx 5, mask_idx 5 and
    alignment_idx 5 all coexist. Keying on the bare idx would have one operator
    override silently retune three unrelated fan-outs.
    """
    set_override(shard_cohort(5), 20)
    assert get_override(shard_cohort(5)) == 20
    assert get_override(read_mask_block_cohort(5)) is None
    assert get_override(align_block_cohort(5)) is None


def test_set_override_warns_when_lowering_below_the_default(caplog):
    """A LOWERED override is the one a restart undoes in the dangerous direction —
    reconcile re-pumps at the default, i.e. MORE in flight than was asked for. The
    WARNING is the only thing that puts "re-apply this" in the journal."""
    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.fanout_dispatch"):
        set_override(shard_cohort(7), 2, default=8)

    assert get_override(shard_cohort(7)) == 2, "the warning must not replace the set"
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings, "lowering below the default must WARN"
    # Names the cohort and both numbers: a journal line that says only "an override was
    # lowered" doesn't tell an operator which fan-out to re-apply, or to what.
    assert "shard" in warnings[0] and "2" in warnings[0] and "8" in warnings[0]


def test_set_override_does_not_warn_when_raising_above_the_default(caplog):
    """The raise case is what the surface exists for, and a restart reverts it DOWN —
    conservative. Warning on it would train the operator to ignore the warning."""
    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.fanout_dispatch"):
        set_override(shard_cohort(7), 40, default=8)

    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_set_override_at_the_default_does_not_warn(caplog):
    """Equal is not lower: a restart reverting to the same number changes nothing."""
    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.fanout_dispatch"):
        set_override(shard_cohort(7), 8, default=8)

    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_set_override_without_a_default_skips_the_check_not_the_set(caplog):
    """`default` is optional so non-route callers need not thread settings through;
    omitting it must still record the override."""
    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.fanout_dispatch"):
        set_override(shard_cohort(7), 2)

    assert get_override(shard_cohort(7)) == 2
    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_overridden_cohorts_enumerates_every_set_override():
    """The enumerability fix: `active_cohorts` drops a cohort once its last child goes
    terminal, so without this an override outlives the only surface that lists it and an
    operator cannot ask "what have I set?"."""
    set_override(shard_cohort(5), 4)
    set_override(align_block_cohort(9), 16)

    got = {(c.kind, c.key) for c in fanout_dispatch.overridden_cohorts()}
    assert got == {
        (FanoutCohortKind.SHARD, 5),
        (FanoutCohortKind.ALIGN_BLOCK, 9),
    }


def test_overridden_cohorts_rebuilds_the_real_cohort_identity():
    """Rebuilt through the shared builders, so a listed cohort carries the same
    predicate and lock identity it would anywhere else — not a stub."""
    set_override(shard_cohort(5), 4)
    (got,) = fanout_dispatch.overridden_cohorts()
    expected = shard_cohort(5)
    assert got == expected


def test_overridden_cohorts_is_empty_with_no_overrides():
    assert fanout_dispatch.overridden_cohorts() == []


async def test_cohorts_matching_refuses_a_predicate_that_is_not_a_module_constant():
    """The fragment is interpolated into SQL. The docstring said "module-internal only";
    the assert makes a later refactor that threads caller input here fail at once
    instead of opening an injection."""
    with pytest.raises(AssertionError, match="module constant"):
        await fanout_dispatch._cohorts_matching(None, "1=1 OR true")


# ---------------------------------------------------------------------------
# top_up_dispatch — release semantics (DB)
# ---------------------------------------------------------------------------


async def _scaffold(pool):
    suffix = secrets.token_hex(4)
    principal_idx = await pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    reference_idx = await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1', 'sequence_reference', 'indexing', $2) RETURNING reference_idx",
        f"fanout-pump-{suffix}",
        principal_idx,
    )
    action_id, version = "build-shard-index", "1.0.0"
    await pool.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, $2, 'reference', '{}'::text[], $3::jsonb, '{}'::jsonb, '[]'::jsonb,"
        "         1, 1, '1 minute', NULL, 'failed')"
        " ON CONFLICT (action_id, version) DO NOTHING",
        action_id,
        version,
        '{"service": false, "human_roles": ["system_admin"]}',
    )
    return {
        "principal_idx": principal_idx,
        "reference_idx": reference_idx,
        "action_id": action_id,
        "version": version,
    }


async def _insert_held_shard_tickets(pool, sc, n):
    """INSERT n held (dispatch_held=true, pending) shard build tickets for shards
    0..n-1. Returns their work_ticket_idxs in shard order (ascending idx)."""
    idxs = []
    for shard_id in range(n):
        idx = await pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, reference_idx, shard_id, dispatch_held"
            ") VALUES ($1, $2, $3, 'reference', $4, $5, true) RETURNING work_ticket_idx",
            sc["action_id"],
            sc["version"],
            sc["principal_idx"],
            sc["reference_idx"],
            shard_id,
        )
        idxs.append(idx)
    return idxs


async def _cleanup(pool, reference_idx):
    await pool.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx)
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


async def _held_count(pool, reference_idx):
    return await pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket"
        " WHERE reference_idx = $1 AND shard_id IS NOT NULL AND dispatch_held",
        reference_idx,
    )


async def _running_count(pool, reference_idx):
    """Released and genuinely in flight — the thing the cap bounds."""
    return await pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket"
        " WHERE reference_idx = $1 AND shard_id IS NOT NULL AND NOT dispatch_held"
        "   AND state IN ('pending', 'queued', 'processing')",
        reference_idx,
    )


# ---------------------------------------------------------------------------
# Restart semantics of an override — the asymmetry the design rests on
# ---------------------------------------------------------------------------


@pytest.mark.db
@pytest.mark.parametrize(
    ("override", "after_restart"),
    [
        # LOWERED: the restart reverts UP to the default and the cohort re-pumps to 8 —
        # 4x what the operator asked for. This is the direction that bites, and the
        # reason `set_override` WARNs and the docs say "re-apply after a restart".
        (2, 8),
        # RAISED: the control arm, and what makes the above a finding rather than an
        # observation. Reverting DOWN releases nothing new (the pump never recalls), so
        # the cohort simply stays where it was. Genuinely conservative.
        (40, 12),
    ],
    ids=["lowered-reverts-up-over-the-operators-cap", "raised-reverts-down-conservatively"],
)
async def test_a_restart_drops_overrides_asymmetrically(
    postgres_pool, monkeypatch, override, after_restart
):
    """A CP restart drops `_OVERRIDES`, and what that costs depends on the direction.

    "Restart" here is exactly what the process does: clear the registry, then run the
    real `reconcile_inflight_tickets`, which pumps every held cohort with
    `settings.fanout_max_inflight`. Both arms run the same code with only the override's
    direction differing, which is what isolates the asymmetry.

    Pinning current behavior, not asserting an ideal: the overrides are deliberately
    in-memory (an incident knob, not durable state). This test exists so that stays a
    decision rather than a surprise — the whole design rests on these semantics.
    """
    from types import SimpleNamespace

    from qiita_control_plane import dispatch as dispatch_mod

    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 12)
        cohort = shard_cohort(ref)
        default = 8

        set_override(cohort, override, default=default)
        await top_up_dispatch(
            postgres_pool, cohort, max_inflight=override, dispatch_cb=lambda _idx: None
        )
        before = await _running_count(postgres_pool, ref)
        assert before == min(override, 12)

        # --- the restart ---
        fanout_dispatch._OVERRIDES.clear()
        monkeypatch.setattr(dispatch_mod, "schedule_dispatch", lambda *_a, **_kw: None)

        app = SimpleNamespace(
            state=SimpleNamespace(
                pool=postgres_pool,
                compute_backend_client=object(),
                settings=SimpleNamespace(
                    fanout_max_inflight=default, data_plane_url="grpc://unused"
                ),
                running_dispatches=set(),
                reconcile_resume_task=None,
                data_plane_gate=opened_data_plane_gate(),
            )
        )
        await dispatch_mod.reconcile_inflight_tickets(app)
        await app.state.reconcile_resume_task

        assert await _running_count(postgres_pool, ref) == after_restart
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_top_up_releases_only_up_to_cap(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        dispatched: list[int] = []
        released = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=dispatched.append
        )
        # Exactly the cap, lowest work_ticket_idx first; each dispatched once.
        assert released == idxs[:2]
        assert dispatched == released
        # The 2 released are no longer held; the other 3 stay held.
        assert await _held_count(postgres_pool, ref) == 3
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_top_up_refills_as_running_drains(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        # First pump: cap 2 → release 2 (running becomes 2, no slots left).
        first = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert first == idxs[:2]
        assert (
            await top_up_dispatch(
                postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
            )
            == []
        )  # still 2 running, 0 free slots

        # One released ticket completes → a slot frees → next pump releases 1.
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state='completed' WHERE work_ticket_idx=$1", first[0]
        )
        refilled = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert refilled == [idxs[2]]
        assert await _held_count(postgres_pool, ref) == 2  # idxs[3], idxs[4] still held
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_a_child_cancelled_before_its_dispatch_claims_it_still_pumps_its_cohort(
    postgres_pool, monkeypatch, tmp_path
):
    """The cancelled child's dispatch loses the claim, and its cohort's pump still runs:
    the child was its cohort's last in flight, so nothing else would release B."""
    from types import SimpleNamespace

    from qiita_control_plane import dispatch as dispatch_mod

    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        a, b = await _insert_held_shard_tickets(postgres_pool, sc, 2)
        cohort = shard_cohort(ref)
        assert await top_up_dispatch(
            postgres_pool, cohort, max_inflight=1, dispatch_cb=lambda _idx: None
        ) == [a]
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state"
            " WHERE work_ticket_idx = $1",
            a,
            WorkTicketState.CANCELLED.value,
        )
        dispatched: list[int] = []
        monkeypatch.setattr(
            dispatch_mod, "schedule_dispatch", lambda _app, idx, **_kw: dispatched.append(idx)
        )
        app = SimpleNamespace(
            state=SimpleNamespace(
                pool=postgres_pool,
                compute_backend_client=object(),
                settings=SimpleNamespace(
                    path_scratch_ticket=tmp_path / "ticket",
                    path_scratch_staging=tmp_path / "staging",
                    flight_signing_key=b"\x00" * 32,
                    data_plane_url="grpc://unused:0",
                    default_adapter_reference_idx=None,
                    fanout_max_inflight=1,
                ),
            )
        )

        await dispatch_mod._run_and_log(app, a)

        assert dispatched == [b]
        assert await _held_count(postgres_pool, ref) == 0
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_top_up_fail_stops_on_a_failed_ticket(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        # One child failed (released, ran, failed). failure_* set to satisfy the
        # work_ticket_failure_consistent CHECK; submission stage needs no step name.
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state='failed', dispatch_held=false,"
            " failure_type='permanent', failure_stage='submission', failure_reason='boom'"
            " WHERE work_ticket_idx=$1",
            idxs[0],
        )
        dispatched: list[int] = []
        released = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=8, dispatch_cb=dispatched.append
        )
        # Fail-stop: nothing released despite free slots; the 4 stay held.
        assert released == []
        assert dispatched == []
        assert await _held_count(postgres_pool, ref) == 4
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_a_failing_dispatch_does_not_abandon_the_rest_of_the_batch(postgres_pool, caplog):
    """The release is committed before dispatch, so a mid-batch raise is unrecoverable.

    A ticket that is released but never dispatched is no longer `dispatch_held`, so
    no pump will pick it up again, yet it still counts as `running` and looks healthy.
    The remaining tickets must still be dispatched, and the casualty must be named so
    an operator can `POST /work-ticket/{idx}/run` it.
    """
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        dispatched: list[int] = []

        def flaky(idx: int) -> None:
            if idx == idxs[1]:
                raise RuntimeError("event loop is shutting down")
            dispatched.append(idx)

        with caplog.at_level(logging.ERROR):
            released = await top_up_dispatch(
                postgres_pool, shard_cohort(ref), max_inflight=5, dispatch_cb=flaky
            )
        assert released == idxs
        # Everything except the casualty still went out.
        assert dispatched == [i for i in idxs if i != idxs[1]]
        assert str(idxs[1]) in caplog.text
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_fail_stop_is_logged_at_warning(postgres_pool, caplog):
    """A frozen fan-out is operator-actionable, so it must clear a WARNING bar.

    At INFO it is indistinguishable from "no free slots" — which is what made the
    stalled alignment take an afternoon to diagnose.
    """
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 3)
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state='failed', dispatch_held=false,"
            " failure_type='permanent', failure_stage='submission', failure_reason='boom'"
            " WHERE work_ticket_idx=$1",
            idxs[0],
        )
        with caplog.at_level(logging.WARNING):
            await top_up_dispatch(
                postgres_pool, shard_cohort(ref), max_inflight=8, dispatch_cb=lambda _idx: None
            )
        assert "fail-stop" in caplog.text
        assert shard_cohort(ref).label in caplog.text
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_override_raises_the_cap_above_the_caller_default(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        set_override(shard_cohort(ref), 4)
        released = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        # The override wins over the caller's global default, not the other way round.
        assert released == idxs[:4]
        assert await _held_count(postgres_pool, ref) == 1
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_override_raised_mid_fanout_releases_past_the_original_cap(postgres_pool):
    """The headline case: retune a fan-out already sitting at its cap, no restart."""
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        first = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert first == idxs[:2]  # at the caller's default cap, nothing more would release

        set_override(shard_cohort(ref), 4)
        # Same caller default as before — only the override changed.
        released = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert released == idxs[2:4]
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_override_below_running_releases_nothing_and_kills_nothing(postgres_pool):
    """Lowering the cap drains; it never recalls work already in flight."""
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 5)
        first = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=4, dispatch_cb=lambda _idx: None
        )
        assert len(first) == 4

        set_override(shard_cohort(ref), 2)
        assert (
            await top_up_dispatch(
                postgres_pool, shard_cohort(ref), max_inflight=4, dispatch_cb=lambda _idx: None
            )
            == []
        )
        # The 4 already released stay released and non-terminal — drain, not kill.
        still_running = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket"
            " WHERE reference_idx = $1 AND shard_id IS NOT NULL AND NOT dispatch_held"
            "   AND state IN ('pending', 'queued', 'processing')",
            ref,
        )
        assert still_running == 4
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_cleared_override_reverts_to_the_caller_default(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        set_override(shard_cohort(ref), 4)
        clear_override(shard_cohort(ref))
        released = await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert released == idxs[:2]
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_override_does_not_leak_across_cohorts(postgres_pool):
    sc_a = await _scaffold(postgres_pool)
    sc_b = await _scaffold(postgres_pool)
    ref_a, ref_b = sc_a["reference_idx"], sc_b["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc_a, 5)
        idxs_b = await _insert_held_shard_tickets(postgres_pool, sc_b, 5)
        set_override(shard_cohort(ref_a), 4)
        released_b = await top_up_dispatch(
            postgres_pool, shard_cohort(ref_b), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        assert released_b == idxs_b[:2]
    finally:
        await _cleanup(postgres_pool, ref_a)
        await _cleanup(postgres_pool, ref_b)


@pytest.mark.db
async def test_held_cohorts_includes_a_shard_cohort_with_held_tickets(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 3)
        cohorts = await held_cohorts(postgres_pool)
        assert shard_cohort(ref).label in {c.label for c in cohorts}
        # After releasing all of them, the cohort drops out of held_cohorts.
        await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=100, dispatch_cb=lambda _idx: None
        )
        cohorts_after = await held_cohorts(postgres_pool)
        assert shard_cohort(ref).label not in {c.label for c in cohorts_after}
    finally:
        await _cleanup(postgres_pool, ref)


# ---------------------------------------------------------------------------
# cohort_status / active_cohorts — the operator-facing read side (DB)
# ---------------------------------------------------------------------------


@pytest.mark.db
async def test_cohort_status_counts_held_running_and_failed(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        idxs = await _insert_held_shard_tickets(postgres_pool, sc, 5)
        await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=2, dispatch_cb=lambda _idx: None
        )
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state='failed',"
            " failure_type='permanent', failure_stage='submission', failure_reason='boom'"
            " WHERE work_ticket_idx=$1",
            idxs[0],
        )
        status = await cohort_status(postgres_pool, shard_cohort(ref), max_inflight=8)
        assert (status.held, status.running, status.failed) == (3, 1, 1)
        assert status.fail_stopped is True
        assert (status.kind, status.key) == ("shard", ref)
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_cohort_status_is_not_fail_stopped_without_a_failed_child(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 3)
        status = await cohort_status(postgres_pool, shard_cohort(ref), max_inflight=8)
        assert (status.held, status.running, status.failed) == (3, 0, 0)
        assert status.fail_stopped is False
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_cohort_status_reports_the_effective_cap_and_its_source(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 3)
        default = await cohort_status(postgres_pool, shard_cohort(ref), max_inflight=8)
        assert (default.max_inflight, default.override) == (8, None)

        set_override(shard_cohort(ref), 16)
        overridden = await cohort_status(postgres_pool, shard_cohort(ref), max_inflight=8)
        # `max_inflight` is what the pump will actually use; `override` says why.
        assert (overridden.max_inflight, overridden.override) == (16, 16)
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_active_cohorts_includes_a_fully_released_cohort(postgres_pool):
    """The difference from `held_cohorts`: a cohort with nothing held but work still
    running is invisible to reconcile and must still be visible to an operator."""
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 3)
        await top_up_dispatch(
            postgres_pool, shard_cohort(ref), max_inflight=100, dispatch_cb=lambda _idx: None
        )
        assert shard_cohort(ref).label not in {c.label for c in await held_cohorts(postgres_pool)}
        assert shard_cohort(ref).label in {c.label for c in await active_cohorts(postgres_pool)}
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_active_cohorts_excludes_a_finished_cohort(postgres_pool):
    sc = await _scaffold(postgres_pool)
    ref = sc["reference_idx"]
    try:
        await _insert_held_shard_tickets(postgres_pool, sc, 3)
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state='completed', dispatch_held=false"
            " WHERE reference_idx=$1",
            ref,
        )
        assert shard_cohort(ref).label not in {c.label for c in await active_cohorts(postgres_pool)}
    finally:
        await _cleanup(postgres_pool, ref)


@pytest.mark.db
async def test_active_cohorts_covers_both_block_kinds(postgres_pool):
    """All three kinds must be enumerable, not just the shard one the other tests use."""
    sc = await _seed_block_cohort_scaffold(postgres_pool)
    async with postgres_pool.acquire() as conn:
        alignment = await mint_alignment_definition(
            conn,
            params={
                "reference_idx": 1,
                "aligner": "minimap2",
                "mask_idx": sc["mask_idx"],
                "shard_ids": [0],
            },
            principal_idx=sc["principal_idx"],
        )
    alignment_idx = alignment["alignment_idx"]
    try:
        await _insert_block_ticket(
            postgres_pool, sc, action_id=BLOCK_MASK_ACTION_ID, state="pending", dispatch_held=True
        )
        await _insert_block_ticket(
            postgres_pool,
            sc,
            action_id=ALIGN_ACTION_ID,
            state="processing",
            dispatch_held=False,
            alignment_idx=alignment_idx,
        )
        labels = {c.label for c in await active_cohorts(postgres_pool)}
        assert read_mask_block_cohort(sc["mask_idx"]).label in labels
        assert align_block_cohort(alignment_idx).label in labels
    finally:
        await _teardown_block_cohort_scaffold(postgres_pool, sc)
        await postgres_pool.execute(
            "DELETE FROM qiita.alignment_definition WHERE alignment_idx = $1", alignment_idx
        )


# ---------------------------------------------------------------------------
# Detached align tickets must not contaminate the read-mask cohort (DB)
# ---------------------------------------------------------------------------


async def _seed_block_cohort_scaffold(postgres_pool):
    """A mask_definition plus the two real block action rows, for tickets that
    exercise the read-mask-vs-align block discriminator."""
    suffix = secrets.token_hex(4)
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    async with postgres_pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="host_filter",
            filter_version="1.0.0",
            params={"workflow": "host_filter", "version": "1.0.0", "s": suffix},
            principal_idx=principal_idx,
        )
    created_actions = {
        action_id: await seed_action_if_absent(postgres_pool, action_id=action_id, version=version)
        for action_id, version in _BLOCK_ACTION_VERSIONS.items()
    }
    return {
        "principal_idx": principal_idx,
        "mask_idx": mask["mask_idx"],
        "created_actions": created_actions,
    }


async def _teardown_block_cohort_scaffold(postgres_pool, sc):
    """FK-reverse: tickets (blocks cascade), the mask, then any action row this
    scaffold created."""
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE mask_idx = $1", sc["mask_idx"])
    await postgres_pool.execute(
        "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", sc["mask_idx"]
    )
    for action_id, created in sc["created_actions"].items():
        await delete_action_if_created(
            postgres_pool,
            action_id=action_id,
            version=_BLOCK_ACTION_VERSIONS[action_id],
            created=created,
        )


async def _insert_block_ticket(
    postgres_pool, sc, *, action_id, state, dispatch_held, alignment_idx=None
):
    """One block + its ticket, in the given lifecycle state. Returns the ticket idx.

    The failure columns travel together with `state = 'failed'`
    (`work_ticket_failure_consistent`), so a failed ticket is given a plausible set
    rather than NULLs the CHECK would reject.
    """
    async with postgres_pool.acquire() as conn, conn.transaction():
        block_idx = await create_block(conn)
    failed = state == "failed"
    return await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  block_idx, mask_idx, alignment_idx, state, dispatch_held,"
        "  failure_type, failure_stage, failure_step_name, failure_reason"
        ") VALUES ($1, $12, $2, 'block', $3, $4, $5, $6::qiita.work_ticket_state, $7,"
        "          $8::qiita.failure_type, $9::qiita.work_ticket_failure_stage, $10, $11)"
        " RETURNING work_ticket_idx",
        action_id,
        sc["principal_idx"],
        block_idx,
        sc["mask_idx"],
        alignment_idx,
        state,
        dispatch_held,
        "permanent" if failed else None,
        # step_run is paired with a non-NULL failure_step_name
        # (work_ticket_failure_step_name_consistent).
        "step_run" if failed else None,
        "align_sharded" if failed else None,
        "step timed out at the action walltime ceiling" if failed else None,
        _BLOCK_ACTION_VERSIONS[action_id],
    )


@pytest.mark.db
async def test_detached_align_ticket_does_not_fail_stop_the_read_mask_cohort(postgres_pool):
    """A failed, detached align block must not halt read-mask fan-out for its mask.

    Deleting an alignment_definition row NULLs `work_ticket.alignment_idx` but leaves
    mask_idx and block_idx, so a discriminator of `alignment_idx IS NULL` sweeps the
    leftover into `read_mask_block_cohort(mask_idx)`. Since the pump fail-stops a cohort
    containing any `failed` child, a timed-out align plan would then permanently stop
    every future block-mask fan-out under that mask — a fleet-wide config hash, so any
    pool masked the same way. Discriminating by action_id keeps the cohorts disjoint.
    """
    sc = await _seed_block_cohort_scaffold(postgres_pool)
    mask_idx = sc["mask_idx"]
    try:
        # A timed-out align block whose alignment_definition row was deleted.
        await _insert_block_ticket(
            postgres_pool, sc, action_id=ALIGN_ACTION_ID, state="failed", dispatch_held=False
        )
        # A fresh block-mask fan-out under the same mask_idx.
        held = await _insert_block_ticket(
            postgres_pool,
            sc,
            action_id=BLOCK_MASK_ACTION_ID,
            state="pending",
            dispatch_held=True,
        )
        dispatched: list[int] = []
        released = await top_up_dispatch(
            postgres_pool,
            read_mask_block_cohort(mask_idx),
            max_inflight=8,
            dispatch_cb=dispatched.append,
        )
        assert released == [held]
        assert dispatched == [held]
    finally:
        await _teardown_block_cohort_scaffold(postgres_pool, sc)


@pytest.mark.db
async def test_held_cohorts_does_not_report_a_detached_align_ticket_as_a_read_mask_cohort(
    postgres_pool,
):
    """The startup re-pump must not resurrect detached align tickets as mask blocks.

    `held_cohorts` feeds `reconcile_inflight_tickets`, so a held, detached align ticket
    misread as a read-mask block would be released and dispatched on the next CP
    restart — re-running the align action on a block whose plan was abandoned.
    """
    sc = await _seed_block_cohort_scaffold(postgres_pool)
    mask_idx = sc["mask_idx"]
    try:
        await _insert_block_ticket(
            postgres_pool, sc, action_id=ALIGN_ACTION_ID, state="pending", dispatch_held=True
        )
        labels = {c.label for c in await held_cohorts(postgres_pool)}
        assert read_mask_block_cohort(mask_idx).label not in labels
    finally:
        await _teardown_block_cohort_scaffold(postgres_pool, sc)

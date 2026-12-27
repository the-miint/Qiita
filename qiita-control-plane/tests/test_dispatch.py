"""Unit tests for qiita_control_plane.dispatch.

Covers the asyncio-task lifecycle pieces (`schedule_dispatch`,
`drain_running_dispatches`, `build_compute_backend_client`) without
requiring a live DB. The DB-bound piece (`reconcile_inflight_tickets`)
is exercised by the route tests in tests/routes/test_work_ticket.py.
"""

from __future__ import annotations

import asyncio
import logging
import time
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import pytest
from qiita_common.models import DEFAULT_DISPATCH_MAX_INFLIGHT, DISPATCH_MAX_INFLIGHT_CHOICES

from qiita_control_plane.db import PRODUCTION_POOL_FLOOR
from qiita_control_plane.dispatch import (
    build_compute_backend_client,
    build_dispatch_semaphore,
    dispatch_cap_fits_pool,
    dispatch_max_inflight_ceiling,
    drain_running_dispatches,
    production_pool_max_size,
    reconcile_inflight_tickets,
    schedule_dispatch,
)
from qiita_control_plane.ena_import.batch import _STUDY_CONCURRENCY
from qiita_control_plane.fanout_dispatch import DEFAULT_FANOUT_MAX_INFLIGHT, shard_cohort
from qiita_control_plane.pages.reference_name import REFERENCE_LOOKUP_CONCURRENCY
from qiita_control_plane.testing.dispatch import opened_data_plane_gate


def _async_return(value):
    """An async stub returning `value`, for monkeypatching awaited collaborators."""

    async def _stub(*_args, **_kwargs):
        return value

    return _stub


def _fake_app(
    *, compute_backend_client=object(), pool=object(), gate: asyncio.Event | None = None
) -> SimpleNamespace:
    """Build the minimum app.state surface schedule_dispatch reads. The
    dispatcher only touches `app.state.compute_backend_client`,
    `app.state.running_dispatches`, `app.state.dispatch_semaphore`,
    `app.state.data_plane_gate` (open unless `gate` is given), `app.state.pool`,
    and `app.state.settings`. Real values are not exercised — `_run_and_log` is
    monkeypatched in each test."""
    state = SimpleNamespace(
        data_plane_gate=opened_data_plane_gate() if gate is None else gate,
        compute_backend_client=compute_backend_client,
        running_dispatches=set(),
        reconcile_resume_task=None,
        dispatch_semaphore=build_dispatch_semaphore(),
        pool=pool,
        settings=SimpleNamespace(
            flight_signing_key=b"x" * 32,
            data_plane_url="grpc://unused",
            fanout_max_inflight=8,
            default_adapter_reference_idx=None,
            # _run_and_log reads both before dispatching to run_workflow.
            # Real Paths keep the defensive None-check happy without
            # making the test reach any filesystem operation (run_workflow
            # is monkeypatched in every test that actually dispatches).
            path_scratch_ticket=Path("/tmp/qiita-test-scratch-unused/ticket"),
            path_scratch_staging=Path("/tmp/qiita-test-scratch-unused/staging"),
        ),
    )
    return SimpleNamespace(state=state)


def test_build_compute_backend_client_returns_none_when_url_unset():
    assert build_compute_backend_client(base_url=None, token_path="/dev/null") is None


def test_schedule_dispatch_raises_when_client_unconfigured():
    app = _fake_app(compute_backend_client=None)
    with pytest.raises(RuntimeError, match="compute_backend_client is not configured"):
        schedule_dispatch(app, work_ticket_idx=42)


def test_schedule_dispatch_reads_the_semaphore_before_creating_a_task():
    """Unwired lifespan state must fail here — naming the missing wiring, not
    with a bare AttributeError — and must not orphan a background task."""
    app = SimpleNamespace(
        state=SimpleNamespace(compute_backend_client=object(), running_dispatches=set())
    )
    with pytest.raises(RuntimeError, match="dispatch_semaphore is not wired"):
        schedule_dispatch(app, work_ticket_idx=1)
    assert app.state.running_dispatches == set()


@pytest.mark.parametrize("cap", DISPATCH_MAX_INFLIGHT_CHOICES)
def test_every_allowed_cap_stays_well_below_the_pool_it_sizes(cap):
    """Well below means at most half of the pool main.py builds for that boot cap.
    Dispatch, the ENA study gate and the pages' reference lookups also draw on that
    one pool with no joint accounting anywhere else, so their sum is pinned here too.
    Spelled out rather than through `dispatch_cap_fits_pool`, so a change to that
    predicate cannot loosen the check it is checked by."""
    pool_max_size = production_pool_max_size(cap)
    assert pool_max_size >= PRODUCTION_POOL_FLOOR
    assert cap * 2 <= pool_max_size
    assert cap + _STUDY_CONCURRENCY + REFERENCE_LOOKUP_CONCURRENCY <= pool_max_size
    assert dispatch_cap_fits_pool(cap, pool_max_size)


def test_pool_sizes_for_the_allowed_caps():
    """The pool size each allowed value builds; a change to the formula or the set
    changes them and fails here."""
    assert {c: production_pool_max_size(c) for c in DISPATCH_MAX_INFLIGHT_CHOICES} == {
        8: 25,
        12: 25,
        16: 32,
        24: 48,
    }


def test_dispatch_cap_fits_pool_leaves_room_for_both_other_bounds():
    """A cap of 1 is under half of any pool here, so only the room for the ENA study
    gate and the pages' reference lookups decides."""
    room = 1 + _STUDY_CONCURRENCY + REFERENCE_LOOKUP_CONCURRENCY
    assert dispatch_cap_fits_pool(1, room)
    assert not dispatch_cap_fits_pool(1, room - 1)


def test_dispatch_cap_fits_pool_rejects_a_cap_over_half_the_pool():
    assert dispatch_cap_fits_pool(12, 25)
    assert not dispatch_cap_fits_pool(13, 25)
    assert not dispatch_cap_fits_pool(16, 25)


@pytest.mark.parametrize(
    ("boot", "settable"),
    [(8, 12), (12, 12), (16, 16), (24, 24)],
)
def test_unset_ceiling_is_what_the_boot_pool_carries(boot, settable):
    """With DISPATCH_MAX_INFLIGHT_CEILING unset, the pool is sized from the boot cap
    and an override can go only as high as that pool allows: booted at 8 or 12
    (pool 25) the most is 12."""
    assert dispatch_max_inflight_ceiling(boot, None) == settable
    assert production_pool_max_size(dispatch_max_inflight_ceiling(boot, None)) == (
        production_pool_max_size(boot)
    )


@pytest.mark.parametrize(("boot", "ceiling"), [(8, 8), (8, 24), (12, 16), (12, 24)])
def test_a_set_ceiling_is_the_most_an_override_reaches(boot, ceiling):
    """A set ceiling is the limit, below what the pool would carry included (8 with a
    pool of 25), and the semaphore refuses one step above it."""
    assert dispatch_max_inflight_ceiling(boot, ceiling) == ceiling
    sem = build_dispatch_semaphore(boot, ceiling)
    assert (sem.default, sem.ceiling) == (boot, ceiling)
    sem.set_override(ceiling)
    above = [c for c in DISPATCH_MAX_INFLIGHT_CHOICES if c > ceiling]
    if above:
        with pytest.raises(ValueError, match="DISPATCH_MAX_INFLIGHT_CEILING"):
            sem.set_override(above[0])


def test_pool_is_sized_from_the_ceiling_not_the_boot_cap():
    """Booted at 12 with a ceiling of 24, the pool is the one a cap of 24 needs."""
    assert production_pool_max_size(dispatch_max_inflight_ceiling(12, 24)) == 48
    assert dispatch_cap_fits_pool(
        24, production_pool_max_size(dispatch_max_inflight_ceiling(12, 24))
    )


def test_default_dispatch_cap_is_an_allowed_value():
    assert DEFAULT_DISPATCH_MAX_INFLIGHT in DISPATCH_MAX_INFLIGHT_CHOICES


def test_dispatch_concurrency_reaches_one_cohort_at_its_default_cap():
    """A fan-out cohort at FANOUT_MAX_INFLIGHT's default must be schedulable on
    its own at any dispatch cap: the process-wide cap shares its slots with every
    other dispatch, so a cap below the per-cohort default would silently clamp the
    knob its own docs tell operators to raise."""
    assert DEFAULT_FANOUT_MAX_INFLIGHT <= min(DISPATCH_MAX_INFLIGHT_CHOICES)


@pytest.mark.asyncio
async def test_schedule_dispatch_registers_and_removes_task(monkeypatch):
    """The task should land in app.state.running_dispatches at create
    time and be removed once it completes."""
    app = _fake_app()
    started = asyncio.Event()
    finish = asyncio.Event()

    async def _fake_run(_app, ticket_idx, **_kwargs):
        started.set()
        await finish.wait()

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)

    task = schedule_dispatch(app, work_ticket_idx=7)
    assert task in app.state.running_dispatches
    await started.wait()
    assert task in app.state.running_dispatches  # still running

    finish.set()
    await task
    # done-callback runs synchronously *after* task completion; let the
    # event loop turn so the discard fires before we assert.
    await asyncio.sleep(0)
    assert task not in app.state.running_dispatches


class _RecordingPool:
    """Records the transient_reason writes a gated dispatch makes."""

    def __init__(self):
        self.writes: list[tuple] = []

    async def execute(self, sql, *args):
        self.writes.append(("SET transient_reason = $2" in sql, args))


def test_schedule_dispatch_refuses_an_app_with_no_data_plane_gate():
    app = _fake_app()
    del app.state.data_plane_gate
    with pytest.raises(RuntimeError, match="data_plane_gate is not wired"):
        schedule_dispatch(app, work_ticket_idx=1)


async def test_a_dispatch_waits_on_a_closed_gate_without_holding_a_slot(monkeypatch):
    """Until the gate opens the run does not start, the dispatch slot stays free,
    and the ticket's transient_reason says why; it is cleared when the gate opens."""
    from qiita_control_plane import dispatch as dispatch_mod

    pool = _RecordingPool()
    gate = asyncio.Event()
    app = _fake_app(pool=pool, gate=gate)
    app.state.dispatch_semaphore = asyncio.Semaphore(1)
    ran: list[int] = []

    async def _fake_run(_app, idx, **_kwargs):
        ran.append(idx)

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)

    task = schedule_dispatch(app, work_ticket_idx=7)
    await asyncio.sleep(0.01)
    assert ran == []
    assert not app.state.dispatch_semaphore.locked()
    assert pool.writes == [(True, (7, dispatch_mod.DATA_PLANE_GATE_REASON))]

    gate.set()
    await task
    assert ran == [7]
    assert pool.writes[1:] == [(False, (7,))]


class _FailingPool:
    """A pool whose every write fails as a dropped connection does."""

    def __init__(self):
        self.attempts = 0

    async def execute(self, sql, *args):
        self.attempts += 1
        raise asyncpg.ConnectionDoesNotExistError("connection was closed")


async def test_a_dispatch_runs_when_the_gate_cannot_write_its_reason(monkeypatch, caplog):
    """Both gate writes fail past their retries; the dispatch still runs once the gate
    opens, rather than its task ending with the ticket `pending`."""
    from qiita_control_plane import runner as runner_pkg

    monkeypatch.setattr(runner_pkg, "_RUNNER_DB_BACKOFF_SECONDS", 0)
    pool = _FailingPool()
    gate = asyncio.Event()
    app = _fake_app(pool=pool, gate=gate)
    ran: list[int] = []

    async def _fake_run(_app, idx, **_kwargs):
        ran.append(idx)

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)

    task = schedule_dispatch(app, work_ticket_idx=7)
    await asyncio.sleep(0.01)
    assert ran == []
    gate.set()
    await task

    assert ran == [7]
    assert pool.attempts == 2 * runner_pkg._RUNNER_DB_MAX_ATTEMPTS
    assert "could not record its data plane wait reason" in caplog.text
    assert "could not clear its data plane wait reason" in caplog.text


async def test_a_dispatch_through_an_open_gate_writes_nothing(monkeypatch):
    """`pool=object()` has no `execute`: any gate bookkeeping would raise."""
    app = _fake_app()
    ran: list[int] = []

    async def _fake_run(_app, idx, **_kwargs):
        ran.append(idx)

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)
    await schedule_dispatch(app, work_ticket_idx=3)
    assert ran == [3]


async def test_open_data_plane_gate_opens_once_the_data_plane_is_serving(monkeypatch):
    from qiita_control_plane import dispatch as dispatch_mod

    serving = asyncio.Event()

    async def _wait(_url):
        await serving.wait()

    monkeypatch.setattr(dispatch_mod, "wait_for_data_plane", _wait)
    app = _fake_app(gate=asyncio.Event())
    opener = asyncio.create_task(dispatch_mod.open_data_plane_gate(app))
    await asyncio.sleep(0.01)
    assert not app.state.data_plane_gate.is_set()

    serving.set()
    await opener
    assert app.state.data_plane_gate.is_set()


@pytest.mark.asyncio
async def test_schedule_dispatch_detaches_from_a_surrounding_step_scope(monkeypatch):
    """A ticket dispatched from inside a step's scope (plan-shards fans out children
    through `dispatch_cb` → here) is its own unit of work: `_bounded_run` wraps the run
    in `no_step_scope`, so the child's `summarize()` does not land on the dispatching
    step. `create_task` copies the scope, so without the wrap it would."""
    from qiita_common.step_log import step_scope, summarize

    app = _fake_app()
    done = asyncio.Event()

    async def _fake_run(_app, ticket_idx, **_kwargs):
        # Without the detach this lands on the parent scope copied into the task.
        summarize(child_count=1)
        done.set()

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)

    with step_scope("plan-shards") as parent:
        task = schedule_dispatch(app, work_ticket_idx=11)
        await asyncio.wait_for(done.wait(), timeout=5)
    await task
    assert parent.summary == {}


@pytest.mark.asyncio
async def test_a_dispatch_queued_behind_the_cap_logs_the_wait(monkeypatch, caplog):
    """A dispatch waiting for a slot must be visible in the log: no runner has
    started it yet, so it carries no `transient_reason` and no `dispatch_held`,
    and the queue line is the only thing telling it apart from a dead one."""
    app = _fake_app()
    semaphore = app.state.dispatch_semaphore
    for _ in range(semaphore.limit):
        await semaphore.acquire()

    started = asyncio.Event()
    finish = asyncio.Event()

    async def _fake_run(_app, ticket_idx, **_kwargs):
        started.set()
        await finish.wait()

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _fake_run)

    def _logged(fragment: str) -> bool:
        return any(fragment in record.getMessage() for record in caplog.records)

    with caplog.at_level(logging.INFO, logger="qiita_control_plane.dispatch"):
        task = schedule_dispatch(app, work_ticket_idx=8)
        try:
            # Poll the log itself (not a fixed sleep): the task logs the queue
            # before it blocks on the acquire.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not _logged("queued behind the dispatch cap"):
                await asyncio.sleep(0.01)
            assert _logged("queued behind the dispatch cap")
        finally:
            for _ in range(semaphore.limit):
                semaphore.release()
            await asyncio.wait_for(started.wait(), timeout=5)
            finish.set()
            await asyncio.wait_for(task, timeout=5)
    assert _logged("dispatched after waiting")


@pytest.mark.asyncio
async def test_schedule_dispatch_swallows_runner_exceptions(monkeypatch, caplog):
    """`_run_and_log` is supposed to log and swallow runner exceptions
    so the asyncio Task completes cleanly. Patch `run_workflow` (the
    symbol `_run_and_log` calls) so the swallow wrapper actually runs;
    awaiting the task must not raise."""

    async def _raising_workflow(*args, **kwargs):
        raise RuntimeError("workflow blew up")

    monkeypatch.setattr("qiita_control_plane.dispatch.run_workflow", _raising_workflow)

    app = _fake_app()
    task = schedule_dispatch(app, work_ticket_idx=99)
    # _run_and_log catches the RuntimeError and logs it; the asyncio
    # task completes cleanly with no exception escaping.
    await task
    assert task.done() and not task.cancelled()
    assert task.exception() is None


@pytest.mark.asyncio
async def test_drain_running_dispatches_waits_for_completion():
    """Tasks that complete inside the timeout drain cleanly."""
    finish = asyncio.Event()

    async def _quick():
        await finish.wait()

    running: set[asyncio.Task] = set()
    task = asyncio.create_task(_quick())
    running.add(task)
    task.add_done_callback(running.discard)

    finish.set()
    await drain_running_dispatches(running, timeout_seconds=2.0)
    assert task.done()
    assert not task.cancelled()


@pytest.mark.asyncio
async def test_drain_running_dispatches_cancels_stuck_tasks():
    """A task still running past the timeout should be cancelled."""

    async def _stuck():
        await asyncio.sleep(60)

    running: set[asyncio.Task] = set()
    task = asyncio.create_task(_stuck())
    running.add(task)
    task.add_done_callback(running.discard)

    await drain_running_dispatches(running, timeout_seconds=0.05)
    # Cancellation propagates on the next event-loop turn — drain only
    # *requests* cancellation. Await with suppression so the
    # CancelledError doesn't escape this test.
    await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled()


@pytest.mark.asyncio
async def test_drain_running_dispatches_no_op_on_empty_set():
    await drain_running_dispatches(set(), timeout_seconds=1.0)


@pytest.mark.asyncio
async def test_run_and_log_swallows_runner_exception(monkeypatch, caplog):
    """`_run_and_log` is the actual wrapper that's expected to swallow
    exceptions (since the runner has already marked the ticket FAILED).
    Direct test of the helper, not through schedule_dispatch."""
    from qiita_control_plane.dispatch import _run_and_log

    async def _raise(*args, **kwargs):
        raise RuntimeError("simulated step failure")

    monkeypatch.setattr("qiita_control_plane.dispatch.run_workflow", _raise)

    app = _fake_app()
    # Should NOT raise — the wrapper logs and swallows.
    await _run_and_log(app, 17)


@pytest.mark.parametrize("owned", [True, False])
async def test_run_and_log_pumps_after_any_claim_and_submits_the_follow_on_only_when_owned(
    monkeypatch, owned
):
    """A dispatch that lost the claim (`run_workflow` returned False) still pumps the
    cohort, since the ticket may have been cancelled before any dispatch claimed it;
    the follow-on submit belongs to the dispatch that ran the ticket."""
    from qiita_control_plane import dispatch as dispatch_mod

    hooks: list[str] = []

    async def _run_workflow(*_args, **_kwargs):
        return owned

    def _hook(name):
        async def _record(_app, _idx):
            hooks.append(name)

        return _record

    monkeypatch.setattr(dispatch_mod, "run_workflow", _run_workflow)
    monkeypatch.setattr(dispatch_mod, "_pump_ticket_cohort", _hook("pump"))
    monkeypatch.setattr(dispatch_mod, "_submit_follow_on", _hook("follow-on"))

    await dispatch_mod._run_and_log(_fake_app(), 17)

    assert hooks == (["pump", "follow-on"] if owned else ["pump"])


# ---------------------------------------------------------------------------
# _pump_ticket_cohort — a pump failure must not strand the cohort silently
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pump_ticket_cohort_retries_once_after_a_transient_failure(monkeypatch):
    """A transient pump failure at the tail of a fan-out would otherwise strand it.

    The completion hook is the only thing that re-triggers a pump, so if it throws
    while the failing child was the LAST in flight, every remaining ticket stays
    held with no future terminal transition to retry it — until a CP restart.
    """
    from qiita_control_plane import dispatch as dispatch_mod

    app = _fake_app()
    monkeypatch.setattr(
        dispatch_mod, "cohort_for_work_ticket", _async_return(shard_cohort(7)), raising=True
    )
    calls: list[int] = []

    async def flaky(*_args, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("transient")
        return []

    monkeypatch.setattr(dispatch_mod, "top_up_dispatch", flaky, raising=True)
    await dispatch_mod._pump_ticket_cohort(app, 42)
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_pump_ticket_cohort_logs_error_naming_the_cohort_when_the_retry_fails(
    monkeypatch, caplog
):
    from qiita_control_plane import dispatch as dispatch_mod

    app = _fake_app()
    monkeypatch.setattr(
        dispatch_mod, "cohort_for_work_ticket", _async_return(shard_cohort(7)), raising=True
    )

    async def always_fails(*_args, **_kwargs):
        raise RuntimeError("still broken")

    monkeypatch.setattr(dispatch_mod, "top_up_dispatch", always_fails, raising=True)
    with caplog.at_level(logging.ERROR):
        await dispatch_mod._pump_ticket_cohort(app, 42)
    # Naming the cohort is the point: it is what an operator needs to re-pump.
    assert shard_cohort(7).label in caplog.text
    # Still swallowed — a pump failure must not fail the dispatch task.


@pytest.mark.asyncio
async def test_pump_ticket_cohort_is_a_no_op_for_a_non_fanout_ticket(monkeypatch):
    from qiita_control_plane import dispatch as dispatch_mod

    app = _fake_app()
    monkeypatch.setattr(dispatch_mod, "cohort_for_work_ticket", _async_return(None), raising=True)

    async def must_not_run(*_args, **_kwargs):
        raise AssertionError("top_up_dispatch called for a non-fan-out ticket")

    monkeypatch.setattr(dispatch_mod, "top_up_dispatch", must_not_run, raising=True)
    await dispatch_mod._pump_ticket_cohort(app, 42)


@pytest.fixture
def reconcile_events(monkeypatch):
    """Record the order of gate wait / schedule / top-up calls made by a reconcile.
    `release` is a closed data plane gate that records each wait on it; pass it to
    `_fake_app(gate=...)` and set it to open."""
    from qiita_control_plane import dispatch as dispatch_mod

    events: list[str] = []

    class _RecordingGate(asyncio.Event):
        async def wait(self):
            events.append("wait")
            await super().wait()
            events.append("ready")

    release = _RecordingGate()

    async def top_up(*_args, **_kwargs):
        events.append("top_up")

    monkeypatch.setattr(dispatch_mod, "top_up_dispatch", top_up)
    monkeypatch.setattr(
        dispatch_mod, "schedule_dispatch", lambda _app, idx, **_kw: events.append(f"schedule {idx}")
    )
    return SimpleNamespace(events=events, release=release)


def _stub_work(monkeypatch, *, idxs, cohorts):
    from qiita_control_plane import dispatch as dispatch_mod

    monkeypatch.setattr(
        dispatch_mod, "_inflight_ticket_versions", _async_return({i: 0 for i in idxs})
    )
    monkeypatch.setattr(dispatch_mod, "held_cohorts", _async_return(list(cohorts)))


async def _settle(app):
    await app.state.reconcile_resume_task


async def test_reconcile_schedules_nothing_before_the_data_plane_answers(
    monkeypatch, reconcile_events
):
    app = _fake_app(gate=reconcile_events.release)
    _stub_work(monkeypatch, idxs=[1, 2], cohorts=[])

    count = await reconcile_inflight_tickets(app)
    await asyncio.sleep(0.01)
    assert reconcile_events.events == ["wait"]

    reconcile_events.release.set()
    await _settle(app)
    assert reconcile_events.events == ["wait", "ready", "schedule 1", "schedule 2"]
    assert count == 2


async def test_reconcile_returns_while_the_wait_is_still_pending(monkeypatch, reconcile_events):
    app = _fake_app(gate=reconcile_events.release)
    _stub_work(monkeypatch, idxs=[1], cohorts=[])

    await asyncio.wait_for(reconcile_inflight_tickets(app), timeout=1)
    assert not app.state.reconcile_resume_task.done()
    assert not app.state.running_dispatches

    reconcile_events.release.set()
    await _settle(app)


async def test_reconcile_schedules_nothing_while_the_data_plane_stays_down(monkeypatch):
    from qiita_control_plane import dispatch as dispatch_mod
    from qiita_control_plane import health as health_module

    async def never_ok(_url, *, log_failures=True):
        return health_module.HealthStatus.UNREACHABLE

    scheduled: list[int] = []
    monkeypatch.setattr(health_module, "_probe_dp", never_ok)
    monkeypatch.setattr(health_module, "_DP_WAIT_INTERVAL_SECONDS", 0.001)
    monkeypatch.setattr(
        dispatch_mod, "schedule_dispatch", lambda _a, idx, **_k: scheduled.append(idx)
    )
    _stub_work(monkeypatch, idxs=[1], cohorts=[])

    app = _fake_app(gate=asyncio.Event())
    opener = asyncio.create_task(dispatch_mod.open_data_plane_gate(app))
    await reconcile_inflight_tickets(app)
    await asyncio.sleep(0.05)
    task = app.state.reconcile_resume_task
    assert not task.done()
    assert not app.state.data_plane_gate.is_set()
    assert scheduled == []

    for t in (task, opener):
        t.cancel()
    await asyncio.gather(task, opener, return_exceptions=True)
    assert scheduled == []


async def test_reconcile_never_waits_without_in_flight_work(monkeypatch, reconcile_events):
    app = _fake_app(gate=reconcile_events.release)
    _stub_work(monkeypatch, idxs=[], cohorts=[])

    assert await reconcile_inflight_tickets(app) == 0
    assert reconcile_events.events == []
    assert app.state.reconcile_resume_task is None


async def test_reconcile_waits_before_pumping_held_cohorts_with_no_tickets(
    monkeypatch, reconcile_events
):
    app = _fake_app(gate=reconcile_events.release)
    _stub_work(monkeypatch, idxs=[], cohorts=[shard_cohort(7)])

    await reconcile_inflight_tickets(app)
    await asyncio.sleep(0.01)
    assert reconcile_events.events == ["wait"]

    reconcile_events.release.set()
    await _settle(app)
    assert reconcile_events.events == ["wait", "ready", "top_up"]


async def test_reconcile_does_not_reschedule_a_ticket_when_the_retry_follows_a_partial_run(
    monkeypatch,
):
    from qiita_control_plane import dispatch as dispatch_mod

    scheduled: list[int] = []
    failed_once = False

    def flaky_schedule(_app, idx, **_kw):
        nonlocal failed_once
        if idx == 2 and not failed_once:
            failed_once = True
            raise RuntimeError("boom")
        scheduled.append(idx)

    monkeypatch.setattr(dispatch_mod, "schedule_dispatch", flaky_schedule)
    monkeypatch.setattr(dispatch_mod, "_RESUME_RETRY_BASE_SECONDS", 0)
    app = _fake_app()
    _stub_work(monkeypatch, idxs=[1, 2], cohorts=[])

    await reconcile_inflight_tickets(app)
    await asyncio.wait_for(_settle(app), timeout=1)

    assert scheduled == [1, 2]

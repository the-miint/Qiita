"""The lifespan's logging bring-up.

Without `configure_logging()` in the lifespan, the root logger has no handler and
every `_log.info` in the service falls through to Python's WARNING-only lastResort —
which is precisely the bug that shipped: the CP's entire operational narration was
invisible in production while the code that wrote it looked correct.

Two properties, neither of which any other test covers: the lifespan calls it, and the
service emits one unconditional INFO at boot. The second is what the deploy's journal
check matches, and it has to be unconditional — every other `.info()` in either service
is work-triggered, so an idle service would narrate nothing and a journal with no app
lines could not be distinguished from a service still carrying the bug.
"""

import asyncio
import base64
import contextlib
import logging
import secrets

import pytest
from fastapi import FastAPI


class _StopAfterBoot(Exception):
    """Raised from a stubbed `get_pool` to end the lifespan once the boot narration is
    done — everything after it needs a real postgres, and none of it is under test."""


def _minimal_boot_env(monkeypatch, tmp_path):
    """Every var `Settings.from_env()` hard-requires (its `require_env` calls).

    Set here rather than in a conftest because the boot narration sits between
    from_env() and the first DB call, so these tests need from_env() to SUCCEED — a
    fail-fast on any one of these would stop the lifespan before the line under test,
    and the test would pass or fail for the wrong reason."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv(
        "FLIGHT_TICKET_SIGNING_KEY", base64.b64encode(secrets.token_bytes(32)).decode()
    )
    monkeypatch.setenv(
        "LOGIN_COOKIE_SECRET_KEY", base64.b64encode(secrets.token_bytes(32)).decode()
    )
    monkeypatch.setenv("PATH_SCRATCH", str(tmp_path))
    monkeypatch.setenv("PATH_INGEST_ROOTS", str(tmp_path))
    monkeypatch.setenv("CONTACT_EMAIL", "ops@example.com")


async def test_lifespan_configures_logging_and_narrates_boot(monkeypatch, caplog, tmp_path):
    from qiita_control_plane import main as cp_main

    _minimal_boot_env(monkeypatch, tmp_path)

    calls = []

    def _record(level=None):
        calls.append(level)
        return "INFO"

    # configure_logging is STUBBED rather than observed: the real one calls
    # basicConfig(force=True), which tears out caplog's handler and would take the
    # boot record with it — the assertion below would then fail against correct code.
    monkeypatch.setattr(cp_main, "configure_logging", _record)
    monkeypatch.setattr(cp_main, "install_authorization_scrub", lambda *a, **k: None)

    async def _no_pool(*a, **k):
        raise _StopAfterBoot

    monkeypatch.setattr(cp_main, "get_pool", _no_pool)

    app = FastAPI()
    with caplog.at_level(logging.INFO, logger="qiita_control_plane.main"):
        with pytest.raises(_StopAfterBoot):
            async with cp_main.lifespan(app):
                pass

    assert calls == [None], "the lifespan must call configure_logging() exactly once"
    messages = [r.getMessage() for r in caplog.records]
    boot = [m for m in messages if "control-plane up" in m]
    assert boot, f"expected one unconditional boot INFO; got {messages}"
    # The level is the payload: it is the only way an operator can tell a deliberately
    # quiet journal (LOG_LEVEL=WARNING) from a broken one.
    assert "log_level=INFO" in boot[0]


async def test_boot_line_carries_the_configured_logger_name(monkeypatch, caplog, tmp_path):
    """The deploy check greps `INFO <dotted.logger.name>`, which only a configured root
    logger produces — uvicorn's own `INFO:` + padding reaches the journal either way.
    Pin the record's logger name so a module move can't silently break that check."""
    from qiita_control_plane import main as cp_main

    _minimal_boot_env(monkeypatch, tmp_path)
    monkeypatch.setattr(cp_main, "configure_logging", lambda *a, **k: "INFO")
    monkeypatch.setattr(cp_main, "install_authorization_scrub", lambda *a, **k: None)

    async def _no_pool(*a, **k):
        raise _StopAfterBoot

    monkeypatch.setattr(cp_main, "get_pool", _no_pool)

    app = FastAPI()
    with caplog.at_level(logging.INFO, logger="qiita_control_plane.main"):
        with pytest.raises(_StopAfterBoot):
            async with cp_main.lifespan(app):
                pass

    boot = [r for r in caplog.records if "control-plane up" in r.getMessage()]
    assert boot and boot[0].name == "qiita_control_plane.main"


@pytest.mark.parametrize(
    ("cap", "ceiling", "pool", "logged"),
    [
        (
            "12",
            "24",
            48,
            "dispatch_max_inflight=12 dispatch_max_inflight_ceiling=24 max_settable=24"
            " pool_max_size=48",
        ),
        (
            "8",
            None,
            25,
            "dispatch_max_inflight=8 dispatch_max_inflight_ceiling=unset max_settable=12"
            " pool_max_size=25",
        ),
    ],
)
async def test_boot_sizes_the_pool_from_the_dispatch_ceiling(
    monkeypatch, caplog, tmp_path, cap, ceiling, pool, logged
):
    """A DISPATCH_MAX_INFLIGHT_CEILING of 24 over a cap of 12 builds the pool a cap of 24
    needs (48). With no ceiling the pool is sized from the cap as before, and the boot
    line says the ceiling is unset rather than printing the effective 12 under the
    variable's name."""
    from qiita_control_plane import main as cp_main

    _minimal_boot_env(monkeypatch, tmp_path)
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT", cap)
    if ceiling is None:
        monkeypatch.delenv("DISPATCH_MAX_INFLIGHT_CEILING", raising=False)
    else:
        monkeypatch.setenv("DISPATCH_MAX_INFLIGHT_CEILING", ceiling)
    monkeypatch.setattr(cp_main, "configure_logging", lambda *a, **k: "INFO")
    monkeypatch.setattr(cp_main, "install_authorization_scrub", lambda *a, **k: None)
    sizes: list[int] = []

    async def _no_pool(*a, max_size, **k):
        sizes.append(max_size)
        raise _StopAfterBoot

    monkeypatch.setattr(cp_main, "get_pool", _no_pool)

    app = FastAPI()
    with caplog.at_level(logging.INFO, logger="qiita_control_plane.main"):
        with pytest.raises(_StopAfterBoot):
            async with cp_main.lifespan(app):
                pass

    assert sizes == [pool]
    boot = [r.getMessage() for r in caplog.records if "control-plane up" in r.getMessage()]
    assert logged in boot[0]


async def _forever(*a, **k):
    await asyncio.Event().wait()


async def _noop(*a, **k):
    return None


def _stub_lifespan(monkeypatch, tmp_path, cp_main):
    """Boot the lifespan with no postgres, data plane, sweepers or reconciles, so a
    test can run it through to shutdown."""
    _minimal_boot_env(monkeypatch, tmp_path)
    monkeypatch.setattr(cp_main, "configure_logging", lambda *a, **k: "INFO")
    monkeypatch.setattr(cp_main, "install_authorization_scrub", lambda *a, **k: None)

    class _Pool:
        async def close(self):
            pass

    async def _get_pool(*a, **k):
        return _Pool()

    for name in ("run_sweeper", "run_cli_login_code_sweeper", "run_follow_on_sweeper"):
        monkeypatch.setattr(cp_main, name, _forever)
    monkeypatch.setattr(cp_main, "get_pool", _get_pool)
    monkeypatch.setattr(cp_main, "reconcile_inflight_tickets", _noop)
    monkeypatch.setattr(cp_main, "reconcile_follow_ons", _noop)
    monkeypatch.setattr(cp_main, "reconcile_inflight_batches", _noop)
    monkeypatch.setattr(cp_main, "open_data_plane_gate", _forever)


async def test_shutdown_cancels_the_reconcile_resume_task_before_the_drain(monkeypatch, tmp_path):
    """Cancelled first, the waiting resume cannot register dispatches behind the drain."""
    from qiita_control_plane import main as cp_main

    _stub_lifespan(monkeypatch, tmp_path, cp_main)

    async def _reconcile(app):
        app.state.reconcile_resume_task = asyncio.create_task(_forever())

    resume_task_state_at_drain: list[bool] = []

    async def _drain(*a, **k):
        resume_task_state_at_drain.append(app.state.reconcile_resume_task.cancelled())

    monkeypatch.setattr(cp_main, "reconcile_inflight_tickets", _reconcile)
    monkeypatch.setattr(cp_main, "drain_running_dispatches", _drain)

    app = FastAPI()
    async with cp_main.lifespan(app):
        assert not app.state.reconcile_resume_task.done()

    assert resume_task_state_at_drain == [True, True]


async def test_shutdown_drains_dispatches_and_ena_batches_concurrently(monkeypatch, tmp_path):
    """Each drain waits until both have started. Run one after the other, the first
    would wait for a second that has not begun, and the test fails."""
    from qiita_control_plane import main as cp_main

    _stub_lifespan(monkeypatch, tmp_path, cp_main)
    started: list[set] = []
    both_started = asyncio.Event()

    async def _drain(running, **k):
        started.append(running)
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=5)

    monkeypatch.setattr(cp_main, "drain_running_dispatches", _drain)

    app = FastAPI()
    async with cp_main.lifespan(app):
        pass

    assert {id(r) for r in started} == {
        id(app.state.running_dispatches),
        id(app.state.running_ena_import_batches),
    }


def test_the_drain_bound_is_under_the_units_stop_timeout():
    """`_DRAIN_TIMEOUT_SECONDS` is under the unit's `TimeoutStopSec`."""
    import re
    from pathlib import Path

    from qiita_control_plane import main as cp_main

    unit = (
        Path(__file__).resolve().parents[2] / "deploy/systemd/qiita-control-plane.service"
    ).read_text()
    (stop,) = re.findall(r"^TimeoutStopSec=(\d+)s$", unit, flags=re.MULTILINE)
    assert cp_main._DRAIN_TIMEOUT_SECONDS < int(stop)


@pytest.mark.parametrize("gate_open", [False, True])
async def test_shutdown_cancels_dispatches_only_while_the_gate_is_closed(
    monkeypatch, tmp_path, gate_open
):
    """With the gate closed every dispatch waits on it, so the drain would only spend
    its bound; with it open, the drain waits for dispatches up to that bound."""
    from qiita_control_plane import main as cp_main

    _stub_lifespan(monkeypatch, tmp_path, cp_main)

    async def _open_gate(app):
        if gate_open:
            app.state.data_plane_gate.set()
        await _forever()

    cancelling_at_drain: list[int] = []

    async def _drain(running, **k):
        cancelling_at_drain.extend(t.cancelling() for t in running)

    monkeypatch.setattr(cp_main, "open_data_plane_gate", _open_gate)
    monkeypatch.setattr(cp_main, "drain_running_dispatches", _drain)

    app = FastAPI()
    async with cp_main.lifespan(app):
        await asyncio.sleep(0)
        dispatch = asyncio.create_task(_forever())
        app.state.running_dispatches.add(dispatch)

    assert cancelling_at_drain == [0 if gate_open else 1]
    dispatch.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await dispatch


async def test_lifespan_loads_the_email_templates(monkeypatch, tmp_path):
    """The boot loads every email template (`notify.load_email_templates`), so one that
    does not parse keeps the control plane down instead of failing a later digest."""
    from qiita_control_plane import main as cp_main

    _stub_lifespan(monkeypatch, tmp_path, cp_main)
    calls: list[None] = []

    def _load():
        calls.append(None)
        raise _StopAfterBoot

    monkeypatch.setattr(cp_main, "load_email_templates", _load)
    with pytest.raises(_StopAfterBoot):
        async with cp_main.lifespan(FastAPI()):
            pass
    assert calls == [None]

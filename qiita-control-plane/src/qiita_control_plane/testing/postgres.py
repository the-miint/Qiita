"""Postgres fixtures and helpers for control-plane tests.

The connection string can be overridden with QIITA_TEST_POSTGRES_URL.
Migrations are run once per session via dbmate against the directory
provided by the consumer's `migrations_dir` fixture — the consumer is
responsible for declaring that fixture (each conftest.py walks the
filesystem from its own location, which works regardless of how this
package is installed).
"""

import asyncio
import contextlib
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse, urlunparse

import asyncpg
import pytest
import pytest_asyncio

from qiita_control_plane.auth.token import LAST_USED_AT_UPDATE
from qiita_control_plane.deps import TxConnFactory, get_snapshot_conn_factory

# Pin sslmode=disable on every connection: the test postgres container has
# SSL off, and on environments that inherit `PGSSLMODE=require` from the
# surrounding shell (e.g. GitHub Actions ubuntu-latest's pre-installed
# PostgreSQL setup) the dbmate, asyncpg, and DuckLake postgres clients would
# otherwise fail with "SSL is not enabled on the server". CI override values
# (QIITA_TEST_POSTGRES_URL) must include it too.
POSTGRES_URL_DEFAULT = "postgresql://qiita:qiita@localhost:5433/qiita_test?sslmode=disable"

# Deliberately far below db.PRODUCTION_POOL_FLOOR: a test bug that saturates
# the pool must surface as a fast, obvious connection-exhaustion failure, not a
# slow accidental pass because the fixture happened to have production's headroom.
POSTGRES_POOL_MAX_SIZE = 5


def resolve_postgres_url() -> str:
    """Return the test database URL, honoring QIITA_TEST_POSTGRES_URL."""
    return os.environ.get("QIITA_TEST_POSTGRES_URL", POSTGRES_URL_DEFAULT)


def _run_on_fresh_loop(coro) -> None:
    """Run `coro` on its own short-lived event loop.

    The provisioning fixtures below are sync but need asyncpg; use a private
    loop so we never touch the session-scoped loop pytest-asyncio manages for
    the async fixtures/tests.
    """
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(coro)
    finally:
        loop.close()


def _worker_db_urls(base_url: str, worker: str) -> tuple[str, str, str]:
    """Derive (admin_url, worker_db_name, worker_url) from `base_url`.

    The admin URL targets the always-present `postgres` maintenance DB; both
    derived URLs keep host/port/user/password/query (sslmode) from the base.
    """
    parsed = urlparse(base_url)
    worker_db = f"{parsed.path.lstrip('/')}_{worker}"
    admin_url = urlunparse(parsed._replace(path="/postgres"))
    worker_url = urlunparse(parsed._replace(path=f"/{worker_db}"))
    return admin_url, worker_db, worker_url


def _provision_worker_database(base_url: str, worker: str) -> str:
    """Return `base_url` with a per-xdist-worker database, created fresh.

    Under `pytest -n` each worker is a separate process that would otherwise
    share the single `qiita_test` database — and the session-scoped fixtures
    (fixed-name principals in sessions.py, the dbmate migration run below) are
    idempotent across *sequential* sessions but race when N workers hit one DB
    at once. So give each worker its own database (`qiita_test_gw0`, …): the
    connection string is fully injectable, and `_run_db_migrations` /
    `postgres_pool` already derive everything from this fixture's return value,
    so the rest of the suite needs no per-worker awareness.

    DROP+CREATE (FORCE, PG13+) guarantees a clean catalog per session so a
    prior run's rows can't leak in. Requires the connecting role to have
    CREATEDB — the test `qiita` role is a superuser in both harnesses (docker
    `POSTGRES_USER` and the macOS host-postgres fixture's `WITH SUPERUSER`).
    """
    admin_url, worker_db, worker_url = _worker_db_urls(base_url, worker)

    async def _recreate() -> None:
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'DROP DATABASE IF EXISTS "{worker_db}" WITH (FORCE)')
            # TEMPLATE template0, not the default template1: no one can connect
            # to template0, so N workers running CREATE DATABASE concurrently
            # can't fail with "source database template1 is being accessed by
            # other users" (Postgres refuses to copy a template while another
            # backend is attached to it).
            await conn.execute(f'CREATE DATABASE "{worker_db}" TEMPLATE template0')
        finally:
            await conn.close()

    _run_on_fresh_loop(_recreate())
    return worker_url


def _drop_worker_database(base_url: str, worker: str) -> None:
    """Drop a per-worker database at session end.

    Drop-at-start (in `_provision_worker_database`) already reclaims a same-named
    DB from a crashed prior run; this end-of-session drop keeps a *persistent*
    host Postgres (`QIITA_USE_HOST_POSTGRES=1`) from accumulating `qiita_test_gwN`
    across clean runs at ever-larger worker counts.
    """
    admin_url, worker_db, _ = _worker_db_urls(base_url, worker)

    async def _drop() -> None:
        conn = await asyncpg.connect(admin_url)
        try:
            await conn.execute(f'DROP DATABASE IF EXISTS "{worker_db}" WITH (FORCE)')
        finally:
            await conn.close()

    _run_on_fresh_loop(_drop())


def run_migrations(postgres_url: str, migrations_dir: Path) -> None:
    """Run dbmate migrations against the test database."""
    dbmate = shutil.which("dbmate")
    if dbmate is None:
        raise RuntimeError(
            "dbmate not on PATH — run 'make test-control-plane-with-db' or 'make migrate' "
            "to auto-install"
        )

    # dbmate expects the URL with the postgres:// scheme; the sslmode=disable
    # query param flows through from POSTGRES_URL_DEFAULT.
    dbmate_url = postgres_url.replace("postgresql://", "postgres://")
    result = subprocess.run(
        [
            dbmate,
            "--url",
            dbmate_url,
            "--migrations-dir",
            str(migrations_dir),
            "--migrations-table",
            "public.schema_migrations",
            "--no-dump-schema",
            "up",
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbmate migration failed:\n{result.stderr}")


@pytest.fixture(scope="session")
def postgres_url():
    base = resolve_postgres_url()
    # `pytest-xdist` sets PYTEST_XDIST_WORKER (gw0, gw1, …) in each worker
    # process; give each its own database so parallel workers never share
    # catalog state. Unset (serial run) → the shared base DB, unchanged.
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if not worker:
        yield base
        return
    yield _provision_worker_database(base, worker)
    # Session-end cleanup runs after `postgres_pool` has closed (reverse
    # dependency order), so nothing is attached to the worker DB.
    _drop_worker_database(base, worker)


@pytest.fixture(scope="session")
def _run_db_migrations(postgres_url, migrations_dir):
    """Run migrations once per test session.

    `migrations_dir` is provided by the consumer's conftest.py."""
    run_migrations(postgres_url, migrations_dir)


@pytest_asyncio.fixture(scope="session")
async def postgres_pool(_run_db_migrations, postgres_url):
    """Session-scoped asyncpg pool connected to the test database."""
    pool = await asyncpg.create_pool(
        postgres_url, min_size=1, max_size=POSTGRES_POOL_MAX_SIZE, timeout=5
    )
    yield pool
    await pool.close()


async def until_advisory_lock_awaited(
    pool: asyncpg.Pool, *, lock_class: int, key: int, task: asyncio.Task
) -> None:
    """Return once some session in this database is waiting for the two-key advisory
    lock `(lock_class, key)`, or once `task` has ended without that happening; the
    caller then asserts on what the task did. Wrap it in `asyncio.wait_for`: a task
    that neither waits nor ends hangs here.

    `pg_locks` lists the whole server, and each xdist worker has its own database
    there with idx values that repeat, hence the database filter."""
    await _until(
        pool,
        task,
        "SELECT EXISTS (SELECT 1 FROM pg_locks"
        " WHERE locktype = 'advisory' AND NOT granted"
        "   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
        "   AND classid = $1 AND objid = $2 AND objsubid = 2)",
        lock_class,
        key,
    )


async def until_table_lock_awaited(
    pool: asyncpg.Pool, waiter: asyncpg.Connection, *, table: str, mode: str, task: asyncio.Task
) -> None:
    """Return once `waiter` is waiting to lock `table` in `mode`, spelled as
    `pg_locks` spells it (`RowExclusiveLock`), or once `task` has ended without that
    happening; the caller then asserts on what the task did. Wrap it in
    `asyncio.wait_for`: a task that neither waits nor ends hangs here."""
    await _until(
        pool,
        task,
        "SELECT EXISTS (SELECT 1 FROM pg_locks"
        " WHERE pid = $1 AND NOT granted AND locktype = 'relation'"
        "   AND relation = $2::regclass AND mode = $3)",
        waiter.get_server_pid(),
        table,
        mode,
    )


async def until_blocked_by(
    pool: asyncpg.Pool, blocker: asyncpg.Connection, task: asyncio.Task
) -> None:
    """Return once some session is waiting on a lock that `blocker` holds (a row, a
    table, any kind), or once `task` has ended without that happening; the caller then
    asserts on what the task did. Wrap it in `asyncio.wait_for`: a task that neither
    waits nor ends hangs here.

    The background `last_used_at` write of a request's token does not count: it can
    wait on a blocker that holds the token's row while the request itself has more
    to read before its own wait."""
    await _until(
        pool,
        task,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
        " WHERE $1 = ANY(pg_blocking_pids(pid))"
        "   AND NOT starts_with(query, $2))",
        blocker.get_server_pid(),
        LAST_USED_AT_UPDATE,
    )


async def until_any_blocked(pool: asyncpg.Pool, task: asyncio.Task) -> None:
    """`until_blocked_by` for a blocker that the caller has no handle on (a route's own
    transaction): return once some session in this database is waiting on another's
    lock, or once `task` has ended without that happening."""
    await _until(
        pool,
        task,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
        " WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0)",
    )


async def _until(pool: asyncpg.Pool, task: asyncio.Task, query: str, *args) -> None:
    """Poll `query` until it returns true or `task` ends."""
    while not task.done():
        if await pool.fetchval(query, *args):
            return
        await asyncio.sleep(0.01)


# How long cancel_unfinished waits for a cancelled task to end, so a task slow to
# end on cancel cannot hold up the failed test's teardown.
_REAP_TIMEOUT_S = 15


async def cancel_unfinished(*tasks: asyncio.Task | None) -> None:
    """Cancel and reap each task that a failed test left running, so it cannot write
    during teardown and hide the failure. A task that already ended is only reaped;
    None is skipped."""
    for task in tasks:
        if task is None:
            continue
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(task, _REAP_TIMEOUT_S)


@contextlib.asynccontextmanager
async def rolled_back(pool: asyncpg.Pool):
    """A connection inside a transaction that is always rolled back, for a test whose
    rows must not outlive it (a schema test asserting a constraint fires)."""
    conn = await pool.acquire()
    tr = conn.transaction()
    await tr.start()
    try:
        yield conn
    finally:
        await tr.rollback()
        await pool.release(conn)


def snapshot_factory(pool: asyncpg.Pool) -> TxConnFactory:
    """The `get_snapshot_conn_factory` dependency over `pool`, for a test that calls
    a route function directly rather than through the app."""
    return get_snapshot_conn_factory(
        SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(pool=pool)))
    )

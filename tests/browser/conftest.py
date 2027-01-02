"""The browser tier's fixtures: a control plane served over https on this machine
against a seeded database of its own, the browser engines, and signed-in contexts.

The control plane (`qiita_control_plane.testing.local_stack`) runs as a subprocess at
https://localhost:<port> against the database `BROWSER_DATABASE` on the test
Postgres, freshly migrated and filled by `testing.demo_seed`. Its sign-in provider is
the repo's JWKS harness, and its LoginRocket is the stand-in at https://127.0.0.1
(`stand_in.py`), a different site. Both use one self-signed certificate, which each
context accepts (`ignore_https_errors`).

The control plane inherits only `local_stack.INHERITED_VARIABLES` from this
process's environment, and its data plane address is one that nothing listens on
(`local_stack.reserve_closed_port`), so the tickets the seed leaves in flight stay as
seeded.

A signed-in context carries a browser session's token in the session cookie, minted
in the database as the sign-in handoff mints it (`testing.sessions.mint_browser_session`),
for a seeded user who has accepted the terms (the prompt's own tests use the one who
has not). Nothing here calls AuthRocket.

A test that changes a ticket gets one of its own (`Stack.new_ticket`), owned by a
user of the tier's own rather than a seeded one, and the ticket and its reference are
deleted after the test: the stored snapshots of the seeded user's pages hold the
seed's rows only, whatever order the tests run in.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from playwright.sync_api import Browser, BrowserContext, Playwright
from qiita_common.api_paths import URL_AUTH_TOKEN_REVOKE_CURRENT
from qiita_common.auth_constants import SystemRole
from qiita_common.models import ReferenceStatus, ScopeTargetKind, WorkTicketState
from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
from qiita_control_plane.root_paths import HEALTHZ_PATH
from qiita_control_plane.testing.demo_seed import DEMO_ROLES, DemoSeed, seed_demo
from qiita_control_plane.testing.jwks import JwksHarness
from qiita_control_plane.testing.local_stack import (
    NONCE_HEADER,
    closed_grpc_url,
    fresh_database,
    local_env,
    local_process_env,
    reserve_closed_port,
    write_tls_files,
)
from qiita_control_plane.testing.sessions import BrowserSessionFixture, mint_browser_session
from stand_in import LoginRocketStandIn

REPO = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = REPO / "qiita-control-plane" / "db" / "migrations"
BIBLIOGRAPHY = REPO / "docs" / "web-ui-bibliography.md"
BROWSER_DATABASE = "qiita_browser"
APP_HOST = "localhost"
CONTACT_EMAIL = "qiita-browser@example.org"

# Where the tier writes what it produces for people to read: the screenshot page and
# the strings report. CI uploads the directory.
ARTIFACTS_DIR = Path(
    os.environ.get("QIITA_BROWSER_ARTIFACTS", REPO / "tests" / "browser" / "artifacts")
)

ENGINES = ("chromium", "firefox", "webkit")


# How long the control plane may take to start.
STARTUP_TIMEOUT_S = 60


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--update-snapshots",
        action="store_true",
        help="rewrite the stored Tab orders and accessibility-tree snapshots",
    )
    parser.addoption(
        "--screenshots",
        action="store_true",
        help="write the screenshot page (`make browser-screenshots`); left out otherwise",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Leave out the `screenshots` tests unless `--screenshots` is given."""
    if config.getoption("--screenshots"):
        return
    kept = [item for item in items if item.get_closest_marker("screenshots") is None]
    left_out = [item for item in items if item.get_closest_marker("screenshots") is not None]
    if left_out:
        config.hook.pytest_deselected(items=left_out)
        items[:] = kept


_DB_THREAD = ThreadPoolExecutor(max_workers=1, thread_name_prefix="browser-tier-db")


def run(coro_fn: Callable[[asyncpg.Connection], Any], url: str) -> Any:
    """Run `coro_fn(connection)` on a fresh connection to `url`, on a loop in a thread
    of its own: Playwright's sync API keeps an event loop running in the test's
    thread, where `asyncio.run` refuses to start another."""

    async def _go() -> Any:
        conn = await asyncpg.connect(url)
        try:
            return await coro_fn(conn)
        finally:
            await conn.close()

    return _DB_THREAD.submit(asyncio.run, _go()).result()


@dataclass
class Stack:
    base_url: str
    database_url: str
    seed: DemoSeed
    stand_in: LoginRocketStandIn
    harness: JwksHarness
    log_path: Path
    # The control plane's environment (its keys included), for a test that signs
    # a login cookie as the server does.
    env: dict[str, str]
    # The user who owns the tickets `new_ticket` makes, and a session of theirs.
    ticket_owner: BrowserSessionFixture
    # The (work_ticket_idx, reference_idx) pairs `new_ticket` made in the current
    # test, deleted after it (`_delete_new_tickets`).
    made: list[tuple[int, int]]

    def db(self, coro_fn: Callable[[asyncpg.Connection], Any]) -> Any:
        return run(coro_fn, self.database_url)

    def execute(self, query: str, *args: Any) -> Any:
        return self.db(lambda conn: conn.execute(query, *args))

    def fetchval(self, query: str, *args: Any) -> Any:
        return self.db(lambda conn: conn.fetchval(query, *args))

    def session(self, view: str) -> BrowserSessionFixture:
        """A new browser session for the seeded user of `view` (a `DEMO_ROLES` name,
        or "no_terms" for the user who has not accepted the terms)."""
        user = self.seed.users[view]
        role = DEMO_ROLES.get(view, SystemRole.USER)
        return self.db(
            lambda conn: mint_browser_session(
                conn, principal_idx=user.principal_idx, system_role=role
            )
        )

    def url(self, path: str) -> str:
        return self.base_url + path

    def end_session(self, session: BrowserSessionFixture) -> None:
        """End `session` from elsewhere, as a revoke by an admin or "Sign out of all
        browsers" in another browser does: its token is revoked, and the browser keeps
        the cookie (`pages.session.session_ended`)."""
        revoked = httpx.post(
            self.url(URL_AUTH_TOKEN_REVOKE_CURRENT),
            headers={"Authorization": f"Bearer {session.token}"},
            verify=False,
        )
        assert revoked.status_code == 204, revoked.text

    def owner_session(self) -> BrowserSessionFixture:
        """A new browser session for `ticket_owner`'s user."""
        return self.db(
            lambda conn: mint_browser_session(conn, principal_idx=self.ticket_owner.principal_idx)
        )

    def new_ticket(
        self,
        state: WorkTicketState,
        *,
        started: bool = False,
        action_context: str = "{}",
        dispatch_held: bool = False,
    ) -> int:
        """A new ticket of `ticket_owner`'s in `state`, on a reference of its own (a
        reference holds one in-flight ticket per action), for a test that changes it;
        both are deleted after the test. With `started`, it started running now (the
        fast refresh rate)."""
        seed = self.seed

        async def insert(conn):
            reference_idx = await conn.fetchval(
                "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
                " VALUES ('test-reference-' || gen_random_uuid(), '1', 'sequence_reference',"
                " $1, $2) RETURNING reference_idx",
                ReferenceStatus.ACTIVE,
                seed.users["admin"].principal_idx,
            )
            ticket_idx = await conn.fetchval(
                "INSERT INTO qiita.work_ticket (action_id, action_version,"
                " originator_principal_idx, scope_target_kind, reference_idx, state,"
                " action_context, dispatch_held, started_at)"
                " SELECT action_id, action_version, $2, $3::qiita.scope_target_kind, $4,"
                "   $5::qiita.work_ticket_state, $6::jsonb, $7, CASE WHEN $8 THEN now() END"
                " FROM qiita.work_ticket WHERE work_ticket_idx = $1"
                " RETURNING work_ticket_idx",
                seed.tickets["processing"],
                self.ticket_owner.principal_idx,
                ScopeTargetKind.REFERENCE,
                reference_idx,
                state,
                action_context,
                dispatch_held,
                started,
            )
            return ticket_idx, reference_idx

        ticket_idx, reference_idx = self.db(insert)
        self.made.append((ticket_idx, reference_idx))
        return ticket_idx

    def delete_new_tickets(self) -> None:
        """Delete what `new_ticket` made since the last call; a ticket's step and
        dismissal rows go with it (ON DELETE CASCADE)."""
        made, self.made[:] = list(self.made), []
        if not made:
            return

        async def delete(conn):
            async with conn.transaction():
                await conn.execute(
                    "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
                    [ticket for ticket, _ in made],
                )
                await conn.execute(
                    "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
                    [reference for _, reference in made],
                )

        self.db(delete)


def _wait_for_port(port_file: Path, proc: subprocess.Popen, log_path: Path) -> int:
    """The port the control plane wrote to `port_file` once bound."""
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    while not port_file.exists():
        if proc.poll() is not None:
            raise RuntimeError(f"control plane exited at startup; see {log_path}")
        if time.monotonic() > deadline:
            raise RuntimeError(f"control plane bound no port within {STARTUP_TIMEOUT_S} s")
        time.sleep(0.1)
    return int(port_file.read_text())


def _wait_until_serving(base_url: str, nonce: str, proc: subprocess.Popen, log_path: Path) -> None:
    """Return once `/healthz` at `base_url` answers 200 with `nonce`, so the server
    that answered is the one this run started."""
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    while True:
        if proc.poll() is not None:
            raise RuntimeError(f"control plane exited at startup; see {log_path}")
        try:
            response = httpx.get(f"{base_url}{HEALTHZ_PATH}", verify=False, timeout=1)
            if response.status_code == 200:
                if response.headers.get(NONCE_HEADER) != nonce:
                    raise RuntimeError(f"{base_url} is served by another process than this run's")
                return
        except httpx.HTTPError:
            pass
        if time.monotonic() > deadline:
            raise RuntimeError(f"control plane not up within {STARTUP_TIMEOUT_S} s; see {log_path}")
        time.sleep(0.25)


@pytest.fixture(scope="session")
def stack(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Stack]:
    work = tmp_path_factory.mktemp("stack")
    database_url = _DB_THREAD.submit(
        asyncio.run, fresh_database(BROWSER_DATABASE, MIGRATIONS_DIR)
    ).result()
    seed = run(lambda conn: _seed(conn, database_url), database_url)
    ticket_owner = run(
        lambda conn: mint_browser_session(conn, prefix="browser-tickets"), database_url
    )
    cert, key = write_tls_files(work / "tls", hosts=[APP_HOST, "127.0.0.1"])
    harness = JwksHarness()
    stand_in = LoginRocketStandIn(harness, certfile=cert, keyfile=key)
    data_plane = reserve_closed_port()
    settings = local_env(
        database=database_url,
        scratch=work / "scratch",
        contact_email=CONTACT_EMAIL,
        data_plane_url=closed_grpc_url(data_plane),
    )
    settings.update(
        {
            "AUTHROCKET_ISSUER": harness.issuer,
            "AUTHROCKET_JWKS_URL": harness.jwks_url,
            "AUTHROCKET_LOGINROCKET_URL": stand_in.url,
            "LOG_LEVEL": "INFO",
        }
    )
    port_file = work / "port"
    nonce = secrets.token_hex(16)
    log_path = ARTIFACTS_DIR / "control-plane.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log = log_path.open("w")
    proc: subprocess.Popen | None = None
    try:
        env = local_process_env(os.environ, settings)
        proc = _start(env, port_file, nonce, cert, key, log)
        port = _wait_for_port(port_file, proc, log_path)
        base_url = f"https://{APP_HOST}:{port}"
        _wait_until_serving(base_url, nonce, proc, log_path)
        yield Stack(
            base_url,
            database_url,
            seed,
            stand_in,
            harness,
            log_path,
            env,
            ticket_owner,
            [],
        )
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        log.close()
        data_plane.close()
        stand_in.shutdown()
        harness.shutdown()


def _start(
    env: dict[str, str], port_file: Path, nonce: str, cert: Path, key: Path, log
) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "qiita_control_plane.testing.local_stack",
            "--port-file",
            str(port_file),
            "--nonce",
            nonce,
            "--public-host",
            APP_HOST,
            "--certfile",
            str(cert),
            "--keyfile",
            str(key),
            "--bibliography",
            str(BIBLIOGRAPHY),
        ],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


@pytest.fixture(autouse=True)
def _delete_new_tickets(request: pytest.FixtureRequest) -> Iterator[None]:
    """After each test that uses the stack, delete the tickets it made."""
    yield
    if "stack" in request.fixturenames:
        request.getfixturevalue("stack").delete_new_tickets()


async def _seed(conn: asyncpg.Connection, database_url: str) -> DemoSeed:
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1)
    try:
        return await seed_demo(pool)
    finally:
        await pool.close()


@pytest.fixture(scope="session")
def engines(playwright: Playwright) -> Iterator[Callable[[str], Browser]]:
    """`engines(name)`: the launched browser of engine `name`, launched once."""
    launched: dict[str, Browser] = {}

    def get(name: str) -> Browser:
        if name not in launched:
            launched[name] = getattr(playwright, name).launch()
        return launched[name]

    yield get
    for browser in launched.values():
        browser.close()


@pytest.fixture(scope="session")
def sessions(stack: Stack) -> Callable[[str], BrowserSessionFixture]:
    """`sessions(view)`: one browser session per view, shared by the tests that do
    not end or age it."""
    cache: dict[str, BrowserSessionFixture] = {}

    def get(view: str) -> BrowserSessionFixture:
        if view not in cache:
            cache[view] = stack.session(view)
        return cache[view]

    return get


@pytest.fixture
def new_context(
    stack: Stack, engines: Callable[[str], Browser]
) -> Iterator[Callable[..., BrowserContext]]:
    """`new_context(engine="chromium", session=None, **options)`: a browser context
    that accepts the stack's certificate and, with `session`, carries its token in
    the session cookie. Closed at the end of the test."""
    made: list[BrowserContext] = []

    def make(
        engine: str = "chromium",
        session: BrowserSessionFixture | None = None,
        **options: Any,
    ) -> BrowserContext:
        options.setdefault("locale", "en-US")
        options.setdefault("viewport", {"width": 1280, "height": 900})
        context = engines(engine).new_context(ignore_https_errors=True, **options)
        made.append(context)
        if session is not None:
            add_session_cookie(context, stack, session.token)
        return context

    yield make
    for context in made:
        context.close()


def add_session_cookie(context: BrowserContext, stack: Stack, token: str) -> None:
    context.add_cookies(
        [
            {
                "name": SESSION_COOKIE_NAME,
                "value": token,
                "url": stack.base_url + "/",
                "secure": True,
                "httpOnly": True,
                "sameSite": "Strict",
            }
        ]
    )

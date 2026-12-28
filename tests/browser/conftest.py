"""The browser tier's fixtures: a control plane served over https on this machine
against a seeded database of its own, the browser engines, and signed-in contexts.

The control plane (`qiita_control_plane.testing.local_stack`) runs as a subprocess at
https://localhost:<port> against the database `BROWSER_DATABASE` on the test
Postgres, freshly migrated and filled by `testing.demo_seed`. Its sign-in provider is
the repo's JWKS harness, and its LoginRocket is the stand-in at https://127.0.0.1
(`stand_in.py`), a different site. Both use one self-signed certificate, which each
context accepts (`ignore_https_errors`).

A signed-in context carries a browser session's token in the session cookie, minted
in the database as the sign-in handoff mints it (`testing.sessions.mint_browser_session`),
for a seeded user who has accepted the terms (the prompt's own tests use the one who
has not). Nothing here calls AuthRocket.
"""

from __future__ import annotations

import asyncio
import os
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
from qiita_common.auth_constants import SystemRole
from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
from qiita_control_plane.testing.demo_seed import DEMO_ROLES, DemoSeed, seed_demo
from qiita_control_plane.testing.jwks import JwksHarness
from qiita_control_plane.testing.local_stack import fresh_database, local_env, write_tls_files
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


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--update-snapshots",
        action="store_true",
        help="rewrite the stored Tab orders and accessibility-tree snapshots",
    )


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

    def new_ticket(
        self,
        state: str,
        *,
        started: bool = False,
        action_context: str = "{}",
        dispatch_held: bool = False,
    ) -> int:
        """A new ticket of the seeded user's in `state`, on a reference of its own (a
        reference holds one in-flight ticket per action), for a test that changes it.
        With `started`, it started running now (the fast refresh rate)."""
        seed = self.seed

        async def insert(conn):
            reference_idx = await conn.fetchval(
                "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
                " VALUES ('test-reference-' || gen_random_uuid(), '1', 'sequence_reference',"
                " 'active', $1) RETURNING reference_idx",
                seed.users["admin"].principal_idx,
            )
            return await conn.fetchval(
                "INSERT INTO qiita.work_ticket (action_id, action_version,"
                " originator_principal_idx, scope_target_kind, reference_idx, state,"
                " action_context, dispatch_held, started_at)"
                " SELECT action_id, action_version, originator_principal_idx,"
                "   'reference', $2, $3::qiita.work_ticket_state, $4::jsonb, $5,"
                "   CASE WHEN $6 THEN now() END"
                " FROM qiita.work_ticket WHERE work_ticket_idx = $1"
                " RETURNING work_ticket_idx",
                seed.tickets["processing"],
                reference_idx,
                state,
                action_context,
                dispatch_held,
                started,
            )

        return self.db(insert)


def _free_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def stack(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Stack]:
    work = tmp_path_factory.mktemp("stack")
    database_url = _DB_THREAD.submit(
        asyncio.run, fresh_database(BROWSER_DATABASE, MIGRATIONS_DIR)
    ).result()
    seed = run(lambda conn: _seed(conn, database_url), database_url)
    cert, key = write_tls_files(work / "tls", hosts=[APP_HOST, "127.0.0.1"])
    harness = JwksHarness()
    stand_in = LoginRocketStandIn(harness, certfile=cert, keyfile=key)
    port = _free_port()
    base_url = f"https://{APP_HOST}:{port}"
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("AUTHROCKET_", "QIITA_", "SMTP_", "BUILD_"))
    }
    env.update(
        local_env(database=database_url, scratch=work / "scratch", contact_email=CONTACT_EMAIL)
    )
    env.update(
        {
            "AUTHROCKET_ISSUER": harness.issuer,
            "AUTHROCKET_JWKS_URL": harness.jwks_url,
            "AUTHROCKET_LOGINROCKET_URL": stand_in.url,
            "QIITA_ENDPOINT_URL": base_url,
            "LOG_LEVEL": "INFO",
        }
    )
    log_path = ARTIFACTS_DIR / "control-plane.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log = log_path.open("w")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "qiita_control_plane.testing.local_stack",
            "--port",
            str(port),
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
    try:
        deadline = time.monotonic() + 60
        while True:
            if proc.poll() is not None:
                raise RuntimeError(f"control plane exited at startup; see {log_path}")
            try:
                if httpx.get(f"{base_url}/healthz", verify=False, timeout=1).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"control plane not up within 60 s; see {log_path}")
            time.sleep(0.25)
        yield Stack(base_url, database_url, seed, stand_in, harness, log_path, env)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        stand_in.shutdown()
        harness.shutdown()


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

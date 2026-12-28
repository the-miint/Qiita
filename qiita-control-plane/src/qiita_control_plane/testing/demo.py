"""`make demo`: the web pages on this machine, with fake data, already signed in.

Run as `python -m qiita_control_plane.testing.demo` from `qiita-control-plane/`, with
the test Postgres up (`make demo` brings it up and down). It recreates the database
`DEMO_DATABASE` on the test Postgres, migrates and seeds it (`demo_seed`), and serves
the deployed app (`qiita_control_plane.main.app`) wrapped in `DemoApp` at
http://localhost:<port>/.

`DemoApp` is the demo's own: the deployed app never includes it. It adds a switcher
above each page that picks who the page is viewed as (anonymous, or a seeded user,
wet_lab_admin or admin) and its language, and it puts that user's browser session
into each request, so no sign-in page is involved. The session is a real browser
token minted for the seeded user; a token that has ended (signed out, idle) is
replaced by a new one on the next request.

The demo refuses to start where a deployed control plane's settings are present
(`production_markers`): it mints sessions without signing in, so it must never run
against real users.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import os
import sys
import tempfile
from collections.abc import Mapping
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import parse_qs, quote

from qiita_common.api_paths import URL_AUTH_LOGIN
from qiita_common.auth_constants import TokenOrigin
from qiita_common.models.user import UiLanguage
from qiita_common.page_paths import PAGE_LOGOUT
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..auth.handoff import LOGIN_RETURN_TO_KEY

# The environment variables a deployed control plane has and a local one does not:
# its required secrets and database (`Settings.from_env`), its sign-in provider,
# public address, orchestrator and mail relay, and the build stamp the deploy
# writes (`deploy/systemd/qiita-control-plane.service`'s `build.env`).
PRODUCTION_VARIABLES = (
    "DATABASE_URL",
    "FLIGHT_TICKET_SIGNING_KEY",
    "LOGIN_COOKIE_SECRET_KEY",
    "AUTHROCKET_ISSUER",
    "AUTHROCKET_LOGINROCKET_URL",
    "QIITA_ENDPOINT_URL",
    "COMPUTE_ORCHESTRATOR_URL",
    "SMTP_HOST",
    "BUILD_SHA",
    "BUILD_VERSION",
)
# The deployed control plane's environment file (the systemd unit's
# `EnvironmentFile`); its presence marks a deploy host.
PRODUCTION_ENV_FILE = Path("/etc/qiita/control-plane.env")

DEMO_DATABASE = "qiita_demo"
DEFAULT_PORT = 8765
DEMO_CONTACT_EMAIL = "qiita-demo@example.org"

# The demo's own paths and cookie, outside every path the app serves.
DEMO_PREFIX = "/_demo/"
DEMO_VIEW_PATH = "/_demo/view"
DEMO_CSS_PATH = "/_demo/demo.css"
DEMO_COOKIE = "qiita_demo_view"

ANONYMOUS = "anonymous"
VIEWS = (ANONYMOUS, "user", "wet_lab_admin", "admin")
LANGUAGES = (UiLanguage.EN_US.value, UiLanguage.ES_MX.value)

_SWITCHER_CSS = b"""
.demo-switch { display: flex; flex-wrap: wrap; gap: 4px 16px; align-items: center;
  padding: 4px 16px; background: #fff3c4; color: #1b1f24; border-bottom: 2px dashed #8a6d00;
  font: 14px/1.4 system-ui, sans-serif; }
.demo-switch ul { display: flex; flex-wrap: wrap; gap: 4px; margin: 0; padding: 0;
  list-style: none; }
.demo-switch a { display: inline-flex; align-items: center; min-height: 24px; padding: 0 8px;
  color: #1b1f24; border: 1px solid #8a6d00; border-radius: 4px; text-decoration: none; }
.demo-switch a[aria-current="true"] { background: #1b1f24; color: #fff3c4; }
.demo-switch a:focus-visible { outline: 3px solid #b3261e; outline-offset: 2px; }
"""


def production_markers(environ: Mapping[str, str], env_file: Path | None = None) -> list[str]:
    """What marks this environment as a deployed control plane's: each variable of
    `PRODUCTION_VARIABLES` set to a non-empty value, and the deploy's environment
    file when it exists. Empty when the demo may start."""
    found = [name for name in PRODUCTION_VARIABLES if environ.get(name)]
    env_file = env_file or PRODUCTION_ENV_FILE
    if env_file.exists():
        found.append(str(env_file))
    return found


def refuse_if_production(environ: Mapping[str, str], env_file: Path | None = None) -> None:
    """Exit with status 2, naming what was found, when `production_markers` finds
    anything."""
    found = production_markers(environ, env_file)
    if found:
        sys.stderr.write(
            "make demo refuses to start: this environment has a deployed control"
            f" plane's settings ({', '.join(found)}). The demo signs users in without"
            " a password and must run only on a development machine.\n"
        )
        raise SystemExit(2)


def _safe_next(value: str | None) -> str:
    if value and value.startswith("/") and not value.startswith("//") and "\\" not in value:
        return value
    return "/"


def _read_view(cookie_header: str) -> tuple[str, str]:
    cookie = SimpleCookie()
    try:
        cookie.load(cookie_header)
    except Exception:
        return "user", LANGUAGES[0]
    morsel = cookie.get(DEMO_COOKIE)
    view, _, language = (morsel.value if morsel else "").partition(".")
    return (view if view in VIEWS else "user"), (
        language if language in LANGUAGES else LANGUAGES[0]
    )


def switcher_html(view: str, language: str, path: str) -> str:
    """The switcher's markup: one link per view and per language, each back to
    `path`. English only: it is not part of the app."""

    def link(label: str, to_view: str, to_language: str, current: bool) -> str:
        href = f"{DEMO_VIEW_PATH}?as={to_view}&lang={to_language}&next={quote(path, safe='')}"
        mark = ' aria-current="true"' if current else ""
        return f'<li><a href="{html.escape(href)}"{mark}>{html.escape(label)}</a></li>'

    views = "".join(link(name.replace("_", " "), name, language, name == view) for name in VIEWS)
    languages = "".join(link(code, view, code, code == language) for code in LANGUAGES)
    return (
        '<nav class="demo-switch" lang="en" aria-label="Demo switcher">'
        "<strong>Demo</strong><span>View as:</span><ul>"
        f"{views}</ul><span>Language:</span><ul>{languages}</ul></nav>"
    )


class DemoApp:
    """The app with the demo's switcher and automatic session. `sessions` maps a
    view to the seeded user's principal_idx and role ceiling."""

    def __init__(self, app: ASGIApp, *, principals: dict[str, tuple[int, list[str]]]) -> None:
        self.app = app
        self.principals = principals
        self.tokens: dict[str, str] = {}
        self.lock = asyncio.Lock()

    async def _token_for(self, view: str) -> str:
        """A live browser token for `view`'s user, minted when it has none or its
        token no longer verifies."""
        from qiita_control_plane.auth.token import mint_browser_token, verify_api_token

        pool = self.app.state.pool  # type: ignore[attr-defined]
        async with self.lock:
            token = self.tokens.get(view)
            if token is not None and await verify_api_token(
                pool, token, origin=TokenOrigin.BROWSER, record_use=False
            ):
                return token
            principal_idx, scopes = self.principals[view]
            minted = await mint_browser_token(
                pool, principal_idx=principal_idx, label="demo session", scopes=scopes
            )
            self.tokens[view] = minted.plaintext
            return minted.plaintext

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path: str = scope["path"]
        if path == DEMO_CSS_PATH:
            await _respond(send, 200, [(b"content-type", b"text/css")], _SWITCHER_CSS)
            return
        if path == DEMO_VIEW_PATH:
            query = parse_qs(scope.get("query_string", b"").decode())
            view = query.get("as", [""])[0]
            language = query.get("lang", [""])[0]
            if view not in VIEWS or language not in LANGUAGES:
                await _respond(send, 400, [(b"content-type", b"text/plain")], b"unknown view")
                return
            cookie = f"{DEMO_COOKIE}={view}.{language}; Path=/; SameSite=Lax; HttpOnly"
            location = _safe_next(query.get("next", [None])[0])
            await _respond(
                send,
                303,
                [(b"location", location.encode()), (b"set-cookie", cookie.encode())],
                b"",
            )
            return
        if path.startswith(DEMO_PREFIX):
            await _respond(send, 404, [(b"content-type", b"text/plain")], b"not found")
            return
        if path == URL_AUTH_LOGIN:
            # The demo has no sign-in: a page that sends a visitor to sign in gets
            # the seeded user's view instead.
            query = parse_qs(scope.get("query_string", b"").decode())
            _, language = _read_view(MutableHeaders(scope=scope).get("cookie", ""))
            next_path = quote(_safe_next(query.get(LOGIN_RETURN_TO_KEY, [None])[0]), safe="")
            location = f"{DEMO_VIEW_PATH}?as=user&lang={language}&next={next_path}"
            await _respond(send, 303, [(b"location", location.encode())], b"")
            return
        await self._forward(scope, receive, send)

    async def _forward(self, scope: Scope, receive: Receive, send: Send) -> None:
        from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME

        headers = MutableHeaders(scope=scope)
        view, language = _read_view(headers.get("cookie", ""))
        # The browser's own session cookie never counts; the view decides.
        kept = [
            part.strip()
            for part in headers.get("cookie", "").split(";")
            if part.strip() and not part.strip().startswith(f"{SESSION_COOKIE_NAME}=")
        ]
        if view != ANONYMOUS and not scope["path"].startswith("/static/"):
            kept.append(f"{SESSION_COOKIE_NAME}={await self._token_for(view)}")
        if kept:
            headers["cookie"] = "; ".join(kept)
        elif "cookie" in headers:
            del headers["cookie"]
        headers["accept-language"] = language
        signing_out = scope["path"] == PAGE_LOGOUT and scope["method"] == "POST"
        page_path = scope["path"] + (
            "?" + scope["query_string"].decode() if scope.get("query_string") else ""
        )

        start: Message | None = None
        chunks: list[bytes] = []

        async def wrapped_send(message: Message) -> None:
            nonlocal start
            if message["type"] == "http.response.start":
                response_headers = MutableHeaders(scope=message)
                if signing_out:
                    response_headers.append(
                        "set-cookie",
                        f"{DEMO_COOKIE}={ANONYMOUS}.{language}; Path=/; SameSite=Lax; HttpOnly",
                    )
                if response_headers.get("content-type", "").startswith("text/html"):
                    start = message
                    return
                await send(message)
                return
            if start is None:
                await send(message)
                return
            chunks.append(message.get("body", b""))
            if message.get("more_body", False):
                return
            body = b"".join(chunks).decode("utf-8")
            body = _inject(body, switcher_html(view, language, page_path))
            encoded = body.encode("utf-8")
            response_headers = MutableHeaders(scope=start)
            response_headers["content-length"] = str(len(encoded))
            await send(start)
            await send({"type": "http.response.body", "body": encoded})

        await self.app(scope, receive, wrapped_send)


def _inject(document: str, switcher: str) -> str:
    """`document` with the switcher's stylesheet in its head and the switcher at the
    top of its body. A document without them is returned unchanged."""
    head_end = document.find("</head>")
    if head_end != -1:
        document = (
            document[:head_end]
            + f'<link rel="stylesheet" href="{DEMO_CSS_PATH}">\n'
            + document[head_end:]
        )
    body_start = document.find("<body")
    if body_start != -1:
        body_open_end = document.find(">", body_start) + 1
        document = document[:body_open_end] + "\n" + switcher + document[body_open_end:]
    return document


async def _respond(
    send: Send, status: int, headers: list[tuple[bytes, bytes]], body: bytes
) -> None:
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [*headers, (b"content-length", str(len(body)).encode())],
        }
    )
    await send({"type": "http.response.body", "body": body})


async def _prepare(migrations_dir: Path) -> tuple[str, dict[str, tuple[int, list[str]]]]:
    import asyncpg

    from qiita_control_plane.auth.scopes import role_ceiling

    from .demo_seed import DEMO_ROLES, seed_demo
    from .local_stack import fresh_database

    url = await fresh_database(DEMO_DATABASE, migrations_dir)
    pool = await asyncpg.create_pool(url, min_size=1, max_size=2)
    try:
        seed = await seed_demo(pool)
    finally:
        await pool.close()
    principals = {
        view: (seed.users[view].principal_idx, sorted(role_ceiling(role)))
        for view, role in DEMO_ROLES.items()
    }
    return url, principals


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="make demo", description=__doc__.split("\n\n")[0])
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--migrations-dir", type=Path, default=Path("db/migrations"))
    parser.add_argument("--bibliography", type=Path, default=Path("../docs/web-ui-bibliography.md"))
    parser.add_argument(
        "--check-environment",
        action="store_true",
        help="only check that this environment may run the demo, then exit",
    )
    args = parser.parse_args(argv)
    refuse_if_production(os.environ)
    if args.check_environment:
        return

    import uvicorn

    from .local_stack import local_env

    url, principals = asyncio.run(_prepare(args.migrations_dir))
    scratch = Path(tempfile.mkdtemp(prefix="qiita-demo-"))
    os.environ.update(local_env(database=url, scratch=scratch, contact_email=DEMO_CONTACT_EMAIL))
    # `GET /terms` names the page's address from it.
    os.environ["QIITA_ENDPOINT_URL"] = f"http://localhost:{args.port}"

    from qiita_control_plane.main import app

    # The About page's references, from the repo (`bibliography.BIBLIOGRAPHY_PATH` is
    # where the deploy puts them).
    app.state.bibliography_path = args.bibliography

    print(f"qiita-miint demo: http://localhost:{args.port}/  (Ctrl-C stops it)", flush=True)
    uvicorn.run(
        DemoApp(app, principals=principals),
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()

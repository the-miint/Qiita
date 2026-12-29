"""`make demo`: the web pages on this machine, with fake data, already signed in.

Run as `python -m qiita_control_plane.testing.demo` from `qiita-control-plane/`, with
the test Postgres up (`make demo` brings it up and down; `make demo-docker` runs it
in a container with a Postgres of its own). It recreates the database
`DEMO_DATABASE` on the test Postgres, migrates and seeds it (`demo_seed`), and serves
the deployed app (`qiita_control_plane.main.app`) wrapped in `DemoApp` at
`public_url`. It listens on `--bind-address` (this machine only by default) and
answers only requests whose `Host` is one of `allowed_hosts`.

It serves https only, with a self-signed certificate for `allowed_hosts`: kept and
reused by `make demo` (`kept_certificate`), new at each start under `make
demo-docker` (`--new-certificate`); docs/testing.md describes where it is kept, when
it is reused and how to remove it. The temporary directory holds the control plane's
scratch, and the demo removes it when it stops (Ctrl-C or SIGTERM). The app's
cookies are `Secure` and their names carry the `__Host-` prefix, and a browser stores
neither from a plain-http page at a network address (nor, in WebKit, a `__Host-` one
from http://localhost; the browser tier pins which cookies each engine stores), so
over http an anonymous form post would be refused for want of its CSRF cookie and the
preferences would not be kept.

`DemoApp` is the demo's own: the deployed app never includes it. It adds a switcher
above each page that picks who the page is viewed as (anonymous, or a seeded user,
wet_lab_admin or admin) and its language, and it puts that user's browser session
into each request, so no sign-in page is involved. The session is a real browser
token minted for the seeded user; a token that has ended (signed out, idle) is
replaced by a new one on the next request.

The demo refuses to start where a deployed control plane's settings are present
(`production_markers`): it mints sessions without signing in, so it must never run
against real users. The control plane it runs inherits only
`local_stack.INHERITED_VARIABLES` from the environment, and its data plane address is
one that nothing listens on (`local_stack.reserve_closed_port`), so the tickets the
seed leaves in flight stay as seeded.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import html
import ipaddress
import os
import re
import shutil
import signal
import stat
import sys
import tempfile
from collections.abc import Mapping
from http.cookies import SimpleCookie
from pathlib import Path
from typing import NoReturn
from urllib.parse import parse_qs, quote, urlsplit

from qiita_common.api_paths import LOOPBACK_HOST, LOOPBACK_HOST_NAMES, URL_AUTH_LOGIN
from qiita_common.auth_constants import TokenOrigin
from qiita_common.models.user import UiLanguage
from qiita_common.page_paths import PAGE_LOGOUT
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..auth.handoff import LOGIN_RETURN_TO_KEY
from ..pages.return_path import safe_return_path
from .local_stack import CERTIFICATE_FILE, KEY_FILE, write_tls_files

# The environment variables a deployed control plane has and a local one does not,
# each read by `Settings.from_env`: its secrets and database, its sign-in provider,
# public address, orchestrator and mail relay, and the build stamp the deploy writes
# (`deploy/systemd/qiita-control-plane.service`'s `build.env`). The other variables
# `from_env` requires (the scratch and ingest paths and the contact address) are not
# in the list: a development machine may set them too.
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
# Where the demo listens by default: this machine only.
DEFAULT_BIND_ADDRESS = LOOPBACK_HOST
DEMO_CONTACT_EMAIL = "qiita-demo@example.org"
# How long a certificate the demo writes is valid.
CERTIFICATE_VALIDITY = datetime.timedelta(days=30)
# A kept certificate (`kept_certificate`) is reused only while it stays valid for at
# least this long, so it does not expire under a demo that keeps running.
CERTIFICATE_RENEWAL_MARGIN = datetime.timedelta(days=7)

# The demo's own paths and cookie, outside every path the app serves.
DEMO_PREFIX = "/_demo/"
DEMO_VIEW_PATH = "/_demo/view"
DEMO_CSS_PATH = "/_demo/demo.css"
DEMO_COOKIE = "qiita_demo_view"
# The demo serves https only, so its cookie is `Secure` as well: a plain-http server
# on another port of the same host never receives it.
_DEMO_COOKIE_ATTRIBUTES = "Path=/; SameSite=Lax; HttpOnly; Secure"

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
            "The demo refuses to start: this environment has a deployed control"
            f" plane's settings ({', '.join(found)}). The demo signs users in without"
            " a password and must run only on a development machine.\n"
        )
        raise SystemExit(2)


def _safe_next(value: str | None) -> str:
    """`value` when it is a page path on this host (`safe_return_path`), else `/`."""
    return safe_return_path(value) or "/"


def _extra_hosts(extra: str) -> list[str]:
    """Each comma-separated name or address of `extra` (`--allowed-hosts`),
    lowercased, an IPv6 address without brackets."""
    names = (name.strip().lower() for name in extra.split(","))
    return [name.removeprefix("[").removesuffix("]") for name in names if name]


# One label of an ASCII host name: letters, digits and inner hyphens, 1 to 63 long.
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
# A last label that makes the WHATWG URL parser read the host as an IPv4 address
# ("ends in a number"): decimal digits, or `0x` and hexadecimal digits.
_NUMERIC_LABEL = re.compile(r"[0-9]+|0x[0-9a-f]*")
# Four or more dot-separated decimal numbers: written as a dotted-decimal IPv4
# address, but one that `ipaddress.ip_address` rejects (a leading zero, a part above
# 255, more than four parts).
_DOTTED_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+){3,}")


def _host_problem(host: str) -> str | None:
    """Why `host` (an entry of `_extra_hosts`) cannot be a name or address the demo
    answers and its certificate names, or None when it can. An IP address without a
    zone is accepted, and so is an ASCII host name (its labels `_HOST_LABEL`, at most
    253 characters) whose last label is not `_NUMERIC_LABEL`: `request_host` gives a
    `Host` header's name without its port, the certificate holds only an A-label
    name, and the WHATWG URL parser reads a host ending in a number (`192.168.1`,
    `0x7f.1`) as the IPv4 address it parses to, not as that name. Four or more
    decimal parts that `ipaddress` rejects (`_DOTTED_DECIMAL`) get their own message,
    since they are already in dotted form."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if isinstance(address, ipaddress.IPv6Address) and address.scope_id:
            return "an IPv6 address with a zone, which a certificate cannot name"
        return None
    if not host.isascii():
        return "not ASCII; give the name's A-label (xn--…) form"
    if "*" in host:
        return "a wildcard, which no Host header equals"
    if ":" in host or "@" in host or "/" in host:
        return "not a host name alone; leave out the port, user and path"
    labels = host.split(".")
    if len(host) > 253 or not all(_HOST_LABEL.fullmatch(label) for label in labels):
        return "not a host name (letters, digits, hyphens and dots)"
    if _DOTTED_DECIMAL.fullmatch(host):
        return (
            "not an IPv4 address the demo accepts (dotted decimal, four parts, each 0 to"
            " 255, no leading zeros)"
        )
    if _NUMERIC_LABEL.fullmatch(labels[-1]):
        return (
            "a name that browsers read as an IPv4 address (its last label is a number);"
            " give the address in its dotted four-part form"
        )
    return None


def allowed_hosts_argument(value: str) -> str:
    """`--allowed-hosts`, checked: `value` unchanged when each of its entries
    (`_extra_hosts`) passes `_host_problem`, else an argparse error naming the first
    that does not, so `main` exits with status 2 before it touches the database."""
    for host in _extra_hosts(value):
        problem = _host_problem(host)
        if problem is not None:
            raise argparse.ArgumentTypeError(f"{host!r} is {problem}")
    return value


def allowed_hosts(extra: str) -> list[str]:
    """The host names the demo answers: `LOOPBACK_HOST_NAMES`, then those of `extra`
    (`--allowed-hosts`, comma-separated), lowercased, an IPv6 address without
    brackets."""
    return list(dict.fromkeys([*sorted(LOOPBACK_HOST_NAMES), *_extra_hosts(extra)]))


def public_host(extra: str) -> str:
    """The host name of the demo's address: the first host of `extra`
    (`--allowed-hosts`), else localhost."""
    names = _extra_hosts(extra)
    return names[0] if names else "localhost"


def public_url(extra: str, port: int) -> str:
    """The demo's address, which it prints and sets as `QIITA_ENDPOINT_URL` (`GET
    /api/v1/terms` gives it in `terms_url`): https at `public_host`, at `port`, the
    port browsers reach it on."""
    host = public_host(extra)
    if ":" in host:
        host = f"[{host}]"
    return f"https://{host}:{port}"


def certificate_hosts(extra: str) -> list[str]:
    """The names and addresses the demo's certificate holds: `public_host` (its
    common name), then every one of `allowed_hosts`."""
    return list(dict.fromkeys([public_host(extra), *allowed_hosts(extra)]))


def write_certificate(directory: Path, extra: str) -> tuple[Path, Path]:
    """Write the demo's self-signed certificate and key for `certificate_hosts` into
    `directory` (`local_stack.write_tls_files`); return (certificate, key) paths."""
    return write_tls_files(
        directory, hosts=certificate_hosts(extra), valid_for=CERTIFICATE_VALIDITY
    )


def default_certificate_directory(environ: Mapping[str, str]) -> Path:
    """Where `make demo` keeps its certificate and key: `qiita-demo` under
    `$XDG_CACHE_HOME` when that is an absolute path, else under `~/.cache`."""
    cache = environ.get("XDG_CACHE_HOME", "")
    base = Path(cache) if cache and Path(cache).is_absolute() else Path.home() / ".cache"
    return base / "qiita-demo"


def _ownership_problem(path: Path, *, kind: int, mode_text: str) -> str | None:
    """Why `path` may not hold the demo's key, or None when it may: it must be a
    `kind` (`stat.S_IFDIR` or `stat.S_IFREG`, not a symbolic link), owned by this
    process's user, with no permission for group or others. `mode_text` is the mode
    the message suggests."""
    info = path.lstat()
    if stat.S_IFMT(info.st_mode) != kind:
        wanted = "a directory" if kind == stat.S_IFDIR else "a regular file"
        return f"is not {wanted} (a symbolic link is refused too)"
    if info.st_uid != os.getuid():
        return f"is owned by uid {info.st_uid}, not by this user (uid {os.getuid()})"
    if info.st_mode & 0o077:
        return (
            f"has mode {stat.S_IMODE(info.st_mode):o}, which lets group or others in;"
            f" `chmod {mode_text} {path}`, or delete it"
        )
    return None


def _refuse_to_start(reason: str) -> NoReturn:
    sys.stderr.write(f"The demo refuses to start: {reason}\n")
    raise SystemExit(2)


def refuse_unsafe_certificate_directory(directory: Path) -> None:
    """Exit with status 2, naming the path and what is wrong, when the directory
    `directory` is in lets group or others write without the sticky bit, or when
    `directory` or the key in it exists and `_ownership_problem` finds a problem with
    it. Nothing there yet is no problem. In a parent others can write without the
    sticky bit, another user could rename the checked directory away and put their
    own in its place before the key is written; with the sticky bit (as on `/tmp`)
    only the directory's owner may rename it. The parent is checked as its path
    resolves (a symbolic link followed)."""
    parent = directory.parent
    try:
        parent_mode = parent.stat().st_mode
    except FileNotFoundError:
        return
    if parent_mode & 0o022 and not parent_mode & stat.S_ISVTX:
        _refuse_to_start(
            f"{parent} has mode {stat.S_IMODE(parent_mode):o}: group or others may write"
            " it and its sticky bit is off, so another user could put their own directory"
            f" in place of {directory}. Name a directory elsewhere with"
            f" --certificate-directory, or `chmod go-w {parent}`."
        )
    checks = ((directory, stat.S_IFDIR, "700"), (directory / KEY_FILE, stat.S_IFREG, "600"))
    for path, kind, mode_text in checks:
        try:
            problem = _ownership_problem(path, kind=kind, mode_text=mode_text)
        except FileNotFoundError:
            return
        if problem is not None:
            _refuse_to_start(
                f"{path} {problem}. It holds the private key of the demo's certificate;"
                " deleting the directory has the next start write a new certificate and"
                " key."
            )


def _certificate_reusable(
    certfile: Path, keyfile: Path, hosts: list[str], now: datetime.datetime
) -> bool:
    """Whether the pair at `certfile` and `keyfile` may serve the demo again: both
    load, the key is the certificate's, the certificate is valid now and for at
    least `CERTIFICATE_RENEWAL_MARGIN` more, and its subject alternative names
    include every one of `hosts`."""
    from cryptography import x509
    from cryptography.hazmat.primitives import serialization

    try:
        cert = x509.load_pem_x509_certificate(certfile.read_bytes())
        key = serialization.load_pem_private_key(keyfile.read_bytes(), password=None)
        names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    except OSError, ValueError, TypeError, x509.ExtensionNotFound:
        return False
    public = (serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    if cert.public_key().public_bytes(*public) != key.public_key().public_bytes(*public):
        return False
    renew_from = cert.not_valid_after_utc - CERTIFICATE_RENEWAL_MARGIN
    if not (cert.not_valid_before_utc <= now <= renew_from):
        return False
    dns_names = {name.lower() for name in names.get_values_for_type(x509.DNSName)}
    addresses = set(names.get_values_for_type(x509.IPAddress))
    for host in hosts:
        try:
            covered = ipaddress.ip_address(host) in addresses
        except ValueError:
            covered = host in dns_names
        if not covered:
            return False
    return True


def kept_certificate(
    directory: Path, extra: str, *, now: datetime.datetime | None = None
) -> tuple[Path, Path, bool]:
    """The certificate and key `make demo` serves, kept in `directory`: those already
    there when `_certificate_reusable` accepts them for `certificate_hosts`, else a
    new pair written there (`write_certificate`). The directory, and its parent when
    that is not there either, are created with mode 700, then what
    `refuse_unsafe_certificate_directory` refuses exits with status 2; checking
    after creating refuses a directory another user made there first. A parent path
    that cannot be made a directory (a file, or a symbolic link to nothing or to a
    file, in the way) also exits with status 2, naming it. Returns (certificate,
    key, whether the pair was reused)."""
    try:
        directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory.mkdir(mode=0o700, exist_ok=True)
    except FileExistsError as error:
        if not os.path.lexists(directory):
            _refuse_to_start(
                f"{directory} cannot be created: {error.filename} is in the way, and is"
                " not a directory (a symbolic link to nothing or to a file counts)."
            )
        # Something not a directory is at `directory` itself; refused just below.
    refuse_unsafe_certificate_directory(directory)
    certfile, keyfile = directory / CERTIFICATE_FILE, directory / KEY_FILE
    moment = now or datetime.datetime.now(datetime.UTC)
    if _certificate_reusable(certfile, keyfile, certificate_hosts(extra), moment):
        return certfile, keyfile, True
    certfile, keyfile = write_certificate(directory, extra)
    return certfile, keyfile, False


def request_host(scope: Scope) -> str | None:
    """The host name of a request's `Host` header, lowercased, an IPv6 address
    without brackets; None when there is none or it does not parse as a host and an
    optional port."""
    value = MutableHeaders(scope=scope).get("host", "")
    try:
        parts = urlsplit(f"//{value}")
        parts.port  # noqa: B018 - raises ValueError for a port that is not a number
    except ValueError:
        return None
    if parts.username is not None or parts.password is not None:
        return None
    return parts.hostname or None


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
    """The app with the demo's switcher and automatic session. `principals` maps a
    view to the seeded user's principal_idx and role ceiling. A request whose
    `Host` (`request_host`) is not one of `hosts` is answered 400: every visitor
    gets a seeded user's session, so a page on another site that points its own name
    at this address must not reach it."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        principals: dict[str, tuple[int, list[str]]],
        hosts: list[str],
    ) -> None:
        self.app = app
        self.principals = principals
        self.tokens: dict[str, str] = {}
        self.lock = asyncio.Lock()
        self.hosts = frozenset(hosts)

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
        if scope["type"] in ("http", "websocket") and request_host(scope) not in self.hosts:
            if scope["type"] == "http":
                await _respond(
                    send, 400, [(b"content-type", b"text/plain")], b"Invalid host header"
                )
            else:
                await send({"type": "websocket.close", "code": 1008})
            return
        await self._serve(scope, receive, send)

    async def _serve(self, scope: Scope, receive: Receive, send: Send) -> None:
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
            cookie = f"{DEMO_COOKIE}={view}.{language}; {_DEMO_COOKIE_ATTRIBUTES}"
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
                        f"{DEMO_COOKIE}={ANONYMOUS}.{language}; {_DEMO_COOKIE_ATTRIBUTES}",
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
    parser = argparse.ArgumentParser(prog="demo", description=__doc__.split("\n\n")[0])
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument(
        "--bind-address",
        default=DEFAULT_BIND_ADDRESS,
        help=f"the address to listen on (default {DEFAULT_BIND_ADDRESS}, this machine only)",
    )
    parser.add_argument(
        "--allowed-hosts",
        type=allowed_hosts_argument,
        default="",
        help=(
            "comma-separated host names or addresses that browsers reach the demo by,"
            f" besides {', '.join(sorted(LOOPBACK_HOST_NAMES))}; the first is the"
            " demo's address, and the certificate names them all"
        ),
    )
    parser.add_argument(
        "--public-port",
        type=int,
        help="the port browsers reach the demo on, when it is not --port (a container's"
        " published port)",
    )
    certificate = parser.add_mutually_exclusive_group()
    certificate.add_argument(
        "--certificate-directory",
        type=Path,
        help="the directory the certificate and its key are kept in and reused from"
        " (default $XDG_CACHE_HOME/qiita-demo, else ~/.cache/qiita-demo; docs/testing.md)",
    )
    certificate.add_argument(
        "--new-certificate",
        action="store_true",
        help="write a new certificate at each start into the demo's temporary directory,"
        " removed when it stops, instead of keeping one (make demo-docker)",
    )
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

    hosts = allowed_hosts(args.allowed_hosts)
    kept: tuple[Path, Path, bool] | None = None
    if not args.new_certificate:
        # Before the database, so a refused directory exits 2 having changed nothing.
        kept_directory = args.certificate_directory or default_certificate_directory(os.environ)
        kept = kept_certificate(kept_directory, args.allowed_hosts)
    url, principals = asyncio.run(_prepare(args.migrations_dir))
    # uvicorn stops on SIGTERM, restores the handler it found and raises the signal
    # again; with the default handler the process would end there, before the
    # `finally` blocks below. Installed before the temporary directory is made, and
    # the handler found is put back on return.
    previous_handler = signal.signal(signal.SIGTERM, _exit_on_sigterm)
    try:
        # The control plane's scratch (also its ingest root) and, with
        # `--new-certificate`, the certificate's directory sit side by side, so the
        # key is under neither of the app's paths.
        work = Path(tempfile.mkdtemp(prefix="qiita-demo-"))
        try:
            if kept is None:
                certfile, keyfile = write_certificate(work / "tls", args.allowed_hosts)
                note = f"new, in {certfile.parent}, removed when the demo stops"
            else:
                certfile, keyfile, reused = kept
                note = f"{'reused' if reused else 'new'}, kept in {certfile.parent}"
            _serve(args, url, principals, hosts, work, (certfile, keyfile, note))
        finally:
            _remove_directory(work, holds_key=kept is None)
    finally:
        signal.signal(signal.SIGTERM, previous_handler)


def _remove_directory(directory: Path, *, holds_key: bool) -> None:
    """Remove `directory` and what is in it. Writes to stderr each path that could
    not be removed; when `holds_key` (`--new-certificate` writes the key there), the
    message adds that the certificate's key may be among them. A path already gone,
    the directory itself included, is not reported."""
    failures: list[str] = []

    def record(function: object, path: str, error: BaseException) -> None:
        if not isinstance(error, FileNotFoundError):
            failures.append(f"  {path}: {error}")

    shutil.rmtree(directory, onexc=record)
    if failures:
        key_note = " (the certificate's key may be among them)" if holds_key else ""
        sys.stderr.write(
            f"The demo could not remove all of its temporary directory {directory};"
            f" remove these by hand{key_note}:\n" + "".join(f"{line}\n" for line in failures)
        )


def _exit_on_sigterm(signum: int, frame: object) -> None:
    raise SystemExit(128 + signum)


def _serve(
    args: argparse.Namespace,
    url: str,
    principals: dict[str, tuple[int, list[str]]],
    hosts: list[str],
    work: Path,
    certificate: tuple[Path, Path, str],
) -> None:
    """Run the control plane wrapped in `DemoApp` until it stops. `certificate` is
    the (certificate, key) pair it serves and what the startup line says of it."""
    import uvicorn

    from .local_stack import closed_grpc_url, local_env, local_process_env, reserve_closed_port

    certfile, keyfile, note = certificate
    # Kept open while the demo runs (`local_stack.reserve_closed_port`).
    data_plane = reserve_closed_port()
    settings = local_env(
        database=url,
        scratch=work / "scratch",
        contact_email=DEMO_CONTACT_EMAIL,
        data_plane_url=closed_grpc_url(data_plane),
    )
    # `GET /terms` names the page's address from it.
    address = public_url(args.allowed_hosts, args.public_port or args.port)
    settings["QIITA_ENDPOINT_URL"] = address
    environment = local_process_env(os.environ, settings)
    os.environ.clear()
    os.environ.update(environment)

    from qiita_control_plane.main import app

    # The About page's references, from the repo (`bibliography.BIBLIOGRAPHY_PATH` is
    # where the deploy puts them).
    app.state.bibliography_path = args.bibliography

    print(
        f"Qiita demo: {address}/  (https only, with a self-signed certificate the"
        f" browser warns about: {note}; listening on"
        f" {args.bind_address}:{args.port}, answering {', '.join(hosts)}; Ctrl-C stops"
        " it)",
        flush=True,
    )
    try:
        uvicorn.run(
            DemoApp(app, principals=principals, hosts=hosts),
            host=args.bind_address,
            port=args.port,
            ssl_certfile=str(certfile),
            ssl_keyfile=str(keyfile),
            log_level="warning",
        )
    finally:
        data_plane.close()


if __name__ == "__main__":
    main()

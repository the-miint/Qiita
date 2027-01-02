"""A control plane against a database of its own, for the browser tier (on this
machine, against the test Postgres; `main` is what it starts) and the demo (in
`make demo`'s container, against the compose file's Postgres; `testing.demo`).

`fresh_database` drops and recreates a named database next to the test database
(`postgres.resolve_postgres_url`) and runs the migrations into it; it refuses a
Postgres other than one on this machine or, in the demo's container, the compose
file's (`refuse_remote_postgres`). `local_env` is the environment
`Settings.from_env` needs, with generated keys, and `local_process_env` the whole
environment such a control plane runs with: a few inherited variables and nothing
else from the caller's. `reserve_closed_port` gives the data plane's address one
that nothing listens on. `write_tls_files` writes a self-signed certificate
for the given host names and addresses, so the pages' `Secure` cookies can be
served over https.
"""

from __future__ import annotations

import base64
import datetime
import ipaddress
import os
import secrets
import socket
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse, urlunparse

import asyncpg
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from qiita_common.api_paths import LOOPBACK_HOST, LOOPBACK_HOST_NAMES

from .postgres import resolve_postgres_url, run_migrations

# The demo's Postgres service in its compose file
# (`qiita-control-plane/tests/_demo/docker-compose.yml`), a name only that compose
# network resolves. It counts as local only where the demo's image sets
# `DEMO_CONTAINER_VARIABLE` to "1".
DEMO_COMPOSE_POSTGRES_HOST = "demo-postgres"
DEMO_CONTAINER_VARIABLE = "QIITA_DEMO_CONTAINER"

# What a local control plane inherits from the environment of the process that
# starts it; every other variable it runs with is set by `local_env` and the
# caller. An inherited `DATA_PLANE_URL`, `COMPUTE_ORCHESTRATOR_URL` or
# `CONTENT_LANGUAGE` would connect it to a service of the developer's or change
# what the pages show.
INHERITED_VARIABLES = frozenset({"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ"})


def database_url(name: str) -> str:
    """The URL of database `name` on the test Postgres."""
    parsed = urlparse(resolve_postgres_url())
    return urlunparse(parsed._replace(path=f"/{name}"))


def local_postgres_hosts(environ: Mapping[str, str]) -> frozenset[str]:
    """The Postgres host names `fresh_database` may drop and create a database on:
    `LOOPBACK_HOST_NAMES`, plus the demo's compose service inside its container."""
    if environ.get(DEMO_CONTAINER_VARIABLE) == "1":
        return LOOPBACK_HOST_NAMES | {DEMO_COMPOSE_POSTGRES_HOST}
    return LOOPBACK_HOST_NAMES


def postgres_hosts(url: str, environ: Mapping[str, str]) -> list[str]:
    """The hosts a connection to `url` may use: the URL's own host, then each of its
    `host` parameters (comma-separated); with none, `PGHOST`'s. A Unix-socket
    directory is given as its path. Empty when neither names one: the client then
    uses this machine's default socket directories or localhost."""
    parsed = urlparse(url)
    hosts: list[str] = []
    netloc_host = unquote(parsed.netloc.rpartition("@")[2])
    if netloc_host.startswith("/"):
        hosts.append(netloc_host)
    elif parsed.hostname:
        hosts.append(parsed.hostname)
    for value in parse_qs(parsed.query).get("host", []):
        hosts.extend(host for host in value.split(",") if host)
    if not hosts:
        hosts.extend(host for host in environ.get("PGHOST", "").split(",") if host)
    return hosts


def refuse_remote_postgres(url: str, environ: Mapping[str, str]) -> None:
    """Raise unless every host `url` may connect to (`postgres_hosts`) is a Unix
    socket directory or one of `local_postgres_hosts`."""
    allowed = local_postgres_hosts(environ)
    remote = [
        host
        for host in postgres_hosts(url, environ)
        if not host.startswith("/") and host.lower() not in allowed
    ]
    if remote:
        raise RuntimeError(
            f"refusing to drop and create a database on the Postgres at"
            f" {', '.join(repr(host) for host in remote)} (QIITA_TEST_POSTGRES_URL):"
            f" only a Postgres on this machine (a Unix socket, or"
            f" {', '.join(sorted(allowed))}) is used for a local control plane"
        )


async def fresh_database(name: str, migrations_dir: Path) -> str:
    """Drop and recreate database `name` on the test Postgres, migrate it, and return
    its URL. Refuses a Postgres that is not local (`refuse_remote_postgres`)."""
    url = database_url(name)
    refuse_remote_postgres(url, os.environ)
    admin_url = urlunparse(urlparse(url)._replace(path="/postgres"))
    conn = await asyncpg.connect(admin_url)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
    finally:
        await conn.close()
    run_migrations(url, migrations_dir)
    return url


def reserve_closed_port() -> socket.socket:
    """A TCP socket bound to a free port on `LOOPBACK_HOST` that never listens. While it
    stays open, no other socket can bind the port, so nothing listens there and a
    connection to it fails (refused on Linux; on macOS it times out). The caller
    keeps it open for as long as the address is used."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((LOOPBACK_HOST, 0))
    return sock


def closed_grpc_url(sock: socket.socket) -> str:
    """The `grpc://` address of a socket from `reserve_closed_port`."""
    host, port = sock.getsockname()
    return f"grpc://{host}:{port}"


def local_env(
    *, database: str, scratch: Path, contact_email: str, data_plane_url: str
) -> dict[str, str]:
    """The variables `Settings.from_env` requires, with fresh random keys, for a
    control plane with no orchestrator or mail relay, whose data plane is at
    `data_plane_url` (`closed_grpc_url`, so that the tickets a seed leaves in
    flight are never resumed)."""
    scratch.mkdir(parents=True, exist_ok=True)
    return {
        "DATABASE_URL": database,
        "FLIGHT_TICKET_SIGNING_KEY": base64.b64encode(secrets.token_bytes(32)).decode(),
        "LOGIN_COOKIE_SECRET_KEY": base64.b64encode(secrets.token_bytes(32)).decode(),
        "PATH_SCRATCH": str(scratch),
        "PATH_INGEST_ROOTS": str(scratch),
        "CONTACT_EMAIL": contact_email,
        "DATA_PLANE_URL": data_plane_url,
    }


def local_process_env(inherited: Mapping[str, str], settings: Mapping[str, str]) -> dict[str, str]:
    """The environment of a local control plane: the `INHERITED_VARIABLES` that
    `inherited` sets, then `settings`."""
    env = {name: value for name, value in inherited.items() if name in INHERITED_VARIABLES}
    env.update(settings)
    return env


# The names `write_tls_files` gives the certificate and its key.
CERTIFICATE_FILE = "cert.pem"
KEY_FILE = "key.pem"


def write_tls_files(
    directory: Path,
    *,
    hosts: list[str],
    valid_for: datetime.timedelta = datetime.timedelta(days=2),
) -> tuple[Path, Path]:
    """Write a self-signed certificate and its key for `hosts` (names or IP
    addresses, each an IP or DNS subject alternative name as it parses; the first is
    the subject's common name), valid for `valid_for` from now, into `directory`;
    return (certificate, key) paths. The browser tier tells browsers to accept it
    (Playwright's `ignore_https_errors`); a visitor of the demo accepts it at the
    browser's warning."""
    key = ec.generate_private_key(ec.SECP256R1())
    names: list[x509.GeneralName] = []
    for host in hosts:
        try:
            names.append(x509.IPAddress(ipaddress.ip_address(host)))
        except ValueError:
            names.append(x509.DNSName(host))
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hosts[0])])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + valid_for)
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    directory.mkdir(parents=True, exist_ok=True)
    cert_path = directory / CERTIFICATE_FILE
    key_path = directory / KEY_FILE
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    key_path.chmod(0o600)
    return cert_path, key_path


# The header `main` adds to each `/healthz` answer, holding its `--nonce`, so the
# process that started it can tell that it reached this server.
NONCE_HEADER = "x-local-stack-nonce"


def _with_nonce(app, nonce: str):
    """`app`, with `NONCE_HEADER: nonce` on each `/healthz` answer."""
    from starlette.datastructures import MutableHeaders

    from ..root_paths import HEALTHZ_PATH

    async def wrapped(scope, receive, send):
        if scope["type"] != "http" or scope["path"] != HEALTHZ_PATH:
            await app(scope, receive, send)
            return

        async def send_with_nonce(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)[NONCE_HEADER] = nonce
            await send(message)

        await app(scope, receive, send_with_nonce)

    return wrapped


# Paths that `main`'s server answers as another path, except that a page that moves
# on at once by a meta refresh (status 200) becomes a 303 to the address it moves on
# to, with the same other headers, a cookie that the page sets or clears included.
# The browser tier uses them to show why those answers are pages rather than
# redirects:
# - `HANDOFF_AS_REDIRECT_PATH` is answered as `/auth/handoff`, whose page is the one
#   that a successful browser sign-in ends on (`pages.sign_in.render_sign_in_continue`);
# - `SETTINGS_AS_REDIRECT_PATH` is answered as `/settings`, whose page for a form
#   posted after its session ended is `pages.csrf._sign_in_again`'s.
HANDOFF_AS_REDIRECT_PATH = "/_local-stack/handoff-as-303"
SETTINGS_AS_REDIRECT_PATH = "/_local-stack/settings-as-303"


def _with_pages_as_redirects(app):
    """`app`, answering `HANDOFF_AS_REDIRECT_PATH` and `SETTINGS_AS_REDIRECT_PATH` as
    described there."""
    from qiita_common.api_paths import URL_AUTH_HANDOFF
    from qiita_common.page_paths import PAGE_SETTINGS

    from .html_checks import meta_refresh_location

    answered_as = {
        HANDOFF_AS_REDIRECT_PATH: URL_AUTH_HANDOFF,
        SETTINGS_AS_REDIRECT_PATH: PAGE_SETTINGS,
    }

    async def wrapped(scope, receive, send):
        path = answered_as.get(scope["path"]) if scope["type"] == "http" else None
        if path is None:
            await app(scope, receive, send)
            return
        scope = {**scope, "path": path, "raw_path": path.encode()}
        start: dict = {}
        chunks: list[bytes] = []

        async def as_redirect(message):
            if message["type"] == "http.response.start":
                start.update(message)
                return
            chunks.append(message.get("body", b""))
            if message.get("more_body", False):
                return
            body = b"".join(chunks)
            location = (
                meta_refresh_location(body.decode("utf-8")) if start["status"] == 200 else None
            )
            if location is None:
                await send(start)
                await send({"type": "http.response.body", "body": body})
                return
            headers = [
                (name, value)
                for name, value in start["headers"]
                if name.lower() not in (b"content-length", b"content-type")
            ]
            headers += [(b"location", location.encode()), (b"content-length", b"0")]
            await send({"type": "http.response.start", "status": 303, "headers": headers})
            await send({"type": "http.response.body", "body": b""})

        await app(scope, receive, as_redirect)

    return wrapped


def main(argv: list[str] | None = None) -> None:
    """Serve the deployed app (`qiita_control_plane.main.app`) over https with the
    environment this process was given, reading the About page's references from
    `--bibliography`. It binds a free port on `--host` and writes the port's number
    to `--port-file` once bound; `/healthz` answers carry `--nonce` in
    `NONCE_HEADER`. The address the pages name (`QIITA_ENDPOINT_URL`) is
    `https://<--public-host>:<port>`. It also answers `HANDOFF_AS_REDIRECT_PATH` and
    `SETTINGS_AS_REDIRECT_PATH`.
    The browser tier starts it as a subprocess."""
    import argparse

    import uvicorn

    parser = argparse.ArgumentParser(prog="python -m qiita_control_plane.testing.local_stack")
    parser.add_argument("--host", default=LOOPBACK_HOST)
    parser.add_argument("--port-file", type=Path, required=True)
    parser.add_argument("--nonce", required=True)
    parser.add_argument("--public-host", required=True)
    parser.add_argument("--certfile", type=Path, required=True)
    parser.add_argument("--keyfile", type=Path, required=True)
    parser.add_argument("--bibliography", type=Path, required=True)
    args = parser.parse_args(argv)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((args.host, 0))
    port = sock.getsockname()[1]
    os.environ["QIITA_ENDPOINT_URL"] = f"https://{args.public_host}:{port}"

    from qiita_control_plane.main import app

    app.state.bibliography_path = args.bibliography
    config = uvicorn.Config(
        _with_nonce(_with_pages_as_redirects(app), args.nonce),
        ssl_certfile=str(args.certfile),
        ssl_keyfile=str(args.keyfile),
        log_level="warning",
    )
    partial = args.port_file.with_name(args.port_file.name + ".partial")
    partial.write_text(str(port))
    partial.replace(args.port_file)
    uvicorn.Server(config).run(sockets=[sock])


if __name__ == "__main__":
    main()

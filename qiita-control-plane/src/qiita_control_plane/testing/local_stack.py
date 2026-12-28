"""A control plane on this machine against a database of its own on the test
Postgres, for `make demo` and the browser tier.

`fresh_database` drops and recreates a named database next to the test database
(`postgres.resolve_postgres_url`) and runs the migrations into it. `local_env` is
the environment `Settings.from_env` needs, with generated keys. `write_tls_files`
writes a self-signed certificate for the given host names and addresses, so the
pages' `Secure` cookies can be served over https.
"""

from __future__ import annotations

import base64
import datetime
import ipaddress
import secrets
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import asyncpg
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from .postgres import resolve_postgres_url, run_migrations


def database_url(name: str) -> str:
    """The URL of database `name` on the test Postgres."""
    parsed = urlparse(resolve_postgres_url())
    return urlunparse(parsed._replace(path=f"/{name}"))


async def fresh_database(name: str, migrations_dir: Path) -> str:
    """Drop and recreate database `name` on the test Postgres, migrate it, and return
    its URL."""
    url = database_url(name)
    admin_url = urlunparse(urlparse(url)._replace(path="/postgres"))
    conn = await asyncpg.connect(admin_url)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
    finally:
        await conn.close()
    run_migrations(url, migrations_dir)
    return url


def local_env(*, database: str, scratch: Path, contact_email: str) -> dict[str, str]:
    """The variables `Settings.from_env` requires, with fresh random keys, for a
    control plane with no orchestrator, data plane or mail relay."""
    scratch.mkdir(parents=True, exist_ok=True)
    return {
        "DATABASE_URL": database,
        "FLIGHT_TICKET_SIGNING_KEY": base64.b64encode(secrets.token_bytes(32)).decode(),
        "LOGIN_COOKIE_SECRET_KEY": base64.b64encode(secrets.token_bytes(32)).decode(),
        "PATH_SCRATCH": str(scratch),
        "PATH_INGEST_ROOTS": str(scratch),
        "CONTACT_EMAIL": contact_email,
    }


def write_tls_files(directory: Path, *, hosts: list[str]) -> tuple[Path, Path]:
    """Write a self-signed certificate and its key for `hosts` (names or IP
    addresses) into `directory`; return (certificate, key) paths. Browsers are
    told to accept it (Playwright's `ignore_https_errors`)."""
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
        .not_valid_after(now + datetime.timedelta(days=2))
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    directory.mkdir(parents=True, exist_ok=True)
    cert_path = directory / "cert.pem"
    key_path = directory / "key.pem"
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


def main(argv: list[str] | None = None) -> None:
    """Serve the deployed app (`qiita_control_plane.main.app`) over https with the
    environment this process was given, reading the About page's references from
    `--bibliography`. The browser tier starts it as a subprocess."""
    import argparse

    import uvicorn

    parser = argparse.ArgumentParser(prog="python -m qiita_control_plane.testing.local_stack")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--certfile", type=Path, required=True)
    parser.add_argument("--keyfile", type=Path, required=True)
    parser.add_argument("--bibliography", type=Path, required=True)
    args = parser.parse_args(argv)

    from qiita_control_plane.main import app

    app.state.bibliography_path = args.bibliography
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        ssl_certfile=str(args.certfile),
        ssl_keyfile=str(args.keyfile),
        log_level="warning",
    )


if __name__ == "__main__":
    main()

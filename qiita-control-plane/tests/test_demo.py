"""`make demo`'s entrypoint (`testing.demo`) and the local control plane it shares
with the browser tier (`testing.local_stack`): the demo refuses to start where a
deployed control plane's settings are present, its switcher and automatic session
wrap the app without being part of it, it answers only the host names it is given,
and its view links stay on this host. A local control plane drops and creates its
database only on a local Postgres, inherits only the allowed variables, and nothing
listens at its data plane address (`local_stack.reserve_closed_port`)."""

import datetime
import os
import socket
import subprocess
import sys
from http.cookies import SimpleCookie
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.x509.oid import NameOID
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import LOOPBACK_HOST, LOOPBACK_HOST_NAMES, URL_AUTH_LOGIN
from qiita_common.page_paths import PAGE_LOGOUT
from starlette.responses import HTMLResponse

from qiita_control_plane.testing import demo
from qiita_control_plane.testing.demo import (
    DEMO_COOKIE,
    DEMO_PREFIX,
    DEMO_VIEW_PATH,
    PRODUCTION_VARIABLES,
    DemoApp,
    allowed_hosts,
    allowed_hosts_argument,
    default_certificate_directory,
    kept_certificate,
    production_markers,
    public_url,
    write_certificate,
)
from qiita_control_plane.testing.local_stack import (
    DEMO_COMPOSE_POSTGRES_HOST,
    DEMO_CONTAINER_VARIABLE,
    INHERITED_VARIABLES,
    closed_grpc_url,
    local_env,
    local_process_env,
    postgres_hosts,
    refuse_remote_postgres,
    reserve_closed_port,
)


@pytest.mark.parametrize("name", PRODUCTION_VARIABLES)
def test_each_production_variable_refuses_the_demo(tmp_path, monkeypatch, capsys, name):
    env_file = tmp_path / "control-plane.env"
    assert production_markers({name: "x"}, env_file) == [name]
    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", env_file)
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv(name, "set-by-the-deploy")

    def must_not_run(*args, **kwargs):
        raise AssertionError("the demo touched the database before refusing")

    monkeypatch.setattr(demo, "_prepare", must_not_run)
    with pytest.raises(SystemExit) as exit_info:
        demo.main([])
    assert exit_info.value.code == 2
    assert name in capsys.readouterr().err


def test_the_deploy_hosts_environment_file_refuses_the_demo(tmp_path):
    env_file = tmp_path / "control-plane.env"
    env_file.write_text("")
    assert production_markers({}, env_file) == [str(env_file)]


def test_an_empty_or_blank_environment_lets_the_demo_start(tmp_path):
    env_file = tmp_path / "absent.env"
    assert production_markers({}, env_file) == []
    assert production_markers({name: "" for name in PRODUCTION_VARIABLES}, env_file) == []


def test_the_deployed_app_does_not_import_the_demo():
    """Importing the deployed app, in a fresh interpreter, loads neither the demo nor
    the local control plane's module, and its middleware holds no demo class."""
    probe = (
        "import sys\n"
        "from qiita_control_plane.main import app\n"
        "assert 'qiita_control_plane.testing.demo' not in sys.modules, 'demo imported'\n"
        "assert 'qiita_control_plane.testing.local_stack' not in sys.modules,"
        " 'local_stack imported'\n"
        "names = [m.cls.__module__ + '.' + m.cls.__qualname__ for m in app.user_middleware]\n"
        "assert names and not [n for n in names if 'demo' in n.lower()], names\n"
        "paths = [getattr(route, 'path', '') for route in app.routes]\n"
        f"assert paths and not [p for p in paths if p.startswith({DEMO_PREFIX!r})], paths\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, timeout=120
    )
    assert result.returncode == 0, result.stderr


async def _page(request):
    return HTMLResponse(
        "<!DOCTYPE html><html><head><title>t</title></head><body><p>x</p></body></html>"
    )


def _client(host: str = "localhost:8765", extra_hosts: str = "") -> AsyncClient:
    from starlette.applications import Starlette
    from starlette.routing import Route

    inner = Starlette(routes=[Route("/about", _page)])
    app = DemoApp(inner, principals={}, hosts=allowed_hosts(extra_hosts))
    return AsyncClient(transport=ASGITransport(app=app), base_url=f"http://{host}")


async def test_the_switcher_is_put_at_the_top_of_each_page():
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous.es-MX")
        response = await client.get("/about")
    body = response.text
    assert body.index('<link rel="stylesheet" href="/_demo/demo.css">') < body.index("</head>")
    assert body.index('<nav class="demo-switch" lang="en"') < body.index("<p>x</p>")
    assert 'href="/_demo/view?as=admin&amp;lang=es-MX&amp;next=%2Fabout"' in body
    assert response.headers["content-length"] == str(len(response.content))


@pytest.mark.parametrize(
    ("next_path", "location"),
    [
        ("/study?q=soil", "/study?q=soil"),
        ("//evil.example", "/"),
        ("https://evil.example", "/"),
        ("/\t/evil.example", "/"),
        ("/\n/evil.example", "/"),
        ("/\r\nSet-Cookie: x=1", "/"),
        ("/%2F%2Fevil.example", "/"),
        ("/\\evil.example", "/"),
    ],
)
async def test_a_view_link_sets_the_view_and_stays_on_this_host(next_path, location):
    async with _client() as client:
        response = await client.get(
            DEMO_VIEW_PATH, params={"as": "admin", "lang": "es-MX", "next": next_path}
        )
    assert (response.status_code, response.headers["location"]) == (303, location)
    assert response.headers["set-cookie"].startswith(f"{DEMO_COOKIE}=admin.es-MX;")


def _demo_cookie(set_cookie: str) -> dict[str, str | bool]:
    """The value and attributes of the demo's cookie in a `Set-Cookie` header."""
    morsel = SimpleCookie(set_cookie)[DEMO_COOKIE]
    return {
        "value": morsel.value,
        "path": morsel["path"],
        "samesite": morsel["samesite"],
        "httponly": morsel["httponly"],
        "secure": morsel["secure"],
    }


async def test_the_view_cookie_is_secure_when_set_and_when_signing_out():
    """Both places that set the demo's cookie, a view link and a sign-out, set it
    `Secure`, `HttpOnly` and `SameSite=Lax` for the whole site."""
    async with _client() as client:
        chosen = await client.get(DEMO_VIEW_PATH, params={"as": "anonymous", "lang": "es-MX"})
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous.es-MX")
        signed_out = await client.post(PAGE_LOGOUT)
    attributes = {"path": "/", "samesite": "Lax", "httponly": True, "secure": True}
    assert _demo_cookie(chosen.headers["set-cookie"]) == {"value": "anonymous.es-MX", **attributes}
    assert _demo_cookie(signed_out.headers["set-cookie"]) == {
        "value": "anonymous.es-MX",
        **attributes,
    }


async def test_an_unknown_view_is_refused():
    async with _client() as client:
        response = await client.get(DEMO_VIEW_PATH, params={"as": "root", "lang": "en-US"})
    assert response.status_code == 400


async def test_a_sign_in_link_switches_to_the_seeded_users_view():
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous.es-MX")
        response = await client.get(URL_AUTH_LOGIN, params={"next": "/ticket/3"})
    assert response.status_code == 303
    assert response.headers["location"] == f"{DEMO_VIEW_PATH}?as=user&lang=es-MX&next=%2Fticket%2F3"


async def test_a_sign_in_link_to_another_host_switches_to_the_home_page():
    async with _client() as client:
        response = await client.get(URL_AUTH_LOGIN, params={"next": "/\t/evil.example"})
    assert response.headers["location"] == f"{DEMO_VIEW_PATH}?as=user&lang=en-US&next=%2F"


@pytest.mark.parametrize(
    "host",
    ["localhost:8765", "127.0.0.1:8765", "localhost", "[::1]:8765", "[::1]", "LOCALHOST:8765"],
)
async def test_the_local_host_names_are_answered(host):
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous.en-US")
        response = await client.get("/about", headers={"host": host})
    assert response.status_code == 200


@pytest.mark.parametrize(
    "host",
    [
        "evil.example",
        "evil.example:8765",
        "192.168.1.20:8765",
        "localhost:1@evil.example",
        "localhost@evil.example",
        "localhost:port",
        "[::1",
        "::1",
        "",
    ],
)
async def test_another_host_name_is_refused(host):
    async with _client() as client:
        response = await client.get("/about", headers={"host": host})
        view = await client.get(
            DEMO_VIEW_PATH, params={"as": "admin", "lang": "en-US"}, headers={"host": host}
        )
    assert (response.status_code, response.text) == (400, "Invalid host header")
    assert view.status_code == 400
    assert "set-cookie" not in view.headers


@pytest.mark.parametrize("host", ["demo-box.lan:8765", "Demo-Box.LAN", "[fd00::20]:8765"])
async def test_a_host_name_given_to_the_demo_is_answered(host):
    async with _client(extra_hosts="Demo-Box.lan, 192.168.1.20, [FD00::20]") as c:
        c.cookies.set(DEMO_COOKIE, "anonymous.en-US")
        response = await c.get("/about", headers={"host": host})
    assert response.status_code == 200


def test_names_and_addresses_are_accepted_as_allowed_hosts():
    value = (
        " Demo-Box.lan, 192.168.1.20 ,, [FD00::20], fd00::21, xn--mnchen-3ya.lan, a, box.0xg, 1.lan"
    )
    assert allowed_hosts_argument(value) == value


@pytest.mark.parametrize(
    ("value", "named", "problem"),
    [
        ("demo-box.lan, host.lan:8765", "host.lan:8765", "leave out the port"),
        ("192.168.1.20:8765", "192.168.1.20:8765", "leave out the port"),
        ("münchen.lan", "münchen.lan", "not ASCII"),
        ("*.lan", "*.lan", "a wildcard"),
        ("user@host.lan", "user@host.lan", "leave out the port, user"),
        ("host.lan/x", "host.lan/x", "leave out the port, user and path"),
        ("fe80::1%en0", "fe80::1%en0", "with a zone"),
        ("host_name.lan", "host_name.lan", "not a host name"),
        ("-host.lan", "-host.lan", "not a host name"),
        ("host..lan", "host..lan", "not a host name"),
        ("a" * 64 + ".lan", "a" * 64 + ".lan", "not a host name"),
        ("192.168.1", "192.168.1", "read as an IPv4 address"),
        ("010.001.001.001", "010.001.001.001", "not an IPv4 address the demo accepts"),
        ("256.1.1.1", "256.1.1.1", "not an IPv4 address the demo accepts"),
        ("1.2.3.4.5", "1.2.3.4.5", "not an IPv4 address the demo accepts"),
        ("0x7f.0.0.1", "0x7f.0.0.1", "read as an IPv4 address"),
        ("0x7f.1", "0x7f.1", "read as an IPv4 address"),
        ("127.1", "127.1", "read as an IPv4 address"),
        ("box.0X1F", "box.0x1f", "read as an IPv4 address"),
        ("12", "12", "read as an IPv4 address"),
    ],
)
def test_an_allowed_host_the_demo_cannot_answer_exits_2_before_the_database(
    monkeypatch, tmp_path, capsys, value, named, problem
):
    """An `--allowed-hosts` entry with a port, a user, a path, a wildcard, a zone, a
    name that is not ASCII or not a host name, a dotted-decimal address `ipaddress`
    rejects, or one ending in a number: `main` exits with status 2, naming it, before
    it recreates the database."""
    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", tmp_path / "absent.env")
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)

    async def prepare(migrations_dir):
        raise AssertionError("the database was prepared")

    monkeypatch.setattr(demo, "_prepare", prepare)
    with pytest.raises(SystemExit) as exited:
        demo.main([f"--allowed-hosts={value}"])
    assert exited.value.code == 2
    error = capsys.readouterr().err
    assert f"argument --allowed-hosts: {named!r} is" in error
    assert problem in error
    if problem.startswith("not an IPv4"):
        assert "read as an IPv4 address" not in error
        assert "dotted four-part form" not in error


def test_the_allowed_hosts_are_the_loopback_names_then_the_given_ones():
    assert allowed_hosts(" Demo-Box.lan, 192.168.1.20 ,, [FD00::20], localhost") == [
        *sorted(LOOPBACK_HOST_NAMES),
        "demo-box.lan",
        "192.168.1.20",
        "fd00::20",
    ]


@pytest.mark.parametrize(
    ("extra", "port", "url"),
    [
        ("", 8765, "https://localhost:8765"),
        ("192.168.1.20, demo-box.lan", 9000, "https://192.168.1.20:9000"),
        ("Demo-Box.lan", 8765, "https://demo-box.lan:8765"),
        ("[fd00::20]", 8765, "https://[fd00::20]:8765"),
        ("fd00::20", 8765, "https://[fd00::20]:8765"),
    ],
)
def test_the_address_is_https_at_the_first_allowed_host_and_the_port_browsers_use(extra, port, url):
    assert public_url(extra, port) == url


def _certificate_names(path: Path) -> tuple[set[str], set[str]]:
    """The DNS names and the IP addresses (as text) of the certificate at `path`."""
    cert = x509.load_pem_x509_certificate(path.read_bytes())
    names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    return (
        set(names.get_values_for_type(x509.DNSName)),
        {str(address) for address in names.get_values_for_type(x509.IPAddress)},
    )


def test_the_certificate_names_every_allowed_host(tmp_path):
    """Each allowed host is a subject alternative name: a name as a DNS name, an
    address (IPv6 given with or without brackets) as an IP address. The first given
    host is the common name, and the certificate is valid from now for
    `CERTIFICATE_VALIDITY`."""
    certfile, keyfile = write_certificate(tmp_path, "Demo-Box.lan, 192.168.1.20, [FD00::20]")
    assert _certificate_names(certfile) == (
        {"localhost", "demo-box.lan"},
        {"127.0.0.1", "::1", "192.168.1.20", "fd00::20"},
    )
    cert = x509.load_pem_x509_certificate(certfile.read_bytes())
    assert cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value == "demo-box.lan"
    lifetime = cert.not_valid_after_utc - cert.not_valid_before_utc
    assert (
        demo.CERTIFICATE_VALIDITY
        <= lifetime
        <= demo.CERTIFICATE_VALIDITY + (datetime.timedelta(minutes=10))
    )
    assert keyfile.stat().st_mode & 0o777 == 0o600


def test_without_allowed_hosts_the_certificate_names_the_loopback_hosts(tmp_path):
    certfile, _ = write_certificate(tmp_path, "")
    assert _certificate_names(certfile) == ({"localhost"}, {"127.0.0.1", "::1"})


def test_main_runs_the_app_with_only_the_allowed_environment(monkeypatch, tmp_path):
    """`main`, with the database preparation and the server stubbed: the control
    plane's environment is the inherited allowlist plus the local settings, the
    demo's address is the first allowed host at the public port, and the server
    listens where `--bind-address` and `--port` say."""
    import uvicorn

    from qiita_control_plane.main import app

    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", tmp_path / "absent.env")
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    # A kept certificate never lands in this user's own cache directory.
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setenv("HOME", "/home/demo-test")
    monkeypatch.setenv("CONTENT_LANGUAGE", "es-MX")
    monkeypatch.setenv("DUCKLAKE_CATALOG_CONNSTR", "postgres://elsewhere/x")
    monkeypatch.setenv("DATA_PLANE_URL", "grpc://elsewhere:50051")

    async def prepare(migrations_dir):
        return "postgresql://qiita:qiita@localhost:5433/qiita_demo", {}

    monkeypatch.setattr(demo, "_prepare", prepare)
    monkeypatch.setattr(demo.tempfile, "mkdtemp", lambda prefix: str(tmp_path / "scratch"))
    ran: dict[str, object] = {}

    def run(application, *, host, port, ssl_certfile, ssl_keyfile, log_level):
        ran.update(
            environ=dict(os.environ),
            host=host,
            port=port,
            app=application,
            certfile=Path(ssl_certfile),
            keyfile=Path(ssl_keyfile),
            key_mode=Path(ssl_keyfile).stat().st_mode & 0o777,
            names=_certificate_names(Path(ssl_certfile)),
        )

    monkeypatch.setattr(uvicorn, "run", run)
    saved_environ = dict(os.environ)
    saved_bibliography = getattr(app.state, "bibliography_path", None)
    try:
        demo.main(
            [
                "--port",
                "8765",
                "--public-port",
                "9000",
                "--allowed-hosts",
                "Demo-Box.lan,192.168.1.20",
                "--certificate-directory",
                str(tmp_path / "kept"),
            ]
        )
    finally:
        os.environ.clear()
        os.environ.update(saved_environ)
        app.state.bibliography_path = saved_bibliography
    environ = ran["environ"]
    assert isinstance(environ, dict)
    assert set(environ) <= INHERITED_VARIABLES | {
        "DATABASE_URL",
        "FLIGHT_TICKET_SIGNING_KEY",
        "LOGIN_COOKIE_SECRET_KEY",
        "PATH_SCRATCH",
        "PATH_INGEST_ROOTS",
        "CONTACT_EMAIL",
        "DATA_PLANE_URL",
        "QIITA_ENDPOINT_URL",
    }
    assert environ["HOME"] == "/home/demo-test"
    assert "CONTENT_LANGUAGE" not in environ
    assert "DUCKLAKE_CATALOG_CONNSTR" not in environ
    assert environ["DATA_PLANE_URL"].startswith(f"grpc://{LOOPBACK_HOST}:")
    assert environ["DATABASE_URL"] == "postgresql://qiita:qiita@localhost:5433/qiita_demo"
    assert environ["PATH_SCRATCH"] == str(tmp_path / "scratch" / "scratch")
    assert environ["QIITA_ENDPOINT_URL"] == "https://demo-box.lan:9000"
    # The certificate and key the server is given are the kept ones, outside the
    # app's scratch and ingest root, and the key is readable by its owner only.
    assert (ran["certfile"], ran["keyfile"]) == (
        tmp_path / "kept" / demo.CERTIFICATE_FILE,
        tmp_path / "kept" / demo.KEY_FILE,
    )
    assert ran["key_mode"] == 0o600
    # The scratch is removed once the server stops; the kept certificate stays.
    assert not (tmp_path / "scratch").exists()
    assert ran["certfile"].exists() and ran["keyfile"].exists()
    assert ran["names"] == (
        {"localhost", "demo-box.lan"},
        {"127.0.0.1", "::1", "192.168.1.20"},
    )
    assert (ran["host"], ran["port"]) == (LOOPBACK_HOST, 8765)
    assert isinstance(ran["app"], DemoApp)
    assert ran["app"].hosts == {*LOOPBACK_HOST_NAMES, "demo-box.lan", "192.168.1.20"}


def test_on_sigterm_main_removes_its_directory_and_exits_143(monkeypatch, tmp_path):
    """uvicorn, stopped by SIGTERM, raises the signal again once it has restored the
    handler it found (the stub below does just that): `main` then exits with status
    143, having removed the directory holding the key and the scratch, and puts back
    the handler it found."""
    import signal

    import uvicorn

    from qiita_control_plane.main import app

    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", tmp_path / "absent.env")
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    # A kept certificate never lands in this user's own cache directory.
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))

    async def prepare(migrations_dir):
        return "postgresql://qiita:qiita@localhost:5433/qiita_demo", {}

    monkeypatch.setattr(demo, "_prepare", prepare)
    work = tmp_path / "work"
    monkeypatch.setattr(demo.tempfile, "mkdtemp", lambda prefix: str(work))
    served: list[Path] = []

    def run(application, **kwargs):
        served.append(Path(kwargs["ssl_keyfile"]))
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(uvicorn, "run", run)
    saved_environ = dict(os.environ)
    saved_bibliography = getattr(app.state, "bibliography_path", None)
    saved_handler = signal.getsignal(signal.SIGTERM)

    def not_replaced(signum, frame):
        raise AssertionError("main left the SIGTERM handler it found")

    # In place of the default handler, which would end this test's process.
    signal.signal(signal.SIGTERM, not_replaced)
    try:
        with pytest.raises(SystemExit) as exited:
            demo.main(["--port", "8765", "--new-certificate"])
        assert signal.getsignal(signal.SIGTERM) is not_replaced
    finally:
        signal.signal(signal.SIGTERM, saved_handler)
        os.environ.clear()
        os.environ.update(saved_environ)
        app.state.bibliography_path = saved_bibliography
    assert served == [work / "tls" / demo.KEY_FILE]
    assert exited.value.code == 128 + signal.SIGTERM
    assert not work.exists()


def _stub_main(monkeypatch, tmp_path) -> dict[str, object]:
    """Stub `main`'s database preparation and server, and point its temporary
    directory at `tmp_path / "work"`; the returned dict gets the server's
    certificate and key paths, names and serial number, and whether `_prepare`
    ran."""
    import uvicorn

    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", tmp_path / "absent.env")
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    # A kept certificate never lands in this user's own cache directory.
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    ran: dict[str, object] = {"prepared": False}

    async def prepare(migrations_dir):
        ran["prepared"] = True
        return "postgresql://qiita:qiita@localhost:5433/qiita_demo", {}

    def run(application, *, ssl_certfile, ssl_keyfile, **kwargs):
        ran.update(certfile=Path(ssl_certfile), keyfile=Path(ssl_keyfile))
        ran["names"] = _certificate_names(Path(ssl_certfile))
        ran["serial"] = _serial(Path(ssl_certfile))

    monkeypatch.setattr(demo, "_prepare", prepare)
    monkeypatch.setattr(demo.tempfile, "mkdtemp", lambda prefix: str(tmp_path / "work"))
    monkeypatch.setattr(uvicorn, "run", run)
    return ran


def _run_main(argv: list[str]) -> None:
    """`demo.main(argv)`, then put back the environment and the app state it leaves
    changed (`main` puts back the SIGTERM handler itself)."""
    from qiita_control_plane.main import app

    saved_environ = dict(os.environ)
    saved_bibliography = getattr(app.state, "bibliography_path", None)
    try:
        demo.main(argv)
    finally:
        os.environ.clear()
        os.environ.update(saved_environ)
        app.state.bibliography_path = saved_bibliography


def test_the_docker_demo_writes_a_new_certificate_into_its_temporary_directory(
    monkeypatch, tmp_path
):
    """With `--new-certificate` (the compose file's command), the certificate is
    written into the temporary directory, a new one at each start, and removed with
    it; the per-user directory is not touched."""
    ran = _stub_main(monkeypatch, tmp_path)
    serials = []
    for _ in range(2):
        _run_main(["--new-certificate"])
        assert ran["certfile"] == tmp_path / "work" / "tls" / demo.CERTIFICATE_FILE
        assert ran["keyfile"] == tmp_path / "work" / "tls" / demo.KEY_FILE
        assert not (tmp_path / "work").exists()
        serials.append(ran["serial"])
    assert serials[0] != serials[1]
    assert not (tmp_path / "cache").exists()


def test_main_handles_sigterm_from_before_its_directory_and_puts_the_handler_back(
    monkeypatch, tmp_path
):
    """`main`'s SIGTERM handler is in place when its temporary directory is made, so
    a SIGTERM then still removes it, and once `main` returns the handler it found is
    back."""
    import signal

    _stub_main(monkeypatch, tmp_path)
    handlers_at_mkdtemp = []

    def mkdtemp(prefix):
        handlers_at_mkdtemp.append(signal.getsignal(signal.SIGTERM))
        return str(tmp_path / "work")

    monkeypatch.setattr(demo.tempfile, "mkdtemp", mkdtemp)

    def found(signum, frame):
        raise AssertionError("SIGTERM reached the handler main found")

    saved_handler = signal.signal(signal.SIGTERM, found)
    try:
        _run_main(["--new-certificate"])
        assert signal.getsignal(signal.SIGTERM) is found
    finally:
        signal.signal(signal.SIGTERM, saved_handler)
    assert handlers_at_mkdtemp == [demo._exit_on_sigterm]


@pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0,
    reason="root removes entries of a mode-500 directory, so nothing is left to name",
)
def test_what_main_cannot_remove_of_its_directory_is_named_on_stderr(monkeypatch, tmp_path, capsys):
    """A temporary directory `main` cannot remove whole (here a directory in it
    that is not writable): `main` names each path left, the key among them, on
    stderr."""
    import uvicorn

    ran = _stub_main(monkeypatch, tmp_path)
    tls = tmp_path / "work" / "tls"

    def run(application, *, ssl_certfile, ssl_keyfile, **kwargs):
        ran["keyfile"] = Path(ssl_keyfile)
        tls.chmod(0o500)

    monkeypatch.setattr(uvicorn, "run", run)
    try:
        _run_main(["--new-certificate"])
    finally:
        if tls.exists():
            tls.chmod(0o700)
    err = capsys.readouterr().err
    assert f"The demo could not remove all of its temporary directory {tmp_path / 'work'}" in err
    assert "the certificate's key may be among them" in err
    assert f"  {tls / demo.KEY_FILE}: " in err
    assert ran["keyfile"] == tls / demo.KEY_FILE


@pytest.mark.parametrize("holds_key", [True, False])
def test_a_removal_failure_mentions_the_key_only_when_the_directory_holds_it(
    monkeypatch, tmp_path, capsys, holds_key
):
    """With the kept certificate (`holds_key` false) the key is not in the temporary
    directory, and the message about what is left does not mention it."""
    left = tmp_path / "work" / "scratch"

    def rmtree(path, *, onexc):
        onexc(os.unlink, str(left), PermissionError(13, "Permission denied"))

    monkeypatch.setattr(demo.shutil, "rmtree", rmtree)
    demo._remove_directory(tmp_path / "work", holds_key=holds_key)
    err = capsys.readouterr().err
    assert f"  {left}: " in err
    assert ("the certificate's key may be among them" in err) is holds_key


@pytest.mark.parametrize(
    ("argv", "holds_key"),
    [([], False), (["--new-certificate"], True)],
    ids=["kept certificate", "new certificate"],
)
def test_main_mentions_the_key_in_a_removal_failure_only_with_a_new_certificate(
    monkeypatch, tmp_path, capsys, argv, holds_key
):
    """With the kept certificate, the key is not in `main`'s temporary directory, so
    what `main` could not remove of it is named without the key note; with
    `--new-certificate` the note is there."""
    _stub_main(monkeypatch, tmp_path)
    left = tmp_path / "work" / "scratch"

    def rmtree(path, *, onexc):
        onexc(os.unlink, str(left), PermissionError(13, "Permission denied"))

    monkeypatch.setattr(demo.shutil, "rmtree", rmtree)
    _run_main(argv)
    err = capsys.readouterr().err
    assert f"The demo could not remove all of its temporary directory {tmp_path / 'work'}" in err
    assert f"  {left}: " in err
    assert ("the certificate's key may be among them" in err) is holds_key


def test_a_temporary_directory_already_gone_is_not_reported(tmp_path, capsys):
    """`shutil.rmtree` hands `onexc` a `FileNotFoundError` when the directory itself
    is missing (someone removed it while the demo ran); that is not reported."""
    demo._remove_directory(tmp_path / "gone", holds_key=True)
    assert capsys.readouterr().err == ""


def test_the_compose_file_asks_for_a_new_certificate():
    import yaml

    compose_file = Path(__file__).parent / "_demo" / "docker-compose.yml"
    compose = yaml.safe_load(compose_file.read_text())
    assert "--new-certificate" in compose["services"]["demo"]["command"]


def test_new_certificate_and_a_certificate_directory_exclude_each_other(tmp_path, capsys):
    with pytest.raises(SystemExit) as exited:
        demo.main(["--new-certificate", "--certificate-directory", str(tmp_path)])
    assert exited.value.code == 2
    assert "not allowed with" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("environ", "relative"),
    [
        ({"XDG_CACHE_HOME": "/var/cache/me"}, None),
        ({"XDG_CACHE_HOME": "relative/cache"}, ".cache/qiita-demo"),
        ({}, ".cache/qiita-demo"),
    ],
)
def test_the_kept_certificate_is_under_the_users_cache_directory(environ, relative):
    expected = Path.home() / relative if relative else Path("/var/cache/me/qiita-demo")
    assert default_certificate_directory(environ) == expected


def _serial(certfile: Path) -> int:
    return x509.load_pem_x509_certificate(certfile.read_bytes()).serial_number


def test_a_kept_certificate_is_written_with_owner_only_modes(tmp_path):
    directory = tmp_path / "cache" / "qiita-demo"
    certfile, keyfile, reused = kept_certificate(directory, "")
    assert not reused
    assert (certfile, keyfile) == (directory / demo.CERTIFICATE_FILE, directory / demo.KEY_FILE)
    assert directory.stat().st_mode & 0o777 == 0o700
    assert keyfile.stat().st_mode & 0o777 == 0o600
    assert _certificate_names(certfile) == ({"localhost"}, {"127.0.0.1", "::1"})


def test_a_kept_directory_another_user_makes_after_the_check_is_not_used(tmp_path, monkeypatch):
    """Another user making the directory just after the ownership check ran (the
    stand-in below makes it with mode 755): the directory already exists by then,
    made with mode 700 by `kept_certificate`, so the key never goes into the other
    user's directory."""
    directory = tmp_path / "qiita-demo"
    check = demo.refuse_unsafe_certificate_directory

    def check_then_another_user_makes_it(path):
        check(path)
        if not path.exists():
            path.mkdir()
            path.chmod(0o755)

    monkeypatch.setattr(
        demo, "refuse_unsafe_certificate_directory", check_then_another_user_makes_it
    )
    _, keyfile, _ = kept_certificate(directory, "")
    assert directory.stat().st_mode & 0o777 == 0o700
    assert keyfile.parent == directory


def test_a_kept_certificate_valid_for_the_hosts_is_reused(tmp_path):
    """The same hosts, a host already named, or fewer hosts: the kept pair is
    reused, unchanged."""
    directory = tmp_path / "qiita-demo"
    certfile, keyfile, _ = kept_certificate(directory, "Demo-Box.lan,192.168.1.20")
    serial, key = _serial(certfile), keyfile.read_bytes()
    for extra in ("Demo-Box.lan,192.168.1.20", "192.168.1.20", "DEMO-BOX.LAN", ""):
        again, again_key, reused = kept_certificate(directory, extra)
        assert reused, extra
        assert (_serial(again), again_key.read_bytes()) == (serial, key)


@pytest.mark.parametrize(
    "extra",
    ["Demo-Box.lan,192.168.1.21", "other.lan", "fd00::20"],
)
def test_a_new_host_gets_a_new_kept_certificate(tmp_path, extra):
    directory = tmp_path / "qiita-demo"
    certfile, _, _ = kept_certificate(directory, "Demo-Box.lan,192.168.1.20")
    serial = _serial(certfile)
    again, _, reused = kept_certificate(directory, extra)
    assert not reused
    assert _serial(again) != serial
    dns_names, addresses = _certificate_names(again)
    for host in demo.certificate_hosts(extra):
        assert host in dns_names | addresses


@pytest.mark.parametrize(
    ("later", "reused"),
    [
        (
            demo.CERTIFICATE_VALIDITY
            - demo.CERTIFICATE_RENEWAL_MARGIN
            - datetime.timedelta(hours=1),
            True,
        ),
        (
            demo.CERTIFICATE_VALIDITY
            - demo.CERTIFICATE_RENEWAL_MARGIN
            + datetime.timedelta(hours=1),
            False,
        ),
        (demo.CERTIFICATE_VALIDITY + datetime.timedelta(days=1), False),
        (-datetime.timedelta(days=1), False),
    ],
)
def test_a_kept_certificate_near_or_past_its_end_is_replaced(tmp_path, later, reused):
    """Reused while valid for at least `CERTIFICATE_RENEWAL_MARGIN` more; replaced
    once that is not so, once expired, and when not yet valid."""
    directory = tmp_path / "qiita-demo"
    certfile, _, _ = kept_certificate(directory, "")
    serial = _serial(certfile)
    now = datetime.datetime.now(datetime.UTC) + later
    again, _, was_reused = kept_certificate(directory, "", now=now)
    assert was_reused is reused
    assert (_serial(again) == serial) is reused


@pytest.mark.parametrize("missing", [demo.CERTIFICATE_FILE, demo.KEY_FILE])
def test_a_missing_kept_file_gets_a_new_pair(tmp_path, missing):
    directory = tmp_path / "qiita-demo"
    certfile, _, _ = kept_certificate(directory, "")
    serial = _serial(certfile)
    (directory / missing).unlink()
    again, keyfile, reused = kept_certificate(directory, "")
    assert not reused
    assert _serial(again) != serial
    assert keyfile.stat().st_mode & 0o777 == 0o600


def test_a_kept_key_that_is_not_the_certificates_gets_a_new_pair(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    kept_certificate(first, "")
    kept_certificate(second, "")
    (first / demo.KEY_FILE).write_bytes((second / demo.KEY_FILE).read_bytes())
    _, _, reused = kept_certificate(first, "")
    assert not reused


@pytest.mark.parametrize(
    ("target", "mode"),
    [("directory", 0o750), ("directory", 0o701), ("key", 0o640), ("key", 0o604)],
)
def test_a_kept_directory_or_key_open_to_others_is_refused(tmp_path, capsys, target, mode):
    """Exit 2 naming the path, and the key is neither used nor replaced."""
    directory = tmp_path / "qiita-demo"
    kept_certificate(directory, "")
    key = (directory / demo.KEY_FILE).read_bytes()
    path = directory if target == "directory" else directory / demo.KEY_FILE
    path.chmod(mode)
    try:
        with pytest.raises(SystemExit) as exited:
            kept_certificate(directory, "")
    finally:
        directory.chmod(0o700)
    assert exited.value.code == 2
    err = capsys.readouterr().err
    assert str(path) in err and f"mode {mode:o}" in err
    assert (directory / demo.KEY_FILE).read_bytes() == key


def test_a_kept_directory_of_another_user_is_refused(tmp_path, monkeypatch, capsys):
    directory = tmp_path / "qiita-demo"
    kept_certificate(directory, "")
    other_uid = os.getuid() + 1
    monkeypatch.setattr(demo.os, "getuid", lambda: other_uid)
    with pytest.raises(SystemExit) as exited:
        kept_certificate(directory, "")
    assert exited.value.code == 2
    assert "not by this user" in capsys.readouterr().err


@pytest.mark.parametrize("target", ["directory", "key"])
def test_a_kept_path_that_is_a_symbolic_link_is_refused(tmp_path, capsys, target):
    real = tmp_path / "real"
    kept_certificate(real, "")
    if target == "directory":
        directory = tmp_path / "linked"
        directory.symlink_to(real)
    else:
        directory = tmp_path / "qiita-demo"
        directory.mkdir(mode=0o700)
        (directory / demo.KEY_FILE).symlink_to(real / demo.KEY_FILE)
    with pytest.raises(SystemExit) as exited:
        kept_certificate(directory, "")
    assert exited.value.code == 2
    assert "symbolic link" in capsys.readouterr().err


@pytest.mark.parametrize("kind", ["regular file", "dangling symbolic link"])
def test_a_kept_path_that_is_not_a_directory_is_refused(tmp_path, capsys, kind):
    """A file or a symbolic link to nothing where the directory goes: exit 2 naming
    the path, nothing written there."""
    directory = tmp_path / "qiita-demo"
    if kind == "regular file":
        directory.write_bytes(b"")
    else:
        directory.symlink_to(tmp_path / "absent")
    with pytest.raises(SystemExit) as exited:
        kept_certificate(directory, "")
    assert exited.value.code == 2
    err = capsys.readouterr().err
    assert f"The demo refuses to start: {directory} is not a directory" in err
    assert not (tmp_path / "absent").exists()


@pytest.mark.parametrize("kind", ["dangling symbolic link", "symbolic link to a file", "file"])
def test_a_parent_path_that_cannot_be_a_directory_is_refused(tmp_path, capsys, kind):
    """A file or a symbolic link to nothing or to a file where the kept directory's
    parent goes: exit 2 naming both paths, not a traceback, nothing written."""
    parent = tmp_path / "cache"
    if kind == "file":
        parent.write_bytes(b"")
    else:
        target = tmp_path / "target"
        if kind == "symbolic link to a file":
            target.write_bytes(b"")
        parent.symlink_to(target)
    directory = parent / "qiita-demo"
    with pytest.raises(SystemExit) as exited:
        kept_certificate(directory, "")
    assert exited.value.code == 2
    err = capsys.readouterr().err
    assert f"The demo refuses to start: {directory} cannot be created: {parent} is in" in err
    assert sorted(p.name for p in tmp_path.iterdir()) == (
        ["cache"] if kind != "symbolic link to a file" else ["cache", "target"]
    )


@pytest.mark.parametrize("mode", [0o777, 0o775, 0o757], ids=["777", "775", "757"])
def test_a_parent_others_can_write_without_the_sticky_bit_is_refused(tmp_path, capsys, mode):
    """Exit 2 naming the parent and its mode; no key is written."""
    parent = tmp_path / "shared"
    parent.mkdir()
    parent.chmod(mode)
    directory = parent / "qiita-demo"
    with pytest.raises(SystemExit) as exited:
        kept_certificate(directory, "")
    assert exited.value.code == 2
    err = capsys.readouterr().err
    assert f"The demo refuses to start: {parent} has mode {mode:o}:" in err
    assert not (directory / demo.KEY_FILE).exists()


def test_a_parent_others_can_write_with_the_sticky_bit_is_accepted(tmp_path):
    parent = tmp_path / "shared"
    parent.mkdir()
    parent.chmod(0o1777)
    assert parent.stat().st_mode & 0o7777 == 0o1777
    _, keyfile, reused = kept_certificate(parent / "qiita-demo", "")
    assert not reused
    assert keyfile.exists()


@pytest.mark.parametrize("cache_mode", [None, 0o755, 0o700], ids=["missing", "755", "700"])
def test_the_default_directory_under_a_home_others_cannot_write_is_accepted(
    tmp_path, monkeypatch, cache_mode
):
    """A home of mode 755, with `~/.cache` missing (then made with mode 700) or
    already there."""
    home = tmp_path / "home"
    home.mkdir()
    home.chmod(0o755)
    if cache_mode is not None:
        (home / ".cache").mkdir()
        (home / ".cache").chmod(cache_mode)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
    directory = default_certificate_directory(os.environ)
    assert directory == home / ".cache" / "qiita-demo"
    _, keyfile, reused = kept_certificate(directory, "")
    assert not reused
    assert keyfile.parent == directory
    expected = 0o700 if cache_mode is None else cache_mode
    assert (home / ".cache").stat().st_mode & 0o777 == expected


def test_a_refused_kept_directory_stops_main_before_the_database(monkeypatch, tmp_path):
    ran = _stub_main(monkeypatch, tmp_path)
    directory = tmp_path / "qiita-demo"
    directory.mkdir(mode=0o700)
    directory.chmod(0o755)
    with pytest.raises(SystemExit) as exited:
        _run_main(["--certificate-directory", str(directory)])
    assert exited.value.code == 2
    assert ran["prepared"] is False


def test_main_reuses_the_kept_certificate_across_starts(monkeypatch, tmp_path):
    """Two starts with the same hosts serve the same certificate; a start with a
    host added serves a new one naming it."""
    ran = _stub_main(monkeypatch, tmp_path)
    kept = tmp_path / "cache" / "qiita-demo"
    _run_main([])
    first = _serial(ran["certfile"])
    assert ran["certfile"] == kept / demo.CERTIFICATE_FILE
    _run_main([])
    assert _serial(ran["certfile"]) == first
    _run_main(["--allowed-hosts", "demo-box.lan"])
    assert _serial(ran["certfile"]) != first
    assert "demo-box.lan" in ran["names"][0]
    assert not (tmp_path / "work").exists()


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://qiita:qiita@localhost:5433/qiita_test",
        "postgresql://qiita:qiita@127.0.0.1:5433/qiita_test",
        "postgresql://qiita:qiita@[::1]:5433/qiita_test",
    ],
)
def test_a_local_postgres_is_used(url):
    refuse_remote_postgres(url, {})


@pytest.mark.parametrize(
    ("url", "environ", "hosts"),
    [
        ("postgresql:///qiita_test?host=/tmp", {}, ["/tmp"]),
        ("postgresql://qiita@/qiita_test?host=/var/run/postgresql", {}, ["/var/run/postgresql"]),
        ("postgresql://%2Ftmp%2Fpg/qiita_test", {}, ["/tmp/pg"]),
        ("postgresql:///qiita_test", {"PGHOST": "/tmp"}, ["/tmp"]),
        ("postgresql:///qiita_test", {}, []),
        ("postgresql://LocalHost:5433/qiita_test", {}, ["localhost"]),
    ],
)
def test_a_local_socket_postgres_is_used(url, environ, hosts):
    assert postgres_hosts(url, environ) == hosts
    refuse_remote_postgres(url, environ)


@pytest.mark.parametrize(
    ("url", "environ", "named"),
    [
        ("postgresql:///qiita_test?host=/tmp,db.example.org", {}, "'db.example.org'"),
        ("postgresql:///qiita_test", {"PGHOST": "db.example.org"}, "'db.example.org'"),
        ("postgresql://localhost/qiita_test?host=10.0.0.5", {}, "'10.0.0.5'"),
    ],
)
def test_a_remote_host_beside_a_socket_or_in_pghost_is_refused_by_name(url, environ, named):
    with pytest.raises(RuntimeError, match="refusing to drop and create a database") as info:
        refuse_remote_postgres(url, environ)
    assert f"Postgres at {named} " in str(info.value)
    assert "None" not in str(info.value)


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://qiita:qiita@db.example.org:5432/qiita",
        "postgresql://qiita:qiita@10.0.0.5:5432/qiita",
        f"postgresql://qiita:qiita@{DEMO_COMPOSE_POSTGRES_HOST}:5432/qiita_test",
    ],
)
def test_a_remote_postgres_is_refused(url):
    with pytest.raises(RuntimeError, match="refusing to drop and create a database"):
        refuse_remote_postgres(url, {})


def test_the_demo_compose_postgres_is_local_only_inside_the_demo_container():
    url = f"postgresql://qiita:qiita@{DEMO_COMPOSE_POSTGRES_HOST}:5432/qiita_test"
    refuse_remote_postgres(url, {DEMO_CONTAINER_VARIABLE: "1"})


async def test_fresh_database_refuses_a_remote_test_postgres_before_connecting(
    monkeypatch, tmp_path
):
    from qiita_control_plane.testing import local_stack

    monkeypatch.setenv("QIITA_TEST_POSTGRES_URL", "postgresql://q:q@db.example.org:5432/q")
    monkeypatch.delenv(DEMO_CONTAINER_VARIABLE, raising=False)

    async def must_not_connect(*args, **kwargs):
        raise AssertionError("connected to the remote Postgres")

    monkeypatch.setattr(local_stack.asyncpg, "connect", must_not_connect)
    with pytest.raises(RuntimeError, match="db.example.org"):
        await local_stack.fresh_database("qiita_demo", tmp_path)


def test_a_local_control_plane_inherits_only_the_allowed_variables(tmp_path):
    sock = reserve_closed_port()
    try:
        settings = local_env(
            database="postgresql://localhost/x",
            scratch=tmp_path,
            contact_email="a@example.org",
            data_plane_url=closed_grpc_url(sock),
        )
    finally:
        sock.close()
    inherited = {
        "PATH": "/usr/bin",
        "HOME": "/home/me",
        "DATA_PLANE_URL": "grpc://localhost:50051",
        "COMPUTE_ORCHESTRATOR_URL": "http://localhost:8001",
        "CONTENT_LANGUAGE": "es-MX",
        "DUCKLAKE_CATALOG_CONNSTR": "postgres://x",
        "MIINT_EXTENSION_DIRECTORY": "/opt/miint",
    }
    env = local_process_env(inherited, settings)
    assert set(env) <= INHERITED_VARIABLES | set(settings)
    assert set(env) == {"PATH", "HOME", *settings}
    assert env["DATA_PLANE_URL"] == settings["DATA_PLANE_URL"] != inherited["DATA_PLANE_URL"]


def test_nothing_listens_at_the_data_plane_address():
    """No other socket can take the port, and a connection to it fails."""
    sock = reserve_closed_port()
    try:
        host, port = closed_grpc_url(sock).removeprefix("grpc://").rsplit(":", 1)
        with socket.socket() as other, pytest.raises(OSError):
            other.bind((host, int(port)))
        with pytest.raises((ConnectionRefusedError, TimeoutError)):
            socket.create_connection((host, int(port)), timeout=1)
    finally:
        sock.close()

"""`make demo`'s entrypoint (`testing.demo`) and the local control plane it shares
with the browser tier (`testing.local_stack`): the demo refuses to start outside its
container (unless the browser tier starts it) and where a deployed control plane's
settings are present, its switcher and automatic session
wrap the app without being part of it, it answers only the host names it is given,
and its view links stay on this host. A local control plane drops and creates its
database only on a local Postgres, inherits only the allowed variables, and nothing
listens at its data plane address (`local_stack.reserve_closed_port`)."""

import datetime
import os
import re
import shlex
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
    VIEWS,
    DemoApp,
    allowed_hosts,
    allowed_hosts_argument,
    production_markers,
    public_url,
    refuse_outside_container,
    write_certificate,
)
from qiita_control_plane.testing.local_stack import (
    CERTIFICATE_FILE,
    DEMO_COMPOSE_POSTGRES_HOST,
    DEMO_CONTAINER_VARIABLE,
    INHERITED_VARIABLES,
    KEY_FILE,
    closed_grpc_url,
    local_env,
    local_process_env,
    postgres_hosts,
    refuse_remote_postgres,
    reserve_closed_port,
)


@pytest.mark.parametrize(
    ("entry_environment", "entry_arguments"),
    [({DEMO_CONTAINER_VARIABLE: "1"}, []), ({}, ["--browser-test-tier"])],
    ids=["in-container", "browser-test-tier"],
)
@pytest.mark.parametrize("name", PRODUCTION_VARIABLES)
def test_each_production_variable_refuses_the_demo(
    tmp_path, monkeypatch, capsys, name, entry_environment, entry_arguments
):
    env_file = tmp_path / "control-plane.env"
    assert production_markers({name: "x"}, env_file) == [name]
    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", env_file)
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv(name, "set-by-the-deploy")
    monkeypatch.delenv(DEMO_CONTAINER_VARIABLE, raising=False)
    for variable, value in entry_environment.items():
        monkeypatch.setenv(variable, value)

    def must_not_run(*args, **kwargs):
        raise AssertionError("the demo touched the database before refusing")

    monkeypatch.setattr(demo, "_prepare", must_not_run)
    with pytest.raises(SystemExit) as exit_info:
        demo.main(entry_arguments)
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
        "from qiita_control_plane.route_walk import walk_routes\n"
        "paths = [route.path for route in walk_routes(app)]\n"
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
        client.cookies.set(DEMO_COOKIE, "anonymous")
        response = await client.get("/about")
    body = response.text
    assert body.index('<link rel="stylesheet" href="/_demo/demo.css">') < body.index("</head>")
    switcher = body.split('<nav class="demo-switch" lang="en"', 1)[1].split("</nav>", 1)[0]
    assert body.index('<nav class="demo-switch"') < body.index("<p>x</p>")
    assert re.findall(r'href="([^"]*)"', switcher) == [
        f"/_demo/view?as={view}&amp;next=%2Fabout" for view in VIEWS
    ]
    assert re.findall(r"<a [^>]*aria-current", switcher) == [
        '<a href="/_demo/view?as=anonymous&amp;next=%2Fabout" aria-current'
    ]
    assert "Language" not in switcher
    assert response.headers["content-length"] == str(len(response.content))


async def _echo_accept_language(request):
    return HTMLResponse(
        "<!DOCTYPE html><html><head><title>t</title></head><body>"
        f"<p>{request.headers.get('accept-language')}</p></body></html>"
    )


@pytest.mark.parametrize("accept_language", ["es-MX,es;q=0.9", None])
async def test_the_browsers_accept_language_reaches_the_app_as_sent(accept_language):
    """The demo leaves the language to the app: the request's `Accept-Language`
    reaches it unchanged, and none is added where the browser sent none."""
    from starlette.applications import Starlette
    from starlette.routing import Route

    inner = Starlette(routes=[Route("/echo", _echo_accept_language)])
    app = DemoApp(inner, principals={}, hosts=allowed_hosts(""))
    headers = {"accept-language": accept_language} if accept_language is not None else {}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as c:
        c.cookies.set(DEMO_COOKIE, "anonymous")
        response = await c.get("/echo", headers=headers)
    assert f"<p>{accept_language}</p>" in response.text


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
        response = await client.get(DEMO_VIEW_PATH, params={"as": "admin", "next": next_path})
    assert (response.status_code, response.headers["location"]) == (303, location)
    assert response.headers["set-cookie"].startswith(f"{DEMO_COOKIE}=admin;")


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
        chosen = await client.get(DEMO_VIEW_PATH, params={"as": "anonymous"})
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous")
        signed_out = await client.post(PAGE_LOGOUT)
    attributes = {"path": "/", "samesite": "Lax", "httponly": True, "secure": True}
    assert _demo_cookie(chosen.headers["set-cookie"]) == {"value": "anonymous", **attributes}
    assert _demo_cookie(signed_out.headers["set-cookie"]) == {"value": "anonymous", **attributes}


async def test_an_unknown_view_is_refused():
    async with _client() as client:
        response = await client.get(DEMO_VIEW_PATH, params={"as": "root"})
    assert response.status_code == 400


async def test_a_sign_in_link_switches_to_the_seeded_users_view():
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous")
        response = await client.get(URL_AUTH_LOGIN, params={"next": "/ticket/3"})
    assert response.status_code == 303
    assert response.headers["location"] == f"{DEMO_VIEW_PATH}?as=user&next=%2Fticket%2F3"


async def test_a_sign_in_link_to_another_host_switches_to_the_home_page():
    async with _client() as client:
        response = await client.get(URL_AUTH_LOGIN, params={"next": "/\t/evil.example"})
    assert response.headers["location"] == f"{DEMO_VIEW_PATH}?as=user&next=%2F"


@pytest.mark.parametrize(
    "host",
    ["localhost:8765", "127.0.0.1:8765", "localhost", "[::1]:8765", "[::1]", "LOCALHOST:8765"],
)
async def test_the_local_host_names_are_answered(host):
    async with _client() as client:
        client.cookies.set(DEMO_COOKIE, "anonymous")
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
        view = await client.get(DEMO_VIEW_PATH, params={"as": "admin"}, headers={"host": host})
    assert (response.status_code, response.text) == (400, "Invalid host header")
    assert view.status_code == 400
    assert "set-cookie" not in view.headers


@pytest.mark.parametrize("host", ["demo-box.lan:8765", "Demo-Box.LAN", "[fd00::20]:8765"])
async def test_a_host_name_given_to_the_demo_is_answered(host):
    async with _client(extra_hosts="Demo-Box.lan, 192.168.1.20, [FD00::20]") as c:
        c.cookies.set(DEMO_COOKIE, "anonymous")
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
    monkeypatch.setenv(DEMO_CONTAINER_VARIABLE, "1")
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
    # The certificate and key the server is given are in the temporary directory,
    # beside the app's scratch and ingest root, not under it, and the key is readable
    # by its owner only. The directory is removed once the server stops.
    assert (ran["certfile"], ran["keyfile"]) == (
        tmp_path / "scratch" / "tls" / CERTIFICATE_FILE,
        tmp_path / "scratch" / "tls" / KEY_FILE,
    )
    assert ran["key_mode"] == 0o600
    assert not (tmp_path / "scratch").exists()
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
    monkeypatch.setenv(DEMO_CONTAINER_VARIABLE, "1")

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
            demo.main(["--port", "8765"])
        assert signal.getsignal(signal.SIGTERM) is not_replaced
    finally:
        signal.signal(signal.SIGTERM, saved_handler)
        os.environ.clear()
        os.environ.update(saved_environ)
        app.state.bibliography_path = saved_bibliography
    assert served == [work / "tls" / KEY_FILE]
    assert exited.value.code == 128 + signal.SIGTERM
    assert not work.exists()


def _serial(certfile: Path) -> int:
    return x509.load_pem_x509_certificate(certfile.read_bytes()).serial_number


def _stub_main(monkeypatch, tmp_path) -> dict[str, object]:
    """Stub `main`'s database preparation and server, and point its temporary
    directory at `tmp_path / "work"`, in the demo's container
    (`DEMO_CONTAINER_VARIABLE` set); the returned dict gets the server's certificate
    and key paths, names and serial number, and whether `_prepare` ran."""
    import uvicorn

    monkeypatch.setattr(demo, "PRODUCTION_ENV_FILE", tmp_path / "absent.env")
    for variable in PRODUCTION_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv(DEMO_CONTAINER_VARIABLE, "1")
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


def test_the_demo_writes_a_new_certificate_into_its_temporary_directory_at_each_start(
    monkeypatch, tmp_path
):
    """The certificate is written into the temporary directory, a new one at each
    start, and removed with it."""
    ran = _stub_main(monkeypatch, tmp_path)
    serials = []
    for _ in range(2):
        _run_main([])
        assert ran["certfile"] == tmp_path / "work" / "tls" / CERTIFICATE_FILE
        assert ran["keyfile"] == tmp_path / "work" / "tls" / KEY_FILE
        assert not (tmp_path / "work").exists()
        serials.append(ran["serial"])
    assert serials[0] != serials[1]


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
        _run_main([])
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
        _run_main([])
    finally:
        if tls.exists():
            tls.chmod(0o700)
    err = capsys.readouterr().err
    assert f"The demo could not remove all of its temporary directory {tmp_path / 'work'}" in err
    assert "the certificate's key may be among them" in err
    assert f"  {tls / KEY_FILE}: " in err
    assert ran["keyfile"] == tls / KEY_FILE


def test_a_temporary_directory_already_gone_is_not_reported(tmp_path, capsys):
    """`shutil.rmtree` hands `onexc` a `FileNotFoundError` when the directory itself
    is missing (someone removed it while the demo ran); that is not reported."""
    demo._remove_directory(tmp_path / "gone")
    assert capsys.readouterr().err == ""


def _demo_image_environment() -> dict[str, str]:
    """The variables the demo's Dockerfile sets with `ENV NAME=VALUE ...` lines."""
    dockerfile = Path(__file__).parent / "_demo" / "Dockerfile"
    found: dict[str, str] = {}
    for line in dockerfile.read_text().splitlines():
        if line.startswith("ENV "):
            for pair in shlex.split(line.removeprefix("ENV ")):
                name, _, value = pair.partition("=")
                found[name] = value
    return found


def test_the_demo_container_carries_the_container_mark():
    """The compose file's demo service is built from the Dockerfile that sets
    `DEMO_CONTAINER_VARIABLE` to "1", and its own environment leaves the variable as
    the image sets it."""
    import yaml

    demo_dir = Path(__file__).parent / "_demo"
    compose = yaml.safe_load((demo_dir / "docker-compose.yml").read_text())
    service = compose["services"]["demo"]
    built_from = (demo_dir / service["build"]["context"] / service["build"]["dockerfile"]).resolve()
    assert built_from == (demo_dir / "Dockerfile").resolve()
    assert _demo_image_environment().get(DEMO_CONTAINER_VARIABLE) == "1"
    assert DEMO_CONTAINER_VARIABLE not in service.get("environment", {})


@pytest.mark.parametrize("mark", [None, "", "0", "true"], ids=["unset", "empty", "0", "true"])
def test_outside_the_container_the_demo_refuses_before_anything_else(
    monkeypatch, tmp_path, capsys, mark
):
    """Without the container's mark ("1" exactly) or `--browser-test-tier`, `main`
    exits with status 2, naming the variable and `make demo`, before the production
    check (a production variable set here is not named), the database and the
    temporary directory."""
    ran = _stub_main(monkeypatch, tmp_path)
    if mark is None:
        monkeypatch.delenv(DEMO_CONTAINER_VARIABLE, raising=False)
    else:
        monkeypatch.setenv(DEMO_CONTAINER_VARIABLE, mark)
    monkeypatch.setenv("DATABASE_URL", "postgresql://deployed/qiita")

    def mkdtemp(prefix):
        raise AssertionError("the temporary directory was made")

    monkeypatch.setattr(demo.tempfile, "mkdtemp", mkdtemp)
    with pytest.raises(SystemExit) as exited:
        _run_main([])
    assert exited.value.code == 2
    err = capsys.readouterr().err
    assert err.startswith("The demo refuses to start: it runs only in its container")
    assert f"{DEMO_CONTAINER_VARIABLE}=1" in err
    assert "`make demo`" in err
    assert "DATABASE_URL" not in err
    assert ran["prepared"] is False


@pytest.mark.parametrize(
    ("environ", "argv"),
    [({DEMO_CONTAINER_VARIABLE: "1"}, []), ({}, ["--browser-test-tier"])],
    ids=["in the container", "browser tier"],
)
def test_the_demo_starts_in_its_container_or_for_the_browser_tier(
    monkeypatch, tmp_path, environ, argv
):
    ran = _stub_main(monkeypatch, tmp_path)
    monkeypatch.delenv(DEMO_CONTAINER_VARIABLE, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    _run_main(argv)
    assert ran["prepared"] is True
    assert ran["certfile"] == tmp_path / "work" / "tls" / CERTIFICATE_FILE


def test_refuse_outside_container_reads_only_the_mark_and_the_switch(capsys):
    refuse_outside_container({DEMO_CONTAINER_VARIABLE: "1"}, browser_test_tier=False)
    refuse_outside_container({}, browser_test_tier=True)
    with pytest.raises(SystemExit) as exited:
        refuse_outside_container({}, browser_test_tier=False)
    assert exited.value.code == 2
    assert DEMO_CONTAINER_VARIABLE in capsys.readouterr().err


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

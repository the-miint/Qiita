"""`make demo`'s entrypoint (`testing.demo`) and the local control plane it shares
with the browser tier (`testing.local_stack`): the demo refuses to start where a
deployed control plane's settings are present, its switcher and automatic session
wrap the app without being part of it, it answers only the host names it is given,
and its view links stay on this host. A local control plane drops and creates its
database only on a local Postgres, inherits only the allowed variables, and its data
plane address refuses connections."""

import socket
import subprocess
import sys

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_AUTH_LOGIN
from starlette.responses import HTMLResponse

from qiita_control_plane.testing import demo
from qiita_control_plane.testing.demo import (
    DEMO_COOKIE,
    DEMO_PREFIX,
    DEMO_VIEW_PATH,
    LOCAL_HOST_NAMES,
    PRODUCTION_VARIABLES,
    DemoApp,
    allowed_hosts,
    production_markers,
)
from qiita_control_plane.testing.local_stack import (
    DEMO_COMPOSE_POSTGRES_HOST,
    DEMO_CONTAINER_VARIABLE,
    INHERITED_VARIABLES,
    closed_grpc_url,
    local_env,
    local_process_env,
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
    """Importing the deployed app, in a fresh interpreter, loads no demo module, and
    its middleware holds no demo class."""
    probe = (
        "import sys\n"
        "from qiita_control_plane.main import app\n"
        "assert 'qiita_control_plane.testing.demo' not in sys.modules, 'demo imported'\n"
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


@pytest.mark.parametrize("host", ["localhost:8765", "127.0.0.1:8765", "localhost"])
async def test_the_local_host_names_are_answered(host):
    async with _client(host=host) as client:
        client.cookies.set(DEMO_COOKIE, "anonymous.en-US")
        response = await client.get("/about")
    assert response.status_code == 200


@pytest.mark.parametrize("host", ["evil.example", "evil.example:8765", "192.168.1.20:8765"])
async def test_another_host_name_is_refused(host):
    async with _client(host=host) as client:
        response = await client.get("/about")
        view = await client.get(DEMO_VIEW_PATH, params={"as": "admin", "lang": "en-US"})
    assert response.status_code == 400
    assert view.status_code == 400
    assert "set-cookie" not in view.headers


async def test_a_host_name_given_to_the_demo_is_answered():
    async with _client(host="demo-box.lan:8765", extra_hosts="demo-box.lan, 192.168.1.20") as c:
        c.cookies.set(DEMO_COOKIE, "anonymous.en-US")
        response = await c.get("/about")
    assert response.status_code == 200
    assert allowed_hosts("demo-box.lan, 192.168.1.20") == [
        *LOCAL_HOST_NAMES,
        "demo-box.lan",
        "192.168.1.20",
    ]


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

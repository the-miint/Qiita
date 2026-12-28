"""`make demo`'s entrypoint (`testing.demo`): it refuses to start where a deployed
control plane's settings are present, its switcher and automatic session wrap the
app without being part of it, and its view links stay on this host."""

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_AUTH_LOGIN
from starlette.responses import HTMLResponse

from qiita_control_plane.testing import demo
from qiita_control_plane.testing.demo import (
    DEMO_COOKIE,
    DEMO_PREFIX,
    DEMO_VIEW_PATH,
    PRODUCTION_VARIABLES,
    DemoApp,
    production_markers,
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


def test_the_deployed_app_has_no_demo_route():
    from qiita_control_plane.main import app

    paths = [getattr(route, "path", "") for route in app.routes]
    assert paths and not [path for path in paths if path.startswith(DEMO_PREFIX)]


async def _page(request):
    return HTMLResponse(
        "<!DOCTYPE html><html><head><title>t</title></head><body><p>x</p></body></html>"
    )


def _client() -> AsyncClient:
    from starlette.applications import Starlette
    from starlette.routing import Route

    inner = Starlette(routes=[Route("/about", _page)])
    app = DemoApp(inner, principals={})
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost")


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
    [("/study?q=soil", "/study?q=soil"), ("//evil.example", "/"), ("https://evil.example", "/")],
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

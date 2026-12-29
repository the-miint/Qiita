"""A route answers only the methods it declares (`route_class.DeclaredMethodsRoute`):
a HEAD to a GET route gets 405 before anything behind the route runs. The static
files and the OpenAPI document are not API routes and answer HEAD."""

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi.routing import APIRoute
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_AUTH_WHOAMI, URL_REFERENCE_PREFIX, URL_STUDY_PUBLIC

from qiita_control_plane.main import app
from qiita_control_plane.root_paths import DOCS_PATH, HEALTHZ_PATH, OPENAPI_PATH, STATIC_PATH
from qiita_control_plane.route_class import DeclaredMethodsRoute
from qiita_control_plane.route_walk import walk_routes

_REFUSED = {"detail": "Method Not Allowed"}


def _client(target: FastAPI) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=target), base_url="http://t")


def test_every_api_route_of_the_app_uses_the_route_class():
    walked = [route for route in walk_routes(app) if isinstance(route.original_route, APIRoute)]
    assert walked
    for route in walked:
        assert isinstance(route.original_route, DeclaredMethodsRoute), (
            f"{sorted(route.methods or ())} {route.path} is a {type(route.original_route)}"
        )


def _recording_app() -> tuple[FastAPI, list[str]]:
    ran: list[str] = []

    def dependency() -> None:
        ran.append("dependency")

    router = APIRouter(prefix="/r", route_class=DeclaredMethodsRoute)

    @router.get("/thing", dependencies=[Depends(dependency)])
    async def thing() -> dict[str, str]:
        ran.append("thing")
        return {}

    @router.api_route("/either", methods=["GET", "HEAD"])
    async def either() -> dict[str, str]:
        ran.append("either")
        return {}

    probe = FastAPI()
    probe.include_router(router, prefix="/p")
    return probe, ran


@pytest.mark.parametrize("method", ["HEAD", "PUT"])
async def test_an_undeclared_method_answers_405_before_the_dependencies_and_the_handler(method):
    probe, ran = _recording_app()
    async with _client(probe) as client:
        response = await client.request(method, "/p/r/thing")
        assert response.status_code == 405
        assert response.headers["allow"] == "GET"
        assert ran == []
        assert (await client.get("/p/r/thing")).status_code == 200
    assert ran == ["dependency", "thing"]


async def test_a_route_declaring_head_answers_it():
    probe, ran = _recording_app()
    async with _client(probe) as client:
        response = await client.head("/p/r/either")
    assert response.status_code == 200
    assert ran == ["either"]


# Without the app's lifespan, a whoami, study or reference handler that ran would
# raise on the missing database pool, and /healthz, which reads nothing, would answer
# 200. At URL_REFERENCE_PREFIX a POST route is declared before the GET route.
@pytest.mark.parametrize(
    "path", [URL_AUTH_WHOAMI, URL_STUDY_PUBLIC, URL_REFERENCE_PREFIX, DOCS_PATH, HEALTHZ_PATH]
)
async def test_a_head_to_a_get_route_of_the_app_answers_405(path):
    async with _client(app) as client:
        response = await client.head(path)
    assert response.status_code == 405
    assert response.headers["allow"] == "GET"
    assert response.headers["content-type"] == "application/json"


async def test_a_put_to_a_get_route_of_the_app_names_only_get():
    async with _client(app) as client:
        response = await client.put(URL_AUTH_WHOAMI)
    assert response.status_code == 405
    assert response.headers["allow"] == "GET"
    assert response.json() == _REFUSED


@pytest.mark.parametrize("path", [f"{STATIC_PATH}/swagger-ui.css", OPENAPI_PATH])
async def test_the_static_files_and_the_openapi_document_answer_head(path):
    async with _client(app) as client:
        got = await client.get(path)
        head = await client.head(path)
    assert got.status_code == head.status_code == 200
    assert head.headers["content-length"] == str(len(got.content))
    assert head.content == b""

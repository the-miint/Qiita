"""Contract test for what fastapi's route walk (`route_walk.walk_routes`) gives the
code that walks an app's routes: every route the app answers with, its path with the
include prefixes, its endpoint, responses that the OpenAPI spec shows, a `matches`
that finds the route the router runs, and the route object the router puts in a
dispatched request's scope.

`error_responses.declare_dependency_errors` writes into the responses of each route
the walk yields; the pages' CSRF check (`pages.csrf._matching_route`) finds, before
routing, the route whose endpoint declares its refused-form answer; and the terms
gate (`auth.terms_gate`) looks a request's route up by its walked path
(`route_walk.dispatched_route_path`). A fastapi release that changes the walk fails
here, by name, rather than leaving routes out of all three.
"""

import importlib
import pkgutil
import re

from fastapi import APIRouter, FastAPI, Request
from fastapi.routing import APIRoute
from httpx import ASGITransport, AsyncClient
from qiita_common.auth_constants import API_PREFIX
from starlette.responses import PlainTextResponse
from starlette.routing import Match, Mount, Route
from starlette.staticfiles import StaticFiles

from qiita_control_plane import routes as api_routes
from qiita_control_plane.main import app
from qiita_control_plane.pages.install import PAGE_ROUTERS
from qiita_control_plane.pages.routing import PageRoute
from qiita_control_plane.root_paths import STATIC_PATH
from qiita_control_plane.route_walk import dispatched_route_path, walk_routes


def _api_routers() -> list[APIRouter]:
    """The routers the modules of `qiita_control_plane.routes` declare, which
    `api_router` includes under API_PREFIX."""
    found: dict[int, APIRouter] = {}
    for module_info in pkgutil.iter_modules(api_routes.__path__):
        module = importlib.import_module(f"{api_routes.__name__}.{module_info.name}")
        for value in vars(module).values():
            if isinstance(value, APIRouter) and value is not api_routes.api_router:
                found[id(value)] = value
    return list(found.values())


def _scope(method: str, path: str, target: FastAPI | None = None) -> dict[str, object]:
    return {
        "type": "http",
        "method": method,
        "path": path,
        "root_path": "",
        "query_string": b"",
        "headers": [],
        "app": target,
    }


def _filled(path: str) -> str:
    return re.sub(r"\{[^}]+\}", "1", path)


def test_the_walk_reaches_every_route_the_included_routers_declare():
    walked = list(walk_routes(app))
    by_route = {id(route.original_route): route for route in walked}
    assert len(by_route) == len(walked), "a route is walked more than once"
    declared = [(API_PREFIX, router) for router in _api_routers()]
    declared += [("", router) for router in PAGE_ROUTERS]
    seen: set[int] = set()
    for prefix, router in declared:
        for route in walk_routes(router):
            found = by_route.get(id(route.original_route))
            assert found is not None, f"{sorted(route.methods)} {prefix}{route.path} is not walked"
            assert found.path == prefix + route.path, (found.path, route.path)
            assert found.methods == route.methods, found.path
            assert found.endpoint is route.endpoint, found.path
            seen.add(id(route.original_route))
    api = {key for key, route in by_route.items() if route.path.startswith(f"{API_PREFIX}/")}
    pages = {key for key, route in by_route.items() if isinstance(route.original_route, PageRoute)}
    assert api and pages
    assert api | pages == seen


def test_every_openapi_operation_is_built_from_a_walked_route():
    spec = app.openapi()
    operations = {
        (path, method.upper()): operation
        for path, item in spec["paths"].items()
        for method, operation in item.items()
    }
    walked = {
        (route.path_format, method): route
        for route in walk_routes(app)
        if isinstance(route.original_route, APIRoute) and route.include_in_schema
        for method in route.methods
    }
    assert operations.keys() == walked.keys()
    for key, route in walked.items():
        assert callable(route.endpoint), key
        assert operations[key]["operationId"] == (route.operation_id or route.unique_id), key


def test_the_spec_shows_every_response_of_each_walked_route():
    spec = app.openapi()
    for route in walk_routes(app):
        if not (isinstance(route.original_route, APIRoute) and route.include_in_schema):
            continue
        for method in route.methods:
            shown = spec["paths"][route.path_format][method.lower()]["responses"]
            missing = {str(status) for status in route.responses} - shown.keys()
            assert not missing, (method, route.path_format, missing)


def test_a_response_written_on_a_walked_route_reaches_the_spec():
    inner = APIRouter(prefix="/inner")

    @inner.get("/thing")
    async def thing() -> dict[str, str]:
        return {}

    outer = APIRouter(prefix="/outer")
    outer.include_router(inner)
    probe = FastAPI()
    probe.include_router(outer)
    route = next(route for route in walk_routes(probe) if route.path == "/outer/inner/thing")
    assert route.endpoint is thing
    route.responses[418] = {"description": "written on the walked route"}
    responses = probe.openapi()["paths"]["/outer/inner/thing"]["get"]["responses"]
    assert responses["418"]["description"] == "written on the walked route"


def test_each_walked_route_matches_its_own_path_and_methods_only():
    for route in walk_routes(app):
        if isinstance(route.original_route, Mount):
            assert route.path == STATIC_PATH
            assert route.matches(_scope("GET", f"{STATIC_PATH}/x"))[0] is Match.FULL
            continue
        path = _filled(route.path)
        for method in route.methods:
            match, child_scope = route.matches(_scope(method, path))
            assert match is Match.FULL, (method, route.path)
            assert child_scope["endpoint"] is route.endpoint, (method, route.path)
        other = next(m for m in ("PUT", "PATCH", "DELETE", "POST", "GET") if m not in route.methods)
        assert route.matches(_scope(other, path))[0] is not Match.FULL, (other, route.path)


async def test_the_first_walked_route_to_match_is_the_one_the_router_runs():
    """Two routes answer POST /a/b: one in a router nested under the prefix /a, one
    in a router without a prefix. Whichever router is included first runs; the walk
    finds the same route first."""
    for first_included in ("nested", "flat"):
        nested = APIRouter()

        @nested.post("/{name}")
        async def by_name() -> str:
            return "nested"

        prefixed = APIRouter(prefix="/a")
        prefixed.include_router(nested)
        flat = APIRouter()

        @flat.post("/a/b")
        async def literal() -> str:
            return "flat"

        probe = FastAPI()
        routers = {"nested": prefixed, "flat": flat}
        probe.include_router(routers[first_included])
        probe.include_router(routers["flat" if first_included == "nested" else "nested"])
        found = next(
            route
            for route in walk_routes(probe)
            if route.matches(_scope("POST", "/a/b", probe))[0] is Match.FULL
        )
        async with AsyncClient(transport=ASGITransport(app=probe), base_url="http://t") as client:
            ran = (await client.post("/a/b")).json()
        assert ran == first_included
        assert found.endpoint is {"nested": by_name, "flat": literal}[first_included]


async def test_the_router_puts_the_walked_original_route_in_the_scope():
    """A dispatched request's `scope["route"]` is the walk's `original_route` of
    the route it went to, which `dispatched_route_path` reads the walked path of."""
    seen: dict[str, object] = {}
    inner = APIRouter(prefix="/inner")

    @inner.get("/thing/{n}")
    async def thing(n: int, request: Request) -> dict[str, str]:
        seen["route"] = request.scope["route"]
        seen["path"] = dispatched_route_path(request)
        return {}

    outer = APIRouter(prefix="/outer")
    outer.include_router(inner)
    probe = FastAPI()
    probe.include_router(outer)
    walked = next(route for route in walk_routes(probe) if route.endpoint is thing)
    async with AsyncClient(transport=ASGITransport(app=probe), base_url="http://t") as client:
        assert (await client.get("/outer/inner/thing/1")).status_code == 200
    assert seen["route"] is walked.original_route
    assert seen["path"] == walked.path == "/outer/inner/thing/{n}"


def test_a_plain_route_and_a_mount_in_an_included_router_walk_with_their_prefixes(tmp_path):
    """What the control plane's fastapi minimum rests on (its `pyproject.toml`): a
    plain starlette route and a mount inside a router included under two prefixes
    walk with the included path, prefixes and all, and the route with its methods
    and endpoint."""

    def plain(request: Request) -> PlainTextResponse:
        return PlainTextResponse("plain")

    plain_route = Route("/plain", plain, methods=["GET"])
    files = Mount("/files", app=StaticFiles(directory=tmp_path))
    inner = APIRouter()
    inner.routes.extend([plain_route, files])
    outer = APIRouter()
    outer.include_router(inner, prefix="/inner")
    probe = FastAPI()
    probe.include_router(outer, prefix="/outer")
    walked = list(walk_routes(probe))
    (route,) = [route for route in walked if route.original_route is plain_route]
    assert (route.path, route.methods, route.endpoint) == (
        "/outer/inner/plain",
        {"GET", "HEAD"},
        plain,
    )
    (mount,) = [route for route in walked if route.original_route is files]
    assert (mount.path, mount.methods, mount.endpoint) == ("/outer/inner/files", None, None)
    assert mount.matches(_scope("GET", "/outer/inner/files/x"))[0] is Match.FULL

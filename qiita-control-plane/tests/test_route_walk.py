"""`route_walk.dispatched_route_path` on a route added, or a router included again,
after a lookup, on a route object included twice, on a route the app does not answer
with at the request's path, and on the release of an app it has looked a route up
in."""

import gc
import weakref

import pytest
from fastapi import APIRouter, FastAPI, Request
from httpx import ASGITransport, AsyncClient

from qiita_control_plane.route_walk import dispatched_route_path


def _recording_app() -> tuple[FastAPI, APIRouter, list[str | None]]:
    seen: list[str | None] = []
    router = APIRouter(prefix="/r")

    @router.get("/first")
    async def first(request: Request) -> None:
        seen.append(dispatched_route_path(request))

    probe = FastAPI()
    probe.include_router(router, prefix="/p")
    return probe, router, seen


async def test_a_route_added_after_a_lookup_gets_its_path():
    probe, router, seen = _recording_app()
    async with AsyncClient(transport=ASGITransport(app=probe), base_url="http://t") as client:
        await client.get("/p/r/first")

        @router.get("/second")
        async def second(request: Request) -> None:
            seen.append(dispatched_route_path(request))

        await client.get("/p/r/second")
    assert seen == ["/p/r/first", "/p/r/second"]


def test_a_request_before_routing_has_no_route_path():
    assert dispatched_route_path(Request({"type": "http", "app": FastAPI()})) is None


async def test_a_route_object_included_twice_is_refused():
    probe, router, _ = _recording_app()
    probe.include_router(router, prefix="/q")
    transport = ASGITransport(app=probe)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        with pytest.raises(RuntimeError, match="included twice"):
            await client.get("/p/r/first")


async def test_a_router_included_again_after_a_lookup_is_refused():
    probe, router, seen = _recording_app()
    async with AsyncClient(transport=ASGITransport(app=probe), base_url="http://t") as client:
        await client.get("/p/r/first")
        probe.include_router(router, prefix="/q")
        with pytest.raises(RuntimeError, match="included twice"):
            await client.get("/q/r/first")
    assert seen == ["/p/r/first"]


def _scope(target: FastAPI, route: object, path: str) -> dict[str, object]:
    return {"type": "http", "method": "GET", "path": path, "app": target, "route": route}


def test_a_route_the_app_does_not_answer_with_is_refused():
    probe, _, _ = _recording_app()
    _, other_router, _ = _recording_app()
    (route,) = other_router.routes
    with pytest.raises(RuntimeError, match="does not yield"):
        dispatched_route_path(Request(_scope(probe, route, "/p/r/first")))


def test_a_route_of_the_app_at_a_path_it_does_not_match_is_refused():
    probe, router, _ = _recording_app()
    (route,) = router.routes
    assert dispatched_route_path(Request(_scope(probe, route, "/p/r/first"))) == "/p/r/first"
    with pytest.raises(RuntimeError, match="does not yield"):
        dispatched_route_path(Request(_scope(probe, route, "/elsewhere")))


async def test_an_app_is_released_after_a_lookup():
    probe, _, seen = _recording_app()
    async with AsyncClient(transport=ASGITransport(app=probe), base_url="http://t") as client:
        await client.get("/p/r/first")
    assert seen == ["/p/r/first"]
    released = weakref.ref(probe)
    del probe, client
    gc.collect()
    assert released() is None

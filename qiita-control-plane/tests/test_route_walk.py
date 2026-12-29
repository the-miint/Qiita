"""`route_walk.dispatched_route_path` on routes added after a lookup and on a route
object included twice. What it reads from fastapi is pinned in
`test_fastapi_route_walk_contract.py`."""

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

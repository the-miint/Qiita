"""The walk over every route an app or router answers with, through the routers it
includes, and the path of the route a request was dispatched to."""

import weakref
from collections.abc import Iterator

from fastapi import APIRouter, FastAPI
from fastapi.routing import RouteContext, iter_route_contexts
from starlette.requests import Request
from starlette.routing import BaseRoute


def walk_routes(app: FastAPI | APIRouter) -> Iterator[RouteContext]:
    """Each route `app` answers with, in the order its router tries them.

    `app.routes` is not that list: an included router stands in it as one entry in
    place of its routes, and fastapi calls the list an internal detail
    (https://github.com/fastapi/fastapi/releases/tag/0.137.0, "Specific Breaking
    Changes"). `fastapi.routing.iter_route_contexts` walks it, as fastapi's OpenAPI
    generator does and as its upgrade guide gives for "actual routes and effective
    paths" (https://github.com/fastapi/fastapi/blob/0.170.2/fastapi/.agents/skills/fastapi/references/upgrading.md,
    "Route introspection"). It yields one `RouteContext` per route. Its `path`,
    `methods` and `endpoint` are the route's as included, with the include's prefix;
    any other attribute, such as `dependant`, `responses`, `include_in_schema` or
    `matches`, is read from that included route, which the router matches and the
    OpenAPI spec is built from. `original_route` is the route object the router's
    decorator made, and the one the router puts in a dispatched request's
    `scope["route"]`. `tests/test_fastapi_route_walk_contract.py` pins what this
    module's callers use.
    """
    return iter_route_contexts(app.routes)


# Per app, the path of each route the walk yields, by the id of its `original_route`,
# kept beside that object so an id another object takes later does not match.
_PATHS: weakref.WeakKeyDictionary[FastAPI, dict[int, tuple[BaseRoute, str]]] = (
    weakref.WeakKeyDictionary()
)


def dispatched_route_path(request: Request) -> str | None:
    """The path, with every include's prefix, of the route the router dispatched
    `request` to, or None before a route matched it. `scope["route"]` is the walk's
    `original_route` (`walk_routes`), whose own `path` leaves out the prefixes of the
    routers that include its router."""
    route = request.scope.get("route")
    if route is None:
        return None
    path = _walked_path(request.app, route)
    if path is None:
        # A route added to the app after its paths were read.
        _PATHS.pop(request.app, None)
        path = _walked_path(request.app, route)
    if path is None:
        raise RuntimeError(f"the app dispatched to {route!r}, which walk_routes does not yield")
    return path


def _walked_path(app: FastAPI, route: BaseRoute) -> str | None:
    paths = _PATHS.get(app)
    if paths is None:
        paths = {}
        for walked in walk_routes(app):
            key = id(walked.original_route)
            if key in paths:
                raise RuntimeError(
                    f"{paths[key][1]} and {walked.path} are one route object included"
                    " twice, so a request's route does not say which path it came by"
                )
            paths[key] = (walked.original_route, walked.path)
        _PATHS[app] = paths
    found = paths.get(id(route))
    return found[1] if found is not None and found[0] is route else None

"""The walk over every route an app or router answers with, through the routers it
includes, and the path of the route a request was dispatched to."""

from collections.abc import Iterator

from fastapi import APIRouter, FastAPI
from fastapi.routing import RouteContext, iter_route_contexts
from starlette.requests import Request
from starlette.routing import BaseRoute, Match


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


# The attribute of an app's `state` that holds the routes the walk yields, by the id
# of each one's `original_route`, which is kept with it so an id another object takes
# later does not match. Kept on the app, not in this module, so it goes when the app
# does: a walked route references its app (the `/openapi.json` route's endpoint, and
# the `dependency_overrides_provider` of a route the app itself declares).
_WALKED_STATE_ATTRIBUTE = "walked_routes"


def dispatched_route_path(request: Request) -> str | None:
    """The path, with every include's prefix, of the route the router dispatched
    `request` to, or None before a route matched it. `scope["route"]` is the walk's
    `original_route` (`walk_routes`), whose own `path` leaves out the prefixes of the
    routers that include its router."""
    route = request.scope.get("route")
    if route is None:
        return None
    walked = _walked_route(request, route, rewalk=False)
    if walked is None:
        # A route added, or a router included again, since the app's routes were walked.
        walked = _walked_route(request, route, rewalk=True)
    if walked is None:
        raise RuntimeError(
            f"the app dispatched {request.scope['path']} to {route!r}, which walk_routes does not"
            " yield at a path that matches it"
        )
    return walked.path


def _walked_route(request: Request, route: BaseRoute, *, rewalk: bool) -> RouteContext | None:
    """The walked route whose `original_route` is `route`, if its path matches the
    request's."""
    state = request.app.state
    walked = None if rewalk else getattr(state, _WALKED_STATE_ATTRIBUTE, None)
    if walked is None:
        walked = _walk_by_route(request.app)
        setattr(state, _WALKED_STATE_ATTRIBUTE, walked)
    found = walked.get(id(route))
    if found is None or found.original_route is not route:
        return None
    if found.matches(request.scope)[0] is Match.NONE:
        return None
    return found


def _walk_by_route(app: FastAPI) -> dict[int, RouteContext]:
    walked: dict[int, RouteContext] = {}
    for route in walk_routes(app):
        key = id(route.original_route)
        if key in walked:
            raise RuntimeError(
                f"{walked[key].path} and {route.path} are one route object included twice,"
                " so a request's route does not say which path it came by"
            )
        walked[key] = route
    return walked

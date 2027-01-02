"""The OpenAPI declarations of the error statuses the routes answer.

Each status's meaning is written once, here. A route declares the statuses its
own body can answer by number, `responses=error_responses(404, 409)`, and a
FastAPI dependency declares its own with `raises`, so a status a guard answers
reaches every route that depends on the guard (`declare_dependency_errors`).
"""

from collections.abc import Callable, Iterator
from typing import Any

from fastapi import FastAPI
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute, RouteContext
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

from .route_walk import walk_routes

# The attribute `raises` sets on a function.
RAISES_ATTR = "qiita_raises"

# An error body: FastAPI's HTTPException answer, `{"detail": ...}`.
_ERROR_BODY = {
    "application/json": {
        "schema": {
            "type": "object",
            "properties": {"detail": {}},
            "required": ["detail"],
        }
    }
}

# A 422 is also FastAPI's request-validation answer. A route that declares its
# own 422 replaces the one FastAPI generates, so this one carries both bodies.
_UNPROCESSABLE_BODY = {
    "application/json": {
        "schema": {
            "anyOf": [
                {"$ref": "#/components/schemas/HTTPValidationError"},
                _ERROR_BODY["application/json"]["schema"],
            ]
        }
    }
}

_DESCRIPTIONS: dict[int, str] = {
    400: "The request is malformed in a way validation does not catch; detail says how.",
    401: "No credential, or one that is malformed, invalid or revoked.",
    403: (
        "The caller is authenticated but lacks the kind, role, scope or study access"
        " this route needs, or does not own the resource."
    ),
    404: "The resource, or one the request names, does not exist or is hidden from the caller.",
    409: "The request conflicts with the stored state; detail says how.",
    410: "The action or workflow version the request runs exists but is deprecated.",
    412: "If-Match did not match the resource's current ETag; read it again.",
    413: "The request, or a list in it, is larger than this route accepts.",
    422: (
        "The request failed validation (an HTTPValidationError), or names something this"
        " route cannot act on; detail says what."
    ),
    428: "This write requires an If-Match header carrying the resource's ETag.",
    502: "A service this route calls answered with an error.",
    503: (
        "The service cannot answer now. With a Retry-After header, the identical"
        " request can be retried after it; without one, detail says why."
    ),
}

_RETRY_AFTER_HEADER = {
    "Retry-After": {
        "description": "Seconds to wait before retrying the identical request, when it can be.",
        "schema": {"type": "string"},
    }
}

_STALE_SCOPE_HEADER = {
    STALE_TOKEN_SCOPE_HEADER: {
        "description": (
            "Present on a missing-scope 403 when the caller's role grants the scope"
            " but the token does not carry it; a token minted with that scope fixes it."
        ),
        "schema": {"type": "string"},
    }
}


def error_response(status: int) -> dict[str, Any]:
    """The OpenAPI response object for one error status."""
    try:
        description = _DESCRIPTIONS[status]
    except KeyError:
        raise ValueError(f"no declaration for HTTP {status}; add one to _DESCRIPTIONS") from None
    response: dict[str, Any] = {
        "description": description,
        "content": _UNPROCESSABLE_BODY if status == 422 else _ERROR_BODY,
    }
    if status == 503:
        response["headers"] = _RETRY_AFTER_HEADER
    if status == 403:
        response["headers"] = _STALE_SCOPE_HEADER
    return response


def error_responses(*statuses: int) -> dict[int | str, dict[str, Any]]:
    """The `responses=` mapping for a route that answers `statuses`. A route
    merges its own entry over it: `error_responses(404) | {422: unprocessable_or(...)}`."""
    return {status: error_response(status) for status in sorted(set(statuses))}


def unprocessable_or(reason: str) -> dict[str, Any]:
    """A 422 entry for a route that also answers 422 for `reason`. It keeps the
    request-validation body beside the route's own, which a description-only
    entry would drop."""
    return error_response(422) | {
        "description": f"The request failed validation (an HTTPValidationError), or {reason}."
    }


def raises[F: Callable[..., Any]](*statuses: int) -> Callable[[F], F]:
    """Declare the error statuses a dependency can answer, or a helper's where
    they are not literals in its body. Returns the function unchanged apart
    from the mark."""
    for status in statuses:
        error_response(status)  # fail at import on an undeclared status

    def mark(fn: F) -> F:
        setattr(fn, RAISES_ATTR, frozenset(statuses))
        return fn

    return mark


def _dependency_calls(dependant: Dependant) -> Iterator[Callable[..., Any]]:
    for dep in dependant.dependencies:
        if dep.call is not None:
            yield dep.call
        yield from _dependency_calls(dep)


def dependency_statuses(route: RouteContext) -> frozenset[int]:
    """The statuses the dependencies of `route` declare with `raises`."""
    found: set[int] = set()
    for call in _dependency_calls(route.dependant):
        found |= getattr(call, RAISES_ATTR, frozenset())
    return frozenset(found)


def declare_dependency_errors(app: FastAPI) -> None:
    """Add to each route's responses the statuses its dependencies answer.

    A status the route already declares keeps the route's entry. Runs once,
    after every route is added and every router included, and before the spec
    is first built.
    """
    for route in walk_routes(app):
        if not isinstance(route.original_route, APIRoute):
            continue
        for status in sorted(dependency_statuses(route)):
            if status not in route.responses and str(status) not in route.responses:
                route.responses[status] = error_response(status)

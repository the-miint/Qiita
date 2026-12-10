"""The OpenAPI declarations of the error statuses the routes answer.

Each status's meaning is written once, here. A route declares the statuses its
own body can answer by number, `responses=error_responses(404, 409)`, and a
FastAPI dependency declares its own with `raises`, so a status a guard answers
reaches every route that depends on the guard (`declare_dependency_errors`).

`tests/test_openapi_error_responses.py` holds both to the code: it reads each
route's body and each dependency's body for the statuses they raise, and fails
when one is not declared. Where a status is not a literal the test can read
(one chosen at runtime), the function that raises it declares the set with
`raises`, and the test reads that instead of the body.
"""

from collections.abc import Callable, Iterator
from typing import Any

from fastapi import FastAPI
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute

# The attribute `raises` sets on a function.
RAISES_ATTR = "qiita_raises"

# Answers that resolving a JWT bearer can give on any route a human calls: a 409
# when a first sign-in's email belongs to another identity, and a 503 when the
# deployment cannot verify JWTs at all. The dependency that resolves the bearer
# for every route does not declare them, since on every route they would bury
# the 409s and 503s that say something about the route; a route that resolves a
# bearer in its own body (signing in) declares them. Keyed by the raising function.
BEARER_RESOLUTION_STATUSES: dict[str, frozenset[int]] = {
    "qiita_control_plane.auth.principal._create_human_from_oidc": frozenset({409}),
    "qiita_control_plane.auth.principal.get_oidc_verifier": frozenset({503}),
}

# An error body: FastAPI's HTTPException answer, `{"detail": ...}`. `detail` is a
# string unless the status's description says otherwise.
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
    410: "The resource the request names exists but is deprecated or retired for this use.",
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
        " request can be retried after it; without one, a part of the service is"
        " not configured and an operator must act."
    ),
}

_RETRY_AFTER_HEADER = {
    "Retry-After": {
        "description": "Seconds to wait before retrying the identical request, when it can be.",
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
    return response


def error_responses(*statuses: int) -> dict[int | str, dict[str, Any]]:
    """The `responses=` mapping for a route that answers `statuses`.

    A route whose body answers a status with its own documented shape (an
    `AllOrNothingFailure`, a `{detail, reason}` refusal) merges its entry over
    this one: `error_responses(404) | {422: ...}`.
    """
    return {status: error_response(status) for status in sorted(set(statuses))}


def raises[F: Callable[..., Any]](*statuses: int) -> Callable[[F], F]:
    """Declare the error statuses a dependency, or a helper whose status is chosen
    at runtime, can answer. Returns the function unchanged apart from the mark."""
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


def dependency_statuses(route: APIRoute) -> frozenset[int]:
    """The statuses the dependencies of `route` declare with `raises`."""
    found: set[int] = set()
    for call in _dependency_calls(route.dependant):
        found |= getattr(call, RAISES_ATTR, frozenset())
    return frozenset(found)


def declare_dependency_errors(app: FastAPI) -> None:
    """Add to each route's responses the statuses its dependencies answer.

    A status the route already declares keeps the route's entry. Runs once,
    after every router is included and before the spec is first built.
    """
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        for status in sorted(dependency_statuses(route)):
            if status not in route.responses and str(status) not in route.responses:
                route.responses[status] = error_response(status)

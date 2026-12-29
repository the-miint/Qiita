"""Every route either refuses a human who has not accepted the terms of use, or is
listed in `auth.terms_gate` as an exception.

A route refuses when it resolves a principal through `get_current_principal`, which
runs the gate, and is not in TERMS_ROUTE_EXCEPTIONS. A route that resolves no
principal never meets the gate, so it must be listed in
TERMS_ROUTES_WITHOUT_PRINCIPAL; a new one that is not fails here. What each
exception answers is tested with the terms routes.
"""

from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from starlette.routing import Mount, Route

from qiita_control_plane.auth.principal import get_current_principal
from qiita_control_plane.auth.terms_gate import (
    TERMS_ROUTE_EXCEPTIONS,
    TERMS_ROUTES_WITHOUT_PRINCIPAL,
)
from qiita_control_plane.main import app
from qiita_control_plane.root_paths import STATIC_PATH


def _resolves_principal(dependant: Dependant) -> bool:
    return any(
        dep.call is get_current_principal or _resolves_principal(dep)
        for dep in dependant.dependencies
    )


def _route_keys() -> dict[tuple[str, str], bool]:
    """(method, path) of every route, and whether it resolves a principal."""
    keys: dict[tuple[str, str], bool] = {}
    for route in app.routes:
        if isinstance(route, Mount):
            # The static-file mount serves the vendored assets of the pages and API docs.
            assert route.path == STATIC_PATH, f"unexpected mount {route.path}"
            continue
        assert isinstance(route, Route), f"unexpected route type {type(route)}"
        resolves = isinstance(route, APIRoute) and _resolves_principal(route.dependant)
        for method in route.methods - {"HEAD"}:
            keys[(method, route.path)] = resolves
    return keys


def test_every_route_refuses_or_is_listed():
    unlisted = sorted(
        key
        for key, resolves in _route_keys().items()
        if not resolves and key not in TERMS_ROUTES_WITHOUT_PRINCIPAL
    )
    assert not unlisted, (
        f"routes that resolve no principal, so the terms gate never runs for them: {unlisted}."
        " List each in auth.terms_gate.TERMS_ROUTES_WITHOUT_PRINCIPAL, or make it resolve"
        " one."
    )


def test_every_exception_names_a_route_that_resolves_a_principal():
    keys = _route_keys()
    missing = sorted(key for key in TERMS_ROUTE_EXCEPTIONS if key not in keys)
    assert not missing, f"TERMS_ROUTE_EXCEPTIONS names routes that do not exist: {missing}"
    no_principal = sorted(key for key in TERMS_ROUTE_EXCEPTIONS if not keys[key])
    assert not no_principal, (
        f"TERMS_ROUTE_EXCEPTIONS names routes that resolve no principal: {no_principal};"
        " they belong in TERMS_ROUTES_WITHOUT_PRINCIPAL"
    )


def test_every_route_without_a_principal_exists_and_resolves_none():
    keys = _route_keys()
    missing = sorted(key for key in TERMS_ROUTES_WITHOUT_PRINCIPAL if key not in keys)
    assert not missing, f"TERMS_ROUTES_WITHOUT_PRINCIPAL names routes that do not exist: {missing}"
    resolving = sorted(key for key in TERMS_ROUTES_WITHOUT_PRINCIPAL if keys[key])
    assert not resolving, (
        f"TERMS_ROUTES_WITHOUT_PRINCIPAL names routes that resolve a principal: {resolving};"
        " they are refused unless listed in TERMS_ROUTE_EXCEPTIONS"
    )


def test_most_routes_refuse():
    """The gate is the default: a walk that found no refusing route would mean the
    dependency search above matched nothing."""
    refusing = [
        key
        for key, resolves in _route_keys().items()
        if resolves and key not in TERMS_ROUTE_EXCEPTIONS
    ]
    assert len(refusing) > len(TERMS_ROUTE_EXCEPTIONS) + len(TERMS_ROUTES_WITHOUT_PRINCIPAL)

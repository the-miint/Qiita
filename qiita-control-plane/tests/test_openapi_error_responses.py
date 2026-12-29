"""The OpenAPI spec declares every error status each route can answer.

The statuses are read from the code, not listed here: a route answers what its
own body raises, directly or through the package functions it calls by name,
and what its dependencies declare with `raises`. A status chosen at runtime must
be declared with `raises` on the function that chooses it. A 500 is an unplanned
failure any route can answer, so it is not declared.

The reader follows a call only by name or `module.name`; it does not follow a
method call or a callable passed as an argument. It reads a status only from a
bare `HTTPException(...)` or `JSONResponse(...)`, not another response class or
a qualified name such as `responses.JSONResponse`.

Pure unit: the app is imported, not started, and the source is parsed.
"""

import ast
import inspect
import textwrap
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import cache
from typing import Any

import pytest
from fastapi.dependencies.utils import get_flat_params
from fastapi.routing import APIRoute, RouteContext
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER
from starlette import status as starlette_status

from qiita_control_plane.actions.align_rerun import AlignRerunRefused
from qiita_control_plane.error_responses import RAISES_ATTR, dependency_statuses
from qiita_control_plane.main import app
from qiita_control_plane.route_walk import walk_routes
from qiita_control_plane.routes._helpers import resolve_linked_study_entity
from qiita_control_plane.stored_feature_table import CohortError

_PACKAGE = "qiita_control_plane"
_UNDECLARED = frozenset({500})
_STATUS_NAMES = {
    name: int(name.split("_")[1]) for name in dir(starlette_status) if name.startswith("HTTP_")
}
# What resolving a JWT bearer answers beyond the 401 that `get_current_principal`
# declares; that mark says why they are left off the dependency.
_BEARER_RESOLUTION_STATUSES = {
    "qiita_control_plane.auth.principal._create_human_from_oidc": frozenset({409}),
    "qiita_control_plane.auth.principal.get_oidc_verifier": frozenset({503}),
}
# An HTTPException whose status the reader cannot read.
_UNREADABLE = -1

type Fn = Callable[..., Any]


@dataclass
class _Scan:
    statuses: set[int] = field(default_factory=set)
    # Functions that raise an HTTPException whose status is not a literal.
    unreadable: set[str] = field(default_factory=set)
    # Functions whose `raises` mark the scan took in place of their body.
    marked: set[Fn] = field(default_factory=set)


def _name(fn: Fn) -> str:
    return f"{fn.__module__}.{fn.__qualname__}"


def _in_package(fn: object) -> bool:
    return inspect.isfunction(fn) and fn.__module__.startswith(_PACKAGE)


@cache
def _body(fn: Fn) -> ast.Module:
    """`fn`'s body: not its decorators, nor its default values (a route's Depends)."""
    node = ast.parse(textwrap.dedent(inspect.getsource(fn))).body[0]
    assert isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef), _name(fn)
    return ast.Module(body=node.body, type_ignores=[])


def _namespace(fn: Fn) -> dict[str, Any]:
    closure = zip(fn.__code__.co_freevars, fn.__closure__ or (), strict=True)
    return {**fn.__globals__, **{name: cell.cell_contents for name, cell in closure}}


def _http_exception_statuses(fn: Fn) -> list[int]:
    """The status of each `HTTPException(...)`, and each error `JSONResponse(...)`,
    in `fn`'s body, `_UNREADABLE` for one that is not a literal. A status copied
    from the HTTPException an `except` clause caught re-raises a status the body
    already counted."""
    node = _body(fn)
    caught = {
        h.name
        for h in ast.walk(node)
        if isinstance(h, ast.ExceptHandler)
        and isinstance(h.type, ast.Name)
        and h.type.id == "HTTPException"
    }
    found: list[int] = []
    for call in ast.walk(node):
        if not (
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id in {"HTTPException", "JSONResponse"}
        ):
            continue
        position = 1 if call.func.id == "JSONResponse" else 0
        value = {k.arg: k.value for k in call.keywords}.get(
            "status_code", call.args[position] if len(call.args) > position else None
        )
        match value:
            case None if call.func.id == "JSONResponse":
                continue  # a 200
            case ast.Constant(value=int(status)):
                pass
            case ast.Attribute(attr=attr) if attr in _STATUS_NAMES:
                status = _STATUS_NAMES[attr]
            case ast.Attribute(value=ast.Name(id=name), attr="status_code") if name in caught:
                continue
            case _:
                status = _UNREADABLE
        if status == _UNREADABLE or status >= 400:
            found.append(status)
    return found


def _callees(fn: Fn) -> list[Fn]:
    """The package functions `fn`'s body calls by name or `module.name`."""
    namespace = _namespace(fn)
    found: list[Fn] = []
    for call in ast.walk(_body(fn)):
        if not isinstance(call, ast.Call):
            continue
        match call.func:
            case ast.Name(id=name):
                target = namespace.get(name)
            case ast.Attribute(value=ast.Name(id=name), attr=attr) if inspect.ismodule(
                namespace.get(name)
            ):
                target = getattr(namespace[name], attr, None)
            case _:
                continue
        if target is not None and _in_package(inspect.unwrap(target)):
            found.append(target)
    return found


def _scan(fn: Fn, *, bearer_exempt: bool = False, add_marks: bool = True) -> _Scan:
    """What `fn`'s body raises: its own HTTPExceptions, and what each package
    function it calls raises, taking a callee's `raises` mark over its body
    (or, without `add_marks`, skipping a marked callee).
    With `bearer_exempt`, `_BEARER_RESOLUTION_STATUSES` are left out."""
    scan = _Scan()
    seen: set[Fn] = set()
    stack: list[Fn] = [fn]
    while stack:
        callee = stack.pop()
        body = inspect.unwrap(callee)
        if body in seen:
            continue
        seen.add(body)
        marked = getattr(callee, RAISES_ATTR, None)
        if marked is not None and callee is not fn:
            if add_marks:
                scan.statuses |= marked
            scan.marked.add(callee)
            continue
        exempt = _BEARER_RESOLUTION_STATUSES.get(_name(body), ()) if bearer_exempt else ()
        for status in _http_exception_statuses(body):
            if status == _UNREADABLE:
                scan.unreadable.add(_name(body))
            elif status not in exempt:
                scan.statuses.add(status)
        stack.extend(_callees(body))
    scan.statuses -= _UNDECLARED
    return scan


def _routes() -> list[RouteContext]:
    return [
        r
        for r in walk_routes(app)
        if isinstance(r.original_route, APIRoute) and r.include_in_schema
    ]


def _dependencies() -> dict[str, Fn]:
    found: dict[str, Fn] = {}

    def walk(dependant) -> None:
        for dep in dependant.dependencies:
            if dep.call is not None and _in_package(inspect.unwrap(dep.call)):
                found[_name(dep.call)] = dep.call
            walk(dep)

    for route in _routes():
        walk(route.dependant)
    return found


def _declared(route: RouteContext) -> set[int]:
    spec = app.openapi()
    statuses: set[int] = set()
    for method in route.methods:
        responses = spec["paths"][route.path_format][method.lower()]["responses"]
        statuses |= {int(s) for s in responses if s.isdigit() and int(s) >= 400}
    return statuses


def _validates_request(route: RouteContext) -> bool:
    """Whether FastAPI answers 422 on this route for a request that fails validation."""
    return bool(get_flat_params(route.dependant) or route.body_field)


def _label(route: RouteContext) -> str:
    return f"{'/'.join(sorted(route.methods))} {route.path_format}"


@pytest.mark.parametrize("route", _routes(), ids=_label)
def test_route_declares_every_status_it_can_answer(route: RouteContext) -> None:
    scan = _scan(route.endpoint)
    assert not scan.unreadable, (
        f"{_label(route)}: these raise a status chosen at runtime; mark each with"
        f" @raises(...) from qiita_control_plane.error_responses: {sorted(scan.unreadable)}"
    )
    missing = (scan.statuses | dependency_statuses(route)) - _declared(route)
    assert not missing, f"{_label(route)} can answer {sorted(missing)} but does not declare it"


@pytest.mark.parametrize("route", _routes(), ids=_label)
def test_route_declares_no_status_it_cannot_answer(route: RouteContext) -> None:
    answerable = _scan(route.endpoint).statuses | dependency_statuses(route)
    if _validates_request(route):
        answerable.add(422)
    extra = _declared(route) - answerable
    assert not extra, f"{_label(route)} declares {sorted(extra)}, which nothing it runs raises"


@pytest.mark.parametrize("name", sorted(_dependencies()))
def test_dependency_declares_what_its_body_raises(name: str) -> None:
    fn = _dependencies()[name]
    scan = _scan(fn, bearer_exempt=True)
    assert not scan.unreadable, f"{name}: a status chosen at runtime in {sorted(scan.unreadable)}"
    missing = scan.statuses - getattr(fn, RAISES_ATTR, frozenset())
    assert not missing, f"{name} raises {sorted(missing)}; declare them with @raises(...)"


def test_raises_mark_covers_the_literal_statuses() -> None:
    """A mark may narrow what a marked callee declares (it knows the arguments it
    passes), but not leave out a literal status it or an unmarked callee raises."""
    pending = {fn for route in _routes() for fn in _scan(route.endpoint).marked}
    pending |= {fn for fn in _dependencies().values() if hasattr(fn, RAISES_ATTR)}
    checked: set[Fn] = set()
    uncovered: dict[str, list[int]] = {}
    while pending:
        fn = pending.pop()
        checked.add(fn)
        scan = _scan(fn, bearer_exempt=True, add_marks=False)
        pending |= scan.marked - checked
        if own := scan.statuses - getattr(fn, RAISES_ATTR):
            uncovered[_name(fn)] = sorted(own)
    assert not uncovered, f"these raise statuses beyond their @raises: {uncovered}"


def test_every_declared_422_can_find_the_validation_schema() -> None:
    """A declared 422 points at HTTPValidationError, which FastAPI adds to the
    components only while some route still gets its generated 422."""
    assert "HTTPValidationError" in app.openapi()["components"]["schemas"]


def test_every_declared_422_keeps_the_validation_body() -> None:
    """Tests the case where a route declares its own 422: the entry still carries
    the HTTPValidationError body, which a description-only entry would drop."""
    missing = [
        f"{method.upper()} {path}"
        for path, item in app.openapi()["paths"].items()
        for method, operation in item.items()
        if "422" in operation.get("responses", {})
        and "HTTPValidationError" not in str(operation["responses"]["422"].get("content"))
    ]
    assert missing == []


def test_reader_follows_a_helper_to_a_known_status() -> None:
    """Guard the reader itself: it reads a status a route body raises through a helper."""
    roster = next(r for r in _routes() if r.name == "resolve_biosample_roster")
    assert 422 in _scan(roster.endpoint).statuses


@pytest.mark.parametrize(
    "build",
    [
        lambda: CohortError(410, "x"),
        lambda: AlignRerunRefused("x", "x", status=410),
    ],
    ids=["CohortError", "AlignRerunRefused"],
)
def test_exception_refuses_a_status_its_mark_does_not_declare(build: Callable[[], Any]) -> None:
    """Their routes' `raises` marks are built from STATUSES, so a status outside it fails."""
    with pytest.raises(ValueError, match="not in"):
        build()


async def test_retired_status_refuses_a_status_its_mark_does_not_declare() -> None:
    """`resolve_linked_study_entity`'s `raises` mark is built from RETIRED_STATUSES;
    it checks `retired_status` before any read."""
    with pytest.raises(ValueError, match="not in"):
        await resolve_linked_study_entity(
            None,
            spec=None,
            fetch_row=None,
            entity_idx=1,
            metadata_idx_column="x",
            study_idx=1,
            noun="x",
            retired_status=410,
            retired_detail="x",
            unlinked_detail="x",
        )


@pytest.mark.parametrize(
    ("status", "header"), [("403", STALE_TOKEN_SCOPE_HEADER), ("503", "Retry-After")]
)
def test_every_declared_status_carries_its_header(status: str, header: str) -> None:
    entries = [
        operation["responses"][status]
        for item in app.openapi()["paths"].values()
        for operation in item.values()
        if status in operation.get("responses", {})
    ]
    assert entries
    assert all(header in entry.get("headers", {}) for entry in entries)

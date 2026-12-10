"""The OpenAPI spec declares every error status each route can answer.

The statuses are read from the code, not listed here: a route answers what its
own body raises, directly or through the package functions it calls, and what
its dependencies declare with `raises`. A status the reader cannot see (one
chosen at runtime) must be declared with `raises` on the function that chooses
it. A 500 is an unplanned failure any route can answer, so it is not declared,
nor are the answers `BEARER_RESOLUTION_STATUSES` names.

Pure unit: the app is imported, not started, and the source is parsed.
"""

import ast
import importlib
import inspect
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import pytest
from fastapi.routing import APIRoute
from starlette import status as starlette_status

from qiita_control_plane.error_responses import (
    BEARER_RESOLUTION_STATUSES,
    RAISES_ATTR,
    dependency_statuses,
)
from qiita_control_plane.main import app

_PACKAGE = "qiita_control_plane"
_PACKAGE_DIR = Path(importlib.import_module(_PACKAGE).__file__).parent
_UNDECLARED = frozenset({500})
_STATUS_NAMES = {
    name: int(name.split("_")[1]) for name in dir(starlette_status) if name.startswith("HTTP_")
}
_ROUTE_VERBS = frozenset({"get", "post", "put", "patch", "delete"})

type FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass
class _Module:
    name: str
    tree: ast.Module
    imports: dict[str, tuple[str, str | None]] = field(default_factory=dict)
    top_level: dict[str, FunctionNode] = field(default_factory=dict)
    by_line: dict[int, FunctionNode] = field(default_factory=dict)


@dataclass(frozen=True)
class _Scan:
    statuses: frozenset[int]
    # Functions that raise an HTTPException whose status is not a literal.
    unreadable: frozenset[str]


def _module_name(path: Path) -> str:
    parts = (_PACKAGE, *path.relative_to(_PACKAGE_DIR).with_suffix("").parts)
    return ".".join(parts).removesuffix(".__init__")


def _absolute(module: str, is_package: bool, level: int, target: str | None) -> str:
    base = module.split(".") if is_package else module.split(".")[:-1]
    if level > 1:
        base = base[: len(base) - (level - 1)]
    return ".".join([*base, *([target] if target else [])])


@cache
def _modules() -> dict[str, _Module]:
    modules: dict[str, _Module] = {}
    for path in _PACKAGE_DIR.rglob("*.py"):
        name = _module_name(path)
        module = _Module(name=name, tree=ast.parse(path.read_text(), filename=str(path)))
        for node in ast.walk(module.tree):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                # A function's code starts at its first decorator, if it has one.
                start = min([node.lineno, *(d.lineno for d in node.decorator_list)])
                module.by_line[start] = node
        for node in module.tree.body:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                module.top_level[node.name] = node
            elif isinstance(node, ast.ImportFrom):
                source = (
                    _absolute(name, path.name == "__init__.py", node.level, node.module)
                    if node.level
                    else node.module or ""
                )
                for alias in node.names:
                    local = alias.asname or alias.name
                    submodule = f"{source}.{alias.name}"
                    if (_PACKAGE_DIR.parent / Path(*submodule.split("."))).with_suffix(
                        ".py"
                    ).exists() or (
                        _PACKAGE_DIR.parent / Path(*submodule.split(".")) / "__init__.py"
                    ).exists():
                        module.imports[local] = (submodule, None)
                    else:
                        module.imports[local] = (source, alias.name)
        modules[name] = module
    return modules


def _resolve(module: str, name: str, depth: int = 0) -> tuple[str, FunctionNode] | None:
    """The definition `name` refers to in `module`, through re-exports."""
    found = _modules().get(module)
    if found is None or depth > 5:
        return None
    if name in found.top_level:
        return module, found.top_level[name]
    target = found.imports.get(name)
    if target is None or target[1] is None:
        return None
    return _resolve(target[0], target[1], depth + 1)


def _status_of(node: ast.expr) -> int | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, int):
        return node.value
    if isinstance(node, ast.Attribute) and node.attr in _STATUS_NAMES:
        return _STATUS_NAMES[node.attr]
    return None


def _declared_raises(node: FunctionNode) -> frozenset[int] | None:
    """The statuses a `@raises(...)` decorator on `node` declares, if it has one."""
    for decorator in node.decorator_list:
        if (
            isinstance(decorator, ast.Call)
            and isinstance(decorator.func, ast.Name)
            and decorator.func.id == "raises"
        ):
            statuses = [_status_of(arg) for arg in decorator.args]
            assert None not in statuses, f"@raises on {node.name} takes literal statuses"
            return frozenset(s for s in statuses if s is not None)
    return None


def _callee(module: str, call: ast.Call) -> tuple[str, FunctionNode] | None:
    func = call.func
    if isinstance(func, ast.Name):
        return _resolve(module, func.id)
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        target = _modules()[module].imports.get(func.value.id)
        if target is not None and target[1] is None:
            return _resolve(target[0], func.attr)
    return None


def _body_scan(
    module: str,
    node: FunctionNode,
    stack: frozenset[int] = frozenset(),
    *,
    bearer_exempt: bool = False,
) -> _Scan:
    """What `node`'s body raises: its own HTTPExceptions, and what each package
    function it calls raises, taking a callee's `raises` mark over its body.
    Default argument values (a route's Depends) are not the body. With
    `bearer_exempt`, the answers BEARER_RESOLUTION_STATUSES names are left out,
    for a dependency that resolves the caller's bearer on every route."""
    statuses: set[int] = set()
    unreadable: set[str] = set()
    for statement in node.body:
        for call in ast.walk(statement):
            if not isinstance(call, ast.Call):
                continue
            if isinstance(call.func, ast.Name) and call.func.id == "HTTPException":
                keywords = {k.arg: k.value for k in call.keywords}
                value = keywords.get("status_code", call.args[0] if call.args else None)
                status = _status_of(value) if value is not None else None
                if status is None:
                    unreadable.add(f"{module}.{node.name}")
                else:
                    statuses.add(status)
                continue
            callee = _callee(module, call)
            if callee is None or id(callee[1]) in stack:
                continue
            declared = _declared_raises(callee[1])
            if declared is not None:
                statuses |= declared
                continue
            inner = _body_scan(*callee, stack | {id(node)}, bearer_exempt=bearer_exempt)
            exempt = (
                BEARER_RESOLUTION_STATUSES.get(f"{callee[0]}.{callee[1].name}", frozenset())
                if bearer_exempt
                else frozenset()
            )
            statuses |= inner.statuses - exempt
            unreadable |= inner.unreadable
    return _Scan(frozenset(statuses - _UNDECLARED), frozenset(unreadable))


def _node_of(fn: object) -> tuple[str, FunctionNode] | None:
    fn = inspect.unwrap(fn)  # type: ignore[arg-type]
    code = getattr(fn, "__code__", None)
    module = getattr(fn, "__module__", "")
    if code is None or not module.startswith(_PACKAGE):
        return None
    node = _modules()[module].by_line.get(code.co_firstlineno)
    return (module, node) if node is not None else None


def _routes() -> list[APIRoute]:
    return [r for r in app.routes if isinstance(r, APIRoute) and r.include_in_schema]


def _dependencies() -> dict[str, object]:
    found: dict[str, object] = {}

    def walk(dependant) -> None:
        for dep in dependant.dependencies:
            if dep.call is not None and _node_of(dep.call) is not None:
                found[f"{dep.call.__module__}.{dep.call.__qualname__}"] = dep.call
            walk(dep)

    for route in _routes():
        walk(route.dependant)
    return found


def _declared(route: APIRoute) -> set[int]:
    spec = app.openapi()
    statuses: set[int] = set()
    for method in route.methods:
        responses = spec["paths"][route.path_format][method.lower()]["responses"]
        statuses |= {int(s) for s in responses if s.isdigit() and int(s) >= 400}
    return statuses


def _label(route: APIRoute) -> str:
    return f"{'/'.join(sorted(route.methods))} {route.path_format}"


@pytest.mark.parametrize("route", _routes(), ids=_label)
def test_route_declares_every_status_it_can_answer(route: APIRoute) -> None:
    located = _node_of(route.endpoint)
    assert located is not None, f"cannot locate the source of {_label(route)}"
    scan = _body_scan(*located)
    assert not scan.unreadable, (
        f"{_label(route)}: these raise a status chosen at runtime; mark each with"
        f" @raises(...) from qiita_control_plane.error_responses: {sorted(scan.unreadable)}"
    )
    missing = (scan.statuses | dependency_statuses(route)) - _declared(route)
    assert not missing, f"{_label(route)} can answer {sorted(missing)} but does not declare it"


@pytest.mark.parametrize("route", _routes(), ids=_label)
def test_route_declares_no_status_it_cannot_answer(route: APIRoute) -> None:
    located = _node_of(route.endpoint)
    assert located is not None
    answerable = _body_scan(*located).statuses | dependency_statuses(route) | {422}
    extra = _declared(route) - answerable
    assert not extra, f"{_label(route)} declares {sorted(extra)}, which nothing it runs raises"


@pytest.mark.parametrize("name", sorted(_dependencies()))
def test_dependency_declares_what_its_body_raises(name: str) -> None:
    fn = _dependencies()[name]
    scan = _body_scan(*_node_of(fn), bearer_exempt=True)  # type: ignore[misc]
    declared = getattr(fn, RAISES_ATTR, frozenset())
    assert not scan.unreadable, f"{name}: a status chosen at runtime in {sorted(scan.unreadable)}"
    missing = scan.statuses - declared
    assert not missing, f"{name} raises {sorted(missing)}; declare them with @raises(...)"


def _marked_functions() -> list[tuple[str, FunctionNode]]:
    return [
        (module.name, node)
        for module in _modules().values()
        for node in module.by_line.values()
        if _declared_raises(node) is not None
    ]


@pytest.mark.parametrize("marked", _marked_functions(), ids=lambda m: f"{m[0]}.{m[1].name}")
def test_raises_mark_covers_the_literal_statuses(marked: tuple[str, FunctionNode]) -> None:
    """A mark may narrow what a callee declares (it knows the arguments it passes),
    but not leave out a status its own body raises."""
    module, node = marked
    declared = _declared_raises(node)
    own = {
        _status_of(keyword.value)
        for call in ast.walk(node)
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "HTTPException"
        for keyword in call.keywords
        if keyword.arg == "status_code"
    } - {None, *_UNDECLARED}
    assert own <= declared, (
        f"{module}.{node.name} raises {sorted(own - declared)} beyond its @raises"
    )


def test_every_declared_422_can_find_the_validation_schema() -> None:
    """A declared 422 points at HTTPValidationError, which FastAPI adds to the
    components only while some route still gets its generated 422."""
    assert "HTTPValidationError" in app.openapi()["components"]["schemas"]


def test_reader_finds_every_route_and_a_known_status() -> None:
    """Guard the reader itself: it locates every route, and it reads a status
    that a route body is known to raise through a helper."""
    assert all(_node_of(route.endpoint) is not None for route in _routes())
    roster = next(r for r in _routes() if r.name == "resolve_biosample_roster")
    assert 422 in _body_scan(*_node_of(roster.endpoint)).statuses  # type: ignore[misc]

"""The user CLI's reference handles: `--reference NAME VERSION` in, `{name, version}` out."""

import argparse
import ast
import json
from pathlib import Path

import httpx
import pytest
from qiita_common.api_paths import URL_REFERENCE_BY_IDX, URL_REFERENCE_PREFIX

from qiita_control_plane.cli import _common, _reference_handle
from qiita_control_plane.cli import user as user_cli
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV

_BASE = "http://cp"


@pytest.fixture
def fake_reference_handles():
    """Overrides the conftest fake: these tests exercise the real lookups."""


@pytest.fixture(autouse=True)
def fresh_registry(monkeypatch):
    """Keep this file's test flags out of the registry the real parser fills."""
    monkeypatch.setattr(_reference_handle, "_REFERENCE_DESTS", {})


def _serve(monkeypatch, routes: dict[tuple[str, frozenset], tuple[int, object]]) -> list:
    """Patch httpx.request to answer GETs from `routes`, keyed on (url, params)."""
    calls: list = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        key = (url, frozenset((params or {}).items()))
        calls.append(key)
        status, body = routes[key]
        return httpx.Response(status, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return calls


def _list_key(name: str, version: str):
    return (
        f"{_BASE}{URL_REFERENCE_PREFIX}",
        frozenset({"name": name, "version": version}.items()),
    )


def _row(idx: int, name: str, version: str) -> dict:
    return {"reference_idx": idx, "name": name, "version": version}


def test_lookup_finds_the_one_reference_holding_the_pair(monkeypatch):
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(22, "wol", "3")])})
    assert _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "3") == 22


def test_lookup_of_an_unknown_pair_is_none(monkeypatch):
    _serve(monkeypatch, {_list_key("wol", "9"): (200, [])})
    assert _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "9") is None


def test_lookup_refuses_more_than_one_row(monkeypatch):
    """Two rows for one pair means the server did not apply the filter; taking the
    first would act on whichever reference sorted first."""
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(1, "a", "1"), _row(2, "b", "1")])})
    with pytest.raises(RuntimeError, match="ignored the filter"):
        _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "3")


def test_lookup_refuses_one_row_naming_another_reference(monkeypatch):
    """A server that ignores the filter and holds one reference answers that one,
    whatever pair was asked for."""
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(5, "GRCh38", "p14")])})
    with pytest.raises(RuntimeError, match="ignored the filter"):
        _reference_handle.lookup_reference_idx(_BASE, "t", "wol", "3")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", dest="base_url", default=_BASE)
    _reference_handle.add_reference_argument(
        parser, "--rype-ref-test", dest="rype_test_reference", help="h"
    )
    _reference_handle.add_reference_argument(
        parser, "--other-ref-test", dest="other_test_reference", help="h"
    )
    return parser


def test_resolve_sets_the_idx_of_each_given_flag_and_none_for_the_rest(monkeypatch):
    _serve(monkeypatch, {_list_key("GRCh38", "p14"): (200, [_row(5, "GRCh38", "p14")])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "GRCh38", "p14"])
    _reference_handle.resolve_reference_args(args, parser)
    assert args.rype_test_reference_idx == 5
    assert args.other_test_reference_idx is None


def test_resolve_of_an_unknown_pair_is_a_usage_error(monkeypatch, capsys):
    _serve(monkeypatch, {_list_key("GRCh38", "p99"): (200, [])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "GRCh38", "p99"])
    with pytest.raises(SystemExit) as exc_info:
        _reference_handle.resolve_reference_args(args, parser)
    assert exc_info.value.code == 2
    assert "--rype-ref-test GRCh38 p99: no reference has this name and version" in (
        capsys.readouterr().err
    )


def test_resolve_with_no_flag_given_makes_no_call(monkeypatch):
    calls = _serve(monkeypatch, {})
    parser = _parser()
    args = parser.parse_args([])
    _reference_handle.resolve_reference_args(args, parser)
    assert calls == []
    assert args.rype_test_reference_idx is None


@pytest.mark.parametrize("dest", ["x_reference_idx", "preference"])
def test_a_dest_not_naming_a_reference_is_refused(dest):
    with pytest.raises(ValueError, match="must be 'reference' or end in '_reference'"):
        _reference_handle.add_reference_argument(
            argparse.ArgumentParser(), "--x", dest=dest, help="h"
        )


def test_public_body_names_every_reference_and_drops_no_other_key(monkeypatch):
    """Every `*reference_idx` key becomes `*reference` with `{name, version}`, at any
    depth; one GET per distinct idx; a deleted reference prints as None."""
    calls = _serve(
        monkeypatch,
        {
            (f"{_BASE}{URL_REFERENCE_BY_IDX.format(reference_idx=5)}", frozenset()): (
                200,
                _row(5, "GRCh38", "p14"),
            ),
            (f"{_BASE}{URL_REFERENCE_BY_IDX.format(reference_idx=6)}", frozenset()): (
                404,
                {"detail": "not found"},
            ),
        },
    )
    body = {
        "work_ticket_idx": 9,
        "scope_target": {"kind": "reference", "reference_idx": 5},
        "action_context": {
            "host_rype_reference_idx": 5,
            "host_minimap2_reference_idx": None,
            "source_reference_idx": 6,
            "mask_idx": 3,
        },
    }
    public = _reference_handle.public_body(body, _reference_handle.ReferenceHandles(_BASE, "t"))
    assert public == {
        "work_ticket_idx": 9,
        "scope_target": {"kind": "reference", "reference": {"name": "GRCh38", "version": "p14"}},
        "action_context": {
            "host_rype_reference": {"name": "GRCh38", "version": "p14"},
            "host_minimap2_reference": None,
            "source_reference": None,
            "mask_idx": 3,
        },
    }
    assert len(calls) == 2


def test_public_body_drops_the_idx_of_a_reference_row(monkeypatch):
    """A reference row already names itself; it only loses its reference_idx."""
    calls = _serve(monkeypatch, {})
    rows = [_row(5, "GRCh38", "p14")]
    public = _reference_handle.public_body(rows, _reference_handle.ReferenceHandles(_BASE, "t"))
    assert public == [{"name": "GRCh38", "version": "p14"}]
    assert calls == []


def test_resolve_reports_a_filter_the_server_ignored_on_one_line(monkeypatch, capsys):
    """More than one row for one pair exits 1 with an error line, not a traceback."""
    _serve(monkeypatch, {_list_key("wol", "3"): (200, [_row(1, "a", "1"), _row(2, "b", "1")])})
    parser = _parser()
    args = parser.parse_args(["--rype-ref-test", "wol", "3"])
    with pytest.raises(SystemExit) as exc_info:
        _reference_handle.resolve_reference_args(args, parser)
    assert exc_info.value.code == 1
    assert "ignored the filter" in capsys.readouterr().err


def test_context_with_reference_idx_inverts_public_body():
    """What `public_body` printed comes back as the context the server takes, at any
    depth, without a lookup for a key that names no reference."""
    lookups: list = []

    def lookup(name, version):
        lookups.append((name, version))
        return {("wol", "3"): 22, ("GRCh38", "p14"): 5}[(name, version)]

    context = {
        "mask_idx": 3,
        "sylph_reference": {"name": "wol", "version": "3"},
        "steps": [{"host_reference": {"name": "GRCh38", "version": "p14"}}],
    }
    assert _reference_handle.context_with_reference_idx(context, lookup) == {
        "mask_idx": 3,
        "sylph_reference_idx": 22,
        "steps": [{"host_reference_idx": 5}],
    }
    assert lookups == [("wol", "3"), ("GRCh38", "p14")]
    assert _reference_handle.context_with_reference_idx({"mask_idx": 3}, None) == {"mask_idx": 3}


def test_reference_label_names_a_reference_or_a_deleted_one():
    assert _reference_handle.reference_label({"name": "wol", "version": "3"}) == "wol 3"
    assert _reference_handle.reference_label(None) == "(no such reference)"


# A `print(json.dumps(...))` in the user CLI that need not pass through
# `rewrite_output`, keyed (module, function), with why. A renderer passed to
# `run_http_subcommand` as `render=` needs no entry: its body is rewritten.
_UNREWRITTEN_JSON_PRINTS = {
    ("sequencing.py", "_handle_run_preflight_convert_legacy"): "prints only the local output path",
    ("terms.py", "_handle_terms_show"): "prints the anonymous GET /terms, which names no reference",
}


def _renderers(tree: ast.AST) -> set[str]:
    """Names of the functions `tree` passes to `run_http_subcommand` as `render=`."""
    return {
        keyword.value.id
        for node in ast.walk(tree)
        if _is_call_to(node, "run_http_subcommand")
        for keyword in node.keywords
        if keyword.arg == "render" and isinstance(keyword.value, ast.Name)
    }


_FUNCTION_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def _own_nodes(func: ast.AST):
    """The nodes of `func`'s body, not descending into a function nested in it."""
    stack = list(ast.iter_child_nodes(func))
    while stack:
        node = stack.pop()
        yield node
        if not isinstance(node, _FUNCTION_NODES):
            stack.extend(ast.iter_child_nodes(node))


# Modules outside `cli/user/` whose commands the user CLI registers (its `add_user_*` imports).
_SHARED_USER_MODULES = (
    "_host_contig_flag.py",
    "_host_filter_profile.py",
    "_reference_derivation.py",
    "_reference_exclusion.py",
)


def _json_prints(tree: ast.AST):
    """Yield (function name, printed expression, names bound from `rewrite_output`)
    for each `print(json.dumps(X, …))` in `tree`, X being the printed expression and
    the function the innermost one holding the print."""
    for func in ast.walk(tree):
        if not isinstance(func, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        rewritten = {
            target.id
            for node in _own_nodes(func)
            if isinstance(node, ast.Assign) and _is_call_to(node.value, "rewrite_output")
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        for node in _own_nodes(func):
            if (
                _is_call_to(node, "print")
                and node.args
                and _is_call_to(node.args[0], "dumps")
                and node.args[0].args
            ):
                yield func.name, node.args[0].args[0], rewritten


def _is_call_to(node: ast.AST, name: str) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    return (isinstance(func, ast.Name) and func.id == name) or (
        isinstance(func, ast.Attribute) and func.attr == name
    )


def test_every_json_print_in_the_user_cli_passes_through_rewrite_output():
    """`run_http_subcommand` rewrites what it prints; a handler printing JSON itself
    has to call `rewrite_output`, or a `reference_idx` in its body reaches the user.
    A print that holds no server data is listed in `_UNREWRITTEN_JSON_PRINTS`."""
    user_dir = Path(user_cli.__file__).parent
    parser_tree = ast.parse((user_dir / "_parser.py").read_text())
    registered = {
        f"{node.module}.py"
        for node in ast.walk(parser_tree)
        if isinstance(node, ast.ImportFrom)
        and node.level == 2
        and any(alias.name.startswith("add_user_") for alias in node.names)
    }
    assert registered == set(_SHARED_USER_MODULES)
    paths = [*sorted(user_dir.glob("*.py")), *(user_dir.parent / m for m in _SHARED_USER_MODULES)]
    unrewritten = []
    seen_exempt = set()
    for path in paths:
        tree = ast.parse(path.read_text(), filename=str(path))
        renderers = _renderers(tree)
        for func_name, printed, rewritten in _json_prints(tree):
            if _is_call_to(printed, "rewrite_output") or (
                isinstance(printed, ast.Name) and printed.id in rewritten
            ):
                continue
            if func_name in renderers:
                continue
            key = (path.name, func_name)
            if key in _UNREWRITTEN_JSON_PRINTS:
                seen_exempt.add(key)
                continue
            unrewritten.append(f"{path.name}:{printed.lineno} in {func_name}")
    assert unrewritten == []
    assert seen_exempt == set(_UNREWRITTEN_JSON_PRINTS)


def _by_idx_key(idx: int):
    return (f"{_BASE}{URL_REFERENCE_BY_IDX.format(reference_idx=idx)}", frozenset())


def test_a_failed_name_lookup_prints_a_placeholder_not_the_idx(monkeypatch):
    """The answer is already the server's (a ticket was accepted, rows were read):
    a failing name lookup neither turns it into an error nor prints the idx."""
    _serve(monkeypatch, {_by_idx_key(22): (500, {"detail": "boom"})})
    body = {"work_ticket_idx": 1, "action_context": {"placement_reference_idx": 22}}
    public = _reference_handle.public_body(body, _reference_handle.ReferenceHandles(_BASE, "t"))
    assert public == {
        "work_ticket_idx": 1,
        "action_context": {"placement_reference": _reference_handle.LOOKUP_FAILED_LABEL},
    }


def test_an_unreachable_name_lookup_prints_a_placeholder(monkeypatch):
    def unreachable(method, url, **kwargs):
        raise httpx.ConnectError("refused", request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", unreachable)
    handles = _reference_handle.ReferenceHandles(_BASE, "t")
    assert handles.label(22) == _reference_handle.LOOKUP_FAILED_LABEL


def test_an_error_body_names_the_reference_by_name_and_version(monkeypatch, capsys):
    """A refusal's JSON detail passes through the installed rewriter, with the token
    the refused request carried."""
    _serve(monkeypatch, {_by_idx_key(22): (200, _row(22, "WoL", "3"))})
    seen_tokens = []

    def rewriter(body, token):
        seen_tokens.append(token)
        return _reference_handle.public_body(body, _reference_handle.ReferenceHandles(_BASE, token))

    monkeypatch.setattr(_common, "_output_rewriter", rewriter)
    request = httpx.Request("POST", f"{_BASE}/x", headers=_common._auth_headers("qk_user"))
    detail = {"detail": {"reason": "reference WoL 3 has no build", "placement_reference_idx": 22}}
    _common.print_http_status_error(httpx.Response(422, json=detail, request=request))
    err = capsys.readouterr().err
    assert '"placement_reference":{"name":"WoL","version":"3"}' in err
    assert "reference_idx" not in err and ":22" not in err
    assert seen_tokens == ["qk_user"]


def test_an_error_body_prints_as_sent_without_a_rewriter(capsys):
    request = httpx.Request("POST", f"{_BASE}/x")
    response = httpx.Response(422, json={"detail": {"reference_idx": 22}}, request=request)
    _common.print_http_status_error(response)
    assert capsys.readouterr().err == f"http error 422: {response.text}\n"


@pytest.mark.parametrize("key", ["preference", "preference_idx", "referenced"])
def test_a_key_that_only_ends_in_the_letters_is_not_a_reference(key):
    """Only `reference`, `reference_idx` and keys ending `_reference` or
    `_reference_idx` are translated."""
    body = {key: 3}
    assert _reference_handle.context_with_reference_idx(body, None) == body
    assert _reference_handle.public_body(body, None) == body


def test_an_error_body_the_rewrite_leaves_alone_prints_as_the_server_sent_it(monkeypatch, capsys):
    """The re-serialized body is byte-identical to FastAPI's JSONResponse rendering of
    it, non-ASCII text included."""
    from fastapi.responses import JSONResponse

    monkeypatch.setattr(_common, "_output_rewriter", lambda body, token: body)
    content = {"detail": {"reason": "réf ü — no build", "n": [1, 2]}}
    sent = JSONResponse(content).body
    request = httpx.Request("POST", f"{_BASE}/x", headers=_common._auth_headers("t"))
    _common.print_http_status_error(httpx.Response(422, content=sent, request=request))
    assert capsys.readouterr().err == f"http error 422: {sent.decode()}\n"


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, content=b"<html>proxy page</html>"),
        httpx.Response(200, content=b"\xff\xfe{"),
        httpx.Response(200, json={"reference_idx": 22}),
        httpx.Response(200, json=[]),
        httpx.Response(200, json={"name": "", "version": "3"}),
    ],
    ids=["not-json", "not-utf8", "no-name", "not-a-row", "invalid-name"],
)
def test_a_lookup_answering_no_reference_row_prints_the_placeholder(monkeypatch, capsys, response):
    """A refused request still prints the server's own error, with the placeholder
    where the reference's name could not be read, not a traceback."""

    def answer(method, url, **kwargs):
        response.request = httpx.Request(method, url)
        return response

    monkeypatch.setattr(_common.httpx, "request", answer)
    monkeypatch.setattr(
        _common,
        "_output_rewriter",
        lambda body, token: _reference_handle.public_body(
            body, _reference_handle.ReferenceHandles(_BASE, token)
        ),
    )
    request = httpx.Request("POST", f"{_BASE}/x", headers=_common._auth_headers("t"))
    refused = httpx.Response(422, json={"detail": {"placement_reference_idx": 22}}, request=request)
    _common.print_http_status_error(refused)
    err = capsys.readouterr().err
    placeholder = json.dumps(_reference_handle.LOOKUP_FAILED_LABEL)
    assert err == f'http error 422: {{"detail":{{"placement_reference":{placeholder}}}}}\n'

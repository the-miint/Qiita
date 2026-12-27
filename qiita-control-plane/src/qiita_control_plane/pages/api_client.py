"""Page handlers read and write through the REST API, in process.

`call_api` sends the request through the same app with `httpx.ASGITransport`, so a
page gets exactly the API's checks, errors and fields. The caller passes the
bearer token (`session.PageViewer.api_token`; a page with no session calls
anonymously); a page request that carries the background-refresh header passes it
on, so the inner call records no token use either. `ASGITransport`
re-raises an exception the inner route does not handle (`raise_app_exceptions`),
so it reaches the page route and its 500 page (`routing.PageRoute`).
"""

import logging
from dataclasses import dataclass
from typing import Any

import httpx
from markupsafe import Markup
from pydantic import TypeAdapter, ValidationError
from qiita_common.auth_constants import BEARER_PREFIX
from starlette.requests import Request

from ..auth.browser_session import REFRESH_HEADER
from .i18n import page_text

_log = logging.getLogger(__name__)

# The host name in-process requests carry; nothing resolves it.
IN_PROCESS_BASE_URL = "http://qiita-in-process"


@dataclass(frozen=True)
class ApiAnswer:
    status_code: int
    # The parsed body when the API answered JSON, else None.
    body: Any

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    @property
    def server_detail(self) -> str | None:
        """The error's reason as the server wrote it: `detail` when it is text, or
        an object's `reason`. None when the body carries neither, as a non-JSON
        body (a proxy's 502) does."""
        if not isinstance(self.body, dict):
            return None
        detail = self.body.get("detail")
        if isinstance(detail, str):
            return detail
        if isinstance(detail, dict) and isinstance(detail.get("reason"), str):
            return detail["reason"]
        return None

    def error_message(self) -> Markup:
        """What a page shows for a call it could not use: the server's reason,
        untranslated and marked `lang="en"`, or a catalog message when it gave none.
        A success the page could not use has its own catalog message, since its
        status explains nothing."""
        if self.ok:
            return page_text("The server answered, but not in a form this page can read.")
        detail = self.server_detail
        if detail is not None:
            return Markup('<span lang="en">{}</span>').format(detail)
        return page_text(
            "The server answered with status %(status)s and no explanation.",
            status=self.status_code,
        )


class UnreadableAnswer(Exception):
    """A successful in-process answer whose body is not what the page reads it as.
    A page route answers it with the 502 page (`routing.PageRoute`); a section of a
    page that shows without its read catches it and shows its own message."""


# What stands for a `loc` part taken from the body (a dict key, a key the model
# forbids) in `read_body`'s message.
_BODY_KEY = "*"
# The part pydantic appends to `loc` when a dict key, not its value, fails.
_KEY_MARKER = "[key]"


# The keys of a pydantic-core `CoreSchema` node whose values are schemas, or lists or
# tuples of them, that validation runs (read from `pydantic_core.core_schema`).
# `fields` and `choices` also hold schemas; `_walk_declared` reads them by node type.
# Every other key (`metadata`, which holds a field's `json_schema_extra`, `default`,
# `serialization`, `config`, `cls`, `ref`, ...) holds data, so the walk never reads it.
_SCHEMA_KEYS = (
    "schema",
    "items_schema",
    "keys_schema",
    "values_schema",
    "extras_schema",
    "extras_keys_schema",
    "steps",
    "definitions",
    "lax_schema",
    "strict_schema",
    "json_schema",
    "python_schema",
    "arguments_schema",
    "var_args_schema",
    "var_kwargs_schema",
    "return_schema",
)
# The node types that hold a field's `validation_alias`.
_FIELD_TYPES = ("model-field", "typed-dict-field", "dataclass-field")


def _alias_names(alias: Any) -> list[str]:
    """The text parts of a `validation_alias`: a str, or a list or tuple of str and
    int parts (a path), or a list or tuple of those (choices). Any other shape gives
    no names, so its parts become `_BODY_KEY`."""
    if isinstance(alias, str):
        return [alias]
    if not isinstance(alias, list | tuple):
        return []
    names: list[str] = []
    for item in alias:
        path = item if isinstance(item, list | tuple) else (item,)
        for part in path:
            if isinstance(part, str):
                names.append(part)
            elif not isinstance(part, int):
                return []
    return names


def _walk_declared(schema: Any) -> frozenset[str]:
    names: set[str] = set()
    seen: set[int] = set()
    stack = [schema]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, list | tuple):
            stack.extend(node)
            continue
        if not isinstance(node, dict):
            continue
        kind = node.get("type")
        fields = node.get("fields")
        if kind in ("model-fields", "typed-dict") and isinstance(fields, dict):
            names.update(name for name in fields if isinstance(name, str))
            stack.extend(fields.values())
        elif kind == "dataclass-args" and isinstance(fields, list | tuple):
            for field in fields:
                if isinstance(field, dict) and isinstance(field.get("name"), str):
                    names.add(field["name"])
            stack.extend(fields)
        choices = node.get("choices")
        if kind == "tagged-union" and isinstance(choices, dict):
            names.update(str(tag) for tag in choices)
            stack.extend(choices.values())
        elif kind == "union" and isinstance(choices, list | tuple):
            # A member is a schema or a (schema, label) pair; the label is not walked
            # into, being text, and is not declared (`_loc_text`).
            stack.extend(choices)
        if kind in _FIELD_TYPES:
            names.update(_alias_names(node.get("validation_alias")))
        stack.extend(node[key] for key in _SCHEMA_KEYS if key in node)
    return frozenset(names)


def _declared_names(schema: Any) -> frozenset[str]:
    """The names a pydantic core schema declares, which a `loc` may hold without
    taking them from the input: field names, validation aliases, and the tags of a
    tagged union. A walk that raises gives no names, so every text part of `loc`
    becomes `_BODY_KEY`; the warning names only the exception's type, since its text
    may quote a value."""
    try:
        return _walk_declared(schema)
    except Exception as exc:
        _log.warning("could not read the names a schema declares: %s", type(exc).__name__)
        return frozenset()


def _loc_text(loc: tuple[int | str, ...], declared: frozenset[str]) -> str:
    """`loc` with each part taken from the body replaced by `_BODY_KEY`. A JSON
    body's keys are text, so an int part is a list or tuple index. A text part
    is kept when the schema declares it or it is `_KEY_MARKER`; any other is a dict
    key or a key the model forbids, both taken from the body. A union member's
    label is not a declared name either, so it is replaced too."""
    parts = (
        str(part) if isinstance(part, int) or part in declared or part == _KEY_MARKER else _BODY_KEY
        for part in loc
    )
    return ".".join(parts) or "(body)"


def read_body[T](answer: ApiAnswer, adapter: TypeAdapter[T]) -> T:
    """The body of a successful `answer`, validated as `adapter`'s type, or
    `UnreadableAnswer` naming where (`_loc_text`) and how (the error type) each
    value failed. The exception carries no value or key from the body, and is raised
    outside the `except` block so that neither its `__cause__` nor its `__context__`
    holds the `ValidationError`: that error's text quotes the input, and a page reads
    emails and profile text, so a log of either would hold them."""
    try:
        return adapter.validate_python(answer.body)
    except ValidationError as exc:
        errors = exc.errors(include_url=False, include_context=False, include_input=False)
    declared = _declared_names(adapter.core_schema)
    failures = "; ".join(
        f"{_loc_text(error['loc'], declared)}: {error['type']}" for error in errors
    )
    raise UnreadableAnswer(f"a {answer.status_code} answer does not fit {adapter!r}: {failures}")


async def call_api(
    request: Request,
    method: str,
    url: str,
    *,
    token: str | None = None,
    params: dict[str, Any] | None = None,
    json: Any = None,
    records_use: bool = True,
) -> ApiAnswer:
    """Call an `/api/v1` route through this app, as the bearer of `token`. The call
    records the token's use unless the page request is a refresh or `records_use` is
    False; both send the refresh header (`auth.browser_session.records_use`)."""
    headers = {"Authorization": f"{BEARER_PREFIX}{token}"} if token is not None else {}
    if REFRESH_HEADER in request.headers:
        headers[REFRESH_HEADER] = request.headers[REFRESH_HEADER]
    elif not records_use:
        headers[REFRESH_HEADER] = "1"
    transport = httpx.ASGITransport(app=request.app, raise_app_exceptions=True)
    async with httpx.AsyncClient(transport=transport, base_url=IN_PROCESS_BASE_URL) as client:
        response = await client.request(method, url, params=params, json=json, headers=headers)
    body: Any = None
    if response.headers.get("content-type", "").lower().startswith("application/json"):
        try:
            body = response.json()
        except ValueError:
            # A body that says JSON and is not keeps its status; the page shows
            # the fallback message instead of failing on the parse.
            body = None
    return ApiAnswer(status_code=response.status_code, body=body)

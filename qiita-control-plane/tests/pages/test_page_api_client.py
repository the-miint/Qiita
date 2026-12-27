"""Page handlers calling `/api/v1` in process."""

import logging
import threading
from typing import Annotated, Any, Literal

import pytest
from fastapi import Header
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import AliasChoices, AliasPath, BaseModel, Field, TypeAdapter
from pydantic.dataclasses import dataclass as pydantic_dataclass
from qiita_common.auth_constants import API_PREFIX
from starlette.requests import Request
from starlette.responses import HTMLResponse

from qiita_control_plane.auth.browser_session import REFRESH_HEADER
from qiita_control_plane.pages import api_client
from qiita_control_plane.pages.api_client import ApiAnswer, UnreadableAnswer, call_api, read_body
from qiita_control_plane.pages.rendering import PAGE_ENVIRONMENT, render_page

from .conftest import client_for

_SHOW = PAGE_ENVIRONMENT.from_string(
    '<p id="label">{{ _("Settings") }}</p><p id="msg">{{ message }}</p>'
)


async def test_a_page_with_an_inner_call_renders_in_its_own_language(page_app):
    """The inner request runs in the page's task; it must not change the page's
    language."""

    @page_app.api.get("/probe")
    async def api_probe() -> dict[str, bool]:
        return {"ok": True}

    @page_app.pages.get("/probe-page")
    async def probe(request: Request) -> HTMLResponse:
        answer = await call_api(request, "GET", f"{API_PREFIX}/probe")
        assert answer.ok and answer.body == {"ok": True}
        return await render_page(request, _SHOW, {"message": ""})

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-page", headers={"accept-language": "es-MX"})
    assert response.status_code == 200
    assert "<html" not in response.text  # the probe template has no layout
    assert '<p id="label">Configuración</p>' in response.text


async def test_the_callers_token_is_sent_as_a_bearer(page_app):
    seen: list[str | None] = []

    @page_app.api.get("/probe-auth")
    async def api_probe(authorization: str | None = Header(default=None)) -> dict[str, bool]:
        seen.append(authorization)
        return {"ok": True}

    @page_app.pages.get("/probe-auth-page")
    async def probe(request: Request) -> HTMLResponse:
        await call_api(request, "GET", f"{API_PREFIX}/probe-auth")
        await call_api(request, "GET", f"{API_PREFIX}/probe-auth", token="tok")
        return await render_page(request, _SHOW, {"message": ""})

    async with client_for(page_app.build()) as client:
        await client.get("/probe-auth-page")
    assert seen == [None, "Bearer tok"]


async def test_a_call_that_records_no_use_sends_the_refresh_header(page_app):
    """`records_use=False` sends the refresh header, as a refresh page request's
    calls do, so the inner request starts no background write of the token's use."""
    seen: list[str | None] = []

    @page_app.api.get("/probe-use")
    async def api_probe(request: Request) -> dict[str, bool]:
        seen.append(request.headers.get(REFRESH_HEADER))
        return {"ok": True}

    @page_app.pages.get("/probe-use-page")
    async def probe(request: Request) -> HTMLResponse:
        await call_api(request, "GET", f"{API_PREFIX}/probe-use", token="tok")
        await call_api(request, "GET", f"{API_PREFIX}/probe-use", token="tok", records_use=False)
        return await render_page(request, _SHOW, {"message": ""})

    async with client_for(page_app.build()) as client:
        await client.get("/probe-use-page")
        await client.get("/probe-use-page", headers={REFRESH_HEADER: "1"})
    assert seen == [None, "1", "1", "1"]


async def test_an_exception_in_the_inner_route_reaches_the_pages_500(page_app, caplog):
    @page_app.api.get("/probe-broken")
    async def api_probe() -> dict[str, bool]:
        raise RuntimeError("inner boom")

    @page_app.pages.get("/probe-broken-page")
    async def probe(request: Request) -> HTMLResponse:
        await call_api(request, "GET", f"{API_PREFIX}/probe-broken")
        raise AssertionError("not reached")

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-broken-page")
    assert response.status_code == 500
    assert response.headers["content-type"].startswith("text/html")
    assert "<h1>Something went wrong</h1>" in response.text
    assert "inner boom" in caplog.text


async def test_a_non_json_error_body_gets_a_fallback_message(page_app):
    @page_app.api.get("/probe-proxy")
    async def api_probe() -> PlainTextResponse:
        return PlainTextResponse("<html>Bad Gateway</html>", status_code=502)

    @page_app.pages.get("/probe-proxy-page")
    async def probe(request: Request) -> HTMLResponse:
        answer = await call_api(request, "GET", f"{API_PREFIX}/probe-proxy")
        assert answer.body is None and answer.server_detail is None
        return await render_page(request, _SHOW, {"message": answer.error_message()})

    async with client_for(page_app.build()) as client:
        en = await client.get("/probe-proxy-page")
        es = await client.get("/probe-proxy-page", headers={"accept-language": "es"})
    assert '<p id="msg">The server answered with status 502 and no explanation.</p>' in en.text
    assert '<p id="msg">El servidor respondió con el estado 502 y sin explicación.</p>' in es.text


async def test_a_body_that_claims_json_and_is_not_gets_the_fallback_message(page_app):
    @page_app.api.get("/probe-bad-json")
    async def api_probe() -> PlainTextResponse:
        return PlainTextResponse("{not json", status_code=500, media_type="application/json")

    @page_app.pages.get("/probe-bad-json-page")
    async def probe(request: Request) -> HTMLResponse:
        answer = await call_api(request, "GET", f"{API_PREFIX}/probe-bad-json")
        assert answer.status_code == 500 and answer.body is None
        return await render_page(request, _SHOW, {"message": answer.error_message()})

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-bad-json-page")
    assert response.status_code == 200
    assert "The server answered with status 500 and no explanation." in response.text


async def test_a_json_detail_is_shown_as_the_server_wrote_it(page_app):
    @page_app.api.get("/probe-refused")
    async def api_probe() -> JSONResponse:
        return JSONResponse({"detail": {"reason": "reap_pending <now>"}}, status_code=409)

    @page_app.pages.get("/probe-refused-page")
    async def probe(request: Request) -> HTMLResponse:
        answer = await call_api(request, "GET", f"{API_PREFIX}/probe-refused")
        return await render_page(request, _SHOW, {"message": answer.error_message()})

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-refused-page", headers={"accept-language": "es"})
    assert '<p id="msg"><span lang="en">reap_pending &lt;now&gt;</span></p>' in response.text


async def test_a_success_the_page_cannot_use_says_so_and_not_its_status(page_app):
    """A 2xx explains nothing, even when its body carries a `detail`."""

    @page_app.api.get("/probe-odd")
    async def api_probe() -> dict[str, str]:
        return {"detail": "fine"}

    @page_app.pages.get("/probe-odd-page")
    async def probe(request: Request) -> HTMLResponse:
        answer = await call_api(request, "GET", f"{API_PREFIX}/probe-odd")
        return await render_page(request, _SHOW, {"message": answer.error_message()})

    async with client_for(page_app.build()) as client:
        en = await client.get("/probe-odd-page")
        es = await client.get("/probe-odd-page", headers={"accept-language": "es"})
    assert '<p id="msg">The server answered, but not in a form this page can read.</p>' in en.text
    assert "status 200" not in en.text and "fine" not in en.text
    assert (
        '<p id="msg">El servidor respondió, pero no en una forma que esta página pueda leer.</p>'
        in es.text
    )


class _Probe(BaseModel):
    wanted: int


async def test_an_answer_that_does_not_fit_its_model_is_the_502_page(page_app, caplog):
    @page_app.api.get("/probe-shape")
    async def api_probe() -> dict[str, int]:
        return {"other": 1}

    @page_app.pages.get("/probe-shape-page")
    async def probe(request: Request) -> HTMLResponse:
        read_body(await call_api(request, "GET", f"{API_PREFIX}/probe-shape"), TypeAdapter(_Probe))
        raise AssertionError("not reached")

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-shape-page")
    assert response.status_code == 502
    assert "<h1>Something went wrong</h1>" in response.text
    assert "TypeAdapter(_Probe)" in caplog.text and "wanted" in caplog.text


async def test_the_log_of_an_unreadable_answer_holds_no_value_from_its_body(page_app, caplog):
    """The logged record names where and how the body failed, never what it held: a
    page reads emails and profile text."""
    leaked = "reader.leak@example.org"

    @page_app.api.get("/probe-leak")
    async def api_probe() -> dict[str, str]:
        return {"wanted": leaked, "other": leaked}

    @page_app.pages.get("/probe-leak-page")
    async def probe(request: Request) -> HTMLResponse:
        read_body(await call_api(request, "GET", f"{API_PREFIX}/probe-leak"), TypeAdapter(_Probe))
        raise AssertionError("not reached")

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-leak-page")
    assert response.status_code == 502
    (record,) = [r for r in caplog.records if r.exc_info is not None]
    logged = logging.Formatter().format(record)
    assert "wanted: int_parsing" in logged
    assert leaked not in logged and "reader.leak" not in logged
    assert "ValidationError" not in logged


class _Keyed(BaseModel):
    counts: dict[str, int]


_KEY = "reader.key@example.org"


@pytest.mark.parametrize(
    ("adapter", "body", "where"),
    [
        (TypeAdapter(dict[Literal["a"], int]), {_KEY: 1}, "*.[key]: literal_error"),
        (TypeAdapter(_Keyed), {"counts": {_KEY: "z"}}, "counts.*: int_parsing"),
        (TypeAdapter(list[_Keyed]), [{"counts": {_KEY: "z"}}], "0.counts.*: int_parsing"),
    ],
    ids=["failing-key", "failing-value-under-a-text-key", "under-a-list-index"],
)
def test_the_log_of_an_unreadable_answer_holds_no_key_from_its_body(adapter, body, where, caplog):
    """Pydantic puts a failing dict key, or the key above a failing value, into
    `loc`; the message keeps the declared field names and list indexes and puts `*`
    for the key."""
    with pytest.raises(UnreadableAnswer) as raised:
        read_body(ApiAnswer(200, body), adapter)
    logging.getLogger("probe").error("unreadable", exc_info=raised.value)
    logged = logging.Formatter().format(caplog.records[-1])
    assert where in logged
    assert _KEY not in logged and "reader.key" not in logged


def test_an_unreadable_answer_holds_no_validation_error_in_its_chain():
    with pytest.raises(UnreadableAnswer) as raised:
        read_body(ApiAnswer(200, {"other": 1}), TypeAdapter(_Probe))
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_server_detail_reads_text_or_a_reason():
    assert ApiAnswer(400, {"detail": "bad"}).server_detail == "bad"
    assert ApiAnswer(403, {"detail": {"reason": "no", "missing_scopes": []}}).server_detail == "no"
    assert ApiAnswer(422, {"detail": [{"loc": ["body"]}]}).server_detail is None
    assert ApiAnswer(502, None).server_detail is None


def _unreadable_within(adapter: TypeAdapter[Any], body: Any, seconds: float = 5.0) -> str:
    """The message of the `UnreadableAnswer` that `read_body` raises for `body`,
    failing the test if it raises anything else or has not returned in `seconds`
    (`read_body` runs on the event loop, so a walk that does not end holds it)."""
    outcome: list[BaseException | None] = []

    def run() -> None:
        try:
            read_body(ApiAnswer(200, body), adapter)
        except BaseException as exc:  # noqa: BLE001 - the test inspects it
            outcome.append(exc)
        else:
            outcome.append(None)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(seconds)
    assert outcome, f"read_body had not returned after {seconds}s"
    (raised,) = outcome
    assert isinstance(raised, UnreadableAnswer), repr(raised)
    return str(raised)


class _ExtraLooksLikeFields(BaseModel):
    a: int = Field(json_schema_extra={"type": "model-fields"})


class _ExtraDeclaresTheKey(BaseModel):
    counts: dict[str, int] = Field(
        json_schema_extra={"type": "model-fields", "fields": {_KEY: {"type": "model-field"}}}
    )


class _ExtraLooksLikeAnAliasedField(BaseModel):
    counts: dict[str, int] = Field(
        json_schema_extra={"type": "model-field", "validation_alias": _KEY}
    )


class _DefaultLooksLikeATypedDict(BaseModel):
    a: dict[str, Any] = Field(default={"type": "typed-dict"})
    b: int


_CYCLE: list[Any] = []
_CYCLE.append(_CYCLE)


class _CyclicDefault(BaseModel):
    a: list[Any] = Field(default=_CYCLE)
    b: int


@pytest.mark.parametrize(
    ("adapter", "body", "where"),
    [
        (TypeAdapter(_ExtraLooksLikeFields), {"a": _KEY}, "a: int_parsing"),
        (TypeAdapter(_ExtraDeclaresTheKey), {"counts": {_KEY: _KEY}}, "counts.*: int_parsing"),
        (
            TypeAdapter(_ExtraLooksLikeAnAliasedField),
            {"counts": {_KEY: _KEY}},
            "counts.*: int_parsing",
        ),
        (TypeAdapter(_DefaultLooksLikeATypedDict), {"b": _KEY}, "b: int_parsing"),
        (TypeAdapter(_CyclicDefault), {"b": _KEY}, "b: int_parsing"),
    ],
    ids=[
        "extra-typed-model-fields",
        "extra-declaring-a-body-key",
        "extra-aliasing-a-body-key",
        "default-typed-typed-dict",
        "cyclic-default",
    ],
)
def test_data_inside_a_schema_is_not_read_as_a_schema(adapter, body, where):
    """A field's `json_schema_extra` (kept in the core schema's `metadata`) and its
    default are data that may look like schema nodes; the walk does not read them,
    so they neither break `read_body` nor declare a body key."""
    message = _unreadable_within(adapter, body)
    assert message.endswith(where)
    assert _KEY not in message and "reader.key" not in message


def test_a_cycle_in_the_schema_ends_the_walk():
    adapter = TypeAdapter(_Keyed)
    node: dict[str, Any] = {"type": "model-fields", "fields": {"counts": {"type": "model-field"}}}
    node["fields"]["counts"]["schema"] = node
    adapter.core_schema = node  # type: ignore[assignment] - the names only; validation is unchanged
    message = _unreadable_within(adapter, {"counts": {_KEY: _KEY}})
    assert message.endswith("counts.*: int_parsing")
    assert _KEY not in message


@pytest.mark.parametrize(
    "alias",
    [5, [{"x": 1}], [_KEY, {"x": 1}], [[_KEY, {"x": 1}]]],
    ids=["int", "choice-of-a-dict", "a-text-choice-beside-a-dict", "a-path-holding-a-dict"],
)
def test_an_alias_of_no_known_shape_declares_none_of_its_parts(alias):
    """Pydantic refuses such an alias on a model, so only a hand-built schema has
    one; the walk declares no name from the alias, not even a text part that sits
    beside the unrecognized one."""
    adapter = TypeAdapter(_Keyed)
    node = {
        "type": "model-fields",
        "fields": {"counts": {"type": "model-field", "validation_alias": alias}},
    }
    adapter.core_schema = node  # type: ignore[assignment] - the names only; validation is unchanged
    assert api_client._walk_declared(node) == {"counts"}
    message = _unreadable_within(adapter, {"counts": {_KEY: _KEY}})
    assert message.endswith("counts.*: int_parsing")
    assert _KEY not in message


def test_a_walk_that_raises_declares_nothing_and_logs_no_value(monkeypatch, caplog):
    def broken(schema: Any) -> frozenset[str]:
        raise RuntimeError(_KEY)

    monkeypatch.setattr(api_client, "_walk_declared", broken)
    with pytest.raises(UnreadableAnswer) as raised:
        read_body(ApiAnswer(200, {"counts": {_KEY: _KEY}}), TypeAdapter(_Keyed))
    assert str(raised.value).endswith("*.*: int_parsing")
    assert _KEY not in str(raised.value)
    assert "could not read the names a schema declares: RuntimeError" in caplog.text
    assert _KEY not in caplog.text


class _Aliased(BaseModel):
    a: int = Field(validation_alias="alpha")
    counts: dict[str, int] = {}


class _AliasedByChoiceOrPath(BaseModel):
    a: int = Field(validation_alias=AliasChoices("alpha", AliasPath("deep", 0, "inner")))
    counts: dict[str, int] = {}


class _TagA(BaseModel):
    kind: Literal["a"]
    counts: dict[str, int]


class _TagB(BaseModel):
    kind: Literal["b"]


@pydantic_dataclass
class _Dataclass:
    x: int
    counts: dict[str, int]


@pytest.mark.parametrize(
    ("adapter", "body", "where"),
    [
        (
            TypeAdapter(_Aliased),
            {"alpha": "z", "counts": {_KEY: "z"}},
            "alpha: int_parsing; counts.*",
        ),
        (
            TypeAdapter(_AliasedByChoiceOrPath),
            {"deep": [{"inner": "z"}], "counts": {_KEY: "z"}},
            "deep.0.inner: int_parsing; counts.*",
        ),
        (
            TypeAdapter(Annotated[_TagA | _TagB, Field(discriminator="kind")]),
            {"kind": "a", "counts": {_KEY: "z"}},
            "a.counts.*: int_parsing",
        ),
        (TypeAdapter(_Dataclass), {"x": "z", "counts": {_KEY: "z"}}, "x: int_parsing; counts.*"),
        (
            TypeAdapter(_Keyed | _Probe),
            {"counts": {_KEY: "z"}},
            "*.counts.*: int_parsing; *.wanted: missing",
        ),
    ],
    ids=[
        "validation-alias",
        "alias-choices-and-path",
        "tagged-union",
        "pydantic-dataclass",
        "field-in-a-plain-union-member",
    ],
)
def test_declared_aliases_tags_and_dataclass_fields_are_kept(adapter, body, where):
    with pytest.raises(UnreadableAnswer) as raised:
        read_body(ApiAnswer(200, body), adapter)
    assert where in str(raised.value)
    assert _KEY not in str(raised.value)

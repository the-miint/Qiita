"""Page forms are read with limits on body size and field count, for the
urlencoded body a browser sends as well as multipart; beyond them, the 400 page."""

import re

import pytest
from qiita_common.page_paths import PAGE_SETTINGS
from starlette.requests import Request

from qiita_control_plane.pages.forms import DEFAULT_MAX_BODY_BYTES, read_page_form
from qiita_control_plane.pages.names import CSRF_FORM_FIELD

from .conftest import client_for

_FORM = {"content-type": "application/x-www-form-urlencoded"}


async def _csrf(client) -> str:
    page = await client.get(PAGE_SETTINGS)
    match = re.search(rf'name="{CSRF_FORM_FIELD}" value="([^"]+)"', page.text)
    assert match
    return match.group(1)


def _assert_refused(response) -> None:
    assert response.status_code == 400
    assert response.headers["content-type"].startswith("text/html")
    assert "<h1>This form cannot be read</h1>" in response.text
    assert "set-cookie" not in response.headers


async def test_an_urlencoded_form_with_too_many_fields_is_refused(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        data = {CSRF_FORM_FIELD: csrf, **{f"x{i}": "y" for i in range(50)}}
        response = await client.post(PAGE_SETTINGS, data=data, headers=_FORM)
    _assert_refused(response)


async def test_an_urlencoded_form_past_the_parsers_own_field_limit_is_refused(main_app):
    """More fields than Starlette's form parser allows by default (1000), in a body
    within the byte limit: the 400 page, as for any form over the limits."""
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        body = f"{CSRF_FORM_FIELD}={csrf}&" + "&".join(["x=y"] * 1100)
        assert len(body) < DEFAULT_MAX_BODY_BYTES
        response = await client.post(PAGE_SETTINGS, content=body, headers=_FORM)
    _assert_refused(response)


async def test_a_repeated_field_counts_toward_the_limit(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        body = f"{CSRF_FORM_FIELD}={csrf}&" + "&".join(["density=compact"] * 10)
        response = await client.post(PAGE_SETTINGS, content=body, headers=_FORM)
    _assert_refused(response)


async def test_a_multipart_form_with_too_many_fields_is_refused(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        files = {f"x{i}": (None, "y") for i in range(50)}
        files[CSRF_FORM_FIELD] = (None, csrf)
        response = await client.post(PAGE_SETTINGS, files=files)
    _assert_refused(response)


async def test_a_file_part_is_refused(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        response = await client.post(
            PAGE_SETTINGS,
            data={CSRF_FORM_FIELD: csrf},
            files={"upload": ("a.txt", b"hello", "text/plain")},
        )
    _assert_refused(response)


async def test_an_oversize_body_is_refused(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        data = {CSRF_FORM_FIELD: csrf, "density": "x" * DEFAULT_MAX_BODY_BYTES}
        response = await client.post(PAGE_SETTINGS, data=data, headers=_FORM)
    _assert_refused(response)


async def test_an_oversize_body_without_a_length_is_refused(main_app):
    """A chunked body declares no `Content-Length`; the reader counts as it reads."""

    async def chunks():
        for _ in range(DEFAULT_MAX_BODY_BYTES // 1024 + 2):
            yield b"density=" + b"x" * 1016

    async with client_for(main_app) as client:
        await _csrf(client)
        response = await client.post(PAGE_SETTINGS, content=chunks(), headers=_FORM)
    assert "content-length" not in response.request.headers
    _assert_refused(response)


async def test_a_body_that_is_not_a_form_is_refused(main_app):
    async with client_for(main_app) as client:
        csrf = await _csrf(client)
        response = await client.post(PAGE_SETTINGS, json={CSRF_FORM_FIELD: csrf})
    _assert_refused(response)


def _request(body: bytes, content_type: str) -> Request:
    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/",
        "headers": [(b"content-type", content_type.encode())],
    }
    return Request(scope, receive)


async def test_a_form_within_the_limits_is_read():
    form = await read_page_form(
        _request(b"a=1&b=2&b=3", "application/x-www-form-urlencoded"), max_fields=3
    )
    assert form.multi_items() == [("a", "1"), ("b", "2"), ("b", "3")]


async def test_the_field_limit_is_exact():
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as refused:
        await read_page_form(
            _request(b"a=1&b=2&b=3&c=4", "application/x-www-form-urlencoded"), max_fields=3
        )
    assert refused.value.status_code == 400


async def test_the_body_limit_is_exact():
    from fastapi import HTTPException

    body = b"a=" + b"x" * 8
    form = await read_page_form(
        _request(body, "application/x-www-form-urlencoded"), max_fields=1, max_body_bytes=10
    )
    assert form["a"] == "x" * 8
    with pytest.raises(HTTPException):
        await read_page_form(
            _request(body + b"x", "application/x-www-form-urlencoded"),
            max_fields=1,
            max_body_bytes=10,
        )


async def test_a_declared_oversize_length_is_refused_before_the_body_is_read():
    from fastapi import HTTPException

    async def receive():
        raise AssertionError("the body was read")

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/",
        "headers": [
            (b"content-type", b"application/x-www-form-urlencoded"),
            (b"content-length", str(DEFAULT_MAX_BODY_BYTES + 1).encode()),
        ],
    }
    with pytest.raises(HTTPException) as refused:
        await read_page_form(Request(scope, receive), max_fields=8)
    assert refused.value.status_code == 400

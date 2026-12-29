"""A page path answers its errors with an HTML page in the page language; the API
keeps its JSON."""

import pytest
from fastapi import HTTPException
from qiita_common.api_paths import URL_AUTH_LOGIN, URL_TERMS
from qiita_common.auth_constants import API_PREFIX
from qiita_common.page_paths import PAGE_SETTINGS
from starlette.requests import Request
from starlette.responses import HTMLResponse

from qiita_control_plane.pages.errors import is_page_path
from qiita_control_plane.pages.security import CONTENT_SECURITY_POLICY
from qiita_control_plane.root_paths import DOCS_PATH, HEALTH_PATH, OPENAPI_PATH, STATIC_PATH

from .conftest import client_for


def _assert_error_page(response, status: int, heading: str) -> None:
    assert response.status_code == status
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["content-security-policy"] == CONTENT_SECURITY_POLICY
    assert f"<h1>{heading}</h1>" in response.text
    assert response.text.count("<h1>") == 1


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/", True),
        ("/no-such-page", True),
        ("/study/QS1", True),
        (API_PREFIX, False),
        (f"{API_PREFIX}/terms", False),
        (DOCS_PATH, False),
        (OPENAPI_PATH, False),
        (HEALTH_PATH, False),
        (f"{STATIC_PATH}/pages/app.css", False),
        ("/apiv1", True),
        ("/api", False),
        ("/api/", False),
        ("/api/v2/study", False),
        ("/api/x", False),
    ],
)
def test_is_page_path(path, expected):
    assert is_page_path(path) is expected


async def test_unknown_page_path_answers_the_404_page(main_app):
    async with client_for(main_app) as client:
        response = await client.get("/no-such-page")
    _assert_error_page(response, 404, "Page not found")


async def test_the_404_page_is_in_the_page_language(main_app):
    async with client_for(main_app) as client:
        response = await client.get("/no-such-page", headers={"accept-language": "es"})
    _assert_error_page(response, 404, "Página no encontrada")
    assert '<html lang="es-MX"' in response.text


async def test_unknown_api_path_keeps_its_json_404(main_app):
    async with client_for(main_app) as client:
        response = await client.get(f"{API_PREFIX}/no-such-route")
    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}
    assert "content-security-policy" not in response.headers


@pytest.mark.parametrize("path", ["/api", "/api/v2/study", "/api/no-such-version"])
async def test_unknown_path_under_the_api_segment_keeps_its_json_404(main_app, path):
    async with client_for(main_app) as client:
        response = await client.get(path, headers={"accept": "application/json"})
    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}


async def test_wrong_method_on_a_page_answers_the_405_page(main_app):
    async with client_for(main_app) as client:
        response = await client.delete(PAGE_SETTINGS)
    _assert_error_page(response, 405, "This page cannot be used this way")
    assert "GET" in response.headers["allow"]


async def test_a_head_to_a_page_answers_the_405_page(main_app):
    async with client_for(main_app) as client:
        response = await client.head(PAGE_SETTINGS)
    assert response.status_code == 405
    assert response.headers["allow"] == "GET"
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["content-security-policy"] == CONTENT_SECURITY_POLICY


async def test_wrong_method_on_the_api_keeps_its_json_405(main_app):
    async with client_for(main_app) as client:
        response = await client.post(URL_TERMS)
    assert response.status_code == 405
    assert response.json() == {"detail": "Method Not Allowed"}


async def test_a_page_path_failing_validation_answers_the_422_page(main_app):
    async with client_for(main_app) as client:
        response = await client.get(PAGE_SETTINGS, params={"saved": "maybe"})
    _assert_error_page(response, 422, "This address is not valid")


async def test_an_api_path_failing_validation_keeps_the_apps_json_422(main_app):
    async with client_for(main_app) as client:
        response = await client.get(URL_AUTH_LOGIN, params={"cli": "maybe"})
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["query", "cli"]


async def test_a_page_path_parameter_failing_validation_answers_the_422_page(page_app):
    @page_app.pages.get("/probe-ticket/{n}")
    async def probe(request: Request, n: int) -> HTMLResponse:
        raise AssertionError("not reached")

    @page_app.api.get("/probe-ticket/{n}")
    async def api_probe(n: int) -> dict[str, int]:
        return {"n": n}

    async with client_for(page_app.build()) as client:
        page = await client.get("/probe-ticket/abc")
        api = await client.get(f"{API_PREFIX}/probe-ticket/abc")
    _assert_error_page(page, 422, "This address is not valid")
    assert api.status_code == 422
    assert api.json()["detail"][0]["loc"] == ["path", "n"]


async def test_an_http_exception_raised_by_a_page_answers_its_error_page(page_app):
    @page_app.pages.get("/probe-missing")
    async def probe(request: Request) -> HTMLResponse:
        raise HTTPException(status_code=404)

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-missing")
    _assert_error_page(response, 404, "Page not found")


async def test_an_exception_in_a_page_answers_the_500_page(page_app, caplog):
    @page_app.pages.get("/probe-broken")
    async def probe(request: Request) -> HTMLResponse:
        raise RuntimeError("boom")

    async with client_for(page_app.build()) as client:
        response = await client.get("/probe-broken", headers={"accept-language": "es-MX"})
    _assert_error_page(response, 500, "Algo salió mal")
    assert 'href="mailto:qiita-help@example.org"' in response.text
    assert "page GET /probe-broken failed" in caplog.text

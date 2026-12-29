"""The security headers on every HTML response, and a route-coverage check that
fails on a route this module does not know how to classify."""

import string

from fastapi.routing import APIRoute
from qiita_common.api_paths import URL_AUTH_LOGIN
from qiita_common.auth_constants import API_PREFIX
from qiita_common.page_paths import PAGE_PATHS, RESERVED_PORTAL_FOLDER_NAMES
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse
from starlette.routing import Mount, Route

from qiita_control_plane import root_paths
from qiita_control_plane.pages.install import PAGE_ROUTERS
from qiita_control_plane.pages.rendering import ANONYMOUS_PAGE_VARY
from qiita_control_plane.pages.security import (
    CONTENT_SECURITY_POLICY,
    CSP_EXEMPT_PATHS,
    PAGE_SECURITY_HEADERS,
    REFERRER_POLICY,
    REFERRER_POLICY_NO_REFERRER,
)
from qiita_control_plane.root_paths import (
    DOCS_OAUTH2_REDIRECT_PATH,
    DOCS_PATH,
    HEALTH_PATH,
    HEALTHZ_PATH,
    OPENAPI_PATH,
    REDOC_PATH,
    STATIC_PATH,
)
from qiita_control_plane.route_walk import walk_routes

from .conftest import client_for

# Routes outside the API and the pages that answer something other than HTML.
_NON_HTML_PATHS = frozenset({OPENAPI_PATH, HEALTH_PATH, HEALTHZ_PATH})


def _page_route_keys() -> set[tuple[str, str]]:
    return {
        (method, route.path)
        for router in PAGE_ROUTERS
        for route in walk_routes(router)
        for method in route.methods
    }


def _filled(path: str) -> str:
    names = [field for _, field, _, _ in string.Formatter().parse(path) if field]
    return path.format(**{name: "1" for name in names})


def test_the_policy_refuses_inline_script_and_style_and_framing():
    directives = dict(d.split(" ", 1) for d in CONTENT_SECURITY_POLICY.split("; "))
    assert directives["script-src"] == "'self'"
    assert directives["style-src"] == "'self'"
    assert directives["frame-ancestors"] == "'none'"
    assert "unsafe-inline" not in CONTENT_SECURITY_POLICY
    names = {name for name, _ in PAGE_SECURITY_HEADERS}
    assert {"Content-Security-Policy", "X-Content-Type-Options", "Referrer-Policy"} <= names


def test_every_route_is_classified(main_app):
    """Fails on a route that is not an API route, a page route, a named HTML
    exception or a known non-HTML route, so a route added later is decided here."""
    pages = _page_route_keys()
    unclassified = []
    for route in walk_routes(main_app):
        if isinstance(route.original_route, Mount):
            assert route.path == STATIC_PATH, route.path
            continue
        assert isinstance(route.original_route, Route), route.original_route
        if route.path.startswith(f"{API_PREFIX}/"):
            continue
        for method in route.methods - {"HEAD"}:
            key = (method, route.path)
            if key in pages or route.path in CSP_EXEMPT_PATHS | _NON_HTML_PATHS:
                continue
            unclassified.append(key)
    assert not unclassified, f"routes outside the API with no header decision: {unclassified}"


def test_every_page_route_uses_a_page_path_constant(main_app):
    for _method, path in _page_route_keys():
        assert path in PAGE_PATHS, path
    for route in walk_routes(main_app):
        if isinstance(route.original_route, APIRoute) and route.path in PAGE_PATHS:
            assert not route.include_in_schema, route.path


def test_every_served_path_starts_with_a_reserved_portal_folder_name(main_app):
    for route in walk_routes(main_app):
        segment = route.path.split("/")[1]
        if segment:
            assert segment in RESERVED_PORTAL_FOLDER_NAMES, route.path
    for name in dir(root_paths):
        if name.endswith("_PATH"):
            assert getattr(root_paths, name).split("/")[1] in RESERVED_PORTAL_FOLDER_NAMES


async def test_every_page_route_sends_the_headers(main_app):
    gets = sorted(path for method, path in _page_route_keys() if method == "GET")
    assert gets, "no page GET routes found"
    async with client_for(main_app) as client:
        for path in gets:
            response = await client.get(_filled(path))
            if response.status_code == 303:
                # A page that needs a session sends a visitor without one to sign in.
                assert response.headers["location"].startswith(URL_AUTH_LOGIN), path
                continue
            assert response.headers["content-type"].startswith("text/html"), path
            for name, value in PAGE_SECURITY_HEADERS:
                assert response.headers.get(name) == value, (path, name)
            assert response.headers["vary"] == ANONYMOUS_PAGE_VARY, path


async def test_the_api_docs_pages_are_the_named_exceptions(main_app):
    assert CSP_EXEMPT_PATHS == {DOCS_PATH, REDOC_PATH, DOCS_OAUTH2_REDIRECT_PATH}
    async with client_for(main_app) as client:
        for path in sorted(CSP_EXEMPT_PATHS):
            response = await client.get(path)
            assert response.headers["content-type"].startswith("text/html"), path
            assert "content-security-policy" not in response.headers, path


async def test_any_html_response_gets_the_headers_and_json_does_not(page_app):
    """The middleware keys on the content type, so an HTML answer on a route no
    one listed, under the API included, is covered too."""

    @page_app.api.get("/probe-html")
    async def api_html() -> HTMLResponse:
        return HTMLResponse("<p>x</p>")

    @page_app.api.get("/probe-json")
    async def api_json() -> JSONResponse:
        return JSONResponse({"ok": True})

    app = page_app.build()

    @app.get("/probe-unlisted")
    async def unlisted(request: Request) -> HTMLResponse:
        return HTMLResponse("<p>x</p>")

    async with client_for(app) as client:
        html = await client.get(f"{API_PREFIX}/probe-html")
        unlisted_html = await client.get("/probe-unlisted")
        json = await client.get(f"{API_PREFIX}/probe-json")
    for response in (html, unlisted_html):
        assert response.headers["content-security-policy"] == CONTENT_SECURITY_POLICY
        assert response.headers["x-content-type-options"] == "nosniff"
    assert "content-security-policy" not in json.headers


async def test_a_response_keeps_its_own_no_referrer_and_any_other_value_is_replaced(page_app):
    app = page_app.build()

    @app.get("/probe-no-referrer")
    async def no_referrer(request: Request) -> HTMLResponse:
        return HTMLResponse("<p>x</p>", headers={REFERRER_POLICY: REFERRER_POLICY_NO_REFERRER})

    @app.get("/probe-unsafe-url")
    async def unsafe_url(request: Request) -> HTMLResponse:
        return HTMLResponse("<p>x</p>", headers={REFERRER_POLICY: "unsafe-url"})

    default = dict(PAGE_SECURITY_HEADERS)[REFERRER_POLICY]
    async with client_for(app) as client:
        kept = await client.get("/probe-no-referrer")
        replaced = await client.get("/probe-unsafe-url")
    assert kept.headers.get_list(REFERRER_POLICY) == [REFERRER_POLICY_NO_REFERRER]
    assert replaced.headers.get_list(REFERRER_POLICY) == [default]

"""Tests for the self-hosted OpenAPI docs surface, and for what the spec and
routing say about the lookup routes.

FastAPI's default `/docs` and `/redoc` pull Swagger UI / ReDoc JS+CSS from
the jsdelivr CDN, which renders blank behind a strict CSP or on a host (or
viewer's browser) with no outbound internet. `main.py` disables the default
routes and re-serves the shells pointing at vendored assets under
`/static/`. These tests pin that contract: the pages must render, must load
*only* local assets, and the assets themselves must be served.

Pure unit, no DB marker — none of these routes touch `app.state`, so the
app is driven without lifespan via httpx + ASGITransport (same pattern as
test_landing.py).
"""

import re
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_BIOSAMPLE_LOOKUP,
    URL_BIOSAMPLE_PREFIX,
    URL_STUDY_LOOKUP,
    URL_STUDY_PREFIX,
)

from qiita_control_plane.root_paths import DOCS_PATH, OPENAPI_PATH, REDOC_PATH, STATIC_PATH

# Substrings that betray a leak back to an external CDN / font host. The
# whole point of vendoring is that none of these appear in the rendered
# shells.
_CDN_MARKERS = ("jsdelivr", "cdn.", "unpkg", "googleapis", "gstatic")

# Host markers to scan inside the vendored asset bodies themselves. Kept
# precise (full hostnames, not the bare "cdn." used for the HTML shells)
# so a minified bundle that happens to contain those bytes in code doesn't
# false-positive. A bad asset refresh (a build that pulls fonts/sourcemaps
# from a CDN) is exactly what this guards.
_ASSET_HOST_MARKERS = ("cdn.jsdelivr", "fonts.googleapis", "fonts.gstatic", "unpkg.com")

_STATIC_DIR = Path(__file__).resolve().parent.parent / "src" / "qiita_control_plane" / "static"
_VENDORED_ASSETS = (
    "swagger-ui-bundle.js",
    "swagger-ui.css",
    "redoc.standalone.js",
)


def _client():
    from qiita_control_plane.main import app

    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def test_openapi_schema_served():
    """The spec the docs UIs fetch must be live and well-formed."""
    async with _client() as ac:
        r = await ac.get(OPENAPI_PATH)
    assert r.status_code == 200
    body = r.json()
    assert body["info"]["title"] == "qiita-control-plane"
    # Generated from the router tree, so it carries the real surface.
    assert len(body["paths"]) > 0


@pytest.mark.parametrize("url", [URL_STUDY_LOOKUP, URL_BIOSAMPLE_LOOKUP])
async def test_openapi_schema_served_lookups_not_deprecated(url):
    """Tests the case where a lookup route is current: the spec leaves its POST
    operation unmarked."""
    async with _client() as ac:
        r = await ac.get(OPENAPI_PATH)
    assert r.status_code == 200
    assert r.json()["paths"][url]["post"].get("deprecated", False) is False


# These paths have no constants; the segments are spelled here.
@pytest.mark.parametrize(
    "url",
    [
        f"{URL_STUDY_PREFIX}/lookup-by-accession",
        f"{URL_BIOSAMPLE_PREFIX}/lookup-by-accession",
        f"{URL_BIOSAMPLE_PREFIX}/lookup-by-matrix-tube-id",
    ],
)
async def test_removed_lookup_routes_answer_405(url):
    """Tests the case where a client still POSTs to a removed lookup route: the
    path still matches an `{idx}` route, which takes no POST, so it answers 405."""
    async with _client() as ac:
        r = await ac.post(url, json={})
    assert (r.status_code, r.json()) == (405, {"detail": "Method Not Allowed"})


async def test_swagger_ui_served_from_local_assets():
    async with _client() as ac:
        r = await ac.get(DOCS_PATH)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    body = r.text
    assert f"{STATIC_PATH}/swagger-ui-bundle.js" in body
    assert f"{STATIC_PATH}/swagger-ui.css" in body
    for marker in _CDN_MARKERS:
        assert marker not in body, f"{DOCS_PATH} leaks external resource: {marker!r}"


async def test_redoc_served_from_local_assets():
    async with _client() as ac:
        r = await ac.get(REDOC_PATH)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    body = r.text
    assert f"{STATIC_PATH}/redoc.standalone.js" in body
    for marker in _CDN_MARKERS:
        assert marker not in body, f"{REDOC_PATH} leaks external resource: {marker!r}"


async def test_swagger_oauth2_redirect_served():
    """The 'Authorize' flow posts back to this route; Swagger UI 404s the
    handshake without it. Resolve the path from the app rather than a
    literal so a future custom redirect URL keeps this test honest."""
    from qiita_control_plane.main import app

    async with _client() as ac:
        r = await ac.get(app.swagger_ui_oauth2_redirect_url)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")


async def test_vendored_assets_present_and_typed():
    """The three vendored files must be packaged and served with the
    right content types — a missing file is exactly the failure mode
    (blank docs page) this whole change exists to prevent."""
    async with _client() as ac:
        js_bundle = await ac.get(f"{STATIC_PATH}/swagger-ui-bundle.js")
        css = await ac.get(f"{STATIC_PATH}/swagger-ui.css")
        redoc_js = await ac.get(f"{STATIC_PATH}/redoc.standalone.js")
    assert js_bundle.status_code == 200
    assert js_bundle.headers["content-type"].startswith(
        ("text/javascript", "application/javascript")
    )
    assert css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")
    assert redoc_js.status_code == 200
    assert redoc_js.headers["content-type"].startswith(
        ("text/javascript", "application/javascript")
    )


def test_vendored_assets_contain_no_cdn_references():
    """Guards the refresh procedure in docs/api-docs.md: a re-download that
    pulls a build referencing a CDN font/sourcemap would reintroduce the
    exact external dependency vendoring exists to remove. Scan the on-disk
    bundles, not just the rendered shells."""
    for name in _VENDORED_ASSETS:
        body = (_STATIC_DIR / name).read_text(encoding="utf-8", errors="ignore")
        for marker in _ASSET_HOST_MARKERS:
            assert marker not in body, f"{name} references external host: {marker!r}"


_NOTICES = _STATIC_DIR.parents[3] / "THIRD_PARTY_NOTICES.md"
_BIBLIOGRAPHY = _NOTICES.parent / "docs" / "web-ui-bibliography.md"


def test_each_vendored_bundle_has_the_license_file_its_header_names():
    """Each minified bundle opens with a pointer to its license file; that file is
    beside it, so `/static/` serves it too."""
    bundles = [name for name in _VENDORED_ASSETS if name.endswith(".js")]
    assert bundles
    for name in bundles:
        head = (_STATIC_DIR / name).read_text(encoding="utf-8", errors="ignore")[:200]
        match = re.match(r"/\*! For license information please see (\S+) \*/", head)
        assert match is not None, name
        assert (_STATIC_DIR / match.group(1)).is_file(), match.group(1)


# The pages' images copied from classic Qiita (`docs/web-ui-bibliography.md`, "Logo").
_COPIED_IMAGES = ("pages/logo.png", "pages/logo-clear.png", "pages/favicon.ico")


def test_the_third_party_notice_names_every_vendored_file_and_its_license_files():
    """THIRD_PARTY_NOTICES.md lists each vendored asset and each copied image, each
    in static/, and each license file that it names is in static/ and holds the
    license that its row names. The About page's bibliography credits the copied
    images to the commit that their row names."""
    rows = {}
    versions = {}
    for line in _NOTICES.read_text().splitlines():
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) == 6 and cells[0].startswith("`"):
            for name in re.findall(r"`([^`]+)`", cells[0]):
                rows[name] = (cells[3], re.findall(r"`([^`]+)`", cells[4]))
                versions[name] = cells[2]
    assert set(rows) == set(_VENDORED_ASSETS) | set(_COPIED_IMAGES)

    image_versions = {versions[name] for name in _COPIED_IMAGES}
    assert len(image_versions) == 1, image_versions
    (image_version,) = image_versions
    commit = re.fullmatch(r"commit `([0-9a-f]{40})`", image_version)
    assert commit is not None, image_version
    bibliography = _BIBLIOGRAPHY.read_text()
    assert "\n## Logo\n" in bibliography
    logo_section = bibliography.split("\n## Logo\n", 1)[1].split("\n## ", 1)[0]
    # The full commit is in the section's links; every one names the notice's.
    named = re.findall(r"\b[0-9a-f]{40}\b", logo_section)
    assert named and set(named) == {commit.group(1)}, logo_section

    # How each license's text, as its project ships it, names the license: the Apache
    # and MIT texts open with their name; the BSD text opens with its copyright line,
    # and its third clause ("Neither the name of …") makes it the 3-clause form.
    def names_its_license(license_name: str, text: str) -> bool:
        if license_name == "BSD-3-Clause":
            return "Redistribution and use in source and binary forms" in text and (
                "Neither the name of" in text
            )
        opening = {"Apache-2.0": "Apache License", "MIT": "The MIT License (MIT)"}
        return text.lstrip().startswith(opening[license_name])

    for name, (license_name, files) in rows.items():
        assert (_STATIC_DIR / name).is_file(), name
        assert files, name
        for license_file in files:
            assert (_STATIC_DIR / license_file).is_file(), (name, license_file)
        package_license = next(f for f in files if f.endswith("-LICENSE.txt"))
        text = (_STATIC_DIR / package_license).read_text()
        assert names_its_license(license_name, text), (name, package_license)

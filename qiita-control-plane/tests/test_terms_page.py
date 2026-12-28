"""The terms page (`GET /terms`) and the link `GET /api/v1/terms` answers to it.

Pure unit, as `test_landing.py` is: neither route resolves a principal or reads the
database, so the app runs without its lifespan, with Settings and the terms stashed
on `app.state` and restored afterwards.
"""

from urllib.parse import urlsplit

import pytest
from httpx import ASGITransport, AsyncClient
from markupsafe import escape
from qiita_common.api_paths import URL_TERMS

from qiita_control_plane.root_paths import TERMS_PAGE_PATH
from qiita_control_plane.terms import (
    Terms,
    TermsUnavailable,
    TermsUnavailableCause,
    load_app_terms,
)

_ENDPOINT = "https://qiita.test"


@pytest.fixture
def app():
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app as fastapi_app

    prior_settings = getattr(fastapi_app.state, "settings", None)
    load_app_terms(fastapi_app)
    prior_terms = fastapi_app.state.terms
    fastapi_app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        qiita_endpoint_url=_ENDPOINT,
    )
    try:
        yield fastapi_app
    finally:
        fastapi_app.state.terms = prior_terms
        if prior_settings is None:
            del fastapi_app.state.settings
        else:
            fastapi_app.state.settings = prior_settings


def _client(app) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def test_the_page_shows_the_version_and_each_section(app):
    terms = load_app_terms(app)
    assert isinstance(terms, Terms)

    async with _client(app) as ac:
        resp = await ac.get(TERMS_PAGE_PATH)

    assert resp.status_code == 200, resp.text
    assert resp.headers["content-type"].startswith("text/html")
    assert "<title>Qiita terms of use</title>" in resp.text
    assert "<h1>Qiita terms of use</h1>" in resp.text
    assert f"Version: {terms.version}" in resp.text
    for section in (terms.body, terms.abs_statement, terms.data_user_notice):
        assert str(escape(section)) in resp.text


async def test_the_page_escapes_the_text(app):
    app.state.terms = Terms(
        version="v1",
        body="<script>alert(1)</script> & more",
        abs_statement="statement",
        data_user_notice="notice",
        path="/x/terms.md",
    )

    async with _client(app) as ac:
        resp = await ac.get(TERMS_PAGE_PATH)

    assert resp.status_code == 200, resp.text
    assert "<script>" not in resp.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt; &amp; more" in resp.text


async def test_the_page_answers_503_while_the_terms_are_unavailable(app):
    app.state.terms = TermsUnavailable(TermsUnavailableCause.MISSING, "no such file", "/x")

    async with _client(app) as ac:
        resp = await ac.get(TERMS_PAGE_PATH)

    assert resp.status_code == 503


async def test_the_terms_link_resolves_to_the_page(app):
    async with _client(app) as ac:
        terms_url = (await ac.get(URL_TERMS)).json()["terms_url"]
        link = urlsplit(terms_url)
        assert f"{link.scheme}://{link.netloc}" == _ENDPOINT
        resp = await ac.get(link.path)

    assert resp.status_code == 200, resp.text
    assert resp.headers["content-type"].startswith("text/html")

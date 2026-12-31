"""Tests for the public landing page (`GET /`).

Pure unit, no DB marker — the landing route only depends on
`Settings.contact_email` from `app.state`. The test builds the app
without lifespan, stashes a minimal Settings, and drives the route via
httpx + ASGITransport (same pattern as the route tests under tests/routes/
but without postgres/jwks fixtures).
"""

import re
from urllib.parse import quote

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_AUTH_LOGIN
from qiita_common.page_paths import PAGE_HOME as LANDING_PATH
from qiita_common.page_paths import PAGE_LOGOUT

from qiita_control_plane.auth.token import BROWSER_SESSION_IDLE_LIMIT, BROWSER_SESSION_LIFETIME
from qiita_control_plane.pages.rendering import asset_url
from qiita_control_plane.root_paths import DOCS_PATH, HEALTH_PATH, STATIC_PATH

from .conftest import page_settings


def _build_minimal_settings(
    contact_email: str = "qiita-help@example.org",
    build_sha: str | None = None,
    build_version: str | None = None,
):
    """Most Settings fields are unused by the landing route — only
    `contact_email`, `build_sha` and `build_version` are read."""
    return page_settings(
        contact_email=contact_email, build_sha=build_sha, build_version=build_version
    )


@pytest.fixture
def app(main_app):
    return main_app


def _override_contact_email(app, contact_email: str) -> None:
    """Replace the per-test Settings with one carrying a specific
    contact_email. The `main_app` fixture's save/restore still applies."""
    app.state.settings = _build_minimal_settings(contact_email=contact_email)


async def test_landing_returns_html(app):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")


async def test_landing_advertises_alpha_open_signup_and_sign_in(app):
    """The page states the service's status and how to sign in, here or with the
    CLI; it no longer says the CLI is the only way in."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert "alpha" in body
    assert "open sign-up" in body
    assert "invitation" not in body
    assert "CLI-only" not in body
    assert "no web UI" not in body
    assert f'href="{URL_AUTH_LOGIN}?next=/"' in body
    assert '<code translate="no">qiita login</code>' in body


async def test_landing_states_the_session_limits_from_their_constants(app):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    minutes = int(BROWSER_SESSION_IDLE_LIMIT.total_seconds() // 60)
    hours = int(BROWSER_SESSION_LIFETIME.total_seconds() // 3600)
    assert f"ends after {minutes} minutes without activity" in response.text
    assert f"It lasts at most {hours} hours." in response.text


async def test_landing_prints_the_limits_in_whole_units_as_every_page_does(app, monkeypatch):
    """The landing page reads the limits that every page prints
    (`rendering.whole_units`): a lifetime that is not a whole number of hours, or an
    idle limit that is not a whole number of minutes, raises instead of printing a
    shorter one."""
    from datetime import timedelta

    from qiita_control_plane.pages import rendering

    monkeypatch.setattr(rendering, "BROWSER_SESSION_LIFETIME", timedelta(hours=5))
    monkeypatch.setattr(rendering, "BROWSER_SESSION_IDLE_LIMIT", timedelta(minutes=12))
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
        assert "ends after 12 minutes without activity" in response.text
        assert "It lasts at most 5 hours." in response.text
        monkeypatch.setattr(rendering, "BROWSER_SESSION_LIFETIME", timedelta(minutes=330))
        with pytest.raises(ValueError, match="not a whole number"):
            await ac.get(LANDING_PATH)
        monkeypatch.setattr(rendering, "BROWSER_SESSION_LIFETIME", timedelta(hours=5))
        monkeypatch.setattr(rendering, "BROWSER_SESSION_IDLE_LIMIT", timedelta(seconds=750))
        with pytest.raises(ValueError, match="not a whole number"):
            await ac.get(LANDING_PATH)


async def test_landing_renders_contact_email_in_mailto_links(app):
    """The need-help mailto points at the configured CONTACT_EMAIL with a
    subject-prefilled URL so the recipient can triage on the subject line.
    Sign-up is open, so there is no access-request mailto."""
    contact = "qiita-support@ucsd.edu"
    _override_contact_email(app, contact)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert quote("Qiita access request") not in body
    assert f"mailto:{contact}?subject={quote('Qiita help')}" in body


async def test_landing_links_into_repo_docs(app):
    """The page is a hub that points into the repo — anchor-less doc URLs
    so a renamed heading on the GitHub side doesn't silently break us."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    # "About the project", so it is not read as the header's "About" (`/about`).
    assert '<a href="https://github.com/the-miint/Qiita#readme">About the project</a>' in body
    assert "https://github.com/the-miint/Qiita/blob/main/docs/runbooks/getting-started.md" in body
    assert "https://github.com/the-miint/Qiita/blob/main/docs/architecture.md" in body
    # Same-origin link into the self-hosted Swagger UI (served by main.py).
    assert f'href="{DOCS_PATH}"' in body


async def test_landing_without_a_session_offers_sign_in_and_no_sign_out(app):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert f'action="{PAGE_LOGOUT}"' not in body
    assert "Sign out" not in body
    assert ">Sign in<" in body


async def test_landing_loads_its_assets_from_the_static_path(app):
    """The page loads its CSS and JS from STATIC_PATH, versioned, and hands
    landing.js the health path on its script tag."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    settings = app.state.settings
    css, js = asset_url(settings, "pages/app.css"), asset_url(settings, "landing.js")
    assert css.startswith(f"{STATIC_PATH}/pages/app.css?v=")
    assert f'<link rel="stylesheet" href="{css}">' in body
    assert f'<script src="{js}" data-health-path="{HEALTH_PATH}">' in body


async def test_landing_js_fetches_the_health_path_from_the_page(app):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        js = await ac.get(f"{STATIC_PATH}/landing.js")
    assert js.status_code == 200
    assert 'getAttribute("data-health-path")' in js.text
    assert "fetch(healthPath," in js.text
    assert f'"{HEALTH_PATH}"' not in js.text


async def test_static_assets_served(app):
    """StaticFiles mount must serve the page's CSS + JS so the rendered
    HTML isn't quietly missing them at runtime."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        css = await ac.get(f"{STATIC_PATH}/pages/app.css")
        js = await ac.get(f"{STATIC_PATH}/landing.js")
    assert css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")
    assert js.status_code == 200
    assert js.headers["content-type"].startswith(("text/javascript", "application/javascript"))


async def test_landing_renders_three_status_pills(app):
    """The page must carry one pill per service in the
    `qiita_control_plane.health` per-service breakdown (cp/co/dp). The
    pill IDs are the contract the JS reads from /health.services; if
    these IDs change, the JS must change in lockstep."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    # Three pill elements with stable IDs.
    assert 'id="status-badge-cp"' in body
    assert 'id="status-badge-co"' in body
    assert 'id="status-badge-dp"' in body
    # Each pill carries its service-name label (visitor-facing copy
    # — renaming these is a UX change, not a refactor).
    assert "Control plane" in body
    assert "Orchestrator" in body
    assert "Data plane" in body


async def test_landing_pills_start_in_checking_state(app):
    """Server-side render leaves every pill in the neutral
    'checking…' state; the JS flips to ok / degraded / unreachable
    after fetching /health. A pre-flip render must never look like
    'everything's fine' — that would mislead a visitor whose JS
    failed to run."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    # Each pill has the neutral class and the placeholder text.
    # Three pills × one placeholder per pill = three occurrences.
    assert body.count("status-unknown") == 3
    assert body.count("checking") == 3


async def test_landing_js_references_three_pill_ids(app):
    """The landing.js must reference the same three pill IDs the
    HTML carries. Drifts between the two sides land a pill in
    'checking…' forever — visible but easy to miss in code review,
    so we pin the contract here."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        js = await ac.get(f"{STATIC_PATH}/landing.js")
    assert js.status_code == 200
    js_text = js.text
    # Either the IDs are constructed from a per-key suffix or they
    # appear literally — accept either pattern by checking that the
    # JS knows the three keys.
    for key in ("cp", "co", "dp"):
        assert f'"{key}"' in js_text, f"landing.js must reference service key {key!r}"


async def test_landing_footer_renders_build_sha_linked_to_commit(app):
    """When the deploy stamps a build SHA, the footer must show it linked
    to its GitHub commit so an operator can map the running page to an
    exact commit. The link target is the same the-miint/Qiita repo the
    rest of the page points into."""
    app.state.settings = _build_minimal_settings(build_sha="a28c96e")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert "a28c96e" in body
    assert 'href="https://github.com/the-miint/Qiita/commit/a28c96e"' in body


async def test_landing_footer_omits_build_sha_when_absent(app):
    """A from-source / first-deploy boot leaves build_sha None. The footer
    must then render the version alone — no empty parens, no dangling
    commit link, no literal 'None'."""
    app.state.settings = _build_minimal_settings(build_sha=None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert "/commit/" not in body
    assert "None" not in body
    # The version label itself is still present (the footer didn't break).
    assert "UC San Diego" in body


async def test_landing_footer_renders_build_version(app):
    """When the deploy stamps a calver (BUILD_VERSION), the footer must
    show it so an operator can confirm the running build matches the
    deploy. The calver is plain text — it is a date, not a commit, so it
    renders verbatim after the version label, with no commit link."""
    app.state.settings = _build_minimal_settings(build_version="2026.8.6")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert "v2026.8.6" in body
    assert "/commit/" not in body
    assert "None" not in body


async def test_landing_footer_falls_back_to_package_version_when_build_version_absent(app):
    """A from-source / first-deploy boot leaves build_version None. The
    footer must then fall back to the static package version (pages/rendering.py
    renders `settings.build_version or _PACKAGE_VERSION`), not the literal
    'None' or empty parens. This is the #309 fallback arm."""
    app.state.settings = _build_minimal_settings(build_version=None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get(LANDING_PATH)
    body = response.text
    assert "None" not in body
    # A non-empty version label is still rendered — the fallback kicked in.
    assert "UC San Diego" in body


async def test_landing_pill_words_come_from_the_page_in_its_language(app):
    """landing.js copies each pill's word from a `<template>` the page renders in
    its language, one per `HealthStatus` and one for an unknown value."""
    from qiita_common.models import HealthStatus

    from qiita_control_plane.pages.landing import STATUS_TEXT_UNKNOWN

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        es = (await ac.get(LANDING_PATH, headers={"accept-language": "es"})).text
        en = (await ac.get(LANDING_PATH, headers={"accept-language": "en"})).text
        js = (await ac.get(f"{STATIC_PATH}/landing.js")).text
    ids = re.findall(r'<template id="status-text-([\w-]+)">', es)
    assert ids == [*(status.value for status in HealthStatus), STATUS_TEXT_UNKNOWN]
    assert '<template id="status-text-unconfigured">sin configurar</template>' in es
    assert '<template id="status-text-unconfigured">not configured</template>' in en
    assert 'getElementById("status-text-" + status)' in js
    assert "textContent" not in js
    assert "not configured" not in js

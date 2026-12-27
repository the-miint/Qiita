"""The study pages, the profile form and About against the test database, as a
browser session: the list's split, the access and traditional-knowledge forms end
to end, the profile round trip, and About's render of the repo's bibliography.

Shared-DB rule: other tests leave studies behind, so each test asserts on the studies
it created, found by handle."""

import re
import secrets
from pathlib import Path
from urllib.parse import urlencode

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.auth_constants import SystemRole
from qiita_common.models import Tier
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_LIST,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
)

from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
from qiita_control_plane.pages.names import CSRF_FORM_FIELD
from qiita_control_plane.pages.study import FIELD_ACTION, FIELD_ANSWER, FIELD_EMAIL, FIELD_TIER
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.study import create_study
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph, teardown_principals
from qiita_control_plane.testing.sessions import mint_browser_session

pytestmark = pytest.mark.db

_PREFIX = "study-pages"
_FORM = {"content-type": "application/x-www-form-urlencoded"}
_BIBLIOGRAPHY = Path(__file__).resolve().parents[3] / "docs" / "web-ui-bibliography.md"


def _main(html: str) -> str:
    return html.split('<main id="main"', 1)[1].split("</main>", 1)[0]


@pytest_asyncio.fixture
async def env(postgres_pool):
    """The production app with page settings, a browser session for a new user, a
    second user who owns other studies, a grantee with an email, and a `study(...)`
    seeder; everything is torn down afterwards."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app
    from qiita_control_plane.pages.reference_name import build_reference_lookup_semaphore

    saved = {name: getattr(app.state, name, None) for name in ("settings", "bibliography")}
    saved_path = getattr(app.state, "bibliography_path", None)
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        contact_email="qiita-help@example.org",
    )
    app.state.bibliography = None
    app.state.bibliography_path = _BIBLIOGRAPHY
    app.state.pool = postgres_pool
    app.state.reference_lookup_semaphore = build_reference_lookup_semaphore()
    session = await mint_browser_session(postgres_pool, prefix=_PREFIX)
    other = await seed_user_principal(postgres_pool, prefix=_PREFIX, suffix="other")
    grantee = await seed_user_principal(postgres_pool, prefix=_PREFIX, suffix="grantee")
    grantee_email = f"{_PREFIX}-grantee-{grantee}@example.com"
    await postgres_pool.execute(
        "UPDATE qiita.user SET email = $2 WHERE principal_idx = $1", grantee, grantee_email
    )
    principals = [session.principal_idx, other, grantee]
    created: list[int] = []

    async def study(owner: int, tier: Tier) -> tuple[int, str]:
        async with postgres_pool.acquire() as conn, conn.transaction():
            row = await create_study(
                conn,
                owner_idx=owner,
                created_by_idx=owner,
                title=f"{_PREFIX} {tier} {secrets.token_hex(4)}",
                default_tier=tier,
            )
        created.append(row["idx"])
        handle = await fetch_export_entity_id(
            postgres_pool, kind=EntityKind.STUDY, entity_idx=row["idx"]
        )
        return row["idx"], handle

    async def client(token: str | None) -> AsyncClient:
        c = AsyncClient(transport=ASGITransport(app=app), base_url="https://test")
        if token is not None:
            c.cookies.set(SESSION_COOKIE_NAME, token)
        return c

    yield {
        "pool": postgres_pool,
        "session": session,
        "other": other,
        "grantee": grantee,
        "grantee_email": grantee_email,
        "study": study,
        "client": client,
        "principals": principals,
    }
    await teardown_entity_graph(
        postgres_pool, study_idxs=created, biosample_idxs=[], prep_sample_idxs=[]
    )
    await teardown_principals(postgres_pool, principals)
    for name, value in saved.items():
        setattr(app.state, name, value)
    app.state.bibliography_path = saved_path


def _href(handle: str) -> str:
    return f'href="{PAGE_STUDY.format(handle=handle)}"'


async def test_the_signed_in_list_splits_own_and_shared_from_public(env):
    me = env["session"].principal_idx
    own_idx, own = await env["study"](me, Tier.MEMBER)
    shared_idx, shared = await env["study"](env["other"], Tier.MEMBER)
    await seed_study_access(
        env["pool"], study_idx=shared_idx, principal_idx=me, access_tier=Tier.VIEWER
    )
    public_idx, public = await env["study"](env["other"], Tier.PUBLIC)
    hidden_idx, hidden = await env["study"](env["other"], Tier.MEMBER)

    async with await env["client"](env["session"].token) as client:
        response = await client.get(PAGE_STUDY_LIST)

    assert response.status_code == 200, response.text
    main = _main(response.text)
    own_section = main.split('id="h-own"')[1].split('id="h-public"')[0]
    public_section = main.split('id="h-public"')[1]
    assert _href(own) in own_section and _href(shared) in own_section
    assert _href(public) in public_section
    for handle in (own, shared, public):
        assert main.count(_href(handle)) == 1, handle
    assert hidden not in main
    for idx in (own_idx, shared_idx, public_idx, hidden_idx):
        assert f"/study/{idx}" not in main and f">{idx}<" not in main

    async with await env["client"](None) as anonymous:
        public_page = await anonymous.get(PAGE_STUDY_LIST)
    assert _href(public) in public_page.text
    for handle in (own, shared, hidden):
        assert _href(handle) not in public_page.text


async def test_a_wet_lab_admin_with_no_grant_sees_public_and_other_studies(env):
    admin = await mint_browser_session(
        env["pool"], prefix=f"{_PREFIX}-wla", system_role=SystemRole.WET_LAB_ADMIN
    )
    env["principals"].append(admin.principal_idx)
    _, hidden = await env["study"](env["other"], Tier.MEMBER)
    _, public = await env["study"](env["other"], Tier.PUBLIC)
    async with await env["client"](admin.token) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert response.status_code == 200, response.text
    section = _main(response.text).split('id="h-public"')[1]
    assert "Public and other studies" in section
    assert _href(hidden) in section and _href(public) in section


async def test_a_hidden_study_is_unknown_to_an_anonymous_visitor(env):
    _, hidden = await env["study"](env["other"], Tier.MEMBER)
    _, public = await env["study"](env["other"], Tier.PUBLIC)
    async with await env["client"](None) as client:
        missing = await client.get(PAGE_STUDY.format(handle=hidden))
        shown = await client.get(PAGE_STUDY.format(handle=public))
    assert missing.status_code == 404
    assert shown.status_code == 200
    assert 'id="h-notice"' not in shown.text


async def test_the_owner_grants_changes_and_revokes_access_on_the_study_page(env):
    me = env["session"].principal_idx
    study_idx, handle = await env["study"](me, Tier.ADMIN)
    csrf = env["session"].csrf_value
    path = PAGE_STUDY_ACCESS.format(handle=handle)

    async def tier_of_grantee():
        return await env["pool"].fetchval(
            "SELECT access_tier::text FROM qiita.study_access"
            " WHERE study_idx = $1 AND principal_idx = $2",
            study_idx,
            env["grantee"],
        )

    async with await env["client"](env["session"].token) as client:
        page = await client.get(PAGE_STUDY.format(handle=handle))
        assert page.status_code == 200, page.text
        assert f'action="{path}"' in page.text and 'id="h-notice"' in page.text

        granted = await client.post(
            path,
            data={
                CSRF_FORM_FIELD: csrf,
                FIELD_ACTION: "grant",
                FIELD_EMAIL: env["grantee_email"],
                FIELD_TIER: "viewer",
            },
            headers=_FORM,
        )
        assert granted.status_code == 303, granted.text
        assert await tier_of_grantee() == "viewer"
        page = await client.get(granted.headers["location"])
        assert env["grantee_email"] in page.text and "Access was given." in page.text
        for idx in (study_idx, env["grantee"], me):
            for shape in (f">{idx}<", f"/{idx}", f'"{idx}"', f" {idx} "):
                assert shape not in _main(page.text), shape

        changed = await client.post(
            path,
            data={
                CSRF_FORM_FIELD: csrf,
                FIELD_ACTION: "change",
                FIELD_EMAIL: env["grantee_email"],
                FIELD_TIER: "member",
            },
            headers=_FORM,
        )
        assert changed.status_code == 303, changed.text
        assert await tier_of_grantee() == "member"

        again = await client.post(
            path,
            data={
                CSRF_FORM_FIELD: csrf,
                FIELD_ACTION: "grant",
                FIELD_EMAIL: env["grantee_email"],
                FIELD_TIER: "viewer",
            },
            headers=_FORM,
        )
        assert again.status_code == 409
        assert f"study {handle}" in again.text and f"study {study_idx}" not in again.text

        revoked = await client.post(
            path,
            data={CSRF_FORM_FIELD: csrf, FIELD_ACTION: "revoke", FIELD_EMAIL: env["grantee_email"]},
            headers=_FORM,
        )
        assert revoked.status_code == 303, revoked.text
        assert await tier_of_grantee() is None


async def test_the_owner_answers_the_traditional_knowledge_question(env):
    me = env["session"].principal_idx
    study_idx, handle = await env["study"](me, Tier.MEMBER)
    async with await env["client"](env["session"].token) as client:
        response = await client.post(
            PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=handle),
            data={CSRF_FORM_FIELD: env["session"].csrf_value, FIELD_ANSWER: "not_used"},
            headers=_FORM,
        )
        assert response.status_code == 303, response.text
        page = await client.get(response.headers["location"])
    row = await env["pool"].fetchrow(
        "SELECT traditional_knowledge, traditional_knowledge_answered_by_idx"
        " FROM qiita.study WHERE idx = $1",
        study_idx,
    )
    assert row["traditional_knowledge"] == "not_used"
    assert row["traditional_knowledge_answered_by_idx"] == me
    assert "Traditional knowledge was not used" in page.text


def _form_fields(html: str) -> list[tuple[str, str]]:
    form = html.split(f'action="{PAGE_SETTINGS_PROFILE}"', 1)[1].split("</form>", 1)[0]
    fields = []
    for tag in re.findall(r"<input [^>]*>", form):
        if 'type="checkbox"' in tag and " checked" not in tag:
            continue
        name = re.search(r'name="([^"]*)"', tag).group(1)
        value = re.search(r'value="([^"]*)"', tag).group(1)
        fields.append((name, value))
    return fields


async def test_the_profile_form_round_trips_and_a_blank_orcid_clears_it(env):
    me = env["session"].principal_idx
    await env["pool"].execute(
        "UPDATE qiita.user SET orcid = '0000-0002-1825-0097' WHERE principal_idx = $1", me
    )
    async with await env["client"](env["session"].token) as client:
        page = await client.get(PAGE_SETTINGS)
        fields = _form_fields(page.text)
        # Read after the page: its first view runs the once-only fill of the UI
        # settings, which stamps the profile.
        before = await env["pool"].fetchrow("SELECT * FROM qiita.user WHERE principal_idx = $1", me)
        unchanged = await client.post(
            PAGE_SETTINGS_PROFILE, content=urlencode(fields), headers=_FORM
        )
        assert unchanged.status_code == 303, unchanged.text
        after = await env["pool"].fetchrow("SELECT * FROM qiita.user WHERE principal_idx = $1", me)
        assert dict(after) == dict(before)

        cleared = await client.post(
            PAGE_SETTINGS_PROFILE,
            content=urlencode([(n, "" if n == "orcid" else v) for n, v in fields]),
            headers=_FORM,
        )
        assert cleared.status_code == 303, cleared.text
    row = await env["pool"].fetchrow(
        "SELECT orcid, affiliation FROM qiita.user WHERE principal_idx = $1", me
    )
    assert row["orcid"] is None
    assert row["affiliation"] == before["affiliation"]


async def test_about_renders_the_repos_bibliography(env):
    async with await env["client"](None) as client:
        response = await client.get(PAGE_ABOUT)
    assert response.status_code == 200
    assert 'data-bibliography="rendered"' in response.text
    assert "3b390e01199dd40ec1a3b51f938ce3b0cd2e579e" in response.text

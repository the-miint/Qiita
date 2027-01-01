"""GET /study/public and GET /study/handle/{handle}: the two study reads that also
answer anonymous callers.

An anonymous caller reads a public study's public view and nothing else; a study
that is not public answers them exactly as a study that does not exist
(`routes/study.py` `_unknown_study`). The public list fills its
pages from public studies only and pages by a study handle. Signed-in callers of the
read by handle are answered as GET /study/{idx} answers them, except that a token
without `study:read` reads a public study's public view. Every other route that
reaches a study still refuses an anonymous caller.

Shared-DB rule: studies other tests leave behind sit above ours in the list, so every
paging test starts from a cursor naming a study it created, and the studies it pages
through sit in the legacy band below LEGACY_IDX_RESERVED_CEILING at idxs it chose, so
no study another test creates falls between them.
"""

import secrets
from contextlib import AsyncExitStack

import pytest
import pytest_asyncio
from fastapi.routing import APIRoute
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    API_PREFIX,
    URL_STUDY_BY_HANDLE,
    URL_STUDY_BY_IDX,
    URL_STUDY_PUBLIC,
)
from qiita_common.auth_constants import Scope, SystemRole, TokenOrigin
from qiita_common.http_headers import ETAG_HEADER
from qiita_common.models import (
    LEGACY_IDX_RESERVED_CEILING,
    STUDY_EXPORT_PREFIX,
    STUDY_HANDLE_MAX_LENGTH,
    STUDY_LIST_MAX_LIMIT,
    StudyRecordView,
    Tier,
)

from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.main import app
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.study import create_study, fetch_study_list_candidates
from qiita_control_plane.route_walk import walk_routes
from qiita_control_plane.routes import study as study_routes
from qiita_control_plane.testing.db_seeds import fetch_export_entity_id, seed_user_principal
from qiita_control_plane.testing.db_teardown import teardown_entity_graph, teardown_principals

# The handle of the largest BIGINT idx, which no study holds: the longest value either
# study route takes.
_LONGEST_HANDLE = STUDY_EXPORT_PREFIX + str(2**63 - 1)

pytestmark = pytest.mark.db

_PREFIX = "st-public"
_PUBLIC_SUMMARY_KEYS = {
    "export_entity_id",
    "title",
    "alias",
    "bioproject_accession",
    "ena_study_accession",
    "default_tier",
    "caller_tier",
    "access_via",
    "record_view",
}
_PUBLIC_RECORD_KEYS = {
    "view",
    "export_entity_id",
    "title",
    "alias",
    "description",
    "abstract",
    "funding",
    "bioproject_accession",
    "ena_study_accession",
    "default_tier",
}


@pytest_asyncio.fixture
async def env(role_keyed_clients):
    """role_keyed_clients plus an anonymous client, an owner for seeded studies, and
    a `study(...)` seeder whose studies are torn down afterwards."""
    pool = role_keyed_clients["pool"]
    owner = await seed_user_principal(pool, prefix=_PREFIX, suffix="owner")
    created: list[int] = []

    async def study(tier: Tier, *, idx: int | None = None) -> tuple[int, str]:
        """A study owned by `owner` at `tier`, at `idx` when given; returns its idx and
        handle."""
        async with pool.acquire() as conn, conn.transaction():
            row = await create_study(
                conn,
                owner_idx=owner,
                created_by_idx=owner,
                title=f"{_PREFIX} {tier} {secrets.token_hex(4)}",
                description="a description",
                default_tier=tier,
                idx=idx,
            )
        created.append(row["idx"])
        handle = await fetch_export_entity_id(pool, kind=EntityKind.STUDY, entity_idx=row["idx"])
        return row["idx"], handle

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        yield {**role_keyed_clients, "anon": anon, "owner": owner, "study": study}
    await teardown_entity_graph(pool, study_idxs=created, biosample_idxs=[], prep_sample_idxs=[])
    await teardown_principals(pool, owner)


async def _free_legacy_band(pool, width: int) -> int:
    """The first idx of `width` consecutive legacy-band idxs that no study holds."""
    for _ in range(50):
        base = secrets.randbelow(LEGACY_IDX_RESERVED_CEILING - 2000 - width) + 1000
        taken = await pool.fetchval(
            "SELECT count(*) FROM qiita.study WHERE idx BETWEEN $1 AND $2", base, base + width
        )
        if taken == 0:
            return base
    raise AssertionError("no free run of legacy-band study idxs")


async def _page(client, **params) -> dict:
    resp = await client.get(URL_STUDY_PUBLIC, params=params)
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _pages(client, after: str, *, limit: int, count: int) -> list[tuple[list[str], str]]:
    """`count` pages from cursor `after`: each page's handles and its next cursor."""
    pages = []
    for _ in range(count):
        body = await _page(client, after=after, limit=limit)
        handles = [row["export_entity_id"] for row in body["studies"]]
        pages.append((handles, body["next_after"]))
        if body["next_after"] is None:
            break
        after = body["next_after"]
    return pages


# ---------------------------------------------------------------------------
# GET /study/public
# ---------------------------------------------------------------------------


async def test_public_list_rows_are_the_public_view_with_no_study_idx(env):
    base = await _free_legacy_band(env["pool"], 1)
    _, top = await env["study"](Tier.PUBLIC, idx=base)
    _, start = await env["study"](Tier.PUBLIC, idx=base + 1)
    body = await _page(env["anon"], after=start, limit=1)
    assert [row["export_entity_id"] for row in body["studies"]] == [top]
    row = body["studies"][0]
    assert set(row) == _PUBLIC_SUMMARY_KEYS
    assert (row["caller_tier"], row["access_via"], row["record_view"]) == (
        Tier.PUBLIC,
        "public",
        StudyRecordView.PUBLIC,
    )
    assert set(body) == {"studies", "next_after"}


async def test_public_list_pages_skip_hidden_studies_without_changing(env):
    """Two non-public studies inserted between public ones change neither the pages
    nor their cursors: the public filter is in the paging query, so a hidden study
    neither fills a row nor moves a cursor."""
    base = await _free_legacy_band(env["pool"], 5)
    _, oldest = await env["study"](Tier.PUBLIC, idx=base)
    _, middle = await env["study"](Tier.PUBLIC, idx=base + 1)
    _, newest = await env["study"](Tier.PUBLIC, idx=base + 4)
    _, start = await env["study"](Tier.PUBLIC, idx=base + 5)
    before = await _pages(env["anon"], start, limit=1, count=3)
    assert [handles for handles, _ in before] == [[newest], [middle], [oldest]]
    # Hidden studies between `newest` and `middle`.
    await env["study"](Tier.MEMBER, idx=base + 2)
    await env["study"](Tier.VIEWER, idx=base + 3)
    after = await _pages(env["anon"], start, limit=1, count=3)
    assert after == before
    # A page wider than the gap reads past it too.
    wide = await _page(env["anon"], after=start, limit=3)
    assert [row["export_entity_id"] for row in wide["studies"]] == [newest, middle, oldest]


async def test_public_list_cursor_naming_a_hidden_study_answers_as_an_unknown_handle(env):
    _, hidden = await env["study"](Tier.MEMBER)
    unknown = "QS999999999999999"
    by_cursor = await env["anon"].get(URL_STUDY_PUBLIC, params={"after": hidden})
    by_unknown_cursor = await env["anon"].get(URL_STUDY_PUBLIC, params={"after": unknown})
    by_handle = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=hidden))
    unknown_handle = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=unknown))
    assert by_cursor.status_code == by_handle.status_code == 404
    assert by_cursor.json() == by_handle.json()
    assert by_unknown_cursor.status_code == unknown_handle.status_code == 404
    assert by_unknown_cursor.json() == unknown_handle.json()


async def test_public_list_is_the_same_for_a_signed_in_caller(env):
    """Every caller gets the anonymous rows: a wet_lab_admin, who reads every full
    record through GET /study, reads the public rows here."""
    base = await _free_legacy_band(env["pool"], 1)
    _, top = await env["study"](Tier.PUBLIC, idx=base)
    _, start = await env["study"](Tier.PUBLIC, idx=base + 1)
    signed_in_body = await _page(env["wet"], after=start, limit=1)
    anon_body = await _page(env["anon"], after=start, limit=1)
    assert signed_in_body == anon_body
    assert [row["export_entity_id"] for row in anon_body["studies"]] == [top]


@pytest.mark.parametrize(
    "params",
    [
        {"after": "17"},
        {"after": "QS"},
        {"after": "XS1"},
        {"limit": 0},
        {"limit": STUDY_LIST_MAX_LIMIT + 1},
    ],
)
async def test_public_list_rejects_bad_parameters(env, params):
    resp = await env["anon"].get(URL_STUDY_PUBLIC, params=params)
    assert resp.status_code == 422, resp.text


async def _disagreeing_page(env) -> None:
    """One page of the public list from a cursor above a public study we created."""
    base = await _free_legacy_band(env["pool"], 1)
    await env["study"](Tier.PUBLIC, idx=base)
    _, start = await env["study"](Tier.PUBLIC, idx=base + 1)
    with pytest.raises(RuntimeError, match="study_record_view gives"):
        await env["anon"].get(URL_STUDY_PUBLIC, params={"after": start, "limit": 1})


async def test_public_list_raises_when_the_query_gives_another_view(env, monkeypatch):
    """The SQL arm stubbed to give a public row the full view: the listing raises
    rather than answer a row whose view the two copies of the ladder disagree on."""
    real = study_routes.fetch_study_list_candidates

    async def query_gives_full(*args, **kwargs):
        rows = await real(*args, **kwargs)
        return [{**dict(row), "match_view": StudyRecordView.FULL.value} for row in rows]

    monkeypatch.setattr(study_routes, "fetch_study_list_candidates", query_gives_full)
    await _disagreeing_page(env)


async def test_public_list_raises_when_study_record_view_gives_another_view(env, monkeypatch):
    """The Python ladder stubbed to give the summary view: the listing raises."""
    monkeypatch.setattr(
        study_routes, "study_record_view", lambda access, *, caller: StudyRecordView.SUMMARY
    )
    await _disagreeing_page(env)


async def test_public_list_longest_cursor_is_accepted_and_one_more_character_is_refused(env):
    assert len(_LONGEST_HANDLE) == STUDY_HANDLE_MAX_LENGTH
    at_most = await env["anon"].get(URL_STUDY_PUBLIC, params={"after": _LONGEST_HANDLE})
    past = await env["anon"].get(URL_STUDY_PUBLIC, params={"after": _LONGEST_HANDLE + "9"})
    assert at_most.status_code == 404, at_most.text
    assert at_most.json()["detail"] == f"study {_LONGEST_HANDLE} not found"
    assert past.status_code == 422, past.text


@pytest.mark.parametrize(
    ("all_studies", "role_reads_full_record", "include_ungranted_public"),
    [(True, True, False), (True, False, False), (False, True, True)],
    ids=["all-studies-and-role", "all-studies", "role-and-public"],
)
async def test_the_list_query_gives_an_anonymous_caller_public_studies_only(
    env, all_studies, role_reads_full_record, include_ungranted_public
):
    """With no principal, the query answers the public view of public studies and no
    other row, whatever the flags. Two of its lines keep that: the anonymous arm of
    the view CASE (without it `role_reads_full_record` gives every row the full view)
    and the WHERE term that drops a row the arm gives no view (without it
    `all_studies` returns the hidden studies, their view NULL). GET /study/public
    passes neither flag, so these flag pairs are the ones that exercise the two
    lines."""
    base = await _free_legacy_band(env["pool"], 4)
    public_low, _ = await env["study"](Tier.PUBLIC, idx=base)
    await env["study"](Tier.MEMBER, idx=base + 1)
    await env["study"](Tier.VIEWER, idx=base + 2)
    public_high, _ = await env["study"](Tier.PUBLIC, idx=base + 3)
    rows = await fetch_study_list_candidates(
        env["pool"],
        principal_idx=None,
        all_studies=all_studies,
        role_reads_full_record=role_reads_full_record,
        include_ungranted_public=include_ungranted_public,
        query=None,
        after_study_idx=base + 4,
        limit=10,
    )
    ours = [(row["idx"], row["match_view"]) for row in rows if base <= row["idx"] <= base + 3]
    assert ours == [
        (public_high, StudyRecordView.PUBLIC.value),
        (public_low, StudyRecordView.PUBLIC.value),
    ]


# ---------------------------------------------------------------------------
# GET /study/handle/{handle}
# ---------------------------------------------------------------------------


async def test_handle_read_anonymous_gets_the_public_view(env):
    _, handle = await env["study"](Tier.PUBLIC)
    resp = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=handle))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert set(body) == _PUBLIC_RECORD_KEYS
    assert (body["view"], body["export_entity_id"]) == (StudyRecordView.PUBLIC, handle)
    assert ETAG_HEADER not in resp.headers


@pytest.mark.parametrize("tier", [Tier.MEMBER, Tier.VIEWER, Tier.ADMIN])
async def test_handle_read_hidden_study_answers_anonymous_as_a_missing_one(env, tier):
    """Same status and body for a non-public study and one that does not exist, for
    the handle form and the classic-id form."""
    base = await _free_legacy_band(env["pool"], 1)
    idx, hidden = await env["study"](tier, idx=base)
    missing_handle = "QS999999999999998"
    for hidden_name, missing_name in ((hidden, missing_handle), (str(idx), str(base + 1))):
        hidden_resp = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=hidden_name))
        missing_resp = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=missing_name))
        assert hidden_resp.status_code == missing_resp.status_code == 404
        assert hidden_resp.json()["detail"] == f"study {hidden_name} not found"
        assert missing_resp.json()["detail"] == f"study {missing_name} not found"
        assert set(hidden_resp.json()) == set(missing_resp.json()) == {"detail"}


async def test_handle_read_by_classic_id(env):
    base = await _free_legacy_band(env["pool"], 1)
    _, handle = await env["study"](Tier.PUBLIC, idx=base)
    resp = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=str(base)))
    assert resp.status_code == 200, resp.text
    assert resp.json()["export_entity_id"] == handle


async def test_handle_read_integer_at_or_above_the_ceiling_is_unknown(env):
    """An internal idx is not a classic id: a public study at or above the ceiling
    answers 404 to its idx, anonymous or signed in."""
    idx, _ = await env["study"](Tier.PUBLIC)
    assert idx >= LEGACY_IDX_RESERVED_CEILING
    for client in (env["anon"], env["wet"]):
        resp = await client.get(URL_STUDY_BY_HANDLE.format(handle=str(idx)))
        assert resp.status_code == 404, resp.text
        assert resp.json()["detail"] == f"study {idx} not found"


@pytest.mark.parametrize("handle", ["QS", "qs12", "QS-1", "abc"])
async def test_handle_read_refuses_other_spellings(env, handle):
    resp = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=handle))
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("longest", [_LONGEST_HANDLE, "9" * STUDY_HANDLE_MAX_LENGTH])
async def test_handle_read_longest_value_is_accepted_and_one_more_character_is_refused(
    env, longest
):
    """Both forms at the cap: a handle that no study holds, and a classic id far above
    the ceiling, are unknown studies; one character more is refused before either is
    read."""
    assert len(longest) == STUDY_HANDLE_MAX_LENGTH
    at_most = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=longest))
    past = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=longest + "9"))
    assert at_most.status_code == 404, at_most.text
    assert past.status_code == 422, past.text


async def test_handle_read_signed_in_callers_keep_their_views_and_the_403(env):
    _, private = await env["study"](Tier.MEMBER)
    _, public = await env["study"](Tier.PUBLIC)
    # wet_lab_admin reads every full record, with the ETag GET /study/{idx} sends.
    full = await env["wet"].get(URL_STUDY_BY_HANDLE.format(handle=private))
    assert full.status_code == 200, full.text
    assert full.json()["view"] == StudyRecordView.FULL
    assert ETAG_HEADER in full.headers
    by_idx = await env["wet"].get(URL_STUDY_BY_IDX.format(study_idx=full.json()["study_idx"]))
    assert by_idx.json() == full.json()
    # A user with no grant: 403 on the private study, as GET /study/{idx} answers.
    refused = await env["user"].get(URL_STUDY_BY_HANDLE.format(handle=private))
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"] == f"requires a grant on study {private}"
    # ...and the public view of the public one.
    view = await env["user"].get(URL_STUDY_BY_HANDLE.format(handle=public))
    assert view.status_code == 200, view.text
    assert view.json()["view"] == StudyRecordView.PUBLIC


async def test_a_study_deleted_between_reads_is_named_alike_on_both_paths(env, monkeypatch):
    """The record read after the view was decided finds no study: the 404 names a
    classic id the same way (as an integer) for an anonymous caller and for one with
    `study:read`, however the caller wrote it."""
    from qiita_control_plane.routes import study as study_routes

    base = await _free_legacy_band(env["pool"], 1)
    await env["study"](Tier.PUBLIC, idx=base)

    async def gone(_pool, _study_idx):
        return None

    monkeypatch.setattr(study_routes, "fetch_study", gone)
    for client in (env["anon"], env["wet"]):
        resp = await client.get(URL_STUDY_BY_HANDLE.format(handle=f"0{base}"))
        assert resp.status_code == 404, resp.text
        assert resp.json()["detail"] == f"study {base} not found"


@pytest_asyncio.fixture
async def without_study_read(env):
    """Clients for a regular user's and a wet_lab_admin's tokens minted without
    `study:read`, keyed "user" and "wet"."""
    pool = env["pool"]
    clients = {}
    async with AsyncExitStack() as stack:
        for key, role in (("user", SystemRole.USER), ("wet", SystemRole.WET_LAB_ADMIN)):
            token, _ = await mint_api_token(
                pool,
                principal_idx=env[f"{key}_session"]["principal_idx"],
                label=f"st-public-no-study-read-{key}",
                scopes=sorted(ROLE_IMPLIED_SCOPES[role] - {Scope.STUDY_READ}),
                origin=TokenOrigin.CLI,
            )
            clients[key] = await stack.enter_async_context(
                AsyncClient(
                    transport=ASGITransport(app=app),
                    base_url="http://test",
                    headers={"Authorization": f"Bearer {token}"},
                )
            )
        yield clients


async def test_handle_read_without_study_read_gets_a_public_studys_public_view(
    env, without_study_read
):
    """A public study answers its public view whatever the token's scopes: what an
    anonymous caller reads, and no more, even for a role that reads every full record
    with the scope."""
    base = await _free_legacy_band(env["pool"], 1)
    _, public = await env["study"](Tier.PUBLIC, idx=base)
    anonymous = await env["anon"].get(URL_STUDY_BY_HANDLE.format(handle=public))
    for client in without_study_read.values():
        for name in (public, str(base)):
            resp = await client.get(URL_STUDY_BY_HANDLE.format(handle=name))
            assert resp.status_code == 200, resp.text
            assert resp.json() == anonymous.json()
            assert resp.json()["view"] == StudyRecordView.PUBLIC
            assert ETAG_HEADER not in resp.headers


async def test_handle_read_without_study_read_is_refused_for_the_scope_on_any_other_study(
    env, without_study_read
):
    """A non-public study, and one that does not exist, both answer 403 for the
    missing scope, so the token cannot tell them apart."""
    _, private = await env["study"](Tier.MEMBER)
    for client in without_study_read.values():
        for name in (private, "QS999999999999998"):
            resp = await client.get(URL_STUDY_BY_HANDLE.format(handle=name))
            assert resp.status_code == 403, resp.text
            assert resp.json()["detail"].startswith("missing required scope 'study:read'")


# ---------------------------------------------------------------------------
# The terms gate: a human who has not accepted is answered as anonymous
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def unaccepted_client(env):
    pool = env["pool"]
    idx = await seed_user_principal(
        pool,
        prefix=_PREFIX,
        suffix="unaccepted",
        system_role=SystemRole.WET_LAB_ADMIN,
        accept_terms=False,
    )
    token, _ = await mint_api_token(
        pool,
        principal_idx=idx,
        label="st-public-unaccepted",
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]),
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        yield client
    await teardown_principals(pool, idx)


async def test_a_human_who_has_not_accepted_reads_as_anonymous(env, unaccepted_client):
    """A wet_lab_admin who has not accepted the terms gets the anonymous answers:
    the public view of a public study, 404 for a private one, and the anonymous
    rows of the list, not the full records their role would read."""
    _, private = await env["study"](Tier.MEMBER)
    _, public = await env["study"](Tier.PUBLIC)
    base = await _free_legacy_band(env["pool"], 1)
    await env["study"](Tier.PUBLIC, idx=base)
    _, start = await env["study"](Tier.PUBLIC, idx=base + 1)
    hidden = await unaccepted_client.get(URL_STUDY_BY_HANDLE.format(handle=private))
    assert hidden.status_code == 404, hidden.text
    seen = await unaccepted_client.get(URL_STUDY_BY_HANDLE.format(handle=public))
    assert seen.status_code == 200, seen.text
    assert seen.json()["view"] == StudyRecordView.PUBLIC
    listed = await _page(unaccepted_client, after=start, limit=1)
    assert listed == await _page(env["anon"], after=start, limit=1)
    # The other study routes still refuse them.
    refused = await unaccepted_client.get(URL_STUDY_BY_IDX.format(study_idx=1))
    assert refused.status_code == 403, refused.text


# ---------------------------------------------------------------------------
# Every other study-linked route still refuses an anonymous caller
# ---------------------------------------------------------------------------

_ANONYMOUS_OK = {("GET", URL_STUDY_PUBLIC), ("GET", URL_STUDY_BY_HANDLE)}


def _study_linked_routes() -> list[tuple[str, str]]:
    """(method, path) of every API route whose path names a study: under /study, or
    carrying a {study_idx} segment."""
    found = []
    for route in walk_routes(app):
        if not isinstance(route.original_route, APIRoute) or not route.path.startswith(API_PREFIX):
            continue
        if not (route.path.startswith(f"{API_PREFIX}/study") or "{study_idx}" in route.path):
            continue
        for method in sorted(route.methods - {"HEAD"}):
            if (method, route.path) not in _ANONYMOUS_OK:
                found.append((method, route.path))
    return found


def test_the_walk_finds_the_study_routes():
    routes = _study_linked_routes()
    assert ("GET", URL_STUDY_BY_IDX) in routes
    assert len(routes) > 20, routes


async def test_every_other_study_linked_route_refuses_an_anonymous_caller(env):
    """Each answers 401 to an anonymous caller naming a study that exists and is
    public, so neither an existence check nor the public default answers first."""
    study_idx, _ = await env["study"](Tier.PUBLIC)
    answers = {}
    for method, path in _study_linked_routes():
        filled = path.replace("{study_idx}", str(study_idx))
        while "{" in filled:
            start = filled.index("{")
            filled = filled[:start] + "1" + filled[filled.index("}", start) + 1 :]
        resp = await env["anon"].request(method, filled)
        answers[(method, path)] = resp.status_code
    not_refused = {key: status for key, status in answers.items() if status != 401}
    assert not not_refused, not_refused

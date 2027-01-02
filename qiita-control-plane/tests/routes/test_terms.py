"""The terms routes, and the terms gate's answer to a human who has not accepted.

`GET /api/v1/terms` answers anyone; `POST /api/v1/terms/acceptance` records the caller's
acceptance of the current version with its `terms_accept` audit event. Until a human
has accepted, every route refuses them except the ones `auth.terms_gate` lists,
which answer as the caller (whoami, acceptance, the token list and revocation) or as
anonymous; with the terms unavailable, every route the gate covers refuses every
human, and the two terms routes answer 503. Service accounts are never asked. That
every route is either refusing or listed is the route-coverage test's.
"""

import json

import pytest
import pytest_asyncio
from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_AUTH_TOKEN,
    URL_AUTH_TOKEN_BY_IDX,
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_WHOAMI,
    URL_REFERENCE_PREFIX,
    URL_STUDY_PREFIX,
    URL_STUDY_PUBLIC,
    URL_TERMS,
    URL_TERMS_ACCEPTANCE,
)
from qiita_common.auth_constants import (
    TERMS_ACCEPT_COMMAND,
    AuthEventType,
    SystemRole,
    TokenOrigin,
)
from qiita_common.models import TERMS_VERSION_MAX_LENGTH, TermsAcceptanceState
from qiita_common.page_paths import PAGE_TERMS

from qiita_control_plane.auth import terms_gate
from qiita_control_plane.auth.principal import (
    Anonymous,
    HumanUser,
    Principal,
    ServiceAccount,
    get_current_principal,
)
from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
from qiita_control_plane.auth.terms_gate import TermsRoutePolicy, terms_acceptance_state
from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.config import Settings
from qiita_control_plane.main import app
from qiita_control_plane.terms import (
    Terms,
    TermsUnavailable,
    TermsUnavailableCause,
    load_app_terms,
    load_terms,
    packaged_terms_file,
)
from qiita_control_plane.testing.db_seeds import (
    current_terms_version,
    record_terms_acceptance,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_principals

pytestmark = pytest.mark.db

_CONTACT = "help@qiita.test"
_ENDPOINT = "https://qiita.test"
_UNAVAILABLE = TermsUnavailable(TermsUnavailableCause.MISSING, "no such file", "/x/terms.md")


@pytest.fixture
def terms_settings(ingest_root):
    """Settings carrying the help address and the endpoint the terms link is built
    from, restored afterwards over the route tests' own."""
    prior = app.state.settings
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_ingest_roots=(ingest_root,),
        contact_email=_CONTACT,
        qiita_endpoint_url=_ENDPOINT,
    )
    yield app.state.settings
    app.state.settings = prior


@pytest.fixture
def terms_unavailable():
    """The app serves as if the terms file could not be read at startup."""
    load_app_terms(app)
    prior = app.state.terms
    app.state.terms = _UNAVAILABLE
    yield
    app.state.terms = prior


@pytest_asyncio.fixture
async def unaccepted(postgres_pool, terms_settings):
    """A user who has not accepted the terms, with a user-ceiling token, and a client
    carrying it. Yields {pool, idx, token_idx, client}."""
    app.state.pool = postgres_pool
    idx = await seed_user_principal(
        postgres_pool, prefix="terms", suffix="unaccepted", accept_terms=False
    )
    token, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=idx,
        label="terms-unaccepted",
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.USER]),
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        yield {"pool": postgres_pool, "idx": idx, "token_idx": token_idx, "client": client}
    await teardown_principals(postgres_pool, idx)


@pytest_asyncio.fixture
async def anonymous_client(postgres_pool, terms_settings):
    app.state.pool = postgres_pool
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


# ---------------------------------------------------------------------------
# GET /api/v1/terms
# ---------------------------------------------------------------------------


async def test_the_terms_route_answers_anyone(anonymous_client):
    resp = await anonymous_client.get(URL_TERMS)
    assert resp.status_code == 200, resp.text
    terms = load_app_terms(app)
    assert resp.json() == {
        "version": terms.version,
        "terms_url": f"{_ENDPOINT}{PAGE_TERMS}",
        "terms": terms.body,
        "abs_statement": terms.abs_statement,
        "data_user_notice": terms.data_user_notice,
    }


async def test_the_terms_route_serves_the_packaged_terms_body(anonymous_client):
    resp = await anonymous_client.get(URL_TERMS)
    assert resp.status_code == 200, resp.text
    packaged = load_terms(packaged_terms_file())
    assert isinstance(packaged, Terms)
    assert resp.json()["terms"] == packaged.body


async def test_the_terms_route_needs_the_endpoint_to_build_its_link(anonymous_client):
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )
    resp = await anonymous_client.get(URL_TERMS)
    assert resp.status_code == 503
    assert "QIITA_ENDPOINT_URL" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# The predicate
# ---------------------------------------------------------------------------


async def test_the_predicate_has_three_answers(unaccepted):
    pool, idx = unaccepted["pool"], unaccepted["idx"]
    terms = load_app_terms(app)
    assert await terms_acceptance_state(pool, terms, idx) is TermsAcceptanceState.NOT_ACCEPTED
    await pool.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, 'older')", idx
    )
    assert await terms_acceptance_state(pool, terms, idx) is TermsAcceptanceState.NOT_ACCEPTED
    await record_terms_acceptance(pool, idx)
    assert await terms_acceptance_state(pool, terms, idx) is TermsAcceptanceState.ACCEPTED
    assert (
        await terms_acceptance_state(pool, _UNAVAILABLE, idx)
        is TermsAcceptanceState.TERMS_UNAVAILABLE
    )


# ---------------------------------------------------------------------------
# A human who has not accepted
# ---------------------------------------------------------------------------


async def test_a_refused_route_names_the_command_to_run(unaccepted):
    resp = await unaccepted["client"].get(URL_STUDY_PREFIX)
    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert TERMS_ACCEPT_COMMAND in detail
    assert current_terms_version() in detail


async def test_whoami_answers_as_the_caller_with_the_acceptance_state(unaccepted):
    resp = await unaccepted["client"].get(URL_AUTH_WHOAMI)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["kind"] == "human"
    assert body["principal_idx"] == unaccepted["idx"]
    assert body["terms_acceptance"] == TermsAcceptanceState.NOT_ACCEPTED


async def test_an_anonymous_ok_route_still_answers(unaccepted):
    resp = await unaccepted["client"].get(URL_REFERENCE_PREFIX)
    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize("url", [URL_AUTH_WHOAMI, URL_STUDY_PUBLIC])
async def test_a_head_to_a_listed_get_route_answers_405_before_the_gate(unaccepted, url):
    """The gate lists these routes for GET; a HEAD is refused before the gate runs
    (`route_class`), so it gets the route's 405 and not the gate's 403."""
    assert (await unaccepted["client"].get(url)).status_code == 200
    resp = await unaccepted["client"].head(url)
    assert resp.status_code == 405
    assert resp.headers["allow"] == "GET"


async def test_the_caller_can_list_their_tokens(unaccepted):
    resp = await unaccepted["client"].get(URL_AUTH_TOKEN)
    assert resp.status_code == 200, resp.text
    assert unaccepted["token_idx"] in [t["token_idx"] for t in resp.json()]


async def test_the_caller_can_revoke_a_token(unaccepted):
    resp = await unaccepted["client"].delete(
        URL_AUTH_TOKEN_BY_IDX.format(token_idx=unaccepted["token_idx"])
    )
    assert resp.status_code == 204, resp.text


async def test_the_caller_can_revoke_all_their_cli_tokens(unaccepted):
    resp = await unaccepted["client"].post(URL_AUTH_TOKEN_REVOKE_ALL, params={"origin": "cli"})
    assert resp.status_code == 200, resp.text


# ---------------------------------------------------------------------------
# POST /api/v1/terms/acceptance
# ---------------------------------------------------------------------------


async def _terms_accept_events(pool, idx: int) -> list:
    return await pool.fetch(
        "SELECT detail FROM qiita.auth_event WHERE principal_idx = $1 AND event_type = $2",
        idx,
        AuthEventType.TERMS_ACCEPT,
    )


async def test_accepting_another_version_is_refused_and_records_nothing(unaccepted):
    resp = await unaccepted["client"].post(URL_TERMS_ACCEPTANCE, json={"version": "not-it"})
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert TERMS_ACCEPT_COMMAND in detail
    assert current_terms_version() in detail
    assert "not-it" not in detail
    pool, idx = unaccepted["pool"], unaccepted["idx"]
    assert not await pool.fetchval(
        "SELECT count(*) FROM qiita.terms_acceptance WHERE principal_idx = $1", idx
    )
    assert await _terms_accept_events(pool, idx) == []


@pytest.mark.parametrize("version", ["", "x" * (TERMS_VERSION_MAX_LENGTH + 1)])
async def test_an_empty_or_overlong_version_is_refused(unaccepted, version):
    resp = await unaccepted["client"].post(URL_TERMS_ACCEPTANCE, json={"version": version})
    assert resp.status_code == 422, resp.text
    assert not await unaccepted["pool"].fetchval(
        "SELECT count(*) FROM qiita.terms_acceptance WHERE principal_idx = $1", unaccepted["idx"]
    )


async def test_accepting_records_the_row_and_its_event_once_and_lifts_the_refusal(unaccepted):
    client, pool, idx = unaccepted["client"], unaccepted["pool"], unaccepted["idx"]
    version = current_terms_version()

    first = await client.post(URL_TERMS_ACCEPTANCE, json={"version": version})
    assert first.status_code == 200, first.text
    assert first.json()["version"] == version
    row = await pool.fetchrow(
        "SELECT version, accepted_at FROM qiita.terms_acceptance WHERE principal_idx = $1", idx
    )
    assert row["version"] == version
    events = await _terms_accept_events(pool, idx)
    assert len(events) == 1
    assert json.loads(events[0]["detail"]) == {"version": version}

    again = await client.post(URL_TERMS_ACCEPTANCE, json={"version": version})
    assert again.status_code == 200, again.text
    assert again.json() == first.json()
    assert len(await _terms_accept_events(pool, idx)) == 1

    assert (await client.get(URL_STUDY_PREFIX)).status_code == 200
    whoami = await client.get(URL_AUTH_WHOAMI)
    assert whoami.json()["terms_acceptance"] == TermsAcceptanceState.ACCEPTED


async def test_acceptance_needs_a_signed_in_caller(anonymous_client):
    version = current_terms_version()
    resp = await anonymous_client.post(URL_TERMS_ACCEPTANCE, json={"version": version})
    assert resp.status_code == 401


async def test_a_service_account_cannot_accept(
    postgres_pool, terms_settings, compute_worker_service_account
):
    app.state.pool = postgres_pool
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {compute_worker_service_account['token']}"},
    ) as client:
        resp = await client.post(URL_TERMS_ACCEPTANCE, json={"version": current_terms_version()})
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# Terms unavailable
# ---------------------------------------------------------------------------


async def test_unavailable_terms_refuse_every_human_with_the_help_address(
    role_keyed_clients, terms_settings, terms_unavailable
):
    """The admin has accepted the packaged version; with no version loaded, no one
    has accepted the current one."""
    resp = await role_keyed_clients["admin"].get(URL_STUDY_PREFIX)
    assert resp.status_code == 403
    assert _CONTACT in resp.json()["detail"]


async def test_unavailable_terms_whoami_says_so(
    role_keyed_clients, terms_settings, terms_unavailable
):
    resp = await role_keyed_clients["user"].get(URL_AUTH_WHOAMI)
    assert resp.status_code == 200, resp.text
    assert resp.json()["terms_acceptance"] == TermsAcceptanceState.TERMS_UNAVAILABLE


async def test_unavailable_terms_the_terms_routes_answer_503(
    role_keyed_clients, anonymous_client, terms_unavailable
):
    read = await anonymous_client.get(URL_TERMS)
    assert read.status_code == 503
    assert _CONTACT in read.json()["detail"]
    accept = await role_keyed_clients["user"].post(
        URL_TERMS_ACCEPTANCE, json={"version": current_terms_version()}
    )
    assert accept.status_code == 503
    assert _CONTACT in accept.json()["detail"]


# ---------------------------------------------------------------------------
# How the gate answers, per route policy and principal kind
# ---------------------------------------------------------------------------


def _probe_app(pool) -> FastAPI:
    """Three routes that report the principal they proceed as: one listed as
    answering the caller, one as answering anonymous callers, and one refusing."""
    probe = FastAPI()
    probe.state.pool = pool
    probe.state.settings = app.state.settings
    probe.state.terms = load_app_terms(app)

    async def kind(p: Principal = Depends(get_current_principal)) -> dict:
        names = {HumanUser: "human", ServiceAccount: "service", Anonymous: "anonymous"}
        return {"kind": names[type(p)]}

    for path in ("/as-caller", "/as-anonymous", "/refusing"):
        probe.add_api_route(path, kind, methods=["GET"])
    return probe


@pytest.fixture
def probe_policies(monkeypatch):
    monkeypatch.setitem(
        terms_gate.TERMS_ROUTE_EXCEPTIONS, ("GET", "/as-caller"), TermsRoutePolicy.CALLER
    )
    monkeypatch.setitem(
        terms_gate.TERMS_ROUTE_EXCEPTIONS, ("GET", "/as-anonymous"), TermsRoutePolicy.ANONYMOUS
    )


async def _probe(pool, token: str) -> dict[str, tuple[int, str | None]]:
    async with AsyncClient(
        transport=ASGITransport(app=_probe_app(pool)),
        base_url="http://test",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        answers = {}
        for path in ("/as-caller", "/as-anonymous", "/refusing"):
            resp = await client.get(path)
            answers[path] = (resp.status_code, resp.json().get("kind"))
        return answers


async def test_a_human_who_has_not_accepted_proceeds_per_the_route_policy(
    unaccepted, probe_policies, postgres_pool
):
    token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=unaccepted["idx"],
        label="terms-probe",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    assert await _probe(postgres_pool, token) == {
        "/as-caller": (200, "human"),
        "/as-anonymous": (200, "anonymous"),
        "/refusing": (403, None),
    }


async def test_with_the_terms_unavailable_an_anonymous_ok_route_answers_as_anonymous(
    unaccepted, probe_policies, postgres_pool, terms_unavailable
):
    """No one has accepted unavailable terms; a route that also answers anonymous
    callers still answers, as anonymous, and only the refusing route refuses."""
    token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=unaccepted["idx"],
        label="terms-probe-unavailable",
        scopes=[],
        origin=TokenOrigin.CLI,
    )
    answers = await _probe(postgres_pool, token)
    assert answers == {
        "/as-caller": (200, "human"),
        "/as-anonymous": (200, "anonymous"),
        "/refusing": (403, None),
    }


async def test_a_human_who_accepted_proceeds_everywhere_as_themselves(
    regular_user_session, probe_policies, postgres_pool, terms_settings
):
    assert await _probe(postgres_pool, regular_user_session["token"]) == {
        "/as-caller": (200, "human"),
        "/as-anonymous": (200, "human"),
        "/refusing": (200, "human"),
    }


async def test_a_service_account_is_never_asked(
    compute_worker_service_account, probe_policies, postgres_pool, terms_settings
):
    """Its principal has no acceptance row, and the gate does not look for one."""
    assert not await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.terms_acceptance WHERE principal_idx = $1",
        compute_worker_service_account["principal_idx"],
    )
    assert await _probe(postgres_pool, compute_worker_service_account["token"]) == {
        "/as-caller": (200, "service"),
        "/as-anonymous": (200, "service"),
        "/refusing": (200, "service"),
    }


async def test_acceptance_refused_for_an_account_deleted_meanwhile(unaccepted):
    from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

    client = unaccepted["client"]
    resp = await respond_during_principal_delete(
        unaccepted["pool"],
        unaccepted["idx"],
        lambda: client.post(URL_TERMS_ACCEPTANCE, json={"version": current_terms_version()}),
    )
    assert resp.status_code == 401, resp.text

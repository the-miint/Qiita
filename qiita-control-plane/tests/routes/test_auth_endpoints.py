"""Integration tests for /api/v1/auth/*.

The control-plane app is mounted with a real OIDC verifier (backed by the
JwksHarness fixture from conftest) and the test postgres pool. Each test
seeds whatever principals/users it needs and drives the routes via httpx.
"""

import json
import time
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_AUTH_CLI_EXCHANGE,
    URL_AUTH_HANDOFF,
    URL_AUTH_LOGIN,
    URL_AUTH_PAT,
    URL_AUTH_TOKEN,
    URL_AUTH_TOKEN_BY_IDX,
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_TOKEN_REVOKE_CURRENT,
    URL_AUTH_WHOAMI,
)
from qiita_common.auth_constants import (
    MSG_PRINCIPAL_DISABLED_OR_RETIRED,
    SYSTEM_PRINCIPAL_IDX,
    AuthEventType,
    Scope,
    SystemRole,
    TokenOrigin,
    TokenRevokeReason,
)
from qiita_common.page_paths import PAGE_TERMS_ACCEPT

from qiita_control_plane.testing.db_seeds import record_terms_acceptance, seed_service_principal
from qiita_control_plane.testing.db_teardown import teardown_principals
from qiita_control_plane.testing.html_checks import sign_in_continues_to
from qiita_control_plane.testing.sessions import mint_token_of_origin

pytestmark = pytest.mark.db


# ---------------------------------------------------------------------------
# Helpers / fixture
# ---------------------------------------------------------------------------


# Bound the JWT `aud` claim, the verifier's `audience` arg, and the Settings
# `authrocket_audience` together. If these drift, audience-binding tests pass
# for the wrong reason — the verifier silently mismatches what the signer put
# in the token.
_TEST_AUDIENCE = "test-audience"


def _claims(jwks_harness, **overrides) -> dict:
    """Default claim set; override per test."""
    now = int(time.time())
    base = {
        "iss": jwks_harness.issuer,
        "aud": _TEST_AUDIENCE,
        "sub": f"sub-{int(time.time() * 1000)}",
        "email": f"u-{int(time.time() * 1000)}@example.com",
        "email_verified": True,
        "iat": now,
        "exp": now + 3600,
        "auth_time": now,
    }
    base.update(overrides)
    return base


def _verifier(jwks_harness):
    from qiita_control_plane.auth.oidc import JwtVerifier

    return JwtVerifier(
        jwks_url=jwks_harness.jwks_url,
        issuer=jwks_harness.issuer,
        audience=_TEST_AUDIENCE,
        leeway_seconds=30,
    )


@pytest.fixture
async def auth_client(postgres_pool, jwks_harness):
    """Mount the production app with the test pool + a real verifier
    pointed at the local JwksHarness. Tracks created principals/tokens
    for cleanup."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.oidc_verifier = _verifier(jwks_harness)
    # Provide a Settings instance that the /auth/pat route can read for
    # auth_age and default ttl. We only set the fields the route actually
    # uses; database_url etc. don't matter here.
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        # Distinct from flight_signing_key: the login/handoff cookie is signed
        # with its own key, so this round-trip exercises the split.
        login_cookie_secret_key=b"\x11" * 32,
        data_plane_url="unused",
        authrocket_issuer=jwks_harness.issuer,
        authrocket_audience=_TEST_AUDIENCE,
        authrocket_jwks_url=jwks_harness.jwks_url,
        authrocket_loginrocket_url="https://test-realm.example/lr",
        authrocket_jwt_leeway_seconds=30,
        authrocket_pat_max_auth_age_seconds=300,
        token_default_ttl_days=90,
        qiita_endpoint_url="https://test-qiita.example",
        auth_handoff_freshness_seconds=60,
        cli_login_code_ttl_seconds=30,
        # The browser branch's refusals are pages, which name the contact address.
        contact_email="qiita-help@example.org",
    )

    created: list[int] = []

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        ac._created_principals = created
        yield ac

    await teardown_principals(postgres_pool, created)


async def _seed_user(
    postgres_pool,
    *,
    email: str,
    role: str = SystemRole.USER,
    profile_complete: bool = True,
    issuer: str | None = None,
    subject: str | None = None,
) -> int:
    """Seed principal + user (+ optional user_identity). Returns principal_idx."""
    pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        email,
        role,
        SYSTEM_PRINCIPAL_IDX,
    )
    if profile_complete:
        await postgres_pool.execute(
            "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
            " VALUES ($1, $2, 'UCSD', '9500 Gilman', '555-0001')",
            pidx,
            email,
        )
        await record_terms_acceptance(postgres_pool, pidx)
    else:
        await postgres_pool.execute(
            "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
            pidx,
            email,
        )
        await record_terms_acceptance(postgres_pool, pidx)
    if issuer and subject:
        await postgres_pool.execute(
            "INSERT INTO qiita.user_identity (principal_idx, issuer, subject) VALUES ($1, $2, $3)",
            pidx,
            issuer,
            subject,
        )
    return pidx


def _track(client, pidx):
    client._created_principals.append(pidx)


def _detail(row) -> dict:
    raw = row["detail"]
    return json.loads(raw) if isinstance(raw, str) else raw


# ---------------------------------------------------------------------------
# GET /auth/whoami
# ---------------------------------------------------------------------------


async def test_auth_whoami_anonymous_returns_anonymous(auth_client):
    resp = await auth_client.get(URL_AUTH_WHOAMI)
    assert resp.status_code == 200
    assert resp.json() == {"kind": "anonymous"}


async def test_auth_whoami_human_returns_profile_and_role_and_scopes(
    auth_client, postgres_pool, jwks_harness
):
    pidx = await _seed_user(
        postgres_pool,
        email="whoami-human@example.com",
        role=SystemRole.WET_LAB_ADMIN,
        issuer=jwks_harness.issuer,
        subject="whoami-human",
    )
    _track(auth_client, pidx)
    token = jwks_harness.sign(
        _claims(jwks_harness, sub="whoami-human", email="whoami-human@example.com")
    )
    resp = await auth_client.get(
        URL_AUTH_WHOAMI,
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["kind"] == "human"
    assert body["principal_idx"] == pidx
    assert body["email"] == "whoami-human@example.com"
    assert body["system_role"] == SystemRole.WET_LAB_ADMIN
    assert Scope.REFERENCE_WRITE in body["scopes"]  # wet_lab_admin ceiling
    assert body["profile_complete"] is True


async def test_auth_whoami_service_returns_service_summary(auth_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await seed_service_principal(postgres_pool, prefix="whoami", suffix="svc")
    _track(auth_client, pidx)
    name = await postgres_pool.fetchval(
        "SELECT name FROM qiita.service_account WHERE principal_idx = $1", pidx
    )
    # The seed writes one string to both names; set the display name apart so
    # the answer shows which of the two whoami reports.
    display_name = f"{name}-display"
    await postgres_pool.execute(
        "UPDATE qiita.principal SET display_name = $1 WHERE idx = $2", display_name, pidx
    )
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="whoami-svc",
        scopes=[Scope.FEATURE_MINT],
        origin=TokenOrigin.SERVICE,
    )
    resp = await auth_client.get(
        URL_AUTH_WHOAMI,
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["kind"] == "service"
    assert body["principal_idx"] == pidx
    assert body["name"] == name
    assert body["scopes"] == [Scope.FEATURE_MINT]


# ---------------------------------------------------------------------------
# POST /auth/pat
# ---------------------------------------------------------------------------


async def test_post_pat_returns_token_once(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-once@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-once",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(_claims(jwks_harness, sub="pat-once", email="pat-once@example.com"))
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "my-laptop"},
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["token"].startswith("qk_")
    assert len(body["token"]) == 46
    assert body["label"] == "my-laptop"
    assert body["token_idx"] > 0


async def test_post_pat_requires_oidc_jwt_not_pat(auth_client, postgres_pool, jwks_harness):
    """A PAT token in the Authorization header is rejected — humans-only via OIDC."""
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(
        postgres_pool,
        email="pat-not-pat@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-not-pat",
    )
    _track(auth_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="existing",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {plaintext}"},
        json={"label": "would-be-new-pat"},
    )
    assert resp.status_code == 401


async def test_post_pat_rejects_jwt_with_stale_auth_time(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-stale@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-stale",
    )
    _track(auth_client, pidx)
    # auth_time 10 minutes ago > 300s threshold.
    stale = int(time.time()) - 600
    jwt = jwks_harness.sign(
        _claims(
            jwks_harness,
            sub="pat-stale",
            email="pat-stale@example.com",
            auth_time=stale,
        )
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "stale-attempt"},
    )
    assert resp.status_code == 401


async def test_post_pat_rejects_jwt_with_missing_auth_time(
    auth_client, postgres_pool, jwks_harness
):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-no-at@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-no-at",
    )
    _track(auth_client, pidx)
    claims = _claims(jwks_harness, sub="pat-no-at", email="pat-no-at@example.com")
    del claims["auth_time"]
    jwt = jwks_harness.sign(claims)
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "no-at"},
    )
    assert resp.status_code == 401


async def test_post_pat_ttl_defaults_to_90_days(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-ttl@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-ttl",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(_claims(jwks_harness, sub="pat-ttl", email="pat-ttl@example.com"))
    before = datetime.now(UTC)
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "default-ttl"},
    )
    assert resp.status_code == 201
    expires = datetime.fromisoformat(resp.json()["expires_at"])
    expected = before + timedelta(days=90)
    delta = abs((expires - expected).total_seconds())
    assert delta < 60, f"expires_at not ~90d from now: {expires} vs {expected}"


async def test_post_pat_ttl_beyond_365_rejected(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-ttl-too-long@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-ttl-too-long",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="pat-ttl-too-long", email="pat-ttl-too-long@example.com")
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "too-long", "ttl_days": 366},
    )
    assert resp.status_code == 422


async def test_post_pat_incomplete_profile_rejects_with_422(
    auth_client, postgres_pool, jwks_harness
):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-incomplete@example.com",
        profile_complete=False,
        issuer=jwks_harness.issuer,
        subject="pat-incomplete",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="pat-incomplete", email="pat-incomplete@example.com")
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "incomplete-attempt"},
    )
    assert resp.status_code == 422
    body = resp.json()
    assert body["detail"] == "profile incomplete"
    assert body["reason"] == "profile_incomplete"
    assert set(body["missing_fields"]) == {"affiliation", "address", "phone"}


async def test_post_pat_rejects_unknown_scope(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-unknown-scope@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-unknown-scope",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="pat-unknown-scope", email="pat-unknown-scope@example.com")
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={
            "label": "weird-scope",
            "scopes": [Scope.SELF_PROFILE, "this:is:bogus"],
        },
    )
    assert resp.status_code == 422
    body = resp.json()
    assert "this:is:bogus" in body["rejected_scopes"]


async def test_post_pat_default_scopes_match_role_ceiling(auth_client, postgres_pool, jwks_harness):
    # Compare against role_ceiling(...) rather than a hand-enumerated set
    # so adding a scope to the USER ceiling does not require updating this
    # test. The contract under test is "default-mint == caller's full
    # ceiling", whatever that ceiling currently is.
    from qiita_control_plane.auth.scopes import role_ceiling

    pidx = await _seed_user(
        postgres_pool,
        email="pat-default-scopes@example.com",
        role=SystemRole.USER,
        issuer=jwks_harness.issuer,
        subject="pat-default-scopes",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(
            jwks_harness,
            sub="pat-default-scopes",
            email="pat-default-scopes@example.com",
        )
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "default-scopes"},
    )
    assert resp.status_code == 201
    assert set(resp.json()["scopes"]) == set(role_ceiling(SystemRole.USER))


async def test_post_pat_system_admin_role_ceiling_includes_lower_role_scopes(
    auth_client, postgres_pool, jwks_harness
):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-admin@example.com",
        role=SystemRole.SYSTEM_ADMIN,
        issuer=jwks_harness.issuer,
        subject="pat-admin",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(_claims(jwks_harness, sub="pat-admin", email="pat-admin@example.com"))
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "admin-default"},
    )
    assert resp.status_code == 201
    body = resp.json()
    # Inheriting: system_admin includes lower-tier scopes.
    assert Scope.SELF_PROFILE in body["scopes"]
    assert Scope.SELF_TOKEN in body["scopes"]
    assert Scope.REFERENCE_READ in body["scopes"]
    assert Scope.REFERENCE_WRITE in body["scopes"]
    assert Scope.ADMIN_USER in body["scopes"]


async def test_post_pat_rejects_upscoping(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-upscope@example.com",
        role=SystemRole.USER,
        issuer=jwks_harness.issuer,
        subject="pat-upscope",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="pat-upscope", email="pat-upscope@example.com")
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "up", "scopes": [Scope.SELF_PROFILE, Scope.ADMIN_USER]},
    )
    assert resp.status_code == 422
    body = resp.json()
    assert body["detail"] == "scopes not granted by your role"
    assert body["rejected_scopes"] == [Scope.ADMIN_USER]


async def test_post_pat_upscoping_error_does_not_leak_role_ceiling(
    auth_client, postgres_pool, jwks_harness
):
    """The 422 body should NOT include the caller's full role ceiling — that
    would let an attacker probe scope combinations to enumerate the map."""
    pidx = await _seed_user(
        postgres_pool,
        email="pat-noleak@example.com",
        role=SystemRole.USER,
        issuer=jwks_harness.issuer,
        subject="pat-noleak",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(_claims(jwks_harness, sub="pat-noleak", email="pat-noleak@example.com"))
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "noleak", "scopes": [Scope.ADMIN_USER]},
    )
    assert resp.status_code == 422
    body = resp.json()
    assert "your_role_ceiling" not in body
    assert "ceiling" not in str(body)
    # Only the rejected scopes are echoed.
    assert set(body.keys()) == {"detail", "rejected_scopes"}


async def test_post_pat_writes_audit_event(auth_client, postgres_pool, jwks_harness):
    pidx = await _seed_user(
        postgres_pool,
        email="pat-audit@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-audit",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(_claims(jwks_harness, sub="pat-audit", email="pat-audit@example.com"))
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "audited"},
    )
    assert resp.status_code == 201
    token_idx = resp.json()["token_idx"]

    rows = await postgres_pool.fetch(
        "SELECT detail FROM qiita.auth_event"
        " WHERE event_type = 'token_mint' AND principal_idx = $1",
        pidx,
    )
    assert rows
    detail = _detail(rows[-1])
    assert detail["token_idx"] == token_idx
    assert detail["origin"] == TokenOrigin.CLI
    # Plaintext NOT in audit detail.
    raw = json.dumps(detail)
    assert resp.json()["token"] not in raw
    origin = await postgres_pool.fetchval(
        "SELECT origin FROM qiita.api_token WHERE token_idx = $1", token_idx
    )
    assert origin == TokenOrigin.CLI


# ---------------------------------------------------------------------------
# GET /auth/tokens
# ---------------------------------------------------------------------------


async def test_get_own_tokens_lists_metadata_only(auth_client, postgres_pool, jwks_harness):
    from qiita_control_plane.auth.token import mint_api_token, mint_browser_token

    pidx = await _seed_user(
        postgres_pool,
        email="list-own@example.com",
        issuer=jwks_harness.issuer,
        subject="list-own",
    )
    _track(auth_client, pidx)
    plaintext, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="for-listing",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    browser_token_idx = (
        await mint_browser_token(postgres_pool, principal_idx=pidx, label="a-browser", scopes=[])
    ).token_idx

    resp = await auth_client.get(
        URL_AUTH_TOKEN,
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert {t["token_idx"]: t["origin"] for t in body} == {
        token_idx: TokenOrigin.CLI,
        browser_token_idx: TokenOrigin.BROWSER,
    }
    # Plaintext / hash NEVER returned.
    raw = json.dumps(body)
    assert plaintext not in raw
    assert "token_hash" not in raw
    for t in body:
        assert "token" not in t  # only metadata keys


async def test_get_own_tokens_cannot_see_others(auth_client, postgres_pool, jwks_harness):
    from qiita_control_plane.auth.token import mint_api_token

    # Two distinct users, each with their own token.
    pa = await _seed_user(
        postgres_pool,
        email="own-a@example.com",
        issuer=jwks_harness.issuer,
        subject="own-a",
    )
    pb = await _seed_user(
        postgres_pool,
        email="own-b@example.com",
        issuer=jwks_harness.issuer,
        subject="own-b",
    )
    _track(auth_client, pa)
    _track(auth_client, pb)
    pa_token, pa_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pa,
        label="A",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    pb_token, pb_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pb,
        label="B",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )

    resp = await auth_client.get(
        URL_AUTH_TOKEN,
        headers={"Authorization": f"Bearer {pa_token}"},
    )
    assert resp.status_code == 200
    listed_idxs = {t["token_idx"] for t in resp.json()}
    assert pa_idx in listed_idxs
    assert pb_idx not in listed_idxs


async def test_list_tokens_anonymous_401(auth_client):
    resp = await auth_client.get(URL_AUTH_TOKEN)
    assert resp.status_code == 401


async def test_list_tokens_403_without_self_tokens_scope(auth_client, postgres_pool, jwks_harness):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(
        postgres_pool,
        email="list-no-scope@example.com",
        issuer=jwks_harness.issuer,
        subject="list-no-scope",
    )
    _track(auth_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="no-tokens-scope",
        scopes=[Scope.SELF_PROFILE],  # no self:tokens
        origin=TokenOrigin.CLI,
    )
    resp = await auth_client.get(
        URL_AUTH_TOKEN,
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# DELETE /auth/tokens/{token_idx}
# ---------------------------------------------------------------------------


async def test_delete_own_token_revokes_and_writes_audit_event(
    auth_client, postgres_pool, jwks_harness
):
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(
        postgres_pool,
        email="delete-own@example.com",
        issuer=jwks_harness.issuer,
        subject="delete-own",
    )
    _track(auth_client, pidx)
    auth_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="auth-token",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    _, target_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="will-revoke",
        scopes=[],
        origin=TokenOrigin.CLI,
    )

    resp = await auth_client.delete(
        URL_AUTH_TOKEN_BY_IDX.format(token_idx=target_idx),
        headers={"Authorization": f"Bearer {auth_token}"},
    )
    assert resp.status_code == 204

    revoked = await postgres_pool.fetchval(
        "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1",
        target_idx,
    )
    assert revoked is not None

    rows = await postgres_pool.fetch(
        "SELECT detail FROM qiita.auth_event"
        " WHERE event_type = 'token_revoke' AND principal_idx = $1",
        pidx,
    )
    assert [_detail(r) for r in rows] == [
        {"token_idx": target_idx, "reason": TokenRevokeReason.SELF_REVOKE}
    ]


async def test_delete_others_token_returns_404_not_403(auth_client, postgres_pool, jwks_harness):
    """Existence-hiding: trying to revoke another user's token returns the
    same 404 as a truly-nonexistent token_idx, so probing doesn't enumerate."""
    from qiita_control_plane.auth.token import mint_api_token

    pa = await _seed_user(
        postgres_pool,
        email="del-attacker@example.com",
        issuer=jwks_harness.issuer,
        subject="del-attacker",
    )
    pb = await _seed_user(
        postgres_pool,
        email="del-victim@example.com",
        issuer=jwks_harness.issuer,
        subject="del-victim",
    )
    _track(auth_client, pa)
    _track(auth_client, pb)
    attacker_token, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pa,
        label="attacker",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    _, victim_token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pb,
        label="victim",
        scopes=[],
        origin=TokenOrigin.CLI,
    )

    resp_other = await auth_client.delete(
        URL_AUTH_TOKEN_BY_IDX.format(token_idx=victim_token_idx),
        headers={"Authorization": f"Bearer {attacker_token}"},
    )
    resp_missing = await auth_client.delete(
        URL_AUTH_TOKEN_BY_IDX.format(token_idx=9999999999),
        headers={"Authorization": f"Bearer {attacker_token}"},
    )
    # Identical response shape — attacker can't tell which token_idx values
    # exist.
    assert resp_other.status_code == 404
    assert resp_missing.status_code == 404
    assert resp_other.json() == resp_missing.json()

    # Victim's token still active.
    revoked = await postgres_pool.fetchval(
        "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1",
        victim_token_idx,
    )
    assert revoked is None


async def test_post_pat_rejects_jwt_with_future_auth_time(auth_client, postgres_pool, jwks_harness):
    """auth_time more than `authrocket_jwt_leeway_seconds` in the future
    must be rejected — otherwise an IdP with severe forward clock skew
    would let a forged-future-auth_time JWT bypass the freshness gate."""
    pidx = await _seed_user(
        postgres_pool,
        email="pat-future@example.com",
        issuer=jwks_harness.issuer,
        subject="pat-future",
    )
    _track(auth_client, pidx)
    # auth_time 1 hour in the future — well beyond any plausible leeway.
    future = int(time.time()) + 3600
    jwt = jwks_harness.sign(
        _claims(
            jwks_harness,
            sub="pat-future",
            email="pat-future@example.com",
            auth_time=future,
        )
    )
    resp = await auth_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "future-attempt"},
    )
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# GET /auth/login + GET /auth/handoff + POST /auth/cli-exchange
# ---------------------------------------------------------------------------


def _lr_claims(jwks_harness, **overrides) -> dict:
    """Default claim set in the LoginRocket Web shape — no aud, no
    email_verified, no auth_time. Used by handoff tests."""
    now = int(time.time())
    base = {
        "iss": jwks_harness.issuer,
        "sub": f"lr-{int(time.time() * 1000)}",
        "email": f"lr-{int(time.time() * 1000)}@example.com",
        "iat": now,
        "exp": now + 3600,
    }
    base.update(overrides)
    return base


def _lr_verifier(jwks_harness):
    """A verifier configured for the LoginRocket Web shape (no audience).

    The handoff route reads this from app.state.oidc_verifier; the
    fixture-default verifier is OIDC-strict, so tests that drive /auth/handoff
    swap in this softened one for the duration of the call.
    """
    from qiita_control_plane.auth.oidc import JwtVerifier

    return JwtVerifier(
        jwks_url=jwks_harness.jwks_url,
        issuer=jwks_harness.issuer,
        audience=None,
        leeway_seconds=30,
    )


# The `n` that `_make_login_cookie` signs and `_handoff_url` sends by default.
_TEST_NONCE = "test-nonce-value"


def _make_login_cookie(
    *,
    cli: bool = False,
    port: int | None = None,
    age_ms: int = 0,
    nonce: str = _TEST_NONCE,
) -> str:
    """Sign a login cookie with the same key the auth_client fixture verifies it
    under — `login_cookie_secret_key` (b'\\x11' * 32), distinct from the
    Flight-ticket secret. `age_ms` shifts the timestamp into the past (negative:
    into the future) so tests can exercise the freshness window."""
    from qiita_control_plane.auth.handoff import LOGIN_NONCE_KEY, sign_login_cookie

    payload = {
        "timestamp_ms": int(time.time() * 1000) - age_ms,
        LOGIN_NONCE_KEY: nonce,
        "cli": cli,
    }
    if cli and port is not None:
        payload["port"] = port
    return sign_login_cookie(payload, b"\x11" * 32)


def _handoff_url(token: str | None = None, *, nonce: str | None = _TEST_NONCE) -> str:
    """The handoff return address with `n` (unless None) and `token` (unless None)."""
    from urllib.parse import urlencode

    from qiita_control_plane.auth.handoff import LOGIN_NONCE_KEY

    params = {}
    if nonce is not None:
        params[LOGIN_NONCE_KEY] = nonce
    if token is not None:
        params["token"] = token
    return f"{URL_AUTH_HANDOFF}?{urlencode(params)}" if params else URL_AUTH_HANDOFF


async def _origins_and_mint_details(postgres_pool, pidx: int) -> tuple[list, list[dict]]:
    """The principal's token origins and its token_mint details (without the
    token_idx), each in mint order."""
    origins = await postgres_pool.fetch(
        "SELECT origin FROM qiita.api_token WHERE principal_idx = $1 ORDER BY token_idx", pidx
    )
    events = await postgres_pool.fetch(
        "SELECT detail FROM qiita.auth_event"
        " WHERE event_type = $1 AND principal_idx = $2 ORDER BY event_idx",
        AuthEventType.TOKEN_MINT,
        pidx,
    )
    details = []
    for e in events:
        d = _detail(e)
        d.pop("token_idx")
        details.append(d)
    return [r["origin"] for r in origins], details


def _cookie_jar(cookie: str) -> dict[str, str]:
    """Build the cookies dict for an httpx GET, keyed by the canonical name.

    Avoids re-typing the cookie name on every test — the name is part of
    qiita's public client contract (route layer + nginx log filters)."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME

    return {LOGIN_COOKIE_NAME: cookie}


async def test_auth_login_redirects_to_authrocket_with_prompt_login(auth_client):
    """GET /auth/login should 302 to AuthRocket's /login endpoint with
    prompt=login appended and the redirect_uri pointing back at /auth/handoff."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME

    resp = await auth_client.get(URL_AUTH_LOGIN, follow_redirects=False)
    assert resp.status_code == 302
    location = resp.headers["location"]
    assert location.startswith("https://test-realm.example/lr/login?")
    assert "prompt=login" in location
    assert "%2Fapi%2Fv1%2Fauth%2Fhandoff" in location  # encoded path
    # Cookie set so the handoff can verify freshness later.
    assert f"{LOGIN_COOKIE_NAME}=" in resp.headers.get("set-cookie", "")


async def test_auth_login_cli_mode_requires_port(auth_client):
    """cli=1 without a port is rejected — without it the handoff has nowhere
    to redirect the browser back to the CLI."""
    resp = await auth_client.get(
        f"{URL_AUTH_LOGIN}?cli=1",
        follow_redirects=False,
    )
    assert resp.status_code == 400


async def test_auth_login_cli_mode_redirects_with_cookie(auth_client):
    """cli=1&port=N sets a cookie that includes the port; handoff reads it
    later to construct the loopback URL."""
    resp = await auth_client.get(
        f"{URL_AUTH_LOGIN}?cli=1&port=12345",
        follow_redirects=False,
    )
    assert resp.status_code == 302


async def test_handoff_browser_flow_sets_a_session_cookie_on_a_page_that_moves_on(
    auth_client, postgres_pool, jwks_harness
):
    """Browser flow: cookie set by /auth/login, JWT delivered by AuthRocket; the
    handoff mints a browser session token, sets it in the session cookie, clears
    the login cookie, and answers a page that moves on to the next page. A first
    sign-in has not accepted the terms, so the next page is the prompt. No token is
    shown."""
    from qiita_control_plane.auth.browser_session import SESSION_COOKIE_NAME
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        # First-login path: no pre-seeded user. The handoff resolver upserts.
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="handoff-browser", email="handoff-browser@example.com")
        )
        cookie = _make_login_cookie(cli=False)
        resp = await auth_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "handoff-browser",
        )
        assert pidx is not None
        _track(auth_client, pidx)
        assert sign_in_continues_to(resp) == PAGE_TERMS_ACCEPT
        assert "qk_" not in resp.text
        set_cookies = resp.headers.get_list("set-cookie")
        session = [c for c in set_cookies if c.startswith(f"{SESSION_COOKIE_NAME}=")]
        assert len(session) == 1
        assert any(
            c.startswith(f"{LOGIN_COOKIE_NAME}=") and "max-age=0" in c.lower() for c in set_cookies
        )
        assert await _origins_and_mint_details(postgres_pool, pidx) == (
            [TokenOrigin.BROWSER],
            [{"origin": TokenOrigin.BROWSER, "kind": "browser_session", "via": "browser_login"}],
        )
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_cli_flow_redirects_to_loopback_with_ot_code(
    auth_client, postgres_pool, jwks_harness
):
    """CLI flow: cookie carries cli=true and port; handoff redirects to
    http://127.0.0.1:<port>/?ot_code=<plaintext>, and a row is written
    to qiita.cli_login_code."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="handoff-cli", email="handoff-cli@example.com")
        )
        cookie = _make_login_cookie(cli=True, port=14077)
        resp = await auth_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        assert resp.status_code == 302, resp.text
        location = resp.headers["location"]
        assert location.startswith("http://127.0.0.1:14077/?ot_code=")
        # Exactly one row in cli_login_code; consumed_at NULL until /cli-exchange.
        rows = await postgres_pool.fetch(
            "SELECT principal_idx, consumed_at FROM qiita.cli_login_code"
        )
        assert len(rows) == 1
        assert rows[0]["consumed_at"] is None

        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "handoff-cli",
        )
        _track(auth_client, pidx)
        assert await _origins_and_mint_details(postgres_pool, pidx) == (
            [TokenOrigin.CLI],
            [{"origin": TokenOrigin.CLI, "kind": "pat", "via": "cli_login"}],
        )
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_invitation_flow_no_cookie_redirects_to_login(
    auth_client, postgres_pool, jwks_harness
):
    """Invitation acceptance lands here directly from AuthRocket's signup
    redirect — the user never traversed /auth/login, so no cookie (and no
    freshness anchor) is present. Rather than mint a full-ceiling 90-day PAT
    from an un-anchored, replayable JWT, the route provisions the user and
    redirects to /auth/login so the PAT is minted only through the cookie-
    anchored path. A replayed invitation URL then yields just this redirect."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="invite-accept", email="invite-accept@example.com")
        )
        resp = await auth_client.get(
            f"{URL_AUTH_HANDOFF}?token={token}",
            follow_redirects=False,
        )
        assert resp.status_code == 302, resp.text
        assert resp.headers["location"] == URL_AUTH_LOGIN
        # No PAT is minted or rendered on the un-anchored path.
        assert "qk_" not in resp.text

        # The user IS provisioned (resolve_oidc upsert ran) but no token exists.
        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "invite-accept",
        )
        assert pidx is not None
        _track(auth_client, pidx)
        token_count = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
        )
        assert token_count == 0
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_invitation_flow_mints_no_token(auth_client, postgres_pool, jwks_harness):
    """The invitation flow mints nothing — it redirects to the anchored login —
    so it writes no token_mint audit event. (It previously minted a PAT with
    via='invitation'; that un-anchored mint has been removed so a replayed
    invitation JWT can't yield a credential.)"""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="invite-audit", email="invite-audit@example.com")
        )
        resp = await auth_client.get(
            f"{URL_AUTH_HANDOFF}?token={token}",
            follow_redirects=False,
        )
        assert resp.status_code == 302
        assert resp.headers["location"] == URL_AUTH_LOGIN

        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "invite-audit",
        )
        _track(auth_client, pidx)

        rows = await postgres_pool.fetch(
            "SELECT detail FROM qiita.auth_event"
            " WHERE event_type = 'token_mint' AND principal_idx = $1",
            pidx,
        )
        assert rows == []
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_invitation_flow_no_token_returns_400(auth_client):
    """No cookie + no token still rejected — the token is the JWT
    AuthRocket appends to the redirect; without it there's nothing to
    verify. The missing-token check has to fire even in the cookie-less
    path (it's the only thing standing between an empty GET and a 500)."""
    resp = await auth_client.get(
        URL_AUTH_HANDOFF,
        follow_redirects=False,
    )
    assert resp.status_code == 400


async def test_handoff_invitation_flow_rejects_invalid_jwt(auth_client, jwks_harness):
    """A JWT signed by a key the verifier doesn't trust is rejected even
    in the cookie-less path. The JWT is the *only* authentication signal
    on the invitation flow; relaxing this check would let anyone with a
    self-signed JWT mint a PAT."""
    from cryptography.hazmat.primitives.asymmetric import rsa

    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        rogue_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        bad_token = jwks_harness.sign(_lr_claims(jwks_harness), key=rogue_key)
        resp = await auth_client.get(
            f"{URL_AUTH_HANDOFF}?token={bad_token}",
            follow_redirects=False,
        )
        assert resp.status_code == 401
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_invitation_flow_does_not_write_cli_login_code(
    auth_client, postgres_pool, jwks_harness
):
    """CLI dispatch must be unreachable from the invitation flow — there
    is no cookie carrying a loopback port, so the route's CLI branch
    cannot fire, and no row should appear in qiita.cli_login_code. A
    regression here (e.g. a future refactor that defaults is_cli to True
    when the cookie is absent) would silently leak a redeemable PAT
    plaintext into a DB row no one is listening for."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="invite-no-cli", email="invite-no-cli@example.com")
        )
        before = await postgres_pool.fetchval("SELECT count(*) FROM qiita.cli_login_code")
        resp = await auth_client.get(
            f"{URL_AUTH_HANDOFF}?token={token}",
            follow_redirects=False,
        )
        # Invitation now redirects to the anchored login and mints nothing.
        assert resp.status_code == 302, resp.text
        assert resp.headers["location"] == URL_AUTH_LOGIN
        after = await postgres_pool.fetchval("SELECT count(*) FROM qiita.cli_login_code")
        assert after == before

        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "invite-no-cli",
        )
        _track(auth_client, pidx)
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_rejects_expired_cookie(auth_client, jwks_harness):
    """Cookie older than auth_handoff_freshness_seconds (60s default) → 401."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(_lr_claims(jwks_harness))
        # Cookie timestamp 5 minutes in the past — well outside the 60s window.
        cookie = _make_login_cookie(cli=False, age_ms=5 * 60 * 1000)
        resp = await auth_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        assert resp.status_code == 401
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_rejects_tampered_cookie(auth_client, jwks_harness):
    """A present cookie with a busted signature must still 401, not
    silently fall through to the cookie-less invitation lane.

    The handoff handler branches on `if cookie:` (cookie absent → invitation
    flow) and `except CookieInvalid:` (cookie present-but-invalid → 401).
    This test pins the second branch: a future refactor that flattens the
    two — e.g. catching CookieInvalid and re-entering the invitation
    flow — would silently widen the invitation surface to anyone who can
    plant a cookie on the user's browser. The signature half is corrupted
    here (not just an obviously-malformed string) so the test exercises
    the HMAC check rather than the len(parts) != 2 fast-path."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(_lr_claims(jwks_harness))
        valid = _make_login_cookie(cli=False)
        body, _sig = valid.split(".")
        tampered = f"{body}.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        resp = await auth_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(tampered),
            follow_redirects=False,
        )
        assert resp.status_code == 401
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_rejects_missing_token_param(auth_client):
    """Cookie present but no ?token= → 400. Cookie validation happens first
    so this is an *authenticated* missing-param error."""
    cookie = _make_login_cookie(cli=False)
    resp = await auth_client.get(
        _handoff_url(),
        cookies=_cookie_jar(cookie),
        follow_redirects=False,
    )
    assert resp.status_code == 400
    assert resp.headers.get("set-cookie") is None


async def test_handoff_rejects_invalid_jwt(auth_client, jwks_harness):
    """A well-formed JWT signed with a different key → 401."""
    from cryptography.hazmat.primitives.asymmetric import rsa

    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        rogue_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        bad_token = jwks_harness.sign(_lr_claims(jwks_harness), key=rogue_key)
        cookie = _make_login_cookie(cli=False)
        resp = await auth_client.get(
            _handoff_url(bad_token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        assert resp.status_code == 401
        assert resp.json()["detail"] == "invalid jwt"
        assert resp.headers.get("set-cookie") is None
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_cli_exchange_returns_pat_once(auth_client, postgres_pool, jwks_harness):
    """First exchange returns the PAT; second is a 404 because consumed_at
    is set atomically by the UPDATE."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub="cli-exchange", email="cli-exchange@example.com")
        )
        cookie = _make_login_cookie(cli=True, port=15000)
        handoff_resp = await auth_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        assert handoff_resp.status_code == 302

        location = handoff_resp.headers["location"]
        # Extract ot_code from the redirect URL.
        from urllib.parse import parse_qs, urlparse

        ot_code = parse_qs(urlparse(location).query)["ot_code"][0]

        # First exchange: should succeed with a PAT.
        resp = await auth_client.post(
            URL_AUTH_CLI_EXCHANGE,
            json={"ot_code": ot_code},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["token"].startswith("qk_")
        assert body["token_idx"] > 0
        assert isinstance(body["scopes"], list)
        # Confirm the PAT actually works against /auth/whoami.
        whoami = await auth_client.get(
            URL_AUTH_WHOAMI,
            headers={"Authorization": f"Bearer {body['token']}"},
        )
        assert whoami.status_code == 200
        assert whoami.json()["email"] == "cli-exchange@example.com"

        # The plaintext PAT must be scrubbed from the row the instant it's
        # redeemed — cli_login_code is the only at-rest plaintext store, so a
        # consumed row must never retain a usable token.
        code_row = await postgres_pool.fetchrow(
            "SELECT plaintext_pat, consumed_at FROM qiita.cli_login_code WHERE token_idx = $1",
            body["token_idx"],
        )
        assert code_row is not None
        assert code_row["consumed_at"] is not None
        assert code_row["plaintext_pat"] is None

        # Second exchange: 404 (consumed).
        resp2 = await auth_client.post(
            URL_AUTH_CLI_EXCHANGE,
            json={"ot_code": ot_code},
        )
        assert resp2.status_code == 404

        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            "cli-exchange",
        )
        _track(auth_client, pidx)
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_cli_exchange_unknown_code_returns_404(auth_client):
    """An ot_code that doesn't match any row → 404. Same response shape as
    'consumed' so an attacker can't distinguish unused-but-wrong from
    correct-but-already-redeemed."""
    resp = await auth_client.post(
        URL_AUTH_CLI_EXCHANGE,
        json={"ot_code": "definitely-not-a-real-code-just-padding-bytes"},
    )
    assert resp.status_code == 404


async def test_cli_login_code_sweeper_deletes_dead_rows(auth_client, postgres_pool):
    """The sweeper deletes consumed and expired cli_login_code rows — reclaiming
    any plaintext PAT left at rest — but leaves a live, unconsumed, unexpired
    row so an in-flight CLI login can still redeem."""
    from qiita_control_plane.auth.cli_login_code_sweeper import sweep_cli_login_codes_once
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(postgres_pool, email="sweeper@example.com")
    _track(auth_client, pidx)
    _, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="sweeper",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )

    now = datetime.now(UTC)

    async def _insert_code(ot_code, *, created_at, expires_at, consumed_at):
        # created_at is set explicitly so an already-expired row still satisfies
        # the expires_at > created_at CHECK.
        await postgres_pool.execute(
            "INSERT INTO qiita.cli_login_code"
            " (ot_code, principal_idx, token_idx, plaintext_pat,"
            "  created_at, expires_at, consumed_at)"
            " VALUES ($1, $2, $3, 'qk_secret', $4, $5, $6)",
            ot_code,
            pidx,
            token_idx,
            created_at,
            expires_at,
            consumed_at,
        )

    # Consumed (dead regardless of expiry).
    await _insert_code(
        b"\x01" * 32,
        created_at=now - timedelta(seconds=60),
        expires_at=now + timedelta(seconds=300),
        consumed_at=now - timedelta(seconds=30),
    )
    # Expired, never consumed (dead: can never be redeemed, plaintext is liability).
    await _insert_code(
        b"\x02" * 32,
        created_at=now - timedelta(seconds=60),
        expires_at=now - timedelta(seconds=30),
        consumed_at=None,
    )
    # Live: unconsumed and unexpired — must survive.
    await _insert_code(
        b"\x03" * 32,
        created_at=now,
        expires_at=now + timedelta(seconds=300),
        consumed_at=None,
    )

    deleted = await sweep_cli_login_codes_once(postgres_pool)
    assert deleted == 2

    remaining = await postgres_pool.fetch(
        "SELECT ot_code FROM qiita.cli_login_code WHERE token_idx = $1", token_idx
    )
    assert [bytes(r["ot_code"]) for r in remaining] == [b"\x03" * 32]


# ---------------------------------------------------------------------------
# Atomicity: primary write rolls back if audit insert fails
# ---------------------------------------------------------------------------


async def test_post_pat_rolls_back_when_audit_fails(
    auth_client, postgres_pool, jwks_harness, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the token mint must roll back so a token
    never lands in the DB without a corresponding audit row."""
    pidx = await _seed_user(
        postgres_pool,
        email="rollback-pat@example.com",
        issuer=jwks_harness.issuer,
        subject="rollback-pat",
    )
    _track(auth_client, pidx)

    monkeypatch.setattr("qiita_control_plane.routes.auth.record_event", audit_failure)

    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="rollback-pat", email="rollback-pat@example.com")
    )
    resp = await fail_safe_client.post(
        URL_AUTH_PAT,
        headers={"Authorization": f"Bearer {jwt}"},
        json={"label": "rollback-attempt"},
    )

    token_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1",
        pidx,
    )
    actual = (resp.status_code, token_count)
    expected = (500, 0)
    assert actual == expected


async def test_delete_token_rolls_back_when_audit_fails(
    auth_client, postgres_pool, jwks_harness, monkeypatch, audit_failure, fail_safe_client
):
    """If the audit insert fails, the token revocation must roll back so
    the token stays active and matches the audit-row-missing state."""
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(
        postgres_pool,
        email="rollback-delete@example.com",
        issuer=jwks_harness.issuer,
        subject="rollback-delete",
    )
    _track(auth_client, pidx)
    plaintext, token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="will-survive",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )

    monkeypatch.setattr("qiita_control_plane.auth.token.record_event_bulk", audit_failure)

    resp = await fail_safe_client.delete(
        URL_AUTH_TOKEN_BY_IDX.format(token_idx=token_idx),
        headers={"Authorization": f"Bearer {plaintext}"},
    )

    revoked_at = await postgres_pool.fetchval(
        "SELECT revoked_at FROM qiita.api_token WHERE token_idx = $1",
        token_idx,
    )
    actual = (resp.status_code, revoked_at)
    expected = (500, None)
    assert actual == expected


async def test_handoff_cli_rolls_back_when_audit_fails(
    auth_client, postgres_pool, jwks_harness, monkeypatch, audit_failure, fail_safe_client
):
    """CLI handoff: if the TOKEN_MINT audit insert fails, the PAT mint and the
    cli_login_code row must both roll back. The route shares one transaction
    across mint + audit + cli_login_code, so no partial state survives — no
    token without its audit, no token+audit without a redeemable code."""
    from qiita_control_plane.main import app

    pidx = await _seed_user(
        postgres_pool,
        email="rollback-handoff-cli@example.com",
        issuer=jwks_harness.issuer,
        subject="rollback-handoff-cli",
    )
    _track(auth_client, pidx)

    # Only the route's record_event is patched — resolve_oidc's audit binding
    # lives in auth.principal and is untouched, so the resolver upsert (which
    # runs outside the route's transaction) is unaffected.
    monkeypatch.setattr("qiita_control_plane.routes.auth.record_event", audit_failure)

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(
                jwks_harness,
                sub="rollback-handoff-cli",
                email="rollback-handoff-cli@example.com",
            )
        )
        cookie = _make_login_cookie(cli=True, port=16001)
        resp = await fail_safe_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
    finally:
        app.state.oidc_verifier = saved_verifier

    token_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
    )
    code_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.cli_login_code WHERE principal_idx = $1", pidx
    )
    mint_audit_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.auth_event WHERE principal_idx = $1 AND event_type = $2",
        pidx,
        AuthEventType.TOKEN_MINT,
    )
    actual = (resp.status_code, token_count, code_count, mint_audit_count)
    expected = (500, 0, 0, 0)
    assert actual == expected


async def test_handoff_cli_rolls_back_when_cli_login_code_insert_fails(
    auth_client, postgres_pool, jwks_harness, monkeypatch, fail_safe_client
):
    """CLI handoff: if the cli_login_code INSERT fails (here, a duplicate
    ot_code primary key), the PAT mint and its TOKEN_MINT audit row must both
    roll back — the user is never left with a token + audit but no redeemable
    login code. This exercises the failure mode unique to the handoff route:
    the cli_login_code write."""
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.main import app

    pidx = await _seed_user(
        postgres_pool,
        email="rollback-handoff-otcode@example.com",
        issuer=jwks_harness.issuer,
        subject="rollback-handoff-otcode",
    )
    _track(auth_client, pidx)

    # Pre-occupy an ot_code so the route's INSERT collides on the PK. The
    # squatting row needs a valid principal + token to satisfy its FKs.
    _, squat_token_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="otcode-squatter",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    collide_hash = b"\x42" * 32
    await postgres_pool.execute(
        "INSERT INTO qiita.cli_login_code"
        "  (ot_code, principal_idx, token_idx, plaintext_pat, expires_at)"
        " VALUES ($1, $2, $3, $4, now() + interval '1 hour')",
        collide_hash,
        pidx,
        squat_token_idx,
        "squatter-pat",
    )

    # Force the route to generate the already-taken ot_code.
    monkeypatch.setattr(
        "qiita_control_plane.routes.auth.generate_ot_code",
        lambda: ("collide-plaintext", collide_hash),
    )

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    try:
        token = jwks_harness.sign(
            _lr_claims(
                jwks_harness,
                sub="rollback-handoff-otcode",
                email="rollback-handoff-otcode@example.com",
            )
        )
        cookie = _make_login_cookie(cli=True, port=16002)
        resp = await fail_safe_client.get(
            _handoff_url(token),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
    finally:
        app.state.oidc_verifier = saved_verifier

    # Only the squatter token + the pre-seeded code remain; the handoff's
    # mint, audit, and cli_login_code INSERT all rolled back together.
    token_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
    )
    code_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.cli_login_code WHERE principal_idx = $1", pidx
    )
    mint_audit_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.auth_event WHERE principal_idx = $1 AND event_type = $2",
        pidx,
        AuthEventType.TOKEN_MINT,
    )
    actual = (resp.status_code, token_count, code_count, mint_audit_count)
    expected = (500, 1, 1, 0)
    assert actual == expected


# ---------------------------------------------------------------------------
# Login CSRF binding: /auth/login's `n` and the handoff's check of it
# ---------------------------------------------------------------------------


def _login_cookie_and_nonce(resp) -> tuple[str, str]:
    """The login cookie value that a /auth/login response sets, and the `n` in
    the return address it hands AuthRocket."""
    from urllib.parse import parse_qs, urlparse

    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME, LOGIN_NONCE_KEY

    redirect_uri = parse_qs(urlparse(resp.headers["location"]).query)["redirect_uri"][0]
    parsed = urlparse(redirect_uri)
    assert parsed.path == URL_AUTH_HANDOFF
    nonce = parse_qs(parsed.query)[LOGIN_NONCE_KEY][0]
    cookie = resp.cookies[LOGIN_COOKIE_NAME]
    return cookie, nonce


@pytest.mark.parametrize("login_query", ["", "?cli=1&port=12345"])
async def test_auth_login_binds_cookie_and_return_address_with_one_nonce(auth_client, login_query):
    """Both branches put one random `n` in the signed cookie and in the return
    address, and a second sign-in gets a different one."""
    from qiita_control_plane.auth.handoff import LOGIN_NONCE_KEY, verify_login_cookie

    nonces = []
    for _ in range(2):
        resp = await auth_client.get(f"{URL_AUTH_LOGIN}{login_query}", follow_redirects=False)
        assert resp.status_code == 302
        cookie, nonce = _login_cookie_and_nonce(resp)
        payload = verify_login_cookie(cookie, b"\x11" * 32, max_age_seconds=60)
        assert payload[LOGIN_NONCE_KEY] == nonce
        assert payload["cli"] is bool(login_query)
        nonces.append(nonce)
    assert nonces[0] != nonces[1]


async def test_auth_login_cookie_has_host_prefix_attributes(auth_client):
    """The `__Host-` cookie is Secure, Path=/ and carries no Domain, and is
    SameSite=Lax (`routes.auth._LOGIN_COOKIE_TRANSPORT` says why not Strict)."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME

    resp = await auth_client.get(URL_AUTH_LOGIN, follow_redirects=False)
    set_cookie = resp.headers["set-cookie"]
    assert set_cookie.startswith(f"{LOGIN_COOKIE_NAME}=")
    pairs = [a.strip().partition("=") for a in set_cookie.split(";")[1:]]
    attributes = {name.lower() for name, _, _ in pairs}
    assert {"secure", "path", "httponly", "samesite"} <= attributes
    assert {name.lower(): value.lower() for name, _, value in pairs}["samesite"] == "lax"
    assert "domain" not in attributes
    assert "Path=/;" in set_cookie or set_cookie.endswith("Path=/")


@pytest.mark.parametrize("cli", [False, True])
async def test_handoff_accepts_the_nonce_from_its_own_login(
    auth_client, postgres_pool, jwks_harness, cli
):
    """The cookie and `n` from one /auth/login call pass the handoff, on both
    branches."""
    from qiita_control_plane.main import app

    login = await auth_client.get(
        f"{URL_AUTH_LOGIN}{'?cli=1&port=14555' if cli else ''}", follow_redirects=False
    )
    cookie, nonce = _login_cookie_and_nonce(login)
    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    subject = f"nonce-match-{int(cli)}-{time.time_ns()}"
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub=subject, email=f"{subject}@example.com")
        )
        resp = await auth_client.get(
            _handoff_url(token, nonce=nonce),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )
        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            subject,
        )
        _track(auth_client, pidx)
        assert resp.status_code == (302 if cli else 200), resp.text
        n_tokens = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
        )
        assert n_tokens == 1
    finally:
        app.state.oidc_verifier = saved_verifier


async def _old_nonce_cookie(auth_client) -> tuple[str, str]:
    """A fresh cookie from a second /auth/login, and the `n` of the first."""
    first = await auth_client.get(URL_AUTH_LOGIN, follow_redirects=False)
    _, old_nonce = _login_cookie_and_nonce(first)
    second = await auth_client.get(URL_AUTH_LOGIN, follow_redirects=False)
    cookie, _ = _login_cookie_and_nonce(second)
    return cookie, old_nonce


def _break_signature(cookie: str) -> str:
    return cookie.split(".")[0] + ".AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"


# Each case: `_make_login_cookie` arguments, a change applied to the signed
# cookie (or None), the `n` the request sends, and the refusal the handoff logs.
_REFUSAL_CASES = {
    "mismatched_n": ({"nonce": "cookie-n"}, None, "other-n", "mismatched_n"),
    "missing_n": ({}, None, None, "missing_n"),
    "stale": ({"age_ms": 5 * 60 * 1000}, None, _TEST_NONCE, "stale"),
    "future_dated": ({"age_ms": -60 * 1000}, None, _TEST_NONCE, "future_dated"),
    "forged": ({}, _break_signature, _TEST_NONCE, "forged"),
    "malformed": ({}, lambda _cookie: "not-a-cookie", _TEST_NONCE, "forged"),
}


# The refusals whose cookie can never pass, which the 401 clears. The two `n`
# refusals keep the cookie.
_REFUSALS_THAT_CLEAR_THE_COOKIE = {"stale", "forged", "future_dated"}

# The refusals whose cookie's payload the server trusts (its signature verified and
# its date is not in the future), so its branch is known: the CLI branch answers
# the static 401 for them. The others get the browser's page on both branches.
_REFUSALS_WITH_A_TRUSTED_PAYLOAD = {"stale", "mismatched_n", "missing_n"}


def _cookie_attributes(set_cookie: str) -> set[str]:
    """The attributes of one Set-Cookie header, lowercased, without the ones that
    clearing it changes (`max-age`, `expires`)."""
    attributes = {a.strip().lower() for a in set_cookie.split(";")[1:]}
    return {a for a in attributes if not a.startswith(("max-age", "expires"))}


@pytest.mark.parametrize("cli", [False, True])
@pytest.mark.parametrize("case", sorted(_REFUSAL_CASES))
async def test_handoff_refusal_clears_the_cookie_only_when_it_can_never_pass(
    auth_client, case, cli
):
    """A stale, forged (or malformed) or future-dated cookie is cleared with the
    attributes /auth/login set it with; a refusal over the return address's `n`
    leaves the cookie as it is."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME

    cookie_kwargs, change, nonce, refusal = _REFUSAL_CASES[case]
    cookie = _make_login_cookie(cli=cli, port=14666 if cli else None, **cookie_kwargs)
    if change is not None:
        cookie = change(cookie)
    resp = await auth_client.get(
        _handoff_url("not-read", nonce=nonce),
        cookies=_cookie_jar(cookie),
        follow_redirects=False,
    )
    assert resp.status_code == 401
    set_cookie = resp.headers.get("set-cookie")
    if refusal not in _REFUSALS_THAT_CLEAR_THE_COOKIE:
        assert set_cookie is None
        return
    assert set_cookie is not None
    assert set_cookie.startswith(f'{LOGIN_COOKIE_NAME}="";') or set_cookie.startswith(
        f"{LOGIN_COOKIE_NAME}=;"
    )
    assert "max-age=0" in set_cookie.lower()
    login = await auth_client.get(URL_AUTH_LOGIN, follow_redirects=False)
    assert _cookie_attributes(set_cookie) == _cookie_attributes(login.headers["set-cookie"])


@pytest.mark.parametrize("cli", [False, True])
@pytest.mark.parametrize("case", sorted(_REFUSAL_CASES))
async def test_handoff_refuses_before_reading_the_jwt_and_logs_which_check(
    auth_client, postgres_pool, jwks_harness, caplog, case, cli
):
    """Each refusal is decided before the JWT is read (the JWT's user is not
    provisioned), and its log line names the check that refused. The CLI branch
    answers the static 401 where the cookie's payload is trusted; the browser
    branch, and a cookie with no trusted payload, a page."""
    from qiita_control_plane.main import app

    cookie_kwargs, change, nonce, refusal = _REFUSAL_CASES[case]
    cookie = _make_login_cookie(cli=cli, port=14666 if cli else None, **cookie_kwargs)
    if change is not None:
        cookie = change(cookie)
    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    subject = f"refused-{case}-{int(cli)}-{time.time_ns()}"
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub=subject, email=f"{subject}@example.com")
        )
        with caplog.at_level("WARNING", logger="qiita_control_plane.routes.auth"):
            resp = await auth_client.get(
                _handoff_url(token, nonce=nonce),
                cookies=_cookie_jar(cookie),
                follow_redirects=False,
            )
        assert resp.status_code == 401
        if cli and case in _REFUSALS_WITH_A_TRUSTED_PAYLOAD:
            assert resp.json() == {"detail": "login session invalid or expired"}
        else:
            assert resp.headers["content-type"].startswith("text/html")
        provisioned = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            subject,
        )
        assert provisioned is None
        refusals = [r.getMessage() for r in caplog.records if "handoff refused" in r.getMessage()]
        assert len(refusals) == 1
        assert f"refusal={refusal} " in refusals[0]
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_refuses_a_cookie_with_an_older_sign_ins_nonce(
    auth_client, postgres_pool, jwks_harness, caplog
):
    """A return address remembered from an earlier sign-in, arriving beside the
    cookie of a later one, is refused as a mismatch."""
    from qiita_control_plane.main import app

    cookie, old_nonce = await _old_nonce_cookie(auth_client)
    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    subject = f"old-nonce-{time.time_ns()}"
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub=subject, email=f"{subject}@example.com")
        )
        with caplog.at_level("WARNING", logger="qiita_control_plane.routes.auth"):
            resp = await auth_client.get(
                _handoff_url(token, nonce=old_nonce),
                cookies=_cookie_jar(cookie),
                follow_redirects=False,
            )
        assert resp.status_code == 401
        assert any("refusal=mismatched_n " in r.getMessage() for r in caplog.records)
        provisioned = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            subject,
        )
        assert provisioned is None
    finally:
        app.state.oidc_verifier = saved_verifier


@pytest.mark.parametrize("nonce", [None, "some-old-n"])
async def test_handoff_without_a_login_cookie_redirects_and_mints_nothing(
    auth_client, postgres_pool, jwks_harness, nonce
):
    """With no login cookie, the handoff takes the no-cookie path whatever `n`
    the address carries: a 302 to /auth/login and no token."""
    from qiita_control_plane.main import app

    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    subject = f"no-cookie-{nonce}-{time.time_ns()}"
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub=subject, email=f"{subject}@example.com")
        )
        resp = await auth_client.get(_handoff_url(token, nonce=nonce), follow_redirects=False)
        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            subject,
        )
        _track(auth_client, pidx)
        assert resp.status_code == 302
        assert resp.headers["location"] == URL_AUTH_LOGIN
        n_tokens = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
        )
        assert n_tokens == 0
    finally:
        app.state.oidc_verifier = saved_verifier


async def test_handoff_ignores_a_login_cookie_without_the_host_prefix(
    auth_client, postgres_pool, jwks_harness
):
    """A valid cookie and matching `n` under the unprefixed name (one that a
    sibling host could set) is not read: the handoff takes the no-cookie path."""
    from qiita_control_plane.auth.handoff import LOGIN_COOKIE_NAME
    from qiita_control_plane.main import app

    unprefixed = LOGIN_COOKIE_NAME.removeprefix("__Host-")
    assert unprefixed != LOGIN_COOKIE_NAME
    saved_verifier = app.state.oidc_verifier
    app.state.oidc_verifier = _lr_verifier(jwks_harness)
    subject = f"unprefixed-{time.time_ns()}"
    try:
        token = jwks_harness.sign(
            _lr_claims(jwks_harness, sub=subject, email=f"{subject}@example.com")
        )
        resp = await auth_client.get(
            _handoff_url(token),
            cookies={unprefixed: _make_login_cookie()},
            follow_redirects=False,
        )
        pidx = await postgres_pool.fetchval(
            "SELECT principal_idx FROM qiita.user_identity WHERE issuer = $1 AND subject = $2",
            jwks_harness.issuer,
            subject,
        )
        _track(auth_client, pidx)
        assert resp.status_code == 302
        assert resp.headers["location"] == URL_AUTH_LOGIN
        n_tokens = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
        )
        assert n_tokens == 0
    finally:
        app.state.oidc_verifier = saved_verifier


# ---------------------------------------------------------------------------
# POST /auth/token/revoke-all?origin=
# ---------------------------------------------------------------------------


async def _seed_user_with_each_origin(postgres_pool, auth_client, email: str):
    """A user and a cli token carrying self:token to call with, plus one active
    and one earlier-revoked token of every origin, each on the kind of principal
    its mint sites give it to: `cli` and `browser` on the user, `service` on a
    fresh service account. Returns the user, the calling token and its idx, the
    active token_idxs keyed by origin, and their holders keyed by origin."""
    from qiita_control_plane.auth.token import mint_api_token

    pidx = await _seed_user(postgres_pool, email=email)
    _track(auth_client, pidx)
    service_account = await seed_service_principal(postgres_pool, prefix="svc", suffix=email)
    _track(auth_client, service_account)
    holder = {
        TokenOrigin.CLI: pidx,
        TokenOrigin.BROWSER: pidx,
        TokenOrigin.SERVICE: service_account,
    }
    caller, caller_idx = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="caller",
        scopes=[Scope.SELF_TOKEN],
        origin=TokenOrigin.CLI,
    )
    active = {}
    for origin in TokenOrigin:
        _, active[origin] = await mint_token_of_origin(
            postgres_pool,
            principal_idx=holder[origin],
            label=f"a-{origin}",
            scopes=[],
            origin=origin,
        )
        _, pre = await mint_token_of_origin(
            postgres_pool,
            principal_idx=holder[origin],
            label=f"p-{origin}",
            scopes=[],
            origin=origin,
        )
        await postgres_pool.execute(
            "UPDATE qiita.api_token SET revoked_at = now() WHERE token_idx = $1", pre
        )
    return pidx, caller, caller_idx, active, holder


async def _active_token_idxs(postgres_pool, pidx: int) -> set[int]:
    rows = await postgres_pool.fetch(
        "SELECT token_idx FROM qiita.api_token WHERE principal_idx = $1 AND revoked_at IS NULL",
        pidx,
    )
    return {r["token_idx"] for r in rows}


async def _active_token_idxs_by_holder(postgres_pool, holder) -> dict[int, set[int]]:
    return {pidx: await _active_token_idxs(postgres_pool, pidx) for pidx in set(holder.values())}


async def test_self_revoke_all_requires_origin(auth_client, postgres_pool):
    """Without `origin` the route refuses (422) and revokes nothing."""
    pidx, caller, caller_idx, active, holder = await _seed_user_with_each_origin(
        postgres_pool, auth_client, "self-revoke-noorigin@example.com"
    )
    before = await _active_token_idxs_by_holder(postgres_pool, holder)
    assert before[pidx] == {caller_idx, active[TokenOrigin.CLI], active[TokenOrigin.BROWSER]}
    resp = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_ALL, headers={"Authorization": f"Bearer {caller}"}
    )
    assert resp.status_code == 422
    assert await _active_token_idxs_by_holder(postgres_pool, holder) == before


async def test_self_revoke_all_browser_revokes_only_own_browser_tokens(auth_client, postgres_pool):
    """`origin=browser` revokes the caller's browser tokens, one token_revoke
    event each with the caller as actor, and leaves its cli tokens, another
    user's browser tokens and the service accounts' tokens active."""
    pidx, caller, caller_idx, active, holder = await _seed_user_with_each_origin(
        postgres_pool, auth_client, "self-revoke-browser@example.com"
    )
    _, _, _, _, other_holder = await _seed_user_with_each_origin(
        postgres_pool, auth_client, "self-revoke-bystander@example.com"
    )
    service_account = holder[TokenOrigin.SERVICE]
    other_before = await _active_token_idxs_by_holder(postgres_pool, other_holder)

    resp = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_ALL,
        params={"origin": TokenOrigin.BROWSER},
        headers={"Authorization": f"Bearer {caller}"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "revoked_token_idxs": [active[TokenOrigin.BROWSER]],
        "already_revoked_count": 1,
    }
    assert await _active_token_idxs(postgres_pool, pidx) == {caller_idx, active[TokenOrigin.CLI]}
    assert await _active_token_idxs(postgres_pool, service_account) == {active[TokenOrigin.SERVICE]}
    assert await _active_token_idxs_by_holder(postgres_pool, other_holder) == other_before
    rows = await postgres_pool.fetch(
        "SELECT detail, actor_principal_idx FROM qiita.auth_event"
        " WHERE event_type = $1 AND principal_idx = $2",
        AuthEventType.TOKEN_REVOKE,
        pidx,
    )
    assert [(_detail(r), r["actor_principal_idx"]) for r in rows] == [
        ({"token_idx": active[TokenOrigin.BROWSER], "reason": TokenRevokeReason.SELF_BULK}, pidx)
    ]


async def test_self_revoke_all_cli_revokes_the_calling_token_too(auth_client, postgres_pool):
    """`origin=cli` includes the cli token that sends the request; the next
    request with it is anonymous."""
    _, caller, caller_idx, active, _ = await _seed_user_with_each_origin(
        postgres_pool, auth_client, "self-revoke-cli@example.com"
    )
    resp = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_ALL,
        params={"origin": TokenOrigin.CLI},
        headers={"Authorization": f"Bearer {caller}"},
    )
    assert resp.status_code == 200, resp.text
    assert sorted(resp.json()["revoked_token_idxs"]) == sorted(
        [caller_idx, active[TokenOrigin.CLI]]
    )
    again = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_ALL,
        params={"origin": TokenOrigin.CLI},
        headers={"Authorization": f"Bearer {caller}"},
    )
    assert again.status_code == 401


async def test_self_revoke_all_requires_self_token_scope(auth_client, postgres_pool):
    from qiita_control_plane.auth.token import mint_api_token, mint_browser_token

    pidx = await _seed_user(postgres_pool, email="self-revoke-noscope@example.com")
    _track(auth_client, pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="no-self-token",
        scopes=[Scope.SELF_PROFILE],
        origin=TokenOrigin.CLI,
    )
    browser_idx = (
        await mint_browser_token(postgres_pool, principal_idx=pidx, label="b", scopes=[])
    ).token_idx
    resp = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_ALL,
        params={"origin": TokenOrigin.BROWSER},
        headers={"Authorization": f"Bearer {plaintext}"},
    )
    assert resp.status_code == 403
    assert browser_idx in await _active_token_idxs(postgres_pool, pidx)
    anon = await auth_client.post(URL_AUTH_TOKEN_REVOKE_ALL, params={"origin": TokenOrigin.BROWSER})
    assert anon.status_code == 401


async def test_revoke_current_refuses_a_jwt_caller_with_400(
    auth_client, postgres_pool, jwks_harness
):
    """A request authenticated by a JWT has no token row to revoke."""
    pidx = await _seed_user(
        postgres_pool,
        email="revoke-current-jwt@example.com",
        issuer=jwks_harness.issuer,
        subject="revoke-current-jwt",
    )
    _track(auth_client, pidx)
    jwt = jwks_harness.sign(
        _claims(jwks_harness, sub="revoke-current-jwt", email="revoke-current-jwt@example.com")
    )
    resp = await auth_client.post(
        URL_AUTH_TOKEN_REVOKE_CURRENT, headers={"Authorization": f"Bearer {jwt}"}
    )
    assert resp.status_code == 400, resp.text
    assert "not authenticated by an API token" in resp.json()["detail"]
    revokes = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.auth_event WHERE principal_idx = $1 AND event_type = $2",
        pidx,
        AuthEventType.TOKEN_REVOKE,
    )
    assert revokes == 0


@pytest.mark.parametrize("flow", ["pat", "browser", "cli"])
async def test_no_token_is_minted_for_an_account_deleted_meanwhile(
    auth_client, postgres_pool, jwks_harness, monkeypatch, flow
):
    from qiita_control_plane.main import app
    from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

    who = {"sub": f"deleted-{flow}", "email": f"deleted-{flow}@example.com"}
    pidx = await _seed_user(
        postgres_pool, email=who["email"], issuer=jwks_harness.issuer, subject=who["sub"]
    )
    _track(auth_client, pidx)

    def request():
        if flow == "pat":
            jwt = jwks_harness.sign(_claims(jwks_harness, **who))
            return auth_client.post(
                URL_AUTH_PAT, headers={"Authorization": f"Bearer {jwt}"}, json={"label": "l"}
            )
        monkeypatch.setattr(app.state, "oidc_verifier", _lr_verifier(jwks_harness))
        cookie = _make_login_cookie(cli=flow == "cli", port=14077 if flow == "cli" else None)
        return auth_client.get(
            _handoff_url(jwks_harness.sign(_lr_claims(jwks_harness, **who))),
            cookies=_cookie_jar(cookie),
            follow_redirects=False,
        )

    resp = await respond_during_principal_delete(postgres_pool, pidx, request)
    assert resp.status_code == 401, resp.text
    assert not await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
    )


_INACTIVE = {
    "retired": "retired = true, retired_at = now(), retired_by_idx = 1",
    "disabled": "disabled = true, disabled_at = now(), disabled_by_idx = 1",
}


@pytest.mark.parametrize("change", list(_INACTIVE))
@pytest.mark.parametrize("flow", ["browser", "cli"])
async def test_no_token_is_minted_for_an_account_disabled_or_retired_meanwhile(
    auth_client, postgres_pool, jwks_harness, monkeypatch, flow, change
):
    """The account changes after the handoff resolved it and before the mint."""
    from qiita_control_plane.main import app
    from qiita_control_plane.routes import auth as auth_routes

    who = {"sub": f"{change}-{flow}", "email": f"{change}-{flow}@example.com"}
    pidx = await _seed_user(
        postgres_pool, email=who["email"], issuer=jwks_harness.issuer, subject=who["sub"]
    )
    _track(auth_client, pidx)
    resolve = auth_routes.resolve_oidc

    async def resolve_then_change(*args, **kwargs):
        principal = await resolve(*args, **kwargs)
        await postgres_pool.execute(
            f"UPDATE qiita.principal SET {_INACTIVE[change]} WHERE idx = $1", pidx
        )
        return principal

    monkeypatch.setattr(auth_routes, "resolve_oidc", resolve_then_change)
    monkeypatch.setattr(app.state, "oidc_verifier", _lr_verifier(jwks_harness))
    cookie = _make_login_cookie(cli=flow == "cli", port=14077 if flow == "cli" else None)
    resp = await auth_client.get(
        _handoff_url(jwks_harness.sign(_lr_claims(jwks_harness, **who))),
        cookies=_cookie_jar(cookie),
        follow_redirects=False,
    )
    assert resp.status_code == 401, resp.text
    assert resp.json()["detail"] == MSG_PRINCIPAL_DISABLED_OR_RETIRED
    assert not await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.api_token WHERE principal_idx = $1", pidx
    )

"""Session-scoped fixtures that mint PATs against the test database.

`human_admin_session` provisions a system_admin human and returns a token
carrying the full admin scope ceiling. `regular_user_session` provisions a
non-admin user with a user-ceiling token (for negative-case tests).
`compute_worker_service_account` provisions a service-account principal,
mints a worker-scope token, and writes it to a tmp file path that mirrors
the production `/etc/qiita/orchestrator.token` location.

Each human fixture records an acceptance of the current terms of use, so the
API's terms gate lets its requests through; a test of the gate itself uses a
user without one.

`mint_browser_session` mints a browser session's token (origin `browser`, a CSRF
value, the 8-hour expiry) for a new user, with an accepted terms record unless
asked not to: what the sign-in handoff's browser branch mints, without AuthRocket.
A test sets `BrowserSessionFixture.token` as the session cookie and sends
`csrf_value` with its forms.

The principal rows persist across pytest sessions because qiita.auth_event
references them via FK and is append-only by design. Each fixture looks up
its principal by display_name / service-account name and only creates the
row when absent.
"""

from dataclasses import dataclass

import asyncpg
import pytest_asyncio
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole, TokenOrigin

# Scopes the `compute_worker_service_account` fixture grants. Module-level
# so a pure-unit test can assert this set is a subset of
# SERVICE_ACCOUNT_SCOPE_CEILING — production-deploys mint this SA through
# the admin route, which rejects any requested scope outside that ceiling,
# so a fixture that grants scopes the production admin path can't grant
# would be a silent test/prod divergence.
#
# REFERENCE_WRITE is deliberately ABSENT: reference creation is
# humans-only (see qiita_control_plane/routes/reference.py:71-72:
# "Humans only — service-kind principals can only mint features and
# register files into existing references"); the SA ceiling enforces that
# exclusion at admin-mint time, so granting it in the fixture would
# create an SA shape no production deploy can replicate.
COMPUTE_WORKER_FIXTURE_SCOPES: frozenset[Scope] = frozenset(
    {
        Scope.FEATURE_MINT,
        Scope.REFERENCE_REGISTER_FILES,
        Scope.REFERENCE_READ,
        Scope.TICKET_DOGET,
        Scope.SEQUENCE_RANGE_MINT,
        Scope.SEQUENCED_POOL_PREFLIGHT_READ,
        Scope.READ_MASKED_DOGET,
        # Block-read DoGet (raw + masked block selectors). The compute SA holds
        # it in production too — a block-scoped job mints its read stream with it.
        Scope.READ_DOGET,
    }
)


async def mint_token_of_origin(
    pool: asyncpg.Pool,
    *,
    principal_idx: int,
    label: str,
    scopes: list[str],
    origin: TokenOrigin,
) -> tuple[str, int]:
    """(plaintext, token_idx) of a new token of `origin`, through the mint that
    production uses for it: `mint_browser_token` for `browser`, `mint_api_token`
    for the others. For a test that mints one token of each origin."""
    from qiita_control_plane.auth.token import mint_api_token, mint_browser_token

    if origin is TokenOrigin.BROWSER:
        minted = await mint_browser_token(
            pool, principal_idx=principal_idx, label=label, scopes=scopes
        )
        return minted.plaintext, minted.token_idx
    return await mint_api_token(
        pool, principal_idx=principal_idx, label=label, scopes=scopes, origin=origin
    )


@dataclass(frozen=True)
class BrowserSessionFixture:
    principal_idx: int
    token: str
    token_idx: int
    csrf_value: str


async def mint_browser_session(
    pool: asyncpg.Pool,
    *,
    prefix: str = "browser-session",
    system_role: SystemRole = SystemRole.USER,
    accept_terms: bool = True,
    principal_idx: int | None = None,
) -> BrowserSessionFixture:
    """A browser session token for `principal_idx`, or for a new user with a complete
    profile (and, with `accept_terms`, an acceptance of the current terms). The
    caller tears a new user down (`db_teardown.teardown_principals`)."""
    from qiita_control_plane.auth.scopes import role_ceiling
    from qiita_control_plane.auth.token import mint_browser_token
    from qiita_control_plane.testing.db_seeds import seed_user_principal

    if principal_idx is None:
        principal_idx = await seed_user_principal(
            pool,
            prefix=prefix,
            suffix="user",
            system_role=system_role,
            accept_terms=accept_terms,
        )
        # `GET /user/me`, which every signed-in page reads, answers an email
        # address its model accepts; the seed's `test.local` is a reserved name.
        await pool.execute(
            "UPDATE qiita.user SET email = $2 WHERE principal_idx = $1",
            principal_idx,
            f"{prefix}-{principal_idx}@example.com",
        )
    minted = await mint_browser_token(
        pool,
        principal_idx=principal_idx,
        label="browser login",
        scopes=sorted(role_ceiling(system_role)),
    )
    return BrowserSessionFixture(
        principal_idx=principal_idx,
        token=minted.plaintext,
        token_idx=minted.token_idx,
        csrf_value=minted.csrf_value,
    )


@pytest_asyncio.fixture(scope="session")
async def human_admin_session(postgres_pool):
    """A session-scoped system_admin human with a complete profile and a
    PAT carrying the full admin scope ceiling. Tests use this token to
    drive routes that require human + admin authority (POST /references,
    POST /admin/*, PATCH /users/me).
    """
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.testing.db_seeds import record_terms_acceptance

    display_name = "test-human-admin"
    # Look up an existing principal first; auth_events FK keeps rows around
    # across pytest sessions, so re-creation would fail.
    idx = await postgres_pool.fetchval(
        "SELECT idx FROM qiita.principal WHERE display_name = $1",
        display_name,
    )
    if idx is None:
        async with postgres_pool.acquire() as conn:
            async with conn.transaction():
                idx = await conn.fetchval(
                    "INSERT INTO qiita.principal"
                    "  (display_name, system_role, created_by_idx)"
                    " VALUES ($1, $2, $3) RETURNING idx",
                    display_name,
                    SystemRole.SYSTEM_ADMIN,
                    SYSTEM_PRINCIPAL_IDX,
                )
                await conn.execute(
                    "INSERT INTO qiita.user"
                    "  (principal_idx, email, affiliation, address, phone)"
                    " VALUES ($1, $2, 'UCSD', '9500 Gilman', '555-0001')",
                    idx,
                    f"{display_name}@example.com",
                )
    # Make sure existing rows have a complete profile (idempotent).
    await postgres_pool.execute(
        "UPDATE qiita.user SET affiliation = 'UCSD', address = '9500 Gilman',"
        " phone = '555-0001'"
        " WHERE principal_idx = $1",
        idx,
    )
    # Make sure principal isn't disabled / retired from a prior partial run.
    await postgres_pool.execute(
        "UPDATE qiita.principal SET"
        "  disabled = false, disabled_at = NULL, disabled_by_idx = NULL,"
        "  disable_reason = NULL"
        " WHERE idx = $1 AND retired = false",
        idx,
    )
    # Derive the token's scopes from the real system_admin ceiling rather
    # than hand-listing them — the docstring promises "the full admin scope
    # ceiling", and deriving makes that literally true so the fixture can
    # never drift from ROLE_IMPLIED_SCOPES (e.g. a newly-added admin scope
    # silently 403ing future admin-route tests). test_human_admin_fixture_
    # scopes_equal_ceiling locks the equality in.
    await record_terms_acceptance(postgres_pool, idx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=idx,
        label="session-admin",
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]),
        origin=TokenOrigin.CLI,
    )
    return {
        "principal_idx": idx,
        "token": plaintext,
        "email": f"{display_name}@example.com",
        "display_name": display_name,
    }


@pytest_asyncio.fixture(scope="session")
async def wet_lab_admin_session(postgres_pool):
    """A session-scoped wet_lab_admin human with a complete profile and a
    PAT carrying the wet_lab_admin scope ceiling. Used for tests that need
    a caller authorized to act on behalf of another user (e.g., importing
    a biosample where body.owner_idx names a different principal)."""
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.testing.db_seeds import record_terms_acceptance

    display_name = "test-wet-lab-admin"
    # Look up an existing principal first; auth_events FK keeps rows around
    # across pytest sessions, so re-creation would fail.
    idx = await postgres_pool.fetchval(
        "SELECT idx FROM qiita.principal WHERE display_name = $1",
        display_name,
    )
    if idx is None:
        async with postgres_pool.acquire() as conn:
            async with conn.transaction():
                idx = await conn.fetchval(
                    "INSERT INTO qiita.principal"
                    "  (display_name, system_role, created_by_idx)"
                    " VALUES ($1, $2, $3) RETURNING idx",
                    display_name,
                    SystemRole.WET_LAB_ADMIN,
                    SYSTEM_PRINCIPAL_IDX,
                )
                await conn.execute(
                    "INSERT INTO qiita.user"
                    "  (principal_idx, email, affiliation, address, phone)"
                    " VALUES ($1, $2, 'UCSD', '9500 Gilman', '555-0002')",
                    idx,
                    f"{display_name}@example.com",
                )
    # Make sure existing rows have a complete profile (idempotent).
    await postgres_pool.execute(
        "UPDATE qiita.user SET affiliation = 'UCSD', address = '9500 Gilman',"
        " phone = '555-0002'"
        " WHERE principal_idx = $1",
        idx,
    )
    # Make sure principal isn't disabled / retired from a prior partial run.
    await postgres_pool.execute(
        "UPDATE qiita.principal SET"
        "  disabled = false, disabled_at = NULL, disabled_by_idx = NULL,"
        "  disable_reason = NULL"
        " WHERE idx = $1 AND retired = false",
        idx,
    )
    await record_terms_acceptance(postgres_pool, idx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=idx,
        label="session-wet-lab-admin",
        # Derived from the real ceiling, same rationale as the two fixtures
        # above; the hand-listed form here was byte-identical to
        # ROLE_IMPLIED_SCOPES[WET_LAB_ADMIN] until ALIGNMENT_DOGET was added.
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]),
        origin=TokenOrigin.CLI,
    )
    return {
        "principal_idx": idx,
        "token": plaintext,
        "email": f"{display_name}@example.com",
        "display_name": display_name,
    }


@pytest_asyncio.fixture(scope="session")
async def regular_user_session(postgres_pool):
    """A session-scoped 'user'-role human with a complete profile and a
    PAT scoped to the user ceiling. Used for negative-case tests that
    need a non-admin caller (e.g., 403 on admin endpoints)."""
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.testing.db_seeds import record_terms_acceptance

    display_name = "test-regular-user"
    idx = await postgres_pool.fetchval(
        "SELECT idx FROM qiita.principal WHERE display_name = $1",
        display_name,
    )
    if idx is None:
        async with postgres_pool.acquire() as conn:
            async with conn.transaction():
                idx = await conn.fetchval(
                    "INSERT INTO qiita.principal"
                    "  (display_name, system_role, created_by_idx)"
                    " VALUES ($1, $2, $3) RETURNING idx",
                    display_name,
                    SystemRole.USER,
                    SYSTEM_PRINCIPAL_IDX,
                )
                await conn.execute(
                    "INSERT INTO qiita.user"
                    "  (principal_idx, email, affiliation, address, phone)"
                    " VALUES ($1, $2, 'UCSD', 'X', 'Y')",
                    idx,
                    f"{display_name}@example.com",
                )
    await record_terms_acceptance(postgres_pool, idx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=idx,
        label="session-user",
        # Derived from the real USER ceiling rather than hand-listed, for the
        # same reason the admin fixture above derives its own: a hand-listed
        # copy silently drifts, and the failure it produces is a 403 on a
        # brand-new route that looks like a bug in the route. It was
        # hand-listed and did exactly that when ALIGNMENT_DOGET was added.
        scopes=list(ROLE_IMPLIED_SCOPES[SystemRole.USER]),
        origin=TokenOrigin.CLI,
    )
    return {
        "principal_idx": idx,
        "token": plaintext,
        "email": f"{display_name}@example.com",
        "display_name": display_name,
    }


@pytest_asyncio.fixture(scope="session")
async def compute_worker_service_account(postgres_pool, tmp_path_factory):
    """Provision a service-account-kind principal with worker scopes and
    write its token to a tmp file. Reused by the orchestrator-auth tests;
    the file path is the canonical drop-in for the production
    `/etc/qiita/orchestrator.token` location.

    Idempotent across pytest sessions: if a previous run created the
    service_account row (auth_event FK keeps principals around), look it
    up by name instead of re-creating. Always mints a fresh token so each
    session starts with a known-good credential.

    Returns a dict with `principal_idx`, `token_path` (Path), `token` (str).
    """
    from qiita_control_plane.auth.token import mint_api_token

    SVC_NAME = "compute-worker-fixture"
    pidx = await postgres_pool.fetchval(
        "SELECT principal_idx FROM qiita.service_account WHERE name = $1",
        SVC_NAME,
    )
    if pidx is None:
        async with postgres_pool.acquire() as conn:
            async with conn.transaction():
                pidx = await conn.fetchval(
                    "INSERT INTO qiita.principal"
                    "  (display_name, system_role, created_by_idx)"
                    " VALUES ($1, $2, $3) RETURNING idx",
                    SVC_NAME,
                    SystemRole.USER,
                    SYSTEM_PRINCIPAL_IDX,
                )
                await conn.execute(
                    "INSERT INTO qiita.service_account"
                    "  (principal_idx, name, description)"
                    " VALUES ($1, $2, 'orchestrator service-account fixture')",
                    pidx,
                    SVC_NAME,
                )
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="orchestrator-fixture",
        scopes=list(COMPUTE_WORKER_FIXTURE_SCOPES),
        origin=TokenOrigin.SERVICE,
    )
    token_path = tmp_path_factory.mktemp("orchestrator-token") / "token"
    token_path.write_text(plaintext)
    token_path.chmod(0o400)
    return {"principal_idx": pidx, "token_path": token_path, "token": plaintext}

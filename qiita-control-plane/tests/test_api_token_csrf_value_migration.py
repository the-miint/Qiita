"""DB tests for the migration that adds `qiita.api_token.csrf_value`: a browser token
must carry one and no other token may, and the down half removes the column and
its check. Each test runs in a transaction it rolls back."""

import secrets

import asyncpg
import pytest
from qiita_common.auth_constants import TokenOrigin

from qiita_control_plane.testing.db_seeds import seed_user_principal
from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261226000000_api_token_csrf_value.sql"
_CHECK = "api_token_csrf_value_browser_only_check"


async def _insert(conn: asyncpg.Connection, principal_idx: int, origin: str, csrf: str | None):
    return await conn.fetchval(
        "INSERT INTO qiita.api_token (principal_idx, token_hash, label, origin, csrf_value)"
        " VALUES ($1, $2, 'csrf', $3, $4) RETURNING token_idx",
        principal_idx,
        secrets.token_bytes(32),
        origin,
        csrf,
    )


@pytest.mark.parametrize(
    ("origin", "with_csrf", "allowed"),
    [
        (TokenOrigin.BROWSER, True, True),
        (TokenOrigin.BROWSER, False, False),
        (TokenOrigin.CLI, False, True),
        (TokenOrigin.CLI, True, False),
        (TokenOrigin.SERVICE, True, False),
    ],
)
async def test_only_a_browser_token_carries_a_csrf_value(postgres_pool, origin, with_csrf, allowed):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await seed_user_principal(conn, prefix="csrf-mig", suffix="u")
            csrf = secrets.token_urlsafe(32) if with_csrf else None
            if allowed:
                assert await _insert(conn, pidx, origin, csrf) is not None
            else:
                with pytest.raises(asyncpg.CheckViolationError) as excinfo:
                    await _insert(conn, pidx, origin, csrf)
                assert excinfo.value.constraint_name == _CHECK
        finally:
            await tr.rollback()


async def test_down_drops_the_column_and_up_restores_the_check(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            # Browser tokens other tests committed would have no value after the down
            # half, which the up half's check refuses. No code before this migration mints one.
            await conn.execute("DELETE FROM qiita.api_token WHERE origin = $1", TokenOrigin.BROWSER)
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            column_after_down = await conn.fetchval(
                "SELECT count(*) FROM information_schema.columns"
                " WHERE table_schema = 'qiita' AND table_name = 'api_token'"
                " AND column_name = 'csrf_value'"
            )
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            check_after_up = await conn.fetchval(
                "SELECT count(*) FROM pg_constraint WHERE conname = $1", _CHECK
            )
        finally:
            await tr.rollback()
    assert (column_after_down, check_after_up) == (0, 1)

"""DB tests for the migration that adds `qiita.api_token.origin`: its backfill,
the insert trigger that fills a missing origin, and the NOT NULL and CHECK on it.

The up- and down-SQL are read from the file, so the tests track the real
migration rather than a copy. The session database already has the migration
applied; the backfill tests run the down half, seed tokens without an origin,
run the up half, and roll the whole transaction back.
"""

import re
import secrets

import asyncpg
import pytest
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, SystemRole, TokenOrigin

from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261223000000_api_token_origin.sql"


async def _principal(conn: asyncpg.Connection, subtype: str | None) -> int:
    """A principal with a `user` or `service_account` row, or with neither."""
    name = f"origin-mig-{secrets.token_hex(4)}"
    pidx = await conn.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        name,
        SystemRole.USER,
        SYSTEM_PRINCIPAL_IDX,
    )
    if subtype == "user":
        await conn.execute(
            "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
            pidx,
            f"{name}@test.local",
        )
    elif subtype == "service_account":
        await conn.execute(
            "INSERT INTO qiita.service_account (principal_idx, name) VALUES ($1, $2)", pidx, name
        )
    return pidx


async def _token(conn: asyncpg.Connection, principal_idx: int, label: str) -> int:
    """A token row as code without the column inserts it: no origin."""
    return await conn.fetchval(
        "INSERT INTO qiita.api_token (principal_idx, token_hash, label)"
        " VALUES ($1, $2, $3) RETURNING token_idx",
        principal_idx,
        secrets.token_bytes(32),
        label,
    )


async def _drop_tokens_of_bare_principals(conn: asyncpg.Connection) -> None:
    """Inside the caller's transaction, remove tokens other tests committed for
    principals with no subtype row, so only this test's rows decide whether the
    up half refuses."""
    await conn.execute(
        "DELETE FROM qiita.api_token t"
        " WHERE NOT EXISTS (SELECT 1 FROM qiita.user u WHERE u.principal_idx = t.principal_idx)"
        "   AND NOT EXISTS (SELECT 1 FROM qiita.service_account s"
        "                    WHERE s.principal_idx = t.principal_idx)"
    )


async def test_up_backfills_service_by_principal_kind_and_cli_for_every_user_token(
    postgres_pool,
):
    """A service account's token is `service` whatever its label; every token of
    a user is `cli`, the labels the deploy holds and one a caller chose alike."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _drop_tokens_of_bare_principals(conn)
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            user = await _principal(conn, "user")
            service = await _principal(conn, "service_account")
            expected = {
                await _token(conn, service, "initial"): TokenOrigin.SERVICE,
                await _token(conn, service, "browser login"): TokenOrigin.SERVICE,
                await _token(conn, user, "browser login"): TokenOrigin.CLI,
                await _token(conn, user, "qiita-admin login"): TokenOrigin.CLI,
                await _token(conn, user, "invitation accept"): TokenOrigin.CLI,
                await _token(conn, user, "my-laptop"): TokenOrigin.CLI,
            }
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            rows = await conn.fetch(
                "SELECT token_idx, origin FROM qiita.api_token WHERE token_idx = ANY($1::bigint[])",
                list(expected),
            )
            n_null = await conn.fetchval(
                "SELECT count(*) FROM qiita.api_token WHERE origin IS NULL"
            )
        finally:
            await tr.rollback()
    assert {r["token_idx"]: r["origin"] for r in rows} == expected
    assert n_null == 0


async def test_up_refuses_a_token_of_a_principal_that_is_neither_kind(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _drop_tokens_of_bare_principals(conn)
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            await _token(conn, await _principal(conn, "user"), "fine")
            orphan = await _principal(conn, None)
            await _token(conn, orphan, "orphan")
            with pytest.raises(asyncpg.RaiseError) as excinfo:
                await conn.execute(migrate_up(_MIGRATION.read_text()))
        finally:
            await tr.rollback()
    assert str(excinfo.value) == (
        f"principal {orphan} is neither a user nor a service account;"
        " cannot assign an api_token origin"
    )


async def _insert_token(conn: asyncpg.Connection, principal_idx: int, origin: str | None) -> str:
    """Insert a token naming `origin` (None leaves it NULL); return the stored origin."""
    return await conn.fetchval(
        "INSERT INTO qiita.api_token (principal_idx, token_hash, label, origin)"
        " VALUES ($1, $2, 'fill', $3) RETURNING origin",
        principal_idx,
        secrets.token_bytes(32),
        origin,
    )


@pytest.mark.parametrize(
    ("subtype", "expected"),
    [("user", TokenOrigin.CLI), ("service_account", TokenOrigin.SERVICE)],
)
async def test_insert_without_origin_gets_the_principal_kinds_origin(
    postgres_pool, subtype, expected
):
    """Code deployed before the column inserts no origin; the trigger fills it,
    by the same rule as the backfill. Omitting the column and passing NULL alike."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await _principal(conn, subtype)
            omitted = await conn.fetchval(
                "SELECT origin FROM qiita.api_token WHERE token_idx = $1",
                await _token(conn, pidx, "old code"),
            )
            passed_null = await _insert_token(conn, pidx, None)
        finally:
            await tr.rollback()
    assert (omitted, passed_null) == (expected, expected)


async def test_insert_without_origin_for_a_principal_of_neither_kind_fails(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await _principal(conn, None)
            with pytest.raises(asyncpg.RaiseError, match="neither a user nor a service account"):
                await _token(conn, pidx, "old code")
        finally:
            await tr.rollback()


async def test_insert_keeps_an_explicit_origin(postgres_pool):
    """The trigger fills only a missing origin: a user's `browser` token and a
    bare principal's `cli` token keep what the insert names."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            user_browser = await _insert_token(
                conn, await _principal(conn, "user"), TokenOrigin.BROWSER
            )
            bare_cli = await _insert_token(conn, await _principal(conn, None), TokenOrigin.CLI)
        finally:
            await tr.rollback()
    assert (user_browser, bare_cli) == (TokenOrigin.BROWSER, TokenOrigin.CLI)


async def test_origin_refuses_null(postgres_pool):
    """The column is NOT NULL: an insert's NULL is filled before the check, and an
    UPDATE to NULL is refused."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await _principal(conn, "user")
            token_idx = await _token(conn, pidx, "null")
            with pytest.raises(asyncpg.NotNullViolationError) as excinfo:
                await conn.execute(
                    "UPDATE qiita.api_token SET origin = NULL WHERE token_idx = $1", token_idx
                )
        finally:
            await tr.rollback()
    assert excinfo.value.column_name == "origin"


async def test_origin_check_admits_each_token_origin_and_refuses_another_value(postgres_pool):
    """`api_token_origin_check` lists exactly `TokenOrigin`'s values."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await _principal(conn, "user")
            stored = [await _insert_token(conn, pidx, origin) for origin in TokenOrigin]
            with pytest.raises(asyncpg.CheckViolationError) as excinfo:
                await _insert_token(conn, pidx, "pat")
        finally:
            await tr.rollback()
    assert stored == list(TokenOrigin)
    assert excinfo.value.constraint_name == "api_token_origin_check"


async def test_origin_check_lists_exactly_the_token_origins(postgres_pool):
    definition = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
        " WHERE conname = 'api_token_origin_check' AND conrelid = 'qiita.api_token'::regclass"
    )
    assert set(re.findall(r"'([a-z_]+)'", definition)) == {o.value for o in TokenOrigin}

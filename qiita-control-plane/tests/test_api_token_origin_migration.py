"""DB test for the migration that adds `qiita.api_token.origin` and backfills it.

The up- and down-SQL are read from the file, so the test tracks the real
migration rather than a copy. The session database already has the migration
applied; each test runs the down half, seeds tokens without an origin, runs the
up half, and rolls the whole transaction back.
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
            await _token(conn, await _principal(conn, None), "orphan")
            with pytest.raises(asyncpg.RaiseError, match="1 api_token row") as excinfo:
                await conn.execute(migrate_up(_MIGRATION.read_text()))
        finally:
            await tr.rollback()
    assert "neither a user nor a service account" in str(excinfo.value)


async def test_origin_check_admits_each_token_origin_and_refuses_another_value(postgres_pool):
    """`api_token_origin_check` lists exactly `TokenOrigin`'s values (and NULL,
    for rows inserted by code without the column)."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            pidx = await _principal(conn, "user")
            for origin in [*TokenOrigin, None]:
                await conn.execute(
                    "INSERT INTO qiita.api_token (principal_idx, token_hash, label, origin)"
                    " VALUES ($1, $2, 'check', $3)",
                    pidx,
                    secrets.token_bytes(32),
                    origin,
                )
            with pytest.raises(asyncpg.CheckViolationError) as excinfo:
                await conn.execute(
                    "INSERT INTO qiita.api_token (principal_idx, token_hash, label, origin)"
                    " VALUES ($1, $2, 'check', 'pat')",
                    pidx,
                    secrets.token_bytes(32),
                )
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == "api_token_origin_check"


async def test_origin_check_lists_exactly_the_token_origins(postgres_pool):
    definition = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
        " WHERE conname = 'api_token_origin_check' AND conrelid = 'qiita.api_token'::regclass"
    )
    assert set(re.findall(r"'([a-z_]+)'", definition)) == {o.value for o in TokenOrigin}

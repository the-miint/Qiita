"""DB test for the migration that adds cloacal swab, in vitro gut model, intestine
aspirate, intestine swab, stomach content and whole organism to the Qiita Sample
Type terminology.

Its up step inserts the six terms and moves the terminology's version from
2026-12-18 to 2026-12-26, refusing when the version is another one or a term
already exists; its down step removes the six and restores 2026-12-18.

The up- and down-SQL are read from the file, so the test tracks the real
migration rather than a copy. The session database already has the migration
applied; each test runs the halves in a transaction that it rolls back.
"""

import asyncpg
import pytest

from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261226000000_add_qiita_sample_type_gut_sampling_terms.sql"
_TERMS = {
    "cloacal_swab": "cloacal swab",
    "in_vitro_gut_model": "in vitro gut model",
    "intestine_aspirate": "intestine aspirate",
    "intestine_swab": "intestine swab",
    "stomach_content": "stomach content",
    "whole_organism": "whole organism",
}


async def _version(conn: asyncpg.Connection) -> str:
    return await conn.fetchval(
        "SELECT version FROM qiita.terminology WHERE name = 'Qiita Sample Type'"
    )


async def _terms(conn: asyncpg.Connection) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        "SELECT tt.term_id, tt.label FROM qiita.terminology_term tt"
        " JOIN qiita.terminology t ON t.idx = tt.terminology_idx"
        " WHERE t.name = 'Qiita Sample Type' AND tt.term_id = ANY($1::text[])",
        list(_TERMS),
    )
    # Sorted here, not by ORDER BY: the database collation skips '_', so it puts
    # intestine_aspirate before in_vitro_gut_model, unlike sorted() below.
    return sorted((r["term_id"], r["label"]) for r in rows)


async def test_down_removes_the_terms_and_up_adds_them_back(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            assert await _version(conn) == "2026-12-18"
            assert await _terms(conn) == []

            await conn.execute(migrate_up(_MIGRATION.read_text()))
            assert await _version(conn) == "2026-12-26"
            assert await _terms(conn) == sorted(_TERMS.items())
        finally:
            await tr.rollback()


async def test_up_refuses_a_terminology_at_another_version(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            await conn.execute(
                "UPDATE qiita.terminology SET version = '2026-12-01'"
                " WHERE name = 'Qiita Sample Type'"
            )
            with pytest.raises(asyncpg.RaiseError) as excinfo:
                await conn.execute(migrate_up(_MIGRATION.read_text()))
        finally:
            await tr.rollback()
    assert "is not at version 2026-12-18" in str(excinfo.value)


async def test_up_refuses_a_term_that_already_exists(postgres_pool):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_MIGRATION.read_text()))
            await conn.execute(
                "INSERT INTO qiita.terminology_term (terminology_idx, term_id, label)"
                " SELECT idx, 'cloacal_swab', 'cloacal swab' FROM qiita.terminology"
                " WHERE name = 'Qiita Sample Type'"
            )
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await conn.execute(migrate_up(_MIGRATION.read_text()))
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == "terminology_term_unique"

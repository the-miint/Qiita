"""DB tests for the migrations that add terms to the Qiita Sample Type terminology.

Each such migration's up step inserts its terms and moves the terminology's
version from one date to the next, refusing when the version is another one or a
term already exists; its down step removes its terms and restores the earlier
version. One row of ``_MIGRATIONS`` per migration.

The up- and down-SQL are read from the file, so the tests track the real
migration rather than a copy. The session database already has every migration
applied; each test runs the halves in a transaction that it rolls back.
"""

from dataclasses import dataclass

import asyncpg
import pytest

from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up

pytestmark = pytest.mark.db


@dataclass(frozen=True)
class _TermsMigration:
    filename: str
    terms: dict[str, str]  # term_id -> label
    from_version: str
    to_version: str


_MIGRATIONS = [
    _TermsMigration(
        "20261218000000_add_qiita_sample_type_hair_mouth_mucus_tears.sql",
        {"hair": "hair", "mouth": "mouth", "mucus": "mucus", "tears": "tears"},
        "2026-12-14",
        "2026-12-18",
    ),
    _TermsMigration(
        "20261226000000_add_qiita_sample_type_gut_sampling_terms.sql",
        {
            "cloacal_swab": "cloacal swab",
            "in_vitro_gut_model": "in vitro gut model",
            "intestine_aspirate": "intestine aspirate",
            "intestine_swab": "intestine swab",
            "stomach_content": "stomach content",
            "whole_organism": "whole organism",
        },
        "2026-12-18",
        "2026-12-26",
    ),
]

_by_file = pytest.mark.parametrize("m", _MIGRATIONS, ids=lambda m: m.filename.split("_", 1)[0])


async def _version(conn: asyncpg.Connection) -> str:
    return await conn.fetchval(
        "SELECT version FROM qiita.terminology WHERE name = 'Qiita Sample Type'"
    )


async def _terms(conn: asyncpg.Connection, term_ids: list[str]) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        "SELECT tt.term_id, tt.label FROM qiita.terminology_term tt"
        " JOIN qiita.terminology t ON t.idx = tt.terminology_idx"
        " WHERE t.name = 'Qiita Sample Type' AND tt.term_id = ANY($1::text[])",
        term_ids,
    )
    # Sorted here, not by ORDER BY: the database collation skips '_', so it puts
    # intestine_aspirate before in_vitro_gut_model, unlike sorted() below.
    return sorted((r["term_id"], r["label"]) for r in rows)


def _sql(m: _TermsMigration) -> str:
    return (MIGRATIONS_DIR / m.filename).read_text()


@_by_file
async def test_down_removes_the_terms_and_up_adds_them_back(postgres_pool, m):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_sql(m)))
            assert await _version(conn) == m.from_version
            assert await _terms(conn, list(m.terms)) == []

            await conn.execute(migrate_up(_sql(m)))
            assert await _version(conn) == m.to_version
            assert await _terms(conn, list(m.terms)) == sorted(m.terms.items())
        finally:
            await tr.rollback()


@_by_file
async def test_up_refuses_a_terminology_at_another_version(postgres_pool, m):
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_sql(m)))
            await conn.execute(
                "UPDATE qiita.terminology SET version = '2026-12-01'"
                " WHERE name = 'Qiita Sample Type'"
            )
            with pytest.raises(asyncpg.RaiseError) as excinfo:
                await conn.execute(migrate_up(_sql(m)))
        finally:
            await tr.rollback()
    assert f"is not at version {m.from_version}" in str(excinfo.value)


@_by_file
async def test_up_refuses_a_term_that_already_exists(postgres_pool, m):
    term_id, label = next(iter(m.terms.items()))
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(migrate_down(_sql(m)))
            await conn.execute(
                "INSERT INTO qiita.terminology_term (terminology_idx, term_id, label)"
                " SELECT idx, $1, $2 FROM qiita.terminology"
                " WHERE name = 'Qiita Sample Type'",
                term_id,
                label,
            )
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await conn.execute(migrate_up(_sql(m)))
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == "terminology_term_unique"

"""DB tests for the Qiita Sample Type terms migrations listed in ``_MIGRATIONS``.

Each one's up step inserts its terms and moves the terminology's
version from one date to the next, refusing when the version is another one or a
term already exists; its down step removes its terms and no others, restores the
earlier version, and refuses while a biosample holds one of its terms. One row of
``_MIGRATIONS`` per migration.

The up- and down-SQL are read from the file, so the tests track the real
migration rather than a copy. The session database already has every migration
applied; each test runs the halves in a transaction that it rolls back.
"""

from dataclasses import dataclass

import asyncpg
import pytest

from qiita_control_plane.testing.db_seeds import (
    seed_biosample,
    seed_biosample_sample_type,
    seed_biosample_to_study_link,
    seed_study,
    seed_user_principal,
)
from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up
from qiita_control_plane.testing.postgres import rolled_back

pytestmark = pytest.mark.db


@dataclass(frozen=True)
class _TermsMigration:
    filename: str
    terms: dict[str, str]  # term_id -> label
    from_version: str
    to_version: str


_MIGRATIONS = [
    _TermsMigration(
        "20261216000000_add_qiita_sample_type_terms.sql",
        {
            "air": "air",
            "air_filter": "air filter",
            "anaerobic_digester_content": "anaerobic digester content",
            "anal_swab": "anal swab",
            "animal_feed": "animal feed",
            "bacterial_isolate": "bacterial isolate",
            "biofilm": "biofilm",
            "bladder_mucosa": "bladder mucosa",
            "blood": "blood",
            "bone": "bone",
            "breast_milk": "breast milk",
            "breast_tissue": "breast tissue",
            "bronchoalveolar_lavage_fluid": "bronchoalveolar lavage fluid",
            "colon_content": "colon content",
            "colon_mucosa": "colon mucosa",
            "control_katharoseq": "control katharoseq",
            "control_mock_community": "control mock community",
            "dental_plaque": "dental plaque",
            "dust": "dust",
            "earwax": "earwax",
            "fermented_food": "fermented food",
            "fingernail": "fingernail",
            "food": "food",
            "fresh_water": "fresh water",
            "fruit": "fruit",
            "leaf": "leaf",
            "lung_tissue": "lung tissue",
            "marine_sediment": "marine sediment",
            "meconium": "meconium",
            "menstrual_fluid": "menstrual fluid",
            "mesenteric_fat": "mesenteric fat",
            "nasal_mucus": "nasal mucus",
            "oral_swab": "oral swab",
            "oropharynx_mucus": "oropharynx mucus",
            "rectal_swab": "rectal swab",
            "rhizome": "rhizome",
            "root": "root",
            "saliva": "saliva",
            "sediment": "sediment",
            "serum": "serum",
            "skin": "skin",
            "soil": "soil",
            "sputum": "sputum",
            "stem": "stem",
            "surface": "surface",
            "tissue": "tissue",
            "tumor": "tumor",
            "unknown": "unknown",
            "urine": "urine",
            "vaginal_mucus": "vaginal mucus",
            "vaginal_swab": "vaginal swab",
            "waste_water": "waste water",
            "whole_gut": "whole gut",
        },
        "2026-08-27",
        "2026-12-14",
    ),
    _TermsMigration(
        "20261218000000_add_qiita_sample_type_hair_mouth_mucus_tears.sql",
        {"hair": "hair", "mouth": "mouth", "mucus": "mucus", "tears": "tears"},
        "2026-12-14",
        "2026-12-18",
    ),
    _TermsMigration(
        "20261226000000_add_more_qiita_sample_type_terms.sql",
        {
            "cloacal_swab": "cloacal swab",
            "honey": "honey",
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


async def _all_terms(conn: asyncpg.Connection) -> dict[str, str]:
    """Every Qiita Sample Type term, term_id -> label."""
    rows = await conn.fetch(
        "SELECT tt.term_id, tt.label FROM qiita.terminology_term tt"
        " JOIN qiita.terminology t ON t.idx = tt.terminology_idx"
        " WHERE t.name = 'Qiita Sample Type'"
    )
    return {r["term_id"]: r["label"] for r in rows}


def _sql(m: _TermsMigration) -> str:
    return (MIGRATIONS_DIR / m.filename).read_text()


@_by_file
async def test_down_removes_the_terms_and_up_adds_them_back(postgres_pool, m):
    async with rolled_back(postgres_pool) as conn:
        before = await _all_terms(conn)

        await conn.execute(migrate_down(_sql(m)))
        assert await _version(conn) == m.from_version
        assert (await _all_terms(conn)).keys() == before.keys() - set(m.terms)

        await conn.execute(migrate_up(_sql(m)))
        assert await _version(conn) == m.to_version
        after = await _all_terms(conn)
        assert after == before
        assert {t: after.get(t) for t in m.terms} == m.terms


@_by_file
async def test_down_refuses_while_a_biosample_holds_a_term(postgres_pool, m):
    term_id = next(iter(m.terms))
    async with rolled_back(postgres_pool) as conn:
        caller_idx = await seed_user_principal(conn, prefix="terms", suffix="down")
        study_idx = await seed_study(conn, owner_idx=caller_idx, title="terms migration down")
        biosample_idx = await seed_biosample(conn, owner_idx=caller_idx, created_by_idx=caller_idx)
        await seed_biosample_to_study_link(
            conn, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=caller_idx
        )
        await seed_biosample_sample_type(
            conn,
            biosample_idx=biosample_idx,
            study_idx=study_idx,
            created_by_idx=caller_idx,
            term_id=term_id,
        )
        with pytest.raises(asyncpg.ForeignKeyViolationError) as excinfo:
            await conn.execute(migrate_down(_sql(m)))
    assert excinfo.value.constraint_name == "biosample_metadata_value_terminology_term_idx_fkey"


@_by_file
async def test_up_refuses_a_terminology_at_another_version(postgres_pool, m):
    async with rolled_back(postgres_pool) as conn:
        await conn.execute(migrate_down(_sql(m)))
        await conn.execute(
            "UPDATE qiita.terminology SET version = '2026-12-01' WHERE name = 'Qiita Sample Type'"
        )
        with pytest.raises(asyncpg.RaiseError) as excinfo:
            await conn.execute(migrate_up(_sql(m)))
    assert f"is not at version {m.from_version}" in str(excinfo.value)


@_by_file
async def test_up_refuses_a_term_that_already_exists(postgres_pool, m):
    term_id, label = next(iter(m.terms.items()))
    async with rolled_back(postgres_pool) as conn:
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
    assert excinfo.value.constraint_name == "terminology_term_unique"

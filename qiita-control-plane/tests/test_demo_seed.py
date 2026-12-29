"""`testing.demo_seed.seed_demo` against a database migrated by every migration in
`db/migrations/`, so a migration that breaks the seed `make demo` and the browser
tier run on fails this tier too."""

import os

import asyncpg
import pytest
from qiita_common.models import Tier

from qiita_control_plane.testing.demo_seed import (
    _TICKET_CASES,
    DEMO_ROLES,
    PUBLIC_STUDY_COUNT,
    seed_demo,
)
from qiita_control_plane.testing.local_stack import database_url, fresh_database

pytestmark = pytest.mark.db


@pytest.fixture
async def demo_seed_pool(migrations_dir):
    """A pool on a database of this test's own (one per xdist worker), freshly
    created and migrated; dropped afterwards."""
    name = f"qiita_demo_seed_{os.environ.get('PYTEST_XDIST_WORKER', 'main')}"
    url = await fresh_database(name, migrations_dir)
    pool = await asyncpg.create_pool(url, min_size=1, max_size=2)
    try:
        yield pool
    finally:
        await pool.close()
        admin = await asyncpg.connect(database_url("postgres"))
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            await admin.close()


async def test_the_demo_seed_fills_a_freshly_migrated_database(demo_seed_pool):
    seed = await seed_demo(demo_seed_pool)
    assert set(seed.users) == {*DEMO_ROLES, "other", "no_terms"}
    async with demo_seed_pool.acquire() as conn:
        states = dict(
            await conn.fetch(
                "SELECT work_ticket_idx, state::text FROM qiita.work_ticket"
                " WHERE work_ticket_idx = ANY($1::bigint[])",
                list(seed.tickets.values()),
            )
        )
        dismissed = await conn.fetchval(
            "SELECT count(*) FROM qiita.work_ticket_dismissal WHERE work_ticket_idx = $1",
            seed.tickets["failed_retriable_dismissed"],
        )
        public = await conn.fetchval(
            "SELECT count(*) FROM qiita.study WHERE default_tier = $1::qiita.tier", Tier.PUBLIC
        )
    assert {name: states[idx] for name, idx in seed.tickets.items()} == {
        name: case["state"].value for name, case in _TICKET_CASES.items()
    }
    assert dismissed == 1
    assert public == PUBLIC_STUDY_COUNT

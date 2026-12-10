"""DB test for the migration that lets the runs of one ENA experiment share its
accession.

The migration (db/migrations/20261215000000_sequenced_sample_ena_experiment_shared_by_runs.sql)
replaces UNIQUE (ena_experiment_accession) on qiita.sequenced_sample with a
claim per accession in qiita.ena_experiment, kept by triggers, that lets the
accession repeat only within one biosample. Its down step restores UNIQUE, so it
must refuse, naming the accessions, while two sequenced_samples share one.

The up- and down-SQL are read from the file, so the test tracks the real
migration rather than a copy. The session database already has the migration
applied; each test runs the halves in a transaction that it rolls back.
"""

import secrets

import asyncpg
import pytest
import pytest_asyncio

from qiita_control_plane.testing.db_seeds import (
    seed_biosample,
    seed_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
)
from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up
from qiita_control_plane.testing.unique_names import unique_accession

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261215000000_sequenced_sample_ena_experiment_shared_by_runs.sql"
_UNIQUE = "sequenced_sample_ena_experiment_accession_unique"
_ONE_BIOSAMPLE = "sequenced_sample_ena_experiment_accession_one_biosample"


@pytest_asyncio.fixture
async def mig(postgres_pool):
    """A pool holding two sequenced_samples of one biosample (two lanes of one
    library) and one of another biosample, none with an experiment accession."""
    suffix = secrets.token_hex(4)
    owner = await seed_user_principal(postgres_pool, prefix="enaexp", suffix=suffix)
    biosample_idxs = [
        await seed_biosample(postgres_pool, owner_idx=owner, created_by_idx=owner) for _ in range(2)
    ]
    prep_sample_idxs: list[int] = []
    sequenced_sample_idxs: list[int] = []
    run_idx = pool_idx = None
    for biosample_idx in (biosample_idxs[0], biosample_idxs[0], biosample_idxs[1]):
        prep_sample_idx = await seed_sequenced_prep_sample(
            postgres_pool, biosample_idx=biosample_idx, owner_idx=owner
        )
        prep_sample_idxs.append(prep_sample_idx)
        run_idx, pool_idx, sequenced_sample_idx = await seed_sequenced_sample_subtype(
            postgres_pool,
            prep_sample_idx=prep_sample_idx,
            owner_idx=owner,
            sequenced_pool_item_id=f"enaexp-{secrets.token_hex(4)}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
        sequenced_sample_idxs.append(sequenced_sample_idx)
    yield {
        "pool": postgres_pool,
        "lane_1": sequenced_sample_idxs[0],
        "lane_2": sequenced_sample_idxs[1],
        "other_biosample": sequenced_sample_idxs[2],
        "lanes_biosample_idx": biosample_idxs[0],
        "other_biosample_idx": biosample_idxs[1],
    }
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=biosample_idxs,
        prep_sample_idxs=prep_sample_idxs,
    )
    await delete_idxs(postgres_pool, "sequenced_pool", [pool_idx])
    await delete_idxs(postgres_pool, "sequencing_run", [run_idx])
    await delete_principal(postgres_pool, [owner])


async def _set_experiment(
    conn: asyncpg.Connection, sequenced_sample_idx: int, accession: str | None
):
    await conn.execute(
        "UPDATE qiita.sequenced_sample SET ena_experiment_accession = $2 WHERE idx = $1",
        sequenced_sample_idx,
        accession,
    )


async def _claimed_biosample(executor, accession: str) -> int | None:
    return await executor.fetchval(
        "SELECT biosample_idx FROM qiita.ena_experiment WHERE ena_experiment_accession = $1",
        accession,
    )


async def _clear_other_shared_accessions(conn: asyncpg.Connection) -> None:
    """Inside the caller's transaction, clear any accession other tests left
    shared, so only this test's rows decide whether the down step may run."""
    await conn.execute(
        "UPDATE qiita.sequenced_sample SET ena_experiment_accession = NULL"
        " WHERE ena_experiment_accession IN ("
        "   SELECT ena_experiment_accession FROM qiita.sequenced_sample"
        "   WHERE ena_experiment_accession IS NOT NULL"
        "   GROUP BY ena_experiment_accession HAVING count(*) > 1)"
    )


async def _constraint_exists(conn: asyncpg.Connection, name: str) -> bool:
    return await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_constraint"
        " WHERE conname = $1 AND conrelid = 'qiita.sequenced_sample'::regclass)",
        name,
    )


async def _trigger_exists(conn: asyncpg.Connection, name: str) -> bool:
    return await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_trigger"
        " WHERE tgname = $1 AND tgrelid = 'qiita.sequenced_sample'::regclass)",
        name,
    )


async def test_runs_of_one_biosample_share_an_accession_and_another_biosample_is_refused(mig):
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _set_experiment(conn, mig["lane_1"], accession)
            await _set_experiment(conn, mig["lane_2"], accession)
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await _set_experiment(conn, mig["other_biosample"], accession)
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == _ONE_BIOSAMPLE
    assert accession in str(excinfo.value)


async def test_down_refuses_while_runs_share_an_accession_and_names_it(mig):
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _set_experiment(conn, mig["lane_1"], accession)
            await _set_experiment(conn, mig["lane_2"], accession)
            with pytest.raises(asyncpg.PostgresError) as excinfo:
                await conn.execute(migrate_down(_MIGRATION.read_text()))
        finally:
            await tr.rollback()
    assert "cannot restore UNIQUE" in str(excinfo.value)
    assert accession in str(excinfo.value)


async def test_down_restores_unique_and_up_replaces_it_with_the_trigger(mig):
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _clear_other_shared_accessions(conn)
            await _set_experiment(conn, mig["lane_1"], accession)

            await conn.execute(migrate_down(_MIGRATION.read_text()))
            assert await _constraint_exists(conn, _UNIQUE)
            assert not await _trigger_exists(conn, _ONE_BIOSAMPLE)

            await conn.execute(migrate_up(_MIGRATION.read_text()))
            assert not await _constraint_exists(conn, _UNIQUE)
            assert await _trigger_exists(conn, _ONE_BIOSAMPLE)
            await _set_experiment(conn, mig["lane_2"], accession)
            # The up step claimed the accession lane_1 already held for its
            # biosample, so the rule binds rows written before the migration too.
            assert await _claimed_biosample(conn, accession) == mig["lanes_biosample_idx"]
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await _set_experiment(conn, mig["other_biosample"], accession)
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == _ONE_BIOSAMPLE


async def test_the_last_holder_clearing_an_accession_frees_it_for_another_biosample(mig):
    """The rule is about the sequenced_samples holding an accession now: once none
    does, a corrected or retracted accession may go to another biosample."""
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _set_experiment(conn, mig["lane_1"], accession)
            await _set_experiment(conn, mig["lane_2"], accession)
            await _set_experiment(conn, mig["lane_1"], None)
            # lane_2 still holds it, so the claim stays with the lanes' biosample.
            assert await _claimed_biosample(conn, accession) == mig["lanes_biosample_idx"]
            await conn.execute("DELETE FROM qiita.sequenced_sample WHERE idx = $1", mig["lane_2"])
            assert await _claimed_biosample(conn, accession) is None
            await _set_experiment(conn, mig["other_biosample"], accession)
            assert await _claimed_biosample(conn, accession) == mig["other_biosample_idx"]
        finally:
            await tr.rollback()


async def test_lock_table_use_does_not_grow_with_the_accessions_a_transaction_sets(mig):
    """An ENA import registers a whole study in one transaction. Postgres's lock
    table is fixed in size and shared by every session, so a lock held per
    accession until commit would run it out on a large study, failing that import's
    later runs and other sessions' ordinary locks. Setting more accessions in one
    transaction must not hold more locks."""
    own_locks = "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid()"
    own_advisory_locks = own_locks + " AND locktype = 'advisory'"
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _set_experiment(conn, mig["lane_1"], unique_accession("SRX"))
            after_one = await conn.fetchval(own_locks)
            await _set_experiment(conn, mig["lane_2"], unique_accession("SRX"))
            await _set_experiment(conn, mig["other_biosample"], unique_accession("SRX"))
            after_three = await conn.fetchval(own_locks)
            advisory = await conn.fetchval(own_advisory_locks)
        finally:
            await tr.rollback()
    assert after_three == after_one
    assert advisory == 0

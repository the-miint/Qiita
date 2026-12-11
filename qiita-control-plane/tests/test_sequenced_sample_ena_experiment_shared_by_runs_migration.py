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

import asyncio
import contextlib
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
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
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
        "lane_1_prep_sample": prep_sample_idxs[0],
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


async def _clear_experiments(pool: asyncpg.Pool, *sequenced_sample_idxs: int) -> None:
    """Commit NULL over the accessions a test committed, releasing their claims."""
    await pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_experiment_accession = NULL"
        " WHERE idx = ANY($1::bigint[])",
        list(sequenced_sample_idxs),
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


async def test_a_writer_of_another_biosample_waits_for_the_first_claim_and_is_refused(mig):
    """Two transactions giving one new accession to two biosamples each find no
    holder in their own snapshot. The claim's primary key makes the second wait for
    the first, then refuses it once the first commits; without that, both would
    commit and the accession would name two samples."""
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as first, mig["pool"].acquire() as second:
        task, committed = None, False
        first_tr = first.transaction()
        await first_tr.start()
        try:
            await _set_experiment(first, mig["lane_1"], accession)
            task = asyncio.create_task(_set_experiment(second, mig["other_biosample"], accession))
            await asyncio.wait_for(until_blocked_by(mig["pool"], first, task), timeout=10)
            assert not task.done()
            await first_tr.commit()
            committed = True
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await first_tr.rollback()
            await _clear_experiments(mig["pool"], mig["lane_1"], mig["other_biosample"])
    assert excinfo.value.constraint_name == _ONE_BIOSAMPLE


async def test_releasing_the_last_holder_waits_for_a_new_holder_and_keeps_the_claim(mig):
    """lane_1 holds the accession and a transaction gives it to lane_2 too, uncommitted,
    while another clears lane_1. The clearing one must wait and then see lane_2 as a
    holder; if it dropped the claim, lane_2 would hold an unclaimed accession and
    another biosample could take it."""
    accession = unique_accession("SRX")
    await _set_experiment(mig["pool"], mig["lane_1"], accession)
    async with mig["pool"].acquire() as adder, mig["pool"].acquire() as clearer:
        task, committed = None, False
        adder_tr = adder.transaction()
        await adder_tr.start()
        try:
            await _set_experiment(adder, mig["lane_2"], accession)
            task = asyncio.create_task(_set_experiment(clearer, mig["lane_1"], None))
            await asyncio.wait_for(until_blocked_by(mig["pool"], adder, task), timeout=10)
            assert not task.done()
            await adder_tr.commit()
            committed = True
            await asyncio.wait_for(task, timeout=10)

            assert await _claimed_biosample(mig["pool"], accession) == mig["lanes_biosample_idx"]
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await _set_experiment(mig["pool"], mig["other_biosample"], accession)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await adder_tr.rollback()
            await _clear_experiments(mig["pool"], mig["lane_1"], mig["lane_2"])
    assert excinfo.value.constraint_name == _ONE_BIOSAMPLE


async def _until_waiting(pool: asyncpg.Pool, conn: asyncpg.Connection) -> asyncpg.Record:
    """Return the lock `conn` waits for, once it waits for one."""
    while True:
        waited = await pool.fetchrow(
            "SELECT locktype, relation = 'qiita.ena_experiment'::regclass AS on_claims"
            " FROM pg_locks WHERE pid = $1 AND NOT granted",
            conn.get_server_pid(),
        )
        if waited is not None:
            return waited
        await asyncio.sleep(0.01)


async def test_a_claim_released_after_the_writers_insert_lost_is_taken_by_the_writer(mig):
    """A writer finds no claim, then loses its INSERT to another biosample's claim,
    which is released before the writer reads it back. The writer must claim the
    accession itself; if it stopped at the empty read, it would commit holding the
    accession with no claim, and the first biosample could take it again.

    Four sessions force that order. The claimer's uncommitted claim hides it from
    the writer's first read. A SHARE lock on qiita.ena_experiment, queued behind
    the claimer, holds the writer's INSERT until the claim has committed and the
    releaser has locked it. The writer's read back then waits on the releaser, and
    finds the claim gone."""
    accession = unique_accession("SRX")
    pool = mig["pool"]
    async with (
        pool.acquire() as claimer,
        pool.acquire() as gate,
        pool.acquire() as writer,
        pool.acquire() as releaser,
    ):
        gate_task = write = None
        claimer_tr, gate_tr, releaser_tr = (
            claimer.transaction(),
            gate.transaction(),
            releaser.transaction(),
        )
        try:
            await claimer_tr.start()
            await _set_experiment(claimer, mig["lane_1"], accession)

            await gate_tr.start()
            gate_task = asyncio.create_task(
                gate.execute("LOCK TABLE qiita.ena_experiment IN SHARE MODE")
            )
            await asyncio.wait_for(until_blocked_by(pool, claimer, gate_task), timeout=10)

            write = asyncio.create_task(_set_experiment(writer, mig["other_biosample"], accession))
            waited = await asyncio.wait_for(_until_waiting(pool, writer), timeout=10)
            assert (waited["locktype"], waited["on_claims"]) == ("relation", True)

            await claimer_tr.commit()
            await asyncio.wait_for(gate_task, timeout=10)
            assert not write.done()

            await releaser_tr.start()
            await releaser.execute(
                "SELECT 1 FROM qiita.ena_experiment WHERE ena_experiment_accession = $1 FOR UPDATE",
                accession,
            )
            await gate_tr.rollback()
            await asyncio.wait_for(until_blocked_by(pool, releaser, write), timeout=10)
            assert not write.done()

            await _set_experiment(releaser, mig["lane_1"], None)
            await releaser_tr.commit()
            await asyncio.wait_for(write, timeout=10)

            assert await _claimed_biosample(pool, accession) == mig["other_biosample_idx"]
            with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
                await _set_experiment(pool, mig["lane_2"], accession)
        finally:
            await cancel_unfinished(gate_task, write)
            for tr in (claimer_tr, gate_tr, releaser_tr):
                # Raises on a transaction already ended or never started.
                with contextlib.suppress(asyncpg.InterfaceError):
                    await tr.rollback()
            await _clear_experiments(pool, mig["lane_1"], mig["lane_2"], mig["other_biosample"])
    assert excinfo.value.constraint_name == _ONE_BIOSAMPLE


async def test_a_prep_sample_holding_an_experiment_accession_cannot_change_biosample(mig):
    """The claim names the biosample its holders are of. Moving a holder's
    prep_sample to another biosample would leave the accession under a sample the
    claim does not name, so the move is refused; with no accession held it is not
    this rule's business."""
    move = "UPDATE qiita.prep_sample SET biosample_idx = $2 WHERE idx = $1"
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(move, mig["lane_1_prep_sample"], mig["other_biosample_idx"])
            await conn.execute(move, mig["lane_1_prep_sample"], mig["lanes_biosample_idx"])
            await _set_experiment(conn, mig["lane_1"], accession)
            with pytest.raises(asyncpg.CheckViolationError) as excinfo:
                await conn.execute(move, mig["lane_1_prep_sample"], mig["other_biosample_idx"])
        finally:
            await tr.rollback()
    assert excinfo.value.constraint_name == "prep_sample_biosample_held_by_ena_experiment"
    assert accession in str(excinfo.value)


async def test_a_move_of_the_prep_sample_waits_for_an_uncommitted_claim_and_is_refused(mig):
    """A claim not yet committed is invisible to a move in another transaction, and
    setting the accession does not touch the foreign key, so nothing else locks the
    prep_sample. The claim holds it FOR SHARE: the move must wait, then see the
    committed accession and be refused; otherwise both commit and the claim names a
    biosample its holder has left."""
    move = "UPDATE qiita.prep_sample SET biosample_idx = $2 WHERE idx = $1"
    accession = unique_accession("SRX")
    async with mig["pool"].acquire() as claimer, mig["pool"].acquire() as mover:
        task, committed = None, False
        claimer_tr = claimer.transaction()
        await claimer_tr.start()
        try:
            await _set_experiment(claimer, mig["lane_1"], accession)
            task = asyncio.create_task(
                mover.execute(move, mig["lane_1_prep_sample"], mig["other_biosample_idx"])
            )
            await asyncio.wait_for(until_blocked_by(mig["pool"], claimer, task), timeout=10)
            assert not task.done()
            await claimer_tr.commit()
            committed = True
            with pytest.raises(asyncpg.CheckViolationError) as excinfo:
                await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_unfinished(task)
            if not committed:
                await claimer_tr.rollback()
            await _clear_experiments(mig["pool"], mig["lane_1"])
    assert excinfo.value.constraint_name == "prep_sample_biosample_held_by_ena_experiment"
    assert accession in str(excinfo.value)

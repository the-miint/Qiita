"""DB test for the migration that deletes the studies failed ENA imports left empty.

Before a first import registered its study in the same transaction that created it,
an item that failed after the creation commit left the study behind with nothing in
it. The migration (db/migrations/20261130000000_delete_empty_ena_imported_studies.sql)
defines those studies once, as the view `qiita.empty_ena_imported_study`, and deletes
each one with every row hanging off it. A study is kept when anything was put in it,
when no import created it, or while an import of it is still running.

The up- and down-SQL are read from the file, so the test tracks the real migration
rather than a copy. Each test runs them in a transaction that it rolls back, after
clearing `study_created` on every other batch's items inside that transaction, so
studies that other tests leave behind are not deleted under them.
"""

import asyncio
import secrets

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.models.ena_import import BatchItemState

from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.ena_import_batch import (
    insert_ena_import_batch,
    insert_ena_import_batch_item,
)
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.study import (
    create_study,
    get_or_create_study_by_ena_accessions,
)
from qiita_control_plane.testing.db_seeds import (
    delete_action_if_created,
    seed_action_if_absent,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_local_study_field,
    seed_prep_sample_to_study_link,
    seed_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
)
from qiita_control_plane.testing.migrations import MIGRATIONS_DIR, migrate_down, migrate_up
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by
from qiita_control_plane.testing.unique_names import unique_ena_accession

pytestmark = pytest.mark.db

_MIGRATION = MIGRATIONS_DIR / "20261130000000_delete_empty_ena_imported_studies.sql"
_FAILURE_REASON = "study registered but no run mapped to a downloadable pool"
_TICKET_ACTION = ("empty-ena-study-migration-test", "1.0.0")
_EXPORTED_ENTITY_COMMENT = "SELECT obj_description('qiita.exported_entity'::regclass, 'pg_class')"


@pytest_asyncio.fixture
async def mig(postgres_pool):
    """A study an import created and left as a failed first import leaves it, and a
    native study with no biosamples or prep_samples.

    The import-created one is built the way such an import built it: the study with
    its QS handle and owner grant from `get_or_create_study_by_ena_accessions`, a
    library field of each kind from registration, and a failed item stamped
    `study_created`.
    """
    suffix = secrets.token_hex(4)
    pool = postgres_pool
    principal_idx = await seed_user_principal(pool, prefix="enaempty", suffix=suffix)
    async with pool.acquire() as conn, conn.transaction():
        created_row, created = await get_or_create_study_by_ena_accessions(
            conn,
            bioproject_accession=unique_ena_accession("PRJEB"),
            ena_study_accession=unique_ena_accession("ERP"),
            owner_idx=principal_idx,
            created_by_idx=principal_idx,
            title=f"enaempty created {suffix}",
        )
        assert created
        native_row = await create_study(
            conn,
            owner_idx=principal_idx,
            created_by_idx=principal_idx,
            title=f"enaempty native {suffix}",
        )
        batch_idx = await insert_ena_import_batch(conn, submitted_by_principal_idx=principal_idx)
        item_idx = await insert_ena_import_batch_item(
            conn, batch_idx=batch_idx, ena_study_accession=created_row["bioproject_accession"]
        )
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item"
            " SET study_idx = $2, study_created = true, state = $3, failure_reason = $4"
            " WHERE idx = $1",
            item_idx,
            created_row["idx"],
            BatchItemState.FAILED,
            _FAILURE_REASON,
        )
    for spec in (BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC):
        await seed_local_study_field(
            pool,
            spec=spec,
            study_idx=created_row["idx"],
            display_name="library_strategy",
            created_by_idx=principal_idx,
        )
    action_created = await seed_action_if_absent(
        pool, action_id=_TICKET_ACTION[0], version=_TICKET_ACTION[1], target_kind="study_prep"
    )
    ctx = {
        "pool": pool,
        "principal_idx": principal_idx,
        "batch_idx": batch_idx,
        "item_idx": item_idx,
        "created_idx": created_row["idx"],
        "created_accessions": {
            "bioproject": created_row["bioproject_accession"],
            "ena_study": created_row["ena_study_accession"],
        },
        "native_idx": native_row["idx"],
        "biosample_idxs": [],
        "prep_sample_idxs": [],
    }
    yield ctx

    await teardown_entity_graph(
        pool,
        study_idxs=[ctx["created_idx"], ctx["native_idx"]],
        biosample_idxs=ctx["biosample_idxs"],
        prep_sample_idxs=ctx["prep_sample_idxs"],
    )
    await delete_idxs(pool, "ena_import_batch", [batch_idx])
    await delete_action_if_created(
        pool, action_id=_TICKET_ACTION[0], version=_TICKET_ACTION[1], created=action_created
    )
    await delete_principal(pool, [principal_idx])


async def _in_isolation(conn: asyncpg.Connection, mig) -> None:
    """Inside the caller's transaction, leave this test's batch as the only one
    recording a study it created."""
    await conn.execute(
        "UPDATE qiita.ena_import_batch_item SET study_created = false WHERE batch_idx <> $1",
        mig["batch_idx"],
    )


async def _rows_hanging_off(conn: asyncpg.Connection, study_idx: int) -> dict[str, int]:
    """How many rows each table the migration deletes from holds for `study_idx`."""
    counts = {}
    for table, column in (
        ("study", "idx"),
        ("exported_entity", "study_idx"),
        ("study_access", "study_idx"),
        ("biosample_study_field", "study_idx"),
        ("prep_sample_study_field", "study_idx"),
        ("ena_import_batch_item", "study_idx"),
    ):
        counts[table] = await conn.fetchval(
            f"SELECT count(*) FROM qiita.{table} WHERE {column} = $1", study_idx
        )
    return counts


async def _study_exists(conn: asyncpg.Connection, study_idx: int) -> bool:
    return await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.study WHERE idx = $1)", study_idx
    )


async def test_up_deletes_an_empty_import_created_study_and_every_row_hanging_off_it(mig):
    """The study, its QS handle, owner grant and library fields go, and no item names
    it any more, so a re-import of the accession creates a study afresh rather than
    being refused against a missing one. A failed re-import that named the study goes
    the same way; it did not create the study, so the reason it gets must hold for it
    too."""
    created_idx = mig["created_idx"]
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _in_isolation(conn, mig)
            reimport_batch_idx = await insert_ena_import_batch(
                conn, submitted_by_principal_idx=mig["principal_idx"]
            )
            reimport_item_idx = await insert_ena_import_batch_item(
                conn,
                batch_idx=reimport_batch_idx,
                ena_study_accession=mig["created_accessions"]["bioproject"],
            )
            await conn.execute(
                "UPDATE qiita.ena_import_batch_item"
                " SET study_idx = $2, state = $3, failure_reason = 'boom' WHERE idx = $1",
                reimport_item_idx,
                created_idx,
                BatchItemState.FAILED,
            )
            before = await _rows_hanging_off(conn, created_idx)
            assert all(before.values()), before
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            assert await _rows_hanging_off(conn, created_idx) == dict.fromkeys(
                (
                    "study",
                    "exported_entity",
                    "study_access",
                    "biosample_study_field",
                    "prep_sample_study_field",
                    "ena_import_batch_item",
                ),
                0,
            )
            items = {
                row["idx"]: row
                for row in await conn.fetch(
                    "SELECT idx, state, study_idx, study_created, failure_reason"
                    " FROM qiita.ena_import_batch_item WHERE idx = ANY ($1::bigint[])",
                    [mig["item_idx"], reimport_item_idx],
                )
            }
            for item_idx, reason in (
                (mig["item_idx"], _FAILURE_REASON),
                (reimport_item_idx, "boom"),
            ):
                item = items[item_idx]
                assert item["state"] == BatchItemState.FAILED
                assert item["study_idx"] is None
                assert not item["study_created"]
                assert (
                    item["failure_reason"]
                    == f"{reason}; the empty study it named was deleted later"
                )
            assert await conn.fetchval("SELECT count(*) FROM qiita.empty_ena_imported_study") == 0

            # The deploy re-runs the up block after the restart; a second run is a no-op.
            await conn.execute(migrate_up(_MIGRATION.read_text()))
        finally:
            await tr.rollback()


async def test_view_lists_the_empty_import_created_study_and_not_the_native_one(mig):
    """The view is what the runbook and the deploy checklist read, so it must name
    exactly the studies the up block deletes."""
    sql = migrate_up(_MIGRATION.read_text())
    view_ddl = sql[: sql.index(";", sql.index("CREATE OR REPLACE VIEW")) + 1]
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _in_isolation(conn, mig)
            await conn.execute(view_ddl)
            rows = await conn.fetch(
                "SELECT study_idx, bioproject_accession, export_entity_id"
                " FROM qiita.empty_ena_imported_study"
            )
            assert [row["study_idx"] for row in rows] == [mig["created_idx"]]
            assert rows[0]["export_entity_id"].startswith("QS")
        finally:
            await tr.rollback()


async def test_up_keeps_a_native_study_with_nothing_in_it(mig):
    """No import created it, so being empty says nothing about it: a person made it
    and may fill it later."""
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _in_isolation(conn, mig)
            before = await _rows_hanging_off(conn, mig["native_idx"])
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            assert await _rows_hanging_off(conn, mig["native_idx"]) == before
            assert before["study"] == 1
            assert before["exported_entity"] == 1
            assert before["study_access"] == 1
        finally:
            await tr.rollback()


async def _put_in_study(conn: asyncpg.Connection, mig, what: str) -> None:
    """Inside the caller's transaction, give the import-created study one row of
    kind `what` that makes it not empty, or one import of it still running."""
    study_idx, by_idx = mig["created_idx"], mig["principal_idx"]
    if what == "biosample":
        biosample_idx = await seed_biosample(conn, owner_idx=by_idx, created_by_idx=by_idx)
        await seed_biosample_to_study_link(
            conn, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=by_idx
        )
    elif what == "retired_biosample":
        biosample_idx = await seed_biosample(conn, owner_idx=by_idx, created_by_idx=by_idx)
        await seed_biosample_to_study_link(
            conn, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=by_idx
        )
        await conn.execute(
            "UPDATE qiita.biosample_to_study"
            " SET retired = true, retired_at = now(), retired_by_idx = $3"
            " WHERE biosample_idx = $1 AND study_idx = $2",
            biosample_idx,
            study_idx,
            by_idx,
        )
    elif what == "prep_sample":
        biosample_idx = await seed_biosample(conn, owner_idx=by_idx, created_by_idx=by_idx)
        prep_sample_idx = await seed_sequenced_prep_sample(
            conn, biosample_idx=biosample_idx, owner_idx=by_idx
        )
        await seed_biosample_to_study_link(
            conn, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=by_idx
        )
        await seed_prep_sample_to_study_link(
            conn, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=by_idx
        )
        # A prep_sample link needs its biosample's at insert; drop that one so the
        # prep_sample link alone is what keeps the study.
        await conn.execute(
            "DELETE FROM qiita.biosample_to_study WHERE biosample_idx = $1", biosample_idx
        )
    elif what == "work_ticket":
        await conn.execute(
            "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, study_idx, prep_idx)"
            " VALUES ($1, $2, $3, 'study_prep', $4, 1)",
            *_TICKET_ACTION,
            by_idx,
            study_idx,
        )
    elif what == "study_tag":
        tag_idx = await conn.fetchval(
            "INSERT INTO qiita.study_tag (name, created_by_idx) VALUES ($1, $2) RETURNING idx",
            f"enaempty-{secrets.token_hex(4)}",
            by_idx,
        )
        await conn.execute(
            "INSERT INTO qiita.study_tag_to_study (study_tag_idx, study_idx, created_by_idx)"
            " VALUES ($1, $2, $3)",
            tag_idx,
            study_idx,
            by_idx,
        )
    elif what == "child_study":
        await conn.execute(
            "UPDATE qiita.study SET parent_study_idx = $1 WHERE idx = $2",
            study_idx,
            mig["native_idx"],
        )
    elif what == "import_running":
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item SET state = $2, failure_reason = NULL"
            " WHERE idx = $1",
            mig["item_idx"],
            BatchItemState.RESOLVING,
        )
    elif what == "import_running_after_accession_edit":
        # PATCH /study may change both accessions, so only study_idx still names it.
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item SET state = $2, failure_reason = NULL"
            " WHERE idx = $1",
            mig["item_idx"],
            BatchItemState.RESOLVING,
        )
        await conn.execute(
            "UPDATE qiita.study SET bioproject_accession = $2, ena_study_accession = $3"
            " WHERE idx = $1",
            study_idx,
            unique_ena_accession("PRJEB"),
            unique_ena_accession("ERP"),
        )
    elif what.startswith("reimport_running_by_"):
        # A re-import resolves the existing study by either accession and writes
        # study_idx on its item only once registered, on this build and the one
        # being replaced, so while it runs only the accession names the study.
        batch_idx = await insert_ena_import_batch(conn, submitted_by_principal_idx=by_idx)
        item_idx = await insert_ena_import_batch_item(
            conn,
            batch_idx=batch_idx,
            ena_study_accession=mig["created_accessions"][
                what.removeprefix("reimport_running_by_")
            ],
        )
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1",
            item_idx,
            BatchItemState.RESOLVING,
        )
    else:
        raise AssertionError(what)


@pytest.mark.parametrize(
    "what",
    [
        # A biosample or prep_sample linked to the study, live or retired: the link is the study's
        # record of it, and RESTRICTs the delete.
        "biosample",
        "retired_biosample",
        "prep_sample",
        # Work a person ran against it, a tag or a child study a person attached.
        "work_ticket",
        "study_tag",
        "child_study",
        # An import of it still running, on either build, which may still fill it.
        "import_running",
        "import_running_after_accession_edit",
        "reimport_running_by_bioproject",
        "reimport_running_by_ena_study",
    ],
)
async def test_up_keeps_an_import_created_study_that_is_not_empty(mig, what):
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _in_isolation(conn, mig)
            await _put_in_study(conn, mig, what)
            before = await _rows_hanging_off(conn, mig["created_idx"])
            await conn.execute(migrate_up(_MIGRATION.read_text()))
            assert await _study_exists(conn, mig["created_idx"])
            assert await _rows_hanging_off(conn, mig["created_idx"]) == before
        finally:
            await tr.rollback()


async def test_down_drops_the_view_and_restores_nothing(mig):
    """A deleted study cannot be put back; the down step drops the view and puts
    exported_entity's old table comment back."""
    sql = _MIGRATION.read_text()
    async with mig["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await _in_isolation(conn, mig)
            await conn.execute(migrate_up(sql))
            assert "exception" in await conn.fetchval(_EXPORTED_ENTITY_COMMENT)
            await conn.execute(migrate_down(sql))
            restored = await conn.fetchval(_EXPORTED_ENTITY_COMMENT)
            assert restored.endswith(
                "a handle is permanent and its entity's retirement is read from the entity."
            )
            assert not await _study_exists(conn, mig["created_idx"])
            assert (
                await conn.fetchval("SELECT to_regclass('qiita.empty_ena_imported_study')") is None
            )
        finally:
            await tr.rollback()


async def test_up_fails_loudly_on_an_import_that_starts_after_the_view_was_read(mig):
    """An item re-driven while the up block runs keeps its study_idx; its RESTRICT
    FK then fails the migration instead of the import running on a deleted study."""
    async with mig["pool"].acquire() as holder, mig["pool"].acquire() as migrator:
        task, committed = None, False
        holder_tr = holder.transaction()
        await holder_tr.start()
        migrator_tr = migrator.transaction()
        await migrator_tr.start()
        try:
            await _in_isolation(migrator, mig)
            await holder.execute(
                "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1",
                mig["item_idx"],
                BatchItemState.PENDING,
            )
            task = asyncio.create_task(migrator.execute(migrate_up(_MIGRATION.read_text())))
            await asyncio.wait_for(until_blocked_by(mig["pool"], holder, task), timeout=10)
            await holder_tr.commit()
            committed = True
            with pytest.raises(asyncpg.ForeignKeyViolationError):
                await asyncio.wait_for(task, timeout=10)
        finally:
            await cancel_unfinished(task)
            await migrator_tr.rollback()
            if not committed:
                await holder_tr.rollback()
            await mig["pool"].execute(
                "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1",
                mig["item_idx"],
                BatchItemState.FAILED,
            )
        assert (
            await mig["pool"].fetchval(
                "SELECT study_idx FROM qiita.ena_import_batch_item WHERE idx = $1",
                mig["item_idx"],
            )
            == mig["created_idx"]
        )

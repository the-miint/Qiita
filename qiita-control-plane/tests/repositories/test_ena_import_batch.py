"""Repository-layer tests for qiita.ena_import_batch / qiita.ena_import_batch_item.

Exercises the SQL in `repositories.ena_import_batch` directly against Postgres. Orchestration
behaviour (the resolve/register/submit flow, the per-item state machine, the
`fetch_batch_status` rollup) is covered by the batch orchestration tests; this file
pins the query shapes these functions issue.
"""

import json
import secrets
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.models import FailureType
from qiita_common.models.ena_import import BatchItemState, DownloadSource

from qiita_control_plane.repositories.ena_import_batch import (
    append_ena_import_batch_item_download_ticket,
    ena_import_batch_exists,
    ena_import_created_study,
    fetch_download_source_counts,
    fetch_ena_import_batch_items,
    fetch_ena_import_batches,
    fetch_inflight_ena_import_batch_items,
    fetch_partial_download_counts,
    fetch_pool_latest_download_ticket,
    fetch_sequenced_pool_download_states,
    fetch_work_ticket_states_for_idxs,
    insert_ena_import_batch,
    insert_ena_import_batch_item,
    split_run_list_item,
    update_ena_import_batch_item_registered,
    update_ena_import_batch_item_state,
    update_ena_import_batch_item_study_created,
)
from qiita_control_plane.repositories.sequence_range import mint_sequence_range
from qiita_control_plane.repositories.study import create_study
from qiita_control_plane.testing.db_seeds import (
    delete_action_if_created,
    seed_action_if_absent,
    seed_biosample_with_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    delete_principal,
    teardown_entity_graph,
)
from qiita_control_plane.testing.unique_names import unique_ena_accession

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def eib(postgres_pool):
    """Seed one principal; yield helpers + pool + tracking lists.

    Tests create their own batches (and, sometimes, studies) and register
    them here so teardown can target exactly the rows this test created.
    """
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix="eib-test", suffix=suffix)
    created_batches: list[int] = []
    created_studies: list[int] = []

    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "created_batches": created_batches,
        "created_studies": created_studies,
    }

    # Batches go first so their items CASCADE away with them; the sweep would
    # otherwise reach those items by study_idx and leave the batch behind.
    await delete_idxs(postgres_pool, "ena_import_batch", created_batches)
    await teardown_entity_graph(
        postgres_pool, study_idxs=created_studies, biosample_idxs=[], prep_sample_idxs=[]
    )
    await delete_principal(postgres_pool, [principal_idx])


async def _new_batch_item(eib, *, accession: str | None = None) -> tuple[int, int]:
    """insert_ena_import_batch + insert_ena_import_batch_item in one
    transaction, mirroring `ena_import.batch.create_ena_import_batch`'s own
    loop. Tracked for the `eib` fixture's teardown."""
    accession = accession or unique_ena_accession("PRJNA")
    pool = eib["pool"]
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=eib["principal_idx"]
        )
        item_idx = await insert_ena_import_batch_item(
            conn, batch_idx=batch_idx, ena_study_accession=accession
        )
    eib["created_batches"].append(batch_idx)
    return batch_idx, item_idx


# ---------------------------------------------------------------------------
# insert_ena_import_batch / insert_ena_import_batch_item
# ---------------------------------------------------------------------------


async def test_insert_ena_import_batch_and_item_creates_rows(eib):
    accession = unique_ena_accession("PRJNA")
    batch_idx, item_idx = await _new_batch_item(eib, accession=accession)

    batch_row = await eib["pool"].fetchrow(
        "SELECT submitted_by_principal_idx FROM qiita.ena_import_batch WHERE idx = $1", batch_idx
    )
    assert batch_row["submitted_by_principal_idx"] == eib["principal_idx"]

    item_row = await eib["pool"].fetchrow(
        "SELECT batch_idx, ena_study_accession, state, study_created,"
        "       download_work_ticket_idxs, ena_run_outcomes"
        " FROM qiita.ena_import_batch_item WHERE idx = $1",
        item_idx,
    )
    assert item_row["batch_idx"] == batch_idx
    assert item_row["ena_study_accession"] == accession
    assert item_row["state"] == BatchItemState.PENDING.value
    assert item_row["study_created"] is False
    assert list(item_row["download_work_ticket_idxs"]) == []
    assert item_row["ena_run_outcomes"] == "[]"


async def test_insert_ena_import_batch_requires_transaction(eib):
    async with eib["pool"].acquire() as conn:
        with pytest.raises(RuntimeError):
            await insert_ena_import_batch(conn, submitted_by_principal_idx=eib["principal_idx"])


async def test_insert_ena_import_batch_item_requires_transaction(eib):
    batch_idx, _ = await _new_batch_item(eib)
    async with eib["pool"].acquire() as conn:
        with pytest.raises(RuntimeError):
            await insert_ena_import_batch_item(
                conn, batch_idx=batch_idx, ena_study_accession=unique_ena_accession("PRJNA")
            )


# ---------------------------------------------------------------------------
# update_ena_import_batch_item_state
# ---------------------------------------------------------------------------


async def test_update_ena_import_batch_item_state_sets_state_and_failure_reason(eib):
    _, item_idx = await _new_batch_item(eib)
    async with eib["pool"].acquire() as conn:
        await update_ena_import_batch_item_state(
            conn,
            item_idx=item_idx,
            state=BatchItemState.FAILED.value,
            failure_reason="boom",
        )
    row = await eib["pool"].fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1", item_idx
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == "boom"


async def test_update_ena_import_batch_item_state_clears_failure_reason_by_default(eib):
    _, item_idx = await _new_batch_item(eib)
    async with eib["pool"].acquire() as conn:
        await update_ena_import_batch_item_state(
            conn, item_idx=item_idx, state=BatchItemState.FAILED.value, failure_reason="boom"
        )
        await update_ena_import_batch_item_state(
            conn, item_idx=item_idx, state=BatchItemState.RESOLVING.value
        )
    row = await eib["pool"].fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1", item_idx
    )
    assert row["state"] == BatchItemState.RESOLVING.value
    assert row["failure_reason"] is None


# ---------------------------------------------------------------------------
# update_ena_import_batch_item_registered
# ---------------------------------------------------------------------------


async def _seed_study(eib) -> int:
    async with eib["pool"].acquire() as conn, conn.transaction():
        row = await create_study(
            conn,
            owner_idx=eib["principal_idx"],
            created_by_idx=eib["principal_idx"],
            title="eib repo test study",
            bioproject_accession=unique_ena_accession("PRJNA"),
        )
    eib["created_studies"].append(row["idx"])
    return row["idx"]


async def test_update_ena_import_batch_item_registered_sets_fields(eib):
    _, item_idx = await _new_batch_item(eib)
    study_idx = await _seed_study(eib)
    outcomes = [{"run_accession": "SRR1", "status": "registered", "failure_reason": None}]

    async with eib["pool"].acquire() as conn:
        await update_ena_import_batch_item_registered(
            conn,
            item_idx=item_idx,
            study_idx=study_idx,
            ena_run_outcomes=outcomes,
        )

    row = await eib["pool"].fetchrow(
        "SELECT state, study_idx, failure_reason, ena_run_outcomes"
        " FROM qiita.ena_import_batch_item WHERE idx = $1",
        item_idx,
    )
    assert row["state"] == BatchItemState.REGISTERED.value
    assert row["study_idx"] == study_idx
    assert row["failure_reason"] is None
    # jsonb does not preserve key order, so compare parsed structure.
    assert json.loads(row["ena_run_outcomes"]) == outcomes


async def test_update_ena_import_batch_item_study_created_survives_registration(eib):
    _, item_idx = await _new_batch_item(eib)
    study_idx = await _seed_study(eib)

    async with eib["pool"].acquire() as conn:
        async with conn.transaction():
            await update_ena_import_batch_item_study_created(
                conn, item_idx=item_idx, study_idx=study_idx
            )
        await update_ena_import_batch_item_registered(
            conn, item_idx=item_idx, study_idx=study_idx, ena_run_outcomes=[]
        )

    row = await eib["pool"].fetchrow(
        "SELECT study_idx, study_created FROM qiita.ena_import_batch_item WHERE idx = $1",
        item_idx,
    )
    assert row["study_idx"] == study_idx
    assert row["study_created"] is True


async def test_update_ena_import_batch_item_study_created_requires_transaction(eib):
    _, item_idx = await _new_batch_item(eib)
    study_idx = await _seed_study(eib)
    async with eib["pool"].acquire() as conn:
        with pytest.raises(RuntimeError):
            await update_ena_import_batch_item_study_created(
                conn, item_idx=item_idx, study_idx=study_idx
            )


# ---------------------------------------------------------------------------
# append_ena_import_batch_item_download_ticket
# ---------------------------------------------------------------------------


async def test_append_ena_import_batch_item_download_ticket_is_idempotent(eib):
    _, item_idx = await _new_batch_item(eib)
    async with eib["pool"].acquire() as conn:
        await append_ena_import_batch_item_download_ticket(conn, item_idx=item_idx, ticket_idx=1)
        await append_ena_import_batch_item_download_ticket(conn, item_idx=item_idx, ticket_idx=2)
        # Re-appending 1 must not duplicate it.
        await append_ena_import_batch_item_download_ticket(conn, item_idx=item_idx, ticket_idx=1)

    ticket_idxs = await eib["pool"].fetchval(
        "SELECT download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
        item_idx,
    )
    assert list(ticket_idxs) == [1, 2]


# ---------------------------------------------------------------------------
# ena_import_created_study
# ---------------------------------------------------------------------------


async def test_ena_import_created_study_true_and_false(eib):
    _, item_idx = await _new_batch_item(eib)
    created_study_idx = await _seed_study(eib)
    uncreated_study_idx = await _seed_study(eib)

    async with eib["pool"].acquire() as conn, conn.transaction():
        await update_ena_import_batch_item_study_created(
            conn, item_idx=item_idx, study_idx=created_study_idx
        )

    assert await ena_import_created_study(eib["pool"], created_study_idx) is True
    assert await ena_import_created_study(eib["pool"], uncreated_study_idx) is False


# ---------------------------------------------------------------------------
# ena_import_batch_exists / fetch_ena_import_batch_items
# ---------------------------------------------------------------------------


async def test_ena_import_batch_exists(eib):
    batch_idx, _ = await _new_batch_item(eib)
    assert await ena_import_batch_exists(eib["pool"], batch_idx) is True
    assert await ena_import_batch_exists(eib["pool"], -1) is False


async def test_fetch_ena_import_batch_items_orders_by_idx(eib):
    pool = eib["pool"]
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=eib["principal_idx"]
        )
        accessions = [unique_ena_accession("PRJNA") for _ in range(3)]
        item_idxs = [
            await insert_ena_import_batch_item(conn, batch_idx=batch_idx, ena_study_accession=a)
            for a in accessions
        ]
    eib["created_batches"].append(batch_idx)

    rows = await fetch_ena_import_batch_items(pool, batch_idx)
    assert [r["idx"] for r in rows] == item_idxs
    assert [r["ena_study_accession"] for r in rows] == accessions


# ---------------------------------------------------------------------------
# fetch_inflight_ena_import_batch_items
# ---------------------------------------------------------------------------


async def test_fetch_inflight_ena_import_batch_items_filters_by_state(eib):
    pool = eib["pool"]
    _, pending_item = await _new_batch_item(eib)
    _, registered_item = await _new_batch_item(eib)
    _, failed_item = await _new_batch_item(eib)

    async with pool.acquire() as conn:
        await update_ena_import_batch_item_state(
            conn, item_idx=registered_item, state=BatchItemState.REGISTERED.value
        )
        await update_ena_import_batch_item_state(
            conn, item_idx=failed_item, state=BatchItemState.FAILED.value
        )

    rows = await fetch_inflight_ena_import_batch_items(pool)
    inflight_idxs = {r["idx"] for r in rows}
    assert pending_item in inflight_idxs
    assert registered_item in inflight_idxs
    assert failed_item not in inflight_idxs

    for row in rows:
        if row["idx"] == pending_item:
            assert row["submitted_by_principal_idx"] == eib["principal_idx"]


# ---------------------------------------------------------------------------
# fetch_sequenced_pool_download_states / fetch_pool_latest_download_ticket /
# fetch_work_ticket_states_for_idxs
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def sequenced_pool_ctx(postgres_pool):
    """Seed a principal + sequenced_pool + a throwaway `sequenced_pool`-scoped
    action, for work_ticket-shaped tests. Fully independent of the real
    download-ena-study action -- the repo functions under test take
    action_id/action_version as plain parameters."""
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix="eib-pool", suffix=suffix)
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )
    run_idx, pool_idx, _sequenced_sample_idx = await seed_sequenced_sample_subtype(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=principal_idx,
        sequenced_pool_item_id=f"item-{suffix}",
    )
    action_id = f"eib-test-action-{suffix}"
    version = "1.0.0"
    created = await seed_action_if_absent(
        postgres_pool, action_id=action_id, version=version, target_kind="sequenced_pool"
    )

    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "sequenced_pool_idx": pool_idx,
        "sequencing_run_idx": run_idx,
        "action_id": action_id,
        "version": version,
    }

    await delete_action_if_created(
        postgres_pool, action_id=action_id, version=version, created=created
    )
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[biosample_idx],
        prep_sample_idxs=[prep_sample_idx],
    )
    await delete_idxs(postgres_pool, "sequenced_pool", pool_idx)
    await delete_idxs(postgres_pool, "sequencing_run", run_idx)
    await delete_principal(postgres_pool, [principal_idx])


async def _seed_work_ticket(ctx, *, state: str = "pending") -> int:
    return await ctx["pool"].fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, sequenced_pool_idx, state)"
        " VALUES ($1, $2, $3, 'sequenced_pool'::qiita.scope_target_kind, $4,"
        "         $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        ctx["action_id"],
        ctx["version"],
        ctx["principal_idx"],
        ctx["sequenced_pool_idx"],
        state,
    )


async def test_fetch_sequenced_pool_download_states_reports_latest_ticket(sequenced_pool_ctx):
    ctx = sequenced_pool_ctx
    older_idx = await _seed_work_ticket(ctx, state="completed")
    latest_idx = await _seed_work_ticket(ctx, state="cancelled")
    try:
        (row,) = await fetch_sequenced_pool_download_states(
            ctx["pool"],
            sequencing_run_idx=ctx["sequencing_run_idx"],
            action_id=ctx["action_id"],
            action_version=ctx["version"],
        )
        assert row["sequenced_pool_idx"] == ctx["sequenced_pool_idx"]
        assert row["has_sequenced_sample"] is True
        assert row["work_ticket_idx"] == latest_idx
        assert row["work_ticket_state"] == "cancelled"

        # Another action's tickets are not this pool's download tickets.
        (other,) = await fetch_sequenced_pool_download_states(
            ctx["pool"],
            sequencing_run_idx=ctx["sequencing_run_idx"],
            action_id="some-other-action",
            action_version=ctx["version"],
        )
        assert other["work_ticket_idx"] is None
        assert other["work_ticket_state"] is None
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [older_idx, latest_idx],
        )


async def _add_run(
    ctx, graphs, *, stored: bool = False, failed: bool = False, source: str | None = None
) -> None:
    pool = ctx["pool"]
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=ctx["principal_idx"]
    )
    graphs.append((biosample_idx, prep_sample_idx))
    await seed_sequenced_sample_subtype(
        pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=ctx["principal_idx"],
        sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
        sequencing_run_idx=ctx["sequencing_run_idx"],
        sequenced_pool_idx=ctx["sequenced_pool_idx"],
    )
    if stored:
        await mint_sequence_range(
            pool,
            prep_sample_idx=prep_sample_idx,
            count=10,
            principal_idx=ctx["principal_idx"],
            work_ticket_idx=None,
        )
    if failed:
        await pool.execute(
            "UPDATE qiita.sequenced_sample"
            " SET download_failure_reason = 'no sequence data', download_failure_type = $2"
            " WHERE prep_sample_idx = $1",
            prep_sample_idx,
            FailureType.PERMANENT.value,
        )
    if source is not None:
        await pool.execute(
            "UPDATE qiita.sequenced_sample"
            " SET download_source = $2, download_integrity_check = $3"
            " WHERE prep_sample_idx = $1",
            prep_sample_idx,
            source,
            "fastq_md5" if source == "ena" else "portal_counts",
        )


async def test_fetch_partial_download_counts_counts_failed_runs_without_reads(
    sequenced_pool_ctx, eib
):
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    ticket_idx = await _seed_work_ticket(ctx, state="completed")
    try:
        await _add_run(ctx, graphs, stored=True)
        await _add_run(ctx, graphs, failed=True)
        await _add_run(ctx, graphs, failed=True)
        await _add_run(ctx, graphs, stored=True, failed=True)
        older_batch, older_item = await _new_batch_item(eib)
        newer_batch, newer_item = await _new_batch_item(eib)
        async with ctx["pool"].acquire() as conn:
            for item_idx in (older_item, newer_item):
                await append_ena_import_batch_item_download_ticket(
                    conn, item_idx=item_idx, ticket_idx=ticket_idx
                )

        counts = await fetch_partial_download_counts(ctx["pool"], ticket_idxs=[ticket_idx])

        assert counts == {ticket_idx: (2, newer_batch)}
        assert newer_batch > older_batch
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )


async def test_fetch_partial_download_counts_has_no_batch_when_no_item_names_the_ticket(
    sequenced_pool_ctx,
):
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    ticket_idx = await _seed_work_ticket(ctx, state="completed")
    try:
        await _add_run(ctx, graphs, failed=True)

        counts = await fetch_partial_download_counts(ctx["pool"], ticket_idxs=[ticket_idx])

        assert counts == {ticket_idx: (1, None)}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )


async def test_fetch_partial_download_counts_reports_only_the_pools_newest_completed_ticket(
    sequenced_pool_ctx,
):
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    older_idx = await _seed_work_ticket(ctx, state="completed")
    newer_idx = await _seed_work_ticket(ctx, state="completed")
    try:
        await _add_run(ctx, graphs, failed=True)

        counts = await fetch_partial_download_counts(
            ctx["pool"], ticket_idxs=[older_idx, newer_idx]
        )

        assert counts == {newer_idx: (1, None)}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [older_idx, newer_idx],
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )


async def test_fetch_partial_download_counts_skips_fully_landed_and_unfinished_tickets(
    sequenced_pool_ctx,
):
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    landed_idx = await _seed_work_ticket(ctx, state="completed")
    running_idx = await _seed_work_ticket(ctx, state="pending")
    try:
        await _add_run(ctx, graphs, stored=True)
        assert (
            await fetch_partial_download_counts(ctx["pool"], ticket_idxs=[landed_idx, running_idx])
            == {}
        )

        await _add_run(ctx, graphs, failed=True)
        assert await fetch_partial_download_counts(
            ctx["pool"], ticket_idxs=[landed_idx, running_idx]
        ) == {landed_idx: (1, None)}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [landed_idx, running_idx],
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )


async def test_fetch_pool_latest_download_ticket_reports_newest(sequenced_pool_ctx):
    ctx = sequenced_pool_ctx
    older_idx = await _seed_work_ticket(ctx, state="completed")
    newest_idx = await _seed_work_ticket(ctx, state="cancelled")
    try:
        ticket = await fetch_pool_latest_download_ticket(
            ctx["pool"],
            sequenced_pool_idx=ctx["sequenced_pool_idx"],
            action_id=ctx["action_id"],
            action_version=ctx["version"],
        )
        assert ticket["work_ticket_idx"] == newest_idx
        assert ticket["work_ticket_state"] == "cancelled"

        # Another action's tickets on the same pool are not this action's.
        other = await fetch_pool_latest_download_ticket(
            ctx["pool"],
            sequenced_pool_idx=ctx["sequenced_pool_idx"],
            action_id="some-other-action",
            action_version=ctx["version"],
        )
        assert other is None
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [older_idx, newest_idx],
        )


async def test_fetch_pool_latest_download_ticket_none_for_untouched_pool(sequenced_pool_ctx):
    ctx = sequenced_pool_ctx
    assert (
        await fetch_pool_latest_download_ticket(
            ctx["pool"],
            sequenced_pool_idx=ctx["sequenced_pool_idx"],
            action_id=ctx["action_id"],
            action_version=ctx["version"],
        )
        is None
    )


async def test_fetch_work_ticket_states_for_idxs(sequenced_pool_ctx):
    ctx = sequenced_pool_ctx
    pending_idx = await _seed_work_ticket(ctx, state="pending")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        failed_idx = await conn.fetchval(
            "INSERT INTO qiita.work_ticket"
            " (action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, sequenced_pool_idx, state,"
            "  failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, $3, 'sequenced_pool'::qiita.scope_target_kind, $4,"
            "         'failed'::qiita.work_ticket_state,"
            "         'permanent'::qiita.failure_type,"
            "         'submission'::qiita.work_ticket_failure_stage, 'simulated')"
            " RETURNING work_ticket_idx",
            ctx["action_id"],
            ctx["version"],
            ctx["principal_idx"],
            ctx["sequenced_pool_idx"],
        )
    try:
        rows = await fetch_work_ticket_states_for_idxs(ctx["pool"], [pending_idx, failed_idx, -1])
        states = {r["work_ticket_idx"]: r["state"] for r in rows}
        assert states == {pending_idx: "pending", failed_idx: "failed"}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [pending_idx, failed_idx],
        )


# ---------------------------------------------------------------------------
# run-list items
# ---------------------------------------------------------------------------


async def _new_run_list_item(eib, runs: list[str]) -> tuple[int, int]:
    pool = eib["pool"]
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=eib["principal_idx"]
        )
        item_idx = await insert_ena_import_batch_item(
            conn, batch_idx=batch_idx, requested_run_accessions=runs
        )
    eib["created_batches"].append(batch_idx)
    return batch_idx, item_idx


async def test_insert_run_list_item_has_no_study_accession(eib):
    batch_idx, item_idx = await _new_run_list_item(eib, ["ERR1", "ERR2"])
    (row,) = await fetch_ena_import_batch_items(eib["pool"], batch_idx)
    assert row["idx"] == item_idx
    assert row["ena_study_accession"] is None
    assert list(row["requested_run_accessions"]) == ["ERR1", "ERR2"]


async def test_item_needs_a_study_accession_or_a_run_list(eib):
    pool = eib["pool"]
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=eib["principal_idx"]
        )
    eib["created_batches"].append(batch_idx)
    async with pool.acquire() as conn, conn.transaction():
        with pytest.raises(asyncpg.CheckViolationError, match="accession_or_runs"):
            await insert_ena_import_batch_item(conn, batch_idx=batch_idx)


async def test_item_run_list_must_be_nonempty(eib):
    pool = eib["pool"]
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=eib["principal_idx"]
        )
    eib["created_batches"].append(batch_idx)
    async with pool.acquire() as conn, conn.transaction():
        with pytest.raises(asyncpg.CheckViolationError, match="runs_nonempty"):
            await insert_ena_import_batch_item(
                conn,
                batch_idx=batch_idx,
                ena_study_accession=unique_ena_accession("PRJNA"),
                requested_run_accessions=[],
            )


async def test_batch_holds_at_most_one_ungrouped_item(eib):
    batch_idx, _ = await _new_run_list_item(eib, ["ERR1"])
    async with eib["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(asyncpg.UniqueViolationError, match="one_ungrouped_per_batch"):
            await insert_ena_import_batch_item(
                conn, batch_idx=batch_idx, requested_run_accessions=["ERR2"]
            )


async def test_split_run_list_item_keeps_the_original_row_as_the_first_group(eib):
    pool = eib["pool"]
    batch_idx, item_idx = await _new_run_list_item(eib, ["ERR1", "ERR2", "ERR3"])
    first, second = unique_ena_accession("PRJEB"), unique_ena_accession("PRJEB")

    async with pool.acquire() as conn, conn.transaction():
        idxs = await split_run_list_item(
            conn, item_idx=item_idx, groups=[(first, ["ERR1", "ERR3"]), (second, ["ERR2"])]
        )

    rows = await fetch_ena_import_batch_items(pool, batch_idx)
    assert idxs is not None and idxs[0] == item_idx
    assert [r["idx"] for r in rows] == idxs
    assert [r["ena_study_accession"] for r in rows] == [first, second]
    assert [list(r["requested_run_accessions"]) for r in rows] == [["ERR1", "ERR3"], ["ERR2"]]
    assert {r["state"] for r in rows} == {BatchItemState.PENDING.value}


async def test_split_run_list_item_is_atomic(eib):
    pool = eib["pool"]
    batch_idx, item_idx = await _new_run_list_item(eib, ["ERR1", "ERR2"])
    first = unique_ena_accession("PRJEB")

    with pytest.raises(asyncpg.CheckViolationError):
        async with pool.acquire() as conn, conn.transaction():
            await split_run_list_item(
                conn,
                item_idx=item_idx,
                groups=[(first, ["ERR1"]), (unique_ena_accession("PRJEB"), [])],
            )

    (row,) = await fetch_ena_import_batch_items(pool, batch_idx)
    assert row["ena_study_accession"] is None
    assert list(row["requested_run_accessions"]) == ["ERR1", "ERR2"]


async def test_split_run_list_item_second_call_is_a_noop(eib):
    pool = eib["pool"]
    batch_idx, item_idx = await _new_run_list_item(eib, ["ERR1", "ERR2"])
    groups = [(unique_ena_accession("PRJEB"), ["ERR1"]), (unique_ena_accession("PRJEB"), ["ERR2"])]
    async with pool.acquire() as conn, conn.transaction():
        await split_run_list_item(conn, item_idx=item_idx, groups=groups)
    async with pool.acquire() as conn, conn.transaction():
        again = await split_run_list_item(conn, item_idx=item_idx, groups=groups)

    assert again is None
    assert len(await fetch_ena_import_batch_items(pool, batch_idx)) == 2


async def test_split_run_list_item_requires_transaction(eib):
    _, item_idx = await _new_run_list_item(eib, ["ERR1"])
    async with eib["pool"].acquire() as conn:
        with pytest.raises(RuntimeError):
            await split_run_list_item(
                conn, item_idx=item_idx, groups=[(unique_ena_accession("PRJEB"), ["ERR1"])]
            )


async def test_inflight_items_carry_the_run_list(eib):
    batch_idx, item_idx = await _new_run_list_item(eib, ["ERR1"])
    rows = [
        r
        for r in await fetch_inflight_ena_import_batch_items(eib["pool"])
        if r["batch_idx"] == batch_idx
    ]
    assert [
        (r["idx"], r["ena_study_accession"], list(r["requested_run_accessions"])) for r in rows
    ] == [(item_idx, None, ["ERR1"])]


# ---------------------------------------------------------------------------
# fetch_ena_import_batches
# ---------------------------------------------------------------------------


async def _new_batch(eib, *, principal_idx: int | None = None, created_at=None) -> int:
    batch_idx = await eib["pool"].fetchval(
        "INSERT INTO qiita.ena_import_batch (submitted_by_principal_idx, created_at)"
        " VALUES ($1, COALESCE($2, now())) RETURNING idx",
        principal_idx or eib["principal_idx"],
        created_at,
    )
    eib["created_batches"].append(batch_idx)
    return batch_idx


async def test_fetch_ena_import_batches_orders_by_idx_desc_not_created_at(eib):
    older_created = datetime(2020, 1, 1, tzinfo=UTC)
    first = await _new_batch(eib, created_at=datetime(2030, 1, 1, tzinfo=UTC))
    second = await _new_batch(eib, created_at=older_created)

    rows = await fetch_ena_import_batches(
        eib["pool"],
        submitted_by_principal_idx=eib["principal_idx"],
        since=None,
        limit=10,
    )

    assert [r["ena_import_batch_idx"] for r in rows] == [second, first]


async def test_fetch_ena_import_batches_filters_by_principal(eib):
    other = await seed_user_principal(eib["pool"], prefix="eib-other", suffix=secrets.token_hex(4))
    try:
        mine = await _new_batch(eib)
        theirs = await _new_batch(eib, principal_idx=other)

        only_mine = await fetch_ena_import_batches(
            eib["pool"], submitted_by_principal_idx=eib["principal_idx"], since=None, limit=100
        )
        everyone = await fetch_ena_import_batches(
            eib["pool"], submitted_by_principal_idx=None, since=None, limit=100
        )
        await delete_idxs(eib["pool"], "ena_import_batch", [theirs])
        eib["created_batches"].remove(theirs)
    finally:
        await delete_principal(eib["pool"], [other])

    assert [r["ena_import_batch_idx"] for r in only_mine] == [mine]
    assert {mine, theirs} <= {r["ena_import_batch_idx"] for r in everyone}


async def test_fetch_ena_import_batches_since_is_inclusive(eib):
    cutoff = datetime(2026, 6, 1, tzinfo=UTC)
    await _new_batch(eib, created_at=cutoff - timedelta(seconds=1))
    at = await _new_batch(eib, created_at=cutoff)
    after = await _new_batch(eib, created_at=cutoff + timedelta(seconds=1))

    rows = await fetch_ena_import_batches(
        eib["pool"], submitted_by_principal_idx=eib["principal_idx"], since=cutoff, limit=10
    )

    assert [r["ena_import_batch_idx"] for r in rows] == [after, at]


async def test_fetch_ena_import_batches_honours_limit(eib):
    batches = [await _new_batch(eib) for _ in range(3)]

    rows = await fetch_ena_import_batches(
        eib["pool"], submitted_by_principal_idx=eib["principal_idx"], since=None, limit=2
    )

    assert [r["ena_import_batch_idx"] for r in rows] == batches[:0:-1]


async def test_fetch_download_source_counts_counts_each_stored_runs_source(sequenced_pool_ctx):
    """Per ticket, how many of its pool's stored runs came from each source; a run
    stored before sources were recorded, and a failed run, count toward none."""
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    ticket_idx = await _seed_work_ticket(ctx, state="completed")
    try:
        for source in ("sra", "sra", "ena"):
            await _add_run(ctx, graphs, stored=True, source=source)
        await _add_run(ctx, graphs, stored=True)
        await _add_run(ctx, graphs, failed=True)

        counts = await fetch_download_source_counts(ctx["pool"], ticket_idxs=[ticket_idx])

        assert counts == {ticket_idx: {DownloadSource.SRA: 2, DownloadSource.ENA: 1}}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )


async def test_fetch_download_source_counts_reports_only_the_pools_newest_completed_ticket(
    sequenced_pool_ctx,
):
    """As for the partial counts: the pool's runs are counted once, on its newest
    completed ticket, not on every earlier one or on one still running."""
    ctx = sequenced_pool_ctx
    graphs: list[tuple[int, int]] = []
    older_idx = await _seed_work_ticket(ctx, state="completed")
    newer_idx = await _seed_work_ticket(ctx, state="completed")
    running_idx = await _seed_work_ticket(ctx, state="pending")
    try:
        await _add_run(ctx, graphs, stored=True, source="ena")

        counts = await fetch_download_source_counts(
            ctx["pool"], ticket_idxs=[older_idx, newer_idx, running_idx]
        )

        assert counts == {newer_idx: {DownloadSource.ENA: 1}}
    finally:
        await ctx["pool"].execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            [older_idx, newer_idx, running_idx],
        )
        await teardown_entity_graph(
            ctx["pool"],
            study_idxs=[],
            biosample_idxs=[b for b, _ in graphs],
            prep_sample_idxs=[p for _, p in graphs],
        )

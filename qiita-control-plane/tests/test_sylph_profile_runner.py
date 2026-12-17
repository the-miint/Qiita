"""DB tests for the sylph-profile pre-loop resolution, its processing identity, and the
qiita.sylph_sample gate.

What a sylph ticket must have settled before its first step runs: the mask completed
for the prep_sample, a database built at the rate `sylph_profile` reads, and a run identity
that names that database, fixed for the ticket's later dispatches. Then the gate's
three writes.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import secrets
import uuid

import pytest
import pytest_asyncio
from qiita_common.actions import SYLPH_PROFILE_ACTION_ID
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.sylph_constants import (
    SYLPH_BUILD_TICKET_PARAM,
    SYLPH_INDEX_PATH_BINDING,
    SYLPH_MASK_IDX_BINDING,
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
    SYLPH_PROFILE_SETTINGS,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from qiita_control_plane.actions.library import (
    finalize_sylph_sample_gate,
    mint_sylph_identifiers,
)
from qiita_control_plane.actions.reference import (
    ReferenceDeleteBlocked,
    assert_reference_deletable,
)
from qiita_control_plane.repositories.block import (
    create_mask_sample_pending,
    upsert_mask_sample_completed,
)
from qiita_control_plane.repositories.sylph import (
    SYLPH_SAMPLE_COMPLETED,
    SYLPH_SAMPLE_NO_DATA,
    SYLPH_SAMPLE_PENDING,
    fetch_sylph_sample_state,
)
from qiita_control_plane.runner._mask import _consume_mask
from qiita_control_plane.runner._processing import _mint_processing_idx
from qiita_control_plane.runner._sylph import (
    _create_sylph_gate_pending,
    _record_sylph_gate_no_data,
    _resolve_sylph_database,
    _resolve_sylph_profile,
)
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_legacy_mask_definition,
    seed_user_principal,
)

pytestmark = pytest.mark.db

_ACTION_ID = SYLPH_PROFILE_ACTION_ID
_ACTION_VERSION = "1.0.0"


@pytest_asyncio.fixture
async def seeded(postgres_pool):
    """A principal, a sequenced prep_sample, a mask completed for it, and an active
    reference with one sylph database built at `SYLPH_PROFILE_C`."""
    pool = postgres_pool
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(pool, prefix="sylph", suffix=suffix)
    _, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=principal_idx
    )
    mask_idx = await seed_legacy_mask_definition(
        pool,
        params={"filter_workflow": "read-mask", "filter_version": "1.0.0", "s": suffix},
        created_by_idx=principal_idx,
    )
    async with pool.acquire() as conn, conn.transaction():
        await upsert_mask_sample_completed(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
    reference_idx = await _seed_reference(pool, principal_idx)
    database = await _seed_database(pool, reference_idx)
    yield {
        "pool": pool,
        "principal_idx": principal_idx,
        "prep_sample_idx": prep_sample_idx,
        "mask_idx": mask_idx,
        "reference_idx": reference_idx,
        "database": database,
    }


async def _seed_reference(pool, principal_idx: int, *, status: str = "active") -> int:
    return await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $2, $3) RETURNING reference_idx",
        f"sylph-profile-{uuid.uuid4()}",
        status,
        principal_idx,
    )


_BUILD_TICKETS = itertools.count(1_000_000)


async def _seed_database(
    pool,
    reference_idx: int,
    *,
    k: int = SYLPH_PROFILE_K,
    c: int = SYLPH_PROFILE_C,
    build_ticket: int | None = None,
) -> int:
    """A sylph database row; each is built by a later ticket than the last unless
    `build_ticket` says otherwise."""
    params = {SYLPH_PARAM_K: k, SYLPH_PARAM_C: c, "two_stage": True}
    params[SYLPH_BUILD_TICKET_PARAM] = (
        next(_BUILD_TICKETS) if build_ticket is None else build_ticket
    )
    return await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, $2, $3, $4::jsonb) RETURNING reference_index_idx",
        reference_idx,
        INDEX_TYPE_SYLPH,
        f"/derived/references/{reference_idx}/sylph/{uuid.uuid4().hex}.syl2db",
        json.dumps(params),
    )


async def _seed_ticket(seeded) -> int:
    """A prep_sample-scoped ticket under an action of its own: one non-terminal ticket
    per (scope target, action) is admitted, and tests here need several."""
    action_id = f"sylph-act-{secrets.token_hex(4)}"
    await seeded["pool"].execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, '1.0.0', 'prep_sample', '{}'::text[], $2::jsonb, '{}'::jsonb,"
        "         '[]'::jsonb, 1, 1, '1 minute', NULL, NULL)",
        action_id,
        '{"service": false, "human_roles": ["system_admin"]}',
    )
    return await seeded["pool"].fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  prep_sample_idx)"
        " VALUES ($1, '1.0.0', $2, 'prep_sample', $3) RETURNING work_ticket_idx",
        action_id,
        seeded["principal_idx"],
        seeded["prep_sample_idx"],
    )


def _bound(seeded, **overrides) -> dict:
    return {
        SYLPH_MASK_IDX_BINDING: seeded["mask_idx"],
        SYLPH_REFERENCE_IDX_BINDING: seeded["reference_idx"],
        **overrides,
    }


async def _resolve(seeded, work_ticket_idx: int, **overrides) -> dict:
    return await _resolve_sylph_profile(
        seeded["pool"],
        work_ticket_idx=work_ticket_idx,
        prep_sample_idx=seeded["prep_sample_idx"],
        bound=_bound(seeded, **overrides),
    )


async def _dispatch(seeded, work_ticket_idx: int, **overrides) -> dict:
    """The runner's pre-loop sequence for one dispatch: resolve, then mint and record
    the processing on the ticket."""
    bound = _bound(seeded, **overrides)
    bound.update(await _resolve(seeded, work_ticket_idx, **overrides))
    bound.update(
        await _mint_processing_idx(
            seeded["pool"],
            action_id=_ACTION_ID,
            action_version=_ACTION_VERSION,
            bound=bound,
            profiles_sylph=True,
            work_ticket_idx=work_ticket_idx,
        )
    )
    return bound


async def _bad_input(coro) -> str:
    with pytest.raises(BackendFailure) as exc:
        await coro
    assert exc.value.kind == FailureKind.BAD_INPUT
    return exc.value.reason


async def test_resolve_binds_the_newest_database(seeded):
    newer = await _seed_database(seeded["pool"], seeded["reference_idx"])
    bindings = await _resolve(seeded, await _seed_ticket(seeded))
    assert bindings[SYLPH_REFERENCE_INDEX_IDX_BINDING] == newer
    path = await seeded["pool"].fetchval(
        "SELECT fs_path FROM qiita.reference_index WHERE reference_index_idx = $1", newer
    )
    assert bindings[SYLPH_INDEX_PATH_BINDING] == path


async def test_resolve_records_the_consumed_mask_on_the_ticket(seeded):
    ticket = await _seed_ticket(seeded)
    await _resolve(seeded, ticket)
    recorded = await seeded["pool"].fetchval(
        "SELECT mask_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
    )
    assert recorded == seeded["mask_idx"]


async def test_processing_params_name_the_mask_reference_database_and_settings(seeded):
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    params = await seeded["pool"].fetchval(
        "SELECT params FROM qiita.processing WHERE processing_idx = $1", bound["processing_idx"]
    )
    params = json.loads(params) if isinstance(params, str) else params
    assert params == {
        "workflow": _ACTION_ID,
        "version": _ACTION_VERSION,
        SYLPH_MASK_IDX_BINDING: seeded["mask_idx"],
        SYLPH_REFERENCE_IDX_BINDING: seeded["reference_idx"],
        SYLPH_REFERENCE_INDEX_IDX_BINDING: seeded["database"],
        **SYLPH_PROFILE_SETTINGS,
    }


async def test_a_ticket_keeps_its_database_across_dispatches(seeded):
    """A database built after a ticket's first dispatch does not move it: the redrive
    resolves the database its processing names and re-mints the same processing. A new
    ticket takes the newer database, and is a different run."""
    ticket = await _seed_ticket(seeded)
    first = await _dispatch(seeded, ticket)
    newer = await _seed_database(seeded["pool"], seeded["reference_idx"])
    again = await _dispatch(seeded, ticket)
    assert again[SYLPH_REFERENCE_INDEX_IDX_BINDING] == seeded["database"]
    assert again["processing_idx"] == first["processing_idx"]
    other = await _dispatch(seeded, await _seed_ticket(seeded))
    assert other[SYLPH_REFERENCE_INDEX_IDX_BINDING] == newer
    assert other["processing_idx"] != first["processing_idx"]


async def test_same_inputs_on_another_ticket_are_the_same_run(seeded):
    first = await _dispatch(seeded, await _seed_ticket(seeded))
    second = await _dispatch(seeded, await _seed_ticket(seeded))
    assert second["processing_idx"] == first["processing_idx"]


async def test_refuses_without_a_mask(seeded):
    reason = await _bad_input(
        _resolve_sylph_profile(
            seeded["pool"],
            work_ticket_idx=await _seed_ticket(seeded),
            prep_sample_idx=seeded["prep_sample_idx"],
            bound={SYLPH_REFERENCE_IDX_BINDING: seeded["reference_idx"]},
        )
    )
    assert SYLPH_MASK_IDX_BINDING in reason


async def test_refuses_a_mask_not_completed_for_the_sample(seeded):
    pool = seeded["pool"]
    pending = await seed_legacy_mask_definition(
        pool,
        params={
            "filter_workflow": "read-mask",
            "filter_version": "1.0.0",
            "s": secrets.token_hex(4),
        },
        created_by_idx=seeded["principal_idx"],
    )
    async with pool.acquire() as conn, conn.transaction():
        await create_mask_sample_pending(
            conn, mask_idx=pending, prep_sample_idxs=[seeded["prep_sample_idx"]]
        )
    reason = await _bad_input(
        _resolve(seeded, await _seed_ticket(seeded), **{SYLPH_MASK_IDX_BINDING: pending})
    )
    assert f"{SYLPH_MASK_IDX_BINDING} {pending} is not masked-complete" in reason


async def test_refuses_a_reference_with_no_database(seeded):
    bare = await _seed_reference(seeded["pool"], seeded["principal_idx"])
    reason = await _bad_input(
        _resolve(seeded, await _seed_ticket(seeded), **{SYLPH_REFERENCE_IDX_BINDING: bare})
    )
    assert "has no sylph database" in reason
    name, version = await seeded["pool"].fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", bare
    )
    # A user submits sylph-profile, so the refusal names the reference as they do.
    assert f"reference {name} {version} has no sylph database" in reason
    assert f"reference {bare} " not in reason


async def test_refuses_a_reference_that_is_not_active(seeded):
    indexing = await _seed_reference(seeded["pool"], seeded["principal_idx"], status="indexing")
    await _seed_database(seeded["pool"], indexing)
    reason = await _bad_input(
        _resolve(seeded, await _seed_ticket(seeded), **{SYLPH_REFERENCE_IDX_BINDING: indexing})
    )
    assert "must be 'active'" in reason


async def test_refuses_a_database_built_below_the_profile_rate(seeded, caplog):
    """A database below the reads' c ends the process inside sylph (duckdb-miint#566),
    so it is refused here."""
    low = await _seed_database(seeded["pool"], seeded["reference_idx"], c=10)
    with caplog.at_level("WARNING", logger="qiita_control_plane.runner"):
        reason = await _bad_input(_resolve(seeded, await _seed_ticket(seeded)))
    # The reason names the reference; the log names the row, for the operator.
    assert f"reference_index_idx={low} was built at" in caplog.text
    label = await _reference_label_of(seeded)
    assert (
        f"the sylph database this ticket uses, of reference {label}, was built at"
        f" k={SYLPH_PROFILE_K}, c=10"
    ) in reason


async def test_refuses_a_database_built_at_another_k(seeded):
    """sylph ends the process on a k mismatch too (its `get_stats` exits on either)."""
    await _seed_database(seeded["pool"], seeded["reference_idx"], k=21)
    reason = await _bad_input(_resolve(seeded, await _seed_ticket(seeded)))
    label = await _reference_label_of(seeded)
    assert f"the sylph database this ticket uses, of reference {label}, was built at k=21" in (
        reason
    )


async def _reference_label_of(seeded) -> str:
    """`name version` of the seeded reference, how a failure reason names it."""
    name, version = await seeded["pool"].fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1",
        seeded["reference_idx"],
    )
    return f"{name} {version}"


async def test_gate_pending_then_completed(seeded):
    pool = seeded["pool"]
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": seeded["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_PENDING
    await finalize_sylph_sample_gate(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED
    # A later dispatch of the same identity leaves a completed row as it is.
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED


async def test_no_data_closes_a_pending_row_and_reopens_on_the_next_run(seeded):
    pool = seeded["pool"]
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": seeded["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    await _record_sylph_gate_no_data(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_NO_DATA
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_PENDING


async def test_no_data_leaves_a_completed_row(seeded):
    pool = seeded["pool"]
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": seeded["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    await finalize_sylph_sample_gate(pool, **key)
    await _record_sylph_gate_no_data(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED


async def test_finalize_refuses_a_missing_gate_row(seeded):
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    with pytest.raises(RuntimeError, match="sylph_sample gate row missing"):
        await finalize_sylph_sample_gate(
            seeded["pool"],
            processing_idx=bound["processing_idx"],
            prep_sample_idx=seeded["prep_sample_idx"],
        )


async def _qms(pool, processing_idx: int) -> list:
    return await pool.fetch(
        "SELECT prep_sample_idx, export_id, created_by_idx FROM qiita.exported_identifier"
        " WHERE processing_idx = $1 AND NOT retired",
        processing_idx,
    )


async def test_the_mint_refuses_a_sample_its_gate_has_not_completed(seeded):
    pool = seeded["pool"]
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": seeded["prep_sample_idx"]}
    mint = {**key, "created_by_idx": seeded["principal_idx"]}
    with pytest.raises(RuntimeError, match="is missing, not completed"):
        await mint_sylph_identifiers(pool, **mint)
    await _create_sylph_gate_pending(pool, **key)
    with pytest.raises(RuntimeError, match="is pending, not completed"):
        await mint_sylph_identifiers(pool, **mint)
    await _record_sylph_gate_no_data(pool, **key)
    with pytest.raises(RuntimeError, match="is no_data, not completed"):
        await mint_sylph_identifiers(pool, **mint)
    assert await _qms(pool, key["processing_idx"]) == []


async def test_the_mint_names_a_completed_sample_once(seeded):
    pool = seeded["pool"]
    bound = await _dispatch(seeded, await _seed_ticket(seeded))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": seeded["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    await finalize_sylph_sample_gate(pool, **key)
    mint = {**key, "created_by_idx": seeded["principal_idx"]}
    await mint_sylph_identifiers(pool, **mint)
    [qm] = await _qms(pool, key["processing_idx"])
    assert qm["prep_sample_idx"] == seeded["prep_sample_idx"]
    assert qm["created_by_idx"] == seeded["principal_idx"]
    # A retried step mints nothing new and keeps the handle.
    await mint_sylph_identifiers(pool, **mint)
    assert await _qms(pool, key["processing_idx"]) == [qm]


async def test_accepts_a_database_built_above_the_profile_rate(seeded):
    """The refusal is of a database below the reads' c; a coarser one profiles."""
    coarse = await _seed_database(seeded["pool"], seeded["reference_idx"], c=2 * SYLPH_PROFILE_C)
    bindings = await _resolve(seeded, await _seed_ticket(seeded))
    assert bindings[SYLPH_REFERENCE_INDEX_IDX_BINDING] == coarse


async def test_a_profiled_reference_cannot_be_deleted(seeded):
    """A sylph run names its reference only in its processing params (the ticket is
    prep_sample-scoped), and its lake rows are keyed on the reference's genomes."""
    await assert_reference_deletable(seeded["pool"], seeded["reference_idx"], force=True)
    await _dispatch(seeded, await _seed_ticket(seeded))
    with pytest.raises(ReferenceDeleteBlocked, match="sylph profile run") as exc:
        await assert_reference_deletable(seeded["pool"], seeded["reference_idx"], force=True)
    assert exc.value.sylph_profiles == 1


async def test_float_rendered_ids_are_the_same_run(seeded):
    """`type: integer` admits `42.0`; a mask and reference sent that way resolve, and
    hash to the same processing as the ints."""
    ints = await _dispatch(seeded, await _seed_ticket(seeded))
    floats = await _dispatch(
        seeded,
        await _seed_ticket(seeded),
        **{
            SYLPH_MASK_IDX_BINDING: float(seeded["mask_idx"]),
            SYLPH_REFERENCE_IDX_BINDING: float(seeded["reference_idx"]),
        },
    )
    assert floats["processing_idx"] == ints["processing_idx"]
    assert floats[SYLPH_MASK_IDX_BINDING] == seeded["mask_idx"]


async def test_consume_mask_reads_an_integral_float_as_its_int(seeded):
    """The shared consumed-mask helper, as align-denovo calls it: `99.0` is the mask
    `99`, and a fractional value is refused."""
    ticket = await _seed_ticket(seeded)
    got = await _consume_mask(
        seeded["pool"],
        work_ticket_idx=ticket,
        prep_sample_idx=seeded["prep_sample_idx"],
        bound={"align_mask_idx": float(seeded["mask_idx"])},
        binding="align_mask_idx",
        purpose="which of the prep_sample's reads are aligned",
    )
    assert got == seeded["mask_idx"] and type(got) is int
    reason = await _bad_input(
        _consume_mask(
            seeded["pool"],
            work_ticket_idx=ticket,
            prep_sample_idx=seeded["prep_sample_idx"],
            bound={"align_mask_idx": seeded["mask_idx"] + 0.5},
            binding="align_mask_idx",
            purpose="which of the prep_sample's reads are aligned",
        )
    )
    assert "must be a positive integer" in reason


async def test_the_newest_build_ticket_wins_over_a_later_registration(seeded):
    """A redrive of an older build ticket registers its database after a newer build's;
    the newer build ticket's database is still the one a new profile takes."""
    pool, ref = seeded["pool"], seeded["reference_idx"]
    newer = await _seed_database(pool, ref, build_ticket=9_000_000_002)
    await _seed_database(pool, ref, build_ticket=9_000_000_001)
    bindings = await _resolve(seeded, await _seed_ticket(seeded))
    assert bindings[SYLPH_REFERENCE_INDEX_IDX_BINDING] == newer


async def test_a_database_without_its_build_ticket_fails_loud(seeded, caplog):
    """The error names the reference; the log names the row, for the operator."""
    pool, ref = seeded["pool"], seeded["reference_idx"]
    broken = await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, $2, '/x.syl2db', $3::jsonb) RETURNING reference_index_idx",
        ref,
        INDEX_TYPE_SYLPH,
        json.dumps({SYLPH_PARAM_K: SYLPH_PROFILE_K, SYLPH_PARAM_C: SYLPH_PROFILE_C}),
    )
    with (
        caplog.at_level("ERROR", logger="qiita_control_plane.runner"),
        pytest.raises(RuntimeError, match="records no work_ticket_idx") as exc_info,
    ):
        await _resolve(seeded, await _seed_ticket(seeded))
    assert f"reference {await _reference_label_of(seeded)} records" in str(exc_info.value)
    assert f"reference_index_idx={broken} records no work_ticket_idx" in caplog.text


async def test_a_redispatch_waits_out_a_removal_of_its_database(seeded):
    """A removal holds the database row `FOR UPDATE` while the orchestrator deletes the
    file (`delete_sylph_database`); a dispatch fixed to that database waits for it, and
    once the delete commits finds no row instead of the path of a deleted file."""
    pool = seeded["pool"]
    older = seeded["database"]
    await _seed_database(pool, seeded["reference_idx"])
    async with pool.acquire() as remover:
        tx = remover.transaction()
        await tx.start()
        try:
            await remover.execute(
                "SELECT 1 FROM qiita.reference_index WHERE reference_index_idx = $1 FOR UPDATE",
                older,
            )
            lookup = asyncio.create_task(
                _resolve_sylph_database(
                    pool,
                    reference_idx=seeded["reference_idx"],
                    fixed_reference_index_idx=older,
                )
            )
            await asyncio.sleep(0.5)
            assert not lookup.done()
            await remover.execute(
                "DELETE FROM qiita.reference_index WHERE reference_index_idx = $1", older
            )
        finally:
            await tx.commit()
    message = await _bad_input(lookup)
    assert "no longer exists" in message

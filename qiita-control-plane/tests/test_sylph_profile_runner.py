"""DB tests for the sylph-profile pre-loop resolution, its processing identity, and the
qiita.sylph_sample gate.

What a sylph ticket must have settled before its first step runs: the mask completed
for the sample, a database built at the rate `sylph_profile` reads, and a run identity
that names that database, fixed for the ticket's later dispatches. Then the gate's
three writes.
"""

from __future__ import annotations

import json
import secrets
import uuid

import pytest
import pytest_asyncio
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.sylph_constants import (
    SYLPH_INDEX_PATH_BINDING,
    SYLPH_MASK_IDX_BINDING,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_SETTINGS,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from qiita_control_plane.actions.library import finalize_sylph_sample_gate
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
from qiita_control_plane.runner._processing import _mint_processing_idx
from qiita_control_plane.runner._sylph import (
    _create_sylph_gate_pending,
    _record_sylph_gate_no_data,
    _resolve_sylph_profile,
)
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_legacy_mask_definition,
    seed_user_principal,
)

pytestmark = pytest.mark.db

_ACTION_ID = "sylph-profile"
_ACTION_VERSION = "1.0.0"


@pytest_asyncio.fixture
async def sample(postgres_pool):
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


async def _seed_database(pool, reference_idx: int, *, c: int = SYLPH_PROFILE_C) -> int:
    return await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, $2, $3, $4::jsonb) RETURNING reference_index_idx",
        reference_idx,
        INDEX_TYPE_SYLPH,
        f"/derived/references/{reference_idx}/sylph/{uuid.uuid4().hex}.syl2db",
        json.dumps({"k": 31, "c": c, "two_stage": True}),
    )


async def _seed_ticket(sample) -> int:
    """A prep_sample-scoped ticket under an action of its own: one non-terminal ticket
    per (scope target, action) is admitted, and tests here need several."""
    action_id = f"sylph-act-{secrets.token_hex(4)}"
    await sample["pool"].execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, '1.0.0', 'prep_sample', '{}'::text[], $2::jsonb, '{}'::jsonb,"
        "         '[]'::jsonb, 1, 1, '1 minute', NULL, NULL)",
        action_id,
        '{"service": false, "human_roles": ["system_admin"]}',
    )
    return await sample["pool"].fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  prep_sample_idx)"
        " VALUES ($1, '1.0.0', $2, 'prep_sample', $3) RETURNING work_ticket_idx",
        action_id,
        sample["principal_idx"],
        sample["prep_sample_idx"],
    )


def _bound(sample, **overrides) -> dict:
    return {
        SYLPH_MASK_IDX_BINDING: sample["mask_idx"],
        SYLPH_REFERENCE_IDX_BINDING: sample["reference_idx"],
        **overrides,
    }


async def _resolve(sample, work_ticket_idx: int, **overrides) -> dict:
    return await _resolve_sylph_profile(
        sample["pool"],
        work_ticket_idx=work_ticket_idx,
        prep_sample_idx=sample["prep_sample_idx"],
        bound=_bound(sample, **overrides),
    )


async def _dispatch(sample, work_ticket_idx: int) -> dict:
    """The runner's pre-loop sequence for one dispatch: resolve, then mint and record
    the processing on the ticket."""
    bound = _bound(sample)
    bound.update(await _resolve(sample, work_ticket_idx))
    bound.update(
        await _mint_processing_idx(
            sample["pool"],
            action_id=_ACTION_ID,
            action_version=_ACTION_VERSION,
            bound=bound,
            work_ticket_idx=work_ticket_idx,
        )
    )
    return bound


async def _bad_input(coro) -> str:
    with pytest.raises(BackendFailure) as exc:
        await coro
    assert exc.value.kind == FailureKind.BAD_INPUT
    return exc.value.reason


async def test_resolve_binds_the_newest_database(sample):
    newer = await _seed_database(sample["pool"], sample["reference_idx"])
    bindings = await _resolve(sample, await _seed_ticket(sample))
    assert bindings[SYLPH_REFERENCE_INDEX_IDX_BINDING] == newer
    path = await sample["pool"].fetchval(
        "SELECT fs_path FROM qiita.reference_index WHERE reference_index_idx = $1", newer
    )
    assert bindings[SYLPH_INDEX_PATH_BINDING] == path


async def test_resolve_records_the_consumed_mask_on_the_ticket(sample):
    ticket = await _seed_ticket(sample)
    await _resolve(sample, ticket)
    recorded = await sample["pool"].fetchval(
        "SELECT mask_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
    )
    assert recorded == sample["mask_idx"]


async def test_processing_params_name_the_mask_reference_database_and_settings(sample):
    bound = await _dispatch(sample, await _seed_ticket(sample))
    params = await sample["pool"].fetchval(
        "SELECT params FROM qiita.processing WHERE processing_idx = $1", bound["processing_idx"]
    )
    params = json.loads(params) if isinstance(params, str) else params
    assert params == {
        "workflow": _ACTION_ID,
        "version": _ACTION_VERSION,
        SYLPH_MASK_IDX_BINDING: sample["mask_idx"],
        SYLPH_REFERENCE_IDX_BINDING: sample["reference_idx"],
        SYLPH_REFERENCE_INDEX_IDX_BINDING: sample["database"],
        **SYLPH_PROFILE_SETTINGS,
    }


async def test_a_ticket_keeps_its_database_across_dispatches(sample):
    """A database built after a ticket's first dispatch does not move it: the redrive
    resolves the database its processing names and re-mints the same processing. A new
    ticket takes the newer database, and is a different run."""
    ticket = await _seed_ticket(sample)
    first = await _dispatch(sample, ticket)
    newer = await _seed_database(sample["pool"], sample["reference_idx"])
    again = await _dispatch(sample, ticket)
    assert again[SYLPH_REFERENCE_INDEX_IDX_BINDING] == sample["database"]
    assert again["processing_idx"] == first["processing_idx"]
    other = await _dispatch(sample, await _seed_ticket(sample))
    assert other[SYLPH_REFERENCE_INDEX_IDX_BINDING] == newer
    assert other["processing_idx"] != first["processing_idx"]


async def test_same_inputs_on_another_ticket_are_the_same_run(sample):
    first = await _dispatch(sample, await _seed_ticket(sample))
    second = await _dispatch(sample, await _seed_ticket(sample))
    assert second["processing_idx"] == first["processing_idx"]


async def test_refuses_without_a_mask(sample):
    reason = await _bad_input(
        _resolve_sylph_profile(
            sample["pool"],
            work_ticket_idx=await _seed_ticket(sample),
            prep_sample_idx=sample["prep_sample_idx"],
            bound={SYLPH_REFERENCE_IDX_BINDING: sample["reference_idx"]},
        )
    )
    assert SYLPH_MASK_IDX_BINDING in reason


async def test_refuses_a_mask_not_completed_for_the_sample(sample):
    pool = sample["pool"]
    pending = await seed_legacy_mask_definition(
        pool,
        params={
            "filter_workflow": "read-mask",
            "filter_version": "1.0.0",
            "s": secrets.token_hex(4),
        },
        created_by_idx=sample["principal_idx"],
    )
    async with pool.acquire() as conn, conn.transaction():
        await create_mask_sample_pending(
            conn, mask_idx=pending, prep_sample_idxs=[sample["prep_sample_idx"]]
        )
    reason = await _bad_input(
        _resolve(sample, await _seed_ticket(sample), **{SYLPH_MASK_IDX_BINDING: pending})
    )
    assert f"{SYLPH_MASK_IDX_BINDING} {pending} is not masked-complete" in reason


async def test_refuses_a_reference_with_no_database(sample):
    bare = await _seed_reference(sample["pool"], sample["principal_idx"])
    reason = await _bad_input(
        _resolve(sample, await _seed_ticket(sample), **{SYLPH_REFERENCE_IDX_BINDING: bare})
    )
    assert "has no sylph database" in reason


async def test_refuses_a_reference_that_is_not_active(sample):
    indexing = await _seed_reference(sample["pool"], sample["principal_idx"], status="indexing")
    await _seed_database(sample["pool"], indexing)
    reason = await _bad_input(
        _resolve(sample, await _seed_ticket(sample), **{SYLPH_REFERENCE_IDX_BINDING: indexing})
    )
    assert "must be 'active'" in reason


async def test_refuses_a_database_built_below_the_profile_rate(sample):
    """A database below the reads' c ends the process inside sylph (duckdb-miint#566),
    so it is refused here."""
    low = await _seed_database(sample["pool"], sample["reference_idx"], c=10)
    reason = await _bad_input(_resolve(sample, await _seed_ticket(sample)))
    assert f"sylph database {low} was built at c=10" in reason


async def test_gate_pending_then_completed(sample):
    pool = sample["pool"]
    bound = await _dispatch(sample, await _seed_ticket(sample))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": sample["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_PENDING
    await finalize_sylph_sample_gate(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED
    # A later dispatch of the same identity leaves a completed row as it is.
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED


async def test_no_data_closes_a_pending_row_and_reopens_on_the_next_run(sample):
    pool = sample["pool"]
    bound = await _dispatch(sample, await _seed_ticket(sample))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": sample["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    await _record_sylph_gate_no_data(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_NO_DATA
    await _create_sylph_gate_pending(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_PENDING


async def test_no_data_leaves_a_completed_row(sample):
    pool = sample["pool"]
    bound = await _dispatch(sample, await _seed_ticket(sample))
    key = {"processing_idx": bound["processing_idx"], "prep_sample_idx": sample["prep_sample_idx"]}
    await _create_sylph_gate_pending(pool, **key)
    await finalize_sylph_sample_gate(pool, **key)
    await _record_sylph_gate_no_data(pool, **key)
    assert await fetch_sylph_sample_state(pool, **key) == SYLPH_SAMPLE_COMPLETED


async def test_finalize_refuses_a_missing_gate_row(sample):
    bound = await _dispatch(sample, await _seed_ticket(sample))
    with pytest.raises(RuntimeError, match="sylph_sample gate row missing"):
        await finalize_sylph_sample_gate(
            sample["pool"],
            processing_idx=bound["processing_idx"],
            prep_sample_idx=sample["prep_sample_idx"],
        )


async def test_accepts_a_database_built_above_the_profile_rate(sample):
    """sylph refuses only a database below the reads' c; a coarser one profiles."""
    coarse = await _seed_database(sample["pool"], sample["reference_idx"], c=2 * SYLPH_PROFILE_C)
    bindings = await _resolve(sample, await _seed_ticket(sample))
    assert bindings[SYLPH_REFERENCE_INDEX_IDX_BINDING] == coarse

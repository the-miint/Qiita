"""The krepp build lifecycle in Postgres: the reference_index columns and constraints
the krepp_index_lifecycle migration adds, `register_index`'s krepp refusals, the
state changes in `repositories.reference_index`, and the reference-delete gate."""

import asyncio
import json
import uuid

import asyncpg
import pytest
from qiita_common.backend_failure import BackendFailure
from qiita_common.krepp import (
    KREPP_LIBRARY,
    PLACEMENT_BUILD_IDX_BINDING,
    PLACEMENT_BUILD_PATH_BINDING,
    PLACEMENT_BUILD_SUMS_SHA256_BINDING,
    PLACEMENT_REFERENCE_IDX_BINDING,
)
from qiita_common.models import (
    INDEX_TYPE_KREPP,
    NODE_CACHED_INDEX_TYPES,
    SHA256SUMS_SHA256_PARAM,
    ReferenceIndexState,
    ReferenceStatus,
    ScopeTargetKind,
    WorkTicketState,
)
from qiita_common.placement_constants import (
    CAP_FRACTION_BINDING,
    PLACEMENT_PROCESSING_IDX_BINDING,
    PLACEMENT_PROCESSING_VERSION,
    PLACEMENT_PROCESSING_WORKFLOW,
    PLACEMENT_SETTING_BINDINGS,
    PLACER_VERSION_BINDING,
)
from qiita_common.testing.library_version import library_version_stub

from qiita_control_plane.actions.library import register_index
from qiita_control_plane.actions.reference import (
    ReferenceDeleteBlocked,
    assert_reference_deletable,
)
from qiita_control_plane.repositories.reference_index import (
    KreppBuildTransitionRefused,
    activate_krepp_build,
    remove_krepp_build,
    removed_build_of_ticket,
)
from qiita_control_plane.runner import _resolve_reference_index_path
from qiita_control_plane.runner._placement import (
    _mint_placement_processing,
    _resolve_placement_build,
)

pytestmark = pytest.mark.db

_ACTION_ID = "krepp-lifecycle-test"
_VERSION = "1.0.0"


@pytest.fixture
async def world(postgres_pool):
    pool = postgres_pool
    principal_idx = await pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    reference_idx = await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"krepp-lifecycle-{uuid.uuid4().hex[:8]}",
        principal_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await pool.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status)"
        " VALUES ($1, $2, $4, '{}'::text[], $3::jsonb, '{}'::jsonb, '[]'::jsonb,"
        "         1, 1, '1 minute', NULL, NULL)"
        " ON CONFLICT (action_id, version) DO NOTHING",
        _ACTION_ID,
        _VERSION,
        '{"service": false, "human_roles": ["system_admin"]}',
        ScopeTargetKind.REFERENCE,
    )
    yield {"pool": pool, "principal_idx": principal_idx, "reference_idx": reference_idx}
    await pool.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx)
    await pool.execute("DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx)
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


def _params(sums: str) -> dict:
    return {SHA256SUMS_SHA256_PARAM: sums, "m": 4}


async def _register(world, label: str, sums: str = "a" * 64) -> int:
    return await register_index(
        world["pool"],
        reference_idx=world["reference_idx"],
        index_type=INDEX_TYPE_KREPP,
        fs_path=f"references/{world['reference_idx']}/krepp/{label}",
        params=_params(sums),
        state=ReferenceIndexState.REGISTERED,
    )


async def _state(pool, reference_index_idx: int) -> str:
    return await pool.fetchval(
        "SELECT state FROM qiita.reference_index WHERE reference_index_idx = $1",
        reference_index_idx,
    )


async def _activate(pool, reference_index_idx: int):
    async with pool.acquire() as conn, conn.transaction():
        return await activate_krepp_build(conn, reference_index_idx)


async def test_two_changes_to_one_reference_take_turns(world):
    """A second activation on the reference waits for the first to commit, then sees
    its result: the first build is the one it retires."""
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    async with pool.acquire() as first:
        tx = first.transaction()
        await tx.start()
        await activate_krepp_build(first, a)
        second = asyncio.create_task(_activate(pool, b))
        await asyncio.sleep(0.5)
        assert not second.done()
        await tx.commit()
    change = await asyncio.wait_for(second, timeout=10)
    assert change.retired_reference_index_idx == a


async def _remove(pool, reference_index_idx: int):
    async with pool.acquire() as conn, conn.transaction():
        return await remove_krepp_build(conn, reference_index_idx)


async def _ticket(world, reference_index_idx: int | None, state: WorkTicketState) -> int:
    # A failed ticket carries its failure columns (work_ticket_failure_consistent).
    failed = state == WorkTicketState.FAILED
    return await world["pool"].fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        " scope_target_kind, reference_idx, action_context, state, reference_index_idx,"
        " failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, $10, $4, '{}'::jsonb, $5, $6,"
        " $7::qiita.failure_type, $8::qiita.work_ticket_failure_stage, $9)"
        " RETURNING work_ticket_idx",
        _ACTION_ID,
        _VERSION,
        world["principal_idx"],
        world["reference_idx"],
        state,
        reference_index_idx,
        "permanent" if failed else None,
        "submission" if failed else None,
        "test" if failed else None,
        ScopeTargetKind.REFERENCE,
    )


# --- schema -----------------------------------------------------------------


async def test_existing_index_types_default_to_active(world):
    pool = world["pool"]
    idx = await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, 'rype', '/srv/x.ryxdi', '{}'::jsonb) RETURNING reference_index_idx",
        world["reference_idx"],
    )
    state = await pool.fetchval(
        "SELECT state FROM qiita.reference_index WHERE reference_index_idx = $1", idx
    )
    assert state == ReferenceIndexState.ACTIVE


async def test_two_krepp_rows_cannot_name_one_folder(world):
    """Node-cache copies are deleted by path, so a second row naming the same folder
    would let removing one delete the other's copies."""
    pool = world["pool"]
    await _register(world, "a", "a" * 64)
    with pytest.raises(asyncpg.UniqueViolationError):
        await pool.execute(
            "INSERT INTO qiita.reference_index"
            " (reference_idx, index_type, fs_path, params, state)"
            " VALUES ($1, $2, $3, '{}'::jsonb, $4)",
            world["reference_idx"],
            INDEX_TYPE_KREPP,
            f"references/{world['reference_idx']}/krepp/a",
            ReferenceIndexState.REGISTERED,
        )


@pytest.mark.parametrize("index_type", sorted(NODE_CACHED_INDEX_TYPES))
async def test_a_node_cached_path_is_relative(world, index_type):
    """Every NODE_CACHED_INDEX_TYPES row's fs_path is relative to PATH_DERIVED; the
    CHECK must cover each type listed there. The row is otherwise valid (only krepp
    takes a lifecycle state), so the path CHECK is the one that refuses it."""
    state = (
        ReferenceIndexState.REGISTERED
        if index_type == INDEX_TYPE_KREPP
        else ReferenceIndexState.ACTIVE
    )
    with pytest.raises(asyncpg.CheckViolationError, match="path_is_relative"):
        await world["pool"].execute(
            "INSERT INTO qiita.reference_index"
            " (reference_idx, index_type, fs_path, params, state)"
            " VALUES ($1, $2, '/srv/x/a', '{}'::jsonb, $3)",
            world["reference_idx"],
            index_type,
            state,
        )


@pytest.mark.parametrize(
    "state",
    [ReferenceIndexState.REGISTERED, ReferenceIndexState.RETIRED, ReferenceIndexState.REMOVED],
)
async def test_only_krepp_leaves_active(world, state):
    with pytest.raises(asyncpg.CheckViolationError):
        await world["pool"].execute(
            "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params, state)"
            " VALUES ($1, 'rype', '/srv/x.ryxdi', '{}'::jsonb, $2)",
            world["reference_idx"],
            state,
        )


@pytest.mark.parametrize("state", [ReferenceIndexState.ACTIVE, ReferenceIndexState.RETIRED])
async def test_register_index_writes_krepp_registered_only(world, state):
    with pytest.raises(ValueError, match="registered"):
        await register_index(
            world["pool"],
            reference_idx=world["reference_idx"],
            index_type=INDEX_TYPE_KREPP,
            fs_path=f"references/{world['reference_idx']}/krepp/x",
            params=_params("c" * 64),
            state=state,
        )


async def test_one_active_krepp_build_per_reference(world):
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    await world["pool"].execute(
        "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
        a,
        ReferenceIndexState.ACTIVE,
    )
    with pytest.raises(asyncpg.UniqueViolationError):
        await world["pool"].execute(
            "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
            b,
            ReferenceIndexState.ACTIVE,
        )


async def test_deleting_a_build_row_detaches_its_tickets(world):
    pool = world["pool"]
    build = await _register(world, "a")
    ticket = await _ticket(world, build, WorkTicketState.COMPLETED)
    await pool.execute("DELETE FROM qiita.reference_index WHERE reference_index_idx = $1", build)
    assert (
        await pool.fetchval(
            "SELECT reference_index_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
        )
        is None
    )


# --- register_index -----------------------------------------------------------


async def test_register_krepp_writes_registered_and_is_idempotent(world):
    first = await _register(world, "a")
    again = await _register(world, "a")
    assert first == again
    assert await _state(world["pool"], first) == ReferenceIndexState.REGISTERED


async def test_register_krepp_refuses_changed_params(world):
    await _register(world, "a", "a" * 64)
    with pytest.raises(ValueError, match="different params"):
        await _register(world, "a", "c" * 64)


@pytest.mark.parametrize("state", [ReferenceIndexState.RETIRED, ReferenceIndexState.REMOVED])
async def test_register_krepp_refuses_a_retired_or_removed_build(world, state):
    build = await _register(world, "a")
    await world["pool"].execute(
        "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1",
        build,
        state,
    )
    with pytest.raises(ValueError, match=state):
        await _register(world, "a")


async def test_register_non_krepp_ignores_params_on_replay(world):
    """The krepp refusal does not reach other types: a host minimap2 build re-registers
    a fixed path with whatever params its replay carries."""
    kwargs = {
        "reference_idx": world["reference_idx"],
        "index_type": "minimap2",
        "fs_path": "/derived/x.mmi",
    }
    first = await register_index(world["pool"], params={"preset": "a"}, **kwargs)
    again = await register_index(world["pool"], params={"preset": "b"}, **kwargs)
    assert first == again


async def test_generic_resolver_refuses_krepp(world):
    with pytest.raises(RuntimeError, match="krepp"):
        await _resolve_reference_index_path(world["pool"], world["reference_idx"], INDEX_TYPE_KREPP)


# --- activate -----------------------------------------------------------------


async def test_activate_retires_the_previous_build(world):
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    first = await _activate(pool, a)
    assert first.retired_reference_index_idx is None
    second = await _activate(pool, b)
    assert second.retired_reference_index_idx == a
    assert (await _state(pool, a), await _state(pool, b)) == (
        ReferenceIndexState.RETIRED,
        ReferenceIndexState.ACTIVE,
    )


async def test_activate_is_a_no_op_on_the_active_build(world):
    pool = world["pool"]
    a = await _register(world, "a")
    await _activate(pool, a)
    again = await _activate(pool, a)
    assert again.state is ReferenceIndexState.ACTIVE
    assert again.retired_reference_index_idx is None


@pytest.mark.parametrize("state", [ReferenceIndexState.RETIRED, ReferenceIndexState.REMOVED])
async def test_activate_refuses_a_retired_or_removed_build(world, state):
    pool = world["pool"]
    a = await _register(world, "a")
    await pool.execute(
        "UPDATE qiita.reference_index SET state = $2 WHERE reference_index_idx = $1", a, state
    )
    with pytest.raises(KreppBuildTransitionRefused, match="only a registered build"):
        await _activate(pool, a)


# --- remove -------------------------------------------------------------------


async def test_remove_refuses_the_active_build(world):
    a = await _register(world, "a")
    await _activate(world["pool"], a)
    with pytest.raises(KreppBuildTransitionRefused, match="active build"):
        await _remove(world["pool"], a)


@pytest.mark.parametrize(
    "ticket_state",
    [WorkTicketState.PENDING, WorkTicketState.QUEUED, WorkTicketState.PROCESSING],
)
async def test_remove_refuses_while_a_ticket_runs_on_the_build(world, ticket_state):
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    await _activate(pool, a)
    await _activate(pool, b)
    ticket = await _ticket(world, a, ticket_state)
    with pytest.raises(KreppBuildTransitionRefused, match=str(ticket)):
        await _remove(pool, a)
    assert await _state(pool, a) == ReferenceIndexState.RETIRED


@pytest.mark.parametrize(
    "ticket_state",
    [
        WorkTicketState.COMPLETED,
        WorkTicketState.FAILED,
        WorkTicketState.CANCELLED,
        WorkTicketState.NO_DATA,
    ],
)
async def test_remove_allows_finished_tickets_and_keeps_their_build(world, ticket_state):
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    await _activate(pool, a)
    await _activate(pool, b)
    ticket = await _ticket(world, a, ticket_state)
    change = await _remove(pool, a)
    assert change.state is ReferenceIndexState.REMOVED
    assert (
        await pool.fetchval(
            "SELECT reference_index_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
        )
        == a
    )
    async with pool.acquire() as conn, conn.transaction():
        removed = await removed_build_of_ticket(conn, ticket)
        assert (removed["reference_index_idx"], removed["reference_idx"]) == (
            a,
            world["reference_idx"],
        )


async def test_remove_refuses_while_a_cancelled_tickets_reap_is_pending(world):
    """A cancelled ticket's SLURM jobs may still be reading the build until the reap
    that scancels them finishes."""
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    ticket = await _ticket(world, a, WorkTicketState.CANCELLED)
    await pool.execute(
        "UPDATE qiita.work_ticket SET reap_pending_since = now(), reap_note = 'reaping'"
        " WHERE work_ticket_idx = $1",
        ticket,
    )
    with pytest.raises(KreppBuildTransitionRefused, match=str(ticket)):
        await _remove(pool, a)


async def test_remove_ignores_a_cancelled_ticket_whose_reap_finished(world):
    """The other side of the gate: a cancelled ticket with no reap pending, fixed to
    the build, does not hold it."""
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    await _ticket(world, a, WorkTicketState.CANCELLED)
    assert (await _remove(pool, a)).state is ReferenceIndexState.REMOVED


async def test_remove_a_registered_build_that_was_never_activated(world):
    a = await _register(world, "a")
    change = await _remove(world["pool"], a)
    assert change.state is ReferenceIndexState.REMOVED


async def test_removed_build_of_ticket_is_none_for_a_live_build(world):
    pool = world["pool"]
    a = await _register(world, "a")
    await _activate(pool, a)
    ticket = await _ticket(world, a, "failed")
    async with pool.acquire() as conn, conn.transaction():
        assert await removed_build_of_ticket(conn, ticket) is None


# --- reference delete ---------------------------------------------------------


async def test_reference_delete_blocked_by_a_build_not_removed_even_with_force(world):
    await _register(world, "a")
    with pytest.raises(ReferenceDeleteBlocked) as exc:
        await assert_reference_deletable(world["pool"], world["reference_idx"], force=True)
    assert exc.value.krepp_builds == 1
    assert "krepp-index remove" in str(exc.value)


async def test_reference_delete_allowed_once_every_build_is_removed(world):
    a = await _register(world, "a")
    await _remove(world["pool"], a)
    await assert_reference_deletable(world["pool"], world["reference_idx"], force=True)


# --- activate-krepp-build ---------------------------------------------------------


async def test_the_activate_action_activates_a_build_of_the_ticket_reference(world):
    from qiita_control_plane.actions.library import activate_krepp_build_of_reference

    a = await _register(world, "a", "d" * 64)
    await activate_krepp_build_of_reference(world["pool"], world["reference_idx"], a)
    assert await _state(world["pool"], a) == ReferenceIndexState.ACTIVE


async def test_the_activate_action_refuses_another_reference_and_a_non_krepp_row(world):
    from qiita_control_plane.actions.library import activate_krepp_build_of_reference

    pool = world["pool"]
    a = await _register(world, "a", "d" * 64)
    with pytest.raises(ValueError, match="belongs to reference"):
        await activate_krepp_build_of_reference(pool, world["reference_idx"] + 1000, a)
    rype = await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, 'rype', '/srv/y.ryxdi', '{}'::jsonb) RETURNING reference_index_idx",
        world["reference_idx"],
    )
    with pytest.raises(ValueError, match="is not a krepp build"):
        await activate_krepp_build_of_reference(pool, world["reference_idx"], rype)
    assert await _state(pool, a) == ReferenceIndexState.REGISTERED


async def test_an_activate_ticket_runs_to_completed_through_the_runner(world, tmp_path):
    """The shipped `reference-index-activate` workflow has no job step: the runner walks
    its one action and completes the ticket without touching a compute backend."""
    from pathlib import Path

    from qiita_control_plane.actions.loader import load_actions
    from qiita_control_plane.actions.sync import sync_actions
    from qiita_control_plane.runner import run_workflow

    pool = world["pool"]
    workflows_dir = Path(__file__).resolve().parents[2] / "workflows"
    (action,) = [
        a
        for a in load_actions(workflows_dir)
        if (a.action_id, a.version) == ("reference-index-activate", "1.0.0")
    ]
    async with pool.acquire() as conn:
        await sync_actions(conn, [action])
    a = await _register(world, "a", "d" * 64)
    ticket = await pool.fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        " scope_target_kind, reference_idx, action_context, state)"
        " VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)"
        " RETURNING work_ticket_idx",
        action.action_id,
        action.version,
        world["principal_idx"],
        ScopeTargetKind.REFERENCE,
        world["reference_idx"],
        f'{{"reference_index_idx": {a}}}',
        WorkTicketState.PENDING,
    )
    await run_workflow(
        ticket,
        pool,
        object(),  # type: ignore[arg-type]  # an attribute read on it fails the test
        signing_key=b"\x00" * 32,
        data_plane_url="grpc://unused:0",
        work_ticket_workspace_root=tmp_path / "ws",
        upload_staging_root=tmp_path / "uploads",
        poll_interval_seconds=0,
    )
    state = await pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
    )
    assert state == WorkTicketState.COMPLETED
    assert await _state(pool, a) == ReferenceIndexState.ACTIVE


# --- the build a placement ticket is fixed to -----------------------------------


async def _resolve(
    world, ticket: int, reference_idx: int | None = None, prep_sample_idx: int = -1
) -> dict:
    return await _resolve_placement_build(
        world["pool"],
        work_ticket_idx=ticket,
        prep_sample_idx=prep_sample_idx,
        bound={PLACEMENT_REFERENCE_IDX_BINDING: reference_idx or world["reference_idx"]},
    )


async def _fixed_build(pool, ticket: int) -> int | None:
    return await pool.fetchval(
        "SELECT reference_index_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
    )


async def test_a_placement_ticket_is_fixed_to_the_active_build_once(world, monkeypatch):
    """The first resolution fixes the ticket to the active build; a later one, after
    another build is activated, still binds the first. The placer version is the
    control plane's linked krepp."""
    monkeypatch.setattr(
        "qiita_control_plane.runner._placement.staged_library_version",
        library_version_stub(KREPP_LIBRARY, "v0.12.3"),
    )
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    await _activate(pool, a)
    ticket = await _ticket(world, None, WorkTicketState.PROCESSING)

    first = await _resolve(world, ticket)
    assert first == {
        PLACEMENT_BUILD_IDX_BINDING: str(a),
        PLACEMENT_BUILD_PATH_BINDING: f"references/{world['reference_idx']}/krepp/a",
        PLACEMENT_BUILD_SUMS_SHA256_BINDING: "a" * 64,
        PLACER_VERSION_BINDING: "v0.12.3",
    }
    assert await _fixed_build(pool, ticket) == a

    await _activate(pool, b)
    assert await _resolve(world, ticket) == first, "a retired build still serves its ticket"
    assert await _fixed_build(pool, ticket) == a


async def test_a_placement_submission_needs_an_active_build(world):
    """The submit gate refuses a reference without an active build, and admits one
    once a build is active."""
    from fastapi import HTTPException

    from qiita_control_plane.work_ticket_submit import _check_active_krepp_build

    pool = world["pool"]
    a = await _register(world, "a")
    with pytest.raises(HTTPException) as exc:
        await _check_active_krepp_build(pool, world["reference_idx"])
    assert exc.value.status_code == 422
    await _activate(pool, a)
    await _check_active_krepp_build(pool, world["reference_idx"])


async def test_a_placement_ticket_is_refused_without_an_active_build(world):
    a = await _register(world, "a")
    ticket = await _ticket(world, None, WorkTicketState.PROCESSING)
    with pytest.raises(BackendFailure, match="no active krepp build"):
        await _resolve(world, ticket)
    assert await _fixed_build(world["pool"], ticket) is None
    assert await _state(world["pool"], a) == ReferenceIndexState.REGISTERED


async def test_a_placement_ticket_is_refused_for_another_reference_or_a_removed_build(world):
    pool = world["pool"]
    a = await _register(world, "a", "a" * 64)
    b = await _register(world, "b", "b" * 64)
    await _activate(pool, a)
    ticket = await _ticket(world, None, WorkTicketState.PROCESSING)
    await _resolve(world, ticket)
    with pytest.raises(BackendFailure, match="but its context names reference"):
        await _resolve(world, ticket, reference_idx=world["reference_idx"] + 1_000_000)

    await pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.COMPLETED,
    )
    await _activate(pool, b)
    await _remove(pool, a)
    with pytest.raises(BackendFailure, match="was removed") as exc_info:
        await _resolve(world, ticket)
    # The reason is read by the user who submitted the placement: it names the
    # reference, not the build's reference_index_idx.
    name, version = await pool.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1",
        world["reference_idx"],
    )
    assert f"a krepp build of reference {name} {version}; that build was removed" in (
        exc_info.value.reason
    )
    assert f"krepp build {a}" not in exc_info.value.reason


async def test_a_placement_is_refused_while_another_ticket_places_the_prep_sample(world):
    """A ticket of the prep_sample that is unfinished and fixed to a build refuses
    another placement, before the other is fixed to anything; a finished one, or one
    fixed to nothing, does not. Run order does not matter: a redriven older ticket is
    refused by a newer one placing."""
    from qiita_control_plane.testing.db_seeds import (
        seed_action_if_absent,
        seed_biosample_with_sequenced_prep_sample,
        seed_user_principal,
    )
    from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

    pool = world["pool"]
    a = await _register(world, "a")
    await _activate(pool, a)
    action_id = "krepp-placement-concurrency-test"
    # One prep_sample holds one unfinished ticket per action version
    # (work_ticket_one_in_flight_per_prep_sample), so each ticket has its own.
    versions = ["1.0.0", "1.0.1", "1.0.2"]
    for v in versions:
        await seed_action_if_absent(
            pool, action_id=action_id, version=v, target_kind=ScopeTargetKind.PREP_SAMPLE
        )
    owner = await seed_user_principal(pool, prefix="krepp-conc", suffix=uuid.uuid4().hex[:8])
    biosample_idx, prep = await seed_biosample_with_sequenced_prep_sample(pool, owner_idx=owner)

    async def ticket(v: str, state: WorkTicketState, build: int | None) -> int:
        return await pool.fetchval(
            "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
            " scope_target_kind, prep_sample_idx, action_context, state, reference_index_idx)"
            " VALUES ($1, $2, $3, $7, $4, '{}'::jsonb, $5, $6)"
            " RETURNING work_ticket_idx",
            action_id,
            v,
            world["principal_idx"],
            prep,
            state,
            build,
            ScopeTargetKind.PREP_SAMPLE,
        )

    try:
        older = await ticket(versions[0], WorkTicketState.PROCESSING, None)
        await ticket(versions[1], WorkTicketState.COMPLETED, a)
        await _resolve(world, older, prep_sample_idx=prep)
        newer = await ticket(versions[2], WorkTicketState.PROCESSING, None)
        with pytest.raises(BackendFailure, match="is being placed"):
            await _resolve(world, newer, prep_sample_idx=prep)
        assert await _fixed_build(pool, newer) is None
        await pool.execute(
            "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
            older,
            WorkTicketState.COMPLETED,
        )
        await _resolve(world, newer, prep_sample_idx=prep)
        await pool.execute(
            "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
            older,
            WorkTicketState.PROCESSING,
        )
        with pytest.raises(BackendFailure, match="is being placed"):
            await _resolve(world, older, prep_sample_idx=prep)
    finally:
        await pool.execute("DELETE FROM qiita.work_ticket WHERE prep_sample_idx = $1", prep)
        await teardown_entity_graph(
            pool, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[prep]
        )
        await delete_principal(pool, owner)


async def test_two_pins_of_one_prep_sample_take_turns(world):
    """A pin waits while another transaction holds the prep_sample's row lock, and
    proceeds once it commits."""
    from qiita_control_plane.testing.db_seeds import (
        seed_action_if_absent,
        seed_biosample_with_sequenced_prep_sample,
        seed_user_principal,
    )
    from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

    pool = world["pool"]
    a = await _register(world, "a")
    await _activate(pool, a)
    action_id = "krepp-placement-lock-test"
    for v in ("1.0.0", "1.0.1"):
        await seed_action_if_absent(
            pool, action_id=action_id, version=v, target_kind=ScopeTargetKind.PREP_SAMPLE
        )
    owner = await seed_user_principal(pool, prefix="krepp-lock", suffix=uuid.uuid4().hex[:8])
    biosample_idx, prep = await seed_biosample_with_sequenced_prep_sample(pool, owner_idx=owner)

    async def ticket(v: str) -> int:
        return await pool.fetchval(
            "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
            " scope_target_kind, prep_sample_idx, action_context, state)"
            " VALUES ($1, $2, $3, $6, $4, '{}'::jsonb, $5) RETURNING work_ticket_idx",
            action_id,
            v,
            world["principal_idx"],
            prep,
            WorkTicketState.PROCESSING,
            ScopeTargetKind.PREP_SAMPLE,
        )

    try:
        first = await ticket("1.0.0")
        async with pool.acquire() as holder:
            tx = holder.transaction()
            await tx.start()
            await holder.execute(
                "SELECT 1 FROM qiita.prep_sample WHERE idx = $1 FOR NO KEY UPDATE", prep
            )
            pin = asyncio.create_task(_resolve(world, first, prep_sample_idx=prep))
            await asyncio.sleep(0.5)
            assert not pin.done(), "the pin waits for the prep_sample's lock"
            await tx.commit()
        await asyncio.wait_for(pin, timeout=10)
        assert await _fixed_build(pool, first) == a
    finally:
        await pool.execute("DELETE FROM qiita.work_ticket WHERE prep_sample_idx = $1", prep)
        await teardown_entity_graph(
            pool, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[prep]
        )
        await delete_principal(pool, owner)


# --- the placement's processing --------------------------------------------------


async def test_a_placement_resolves_to_one_processing_whichever_workflow_runs_it(world):
    """A long-read-assembly ticket names its assembly run as `processing_idx`, an
    assembly-placement ticket as `assembly_processing_idx`; the same placement from
    either is one processing, and its row names no workflow that ran it. Another cap
    fraction, placer version or build is another processing."""
    import secrets

    from qiita_control_plane.runner import ASSEMBLY_PROCESSING_IDX_BINDING

    pool = world["pool"]
    # Params are unique fleet-wide in the test database.
    assembly = secrets.randbelow(10**12)
    settings = {
        PLACEMENT_BUILD_IDX_BINDING: "41",
        PLACER_VERSION_BINDING: "v0.12.3",
        CAP_FRACTION_BINDING: 0.33,
    }

    async def mint(**bound) -> int:
        out = await _mint_placement_processing(pool, {**settings, **bound})
        return out[PLACEMENT_PROCESSING_IDX_BINDING]

    from_backfill = await mint(**{ASSEMBLY_PROCESSING_IDX_BINDING: assembly})
    from_assembly = await mint(processing_idx=assembly)
    assert from_backfill == from_assembly

    row = await pool.fetchrow(
        "SELECT workflow, version, params FROM qiita.processing WHERE processing_idx = $1",
        from_backfill,
    )
    assert (row["workflow"], row["version"]) == (
        PLACEMENT_PROCESSING_WORKFLOW,
        PLACEMENT_PROCESSING_VERSION,
    )
    params = json.loads(row["params"])
    assert params["assembly_processing_idx"] == assembly
    assert params["reference_index_idx"] == 41
    assert (params["placer"], params["placer_version"]) == ("krepp", "v0.12.3")
    assert params["cap_fraction"] == 0.33
    bindings = await _mint_placement_processing(
        pool, {**settings, ASSEMBLY_PROCESSING_IDX_BINDING: assembly}
    )
    assert {k: bindings[k] for k in PLACEMENT_SETTING_BINDINGS} == {
        k: params[k] for k in PLACEMENT_SETTING_BINDINGS
    }, "the steps are bound the settings the placement was minted with"

    others = {
        await mint(processing_idx=assembly, **{CAP_FRACTION_BINDING: 0.5}),
        await mint(processing_idx=assembly, **{PLACER_VERSION_BINDING: "v0.13.0"}),
        await mint(processing_idx=assembly, **{PLACEMENT_BUILD_IDX_BINDING: "42"}),
        await mint(processing_idx=assembly + 1),
    }
    assert len(others) == 4 and from_backfill not in others


async def test_a_redrive_after_a_jest_setting_changed_mints_and_binds_the_new_one(
    world, monkeypatch
):
    """The runner mints on every dispatch from the control plane's settings: after the
    JEST alpha changes, the same ticket's placement is another processing, and the
    steps are bound the new alpha, which the orchestrator's steps then refuse to mix
    with the outputs of steps kept from the first dispatch."""
    import secrets

    from qiita_common.placement_constants import JEST_PRE_ALPHA, JEST_PRE_ALPHA_BINDING

    from qiita_control_plane.runner import ASSEMBLY_PROCESSING_IDX_BINDING

    bound = {
        ASSEMBLY_PROCESSING_IDX_BINDING: secrets.randbelow(10**12),
        PLACEMENT_BUILD_IDX_BINDING: "41",
        PLACER_VERSION_BINDING: "v0.12.3",
        CAP_FRACTION_BINDING: 0.33,
    }
    changed = JEST_PRE_ALPHA / 10
    first = await _mint_placement_processing(world["pool"], dict(bound))
    monkeypatch.setattr("qiita_control_plane.runner._placement.JEST_PRE_ALPHA", changed)
    second = await _mint_placement_processing(world["pool"], dict(bound))
    assert second[PLACEMENT_PROCESSING_IDX_BINDING] != first[PLACEMENT_PROCESSING_IDX_BINDING]
    assert first[JEST_PRE_ALPHA_BINDING] == JEST_PRE_ALPHA
    assert second[JEST_PRE_ALPHA_BINDING] == changed

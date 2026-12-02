"""`qiita-admin backfill assembly-placement`'s planner (DB) and submit loop."""

from __future__ import annotations

import json
import secrets
import uuid

import httpx
import pytest
import pytest_asyncio
from qiita_common.actions import LONG_READ_ASSEMBLY_ACTION_ID
from qiita_common.assembly_constants import KIND_MAG
from qiita_common.krepp import PLACEMENT_REFERENCE_IDX_BINDING
from qiita_common.models import (
    CurrentPlacementRuns,
    PlacementRunKey,
    ProcessingStatus,
    WorkTicketState,
)
from qiita_common.placement_constants import (
    CAP_FRACTION_BINDING,
    PLACEMENT_PROCESSING_VERSION,
    PLACEMENT_PROCESSING_WORKFLOW,
)

from qiita_control_plane.backfill.assembly_placement import (
    PLACEMENT_ACTION_ID,
    BackfillPlan,
    Run,
    RunStatus,
    plan_backfill,
    submit_runs,
)
from qiita_control_plane.repositories.assembly import (
    ASSEMBLY_SAMPLE_COMPLETED,
    ASSEMBLY_SAMPLE_PENDING,
)
from qiita_control_plane.repositories.processing import (
    ProcessingDeprecated,
    mint_processing,
    transition_processing_status,
)
from qiita_control_plane.runner import (
    ASSEMBLY_PROCESSING_IDX_BINDING,
    placement_processing_params,
)
from qiita_control_plane.testing.db_seeds import (
    seed_action_if_absent,
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph


def _current(*runs: tuple[int, int]) -> CurrentPlacementRuns:
    """Current runs of the assembly runs `(prep_sample_idx, assembly processing_idx)`,
    each under a placement processing of its own, numbered apart from them."""
    return CurrentPlacementRuns(
        reference_idx=18,
        reference_index_idx=3,
        placer="krepp",
        placer_version="v0.12.3",
        cap_fraction=0.5,
        processing_idxs=[10_000_000 + q for _p, q in runs],
        runs=[
            PlacementRunKey(
                prep_sample_idx=p, processing_idx=10_000_000 + q, assembly_processing_idx=q
            )
            for p, q in runs
        ],
    )


@pytest_asyncio.fixture
async def world(postgres_pool):
    pool = postgres_pool
    suffix = secrets.token_hex(4)
    owner = await seed_user_principal(pool, prefix="pl-bf", suffix=suffix)
    version = f"pl-bf-{suffix}"
    await seed_action_if_absent(
        pool, action_id=PLACEMENT_ACTION_ID, version=version, target_kind="prep_sample"
    )
    samples, processing, features, tickets = [], [], [], []

    async def run(*, state=ASSEMBLY_SAMPLE_COMPLETED, genome=True, rows=1, ps=None, doubled=False):
        if ps is None:
            biosample_idx, ps = await seed_biosample_with_sequenced_prep_sample(
                pool, owner_idx=owner
            )
            samples.append((biosample_idx, ps))
        p = await pool.fetchval(
            "INSERT INTO qiita.processing (params_hash, workflow, version, params)"
            " VALUES ($1, $2, '1.0.2', $3::jsonb) RETURNING processing_idx",
            uuid.uuid4().bytes + uuid.uuid4().bytes,
            LONG_READ_ASSEMBLY_ACTION_ID,
            json.dumps({"n": suffix, "u": str(uuid.uuid4())}),
        )
        processing.append(p)
        await pool.execute(
            "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
            " VALUES ($1, $2, $3)",
            p,
            ps,
            state,
        )
        for _ in range(rows):
            f = await pool.fetchval(
                "INSERT INTO qiita.feature (sequence_hash) VALUES ($1) RETURNING feature_idx",
                uuid.uuid4(),
            )
            features.append(f)
            g = None
            if genome:
                g = await pool.fetchval(
                    "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
                    " VALUES ('qiita', $1, $2) RETURNING genome_idx",
                    str(uuid.uuid4()),
                    ps,
                )
            await pool.execute(
                "INSERT INTO qiita.assembly_membership"
                " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
                " VALUES ($1, $2, $3, $4, $5, $6)",
                ps,
                p,
                KIND_MAG,
                f"bin.{f}",
                f,
                g,
            )
            if doubled:
                await pool.execute(
                    "INSERT INTO qiita.assembly_membership"
                    " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
                    " VALUES ($1, $2, $3, 'bin.other', $4, $5)",
                    ps,
                    p,
                    KIND_MAG,
                    f,
                    g,
                )
        return ps, p

    async def placing_ticket(ps: int, state: WorkTicketState) -> None:
        tickets.append(
            await pool.fetchval(
                "INSERT INTO qiita.work_ticket (action_id, action_version,"
                " originator_principal_idx, scope_target_kind, prep_sample_idx,"
                " action_context, state)"
                " VALUES ($1, $2, $3, 'prep_sample', $4, $5::jsonb, $6)"
                " RETURNING work_ticket_idx",
                PLACEMENT_ACTION_ID,
                version,
                owner,
                ps,
                json.dumps({PLACEMENT_REFERENCE_IDX_BINDING: 18}),
                state,
            )
        )

    yield {
        "pool": pool,
        "owner": owner,
        "processing": processing,
        "run": run,
        "placing_ticket": placing_ticket,
    }

    await pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])", tickets
    )
    await teardown_entity_graph(
        pool,
        study_idxs=[],
        biosample_idxs=[bs for bs, _ps in samples],
        prep_sample_idxs=[ps for _bs, ps in samples],
    )
    await pool.execute("DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", features)
    await pool.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", processing
    )
    await pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        PLACEMENT_ACTION_ID,
        version,
    )
    await delete_principal(pool, owner)


@pytest.mark.db
async def test_each_completed_run_is_classified(world):
    run, placing_ticket = world["run"], world["placing_ticket"]
    writable = await run()
    current = await run()
    in_flight = await run()
    await placing_ticket(in_flight[0], WorkTicketState.PROCESSING)
    finished = await run()
    await placing_ticket(finished[0], WorkTicketState.COMPLETED)
    no_genome = await run(genome=False)
    no_rows = await run(rows=0)
    doubled = await run(doubled=True)
    pending = await run(state=ASSEMBLY_SAMPLE_PENDING)

    plan = await plan_backfill(world["pool"], _current(current))
    mine = {
        (r.prep_sample_idx, r.processing_idx): r
        for r in plan.runs
        if (r.prep_sample_idx, r.processing_idx)
        in {writable, current, in_flight, finished, no_genome, no_rows, pending, doubled}
    }
    assert {k: r.status for k, r in mine.items()} == {
        writable: RunStatus.WRITABLE,
        current: RunStatus.CURRENT,
        in_flight: RunStatus.IN_FLIGHT,
        finished: RunStatus.WRITABLE,
        no_genome: RunStatus.RESIDUE,
        no_rows: RunStatus.RESIDUE,
        doubled: RunStatus.RESIDUE,
    }, "a run whose gate is not completed is not a candidate"
    assert "without a genome" in mine[no_genome].reason


def _plan(*runs: Run) -> BackfillPlan:
    return BackfillPlan(current=_current(), runs=list(runs))


def test_submit_places_one_run_per_prep_sample_on_the_named_reference():
    plan = _plan(
        Run(1, 10, RunStatus.WRITABLE),
        Run(1, 11, RunStatus.WRITABLE),
        Run(2, 20, RunStatus.IN_FLIGHT),
        Run(2, 21, RunStatus.WRITABLE),
        Run(3, 30, RunStatus.WRITABLE),
    )
    bodies = []

    def submit(body):
        bodies.append(body)
        if body["scope_target"]["prep_sample_idx"] == 3:
            raise httpx.HTTPError("refused")
        return {"work_ticket_idx": 100 + len(bodies)}

    report = submit_runs(plan, submit=submit)
    assert [(r.processing_idx, t) for r, t in report.submitted] == [(10, 101)]
    assert [r.processing_idx for r in report.deferred] == [11, 21]
    assert [r.processing_idx for r, _e in report.failed] == [30]
    assert bodies[0]["action_context"] == {
        ASSEMBLY_PROCESSING_IDX_BINDING: 10,
        PLACEMENT_REFERENCE_IDX_BINDING: 18,
        CAP_FRACTION_BINDING: 0.5,
    }


def test_submit_stops_at_the_limit():
    plan = _plan(Run(1, 10, RunStatus.WRITABLE), Run(2, 20, RunStatus.WRITABLE))
    report = submit_runs(plan, submit=lambda body: {"work_ticket_idx": 1}, limit=1)
    assert len(report.submitted) == 1
    assert [r.processing_idx for r in report.not_attempted] == [20]


@pytest.mark.db
async def test_a_run_whose_placement_processing_is_deprecated_is_not_writable(world):
    """The route leaves a deprecated placement out of `processing_idxs`, so its runs are
    never current; the runner would mint the same params and be refused."""
    pool = world["pool"]
    deprecated = await world["run"]()
    placed_elsewhere = await world["run"]()
    current = _current()

    def params(assembly_processing_idx: int) -> dict:
        return placement_processing_params(
            assembly_processing_idx=assembly_processing_idx,
            reference_index_idx=current.reference_index_idx,
            placer_version=current.placer_version,
            cap_fraction=current.cap_fraction,
        )

    async with pool.acquire() as conn:
        row = await mint_processing(
            conn,
            workflow=PLACEMENT_PROCESSING_WORKFLOW,
            version=PLACEMENT_PROCESSING_VERSION,
            params=params(deprecated[1]),
        )
        # Same assembly processing, another cap fraction: not what `current` mints.
        other = await mint_processing(
            conn,
            workflow=PLACEMENT_PROCESSING_WORKFLOW,
            version=PLACEMENT_PROCESSING_VERSION,
            params={**params(placed_elsewhere[1]), "cap_fraction": 0.25},
        )
    world["processing"].extend([row["processing_idx"], other["processing_idx"]])
    for processing_idx in (row["processing_idx"], other["processing_idx"]):
        await transition_processing_status(
            pool,
            processing_idx=processing_idx,
            status=ProcessingStatus.DEPRECATED,
            reason="test",
            superseded_by=None,
            principal_idx=world["owner"],
        )

    plan = await plan_backfill(pool, current)
    mine = {
        (r.prep_sample_idx, r.processing_idx): r
        for r in plan.runs
        if (r.prep_sample_idx, r.processing_idx) in {deprecated, placed_elsewhere}
    }
    assert mine[deprecated].status is RunStatus.DEPRECATED_SETTINGS
    assert str(row["processing_idx"]) in mine[deprecated].reason
    assert mine[placed_elsewhere].status is RunStatus.WRITABLE
    async with pool.acquire() as conn:
        with pytest.raises(ProcessingDeprecated):
            await mint_processing(
                conn,
                workflow=PLACEMENT_PROCESSING_WORKFLOW,
                version=PLACEMENT_PROCESSING_VERSION,
                params=params(deprecated[1]),
            )

    submitted = []

    def submit(body: dict) -> dict:
        submitted.append(body["action_context"][ASSEMBLY_PROCESSING_IDX_BINDING])
        return {"work_ticket_idx": len(submitted)}

    submit_runs(plan, submit=submit)
    assert placed_elsewhere[1] in submitted
    assert deprecated[1] not in submitted

"""`GET /work-ticket/{idx}/step`: a ticket's step attempts, with each failed attempt's
failure kind and reason, and who sees which fields."""

import pytest
from qiita_common.api_paths import URL_WORK_TICKET_STEP
from qiita_common.auth_constants import SystemRole
from qiita_common.backend_failure import FailureKind
from qiita_common.models import StepProgressState

pytestmark = pytest.mark.db


async def _seed_steps(pool, idx: int) -> None:
    """Step 0 completed on SLURM; step 1 failed once with OOM, then running on SLURM;
    step 2 an in-process action, completed. Inserted out of order."""
    rows = [
        (1, 1, "align", "slurm", StepProgressState.RUNNING.value, 7002, None, None),
        (0, 0, "stage", "slurm", StepProgressState.COMPLETED.value, 7000, None, None),
        (2, 0, "finalize", "control_plane", StepProgressState.COMPLETED.value, None, None, None),
        (
            1,
            0,
            "align",
            "slurm",
            StepProgressState.FAILED.value,
            7001,
            FailureKind.OOM_KILLED.value,
            "oom_killed: exceeded 4G",
        ),
    ]
    for step_index, attempt, name, target, state, job_id, kind, reason in rows:
        await pool.execute(
            "INSERT INTO qiita.work_ticket_step (work_ticket_idx, step_index, attempt,"
            "  step_name, compute_target, state, slurm_job_id, job_name,"
            "  failure_kind, failure_reason)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            idx,
            step_index,
            attempt,
            name,
            target,
            state,
            job_id,
            None if target != "slurm" else f"qiita-wt{idx}-{name}-a{attempt}",
            kind,
            reason,
        )


async def _steps(client, idx: int):
    return await client.get(URL_WORK_TICKET_STEP.format(work_ticket_idx=idx))


async def test_the_originator_reads_every_attempt_in_order_with_failure_kind_and_reason(
    ticket_env,
):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state="processing")
    await _seed_steps(ticket_env.pool, idx)

    resp = await _steps(user.client, idx)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["work_ticket_idx"] == idx
    got = [
        (
            s["step_index"],
            s["attempt"],
            s["step_name"],
            s["state"],
            s["failure_kind"],
            s["failure_reason"],
            s["compute_target"],
            s["slurm_job_id"],
        )
        for s in body["steps"]
    ]
    assert got == [
        (0, 0, "stage", "completed", None, None, "slurm", 7000),
        (1, 0, "align", "failed", "oom_killed", "oom_killed: exceeded 4G", "slurm", 7001),
        (1, 1, "align", "running", None, None, "slurm", 7002),
        (2, 0, "finalize", "completed", None, None, "control_plane", None),
    ]
    assert all(s["created_at"] and s["updated_at"] for s in body["steps"])


async def test_the_job_name_goes_to_wet_lab_admin_and_above_only(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state="processing")
    await _seed_steps(ticket_env.pool, idx)

    own = (await _steps(user.client, idx)).json()["steps"]
    assert [s["job_name"] for s in own] == [None, None, None, None]

    for role in (SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN):
        admin = await ticket_env.caller(role)
        resp = await _steps(admin.client, idx)
        assert resp.status_code == 200, resp.text
        assert [s["job_name"] for s in resp.json()["steps"]] == [
            f"qiita-wt{idx}-stage-a0",
            f"qiita-wt{idx}-align-a0",
            f"qiita-wt{idx}-align-a1",
            None,
        ]


async def test_a_ticket_with_no_step_rows_reads_an_empty_list(ticket_env):
    user = await ticket_env.caller()
    idx = await ticket_env.ticket(user.principal_idx, state="pending")

    resp = await _steps(user.client, idx)

    assert resp.status_code == 200, resp.text
    assert resp.json() == {"work_ticket_idx": idx, "steps": []}


async def test_another_user_gets_the_404_a_missing_ticket_gets(ticket_env):
    owner = await ticket_env.caller()
    other = await ticket_env.caller()
    idx = await ticket_env.ticket(owner.principal_idx, state="processing")
    await _seed_steps(ticket_env.pool, idx)

    resp = await _steps(other.client, idx)
    missing = await _steps(other.client, 2**62)

    assert resp.status_code == 404, resp.text
    assert missing.status_code == 404
    assert resp.json()["detail"] == f"work_ticket {idx} not found"


async def test_anonymous_gets_401(ticket_env):
    owner = await ticket_env.caller()
    idx = await ticket_env.ticket(owner.principal_idx)
    owner.client.headers.pop("Authorization")

    resp = await _steps(owner.client, idx)

    assert resp.status_code == 401, resp.text

"""Tests for qiita_control_plane.runner.run_workflow.

Lives in the control plane: the runner reads/writes work_ticket and
reference rows via direct DB access, and calls LIBRARY primitives
in-process. The orchestrator's ComputeBackend is reached over HTTP via
ComputeBackendClient — stubbed here.

Coverage strategy:
  * State transitions (work_ticket, reference) are observed against the
    real DB.
  * `step:` dispatch is faked at the ComputeBackendClient layer so we
    don't need a running orchestrator.
  * `action:` dispatch is monkeypatched at the LIBRARY dict so we record
    invocations without needing real DuckDB / data-plane plumbing — the
    LIBRARY primitives themselves are exercised by tests/integration/
    test_action_library.py.
"""

import asyncio
import json
import logging
import uuid
from datetime import timedelta
from pathlib import Path

import asyncpg
import duckdb
import pytest
from qiita_common.actions import (
    ASSEMBLY_SAMPLE_TABLE,
    FASTQ_TO_PARQUET_ACTION_ID,
    LONG_READ_ASSEMBLY_ACTION_ID,
    READ_MASK_ACTION_ID,
)
from qiita_common.api_paths import LibraryPrimitive
from qiita_common.backend_failure import BackendFailure, FailureKind, StepNoData
from qiita_common.flight_constants import REFERENCE_SEQUENCES_TABLE
from qiita_common.models import (
    HOST_CONTIG_EXCLUSION,
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    ComputeTarget,
    DefinitionKind,
    DefinitionSettingsEditKind,
    FailureType,
    FoundJobWire,
    ReferenceStatus,
    ScopeTargetKind,
    StepHandleWire,
    StepProgressState,
    StepStatus,
    StepStatusWire,
    UploadStatus,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.models.step import PURGED_RAW_STATE
from qiita_common.testing.containers import REFERENCE_HASH_CONTAINER, REFERENCE_LOAD_CONTAINER

from qiita_control_plane import step_progress
from qiita_control_plane.actions.library import QcProducer
from qiita_control_plane.testing.db_teardown import (
    delete_principal,
    teardown_entity_graph,
    teardown_principals,
)
from qiita_control_plane.testing.run_context import run_context

pytestmark = pytest.mark.db


# =============================================================================
# Fakes
# =============================================================================


class _LocalLikeBackendMixin:
    """Adapts a `run_step`-style fake (synchronous: returns the outputs map or
    raises BackendFailure) onto the decoupled submit/status/result trio the
    runner now drives.

    Models the LocalBackend's synchronous path: `submit_step` runs the step
    in-process and returns a terminal handle (`compute_target=local`,
    `terminal_outputs` set), or propagates the BackendFailure the fake raised.
    The runner short-circuits on `terminal_outputs is not None`, so it never
    calls `status_step` / `result_step` on these handles — those assert if
    reached, catching a runner regression that would poll a synchronous job.

    Subclasses keep `run_step` as the single customization point; the trio
    above is inherited, so the existing fakes only define their step behavior
    once."""

    async def submit_step(
        self,
        *,
        step_name: str,
        inputs: dict[str, Path],
        workspace: Path,
        scope_target: dict,
        work_ticket_idx: int,
        attempt: int = 0,
        container: str | None = None,
        module: str | None = None,
        entrypoint: str | None = None,
        baseline_resources=None,
        # Container-only (bind + env-forward into apptainer). Accepted for
        # ComputeBackendClient parity and dropped: these fakes never dispatch a
        # real container, and `run_step` is the single customization point.
        derived_inputs: dict[str, str] | None = None,  # noqa: ARG002
    ) -> StepHandleWire:
        outputs = await self.run_step(
            step_name=step_name,
            inputs=inputs,
            workspace=workspace,
            scope_target=scope_target,
            work_ticket_idx=work_ticket_idx,
            container=container,
            module=module,
            entrypoint=entrypoint,
            baseline_resources=baseline_resources,
        )
        return StepHandleWire(
            compute_target=ComputeTarget.LOCAL,
            step_name=step_name,
            terminal_outputs={k: str(v) for k, v in outputs.items()},
        )

    async def status_step(self, handle: StepHandleWire) -> StepStatusWire:
        raise AssertionError(
            "local-like fake: status_step must not be called for a terminal handle"
        )

    async def result_step(self, handle: StepHandleWire, status: StepStatusWire) -> dict[str, Path]:
        raise AssertionError(
            "local-like fake: result_step must not be called for a terminal handle"
        )


class FakeBackendClient(_LocalLikeBackendMixin):
    """Stand-in for a synchronous (local) backend. Records calls and
    returns scripted outputs (which the runner expects to be Path
    objects keyed by the step's declared output names)."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Path], Path, dict]] = []
        self.outputs_for: dict[str, dict[str, Path]] = {}

    async def run_step(
        self,
        *,
        step_name: str,
        inputs: dict[str, Path],
        workspace: Path,
        scope_target: dict,
        work_ticket_idx: int,
        container: str | None = None,
        module: str | None = None,
        entrypoint: str | None = None,
        baseline_resources=None,
    ) -> dict[str, Path]:
        # Accepted for protocol parity (the runner now forwards container
        # metadata for SlurmBackend); the LocalBackend-shaped fake here
        # ignores them.
        del work_ticket_idx, container, module, entrypoint, baseline_resources
        self.calls.append((step_name, dict(inputs), workspace, scope_target))
        outputs = self.outputs_for.get(step_name, {})
        for path in outputs.values():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch(exist_ok=True)
        return outputs


@pytest.fixture
def library_spy(monkeypatch):
    """Patch every LIBRARY entry with a recording stub.

    Each spy materializes any 'output' Parquet the runner expects on disk
    so downstream entries' input checks pass. Returns the call log; tests
    set `fail_on` to make a primitive raise to exercise failure paths.
    """
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library as _lib

    calls: list[tuple] = []
    state = {"fail_on": None}

    async def mint_features(
        pool,
        manifest_path,
        output_dir,
        *,
        genome_map_path=None,
        scope,
        allow_genome_conflicts=False,
    ):
        calls.append(
            ("mint-features", manifest_path, output_dir, genome_map_path, allow_genome_conflicts)
        )
        if state["fail_on"] == LibraryPrimitive.MINT_FEATURES:
            raise RuntimeError("simulated mint-features failure")
        feature_map = output_dir / "feature_map.parquet"
        feature_map.parent.mkdir(parents=True, exist_ok=True)
        feature_map.touch(exist_ok=True)
        return feature_map, 0, 0

    async def write_membership(pool, reference_idx, manifest_path, feature_map_path):
        calls.append(("write-membership", reference_idx, manifest_path, feature_map_path))
        if state["fail_on"] == LibraryPrimitive.WRITE_MEMBERSHIP:
            raise RuntimeError("simulated write-membership failure")
        return 0, 0

    async def register_files(*, staging_dir, files, work_ticket_idx, signing_key, data_plane_url):
        # work_ticket_idx is keyword-required: if the runner stops threading it
        # (it rides in the signed payload so the data plane can mint unique,
        # ticket-traceable lake filenames), this stub raises TypeError and the
        # test fails.
        calls.append(("register-files", staging_dir, dict(files), work_ticket_idx))
        if state["fail_on"] == LibraryPrimitive.REGISTER_FILES:
            raise RuntimeError("simulated register-files failure")
        return [f"{staging_dir}/{name}" for name in files]

    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.MINT_FEATURES, mint_features)
    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.WRITE_MEMBERSHIP, write_membership)
    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.REGISTER_FILES, register_files)

    return type("LibrarySpy", (), {"calls": calls, "state": state})


# =============================================================================
# Action / reference / ticket fixtures
# =============================================================================


_REFERENCE_ADD_STEPS = [
    {
        "kind": "step",
        "name": "hash",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/hash.sh",
        "target_status": "hashing",
        "inputs": ["fasta_path"],
        "outputs": ["manifest"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "mint-features",
        "target_status": "minting",
        "inputs": ["manifest"],
        "outputs": ["feature_map"],
    },
    {
        "kind": "action",
        "name": "write-membership",
        "inputs": ["manifest", "feature_map"],
        "outputs": [],
    },
    {
        "kind": "step",
        "name": "load",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "target_status": "loading",
        "inputs": ["fasta_path", "manifest", "feature_map"],
        "outputs": ["staging_dir"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "register-files",
        "inputs": ["staging_dir"],
        "outputs": [],
    },
]


@pytest.fixture
async def reference_idx(postgres_pool, human_admin_session) -> int:
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
        " RETURNING reference_idx",
        f"runner-test-{uuid.uuid4()}",
        human_admin_session["principal_idx"],
        ReferenceStatus.PENDING.value,
    )
    yield idx
    await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", idx)


@pytest.fixture
async def second_reference_idx(postgres_pool, human_admin_session) -> int:
    """A second, independent reference — for the two-reference host filter
    (fastq-to-parquet/1.2.0), where rype and minimap2 come from different
    references."""
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
        " RETURNING reference_idx",
        f"runner-test-{uuid.uuid4()}",
        human_admin_session["principal_idx"],
        ReferenceStatus.PENDING.value,
    )
    yield idx
    await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", idx)


@pytest.fixture
async def reference_add_action(postgres_pool):
    action_id = "reference-add"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, "
        "  context_schema, steps, "
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, "
        "  success_status, failure_status"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "  $5::jsonb, $6::jsonb, 1, 1, '1 minute', $7, $8)",
        action_id,
        version,
        ["feature:mint", "reference:write", "reference:register_files"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_REFERENCE_ADD_STEPS),
        "active",
        "failed",
    )
    yield action_id, version
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        action_id,
        version,
    )


@pytest.fixture
async def pending_work_ticket(postgres_pool, reference_add_action, reference_idx, tmp_path):
    action_id, version = reference_add_action
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    originator_principal_idx = 1
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, $3, 'reference', $4, $5::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        originator_principal_idx,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    yield {
        "work_ticket_idx": idx,
        "originator_principal_idx": originator_principal_idx,
        "reference_idx": reference_idx,
        "fasta_path": fasta,
        "action": (action_id, version),
    }
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)


async def test_fetch_work_ticket_decodes_resource_override(
    postgres_pool, reference_add_action, reference_idx
):
    """The dispatch seam: `_fetch_work_ticket` must decode the
    `resource_override` JSONB column (asyncpg returns JSONB as a *string*, no
    codec is registered) into the dict `run_workflow` indexes for `mem_gb`, and
    leave a NULL override as None. Pins the shape so a future JSONB-codec
    registration (which would make the `isinstance(str)` guard skip) can't
    silently change what `run_workflow` sees."""
    from qiita_control_plane.runner import _fetch_work_ticket

    action_id, version = reference_add_action

    async def _insert(resource_override_json: str | None) -> int:
        # One at a time: the work_ticket_one_in_flight_per_reference unique
        # index forbids two pending tickets for the same (action, reference).
        return await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, reference_idx, action_context, resource_override"
            ") VALUES ($1, $2, 1, 'reference', $3, '{}'::jsonb, $4::jsonb)"
            " RETURNING work_ticket_idx",
            action_id,
            version,
            reference_idx,
            resource_override_json,
        )

    # WITH override: the JSONB string asyncpg returns is decoded to the dict
    # run_workflow indexes — mem_gb_override = _override.get("mem_gb").
    with_idx = await _insert(json.dumps({"mem_gb": 48}))
    try:
        with_row = await _fetch_work_ticket(postgres_pool, with_idx)
        assert with_row["resource_override"] == {"mem_gb": 48}
        assert with_row["resource_override"].get("mem_gb") == 48
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", with_idx
        )

    # WITHOUT override (NULL column) stays None.
    without_idx = await _insert(None)
    try:
        without_row = await _fetch_work_ticket(postgres_pool, without_idx)
        assert without_row["resource_override"] is None
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", without_idx
        )


def _populate_step_outputs(backend: FakeBackendClient, workspace: Path) -> Path:
    """Configure the fake backend so hash/load step outputs land on disk
    and a single Parquet sits in the staging dir for register-files."""
    backend.outputs_for["hash"] = {"manifest": workspace / "manifest.parquet"}
    backend.outputs_for["load"] = {"staging_dir": workspace / "staging"}
    staging = workspace / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    (staging / "reference_sequences.parquet").touch(exist_ok=True)
    return staging


async def _run(
    work_ticket_idx: int,
    pool,
    backend: FakeBackendClient,
    workspace_root: Path,
    *,
    upload_staging_root: Path | None = None,
    default_adapter_reference_idx: int | None = None,
    resume: bool = False,
) -> bool:
    """Run the ticket's workflow. `resume=True` resumes it as startup recovery does,
    from the ticket's `updated_at` as it stands now."""
    from qiita_control_plane.runner import run_workflow

    # Tests that don't exercise upload-handle resolution still need to pass
    # something for upload_staging_root (no default on the kwarg). The path
    # only matters if a step actually reads from it.
    effective_upload_root = (
        upload_staging_root if upload_staging_root is not None else workspace_root / "uploads"
    )

    resume_from = (
        await pool.fetchval(
            "SELECT updated_at FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        if resume
        else None
    )
    return await run_workflow(
        work_ticket_idx,
        pool,
        backend,  # type: ignore[arg-type]  # protocol-shaped duck
        signing_key=b"\x00" * 32,
        data_plane_url="grpc://unused:0",
        work_ticket_workspace_root=workspace_root,
        upload_staging_root=effective_upload_root,
        default_adapter_reference_idx=default_adapter_reference_idx,
        # 0 so any (accidental) poll loop spins instantly; the local-like
        # fakes complete synchronously at submit and never poll anyway.
        poll_interval_seconds=0,
        resume_from=resume_from,
    )


# =============================================================================
# Tests
# =============================================================================


async def test_success_path_advances_state_and_status(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == "completed"

    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        pending_work_ticket["reference_idx"],
    )
    assert ref_status == "active"

    # Backend ran two steps in declared order.
    assert [c[0] for c in backend.calls] == ["hash", "load"]

    # LIBRARY actions ran in declared order.
    assert [c[0] for c in library_spy.calls] == [
        "mint-features",
        "write-membership",
        "register-files",
    ]


async def test_rerun_advances_to_fresh_attempt_dir(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A step that re-runs with no prior progress row lands in a FRESH attempt
    dir, leaving the orphaned one untouched. This is the update-lane → invalidate
    → `ticket run` path: the prep step's COMPLETED row was dropped so it re-runs
    against the corrected blob, but its prior attempt-0 dir still holds the stale
    (read-only 0o440) output + manifest. The runner must NOT reuse that dir (it
    would trip the output verifier / read-only overwrite) and must NOT delete it
    (a container step's output is owned by the SLURM job user, so the control
    plane can't unlink or chmod it). Instead it advances to attempt-1."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    # A prior run's leftover in the first step's attempt-0 dir. pending_work_ticket
    # records no work_ticket_step rows, so the step re-runs fresh (no adoption).
    stale = workspace_root / str(work_ticket_idx) / "hash" / "attempt-0" / "stale.txt"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_text("stale output from a prior run")

    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # The orphaned attempt-0 dir is left intact (we never delete SLURM-owned
    # output) — the stale file survives for postmortem.
    assert stale.exists()
    # The re-run advanced to a fresh attempt-1 dir instead of reusing attempt-0.
    assert (workspace_root / str(work_ticket_idx) / "hash" / "attempt-1").is_dir()
    # ...and the run completed cleanly.
    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == "completed"


async def test_failure_marks_ticket_and_reference_failed(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    from qiita_common.api_paths import LibraryPrimitive

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    library_spy.state["fail_on"] = LibraryPrimitive.WRITE_MEMBERSHIP

    with pytest.raises(RuntimeError, match="simulated write-membership failure"):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == "failed"
    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        pending_work_ticket["reference_idx"],
    )
    assert ref_status == "failed"


class _NoDataBackendClient(_LocalLikeBackendMixin):
    """Backend stub whose first step raises StepNoData — the empty-well outcome.
    StepNoData is NOT a BackendFailure, so it propagates straight through
    `_run_entry_with_retry` (which only catches BackendFailure) to run_workflow's
    StepNoData arm."""

    async def run_step(self, *, step_name, **kwargs):
        raise StepNoData(
            step_name=step_name, reason=f"FASTQ file contains no records ({step_name})"
        )


async def test_no_data_transitions_ticket_to_no_data(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A StepNoData from a step transitions the ticket PROCESSING → NO_DATA with
    all failure_* columns NULL, WITHOUT advancing the resource's success_status
    or PATCHing its failure_status, and clears any transient-retry marker. The
    runner returns cleanly (no re-raise) — no_data is a terminal success-ish
    outcome, not a task error."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    # Seed a stale transient marker so we can assert it's cleared.
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET transient_reason = 'stuck', transient_since = now()"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )

    # Returns cleanly — StepNoData is not re-raised by run_workflow.
    await _run(work_ticket_idx, postgres_pool, _NoDataBackendClient(), workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_stage, failure_step_name, failure_reason,"
        " transient_reason, transient_since"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "no_data"
    # Not a failure: every failure_* column is NULL.
    assert row["failure_type"] is None
    assert row["failure_stage"] is None
    assert row["failure_step_name"] is None
    assert row["failure_reason"] is None
    # Transient-retry marker cleared.
    assert row["transient_reason"] is None
    assert row["transient_since"] is None

    # success_status NOT applied (reference did not reach 'active') and
    # failure_status NOT applied — the reference stays where it was, not failed.
    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        pending_work_ticket["reference_idx"],
    )
    assert ref_status not in ("active", "failed")


async def test_a_dispatch_of_a_claimed_ticket_leaves_it_alone(
    postgres_pool, pending_work_ticket, tmp_path
):
    """A fresh dispatch of a ticket another dispatch already holds returns False,
    running nothing and writing nothing, rather than failing that dispatch's ticket."""
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = 'processing' WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    before = await postgres_pool.fetchrow(
        "SELECT * FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    backend = FakeBackendClient()

    assert await _run(work_ticket_idx, postgres_pool, backend, tmp_path) is False

    assert backend.calls == []
    after = await postgres_pool.fetchrow(
        "SELECT * FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    assert dict(after) == dict(before)


async def test_a_resume_of_a_ticket_changed_since_recovery_read_it_leaves_it_alone(
    postgres_pool, pending_work_ticket, tmp_path
):
    """A resume claims only a ticket whose `updated_at` is still the value recovery
    read. Here the ticket was written since, so the resume runs nothing and writes
    nothing."""
    from qiita_control_plane.runner import run_workflow

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    seen = await postgres_pool.fetchval(
        "SELECT updated_at FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET dispatch_held = false WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    before = await postgres_pool.fetchrow(
        "SELECT * FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    backend = FakeBackendClient()

    claimed = await run_workflow(
        work_ticket_idx,
        postgres_pool,
        backend,  # type: ignore[arg-type]  # protocol-shaped duck
        signing_key=b"\x00" * 32,
        data_plane_url="grpc://unused:0",
        work_ticket_workspace_root=tmp_path,
        upload_staging_root=tmp_path / "uploads",
        poll_interval_seconds=0,
        resume_from=seen,
    )

    assert claimed is False
    assert backend.calls == []
    after = await postgres_pool.fetchrow(
        "SELECT * FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    assert dict(after) == dict(before)


@pytest.mark.parametrize("resume", [False, True])
async def test_a_claim_clears_a_stale_transient_reason(postgres_pool, pending_work_ticket, resume):
    """A reason left by a wait that was cancelled before it could clear it does not
    outlive the next claim."""
    from qiita_control_plane.runner._db import _claim_for_dispatch

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    seen = await postgres_pool.fetchval(
        "UPDATE qiita.work_ticket SET transient_reason = 'stale', transient_since = now()"
        " WHERE work_ticket_idx = $1 RETURNING updated_at",
        work_ticket_idx,
    )

    assert await _claim_for_dispatch(
        postgres_pool, work_ticket_idx, resume_from=seen if resume else None
    )

    row = await postgres_pool.fetchrow(
        "SELECT state::text, transient_reason, transient_since FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert tuple(row.values()) == ("processing", None, None)


class _HeldBackendClient(FakeBackendClient):
    """A FakeBackendClient whose first step waits for `release`, so a test can act
    while the run holds its ticket. `entered` is set when that step starts."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def run_step(self, **kwargs) -> dict[str, Path]:
        if not self.calls:
            self.entered.set()
            await self.release.wait()
        return await super().run_step(**kwargs)

    async def find_jobs_by_name(self, job_name: str) -> list:
        # A resume looks for an orphaned job by name before it submits; there is none.
        return []


async def _race(postgres_pool, work_ticket_idx: int, workspace_root: Path, *, resume_first: bool):
    """Run a fresh dispatch and a startup resume of one PENDING ticket, the first
    held inside its first step while the second claims. Returns each one's backend."""
    seen = await postgres_pool.fetchval(
        "SELECT updated_at FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    first, second = _HeldBackendClient(), FakeBackendClient()
    _populate_step_outputs(first, workspace_root / str(work_ticket_idx))
    _populate_step_outputs(second, workspace_root / str(work_ticket_idx))

    async def _dispatch(backend, resume_from):
        from qiita_control_plane.runner import run_workflow

        return await run_workflow(
            work_ticket_idx,
            postgres_pool,
            backend,  # type: ignore[arg-type]  # protocol-shaped duck
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://unused:0",
            work_ticket_workspace_root=workspace_root,
            upload_staging_root=workspace_root / "uploads",
            poll_interval_seconds=0,
            resume_from=resume_from,
        )

    first_from, second_from = (seen, None) if resume_first else (None, seen)
    running = asyncio.create_task(_dispatch(first, first_from))
    await asyncio.wait_for(first.entered.wait(), timeout=10)
    assert await _dispatch(second, second_from) is False
    first.release.set()
    assert await running is True
    return first, second


@pytest.mark.parametrize("resume_first", [False, True], ids=["run-first", "resume-first"])
async def test_a_fresh_dispatch_and_a_resume_of_one_ticket_run_it_once(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, resume_first
):
    """Whichever of a fresh dispatch (`/run`) and a startup resume claims a PENDING
    ticket first runs it; the other exits without running a step or writing to the
    ticket, and the ticket completes once."""
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    first, second = await _race(
        postgres_pool, work_ticket_idx, tmp_path / "ws", resume_first=resume_first
    )

    assert [c[0] for c in first.calls] == ["hash", "load"]
    assert second.calls == []
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert (row["state"], row["failure_reason"]) == ("completed", None)


async def test_refuses_disabled_action(postgres_pool, pending_work_ticket, tmp_path):
    """An action disabled between submit and dispatch must FAIL the ticket
    (SUBMISSION stage, NULL step name) and re-raise. Previously the action
    pre-fetch ran ABOVE the try, so the raise stranded the ticket in PENDING
    with no failure recorded (and a misleading "marked FAILED" dispatch log)."""
    action_id, version = pending_work_ticket["action"]
    await postgres_pool.execute(
        "UPDATE qiita.action SET enabled = false, disabled_at = now(), disabled_by_idx = 1"
        " WHERE action_id = $1 AND version = $2",
        action_id,
        version,
    )
    with pytest.raises(RuntimeError, match="not found or disabled"):
        await _run(
            pending_work_ticket["work_ticket_idx"],
            postgres_pool,
            FakeBackendClient(),
            tmp_path,
        )
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_stage, failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        pending_work_ticket["work_ticket_idx"],
    )
    assert row["state"] == "failed"
    assert row["failure_stage"] == "submission"
    assert row["failure_step_name"] is None
    assert "disabled" in row["failure_reason"]


async def test_refuses_unknown_ticket(postgres_pool, tmp_path):
    with pytest.raises(RuntimeError, match="not found"):
        await _run(999_999_999, postgres_pool, FakeBackendClient(), tmp_path)


@pytest.mark.parametrize(
    "kind",
    [
        ScopeTargetKind.PREP_SAMPLE.value,
        ScopeTargetKind.BLOCK.value,
        ScopeTargetKind.REFERENCE.value,
    ],
)
def test_barcode_map_requires_a_sequenced_pool_scope(kind):
    """A barcode_map workflow is a sequenced_pool's roster: the scope guard accepts
    a sequenced_pool and refuses every other scope as the submitter's bad input,
    before the resolver reads the pool keys a non-pool scope_target lacks."""
    from qiita_control_plane.runner._workflow import _require_sequenced_pool_scope

    _require_sequenced_pool_scope({"kind": ScopeTargetKind.SEQUENCED_POOL.value})  # no raise
    with pytest.raises(BackendFailure) as exc:
        _require_sequenced_pool_scope({"kind": kind})
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert "must be scoped to a sequenced_pool" in exc.value.reason
    assert kind in exc.value.reason


async def test_register_files_globs_staging_dir(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """register-files picks up both flat *.parquet files (single-file
    tables, table name = stem) and top-level subdirs of part_*.parquet
    (multi-file tables, table name = subdir name). The multi-file form
    exists for `reference_sequence_chunks` — see
    qiita_compute_orchestrator.jobs.reference_load."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    workspace = workspace_root / str(work_ticket_idx)
    backend.outputs_for["hash"] = {"manifest": workspace / "manifest.parquet"}
    backend.outputs_for["load"] = {"staging_dir": workspace / "staging"}
    staging = workspace / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    for name in (
        "reference_sequences.parquet",
        "reference_membership.parquet",
        "reference_taxonomy.parquet",
    ):
        (staging / name).touch(exist_ok=True)
    chunks_dir = staging / "reference_sequence_chunks"
    chunks_dir.mkdir(parents=True, exist_ok=True)
    (chunks_dir / "part_00000.parquet").touch()
    (chunks_dir / "part_00001.parquet").touch()

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    register_call = next(c for c in library_spy.calls if c[0] == "register-files")
    # ("register-files", staging_dir, files, work_ticket_idx)
    assert register_call[3] == work_ticket_idx, (
        "runner must thread work_ticket_idx into register-files so the data "
        "plane can mint unique, ticket-traceable lake filenames"
    )
    files = register_call[2]
    assert files == {
        "reference_sequences.parquet": "reference_sequences",
        "reference_membership.parquet": "reference_membership",
        "reference_taxonomy.parquet": "reference_taxonomy",
        "reference_sequence_chunks/part_00000.parquet": "reference_sequence_chunks",
        "reference_sequence_chunks/part_00001.parquet": "reference_sequence_chunks",
    }


async def test_threads_inputs_through_workspace(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    workspace = workspace_root / str(work_ticket_idx)
    _populate_step_outputs(backend, workspace)

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # hash got fasta_path from action_context.
    hash_call = next(c for c in backend.calls if c[0] == "hash")
    assert hash_call[1]["fasta_path"] == pending_work_ticket["fasta_path"]

    # load got fasta_path + manifest (hash output) + feature_map (mint output).
    # `manifest` comes from FakeBackendClient.outputs_for, which the test
    # scripted at `<workspace>/manifest.parquet`. `feature_map` is written
    # by the mint-features library spy into the entry's per-attempt
    # workspace (workspace/<entry-name>/attempt-<N>/ — runner.py owns this
    # layout so retries don't leak stale artifacts at the verifier).
    load_call = next(c for c in backend.calls if c[0] == "load")
    assert load_call[1]["fasta_path"] == pending_work_ticket["fasta_path"]
    assert load_call[1]["manifest"] == workspace / "manifest.parquet"
    assert (
        load_call[1]["feature_map"]
        == workspace / "mint-features" / "attempt-0" / "feature_map.parquet"
    )


async def test_creates_workspace_directory(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    workspace_root = tmp_path / "ws_does_not_exist"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    assert (workspace_root / str(work_ticket_idx)).is_dir()


async def test_skips_redundant_status_patches(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """write-membership and register-files don't declare target_status,
    so the runner should reuse the previous status (minting / loading
    respectively) instead of re-PATCHing the same value. With the new
    transition_reference_status, a same-status PATCH would raise
    IllegalStatusTransition; a regression here would crash the workflow.
    Reaching COMPLETED proves the short-circuit fired."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == "completed"


async def test_swallows_failure_status_patch_error(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """If the best-effort failure_status PATCH itself raises, the runner
    still marks the work_ticket FAILED and re-raises the *original*
    primitive-level exception (not the secondary PATCH failure)."""
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import reference as _ref

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    library_spy.state["fail_on"] = LibraryPrimitive.MINT_FEATURES

    real_transition = _ref.transition_reference_status

    async def transition_then_fail(pool, reference_idx, target):
        if str(target) == "failed":
            raise RuntimeError("simulated failure_status PATCH failure")
        return await real_transition(pool, reference_idx, target)

    monkeypatch.setattr(
        "qiita_control_plane.runner.transition_reference_status", transition_then_fail
    )

    with pytest.raises(RuntimeError, match="simulated mint-features failure"):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert state == "failed"


# =============================================================================
# Retry-loop tests
# =============================================================================


class _RetryingBackendClient(_LocalLikeBackendMixin):
    """Backend stub that raises BackendFailure on the first N attempts of
    a named step, then succeeds. Used to drive the retry loop without
    needing a real orchestrator. Each call increments the per-step
    counter so an instance can fail one step transiently while another
    succeeds first try.

    The raise models the LocalBackend failing in-process at submit time —
    the mixin's `submit_step` calls `run_step` and lets the BackendFailure
    propagate, exactly as a synchronous backend would."""

    def __init__(
        self,
        *,
        fail_step: str,
        fail_n_times: int,
        kind,  # FailureKind
        outputs_on_success: dict[str, Path] | None = None,
    ) -> None:
        self.fail_step = fail_step
        self.fail_n_times = fail_n_times
        self.kind = kind
        self.outputs_on_success = outputs_on_success or {}
        self.attempts: dict[str, int] = {}
        self.inputs: dict[str, list[dict]] = {}

    async def run_step(
        self,
        *,
        step_name: str,
        inputs: dict[str, Path],
        workspace: Path,
        scope_target: dict,
        work_ticket_idx: int,
        container: str | None = None,
        module: str | None = None,
        entrypoint: str | None = None,
        baseline_resources=None,
    ) -> dict[str, Path]:
        from qiita_common.backend_failure import BackendFailure
        from qiita_common.models import WorkTicketFailureStage

        del scope_target, work_ticket_idx, container, module, entrypoint, baseline_resources
        self.attempts[step_name] = self.attempts.get(step_name, 0) + 1
        self.inputs.setdefault(step_name, []).append(dict(inputs))
        if step_name == self.fail_step and self.attempts[step_name] <= self.fail_n_times:
            raise BackendFailure(
                kind=self.kind,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason=f"simulated {self.kind.value} attempt {self.attempts[step_name]}",
            )
        for path in self.outputs_on_success.values():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch(exist_ok=True)
        return self.outputs_on_success


async def test_retry_succeeds_after_transient_failure(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A transient BackendFailure on the hash step is retried; the
    second attempt succeeds and the workflow completes. retry_count is
    bumped to 1 in the process."""
    from qiita_common.backend_failure import FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = workspace_root / str(work_ticket_idx)

    # Backend fails the FIRST hash attempt with NODE_FAIL (retriable),
    # succeeds on the second. Load step has its own success output.
    class _Backend(_RetryingBackendClient):
        async def run_step(
            self, *, step_name, inputs, workspace, scope_target, work_ticket_idx, **kw
        ):
            self.attempts[step_name] = self.attempts.get(step_name, 0) + 1
            if step_name == "load":
                workspace.mkdir(parents=True, exist_ok=True)
                (workspace / "staging").mkdir(parents=True, exist_ok=True)
                (workspace / "staging" / "reference_sequences.parquet").touch()
                return {"staging_dir": workspace / "staging"}
            # Reset the counter increment super does (we already counted)
            # then delegate so the fail-N-times logic keeps working.
            self.attempts[step_name] -= 1
            return await super().run_step(
                step_name=step_name,
                inputs=inputs,
                workspace=workspace,
                scope_target=scope_target,
                work_ticket_idx=work_ticket_idx,
                **kw,
            )

    backend = _Backend(
        fail_step="hash",
        fail_n_times=1,
        kind=FailureKind.NODE_FAIL,
        outputs_on_success={"manifest": workspace / "manifest.parquet"},
    )

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # Workflow completed despite the retry.
    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_type, failure_stage, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "completed"
    assert row["retry_count"] == 1
    # COMPLETED tickets carry no failure_* (DB CHECK enforces).
    assert row["failure_type"] is None
    assert row["failure_stage"] is None
    assert row["failure_reason"] is None
    # Hash step ran twice (one fail + one success); load ran once.
    assert backend.attempts == {"hash": 2, "load": 1}


def _hash_and_load_outputs(workspace: Path) -> dict[str, Path]:
    (workspace / "staging").mkdir(parents=True, exist_ok=True)
    (workspace / "staging" / "reference_sequences.parquet").touch()
    return {"manifest": workspace / "manifest.parquet", "staging_dir": workspace / "staging"}


async def _declare_final_attempt(pool, action, *, module: str | None = None) -> None:
    """Point the `hash` step's `params:` at the runner's final-attempt binding, and
    optionally make it a native step so the runner asks the backend for a plan."""
    from qiita_control_plane.runner._workflow import FINAL_ATTEMPT_BINDING

    action_id, version = action
    steps = json.loads(
        await pool.fetchval(
            "SELECT steps FROM qiita.action WHERE action_id = $1 AND version = $2",
            action_id,
            version,
        )
    )
    hash_step = next(s for s in steps if s["name"] == "hash")
    hash_step["params"] = {FINAL_ATTEMPT_BINDING: "final_attempt"}
    if module is not None:
        del hash_step["container"], hash_step["entrypoint"]
        hash_step["module"] = module
    await pool.execute(
        "UPDATE qiita.action SET steps = $3::jsonb WHERE action_id = $1 AND version = $2",
        action_id,
        version,
        json.dumps(steps),
    )


async def _set_ticket(pool, work_ticket_idx: int, *, max_retries: int, action_context=None) -> None:
    await pool.execute(
        "UPDATE qiita.work_ticket SET max_retries = $2,"
        " action_context = COALESCE($3::jsonb, action_context) WHERE work_ticket_idx = $1",
        work_ticket_idx,
        max_retries,
        None if action_context is None else json.dumps(action_context),
    )


@pytest.mark.parametrize(
    ("max_retries", "expected"),
    [(3, ["False", "False", "False", "True"]), (0, ["True"])],
    ids=["last-of-four", "no-retries"],
)
async def test_final_attempt_is_bound_only_when_a_failure_would_not_be_retried(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, max_retries, expected
):
    from qiita_common.backend_failure import FailureKind

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = tmp_path / "ws" / str(work_ticket_idx)
    await _declare_final_attempt(postgres_pool, pending_work_ticket["action"])
    await _set_ticket(postgres_pool, work_ticket_idx, max_retries=max_retries)
    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=max_retries,
        kind=FailureKind.NODE_FAIL,
        outputs_on_success=_hash_and_load_outputs(workspace),
    )

    await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert [i["final_attempt"] for i in backend.inputs["hash"]] == expected


async def test_final_attempt_is_not_bound_to_a_step_that_does_not_declare_it(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    from qiita_common.backend_failure import FailureKind

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = tmp_path / "ws" / str(work_ticket_idx)
    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=1,
        kind=FailureKind.NODE_FAIL,
        outputs_on_success=_hash_and_load_outputs(workspace),
    )

    await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert all("final_attempt" not in i for i in backend.inputs["hash"])


async def test_a_submitted_final_attempt_is_overwritten_by_the_runner(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    from qiita_common.backend_failure import FailureKind

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = tmp_path / "ws" / str(work_ticket_idx)
    await _declare_final_attempt(postgres_pool, pending_work_ticket["action"])
    await _set_ticket(
        postgres_pool,
        work_ticket_idx,
        max_retries=3,
        action_context={
            "fasta_path": str(pending_work_ticket["fasta_path"]),
            "final_attempt": True,
        },
    )
    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=1,
        kind=FailureKind.NODE_FAIL,
        outputs_on_success=_hash_and_load_outputs(workspace),
    )

    await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert [i["final_attempt"] for i in backend.inputs["hash"]] == ["False", "False"]


async def test_the_plan_request_is_never_final_whatever_the_ticket_submits(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """The plan is fetched once, before any attempt, so it never sees a submitted value."""
    from qiita_common.backend_failure import FailureKind

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = tmp_path / "ws" / str(work_ticket_idx)
    await _declare_final_attempt(
        postgres_pool, pending_work_ticket["action"], module="qiita_compute_orchestrator.jobs.hash"
    )
    await _set_ticket(
        postgres_pool,
        work_ticket_idx,
        max_retries=3,
        action_context={
            "fasta_path": str(pending_work_ticket["fasta_path"]),
            "final_attempt": True,
        },
    )
    planned: list[dict] = []

    class _Backend(_RetryingBackendClient):
        async def plan_step(self, *, inputs, **_kw):
            planned.append(dict(inputs))
            return None

    backend = _Backend(
        fail_step="hash",
        fail_n_times=1,
        kind=FailureKind.NODE_FAIL,
        outputs_on_success=_hash_and_load_outputs(workspace),
    )

    await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert [p["final_attempt"] for p in planned] == ["False"]
    assert [i["final_attempt"] for i in backend.inputs["hash"]] == ["False", "False"]


async def test_a_final_attempt_that_fails_transiently_ends_the_ticket_retries_exhausted(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """The flag and the retry loop decide on the same count: the attempt bound True is the
    last one, and its transient failure is not retried."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    await _declare_final_attempt(postgres_pool, pending_work_ticket["action"])
    backend = _RetryingBackendClient(fail_step="hash", fail_n_times=999, kind=FailureKind.NODE_FAIL)

    with pytest.raises(BackendFailure):
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert [i["final_attempt"] for i in backend.inputs["hash"]] == [
        "False",
        "False",
        "False",
        "True",
    ]
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["failure_reason"].startswith(f"{FailureKind.RETRIES_EXHAUSTED.value} (3/3)")


async def test_retry_uses_isolated_per_attempt_workspace(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """Each attempt of a retried entry gets its own workspace dir, and
    failed-attempt dirs persist on disk (postmortem-friendly). Prevents
    stale outputs from a failed attempt #0 from leaking into the
    verifier's "every file under output_path must be in manifest" check
    on attempt #1."""
    from qiita_common.backend_failure import BackendFailure, FailureKind
    from qiita_common.models import WorkTicketFailureStage

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    class _RecordingBackend(_LocalLikeBackendMixin):
        """Records the workspace path the runner hands the backend on each
        call. Hash fails once (drops a stale file in its given workspace
        first to simulate a partial container write), then succeeds."""

        def __init__(self) -> None:
            self.workspaces: list[tuple[str, Path]] = []
            self.attempts: dict[str, int] = {}

        async def run_step(
            self, *, step_name, inputs, workspace, scope_target, work_ticket_idx, **_kw
        ):
            self.workspaces.append((step_name, workspace))
            self.attempts[step_name] = self.attempts.get(step_name, 0) + 1
            if step_name == "hash" and self.attempts["hash"] == 1:
                workspace.mkdir(parents=True, exist_ok=True)
                (workspace / "partial.parquet").write_bytes(b"stale junk")
                raise BackendFailure(
                    kind=FailureKind.NODE_FAIL,
                    stage=WorkTicketFailureStage.STEP_RUN,
                    step_name=step_name,
                    reason="simulated transient failure",
                )
            if step_name == "load":
                workspace.mkdir(parents=True, exist_ok=True)
                staging = workspace / "staging"
                staging.mkdir(parents=True, exist_ok=True)
                (staging / "reference_sequences.parquet").touch()
                return {"staging_dir": staging}
            manifest = workspace / "manifest.parquet"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.touch()
            return {"manifest": manifest}

    backend = _RecordingBackend()
    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    hash_calls = [ws for (name, ws) in backend.workspaces if name == "hash"]
    workspace = workspace_root / str(work_ticket_idx)
    assert hash_calls == [
        workspace / "hash" / "attempt-0",
        workspace / "hash" / "attempt-1",
    ]
    # Failed attempt's artifacts are preserved on disk for postmortem.
    assert (workspace / "hash" / "attempt-0" / "partial.parquet").exists()
    # Successful attempt has its own clean dir — no `partial.parquet` from #0.
    assert (workspace / "hash" / "attempt-1").exists()
    assert not (workspace / "hash" / "attempt-1" / "partial.parquet").exists()


async def test_retry_exhausted_marks_failed_with_permanent_type(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """Transient failures keep retrying until retry_count == max_retries,
    then transition to FAILED with failure_type='permanent' so the notify
    sweeper emails it; the reason keeps the last attempt's kind."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    # max_retries default is 3 → 4 total attempts (1 initial + 3 retries).
    # Backend always fails the hash step transiently.
    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=999,  # never succeed
        kind=FailureKind.NODE_FAIL,
    )

    with pytest.raises(BackendFailure):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, max_retries,"
        "       failure_type, failure_stage, failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == row["max_retries"] == 3
    assert row["failure_type"] == "permanent"
    assert row["failure_stage"] == "step_run"
    assert row["failure_step_name"] == "hash"
    exhausted = FailureKind.RETRIES_EXHAUSTED.value
    assert row["failure_reason"].startswith(f"{exhausted} (3/3); last failure [node_fail]")
    # 4 total attempts: 1 initial + 3 retries.
    assert backend.attempts["hash"] == 4


class _BusyBackendClient(_RetryingBackendClient):
    """Refuses the `hash` step `fail_n_times` times with the reason a native step
    reports for a busy data plane, then succeeds. Records the ticket's
    `transient_reason` as each attempt starts."""

    def __init__(self, pool, *, fail_n_times: int, reason: str, outputs_on_success) -> None:
        from qiita_common.backend_failure import FailureKind

        super().__init__(
            fail_step="hash",
            fail_n_times=fail_n_times,
            kind=FailureKind.DATA_PLANE_TRANSIENT,
            outputs_on_success=outputs_on_success,
        )
        self.pool = pool
        self.reason = reason
        self.transient_reasons: list[str | None] = []

    async def run_step(self, *, step_name, inputs, workspace, work_ticket_idx, **kw):
        from qiita_common.backend_failure import BackendFailure

        if step_name == "load":
            (workspace / "staging").mkdir(parents=True, exist_ok=True)
            (workspace / "staging" / "reference_sequences.parquet").touch()
            return {"staging_dir": workspace / "staging"}
        self.transient_reasons.append(
            await self.pool.fetchval(
                "SELECT transient_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                work_ticket_idx,
            )
        )
        try:
            return await super().run_step(
                step_name=step_name,
                inputs=inputs,
                workspace=workspace,
                work_ticket_idx=work_ticket_idx,
                **kw,
            )
        except BackendFailure as exc:
            raise BackendFailure(
                kind=exc.kind, stage=exc.stage, step_name=exc.step_name, reason=self.reason
            ) from None


def _busy_reason() -> str:
    from qiita_control_plane.testing.flight import REAL_BUSY_REFUSAL

    return f"native job 'qiita_compute_orchestrator.jobs.align_denovo': {REAL_BUSY_REFUSAL}"


async def test_busy_data_plane_is_retried_without_spending_retries(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """A step refused by a busy data plane more times than `max_retries` allows still
    completes: busy refusals are retried apart from the ticket's retry budget, the
    ticket shows why it is waiting, and the marker is cleared once the step runs."""
    from qiita_control_plane.runner import _workflow

    monkeypatch.setattr(_workflow, "_DATA_PLANE_BUSY_RETRY_BASE_SECONDS", 0.0)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = _BusyBackendClient(
        postgres_pool,
        fail_n_times=5,
        reason=_busy_reason(),
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, max_retries, transient_reason, transient_since"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == WorkTicketState.COMPLETED.value
    assert row["retry_count"] == 0
    assert row["max_retries"] == 3
    assert backend.attempts["hash"] == 6
    assert backend.transient_reasons == [None] + [
        f"hash: data plane busy, refusal {n}" for n in range(1, 6)
    ]
    assert row["transient_reason"] is None
    assert row["transient_since"] is None


async def test_busy_data_plane_wait_stops_when_the_ticket_is_force_failed(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """An operator force-fail that lands while the runner waits out a busy refusal
    stops the runner after the wait, before it submits another attempt, and keeps
    the operator's failure."""
    from qiita_control_plane.runner import _base, _workflow

    monkeypatch.setattr(_workflow, "_DATA_PLANE_BUSY_RETRY_BASE_SECONDS", 0.0)
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    note = _base._note_transient_retry

    async def _note_then_force_fail(pool, idx, reason):
        await note(pool, idx, reason)
        await pool.execute(
            "UPDATE qiita.work_ticket SET state = $2, failure_type = $3,"
            " failure_stage = $4, failure_reason = 'operator force-fail'"
            " WHERE work_ticket_idx = $1",
            idx,
            WorkTicketState.FAILED.value,
            FailureType.PERMANENT.value,
            WorkTicketFailureStage.SUBMISSION.value,
        )

    monkeypatch.setattr(_base, "_note_transient_retry", _note_then_force_fail)
    backend = _BusyBackendClient(
        postgres_pool, fail_n_times=999, reason=_busy_reason(), outputs_on_success={}
    )

    await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

    assert backend.attempts["hash"] == 1
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, transient_reason FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == WorkTicketState.FAILED.value
    assert row["failure_reason"] == "operator force-fail"
    assert row["transient_reason"] is None


async def test_busy_data_plane_past_the_window_spends_the_ordinary_retries(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """Once the busy window has passed, a refusal is an ordinary transient failure: it
    spends `max_retries` and then fails the ticket `retries_exhausted`."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    from qiita_control_plane.runner import _workflow

    monkeypatch.setattr(_workflow, "_DATA_PLANE_BUSY_RETRY_WINDOW_SECONDS", 0.0)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = _BusyBackendClient(
        postgres_pool, fail_n_times=999, reason=_busy_reason(), outputs_on_success={}
    )

    with pytest.raises(BackendFailure):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_reason FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == WorkTicketState.FAILED.value
    assert row["retry_count"] == 3
    exhausted = FailureKind.RETRIES_EXHAUSTED.value
    last = f"{exhausted} (3/3); last failure [{FailureKind.DATA_PLANE_TRANSIENT.value}]"
    assert row["failure_reason"].startswith(last)
    assert backend.attempts["hash"] == 4


async def test_other_data_plane_transient_failure_spends_the_ordinary_retries(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """Only the busy refusal is retried apart from `max_retries`: an expired token, the
    same failure kind with a different reason, spends the ticket's retries as before."""
    from qiita_common.backend_failure import BackendFailure

    from qiita_control_plane.runner import _workflow

    monkeypatch.setattr(_workflow, "_DATA_PLANE_BUSY_RETRY_BASE_SECONDS", 0.0)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = _BusyBackendClient(
        postgres_pool,
        fail_n_times=999,
        reason="native job: Flight returned unauthenticated error, with message: ticket expired",
        outputs_on_success={},
    )

    with pytest.raises(BackendFailure):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == WorkTicketState.FAILED.value
    assert row["retry_count"] == 3
    assert backend.attempts["hash"] == 4
    assert backend.transient_reasons == [None] * 4


async def test_permanent_failure_skips_retry_loop(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A permanent BackendFailure (BAD_INPUT) does NOT retry — straight
    to FAILED with failure_type='permanent', retry_count=0."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=999,
        kind=FailureKind.BAD_INPUT,
    )

    with pytest.raises(BackendFailure):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_type, failure_step_name"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == 0  # no retries attempted
    assert row["failure_type"] == "permanent"
    assert row["failure_step_name"] == "hash"
    # Exactly one attempt — permanent failures don't loop.
    assert backend.attempts["hash"] == 1


async def test_oom_at_memory_ceiling_fails_without_retry(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """An OOM_KILLED step that is ALREADY at the action memory ceiling does not
    retry: memory escalation has no headroom (a re-run would OOM identically),
    so the runner reclassifies it as a permanent RESOURCE_CEILING_EXHAUSTED and
    fails immediately — instead of burning the retry budget on a guaranteed
    repeat. This fixture's action has mem_ceiling_gb == the hash step's baseline
    mem_gb (1), so the very first OOM is at the ceiling."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=999,  # would never succeed if it kept retrying
        kind=FailureKind.OOM_KILLED,
    )

    with pytest.raises(BackendFailure) as exc_info:
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)
    assert exc_info.value.kind is FailureKind.RESOURCE_CEILING_EXHAUSTED

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_type, failure_stage,"
        "       failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == 0  # fail-fast: no retry consumed
    assert row["failure_type"] == "permanent"
    assert row["failure_stage"] == "step_run"
    assert row["failure_step_name"] == "hash"
    # The kind is asserted on the raised exception above; failure_reason carries
    # the human explanation (exc.reason), which names the exhausted ceiling.
    assert "memory ceiling" in row["failure_reason"]
    # Exactly one attempt — the at-ceiling OOM does not loop.
    assert backend.attempts["hash"] == 1


async def test_timeout_at_walltime_ceiling_fails_without_retry(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """Mirror of the OOM case for walltime: a TIMEOUT_BEFORE_START step already
    at the action walltime ceiling fails-fast as RESOURCE_CEILING_EXHAUSTED
    rather than re-running at the same limit. This fixture's walltime ceiling
    (1 minute) equals the hash step's baseline walltime (PT1M), so the first
    timeout is at the ceiling."""
    from qiita_common.backend_failure import BackendFailure, FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]

    backend = _RetryingBackendClient(
        fail_step="hash",
        fail_n_times=999,
        kind=FailureKind.TIMEOUT_BEFORE_START,
    )

    with pytest.raises(BackendFailure) as exc_info:
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)
    assert exc_info.value.kind is FailureKind.RESOURCE_CEILING_EXHAUSTED

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_type, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == 0
    assert row["failure_type"] == "permanent"
    assert "walltime ceiling" in row["failure_reason"]
    assert backend.attempts["hash"] == 1


# =============================================================================
# Persisted escalated resource floor — the ladder survives restart / redrive
# =============================================================================
#
# The escalated floor used to live only in a local variable, so a CP restart or
# a `/run` redrive discarded it and the ticket re-burned a failing attempt
# climbing back to a size it had already reached. It is now written to
# `qiita.work_ticket.escalated_resource_floor` per step as it grows, and seeded
# from there on every run.
#
# `reference_add_action` deliberately pins its ceilings AT the hash step's
# baseline (mem 1 GB, walltime 1 min) so the at-ceiling fail-fast tests above
# work, which leaves escalation no headroom. These tests need a ladder, so they
# use their own action with room above the same baselines:
#
#     memory   1 → 2 → 4 → 8 (ceiling)
#     walltime 1m → 2m → 4m → 8m (ceiling)


class _RecordingBackendClient(_RetryingBackendClient):
    """`_RetryingBackendClient` that also records the resources each attempt was
    dispatched at. The parent drops `baseline_resources`; the escalation tests
    assert on exactly that, since the size a step is submitted at is the whole
    observable behavior of the floor."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        # (step_name, mem_gb, walltime_seconds) per submit, in dispatch order.
        self.dispatched: list[tuple[str, int, int]] = []

    async def run_step(self, *, step_name, inputs, workspace, scope_target, work_ticket_idx, **kw):
        baseline = kw.get("baseline_resources")
        if baseline is not None:
            self.dispatched.append((step_name, baseline.mem_gb, baseline.walltime_seconds))
        # `load` is not under test here — hand it the staging dir register-files
        # expects so the workflow can reach COMPLETED, and count it ourselves
        # since we don't delegate. `hash` drives the ladder and goes through the
        # parent, which does its own counting alongside the fail-N-times logic.
        if step_name == "load":
            self.attempts[step_name] = self.attempts.get(step_name, 0) + 1
            (workspace / "staging").mkdir(parents=True, exist_ok=True)
            (workspace / "staging" / "reference_sequences.parquet").touch()
            return {"staging_dir": workspace / "staging"}
        return await super().run_step(
            step_name=step_name,
            inputs=inputs,
            workspace=workspace,
            scope_target=scope_target,
            work_ticket_idx=work_ticket_idx,
            **kw,
        )

    def sizes_for(self, step_name: str) -> list[tuple[int, int]]:
        return [(mem, wall) for name, mem, wall in self.dispatched if name == step_name]


@pytest.fixture
async def escalating_action(postgres_pool):
    """`reference-add` with ceilings ABOVE the hash step's baseline, so the
    OOM / TIMEOUT ladders actually have rungs to climb."""
    action_id = "reference-add"
    version = f"runner-escalation-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, "
        "  context_schema, steps, "
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, "
        "  success_status, failure_status"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "  $5::jsonb, $6::jsonb, 1, 8, '8 minutes', $7, $8)",
        action_id,
        version,
        ["feature:mint", "reference:write", "reference:register_files"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_REFERENCE_ADD_STEPS),
        "active",
        "failed",
    )
    yield action_id, version
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        action_id,
        version,
    )


@pytest.fixture
async def escalating_work_ticket(postgres_pool, escalating_action, reference_idx, tmp_path):
    action_id, version = escalating_action
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    yield {"work_ticket_idx": idx, "reference_idx": reference_idx, "fasta_path": fasta}
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)


async def _escalated_floor(pool, work_ticket_idx: int):
    raw = await pool.fetchval(
        "SELECT escalated_resource_floor FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    return json.loads(raw) if isinstance(raw, str) else raw


async def test_oom_escalation_persists_the_memory_floor(
    postgres_pool, escalating_work_ticket, library_spy, tmp_path
):
    """Each OOM retry writes the grown memory floor to the ticket before
    re-queuing, so the ladder's position is durable the moment it is learned.
    Two OOMs climb 1 → 2 → 4 GB; the third attempt succeeds at 4."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]

    backend = _RecordingBackendClient(
        fail_step="hash",
        fail_n_times=2,
        kind=FailureKind.OOM_KILLED,
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )
    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # The observable behavior: each retry was submitted at the grown size.
    assert [mem for mem, _wall in backend.sizes_for("hash")] == [1, 2, 4]
    # ... and the last floor learned is on the ticket, not just in memory.
    assert await _escalated_floor(postgres_pool, work_ticket_idx) == {"hash": {"mem_gb": 4}}


async def test_run_seeds_memory_floor_from_the_persisted_value(
    postgres_pool, escalating_work_ticket, library_spy, tmp_path
):
    """The regression this column exists for. A ticket that already escalated
    `hash` to 4 GB dispatches its NEXT run at 4 GB — not back at the 1 GB YAML
    baseline. Before this, a CP restart or a `/run` redrive re-burned a failing
    attempt climbing back to a size the ticket had already reached."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
        json.dumps({"hash": {"mem_gb": 4, "walltime_seconds": 240}}),
    )

    backend = _RecordingBackendClient(
        fail_step="none",
        fail_n_times=0,
        kind=FailureKind.OOM_KILLED,
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )
    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # One dispatch, at the persisted floor on BOTH axes (baseline is 1 GB / 60s).
    assert backend.sizes_for("hash") == [(4, 240)]
    # A step with no persisted floor is untouched — the floor is per step, which
    # is why it is not folded into the ticket-wide `resource_override`.
    assert backend.sizes_for("load") == [(1, 60)]


async def test_walltime_escalation_merges_without_clobbering_memory(
    postgres_pool, escalating_work_ticket, library_spy, tmp_path
):
    """The two axes escalate from separate arms of the retry loop, so writing
    one must merge into the step's existing object rather than replace it. A
    ticket carrying a memory floor that then TIMES OUT keeps both."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
        json.dumps({"hash": {"mem_gb": 4}}),
    )

    backend = _RecordingBackendClient(
        fail_step="hash",
        fail_n_times=1,
        kind=FailureKind.TIMEOUT_BEFORE_START,
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )
    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # Attempt 0 runs at the persisted memory floor with the BASELINE walltime
    # (nothing has timed out yet); attempt 1 keeps the memory floor and doubles
    # walltime 60s → 120s.
    assert backend.sizes_for("hash") == [(4, 60), (4, 120)]
    assert await _escalated_floor(postgres_pool, work_ticket_idx) == {
        "hash": {"mem_gb": 4, "walltime_seconds": 120}
    }


async def test_seeded_floor_at_the_ceiling_fails_fast_without_climbing(
    postgres_pool, escalating_work_ticket, library_spy, tmp_path
):
    """The flip side of resuming the ladder, and the most visible new behavior:
    a ticket whose persisted floor is already AT the action ceiling no longer
    re-climbs to it before failing. It runs once at the ceiling, the escalation
    returns the floor unchanged (saturation), and the OOM is reclassified
    permanent. Before the floor was persisted this ticket would have restarted
    at the 1 GB baseline and burned three attempts getting back to 8."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
        json.dumps({"hash": {"mem_gb": 8}}),  # == the action's mem ceiling
    )

    backend = _RecordingBackendClient(
        fail_step="hash",
        fail_n_times=999,
        kind=FailureKind.OOM_KILLED,
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )
    with pytest.raises(BackendFailure) as exc_info:
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)
    assert exc_info.value.kind is FailureKind.RESOURCE_CEILING_EXHAUSTED

    # Exactly one attempt, at the ceiling — no climb, no retry budget spent.
    assert backend.sizes_for("hash") == [(8, 60)]
    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == 0
    # Saturated: the floor is unchanged, not grown past the ceiling.
    assert await _escalated_floor(postgres_pool, work_ticket_idx) == {"hash": {"mem_gb": 8}}


@pytest.mark.parametrize(
    ("override_mem_gb", "persisted_mem_gb", "expected"),
    [
        (2, 4, 4),  # the learned floor is higher — it wins
        (4, 2, 4),  # the static override is higher — it wins
    ],
)
async def test_memory_floor_composes_static_override_with_persisted(
    postgres_pool,
    escalating_work_ticket,
    library_spy,
    tmp_path,
    override_mem_gb,
    persisted_mem_gb,
    expected,
):
    """Both are raise-only floors, so the seed is their max in either direction.
    The learned floor normally dominates (it grew from a resolution that already
    included the override), but the composition must not depend on that."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket"
        "   SET resource_override = $2::jsonb, escalated_resource_floor = $3::jsonb"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
        json.dumps({"mem_gb": override_mem_gb}),
        json.dumps({"hash": {"mem_gb": persisted_mem_gb}}),
    )

    backend = _RecordingBackendClient(
        fail_step="none",
        fail_n_times=0,
        kind=FailureKind.OOM_KILLED,
        outputs_on_success={"manifest": workspace_root / str(work_ticket_idx) / "manifest.parquet"},
    )
    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    assert backend.sizes_for("hash") == [(expected, 60)]
    # `load` has no persisted floor, so it sees the ticket-wide override alone —
    # which is the difference between the two columns, in one assertion.
    assert backend.sizes_for("load") == [(override_mem_gb, 60)]


async def test_persist_escalated_floor_raises_when_ticket_is_gone(postgres_pool):
    """Not best-effort: a lost write silently reintroduces the re-climb this
    column exists to prevent, so a missing row raises rather than no-ops."""
    from qiita_control_plane.runner import _persist_escalated_floor

    with pytest.raises(RuntimeError, match="row not found"):
        await _persist_escalated_floor(postgres_pool, 2**62, step_name="assemble", mem_gb=384)


async def test_persist_escalated_floor_rounds_walltime_up(postgres_pool, escalating_work_ticket):
    """Whole seconds on the wire, rounded UP. A fractional walltime (ISO 8601
    admits one) truncated DOWN would leave the stored floor below the ceiling it
    was clamped to, so the ceiling-exhaustion fail-fast would miss once and burn
    an attempt at a size that just failed."""
    from qiita_control_plane.runner import _persist_escalated_floor

    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]
    await _persist_escalated_floor(
        postgres_pool,
        work_ticket_idx,
        step_name="hash",
        walltime=timedelta(seconds=119.4),
    )
    assert await _escalated_floor(postgres_pool, work_ticket_idx) == {
        "hash": {"walltime_seconds": 120}
    }


async def test_persist_escalated_floor_requires_an_axis(postgres_pool, escalating_work_ticket):
    """A call recording nothing is a programming bug in the retry loop, not a
    no-op to swallow."""
    from qiita_control_plane.runner import _persist_escalated_floor

    with pytest.raises(ValueError, match="no axis to record"):
        await _persist_escalated_floor(
            postgres_pool,
            escalating_work_ticket["work_ticket_idx"],
            step_name="hash",
        )


async def test_fetch_work_ticket_decodes_escalated_resource_floor(
    postgres_pool, escalating_work_ticket
):
    """Same JSONB-decode seam as `resource_override`: asyncpg returns JSONB as a
    *string* with no codec registered, and `run_workflow` indexes the decoded
    object. NULL (never escalated) must stay None."""
    from qiita_control_plane.runner import _fetch_work_ticket

    work_ticket_idx = escalating_work_ticket["work_ticket_idx"]

    fresh = await _fetch_work_ticket(postgres_pool, work_ticket_idx)
    assert fresh["escalated_resource_floor"] is None

    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
        " WHERE work_ticket_idx = $1",
        work_ticket_idx,
        json.dumps({"assemble": {"mem_gb": 384, "walltime_seconds": 115200}}),
    )
    escalated = await _fetch_work_ticket(postgres_pool, work_ticket_idx)
    assert escalated["escalated_resource_floor"] == {
        "assemble": {"mem_gb": 384, "walltime_seconds": 115200}
    }


async def test_unwrapped_exception_marks_failed_as_permanent(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A LIBRARY primitive raising plain Python (not BackendFailure)
    becomes failure_type='permanent' with kind UNKNOWN_PERMANENT in the
    reason. The retry loop only fires on BackendFailure; plain
    exceptions skip it because there's no classification to dispatch on."""
    from qiita_common.api_paths import LibraryPrimitive

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    library_spy.state["fail_on"] = LibraryPrimitive.MINT_FEATURES

    with pytest.raises(RuntimeError, match="simulated mint-features failure"):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, failure_type, failure_stage, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["retry_count"] == 0
    assert row["failure_type"] == "permanent"
    assert row["failure_stage"] == "step_run"
    assert "RuntimeError" in row["failure_reason"]


async def test_transient_db_error_marks_failed_as_retriable(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """A transient CP-DB error on one of the runner's OWN DB calls — modeled
    here as a bare `asyncio.TimeoutError` (exactly how asyncpg surfaces a
    `command_timeout`) from the step's write-ahead `record_submitting` — is
    recorded `failure_type='retriable'`, NOT 'permanent'. That is the #214 fix:
    a transient DB hiccup must not abandon a healthy in-flight job as a
    deterministic failure; RETRIABLE lets a `/run` redrive re-attempt. Contrast
    `test_unwrapped_exception_marks_failed_as_permanent` (a real Python bug stays
    permanent)."""
    from qiita_control_plane import runner as _runner

    monkeypatch.setattr(_runner, "_RUNNER_DB_BACKOFF_SECONDS", 0.0)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()

    async def boom_record_submitting(*_a, **_k):
        # Bare TimeoutError (empty args) — what a 10s asyncpg command_timeout
        # raises, and `asyncio.TimeoutError is TimeoutError` in 3.11+.
        raise TimeoutError

    monkeypatch.setattr(_runner.step_progress, "record_submitting", boom_record_submitting)

    with pytest.raises(TimeoutError):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_stage, failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert row["state"] == "failed"
    assert row["failure_type"] == "retriable"  # the fix — not 'permanent'
    assert row["failure_stage"] == "step_run"
    assert row["failure_step_name"] == "hash"  # first step, where the write-ahead fired
    assert "transient control-plane DB error" in row["failure_reason"]
    assert "TimeoutError" in row["failure_reason"]


async def test_retry_observable_via_state_transitions(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """Each transient retry transitions PROCESSING → QUEUED → PROCESSING.
    Verified by observing the work_ticket state through a `before_each`
    hook installed on the backend stub: when run_step is invoked, the
    ticket must be in PROCESSING (not QUEUED — the runner re-transitions
    before each attempt).

    Uses NODE_FAIL (a transient infra kind that retries at the same
    allocation), NOT OOM_KILLED: this fixture's action has mem baseline ==
    ceiling (1 GB), so an OOM would saturate memory escalation on the first
    attempt and fail-fast as RESOURCE_CEILING_EXHAUSTED — see
    test_oom_at_memory_ceiling_fails_without_retry."""
    from qiita_common.backend_failure import FailureKind

    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    workspace = workspace_root / str(work_ticket_idx)

    observed_states: list[str] = []

    class _Backend(_RetryingBackendClient):
        async def run_step(
            self, *, step_name, inputs, workspace, scope_target, work_ticket_idx, **kw
        ):
            state = await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                work_ticket_idx,
            )
            observed_states.append(state)
            self.attempts[step_name] = self.attempts.get(step_name, 0) + 1
            if step_name == "load":
                workspace.mkdir(parents=True, exist_ok=True)
                (workspace / "staging").mkdir(parents=True, exist_ok=True)
                (workspace / "staging" / "reference_sequences.parquet").touch()
                return {"staging_dir": workspace / "staging"}
            self.attempts[step_name] -= 1
            return await super().run_step(
                step_name=step_name,
                inputs=inputs,
                workspace=workspace,
                scope_target=scope_target,
                work_ticket_idx=work_ticket_idx,
                **kw,
            )

    backend = _Backend(
        fail_step="hash",
        fail_n_times=2,  # two transient failures, then succeeds
        kind=FailureKind.NODE_FAIL,
        outputs_on_success={"manifest": workspace / "manifest.parquet"},
    )

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # Three hash attempts + one load attempt.
    # Every attempt observed PROCESSING (the runner transitions to
    # PROCESSING before invoking the backend, even when retrying).
    assert observed_states == ["processing", "processing", "processing", "processing"]
    final = await postgres_pool.fetchrow(
        "SELECT state, retry_count FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert final["state"] == "completed"
    assert final["retry_count"] == 2


# =============================================================================
# Upload handle resolution
# =============================================================================
#
# At workflow start the runner walks `action_context` for `*_upload_idx`
# keys, looks each up in `qiita.upload`, asserts (status='ready',
# created_by == work_ticket originator), and injects the resolved staging
# path under the matching `*_path` key in the binding map. On success the
# upload rows transition ready → consumed atomically.


@pytest.fixture
async def upload_staging_root(tmp_path):
    root = tmp_path / "staging"
    root.mkdir()
    return root


async def _insert_upload(
    pool, *, principal_idx: int, status: UploadStatus = UploadStatus.READY
) -> int:
    """Insert a qiita.upload row at the given status. Status transitions
    on this domain are CHECK-gated; insert direct so tests can set up
    pending/ready/consumed/failed without going through the route."""
    completed_at = "now()" if status != UploadStatus.PENDING else "NULL"
    return await pool.fetchval(
        f"INSERT INTO qiita.upload (status, created_by_idx, completed_at)"
        f" VALUES ($1, $2, {completed_at})"
        " RETURNING upload_idx",
        status.value,
        principal_idx,
    )


@pytest.fixture
async def upload_work_ticket(
    postgres_pool, reference_add_action, reference_idx, upload_staging_root
):
    """Variant of `pending_work_ticket` whose action_context carries
    `fasta_upload_idx` rather than `fasta_path`. The principal idx is 1
    (the system principal) to match the existing fixture's hardcoded
    originator."""
    action_id, version = reference_add_action
    upload_idx = await _insert_upload(postgres_pool, principal_idx=1, status=UploadStatus.READY)
    # Materialize the staged file on disk at the canonical layout so the
    # runner's existence check (if any) wouldn't trip; the FakeBackendClient
    # doesn't actually read it.
    from qiita_common.api_paths import compute_upload_staging_path

    staging_path = compute_upload_staging_path(upload_staging_root, upload_idx)
    staging_path.parent.mkdir(parents=True, exist_ok=True)
    staging_path.write_bytes(b"")

    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_upload_idx": upload_idx}),
    )
    yield {
        "work_ticket_idx": idx,
        "reference_idx": reference_idx,
        "fasta_upload_idx": upload_idx,
        "staging_path": staging_path,
        "action": (action_id, version),
    }
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
    await postgres_pool.execute("DELETE FROM qiita.upload WHERE upload_idx = $1", upload_idx)


async def test_runner_resolves_upload_handles_and_consumes_on_success(
    postgres_pool, upload_work_ticket, library_spy, tmp_path, upload_staging_root
):
    """Happy path: a `_upload_idx` key resolves to the canonical staging
    path under the matching `_path` binding, the step sees the resolved
    Path, and the upload transitions ready → consumed on workflow success."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = upload_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(
        work_ticket_idx,
        postgres_pool,
        backend,
        workspace_root,
        upload_staging_root=upload_staging_root,
    )

    hash_call = next(c for c in backend.calls if c[0] == "hash")
    assert hash_call[1]["fasta_path"] == upload_work_ticket["staging_path"]

    status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.upload WHERE upload_idx = $1",
        upload_work_ticket["fasta_upload_idx"],
    )
    assert status == UploadStatus.CONSUMED.value


async def test_runner_rejects_unready_upload(
    postgres_pool, reference_add_action, reference_idx, tmp_path, upload_staging_root
):
    """An upload still at status='pending' fails the workflow before any
    step runs. The upload stays pending; the work_ticket transitions to
    FAILED."""
    action_id, version = reference_add_action
    pending_upload = await _insert_upload(
        postgres_pool, principal_idx=1, status=UploadStatus.PENDING
    )
    try:
        work_ticket_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, reference_idx, action_context"
            ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
            action_id,
            version,
            reference_idx,
            json.dumps({"fasta_upload_idx": pending_upload}),
        )
        try:
            backend = FakeBackendClient()
            with pytest.raises(Exception) as ei:
                await _run(
                    work_ticket_idx,
                    postgres_pool,
                    backend,
                    tmp_path,
                    upload_staging_root=upload_staging_root,
                )
            assert "pending" in str(ei.value).lower() or "ready" in str(ei.value).lower()
            # Backend never invoked — resolution gate ran before the step loop.
            assert backend.calls == []
            state = await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                work_ticket_idx,
            )
            assert state == "failed"
            status = await postgres_pool.fetchval(
                "SELECT status FROM qiita.upload WHERE upload_idx = $1", pending_upload
            )
            assert status == UploadStatus.PENDING.value, (
                "unready upload must not be moved by a rejected workflow"
            )
        finally:
            await postgres_pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.upload WHERE upload_idx = $1", pending_upload
        )


async def test_runner_rejects_consumed_upload(
    postgres_pool, reference_add_action, reference_idx, tmp_path, upload_staging_root
):
    """A consumed upload cannot be re-claimed by a second work ticket.
    One-shot semantics: status='consumed' is terminal for the consume
    path. Mint a fresh upload if you need to retry."""
    action_id, version = reference_add_action
    spent = await _insert_upload(postgres_pool, principal_idx=1, status=UploadStatus.CONSUMED)
    try:
        work_ticket_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, reference_idx, action_context"
            ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
            action_id,
            version,
            reference_idx,
            json.dumps({"fasta_upload_idx": spent}),
        )
        try:
            backend = FakeBackendClient()
            with pytest.raises(Exception):
                await _run(
                    work_ticket_idx,
                    postgres_pool,
                    backend,
                    tmp_path,
                    upload_staging_root=upload_staging_root,
                )
            assert backend.calls == []
            state = await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                work_ticket_idx,
            )
            assert state == "failed"
        finally:
            await postgres_pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
    finally:
        await postgres_pool.execute("DELETE FROM qiita.upload WHERE upload_idx = $1", spent)


async def test_runner_rejects_unknown_upload(
    postgres_pool, reference_add_action, reference_idx, tmp_path, upload_staging_root
):
    """An upload_idx that doesn't exist in qiita.upload fails the workflow
    fast — no step runs, ticket FAILED."""
    action_id, version = reference_add_action
    bogus_upload_idx = 999_999_999
    work_ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_upload_idx": bogus_upload_idx}),
    )
    try:
        backend = FakeBackendClient()
        with pytest.raises(Exception):
            await _run(
                work_ticket_idx,
                postgres_pool,
                backend,
                tmp_path,
                upload_staging_root=upload_staging_root,
            )
        assert backend.calls == []
        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert state == "failed"
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
        )


async def test_runner_rejects_upload_owned_by_other_principal(
    postgres_pool, reference_add_action, reference_idx, tmp_path, upload_staging_root
):
    """An upload created by principal A cannot be consumed by a work
    ticket whose originator is principal B. The runner enforces owner
    parity defensively even though the upload domain audience is
    admin-only today; a future tightening (per-row creator gates on /done)
    leans on the same invariant."""
    action_id, version = reference_add_action
    # Seed a second principal (idx != 1) to own the upload.
    other_pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ('upload-owner-other', 'user', 1) RETURNING idx"
    )
    try:
        foreign_upload = await _insert_upload(
            postgres_pool, principal_idx=other_pidx, status=UploadStatus.READY
        )
        try:
            work_ticket_idx = await postgres_pool.fetchval(
                "INSERT INTO qiita.work_ticket ("
                "  action_id, action_version, originator_principal_idx,"
                "  scope_target_kind, reference_idx, action_context"
                ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
                action_id,
                version,
                reference_idx,
                json.dumps({"fasta_upload_idx": foreign_upload}),
            )
            try:
                backend = FakeBackendClient()
                with pytest.raises(Exception) as ei:
                    await _run(
                        work_ticket_idx,
                        postgres_pool,
                        backend,
                        tmp_path,
                        upload_staging_root=upload_staging_root,
                    )
                msg = str(ei.value).lower()
                assert "owner" in msg or "principal" in msg or "created_by" in msg
                assert backend.calls == []
                state = await postgres_pool.fetchval(
                    "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                    work_ticket_idx,
                )
                assert state == "failed"
                # Owner-rejected upload is untouched.
                status = await postgres_pool.fetchval(
                    "SELECT status FROM qiita.upload WHERE upload_idx = $1", foreign_upload
                )
                assert status == UploadStatus.READY.value
            finally:
                await postgres_pool.execute(
                    "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
                )
        finally:
            await postgres_pool.execute(
                "DELETE FROM qiita.upload WHERE upload_idx = $1", foreign_upload
            )
    finally:
        await teardown_principals(postgres_pool, other_pidx)


# =============================================================================
# register-index dispatch
# =============================================================================


async def test_dispatch_register_index_writes_row(postgres_pool, reference_idx, tmp_path):
    """The register-index action arm reads the meta JSON named by its single
    `entry.inputs[0]` binding (native step outputs are path strings, so build
    params ride a file) and the reference_idx from scope_target, then records a
    qiita.reference_index row carrying the builder's index_type / fs_path /
    params. The binding name is NOT hardcoded — two register-index steps in one
    workflow (rype + minimap2) target different metas via their own `inputs:`."""
    from qiita_common.actions import WorkflowAction

    # Targets the per-primitive dispatch arm directly (no work_ticket /
    # progress-row plumbing); the progress-recording wrapper `_dispatch_action`
    # is exercised through the full run_workflow path elsewhere.
    from qiita_control_plane.runner import _run_action_primitive

    fs_path = f"/srv/qiita/references/{reference_idx}/rype/index.ryxdi"
    meta_path = tmp_path / "rype_index_meta.json"
    meta_path.write_text(
        json.dumps(
            {
                "index_type": "rype",
                "fs_path": fs_path,
                "params": {"k": 64, "w": 25, "bucket_name": f"reference_{reference_idx}"},
            }
        )
    )
    bound = {"rype_index_meta": str(meta_path)}
    entry = WorkflowAction(
        kind="action", name="register-index", inputs=["rype_index_meta"], outputs=[]
    )

    out = await _run_action_primitive(
        run_context(
            pool=postgres_pool,
            scope_target={"kind": "reference", "reference_idx": reference_idx},
            work_ticket_idx=1,
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://unused:50051",
        ),
        entry,
        bound,
        tmp_path,
    )
    assert out == {}

    row = await postgres_pool.fetchrow(
        "SELECT index_type, fs_path, params FROM qiita.reference_index WHERE reference_idx = $1",
        reference_idx,
    )
    assert row is not None
    assert row["index_type"] == "rype"
    assert row["fs_path"].endswith("index.ryxdi")
    assert json.loads(row["params"])["k"] == 64
    await postgres_pool.execute(
        "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
    )


async def test_dispatch_register_index_minimap2_meta(postgres_pool, reference_idx, tmp_path):
    """A second register-index step in the same workflow targets the
    `minimap2_index_meta` binding via `entry.inputs[0]` and records a row with
    index_type='minimap2' and the minimap2 params — proving the arm reads the
    named input, not a hardcoded `rype_index_meta`."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    fs_path = f"/srv/qiita/references/{reference_idx}/minimap2/index.mmi"
    meta_path = tmp_path / "minimap2_index_meta.json"
    meta_path.write_text(
        json.dumps(
            {
                "index_type": "minimap2",
                "fs_path": fs_path,
                "params": {
                    "preset": "sr",
                    "source_chunks": "/data/host/grch38.chunks",
                    "num_subjects": 1,
                },
            }
        )
    )
    bound = {"minimap2_index_meta": str(meta_path)}
    entry = WorkflowAction(
        kind="action", name="register-index", inputs=["minimap2_index_meta"], outputs=[]
    )

    out = await _run_action_primitive(
        run_context(
            pool=postgres_pool,
            scope_target={"kind": "reference", "reference_idx": reference_idx},
            work_ticket_idx=1,
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://unused:50051",
        ),
        entry,
        bound,
        tmp_path,
    )
    assert out == {}

    row = await postgres_pool.fetchrow(
        "SELECT index_type, fs_path, params FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = 'minimap2'",
        reference_idx,
    )
    assert row is not None
    assert row["fs_path"].endswith("index.mmi")
    assert json.loads(row["params"])["preset"] == "sr"
    await postgres_pool.execute(
        "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
    )


async def test_dispatch_register_index_threads_shard_id(postgres_pool, reference_idx, tmp_path):
    """A sharded analysis index's meta JSON carries `shard_id`; the arm threads
    it (via `meta.get`) into register_index so the row records it. A host meta
    JSON that omits the key registers `shard_id IS NULL` (backward-compatible)."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    async def _dispatch(meta: dict, binding: str) -> None:
        meta_path = tmp_path / f"{binding}.json"
        meta_path.write_text(json.dumps(meta))
        entry = WorkflowAction(kind="action", name="register-index", inputs=[binding], outputs=[])
        out = await _run_action_primitive(
            run_context(
                pool=postgres_pool,
                scope_target={"kind": "reference", "reference_idx": reference_idx},
                work_ticket_idx=1,
                signing_key=b"unused",
                data_plane_url="grpc://unused:50051",
            ),
            entry,
            {binding: str(meta_path)},
            tmp_path,
        )
        assert out == {}

    try:
        await _dispatch(
            {
                "index_type": "minimap2",
                "fs_path": f"/srv/qiita/references/{reference_idx}/minimap2-shards/1.mmi",
                "params": {"preset": "sr"},
                "shard_id": 1,
            },
            "shard_index_meta",
        )
        await _dispatch(
            {
                "index_type": "rype",
                "fs_path": f"/srv/qiita/references/{reference_idx}/rype/index.ryxdi",
                "params": {"k": 64},
            },
            "rype_index_meta",
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT shard_id FROM qiita.reference_index"
                " WHERE reference_idx = $1 AND fs_path LIKE '%minimap2-shards/1.mmi'",
                reference_idx,
            )
            == 1
        )
        assert (
            await postgres_pool.fetchval(
                "SELECT shard_id FROM qiita.reference_index"
                " WHERE reference_idx = $1 AND fs_path LIKE '%/rype/index.ryxdi'",
                reference_idx,
            )
            is None
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_run_action_primitive_plan_shards_is_opt_in(postgres_pool, tmp_path):
    """plan-shards is OPT-IN: the arm no-ops when `shard_index` is absent or
    falsy in `bound`, so a plain reference-add never fans out — this is the guard
    that keeps a genome-bearing reference nobody asked to shard from being
    sharded, and it fires BEFORE the dispatch_cb requirement, so a no-op needs no
    dispatch_cb. A no-op still returns `router_pending: False` so the downstream
    router-build entries (`when: router_pending`) stay OFF. When `shard_index` IS
    set the dispatch_cb requirement still bites (fanning out with no dispatch
    mechanism would strand tickets)."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="plan-shards", inputs=[], outputs=[])
    ref_scope = {"kind": "reference", "reference_idx": 1}

    async def _call(bound, *, dispatch_cb):
        return await _run_action_primitive(
            run_context(
                pool=postgres_pool,
                scope_target=ref_scope,
                work_ticket_idx=1,
                signing_key=b"unused",
                data_plane_url="grpc://unused:50051",
                dispatch_cb=dispatch_cb,
            ),
            entry,
            bound,
            tmp_path,
        )

    # Absent key => no-op, even without a dispatch_cb (the failing-smoke case).
    # The no-op returns router_pending False so the router build stays gated off.
    assert await _call({}, dispatch_cb=None) == {"router_pending": False}
    # Explicit false => no-op too.
    assert await _call({"shard_index": False}, dispatch_cb=None) == {"router_pending": False}
    # Opt-in true + no dispatch_cb => the fan-out precondition still fails loud.
    with pytest.raises(RuntimeError, match="requires a dispatch_cb"):
        await _call({"shard_index": True}, dispatch_cb=None)


async def test_run_action_primitive_sync_reference_exclusion_stages_under_workspace(
    tmp_path, monkeypatch
):
    """The sync-reference-exclusion arm re-materializes the GLOBAL blocklist onto
    the lake mirror after a reference load. It has no file inputs; the arm derives
    the dest Parquet in the per-attempt workspace (under the shared PATH_SCRATCH
    tree the data plane re-validates under its scratch_root) and threads
    pool / signing_key / data_plane_url straight through. The arm returns `{}`
    (no bound outputs) even though the primitive reports a feature_count."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library as _lib
    from qiita_control_plane.runner import _run_action_primitive

    captured: dict = {}

    async def _spy(pool, *, dest, signing_key, data_plane_url):
        captured.update(
            pool=pool, dest=dest, signing_key=signing_key, data_plane_url=data_plane_url
        )
        return {"synced_feature_count": 7}

    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.SYNC_REFERENCE_EXCLUSION, _spy)

    pool = object()  # the arm forwards it unchanged; the DB read lives in the primitive
    entry = WorkflowAction(kind="action", name="sync-reference-exclusion", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=pool,
            scope_target={"kind": "reference", "reference_idx": 1},
            work_ticket_idx=1,
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {},
        tmp_path,
    )

    assert out == {}
    assert captured["pool"] is pool
    assert captured["dest"] == tmp_path / "reference_exclusion.parquet"
    assert captured["signing_key"] == b"\x00" * 32
    assert captured["data_plane_url"] == "grpc://dp:50051"


async def test_run_action_primitive_sync_feature_genome_stages_under_workspace(
    tmp_path, monkeypatch
):
    """The sync-feature-genome arm threads the pool, keys and a workspace dest to its
    primitive, as the exclusion arm does, and binds no output."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library as _lib
    from qiita_control_plane.runner import _run_action_primitive

    captured: dict = {}

    async def _spy(pool, *, dest, signing_key, data_plane_url):
        captured.update(
            pool=pool, dest=dest, signing_key=signing_key, data_plane_url=data_plane_url
        )
        return {"synced_row_count": 7, "synced": True}

    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.SYNC_FEATURE_GENOME, _spy)
    pool = object()
    entry = WorkflowAction(kind="action", name="sync-feature-genome", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=pool,
            scope_target={"kind": "reference", "reference_idx": 1},
            work_ticket_idx=1,
            signing_key=b"\x00" * 32,
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {},
        tmp_path,
    )
    assert out == {}
    assert captured == {
        "pool": pool,
        "dest": tmp_path / "feature_genome.parquet",
        "signing_key": b"\x00" * 32,
        "data_plane_url": "grpc://dp:50051",
    }


# =============================================================================
# Block-scope wiring (bulk-block read-mask): scope target + reconcile-block arm
# =============================================================================


def test_build_scope_target_block():
    """A block-scoped work_ticket row maps to the {kind: block, block_idx} shape
    the pre-loop / dispatch code reads (matching BlockScopeTarget)."""
    from qiita_control_plane.runner import _build_scope_target

    assert _build_scope_target({"scope_target_kind": "block", "block_idx": 42}) == {
        "kind": "block",
        "block_idx": 42,
    }


async def test_run_action_primitive_reconcile_block_dispatches(monkeypatch, tmp_path):
    """The reconcile-block arm calls the RECONCILE_BLOCK primitive with block_idx
    from the scope target and mask_idx from the runner-bound `bound` (the ticket's
    mask_idx), plus the signing_key / data_plane_url for the mask_metrics read."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_reconcile(pool, *, block_idx, mask_idx, signing_key, data_plane_url):
        recorded.update(
            block_idx=block_idx,
            mask_idx=mask_idx,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
        return {"block_idx": block_idx, "finalized_samples": []}

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.RECONCILE_BLOCK, fake_reconcile)

    entry = WorkflowAction(kind="action", name="reconcile-block", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "block", "block_idx": 42},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"mask_idx": 77},
        tmp_path,
    )
    assert out == {}
    assert recorded == {
        "block_idx": 42,
        "mask_idx": 77,
        "signing_key": b"sekret",
        "data_plane_url": "grpc://dp:50051",
    }


async def test_run_action_primitive_reconcile_block_rejects_non_block_scope(tmp_path):
    """reconcile-block is only meaningful for a block-scoped ticket; a mis-scoped
    workflow YAML is a contract error, surfaced loudly."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="reconcile-block", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="block-scoped"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"mask_idx": 1},
            tmp_path,
        )


async def test_run_action_primitive_finalize_mask_sample_dispatches(monkeypatch, tmp_path):
    """The finalize-mask-sample arm calls the FINALIZE_MASK_SAMPLE primitive with
    mask_idx from the runner-bound `bound` (the ticket's mask_idx) and prep_sample_idx
    from the scope target. No file inputs, no data-plane hop."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_finalize(pool, *, mask_idx, prep_sample_idx):
        recorded.update(mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
        return {"mask_idx": mask_idx, "prep_sample_idx": prep_sample_idx}

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.FINALIZE_MASK_SAMPLE, fake_finalize)

    entry = WorkflowAction(kind="action", name="finalize-mask-sample", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"mask_idx": 77},
        tmp_path,
    )
    assert out == {}
    assert recorded == {"mask_idx": 77, "prep_sample_idx": 5}


async def test_run_action_primitive_persist_syndna_read_count_dispatches(monkeypatch, tmp_path):
    """The persist-syndna-read-count arm passes the runner-bound mask_idx, the scope
    target's prep_sample_idx and the `alignment` binding's path."""
    from pathlib import Path

    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_persist(pool, *, mask_idx, prep_sample_idx, alignment_path):
        recorded.update(
            mask_idx=mask_idx, prep_sample_idx=prep_sample_idx, alignment_path=alignment_path
        )
        return 10

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.PERSIST_SYNDNA_READ_COUNT, fake_persist)

    entry = WorkflowAction(
        kind="action", name="persist-syndna-read-count", inputs=["alignment"], outputs=[]
    )
    alignment = tmp_path / "syndna_alignment.parquet"
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"mask_idx": 77, "alignment": str(alignment)},
        tmp_path,
    )
    assert out == {}
    assert recorded == {"mask_idx": 77, "prep_sample_idx": 5, "alignment_path": Path(alignment)}


@pytest.mark.parametrize(
    ("inputs", "scope", "match"),
    [
        (["read_mask"], {"kind": "prep_sample", "prep_sample_idx": 5}, "expects inputs"),
        (["alignment"], {"kind": "block", "block_idx": 42}, "prep_sample-scoped"),
    ],
)
async def test_run_action_primitive_persist_syndna_read_count_rejects_a_bad_entry(
    tmp_path, inputs, scope, match
):
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(
        kind="action", name="persist-syndna-read-count", inputs=inputs, outputs=[]
    )
    with pytest.raises(RuntimeError, match=match):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target=scope,
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"mask_idx": 1, "alignment": "x", "read_mask": "x"},
            tmp_path,
        )


@pytest.mark.parametrize(
    ("name", "inputs", "required"),
    [
        ("plan-shards", [], "reference"),
        ("finalize-shard", [], "reference"),
        ("persist-ena-run-outcomes", ["run_outcomes"], "sequenced_pool"),
        ("persist-syndna-read-count", ["alignment"], "prep_sample"),
        ("delete-alignment-block", [], "block"),
        ("reconcile-alignment-block", [], "block"),
        ("finalize-alignment-sample", [], "prep_sample"),
        ("delete-alignment-sample", [], "prep_sample"),
        ("finalize-mask-sample", [], "prep_sample"),
        ("finalize-assembly-sample", [], "prep_sample"),
        ("persist-qc-checks", ["qc_checks"], "prep_sample"),
        ("reconcile-block", [], "block"),
        ("delete-block-mask", [], "block"),
    ],
)
async def test_run_action_primitive_refuses_a_wrongly_scoped_ticket(
    tmp_path, name, inputs, required
):
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    wrong = "block" if required != "block" else "reference"
    entry = WorkflowAction(kind="action", name=name, inputs=inputs, outputs=[])
    with pytest.raises(RuntimeError) as exc:
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": wrong},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"shard_index": True, "run_outcomes": "x", "alignment": "x"},
            tmp_path,
        )
    assert str(exc.value) == f"{name} requires a {required}-scoped ticket; got {wrong!r}"


@pytest.mark.parametrize(
    ("inputs", "expect_filtered"),
    [(["raw_qc_report"], False), (["raw_qc_report", "filtered_qc_report"], True)],
)
async def test_run_action_primitive_persist_qc_report_binds_what_the_step_declares(
    monkeypatch, tmp_path, inputs, expect_filtered
):
    """A step declaring only `raw_qc_report` persists the raw report alone (filtered
    stored as NULL); a 1.2.0-shaped step still passes both."""
    import json as _json

    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_persist(pool, prep_sample_idx, raw, filtered=None):
        recorded.update(prep_sample_idx=prep_sample_idx, raw=raw, filtered=filtered)
        return 1

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.PERSIST_QC_REPORT, fake_persist)
    bound = {}
    for name in inputs:
        path = tmp_path / f"{name}.json"
        path.write_text(_json.dumps({"point": name}))
        bound[name] = str(path)

    entry = WorkflowAction(kind="action", name="persist-qc-report", inputs=inputs, outputs=[])
    await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
        ),
        entry,
        bound,
        tmp_path,
    )
    assert recorded["prep_sample_idx"] == 5
    assert recorded["raw"] == {"point": "raw_qc_report"}
    assert recorded["filtered"] == ({"point": "filtered_qc_report"} if expect_filtered else None)


async def test_run_action_primitive_persist_qc_report_rejects_filtered_alone(tmp_path):
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(
        kind="action", name="persist-qc-report", inputs=["filtered_qc_report"], outputs=[]
    )
    with pytest.raises(RuntimeError, match="expects inputs"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
                work_ticket_idx=9,
            ),
            entry,
            {"filtered_qc_report": str(tmp_path / "f.json")},
            tmp_path,
        )


async def test_run_action_primitive_persist_qc_checks_dispatches(monkeypatch, tmp_path):
    """The persist-qc-checks arm passes the ticket idx, the scope target's prep_sample_idx
    and the `qc_checks` binding's path."""
    from pathlib import Path

    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.actions.library import QcProducer
    from qiita_control_plane.runner import _run_action_primitive
    from qiita_control_plane.runner._reconstruct import QC_PRODUCER_BINDING

    recorded: dict = {}

    async def fake_persist(
        pool, *, work_ticket_idx, prep_sample_idx, qc_checks_path, expected_producer
    ):
        recorded.update(
            work_ticket_idx=work_ticket_idx,
            prep_sample_idx=prep_sample_idx,
            qc_checks_path=qc_checks_path,
            expected_producer=expected_producer,
        )
        return 3

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.PERSIST_QC_CHECKS, fake_persist)

    entry = WorkflowAction(
        kind="action", name="persist-qc-checks", inputs=["qc_checks"], outputs=[]
    )
    sidecar = tmp_path / "qc_checks.json"
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"qc_checks": str(sidecar), QC_PRODUCER_BINDING: QcProducer.ALIGNMENT},
        tmp_path,
    )
    assert out == {}
    assert recorded == {
        "work_ticket_idx": 9,
        "prep_sample_idx": 5,
        "qc_checks_path": Path(sidecar),
        "expected_producer": QcProducer.ALIGNMENT,
    }


@pytest.mark.parametrize(
    ("inputs", "scope", "match"),
    [
        (["alignment"], {"kind": "prep_sample", "prep_sample_idx": 5}, "expects inputs"),
        (["qc_checks"], {"kind": "block", "block_idx": 42}, "prep_sample-scoped"),
    ],
)
async def test_run_action_primitive_persist_qc_checks_rejects_a_bad_entry(
    tmp_path, inputs, scope, match
):
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.actions.library import QcProducer
    from qiita_control_plane.runner import _run_action_primitive
    from qiita_control_plane.runner._reconstruct import QC_PRODUCER_BINDING

    entry = WorkflowAction(kind="action", name="persist-qc-checks", inputs=inputs, outputs=[])
    with pytest.raises(RuntimeError, match=match):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target=scope,
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"qc_checks": "x", "alignment": "x", QC_PRODUCER_BINDING: QcProducer.NONE},
            tmp_path,
        )


async def test_run_action_primitive_finalize_mask_sample_rejects_non_prep_sample_scope(tmp_path):
    """finalize-mask-sample is only meaningful for a prep_sample-scoped ticket; a
    block- or otherwise-scoped ticket is a contract error, surfaced loudly."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="finalize-mask-sample", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="prep_sample-scoped"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "block", "block_idx": 42},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"mask_idx": 1},
            tmp_path,
        )


async def test_run_action_primitive_finalize_assembly_sample_dispatches(monkeypatch, tmp_path):
    """The finalize-assembly-sample arm calls the FINALIZE_ASSEMBLY_SAMPLE primitive
    with processing_idx from the runner-bound `bound` (the run identity minted before
    the step loop) and prep_sample_idx from the scope target. No file inputs, no
    data-plane hop."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_finalize(pool, *, processing_idx, prep_sample_idx):
        recorded.update(processing_idx=processing_idx, prep_sample_idx=prep_sample_idx)
        return {"processing_idx": processing_idx, "prep_sample_idx": prep_sample_idx}

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE, fake_finalize)

    entry = WorkflowAction(kind="action", name="finalize-assembly-sample", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"processing_idx": 31},
        tmp_path,
    )
    assert out == {}
    assert recorded == {"processing_idx": 31, "prep_sample_idx": 5}


async def test_run_action_primitive_finalize_assembly_sample_rejects_non_prep_sample_scope(
    tmp_path,
):
    """finalize-assembly-sample is only meaningful for a prep_sample-scoped ticket;
    any other scope is a contract error, surfaced loudly."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="finalize-assembly-sample", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="prep_sample-scoped"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "block", "block_idx": 42},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"processing_idx": 1},
            tmp_path,
        )


async def test_run_action_primitive_delete_block_mask_dispatches(monkeypatch, tmp_path):
    """The delete-block-mask arm calls the DELETE_READ_MASK_BLOCK primitive with
    block_idx from the scope target and mask_idx from the runner-bound `bound`,
    plus the signing_key / data_plane_url for the footprint delete DoAction."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_delete(pool, *, block_idx, mask_idx, signing_key, data_plane_url):
        recorded.update(
            block_idx=block_idx,
            mask_idx=mask_idx,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
        return {"block_idx": block_idx, "rows_deleted": 0}

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.DELETE_READ_MASK_BLOCK, fake_delete)

    entry = WorkflowAction(kind="action", name="delete-block-mask", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=None,
            scope_target={"kind": "block", "block_idx": 42},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        {"mask_idx": 77},
        tmp_path,
    )
    assert out == {}
    assert recorded == {
        "block_idx": 42,
        "mask_idx": 77,
        "signing_key": b"sekret",
        "data_plane_url": "grpc://dp:50051",
    }


async def test_run_action_primitive_delete_block_mask_rejects_non_block_scope(tmp_path):
    """delete-block-mask is only meaningful for a block-scoped ticket; a mis-scoped
    workflow YAML is a contract error, surfaced loudly."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="delete-block-mask", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="block-scoped"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"mask_idx": 1},
            tmp_path,
        )


class _FakeAlignmentIdxPool:
    """A pool whose only query is the arm's `work_ticket.alignment_idx` read."""

    def __init__(self, alignment_idx):
        self.alignment_idx = alignment_idx
        self.calls: list = []

    async def fetchval(self, sql, *args):
        self.calls.append((sql, args))
        return self.alignment_idx


@pytest.mark.parametrize("bound", [{}, {"alignment_idx": 77}], ids=["absent", "agrees"])
async def test_run_action_primitive_delete_alignment_sample_dispatches(
    monkeypatch, tmp_path, bound
):
    """The delete-alignment-sample arm calls the DELETE_ALIGNMENT_SAMPLE primitive
    with prep_sample_idx from the scope target and alignment_idx from the
    `work_ticket.alignment_idx` COLUMN, plus the signing_key / data_plane_url for
    the delete DoAction.

    Run with the `alignment_idx` key absent from `bound` and with it agreeing: the
    column is the source either way, so an arm that read `bound` instead would
    KeyError on the first case."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    recorded: dict = {}

    async def fake_delete(*, alignment_idx, prep_sample_idx, signing_key, data_plane_url):
        recorded.update(
            alignment_idx=alignment_idx,
            prep_sample_idx=prep_sample_idx,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
        return {"prep_sample_idx": prep_sample_idx, "rows_deleted": 0}

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.DELETE_ALIGNMENT_SAMPLE, fake_delete)

    pool = _FakeAlignmentIdxPool(77)
    entry = WorkflowAction(kind="action", name="delete-alignment-sample", inputs=[], outputs=[])
    out = await _run_action_primitive(
        run_context(
            pool=pool,
            scope_target={"kind": "prep_sample", "prep_sample_idx": 42},
            work_ticket_idx=9,
            signing_key=b"sekret",
            data_plane_url="grpc://dp:50051",
        ),
        entry,
        bound,
        tmp_path,
    )
    assert out == {}
    assert recorded == {
        "alignment_idx": 77,
        "prep_sample_idx": 42,
        "signing_key": b"sekret",
        "data_plane_url": "grpc://dp:50051",
    }
    # One read, against qiita.work_ticket, bound to THIS ticket.
    assert len(pool.calls) == 1
    assert "qiita.work_ticket" in pool.calls[0][0]
    assert pool.calls[0][1] == (9,)


async def test_run_action_primitive_delete_alignment_sample_refuses_context_disagreement(
    monkeypatch, tmp_path
):
    """The delete scopes on the ticket COLUMN; a step's `params:` binds
    `alignment_idx` from `action_context` (align's `align_sharded` stamps that value
    onto every row it emits). A ticket whose context names a different alignment
    than its column would therefore have the delete clear alignment 77's rows for
    the sample while the register that follows writes under 999 — a re-run appends
    instead of replacing. Refuse rather than delete the wrong alignment's rows."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    async def fake_delete(**kwargs):
        raise AssertionError("the primitive must not be reached on a context/column mismatch")

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.DELETE_ALIGNMENT_SAMPLE, fake_delete)

    entry = WorkflowAction(kind="action", name="delete-alignment-sample", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="action_context declares 999"):
        await _run_action_primitive(
            run_context(
                pool=_FakeAlignmentIdxPool(77),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 42},
                work_ticket_idx=9,
                signing_key=b"sekret",
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {"alignment_idx": 999},
            tmp_path,
        )


async def test_run_action_primitive_delete_alignment_sample_refuses_null_alignment_idx(
    monkeypatch, tmp_path
):
    """A ticket whose `alignment_idx` column is NULL has no alignment to scope the
    delete to — no planner set it, or its alignment_definition row was removed
    mid-flight (ON DELETE SET NULL). Refuse rather than fall back to the
    caller-chosen `action_context` value."""
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library
    from qiita_control_plane.runner import _run_action_primitive

    async def fake_delete(**kwargs):
        raise AssertionError("the primitive must not be reached on a NULL alignment_idx")

    monkeypatch.setitem(library.LIBRARY, LibraryPrimitive.DELETE_ALIGNMENT_SAMPLE, fake_delete)

    entry = WorkflowAction(kind="action", name="delete-alignment-sample", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="alignment_idx"):
        await _run_action_primitive(
            run_context(
                pool=_FakeAlignmentIdxPool(None),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 42},
                work_ticket_idx=9,
                signing_key=b"sekret",
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {"alignment_idx": 999},
            tmp_path,
        )


async def test_run_action_primitive_delete_alignment_sample_rejects_non_prep_sample_scope(tmp_path):
    """delete-alignment-sample needs a prep_sample_idx from the scope target; a
    block-scoped ticket (which the block twin serves) is a contract error, surfaced
    loudly rather than deleting a whole sample's rows from a block ticket."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(kind="action", name="delete-alignment-sample", inputs=[], outputs=[])
    with pytest.raises(RuntimeError, match="prep_sample-scoped"):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "block", "block_idx": 5},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"alignment_idx": 1},
            tmp_path,
        )


# =============================================================================
# WorkflowEntry.when (conditional gate) + WorkflowStep.params (scalar params)
# =============================================================================
#
# Mirrors the host-reference-add shape: two gated native build steps (each
# carrying its own `params`) and a gated register-index per builder. Lets one
# submission build rype-only / minimap2-only / both via action_context, and
# tune the rype `w` / minimap2 `preset` the builders receive.

_INDEX_SELECT_STEPS = [
    {
        "kind": "step",
        "name": "build_rype_index",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_rype_index",
        "inputs": [],
        "params": {"rype_w": "w"},
        "when": "build_rype",
        "outputs": ["rype_index_meta"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "build_minimap2_index",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_minimap2_index",
        "inputs": [],
        "params": {"minimap2_preset": "preset"},
        "when": "build_minimap2",
        "outputs": ["minimap2_index_meta"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "register-index",
        "inputs": ["rype_index_meta"],
        "when": "build_rype",
        "outputs": [],
    },
    {
        "kind": "action",
        "name": "register-index",
        "inputs": ["minimap2_index_meta"],
        "when": "build_minimap2",
        "outputs": [],
    },
]


async def _make_index_select_ticket(pool, reference_idx, action_context: dict) -> tuple[int, str]:
    """Insert an index-selection action (the _INDEX_SELECT_STEPS shape) plus a
    pending work_ticket carrying `action_context`. Returns (work_ticket_idx,
    version) for cleanup."""
    version = f"index-select-{uuid.uuid4()}"
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ('host-reference-add', $1, 'reference', $2::text[], $3::jsonb,"
        "  '{}'::jsonb, $4::jsonb, 4, 32, '1 hour', NULL, 'failed')",
        version,
        ["feature:mint", "reference:write", "reference:register_files"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps(_INDEX_SELECT_STEPS),
    )
    wt_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ('host-reference-add', $1, 1, 'reference', $2, $3::jsonb)"
        " RETURNING work_ticket_idx",
        version,
        reference_idx,
        json.dumps(action_context),
    )
    return wt_idx, version


@pytest.fixture
def register_index_spy(monkeypatch):
    """Record every REGISTER_INDEX primitive call (index_type, params) without
    a DB write, so a test can assert which index registrations fired."""
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import library as _lib

    calls: list[tuple[str, dict]] = []

    async def register_index(
        pool, *, reference_idx, index_type, fs_path, params, shard_id=None, state
    ):
        calls.append((index_type, params))

    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.REGISTER_INDEX, register_index)
    return calls


def _write_index_meta(path: Path, index_type: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"index_type": index_type, "fs_path": f"/srv/{index_type}", "params": {}})
    )


async def test_when_gate_skips_disabled_build_and_param_merges(
    postgres_pool, reference_idx, register_index_spy, tmp_path
):
    """`build_minimap2: false` in action_context skips the minimap2 builder AND
    its register-index (the `when:` gate fires for both step and action
    entries), while the rype builder runs and receives its `rype_w` -> `w`
    param merged into the native step inputs."""
    backend = FakeBackendClient()
    rype_meta = tmp_path / "rype_index_meta.json"
    _write_index_meta(rype_meta, "rype")
    backend.outputs_for["build_rype_index"] = {"rype_index_meta": rype_meta}

    wt_idx, version = await _make_index_select_ticket(
        postgres_pool, reference_idx, {"build_minimap2": False, "rype_w": 35}
    )
    try:
        await _run(wt_idx, postgres_pool, backend, tmp_path)

        # Only the rype builder was dispatched — minimap2 was gated off.
        step_calls = [name for name, *_ in backend.calls]
        assert step_calls == ["build_rype_index"]

        # rype_w (35) reached the native step as `w`, merged un-Path-coerced
        # (sent as a string the job's Inputs model re-coerces to int).
        _name, inputs, _ws, _scope = backend.calls[0]
        assert inputs == {"w": "35"}

        # Only the rype register-index fired; the minimap2 one was skipped.
        assert register_index_spy == [("rype", {})]

        # No progress row for the skipped step.
        rows = await step_progress.load_step_progress(postgres_pool, wt_idx)
        assert all(r.step_name != "build_minimap2_index" for r in rows)

        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        assert state == "completed"
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'host-reference-add' AND version = $1",
            version,
        )


async def test_when_gate_runs_both_when_flags_absent(
    postgres_pool, reference_idx, register_index_spy, tmp_path
):
    """An empty action_context (no selection flags) builds BOTH indexes — the
    `when:` gate defaults ON, so today's behavior is preserved. Omitted params
    are not forwarded (the builders fall back to their Inputs defaults)."""
    backend = FakeBackendClient()
    rype_meta = tmp_path / "rype_index_meta.json"
    mm2_meta = tmp_path / "minimap2_index_meta.json"
    _write_index_meta(rype_meta, "rype")
    _write_index_meta(mm2_meta, "minimap2")
    backend.outputs_for["build_rype_index"] = {"rype_index_meta": rype_meta}
    backend.outputs_for["build_minimap2_index"] = {"minimap2_index_meta": mm2_meta}

    wt_idx, version = await _make_index_select_ticket(postgres_pool, reference_idx, {})
    try:
        await _run(wt_idx, postgres_pool, backend, tmp_path)

        step_calls = [name for name, *_ in backend.calls]
        assert step_calls == ["build_rype_index", "build_minimap2_index"]
        # No param keys present in action_context -> none merged.
        assert backend.calls[0][1] == {}
        assert backend.calls[1][1] == {}
        assert {t for t, _ in register_index_spy} == {"rype", "minimap2"}
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'host-reference-add' AND version = $1",
            version,
        )


# =============================================================================
# workflows/host-reference-derive: the on-disk YAML through the runner
# =============================================================================


@pytest.fixture
async def synced_host_reference_derive(postgres_pool, tmp_path):
    """The on-disk host-reference-derive YAML, synced under a version of its own so
    it cannot clash with a real synced row. Yields (action_id, version)."""
    from qiita_control_plane.actions import load_actions, sync_actions

    src = Path(__file__).resolve().parents[2] / "workflows" / "host-reference-derive"
    version = f"runner-test-{uuid.uuid4()}"
    dest = tmp_path / "workflows" / "host-reference-derive"
    dest.mkdir(parents=True)
    text = (src / "1.1.0.yaml").read_text()
    assert text.count("version: 1.1.0") == 1
    (dest / "1.1.0.yaml").write_text(text.replace("version: 1.1.0", f"version: {version}"))
    async with postgres_pool.acquire() as conn:
        await sync_actions(conn, load_actions(tmp_path / "workflows"))
    yield "host-reference-derive", version
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE action_id = 'host-reference-derive'"
        " AND action_version = $1",
        version,
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = 'host-reference-derive' AND version = $1",
        version,
    )


class _DeriveBackend(FakeBackendClient):
    """Records the reference's status as each native step starts, and stages what
    the real jobs would: reference_mask's outputs for a derivation that masks nothing
    (a real, empty manifest, which the real mint-features and write-membership then
    read), two lake files from reference_derive, a chunk file from
    reference_derive_chunks, an index meta JSON from each builder."""

    def __init__(self, pool, reference_idx: int, root: Path) -> None:
        super().__init__()
        self._pool = pool
        self._reference_idx = reference_idx
        self._root = root
        self.status_at: dict[str, str] = {}

    async def run_step(self, *, step_name, inputs, workspace, scope_target, **kwargs):
        self.status_at[step_name] = await self._pool.fetchval(
            "SELECT status FROM qiita.reference WHERE reference_idx = $1", self._reference_idx
        )
        self.calls.append((step_name, dict(inputs), workspace, scope_target))
        out = self._root / step_name
        out.mkdir(parents=True)
        if step_name == "reference_mask":
            manifest = out / "manifest.parquet"
            duckdb.sql(
                "COPY (SELECT NULL::VARCHAR AS read_id, NULL::UUID AS sequence_hash,"
                " NULL::BIGINT AS sequence_length_bp, NULL::BIGINT AS source_feature_idx"
                f" WHERE false) TO '{manifest}' (FORMAT PARQUET)"
            )
            (out / "masked_sequence_chunks").mkdir()
            return {"manifest": manifest, "masked_sequence_chunks": out / "masked_sequence_chunks"}
        if step_name == "reference_derive":
            staging = out / "staging"
            staging.mkdir()
            for table in ("reference_membership", "reference_taxonomy"):
                (staging / f"{table}.parquet").touch()
            return {"staging_dir": staging}
        if step_name == "reference_derive_chunks":
            chunks = out / "reference_sequence_chunks.parquet"
            chunks.touch()
            return {"reference_sequence_chunks": chunks}
        index_type = {
            "build_rype_index": HOST_FILTER_INDEX_TYPE_RYPE,
            "build_minimap2_index": HOST_FILTER_INDEX_TYPE_MINIMAP2,
        }[step_name]
        meta = out / f"{index_type}_index_meta.json"
        _write_index_meta(meta, index_type)
        return {f"{index_type}_index_meta": meta}


@pytest.fixture
async def derived_reference_idx(postgres_pool, reference_idx, second_reference_idx):
    """`reference_idx`, recorded as derived from `second_reference_idx`: the row
    POST /reference/{source}/derive writes, which `pending -> loading` requires.
    Yields (derived, source)."""
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, $3)",
        reference_idx,
        second_reference_idx,
        HOST_CONTIG_EXCLUSION,
    )
    yield reference_idx, second_reference_idx
    await postgres_pool.execute(
        "DELETE FROM qiita.reference_derivation WHERE reference_idx = $1", reference_idx
    )


async def test_host_reference_derive_walks_the_reference_to_active(
    postgres_pool,
    derived_reference_idx,
    synced_host_reference_derive,
    register_index_spy,
    monkeypatch,
    tmp_path,
):
    """The real YAML, with the primitives and native steps stubbed: the reference
    goes pending -> loading -> indexing -> active, the source reaches the action
    and the three derive jobs from the context, and register-files is handed the
    derive job's staging (two lake tables, no chunks when nothing is masked)."""
    from qiita_control_plane.actions import library as _lib

    reference_idx, source_reference_idx = derived_reference_idx
    seen: dict[str, object] = {}

    async def derive(pool, target_idx, source_idx, output_dir):
        seen["derive"] = (
            target_idx,
            source_idx,
            await pool.fetchval(
                "SELECT status FROM qiita.reference WHERE reference_idx = $1", target_idx
            ),
        )
        roster = output_dir / "derivation_roster.parquet"
        roster.parent.mkdir(parents=True, exist_ok=True)
        roster.touch()
        return roster

    async def register_files(*, staging_dir, files, **_kwargs):
        seen["register_files"] = (staging_dir, files)

    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.DERIVE_HOST_MEMBERSHIP, derive)
    monkeypatch.setitem(_lib.LIBRARY, LibraryPrimitive.REGISTER_FILES, register_files)
    backend = _DeriveBackend(postgres_pool, reference_idx, tmp_path / "steps")

    action_id, version = synced_host_reference_derive
    wt_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, $3, $4, $5::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        ScopeTargetKind.REFERENCE.value,
        reference_idx,
        json.dumps({"source_reference_idx": source_reference_idx}),
    )
    await _run(wt_idx, postgres_pool, backend, tmp_path / "workspace")

    assert seen["derive"] == (reference_idx, source_reference_idx, ReferenceStatus.LOADING)
    assert [name for name, *_ in backend.calls] == [
        "reference_mask",
        "reference_derive",
        "reference_derive_chunks",
        "build_rype_index",
        "build_minimap2_index",
    ]
    assert backend.status_at == {
        "reference_mask": ReferenceStatus.LOADING,
        "reference_derive": ReferenceStatus.LOADING,
        "reference_derive_chunks": ReferenceStatus.LOADING,
        "build_rype_index": ReferenceStatus.INDEXING,
        "build_minimap2_index": ReferenceStatus.INDEXING,
    }
    inputs = {name: i for name, i, *_ in backend.calls}
    for job in ("reference_mask", "reference_derive", "reference_derive_chunks"):
        assert inputs[job]["source_reference_idx"] == str(source_reference_idx)
        assert inputs[job]["derivation_roster"].name == "derivation_roster.parquet"
    # The real mint-features read reference_mask's manifest and handed both staging
    # jobs its feature map.
    masked = tmp_path / "steps" / "reference_mask"
    for job in ("reference_derive", "reference_derive_chunks"):
        assert inputs[job]["manifest"] == masked / "manifest.parquet"
        assert inputs[job]["masked_sequence_chunks"] == masked / "masked_sequence_chunks"
        assert inputs[job]["feature_map"].name == "feature_map.parquet"
        assert inputs[job]["feature_map"].exists()
    chunks = tmp_path / "steps" / "reference_derive_chunks" / "reference_sequence_chunks.parquet"
    assert inputs["build_rype_index"]["reference_sequence_chunks"] == chunks

    staging_dir, files = seen["register_files"]
    assert staging_dir == str(tmp_path / "steps" / "reference_derive" / "staging")
    assert files == {
        "reference_membership.parquet": "reference_membership",
        "reference_taxonomy.parquet": "reference_taxonomy",
    }
    assert {t for t, _ in register_index_spy} == {
        HOST_FILTER_INDEX_TYPE_RYPE,
        HOST_FILTER_INDEX_TYPE_MINIMAP2,
    }
    assert (
        await postgres_pool.fetchval(
            "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
        )
        == ReferenceStatus.ACTIVE
    )


# =============================================================================
# _resolve_reference_index_path
# =============================================================================
#
# The on-disk path a future host-filter compute job is injected with: the
# newest generation of a given index_type for an ACTIVE reference. Built and
# tested now (the host-filter *processing* workflow itself is out of scope) so
# the resolution contract — newest-generation selection + active-status gate —
# is locked against the reference_index table the host-reference-add workflow
# populates.


async def _insert_reference_index(
    pool, reference_idx, fs_path, *, index_type="rype", shard_id=None
):
    return await pool.fetchval(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params, shard_id)"
        " VALUES ($1, $2, $3, $4::jsonb, $5) RETURNING reference_index_idx",
        reference_idx,
        index_type,
        fs_path,
        json.dumps({"k": 64, "w": 25}),
        shard_id,
    )


async def test_resolve_reference_index_path_returns_latest(postgres_pool, reference_idx):
    """When a reference is active and has multiple index generations of the
    same type, the newest (highest reference_index_idx) fs_path is returned —
    the "grow a reference appends a generation" path the table's lack of a
    UNIQUE(reference_idx, index_type) deliberately allows."""
    from qiita_control_plane.runner import _resolve_reference_index_path

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/qiita/old.ryxdi")
    newest = "/srv/qiita/new.ryxdi"
    await _insert_reference_index(postgres_pool, reference_idx, newest)
    try:
        resolved = await _resolve_reference_index_path(postgres_pool, reference_idx, "rype")
        assert resolved == newest
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_reference_index_path_ignores_shard_rows(postgres_pool, reference_idx):
    """The whole-reference (unsharded) resolver must never return a shard row's
    path, even when a shard row sorts first (newer / higher idx). It selects the
    newest row with `shard_id IS NULL`."""
    from qiita_control_plane.runner import _resolve_reference_index_path

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    unsharded = "/srv/qiita/whole.ryxdi"
    await _insert_reference_index(postgres_pool, reference_idx, unsharded)
    # Inserted last (higher reference_index_idx) so it would win newest-wins if
    # the resolver didn't filter shard rows out.
    await _insert_reference_index(
        postgres_pool, reference_idx, "/srv/qiita/shards/0/index.ryxdi", shard_id=0
    )
    try:
        resolved = await _resolve_reference_index_path(postgres_pool, reference_idx, "rype")
        assert resolved == unsharded
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_reference_index_path_raises_when_reference_absent(postgres_pool):
    from qiita_control_plane.actions.reference import ReferenceNotFound
    from qiita_control_plane.runner import _resolve_reference_index_path

    with pytest.raises(ReferenceNotFound):
        await _resolve_reference_index_path(postgres_pool, 999_999_999, "rype")


async def test_resolve_reference_index_path_raises_when_not_active(postgres_pool, reference_idx):
    """A reference still in `indexing` (or any non-active state) must not have
    its index served — the build may be mid-flight or have failed."""
    from qiita_control_plane.runner import _resolve_reference_index_path

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.INDEXING.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/qiita/x.ryxdi")
    try:
        with pytest.raises(ValueError, match="active"):
            await _resolve_reference_index_path(postgres_pool, reference_idx, "rype")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_reference_index_path_raises_when_no_index(postgres_pool, reference_idx):
    """Active reference, but no index of the requested type built yet."""
    from qiita_control_plane.runner import _resolve_reference_index_path

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    with pytest.raises(ValueError, match="no 'rype' index"):
        await _resolve_reference_index_path(postgres_pool, reference_idx, "rype")


# =============================================================================
# _resolve_sharded_align_indexes  (router + per-aligner shard dir)
# =============================================================================
#
# Resolves (router_index_paths, shard_directory) for align_sharded against an
# ACTIVE sharded reference. Built + tested now, UNWIRED — like the align job it
# ships tested but with no consumer yet.


async def _activate(pool, reference_idx):
    await pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )


async def _seed_sharded_reference(pool, reference_idx, *, n_shards=3, router=True):
    """Seed an active sharded reference's reference_index rows: one rype_router
    (shard_id NULL) when `router`, plus per-shard minimap2 + bowtie2 rows at the
    exact derived-store fs_path shapes the resolver derives the shard-root from."""
    await _activate(pool, reference_idx)
    if router:
        await _insert_reference_index(
            pool,
            reference_idx,
            f"/derived/references/{reference_idx}/rype-router.ryxdi",
            index_type="rype_router",
        )
    for shard_id in range(n_shards):
        await _insert_reference_index(
            pool,
            reference_idx,
            f"/derived/references/{reference_idx}/minimap2-shards/{shard_id}.mmi",
            index_type="minimap2",
            shard_id=shard_id,
        )
        await _insert_reference_index(
            pool,
            reference_idx,
            f"/derived/references/{reference_idx}/bowtie2-shards/{shard_id}/index",
            index_type="bowtie2",
            shard_id=shard_id,
        )


async def test_resolve_sharded_align_indexes_minimap2(postgres_pool, reference_idx):
    """minimap2's shard-root is the fs_path PARENT (`.../minimap2-shards`); the
    router path list carries the one whole-reference rype_router."""
    from pathlib import Path

    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx)
    try:
        routers, shard_dir = await _resolve_sharded_align_indexes(
            postgres_pool, reference_idx, "minimap2"
        )
        assert routers == [Path(f"/derived/references/{reference_idx}/rype-router.ryxdi")]
        assert shard_dir == Path(f"/derived/references/{reference_idx}/minimap2-shards")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_bowtie2(postgres_pool, reference_idx):
    """bowtie2's shard-root is the fs_path PARENT-OF-PARENT (`.../bowtie2-shards`)
    — the prefix sits inside a per-shard `{shard_id}` subdir."""
    from pathlib import Path

    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx)
    try:
        routers, shard_dir = await _resolve_sharded_align_indexes(
            postgres_pool, reference_idx, "bowtie2"
        )
        assert routers == [Path(f"/derived/references/{reference_idx}/rype-router.ryxdi")]
        assert shard_dir == Path(f"/derived/references/{reference_idx}/bowtie2-shards")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_returns_all_routers_newest_first(
    postgres_pool, reference_idx
):
    """Multiple routers (the forward growable-reference case) resolve to the SET,
    newest-first (highest reference_index_idx wins the ordering)."""
    from pathlib import Path

    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx)
    # A second router generation (higher idx → sorts first).
    await _insert_reference_index(
        postgres_pool,
        reference_idx,
        f"/derived/references/{reference_idx}/rype-router-2.ryxdi",
        index_type="rype_router",
    )
    try:
        routers, _ = await _resolve_sharded_align_indexes(postgres_pool, reference_idx, "minimap2")
        assert routers == [
            Path(f"/derived/references/{reference_idx}/rype-router-2.ryxdi"),
            Path(f"/derived/references/{reference_idx}/rype-router.ryxdi"),
        ]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_missing_router_fails(postgres_pool, reference_idx):
    """No router row → ReferenceIndexNotBuilt (a sharded ref isn't routable
    without it)."""
    from qiita_control_plane.runner import ReferenceIndexNotBuilt, _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx, router=False)
    try:
        with pytest.raises(ReferenceIndexNotBuilt, match="rype_router"):
            await _resolve_sharded_align_indexes(postgres_pool, reference_idx, "minimap2")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_missing_shard_fails(postgres_pool, reference_idx):
    """Router present but no per-shard index of the requested aligner →
    ReferenceIndexNotBuilt."""
    from qiita_control_plane.runner import ReferenceIndexNotBuilt, _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx, n_shards=0)  # router only
    try:
        with pytest.raises(ReferenceIndexNotBuilt, match="per-shard 'minimap2'"):
            await _resolve_sharded_align_indexes(postgres_pool, reference_idx, "minimap2")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_non_active_fails(postgres_pool, reference_idx):
    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx)
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.INDEXING.value,
    )
    try:
        with pytest.raises(ValueError, match="active"):
            await _resolve_sharded_align_indexes(postgres_pool, reference_idx, "minimap2")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_sharded_align_indexes_unknown_reference(postgres_pool):
    from qiita_control_plane.actions.reference import ReferenceNotFound
    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    with pytest.raises(ReferenceNotFound):
        await _resolve_sharded_align_indexes(postgres_pool, 999_999_999, "minimap2")


async def test_resolve_sharded_align_indexes_unknown_aligner(postgres_pool, reference_idx):
    from qiita_control_plane.runner import _resolve_sharded_align_indexes

    await _seed_sharded_reference(postgres_pool, reference_idx)
    try:
        with pytest.raises(ValueError, match="unknown sharded aligner"):
            await _resolve_sharded_align_indexes(postgres_pool, reference_idx, "bwa")
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


# =============================================================================
# _resolve_host_filter_indexes — legacy single-reference (fastq-to-parquet/1.1.0)
# =============================================================================
#
# `host_reference_idx` names ONE reference; whichever of its rype/minimap2
# indexes exist are bound (>=1 required, a missing one skips that stage). The
# two-reference layout (1.2.0) has its own section below.


async def test_resolve_host_filter_indexes_binds_both_when_enabled(postgres_pool, reference_idx):
    """Enabled + an ACTIVE host reference with both indexes → host_rype_path and
    host_minimap2_path bound to the newest generation of each."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/m.mmi", index_type="minimap2")
    try:
        out = await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": True, "host_reference_idx": reference_idx},
        )
        assert {k: str(v) for k, v in out.items()} == {
            "host_rype_path": "/srv/r.ryxdi",
            "host_minimap2_path": "/srv/m.mmi",
        }
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_indexes_disabled_returns_empty(postgres_pool, reference_idx):
    """Flag false or absent → {} (host_filter runs as a pass-through). No DB
    lookup is even attempted."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    assert (
        await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": False, "host_reference_idx": reference_idx},
        )
        == {}
    )
    assert await _resolve_host_filter_indexes(postgres_pool, action_context={}) == {}


async def test_resolve_host_filter_indexes_enabled_requires_a_layout(postgres_pool):
    """Enabled but NO reference key at all → SUBMISSION BAD_INPUT naming BOTH
    layouts (a legacy caller who dropped host_reference_idx must not be pointed at
    host_rype_reference_idx, a key they never set)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    with pytest.raises(BackendFailure) as ei:
        await _resolve_host_filter_indexes(
            postgres_pool, action_context={"host_filter_enabled": True}
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    assert ei.value.step_name is None
    assert "host_reference_idx" in ei.value.reason
    assert "host_rype_reference_idx" in ei.value.reason


async def test_resolve_host_filter_indexes_enabled_requires_reference_idx(postgres_pool):
    """Legacy layout, non-positive / wrong-typed host_reference_idx → SUBMISSION
    BAD_INPUT naming that field."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    for ctx in (
        {"host_filter_enabled": True, "host_reference_idx": 0},  # non-positive
        {"host_filter_enabled": True, "host_reference_idx": True},  # bool, not int
    ):
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(postgres_pool, action_context=ctx)
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
        assert ei.value.step_name is None
        assert "host_reference_idx" in ei.value.reason


async def test_resolve_host_filter_indexes_unknown_reference(postgres_pool):
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    with pytest.raises(BackendFailure) as ei:
        await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": True, "host_reference_idx": 999_999_999},
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION


async def test_resolve_host_filter_indexes_non_active_reference(postgres_pool, reference_idx):
    """A host reference still `indexing` (build mid-flight) must not be served."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.INDEXING.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/m.mmi", index_type="minimap2")
    try:
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={"host_filter_enabled": True, "host_reference_idx": reference_idx},
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_indexes_rype_only(postgres_pool, reference_idx):
    """A rype-only host reference (built --no-minimap2-index): bind only
    host_rype_path; the minimap2 stage is skipped (its path stays unbound, so
    host_filter's Inputs default it to None)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    try:
        out = await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": True, "host_reference_idx": reference_idx},
        )
        assert {k: str(v) for k, v in out.items()} == {"host_rype_path": "/srv/r.ryxdi"}
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_indexes_minimap2_only(postgres_pool, reference_idx):
    """Symmetric: a minimap2-only host reference (built --no-rype-index) binds
    only host_minimap2_path. rype is resolved first, so this also proves a
    missing rype doesn't abort before the minimap2 lookup runs."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/m.mmi", index_type="minimap2")
    try:
        out = await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": True, "host_reference_idx": reference_idx},
        )
        assert {k: str(v) for k, v in out.items()} == {"host_minimap2_path": "/srv/m.mmi"}
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_indexes_neither_index(postgres_pool, reference_idx):
    """An active host reference with NEITHER index can't filter anything →
    BAD_INPUT (the one remaining hard error among the single-index cases)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    with pytest.raises(BackendFailure) as ei:
        await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={"host_filter_enabled": True, "host_reference_idx": reference_idx},
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    assert "neither" in ei.value.reason


# =============================================================================
# _resolve_host_filter_indexes — two-reference (fastq-to-parquet/1.2.0)
# =============================================================================
#
# An independent reference per tool: host_rype_reference_idx (REQUIRED) for the
# rype .ryxdi, host_minimap2_reference_idx (OPTIONAL) for the minimap2 .mmi. A
# designated reference MUST be active and MUST carry its named index — a missing
# index is a hard error here, NOT a skipped stage as in the legacy layout.


async def test_resolve_host_filter_two_reference_rype_only(postgres_pool, reference_idx):
    """rype reference only (minimap2 omitted) → just host_rype_path bound."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    try:
        out = await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={
                "host_filter_enabled": True,
                "host_rype_reference_idx": reference_idx,
            },
        )
        assert {k: str(v) for k, v in out.items()} == {"host_rype_path": "/srv/r.ryxdi"}
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_two_reference_rype_and_minimap2(
    postgres_pool, reference_idx, second_reference_idx
):
    """Two distinct references: rype from one, minimap2 from the other — each
    index resolved from its OWN reference."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    for idx in (reference_idx, second_reference_idx):
        await postgres_pool.execute(
            "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
            idx,
            ReferenceStatus.ACTIVE.value,
        )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    await _insert_reference_index(
        postgres_pool, second_reference_idx, "/srv/m.mmi", index_type="minimap2"
    )
    try:
        out = await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={
                "host_filter_enabled": True,
                "host_rype_reference_idx": reference_idx,
                "host_minimap2_reference_idx": second_reference_idx,
            },
        )
        assert {k: str(v) for k, v in out.items()} == {
            "host_rype_path": "/srv/r.ryxdi",
            "host_minimap2_path": "/srv/m.mmi",
        }
    finally:
        for idx in (reference_idx, second_reference_idx):
            await postgres_pool.execute(
                "DELETE FROM qiita.reference_index WHERE reference_idx = $1", idx
            )


async def test_resolve_host_filter_two_reference_requires_rype(postgres_pool, second_reference_idx):
    """minimap2 set but rype absent → BAD_INPUT (rype is REQUIRED in this layout,
    unlike the legacy >=1-of-either rule)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        second_reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(
        postgres_pool, second_reference_idx, "/srv/m.mmi", index_type="minimap2"
    )
    try:
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={
                    "host_filter_enabled": True,
                    "host_minimap2_reference_idx": second_reference_idx,
                },
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
        assert "host_rype_reference_idx" in ei.value.reason
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", second_reference_idx
        )


async def test_resolve_host_filter_two_reference_rype_missing_its_index(
    postgres_pool, reference_idx
):
    """The designated rype reference is active but carries NO rype index → hard
    BAD_INPUT (a missing index on a designated reference is fatal here, not a
    skipped stage)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    # Only a minimap2 index exists on this reference, but it's named as the rype
    # reference → the rype lookup must fail rather than silently skip.
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/m.mmi", index_type="minimap2")
    try:
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={
                    "host_filter_enabled": True,
                    "host_rype_reference_idx": reference_idx,
                },
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert "rype" in ei.value.reason
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_two_reference_minimap2_missing_its_index(
    postgres_pool, reference_idx, second_reference_idx
):
    """The designated minimap2 reference is active but carries NO minimap2 index →
    hard BAD_INPUT (symmetric to the rype case)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    for idx in (reference_idx, second_reference_idx):
        await postgres_pool.execute(
            "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
            idx,
            ReferenceStatus.ACTIVE.value,
        )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    # second_reference_idx has no minimap2 index built.
    try:
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={
                    "host_filter_enabled": True,
                    "host_rype_reference_idx": reference_idx,
                    "host_minimap2_reference_idx": second_reference_idx,
                },
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert "minimap2" in ei.value.reason
    finally:
        for idx in (reference_idx, second_reference_idx):
            await postgres_pool.execute(
                "DELETE FROM qiita.reference_index WHERE reference_idx = $1", idx
            )


async def test_resolve_host_filter_two_reference_unknown_rype_reference(postgres_pool):
    """An unknown host_rype_reference_idx → BAD_INPUT naming the field, not the idx:
    fastq-to-parquet is open to the `user` role, whose CLI never shows a reference_idx."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    with pytest.raises(BackendFailure) as ei:
        await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={
                "host_filter_enabled": True,
                "host_rype_reference_idx": 999_999_999,
            },
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert "the reference given as host_rype_reference_idx does not exist" in ei.value.reason
    assert "999999999" not in ei.value.reason


async def test_resolve_host_filter_two_reference_rejects_mixed_layouts(
    postgres_pool, reference_idx
):
    """Supplying BOTH the legacy host_reference_idx and a two-reference key is a
    contract error → BAD_INPUT (no silent precedence)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    with pytest.raises(BackendFailure) as ei:
        await _resolve_host_filter_indexes(
            postgres_pool,
            action_context={
                "host_filter_enabled": True,
                "host_reference_idx": reference_idx,
                "host_rype_reference_idx": reference_idx,
            },
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION


async def test_resolve_host_filter_two_reference_minimap2_must_be_positive(
    postgres_pool, reference_idx
):
    """A present-but-invalid host_minimap2_reference_idx (0 / bool) → BAD_INPUT,
    even though minimap2 is otherwise optional."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    try:
        for bad in (0, True):
            with pytest.raises(BackendFailure) as ei:
                await _resolve_host_filter_indexes(
                    postgres_pool,
                    action_context={
                        "host_filter_enabled": True,
                        "host_rype_reference_idx": reference_idx,
                        "host_minimap2_reference_idx": bad,
                    },
                )
            assert ei.value.kind == FailureKind.BAD_INPUT
            assert "host_minimap2_reference_idx" in ei.value.reason
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


async def test_resolve_host_filter_two_reference_rype_must_be_positive(postgres_pool):
    """A non-positive / wrong-typed host_rype_reference_idx (the REQUIRED field) →
    BAD_INPUT naming it — symmetric with the minimap2 validation."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    for bad in (0, True):
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={"host_filter_enabled": True, "host_rype_reference_idx": bad},
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
        assert "host_rype_reference_idx" in ei.value.reason


async def test_resolve_host_filter_two_reference_non_active_rype(postgres_pool, reference_idx):
    """A reference still `indexing` (build mid-flight) designated as the rype
    reference must not be served → BAD_INPUT (the two-reference path maps the
    non-active ValueError to a SUBMISSION failure)."""
    from qiita_control_plane.runner import _resolve_host_filter_indexes

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.INDEXING.value,
    )
    await _insert_reference_index(postgres_pool, reference_idx, "/srv/r.ryxdi", index_type="rype")
    try:
        with pytest.raises(BackendFailure) as ei:
            await _resolve_host_filter_indexes(
                postgres_pool,
                action_context={
                    "host_filter_enabled": True,
                    "host_rype_reference_idx": reference_idx,
                },
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )


# =============================================================================
# _resolve_qc_adapters (QC adapter-set materialization)
# =============================================================================


async def _make_adapter_reference(pool, reference_idx) -> None:
    """Turn the test reference into an ACTIVE artifact_sequence_set."""
    await pool.execute(
        "UPDATE qiita.reference SET kind = 'artifact_sequence_set', status = $2"
        " WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )


async def test_resolve_qc_adapters_writes_parquet(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """Active artifact_sequence_set + DoGet'd chunks → adapters.parquet in the
    workspace, with chunks reassembled in chunk_index order per feature. The
    Parquet has (feature_idx, sequence) rows sorted by feature_idx."""
    import duckdb

    from qiita_control_plane import runner

    await _make_adapter_reference(postgres_pool, reference_idx)
    # Out-of-order chunks + a two-chunk feature, to pin the ORDER BY chunk_index
    # reassembly and the per-feature record split.
    monkeypatch.setattr(
        runner,
        "_do_get_reference_sequence_chunks",
        lambda _url, _ticket: [(7, 1, "GGGG"), (7, 0, "AGAT"), (9, 0, "CTGTCTC")],
    )
    out = await runner._resolve_qc_adapters(
        postgres_pool,
        default_adapter_reference_idx=reference_idx,
        data_plane_url="grpc://unused",
        signing_key=b"x" * 32,
        workspace=tmp_path,
    )
    adapter_parquet = tmp_path / "adapters.parquet"
    assert out == {"adapter_parquet": adapter_parquet}
    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT feature_idx, sequence FROM read_parquet('{adapter_parquet}') "
            "ORDER BY feature_idx"
        ).fetchall()
    assert rows == [(7, "AGATGGGG"), (9, "CTGTCTC")]


async def test_resolve_qc_adapters_fetch_failure_names_the_reference(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """A DoGet failure's reason names the adapter reference by name and version: the
    ticket is fastq-to-parquet's, a workflow the `user` role runs."""
    from qiita_control_plane import runner

    await _make_adapter_reference(postgres_pool, reference_idx)
    name, version = await postgres_pool.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )

    def fail(_url, _ticket):
        raise RuntimeError("data plane down")

    monkeypatch.setattr(runner, "_do_get_reference_sequence_chunks", fail)
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert f"adapter sequences for reference {name} {version} from" in ei.value.reason
    assert f"reference {reference_idx} " not in ei.value.reason


async def test_resolve_qc_adapters_unconfigured(postgres_pool, tmp_path):
    """No configured default → SUBMISSION BAD_INPUT (no DB lookup needed)."""
    from qiita_control_plane import runner

    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=None,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    assert "QIITA_DEFAULT_ADAPTER_REFERENCE_IDX" in ei.value.reason


async def test_resolve_qc_adapters_unknown_reference(postgres_pool, tmp_path):
    from qiita_control_plane import runner

    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=999_999_999,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert "default adapter set" in ei.value.reason


async def test_resolve_qc_adapters_wrong_kind(postgres_pool, reference_idx, tmp_path):
    """A non-artifact_sequence_set reference is rejected — fail fast rather than
    DoGet a (possibly huge) sequence_reference as 'adapters'."""
    from qiita_control_plane import runner

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )  # leaves kind = 'sequence_reference'
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert "artifact_sequence_set" in ei.value.reason


async def test_resolve_qc_adapters_non_active(postgres_pool, reference_idx, tmp_path):
    from qiita_control_plane import runner

    await postgres_pool.execute(
        "UPDATE qiita.reference SET kind = 'artifact_sequence_set', status = $2"
        " WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.LOADING.value,
    )
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert "active" in ei.value.reason


async def _sortmerna_refusal(postgres_pool, tmp_path, action_context) -> BackendFailure:
    from qiita_control_plane import runner

    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_sortmerna_ref(
            postgres_pool,
            action_context,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    return ei.value


async def test_resolve_sortmerna_ref_requires_the_reference_key(postgres_pool, tmp_path):
    failure = await _sortmerna_refusal(postgres_pool, tmp_path, {})
    assert "sortmerna_reference_idx" in failure.reason


async def test_resolve_sortmerna_ref_unknown_reference(postgres_pool, tmp_path):
    failure = await _sortmerna_refusal(
        postgres_pool, tmp_path, {"sortmerna_reference_idx": 999_999_999}
    )
    assert "does not exist" in failure.reason
    assert "SortMeRNA" in failure.reason


async def test_resolve_sortmerna_ref_non_active(postgres_pool, reference_idx, tmp_path):
    # The fixture's reference is a `pending` sequence_reference.
    failure = await _sortmerna_refusal(
        postgres_pool, tmp_path, {"sortmerna_reference_idx": reference_idx}
    )
    assert "'pending'" in failure.reason
    assert "SortMeRNA" in failure.reason
    name, version = await postgres_pool.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    # amplicon is open to users, so the refusal names the reference as they do.
    assert f"reference {name} {version} status is 'pending'" in failure.reason


async def test_resolve_sortmerna_ref_wrong_kind(postgres_pool, reference_idx, tmp_path):
    await postgres_pool.execute(
        "UPDATE qiita.reference SET kind = 'artifact_sequence_set', status = $2"
        " WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    failure = await _sortmerna_refusal(
        postgres_pool, tmp_path, {"sortmerna_reference_idx": reference_idx}
    )
    assert "not a sequence_reference" in failure.reason


_BUILD_SORTMERNA_INDEX_STEPS = [
    {
        "step": "build_sortmerna_index",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_sortmerna_index",
        "inputs": [],
        "outputs": ["sortmerna_index_meta"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {"action": "register-index", "inputs": ["sortmerna_index_meta"], "outputs": []},
]


async def test_build_sortmerna_index_refuses_its_reference_before_any_step(
    postgres_pool, reference_idx, human_admin_session, tmp_path
):
    """A build-sortmerna-index ticket on a reference denoise could not filter with (the
    fixture's is `pending`) fails at submission, and no step is dispatched."""
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ('build-sortmerna-index', $1, 'reference', $2::text[], $3::jsonb,"
        "  '{}'::jsonb, $4::jsonb, 1, 1, '1 minute', NULL, NULL)",
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["system_admin"]}),
        json.dumps(_BUILD_SORTMERNA_INDEX_STEPS),
    )
    wt_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ('build-sortmerna-index', $1, $2, 'reference', $3, '{}'::jsonb)"
        " RETURNING work_ticket_idx",
        version,
        human_admin_session["principal_idx"],
        reference_idx,
    )
    backend = FakeBackendClient()
    try:
        with pytest.raises(BackendFailure, match="'pending'"):
            await _run(wt_idx, postgres_pool, backend, tmp_path / "ws")
        row = await postgres_pool.fetchrow(
            "SELECT state, failure_stage, failure_reason"
            " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            wt_idx,
        )
        assert (row["state"], row["failure_stage"]) == (
            WorkTicketState.FAILED,
            WorkTicketFailureStage.SUBMISSION,
        )
        assert "'pending'" in row["failure_reason"]
        assert backend.calls == []
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'build-sortmerna-index' AND version = $1",
            version,
        )


_AMPLICON_INDEX_STEPS = [
    {
        "step": "denoise",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.amplicon_denoise",
        "params": {
            "trim": "trim",
            "sortmerna_index_path": "sortmerna_index_path",
            "sortmerna_index_sums_sha256": "sortmerna_index_sums_sha256",
            "sortmerna_reference_label": "sortmerna_reference_label",
        },
        "outputs": ["asv_counts", "manifest", "asv_sequences"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


async def test_amplicon_refuses_a_reference_without_a_sortmerna_index_before_any_step(
    postgres_pool, reference_idx, human_admin_session, tmp_path
):
    """A pool ticket whose denoise step loads the SortMeRNA index, on an ACTIVE
    reference with none, fails at submission, and no step is dispatched."""
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = 'active' WHERE reference_idx = $1", reference_idx
    )
    owner = human_admin_session["principal_idx"]
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ('amplicon', $1, 'sequenced_pool', $2::text[], $3::jsonb,"
        "  '{}'::jsonb, $4::jsonb, 1, 1, '1 minute')",
        version,
        [],
        json.dumps({"service": False, "human_roles": ["user"]}),
        json.dumps(_AMPLICON_INDEX_STEPS),
    )
    run_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        f"runner-test-{uuid.uuid4()}",
        owner,
    )
    pool_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        owner,
    )
    wt_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, sequenced_pool_idx, action_context"
        ") VALUES ('amplicon', $1, $2, 'sequenced_pool', $3, $4::jsonb)"
        " RETURNING work_ticket_idx",
        version,
        owner,
        pool_idx,
        json.dumps({"sortmerna_reference_idx": reference_idx, "trim": 150}),
    )
    backend = FakeBackendClient()
    try:
        with pytest.raises(BackendFailure, match="has no SortMeRNA index"):
            await _run(wt_idx, postgres_pool, backend, tmp_path / "ws")
        row = await postgres_pool.fetchrow(
            "SELECT state, failure_stage, failure_reason"
            " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            wt_idx,
        )
        assert (row["state"], row["failure_stage"]) == (
            WorkTicketState.FAILED,
            WorkTicketFailureStage.SUBMISSION,
        )
        assert "has no SortMeRNA index" in row["failure_reason"]
        assert backend.calls == []
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
        await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'amplicon' AND version = $1", version
        )


async def test_resolve_qc_adapters_empty_set(postgres_pool, reference_idx, tmp_path, monkeypatch):
    """An adapter reference that DoGets zero sequences is a misconfiguration →
    BAD_INPUT, and no partial adapters.parquet is left behind."""
    from qiita_control_plane import runner

    await _make_adapter_reference(postgres_pool, reference_idx)
    monkeypatch.setattr(runner, "_do_get_reference_sequence_chunks", lambda _url, _t: [])
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert not (tmp_path / "adapters.parquet").exists()


async def test_resolve_qc_adapters_repeated_chunk_position(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """Two rows at one (feature_idx, chunk_index) → BAD_INPUT naming the position,
    and no partial adapters.parquet. The fixture pair is one
    `canonical_sequence_hash_expr` folds into a single feature."""
    from qiita_control_plane import runner

    await _make_adapter_reference(postgres_pool, reference_idx)
    monkeypatch.setattr(
        runner,
        "_do_get_reference_sequence_chunks",
        lambda _url, _t: [
            (127, 0, "AGATCGGAAGAGCGTCGTGTAGGGAAAGAGTGT"),
            (127, 0, "ACACTCTTTCCCTACACGACGCTCTTCCGATCT"),
            (9, 0, "CTGTCTC"),
        ],
    )
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert "(feature_idx 127, chunk_index 0)" in ei.value.reason
    assert not (tmp_path / "adapters.parquet").exists()


async def test_resolve_qc_adapters_dataplane_failure_is_submission_failure(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """A Flight DoGet failure (data plane unreachable/errored) is wrapped as a
    SUBMISSION BackendFailure — never allowed to escape as an untyped exception
    (which run_workflow's bare handler would mis-record as STEP_RUN/step_name=None,
    violating the failure-step-name CHECK and stranding the ticket)."""
    from qiita_control_plane import runner

    await _make_adapter_reference(postgres_pool, reference_idx)

    def _boom(_url, _ticket):
        raise RuntimeError("Flight: connection refused")

    monkeypatch.setattr(runner, "_do_get_reference_sequence_chunks", _boom)
    with pytest.raises(BackendFailure) as ei:
        await runner._resolve_qc_adapters(
            postgres_pool,
            default_adapter_reference_idx=reference_idx,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 32,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
    assert ei.value.step_name is None
    assert "data plane" in ei.value.reason


async def test_shard_fanout_owns_finalize_matrix(postgres_pool, reference_idx):
    """The conditional-finalize predicate: the parent reference-add finalize skips
    its success_status patch iff this ticket kicked off a sharded fan-out —
    shard_index set AND the reference `indexing` (N>0 fanned out) OR already
    `active` (the parent's own router-tail finalize-shard flipped it — the common
    case, since the router build is the long pole). Every other case (no
    shard_index, sharded-but-still-loading = N=0, non-reference scope) returns
    False → the parent patches `active` inline."""
    from qiita_control_plane import runner

    ref_scope = {"kind": "reference", "reference_idx": reference_idx}

    async def owns(bound, *, status):
        await postgres_pool.execute(
            "UPDATE qiita.reference SET status = $1 WHERE reference_idx = $2", status, reference_idx
        )
        async with postgres_pool.acquire() as conn:
            return await runner._shard_fanout_owns_finalize(conn, ref_scope, bound)

    # shard_index + indexing (fan-out happened, N>0) → skip the parent patch.
    assert await owns({"shard_index": True}, status="indexing") is True
    # shard_index + already active (the parent's own finalize-shard won the race)
    # → STILL skip the inline patch, else the parent re-patches active→active
    # (illegal) and fails a fully-successful ticket.
    assert await owns({"shard_index": True}, status="active") is True
    # shard_index + still loading (N=0, no fan-out) → parent patches active.
    assert await owns({"shard_index": True}, status="loading") is False
    # No shard_index (unsharded ref-add) → parent patches active, even if indexing.
    assert await owns({}, status="indexing") is False
    assert await owns({"shard_index": False}, status="indexing") is False
    # Non-reference scope → never owned by a shard fan-out.
    block_scope = {"kind": "block", "block_idx": 1}
    async with postgres_pool.acquire() as conn:
        owned = await runner._shard_fanout_owns_finalize(conn, block_scope, {"shard_index": True})
    assert owned is False


async def test_workflow_needs_adapters_detects_adapter_input():
    """The gate fires only when an entry declares adapter_parquet as an input."""
    from types import SimpleNamespace

    from qiita_control_plane.runner import _workflow_needs_adapters

    no_qc = [SimpleNamespace(inputs=["reads"], optional_inputs=["host_rype_path"])]
    with_qc = [SimpleNamespace(inputs=["reads", "adapter_parquet"], optional_inputs=[])]
    assert _workflow_needs_adapters(no_qc) is False
    assert _workflow_needs_adapters(with_qc) is True


# =============================================================================
# _stage_shard_roster (sharded-index build roster pre-step)
# =============================================================================


async def _add_shard_members(pool, reference_idx, members):
    """Mint features + reference_membership rows carrying shard_id. `members` is
    a list of (shard_id | None) — one feature per entry. Returns the feature_idxs."""
    feats = []
    for shard_id in members:
        f = await pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        await pool.execute(
            "INSERT INTO qiita.reference_membership (reference_idx, feature_idx, shard_id)"
            " VALUES ($1, $2, $3)",
            reference_idx,
            f,
            shard_id,
        )
        feats.append(f)
    return feats


async def test_stage_shard_roster_scopes_ticket_to_shard(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """The roster DoGet is scoped to EXACTLY this shard's member features
    (reference_membership.shard_id), and the returned bindings carry the roster
    path + shard_id for the build steps' Inputs."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane import runner

    # shard 0 -> {fA, fB}; shard 1 -> {fC}; one unassigned (shard_id NULL).
    fA, fB, fC, _f_null = await _add_shard_members(postgres_pool, reference_idx, [0, 0, 1, None])

    captured: dict = {}

    def fake_sign(*, table, filter, columns, secret):
        captured["table"] = table
        captured["filter"] = filter
        captured["columns"] = columns
        return b"ticket-bytes"

    def fake_doget(_url, _ticket, out_path):
        fids = captured["filter"]["feature_idx"]
        pq.write_table(
            pa.table(
                {
                    "feature_idx": pa.array(fids, pa.int64()),
                    "sequence_length_bp": pa.array([100] * len(fids), pa.int64()),
                }
            ),
            str(out_path),
        )
        return len(fids)

    monkeypatch.setattr("qiita_control_plane.runner._read_ingest.sign_ticket", fake_sign)
    monkeypatch.setattr(runner, "_do_get_reference_sequences_roster", fake_doget)

    try:
        out = await runner._stage_shard_roster(
            postgres_pool,
            reference_idx,
            0,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 16,
            workspace=tmp_path,
        )
        assert captured["table"] == REFERENCE_SEQUENCES_TABLE
        assert captured["filter"]["reference_idx"] == [reference_idx]
        assert captured["columns"] == ["feature_idx", "sequence_length_bp"]
        # Exactly shard 0's features — not shard 1's, not the NULL-shard one.
        assert sorted(captured["filter"]["feature_idx"]) == sorted([fA, fB])
        assert out == {
            "shard_features": tmp_path / "shard_roster.parquet",
            "shard_id": 0,
        }
        assert (tmp_path / "shard_roster.parquet").exists()
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", [fA, fB, fC, _f_null]
        )


async def test_stage_shard_roster_empty_shard_fails(postgres_pool, reference_idx, tmp_path):
    """A shard with no member features (nothing assigned to it) is a
    misconfiguration — SUBMISSION BAD_INPUT, not an empty build."""
    from qiita_control_plane import runner

    with pytest.raises(BackendFailure) as ei:
        await runner._stage_shard_roster(
            postgres_pool,
            reference_idx,
            99,
            data_plane_url="grpc://unused",
            signing_key=b"x" * 16,
            workspace=tmp_path,
        )
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert ei.value.stage == WorkTicketFailureStage.SUBMISSION


async def test_stage_shard_roster_dataplane_failure_is_submission(
    postgres_pool, reference_idx, tmp_path, monkeypatch
):
    """A Flight DoGet failure while staging the roster is wrapped as a SUBMISSION
    BackendFailure (never an untyped escape — same contract as the other
    pre-loop resolvers)."""
    from qiita_control_plane import runner

    feats = await _add_shard_members(postgres_pool, reference_idx, [0])

    def _boom(_url, _ticket, _out):
        raise RuntimeError("Flight: connection refused")

    monkeypatch.setattr(runner, "_do_get_reference_sequences_roster", _boom)
    try:
        with pytest.raises(BackendFailure) as ei:
            await runner._stage_shard_roster(
                postgres_pool,
                reference_idx,
                0,
                data_plane_url="grpc://unused",
                signing_key=b"x" * 32,
                workspace=tmp_path,
            )
        assert ei.value.kind == FailureKind.BAD_INPUT
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
        assert ei.value.step_name is None
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", feats
        )


# =============================================================================
# _stage_shard_mapping + plan-shards router gate
# =============================================================================
#
# _stage_shard_mapping exports reference_membership.shard_id (Postgres — the
# authoritative store) to the (feature_idx, bucket_name) Parquet build_routing_index
# consumes. The plan-shards arm stages it + flips router_pending only on a real
# fan-out (N > 0); the reconstruct helper re-derives both on resume.


async def test_stage_shard_mapping_exports_shard_id_as_bucket(
    postgres_pool, reference_idx, tmp_path
):
    """Exports only the shard-assigned features (shard_id NOT NULL), with
    bucket_name = str(shard_id). A no-genome (NULL shard_id) member is excluded."""
    import duckdb

    from qiita_control_plane import runner

    feats = await _add_shard_members(postgres_pool, reference_idx, [0, 1, 1, None])
    try:
        out = await runner._stage_shard_mapping(
            postgres_pool, reference_idx, tmp_path / "shard_mapping.parquet"
        )
        with duckdb.connect(":memory:") as con:
            rows = con.execute(
                f"SELECT feature_idx, bucket_name FROM read_parquet('{out}') ORDER BY feature_idx"
            ).fetchall()
        # The three shard-assigned features (bucket = str(shard_id)); the NULL one dropped.
        assert rows == [(feats[0], "0"), (feats[1], "1"), (feats[2], "1")]
        # Column types: feature_idx BIGINT, bucket_name VARCHAR (the router build's contract).
        with duckdb.connect(":memory:") as con:
            types = {
                r[0]: r[1]
                for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out}')").fetchall()
            }
        assert types["feature_idx"] == "BIGINT"
        assert types["bucket_name"] == "VARCHAR"
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", feats
        )


async def test_stage_shard_mapping_raises_when_no_assignment(
    postgres_pool, reference_idx, tmp_path
):
    """No shard-assigned membership → fail-loud (the arm only calls this after a
    reported fan-out, so an empty result is a bug)."""
    from qiita_control_plane import runner

    with pytest.raises(RuntimeError, match="no reference_membership.shard_id"):
        await runner._stage_shard_mapping(
            postgres_pool, reference_idx, tmp_path / "shard_mapping.parquet"
        )


async def test_plan_shards_arm_stages_router_on_fanout(
    postgres_pool, reference_idx, pending_work_ticket, tmp_path, monkeypatch
):
    """On a real fan-out (N > 0) the plan-shards arm returns router_pending True
    and a staged shard_mapping Parquet built from the shard assignment. The
    fan-out itself (plan_and_submit_shards) is stubbed — this pins the arm's
    router-gate + mapping-staging behavior, not the fan-out."""
    import duckdb
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane import runner

    entry = WorkflowAction(kind="action", name="plan-shards", inputs=[], outputs=[])
    ref_scope = {"kind": "reference", "reference_idx": reference_idx}
    # Seed the assignment the fan-out would have written; the arm stages the
    # mapping from it. plan_and_submit_shards is stubbed, so the ticket row is read
    # only for its originator.
    feats = await _add_shard_members(postgres_pool, reference_idx, [0, 1])
    seen = {}

    async def fake_fanout(pool, ref, **kwargs):
        seen["originator"] = kwargs["originator_principal_idx"]
        return {"reference_idx": ref, "shards": 2, "tickets": [10, 11]}

    monkeypatch.setattr(
        "qiita_control_plane.runner._reconstruct.plan_and_submit_shards", fake_fanout
    )

    try:
        out = await runner._run_action_primitive(
            run_context(
                pool=postgres_pool,
                scope_target=ref_scope,
                work_ticket_idx=pending_work_ticket["work_ticket_idx"],
                signing_key=b"x" * 32,
                data_plane_url="grpc://unused:1",
                dispatch_cb=lambda _idx: None,
            ),
            entry,
            {"shard_index": True},
            tmp_path,
        )
        assert out["router_pending"] is True
        assert seen["originator"] == pending_work_ticket["originator_principal_idx"]
        with duckdb.connect(":memory:") as con:
            rows = con.execute(
                f"SELECT bucket_name FROM read_parquet('{out['shard_mapping']}')"
                " ORDER BY feature_idx"
            ).fetchall()
        assert [r[0] for r in rows] == ["0", "1"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", feats
        )


async def test_plan_shards_arm_raises_on_zero_shards_when_requested(
    postgres_pool, reference_idx, pending_work_ticket, tmp_path, monkeypatch
):
    """An EXPLICIT shard_index=true request that yields N == 0 shardable features
    (no genomes / no genome map) FAILS the ticket rather than finalizing an
    unroutable, terminal `active` reference with no router. The `when: shard_index`
    gate + the opt-in guard mean this branch is only ever reached for a caller who
    explicitly asked to shard, so the request is an error, not a silent no-op — the
    operator supplies genomes and redrives (`failed → pending`)."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane import runner, shard_orchestration

    entry = WorkflowAction(kind="action", name="plan-shards", inputs=[], outputs=[])
    ref_scope = {"kind": "reference", "reference_idx": reference_idx}

    async def fake_noop(pool, reference_idx, **kwargs):
        return 0

    monkeypatch.setattr(shard_orchestration, "plan_shards", fake_noop)
    with pytest.raises(RuntimeError, match="no genome-bearing features to shard"):
        await runner._run_action_primitive(
            run_context(
                pool=postgres_pool,
                scope_target=ref_scope,
                work_ticket_idx=pending_work_ticket["work_ticket_idx"],
                signing_key=b"x" * 32,
                data_plane_url="grpc://unused:1",
                dispatch_cb=lambda _idx: None,
            ),
            entry,
            {"shard_index": True},
            tmp_path,
        )


async def test_reconstruct_plan_shards_outputs_rederives_from_db(
    postgres_pool, reference_idx, tmp_path
):
    """On resume the reconstruct helper re-derives router_pending from the durable
    shard assignment and RE-STAGES the shard_mapping (not trusting a scratch file
    to survive). No assignment → router_pending False, no mapping."""
    import duckdb

    from qiita_control_plane import runner

    ref_scope = {"kind": "reference", "reference_idx": reference_idx}

    # No assignment yet → False, no mapping.
    out = await runner._reconstruct_plan_shards_outputs(postgres_pool, ref_scope, tmp_path)
    assert out == {"router_pending": False}

    feats = await _add_shard_members(postgres_pool, reference_idx, [0, 1, 1])
    try:
        out = await runner._reconstruct_plan_shards_outputs(postgres_pool, ref_scope, tmp_path)
        assert out["router_pending"] is True
        with duckdb.connect(":memory:") as con:
            n = con.execute(
                f"SELECT count(*) FROM read_parquet('{out['shard_mapping']}')"
            ).fetchone()[0]
        assert n == 3
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", feats
        )


# =============================================================================
# fastq-to-parquet/1.2.0 step wiring (fastq -> qc -> host_filter)
# =============================================================================
#
# The 1.2.0 chain inserts an always-on `qc` step between fastq and host_filter.
# Each stage re-emits the `reads` binding it consumes (a transform in place), so
# host_filter is identical to 1.1.0 and consumes qc's QC'd `reads`. The qc step
# takes the runner-materialized `adapter_parquet` as a PATH input and the sequencing
# `instrument_model` as a scalar `params` value.

_FASTQ_TO_PARQUET_V12_STEPS = [
    {
        "kind": "step",
        "name": "fastq",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.fastq_to_parquet",
        "inputs": ["fastq_path"],
        "optional_inputs": ["reverse_fastq_path"],
        "outputs": ["reads"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "qc",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.qc",
        "inputs": ["reads", "adapter_parquet"],
        "params": {"instrument_model": "instrument_model"},
        "outputs": ["reads"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "host_filter",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.host_filter",
        "inputs": ["reads"],
        "optional_inputs": ["host_rype_path", "host_minimap2_path"],
        "outputs": ["filtered_reads"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


async def _make_v12_ticket(
    pool, prep_sample_idx: int, principal_idx: int, action_context: dict
) -> tuple[int, str]:
    """Insert a fastq-to-parquet/1.2.0-shaped action (the _FASTQ_TO_PARQUET_V12_STEPS
    shape) + a pending prep_sample-scoped work_ticket. Returns (work_ticket_idx,
    version) for cleanup."""
    version = f"fastq-to-parquet-v12-{uuid.uuid4()}"
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ('fastq-to-parquet', $1, 'prep_sample', $2::text[], $3::jsonb,"
        "  '{}'::jsonb, $4::jsonb, 8, 16, '4 hours', NULL, 'failed')",
        version,
        [],
        json.dumps({"service": False, "human_roles": ["user"]}),
        json.dumps(_FASTQ_TO_PARQUET_V12_STEPS),
    )
    wt_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, prep_sample_idx, action_context"
        ") VALUES ('fastq-to-parquet', $1, $2, 'prep_sample', $3, $4::jsonb)"
        " RETURNING work_ticket_idx",
        version,
        principal_idx,
        prep_sample_idx,
        json.dumps(action_context),
    )
    return wt_idx, version


async def test_fastq_to_parquet_v12_qc_binds_adapter_and_instrument_model(
    postgres_pool, reference_idx, human_admin_session, tmp_path, monkeypatch
):
    """End-to-end 1.2.0 wiring: the runner dispatches fastq → qc → host_filter in
    order; qc receives `reads` (fastq's output) and the runner-materialized
    `adapter_parquet` as PATH inputs plus `instrument_model` via params; and
    host_filter consumes the `reads` binding qc re-emitted (the QC'd output, not
    fastq's raw reads)."""
    from qiita_control_plane import runner
    from qiita_control_plane.testing.db_seeds import seed_biosample_with_sequenced_prep_sample

    principal_idx = human_admin_session["principal_idx"]
    _bio_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )

    # Configured artifact_sequence_set adapter reference + a stubbed DoGet so the
    # pre-loop adapter materialization writes a real adapters.parquet.
    await _make_adapter_reference(postgres_pool, reference_idx)
    monkeypatch.setattr(
        runner,
        "_do_get_reference_sequence_chunks",
        lambda _url, _t: [(1, 0, "AGATCGGAAGAGC")],
    )

    backend = FakeBackendClient()
    backend.outputs_for["fastq"] = {"reads": tmp_path / "fastq_out" / "reads.parquet"}
    backend.outputs_for["qc"] = {"reads": tmp_path / "qc_out" / "qc_reads.parquet"}
    backend.outputs_for["host_filter"] = {
        "filtered_reads": tmp_path / "hf_out" / "filtered_reads.parquet"
    }

    # host_filter_enabled absent → host filtering off (no index paths bound).
    wt_idx, version = await _make_v12_ticket(
        postgres_pool,
        prep_sample_idx,
        principal_idx,
        {"fastq_path": "/data/sample.fastq", "instrument_model": "NextSeq 550"},
    )
    try:
        await _run(
            wt_idx,
            postgres_pool,
            backend,
            tmp_path / "ws",
            default_adapter_reference_idx=reference_idx,
        )

        # Step order.
        assert [name for name, *_ in backend.calls] == ["fastq", "qc", "host_filter"]

        # qc inputs: `reads` is fastq's output path; `adapter_parquet` is the
        # runner-materialized canonical set (a real file on disk); `instrument_model`
        # rides through `params` as a string (not Path-coerced).
        qc_inputs = next(inp for name, inp, *_ in backend.calls if name == "qc")
        assert qc_inputs["reads"] == backend.outputs_for["fastq"]["reads"]
        assert qc_inputs["adapter_parquet"].name == "adapters.parquet"
        assert qc_inputs["adapter_parquet"].exists()
        assert qc_inputs["instrument_model"] == "NextSeq 550"

        # host_filter consumes the `reads` binding qc re-emitted (the QC'd output),
        # NOT fastq's raw reads — proving the in-place transform chaining. Host
        # filtering is off, so no index paths are bound.
        hf_inputs = next(inp for name, inp, *_ in backend.calls if name == "host_filter")
        assert hf_inputs["reads"] == backend.outputs_for["qc"]["reads"]
        assert "host_rype_path" not in hf_inputs
        assert "host_minimap2_path" not in hf_inputs

        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        assert state == "completed"
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'fastq-to-parquet' AND version = $1",
            version,
        )
        await teardown_entity_graph(
            postgres_pool,
            study_idxs=[],
            biosample_idxs=[_bio_idx],
            prep_sample_idxs=[prep_sample_idx],
        )


async def test_run_workflow_fails_ticket_on_host_filter_resolution_error(
    postgres_pool, reference_add_action, reference_idx, tmp_path
):
    """End-to-end wiring: run_workflow calls _resolve_host_filter_indexes INSIDE
    its try block, so an enabled host filter pointing at an unknown
    host_reference_idx FAILs the ticket (SUBMISSION / BAD_INPUT) rather than
    leaving it stuck in PROCESSING or running any step. Guards against the
    resolver being unwired or moved outside the try. (The disabled → {} path is
    exercised by every other run_workflow test, where the flag is absent.)"""
    action_id, version = reference_add_action
    fasta = tmp_path / "in.fasta"
    fasta.write_text(">s\nACGT\n")
    work_ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps(
            {
                "fasta_path": str(fasta),
                "host_filter_enabled": True,
                "host_reference_idx": 999_999_999,
            }
        ),
    )
    try:
        backend = FakeBackendClient()  # no step should run; resolution fails first
        # run_workflow marks the ticket FAILED AND re-raises (same as any
        # submission-stage failure), so assert both the raise and the row.
        with pytest.raises(BackendFailure, match="host_reference_idx does not exist"):
            await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

        row = await postgres_pool.fetchrow(
            "SELECT state, failure_type, failure_stage, failure_step_name, failure_reason"
            " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == "failed"
        # failure_type is the retry classification — BAD_INPUT is permanent.
        assert row["failure_type"] == "permanent"
        assert row["failure_stage"] == "submission"
        assert row["failure_step_name"] is None
        assert "host_reference_idx does not exist" in row["failure_reason"]
        # Resolution failed before the step loop — no step was dispatched.
        assert backend.calls == []
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
        )


# =============================================================================
# Decoupled SLURM-path dispatch (submit → poll → result)
# =============================================================================
#
# These exercise the asynchronous compute path the runner drives now: submit
# returns a handle immediately, the runner polls status_step until terminal,
# then fetches the verified result via result_step. No connection is held for
# the job's duration — the durable proof the 600s-timeout bug is gone.


class FakeSlurmBackendClient:
    """Async (SLURM-shaped) backend stub. `submit_step` returns a non-terminal
    handle carrying a job id; `status_step` replays `status_script` (each item
    a StepStatus to return, or a BackendFailure to raise — e.g. an
    ORCHESTRATOR_UNREACHABLE to simulate the CO being down mid-poll);
    `result_step` replays `result_script` (a `{output_name: filename}` dict to
    materialize + return, or a BackendFailure to raise — e.g. a job that ended
    FAILED). Drives the runner's poll loop without a real orchestrator."""

    def __init__(
        self,
        *,
        status_script: list,
        result_script: list,
        submit_unreachable_times: int = 0,
        slurm_job_id: int = 4242,
        found_jobs: list | None = None,
    ) -> None:
        self.status_script = list(status_script)
        self.result_script = list(result_script)
        self._submit_unreachable_times = submit_unreachable_times
        self._slurm_job_id = slurm_job_id
        # find-by-name: `found_jobs` is what the orphan-adoption lookup
        # returns (a list of FoundJobWire, or a BackendFailure to raise);
        # `find_by_name_calls` records the names looked up.
        self._found_jobs = found_jobs if found_jobs is not None else []
        self.find_by_name_calls: list[str] = []
        self.submit_calls = 0
        self.status_calls = 0
        self.result_calls = 0
        # Handles the runner actually polled / verified. Which ATTEMPT a resume
        # re-attached to is only observable here: the job id and output_path
        # carried by the handle say whether recovery landed on the live attempt
        # or on a dead one.
        self.status_handles: list = []
        self.result_handles: list = []
        self.result_statuses: list[StepStatusWire] = []

    async def submit_step(
        self,
        *,
        step_name,
        inputs,
        workspace,
        scope_target,
        work_ticket_idx,
        attempt=0,
        container=None,
        module=None,
        entrypoint=None,
        baseline_resources=None,
        derived_inputs=None,  # noqa: ARG002 — container-only; this fake dispatches none
    ):
        self.submit_calls += 1
        if self.submit_calls <= self._submit_unreachable_times:
            raise BackendFailure(
                kind=FailureKind.ORCHESTRATOR_UNREACHABLE,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason="orchestrator unreachable (simulated submit)",
            )
        return StepHandleWire(
            compute_target=ComputeTarget.SLURM,
            step_name=step_name,
            slurm_job_id=self._slurm_job_id,
            job_name=f"qiita-wt{work_ticket_idx}-{step_name}-a{attempt}",
            output_path=str(workspace / "output"),
            logs_path=str(workspace / "logs"),
        )

    async def status_step(self, handle):
        self.status_calls += 1
        self.status_handles.append(handle)
        item = self.status_script.pop(0) if self.status_script else StepStatus.COMPLETED
        if isinstance(item, BackendFailure):
            raise item
        return StepStatusWire(status=item, raw_state=item.value.upper())

    async def result_step(self, handle, status):
        self.result_calls += 1
        self.result_handles.append(handle)
        self.result_statuses.append(status)
        item = self.result_script.pop(0) if self.result_script else {}
        if isinstance(item, BackendFailure):
            raise item
        base = Path(handle.output_path)
        base.mkdir(parents=True, exist_ok=True)
        out = {}
        for name, filename in item.items():
            p = base / filename
            p.touch(exist_ok=True)
            out[name] = p
        return out

    async def find_jobs_by_name(self, job_name):
        self.find_by_name_calls.append(job_name)
        if isinstance(self._found_jobs, BackendFailure):
            raise self._found_jobs
        return list(self._found_jobs)


_SINGLE_STEP_WORKFLOW = [
    {
        "kind": "step",
        "name": "compute",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/hash.sh",
        "inputs": ["fasta_path"],
        "outputs": ["result"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


@pytest.fixture
async def slurm_action(postgres_pool):
    """A minimal one-`step:` action with no success/failure status PATCH —
    isolates the compute poll loop from reference-status transitions."""
    action_id = "slurm-single-step"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "          $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_SINGLE_STEP_WORKFLOW),
    )
    yield action_id, version
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
    )


@pytest.fixture
async def slurm_ticket(postgres_pool, slurm_action, reference_idx, tmp_path):
    action_id, version = slurm_action
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    yield idx
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)


async def _progress_rows(pool, work_ticket_idx):
    return await step_progress.load_step_progress(pool, work_ticket_idx)


def _commits_then_transient(real):
    """Wrap `real` so its first call runs it and then raises a bare TimeoutError, as
    when a write commits and its reply is lost; later calls go through."""

    async def wrapper(*args, **kwargs):
        wrapper.calls += 1
        result = await real(*args, **kwargs)
        if wrapper.calls == 1:
            raise TimeoutError
        return result

    wrapper.calls = 0
    return wrapper


def _transient_then(real, failures: int):
    """Wrap `real` so its first `failures` calls raise a bare TimeoutError (what an
    asyncpg `command_timeout` raises) and later calls go through. Records the
    number of calls on `.calls`."""

    async def wrapper(*args, **kwargs):
        wrapper.calls += 1
        if wrapper.calls <= failures:
            raise TimeoutError
        return await real(*args, **kwargs)

    wrapper.calls = 0
    return wrapper


async def test_transient_db_errors_around_a_slurm_step_are_retried_in_place(
    postgres_pool, slurm_ticket, tmp_path, monkeypatch
):
    """A transient DB error on recording the job id after a successful submit, the
    step running, or the step completed, is retried in place: the ticket completes
    against the one submitted job instead of being left in processing or failed."""
    from qiita_control_plane import runner as _runner

    monkeypatch.setattr(_runner, "_RUNNER_DB_BACKOFF_SECONDS", 0.0)
    submitted = _transient_then(step_progress.record_submitted, _runner._RUNNER_DB_MAX_ATTEMPTS - 1)
    running = _transient_then(step_progress.record_running, _runner._RUNNER_DB_MAX_ATTEMPTS - 1)
    completed = _transient_then(step_progress.record_completed, _runner._RUNNER_DB_MAX_ATTEMPTS - 1)
    monkeypatch.setattr(_runner.step_progress, "record_submitted", submitted)
    monkeypatch.setattr(_runner.step_progress, "record_running", running)
    monkeypatch.setattr(_runner.step_progress, "record_completed", completed)
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.RUNNING, StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )

    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 1
    assert submitted.calls == running.calls == completed.calls == _runner._RUNNER_DB_MAX_ATTEMPTS
    rows = await _progress_rows(postgres_pool, slurm_ticket)
    assert [(r.state, r.slurm_job_id) for r in rows] == [(StepProgressState.COMPLETED, 4242)]


async def test_a_db_outage_past_the_retries_fails_the_ticket_retriable(
    postgres_pool, slurm_ticket, tmp_path, monkeypatch
):
    """Once `_RUNNER_DB_MAX_ATTEMPTS` are spent on recording the job id, the error
    reaches the catch-all, which records the ticket RETRIABLE so a redrive adopts
    the job."""
    from qiita_control_plane import runner as _runner

    monkeypatch.setattr(_runner, "_RUNNER_DB_BACKOFF_SECONDS", 0.0)
    submitted = _transient_then(step_progress.record_submitted, _runner._RUNNER_DB_MAX_ATTEMPTS)
    monkeypatch.setattr(_runner.step_progress, "record_submitted", submitted)
    backend = FakeSlurmBackendClient(status_script=[], result_script=[])

    with pytest.raises(TimeoutError):
        await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert (row["state"], row["failure_type"]) == ("failed", "retriable")
    assert submitted.calls == _runner._RUNNER_DB_MAX_ATTEMPTS


async def test_a_transient_db_error_marking_the_ticket_failed_is_retried(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """The catch-all's own write is retried in place too: a blip on marking the
    ticket FAILED still leaves it FAILED, not in processing, and the original
    exception is what propagates."""
    from qiita_control_plane import runner as _runner
    from qiita_control_plane.runner import _workflow

    monkeypatch.setattr(_runner, "_RUNNER_DB_BACKOFF_SECONDS", 0.0)
    to_failed = _transient_then(_workflow._transition_to_failed, 1)
    monkeypatch.setattr(_workflow, "_transition_to_failed", to_failed)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))
    library_spy.state["fail_on"] = LibraryPrimitive.MINT_FEATURES

    with pytest.raises(RuntimeError, match="simulated mint-features failure"):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    assert state == "failed"
    assert to_failed.calls == 2


async def test_a_failed_write_whose_reply_was_lost_is_repeated_without_error(
    postgres_pool, pending_work_ticket, library_spy, tmp_path, monkeypatch
):
    """Marking the ticket FAILED commits, then its reply is lost: the repeat finds
    the same failure already recorded and is a no-op, so the step's own exception
    propagates, not a refused transition."""
    from qiita_control_plane import runner as _runner
    from qiita_control_plane.runner import _workflow

    monkeypatch.setattr(_runner, "_RUNNER_DB_BACKOFF_SECONDS", 0.0)
    to_failed = _commits_then_transient(_workflow._transition_to_failed)
    monkeypatch.setattr(_workflow, "_transition_to_failed", to_failed)
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))
    library_spy.state["fail_on"] = LibraryPrimitive.MINT_FEATURES

    with pytest.raises(RuntimeError, match="simulated mint-features failure"):
        await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert (row["state"], row["failure_type"]) == ("failed", "permanent")
    assert to_failed.calls == 2


async def test_marking_failed_still_refuses_a_ticket_failed_differently(
    postgres_pool, pending_work_ticket
):
    """The repeat is a no-op only for the same failure: a ticket already FAILED with
    another reason (an operator's force-fail) is still refused."""
    from qiita_control_plane.runner import _transition_to_failed

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    first = dict(
        failure_type=FailureType.PERMANENT,
        failure_stage=WorkTicketFailureStage.STEP_RUN,
        failure_step_name="hash",
        failure_reason="first",
    )
    await _transition_to_failed(postgres_pool, work_ticket_idx, **first)
    await _transition_to_failed(postgres_pool, work_ticket_idx, **first)
    with pytest.raises(RuntimeError, match="mark FAILED"):
        await _transition_to_failed(
            postgres_pool, work_ticket_idx, **{**first, "failure_reason": "second"}
        )
    reason = await postgres_pool.fetchval(
        "SELECT failure_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert reason == "first"


async def test_marking_failed_repeats_a_submission_failure_with_no_step_name(
    postgres_pool, pending_work_ticket
):
    """A failure before the step loop carries a NULL step name; its repeat is a
    no-op too."""
    from qiita_control_plane.runner import _transition_to_failed

    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    failure = dict(
        failure_type=FailureType.RETRIABLE,
        failure_stage=WorkTicketFailureStage.SUBMISSION,
        failure_step_name=None,
        failure_reason="transient control-plane DB error: TimeoutError: ",
    )
    await _transition_to_failed(postgres_pool, work_ticket_idx, **failure)
    await _transition_to_failed(postgres_pool, work_ticket_idx, **failure)
    with pytest.raises(RuntimeError, match="does not meet"):
        await _transition_to_failed(
            postgres_pool, work_ticket_idx, **{**failure, "failure_reason": "other"}
        )


async def test_long_running_step_completes_without_timeout(postgres_pool, slurm_ticket, tmp_path):
    """The headline 600s-fix proof: a job observed RUNNING across dozens of
    status polls still completes. Impossible under the old held-connection
    model (capped at a 600s client timeout)."""
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.PENDING] + [StepStatus.RUNNING] * 30 + [StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    # 32 polls (1 pending + 30 running + 1 completed) — far past any single
    # held-connection call could survive.
    assert backend.status_calls == 32
    assert backend.submit_calls == 1
    rows = await _progress_rows(postgres_pool, slurm_ticket)
    assert len(rows) == 1
    assert rows[0].state is StepProgressState.COMPLETED
    assert rows[0].compute_target is ComputeTarget.SLURM
    assert rows[0].slurm_job_id == 4242


async def test_co_unreachable_mid_poll_keeps_polling(postgres_pool, slurm_ticket, tmp_path):
    """status_step raising ORCHESTRATOR_UNREACHABLE (CO down) must NOT fail
    the ticket — the runner keeps polling and completes when CO returns."""
    unreachable = BackendFailure(
        kind=FailureKind.ORCHESTRATOR_UNREACHABLE,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="co down (simulated poll)",
    )
    backend = FakeSlurmBackendClient(
        status_script=[unreachable] * 5 + [StepStatus.RUNNING, StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "completed"  # NOT failed
    assert row["failure_type"] is None
    # All 5 unreachable polls happened, then RUNNING + COMPLETED.
    assert backend.status_calls == 7


async def test_co_unreachable_during_submit_eventually_submits(
    postgres_pool, slurm_ticket, tmp_path
):
    """submit_step raising ORCHESTRATOR_UNREACHABLE is retried in place until
    the orchestrator returns — the ticket never fails on a CO outage."""
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
        submit_unreachable_times=3,
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    # 3 unreachable submits + 1 that landed.
    assert backend.submit_calls == 4


async def test_idempotent_adopt_does_not_resubmit(postgres_pool, slurm_ticket, tmp_path):
    """If a job is already recorded for this (idx, step, attempt) — e.g. a
    restart resuming the attempt — the runner adopts it (resumes polling)
    instead of submitting a duplicate."""
    # Pre-seed the progress row as already submitted with a job id.
    await step_progress.record_submitting(
        postgres_pool,
        work_ticket_idx=slurm_ticket,
        step_index=0,
        attempt=0,
        step_name="compute",
        compute_target=ComputeTarget.SLURM,
        job_name=f"qiita-wt{slurm_ticket}-compute-a0",
    )
    await step_progress.record_submitted(
        postgres_pool, work_ticket_idx=slurm_ticket, step_index=0, attempt=0, slurm_job_id=777
    )
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.RUNNING, StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    # Adopted the existing job — no submit at all.
    assert backend.submit_calls == 0
    assert backend.status_calls == 2
    rows = await _progress_rows(postgres_pool, slurm_ticket)
    assert rows[0].slurm_job_id == 777  # the pre-seeded job, untouched
    assert rows[0].state is StepProgressState.COMPLETED


async def test_job_failure_records_failed_then_retries_new_attempt(
    postgres_pool, slurm_ticket, tmp_path
):
    """A SLURM job that ends FAILED with a transient kind (NODE_FAIL) marks
    this attempt's progress row failed, then the runner retries as a NEW
    attempt that succeeds. Two attempt rows result; the ticket completes."""
    node_fail = BackendFailure(
        kind=FailureKind.NODE_FAIL,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="node died (simulated)",
    )
    backend = FakeSlurmBackendClient(
        # attempt 0: poll → FAILED, result raises NODE_FAIL.
        # attempt 1: poll → COMPLETED, result returns outputs.
        status_script=[StepStatus.FAILED, StepStatus.COMPLETED],
        result_script=[node_fail, {"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "completed"
    assert row["retry_count"] == 1
    assert backend.submit_calls == 2  # one per attempt
    rows = await _progress_rows(postgres_pool, slurm_ticket)
    # Two attempt rows for step 0: attempt 0 failed, attempt 1 completed.
    by_attempt = {r.attempt: r for r in rows}
    assert by_attempt[0].state is StepProgressState.FAILED
    assert by_attempt[0].failure_kind == "node_fail"
    assert by_attempt[1].state is StepProgressState.COMPLETED


async def test_local_step_records_compute_target_local(
    postgres_pool, pending_work_ticket, library_spy, tmp_path
):
    """A step run on the synchronous local backend is recorded with
    compute_target=local (corrected from the optimistic slurm write-ahead),
    and an in-process action: entry is recorded as control_plane."""
    workspace_root = tmp_path / "ws"
    work_ticket_idx = pending_work_ticket["work_ticket_idx"]
    backend = FakeBackendClient()
    _populate_step_outputs(backend, workspace_root / str(work_ticket_idx))

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    rows = await _progress_rows(postgres_pool, work_ticket_idx)
    by_name = {r.step_name: r for r in rows}
    # `hash` / `load` are container steps → local backend here.
    assert by_name["hash"].compute_target is ComputeTarget.LOCAL
    assert by_name["hash"].slurm_job_id is None
    assert by_name["hash"].job_name is None
    # `mint-features` / `write-membership` / `register-files` are action: entries.
    assert by_name["mint-features"].compute_target is ComputeTarget.CONTROL_PLANE
    assert by_name["write-membership"].compute_target is ComputeTarget.CONTROL_PLANE
    # Every recorded entry completed.
    assert all(r.state is StepProgressState.COMPLETED for r in rows)


# =============================================================================
# Restart recovery (resume = re-attach, never blanket-fail)
# =============================================================================
#
# On CP startup, reconcile_inflight_tickets re-drives each non-terminal ticket
# through run_workflow(resume_from=...): completed entries fast-forward (outputs
# rebuilt from the shared workspace, not re-run), and the first incomplete
# entry resumes — re-attaching to a live SLURM job by its persisted id,
# finalizing one that succeeded while the CP was down, or deciding a purged job
# from its on-disk manifest, or from its stderr when there is none. A CO outage
# during reconcile never fails the ticket. These drive a resume of run_workflow
# directly (reconcile's selection is covered in tests/routes/test_work_ticket.py).


async def _mark_processing(pool, work_ticket_idx):
    await pool.execute(
        "UPDATE qiita.work_ticket SET state = 'processing' WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )


async def _seed_submitted_step(pool, work_ticket_idx, *, step_name, slurm_job_id, step_index=0):
    """Write the progress rows for a step that was submitted (job id persisted)
    but not yet terminal — the in-flight shape a crash leaves behind."""
    await step_progress.record_submitting(
        pool,
        work_ticket_idx=work_ticket_idx,
        step_index=step_index,
        attempt=0,
        step_name=step_name,
        compute_target=ComputeTarget.SLURM,
        job_name=f"qiita-wt{work_ticket_idx}-{step_name}-a0",
    )
    await step_progress.record_submitted(
        pool,
        work_ticket_idx=work_ticket_idx,
        step_index=step_index,
        attempt=0,
        slurm_job_id=slurm_job_id,
    )


async def test_resume_reattaches_running_job_and_completes(postgres_pool, slurm_ticket, tmp_path):
    """A ticket that crashed with a SLURM job in flight (id persisted) resumes
    by adopting that job — no resubmit — and completes when it finishes."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=900)

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.RUNNING, StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 0  # adopted the persisted job
    rows = await step_progress.load_step_progress(postgres_pool, slurm_ticket)
    assert rows[0].slurm_job_id == 900
    assert rows[0].state is StepProgressState.COMPLETED


async def test_resume_finalizes_job_that_succeeded_during_outage(
    postgres_pool, slurm_ticket, tmp_path
):
    """The job finished while the CP was down: the first poll on resume reports
    COMPLETED, result is fetched, the ticket finalizes."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=901)

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 0
    assert backend.result_calls == 1


async def test_resume_purged_job_with_valid_output_completes(postgres_pool, slurm_ticket, tmp_path):
    """The job aged out of slurmrestd (status read raises JOB_PURGED), but its
    output manifest is on disk — the filesystem tiebreaker decides COMPLETED
    via result_step."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=902)

    purged = BackendFailure(
        kind=FailureKind.JOB_PURGED,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="slurmrestd 404 (job purged)",
    )
    backend = FakeSlurmBackendClient(
        status_script=[purged],
        result_script=[{"result": "result.parquet"}],  # valid manifest on disk
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.result_calls == 1  # tiebreaker consulted the filesystem
    assert backend.result_statuses[0].raw_state == PURGED_RAW_STATE


async def test_resume_purged_job_without_output_fails(postgres_pool, slurm_ticket, tmp_path):
    """A permanent BackendFailure from result_step after a purged status read
    fails the resumed ticket permanently. The fake backend is scripted to raise
    CONTRACT_VIOLATION; stderr classification is covered in the orchestrator."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=903)

    purged = BackendFailure(
        kind=FailureKind.JOB_PURGED,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="slurmrestd 404 (job purged)",
    )
    contract = BackendFailure(
        kind=FailureKind.CONTRACT_VIOLATION,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="output manifest missing on shared scratch",
    )
    backend = FakeSlurmBackendClient(status_script=[purged], result_script=[contract])
    with pytest.raises(BackendFailure):
        await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "failed"
    assert row["failure_type"] == "permanent"


async def test_resume_unreadable_status_other_than_not_found_is_not_marked_purged(
    postgres_pool, slurm_ticket, tmp_path
):
    """A permanent status-read failure that is not a not-found (e.g. a 403) is
    not marked PURGED, so result_step never reads stderr to retry a live job."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=904)

    unreadable = BackendFailure(
        kind=FailureKind.UNKNOWN_PERMANENT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="slurmrestd 403",
    )
    backend = FakeSlurmBackendClient(
        status_script=[unreadable], result_script=[{"result": "result.parquet"}]
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    assert backend.result_statuses[0].raw_state is None


async def _seed_failed_then_escalated_step(
    pool, work_ticket_idx, *, step_name, dead_job_id, live_job_id, step_index=0
):
    """Seed the shape an OOM escalation leaves behind: attempt 0 terminal
    (`failed`, OOM-killed) and attempt 1 live (`submitted`) with its own job id.

    Unreachable before the action ceiling was raised above the step baseline —
    an OOM-killed step used to fail permanently at attempt 0, so no step ever
    had a second attempt."""
    for attempt, job_id in ((0, dead_job_id), (1, live_job_id)):
        await step_progress.record_submitting(
            pool,
            work_ticket_idx=work_ticket_idx,
            step_index=step_index,
            attempt=attempt,
            step_name=step_name,
            compute_target=ComputeTarget.SLURM,
            job_name=f"qiita-wt{work_ticket_idx}-{step_name}-a{attempt}",
        )
        await step_progress.record_submitted(
            pool,
            work_ticket_idx=work_ticket_idx,
            step_index=step_index,
            attempt=attempt,
            slurm_job_id=job_id,
        )
    await step_progress.record_failed(
        pool,
        work_ticket_idx=work_ticket_idx,
        step_index=step_index,
        attempt=0,
        failure_kind=FailureKind.OOM_KILLED.value,
        failure_reason="OUT_OF_MEMORY (simulated)",
    )


async def test_resume_skips_terminal_attempt_and_adopts_the_live_one(
    postgres_pool, slurm_ticket, tmp_path
):
    """Restart recovery must resume at the LIVE attempt, not a dead one.

    Regression test for the incident: `assemble` OOM-killed at attempt 0, the
    runner escalated and submitted attempt 1, and a control-plane restart then
    re-entered at attempt 0 (the per-invocation counter starts there). Its
    `failed` row read as "owned", so the runner re-attached to the ENDED job;
    slurmrestd had purged it, the poll loop's filesystem tiebreaker synthesized
    COMPLETED, and result_step verified attempt-0's workspace — which has no
    manifest precisely because that attempt failed. The ticket died with a
    CONTRACT_VIOLATION while its live attempt-1 job sat queued, never adopted.

    Pins the outcome by the job id and workspace the runner actually touched:
    against the pre-fix code these assert attempt 0's job and dir."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_failed_then_escalated_step(
        postgres_pool, slurm_ticket, step_name="compute", dead_job_id=903, live_job_id=904
    )

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    # Adopted, not resubmitted — the escalated job is the one already paid for.
    assert backend.submit_calls == 0
    # ...and it is attempt 1's job, not the dead attempt 0's.
    assert [h.slurm_job_id for h in backend.status_handles] == [904]
    # The workspace verified is attempt-1's; verifying attempt-0's is the bug.
    assert backend.result_handles[0].output_path.endswith("attempt-1/output")


async def test_resume_with_terminal_attempt_and_spent_budget_fails_retries_exhausted(
    postgres_pool, slurm_ticket, tmp_path
):
    """A restart that finds only a dead attempt and no retry budget left must not
    buy a fresh submit; it fails permanent with the RETRIES_EXHAUSTED prefix."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=905)
    await step_progress.record_failed(
        postgres_pool,
        work_ticket_idx=slurm_ticket,
        step_index=0,
        attempt=0,
        failure_kind=FailureKind.NODE_FAIL.value,
        failure_reason="NODE_FAIL (simulated)",
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET retry_count = max_retries WHERE work_ticket_idx = $1",
        slurm_ticket,
    )

    backend = FakeSlurmBackendClient(status_script=[], result_script=[])
    with pytest.raises(BackendFailure) as exc:
        await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    assert exc.value.kind is FailureKind.RETRIES_EXHAUSTED
    assert backend.submit_calls == 0
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_reason FROM qiita.work_ticket"
        " WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "failed"
    assert row["failure_type"] == "permanent"
    assert row["failure_reason"].startswith(f"{FailureKind.RETRIES_EXHAUSTED.value} (3/3)")


@pytest.mark.parametrize(
    ("failure_kind", "failure_reason", "orphan_dir", "completes"),
    [
        (FailureKind.DATA_PLANE_TRANSIENT, "busy", False, True),
        (FailureKind.DATA_PLANE_TRANSIENT, "busy", True, True),
        (FailureKind.DATA_PLANE_TRANSIENT, "native job: Flight returned unavailable", False, False),
        (FailureKind.NODE_FAIL, "NODE_FAIL (simulated)", False, False),
    ],
    ids=["busy-refusal", "busy-refusal-then-orphan-dir", "other-data-plane-failure", "node-fail"],
)
async def test_resume_after_a_busy_refusal_submits_although_the_budget_is_spent(
    postgres_pool, slurm_ticket, tmp_path, failure_kind, failure_reason, orphan_dir, completes
):
    """A busy refusal never spent a retry, so a restart that finds the step's newest
    attempt busy-refused submits a fresh one even with `retry_count == max_retries`,
    also when a later attempt left only a directory (a crash before its submit was
    recorded). Any other terminal attempt keeps the budget guard."""
    from qiita_common.workspace import step_attempt_dir, ticket_workspace

    from qiita_control_plane.testing.flight import REAL_BUSY_REFUSAL

    if orphan_dir:
        step_attempt_dir(ticket_workspace(tmp_path / "ws", slurm_ticket), "compute", 1).mkdir(
            parents=True
        )

    if failure_reason == "busy":
        failure_reason = f"native job 'x': {REAL_BUSY_REFUSAL}"
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=906)
    await step_progress.record_failed(
        postgres_pool,
        work_ticket_idx=slurm_ticket,
        step_index=0,
        attempt=0,
        failure_kind=failure_kind.value,
        failure_reason=failure_reason,
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET retry_count = max_retries WHERE work_ticket_idx = $1",
        slurm_ticket,
    )

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    if completes:
        await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)
    else:
        with pytest.raises(BackendFailure) as exc:
            await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)
        assert exc.value.kind is FailureKind.RETRIES_EXHAUSTED

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == (WorkTicketState.COMPLETED.value if completes else WorkTicketState.FAILED.value)
    assert backend.submit_calls == (1 if completes else 0)


@pytest.mark.parametrize("retry_count", [0, None], ids=["control", "budget-spent"])
async def test_resume_adopts_the_live_attempt_even_when_the_retry_budget_is_spent(
    postgres_pool, slurm_ticket, tmp_path, retry_count
):
    """The budget gates a fresh submit; a live attempt that was already submitted is adopted."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_failed_then_escalated_step(
        postgres_pool, slurm_ticket, step_name="compute", dead_job_id=903, live_job_id=904
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET retry_count = COALESCE($2, max_retries)"
        " WHERE work_ticket_idx = $1",
        slurm_ticket,
        retry_count,
    )

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 0
    assert [h.slurm_job_id for h in backend.status_handles] == [904]


async def test_resume_never_started_runs_from_scratch(postgres_pool, slurm_ticket, tmp_path):
    """A ticket orphaned right after PENDING → PROCESSING with no progress rows
    runs from step 0 — resume degrades to a normal dispatch."""
    await _mark_processing(postgres_pool, slurm_ticket)  # no progress rows seeded

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 1  # fresh submit, nothing to adopt


async def _seed_submitting_no_id(pool, work_ticket_idx, *, step_name, step_index=0):
    """Write only the write-ahead 'submitting' row (no job id) — the exact
    shape the duplicate-job gap leaves behind: a prior process recorded intent
    (and the deterministic job_name) but crashed before persisting the id."""
    await step_progress.record_submitting(
        pool,
        work_ticket_idx=work_ticket_idx,
        step_index=step_index,
        attempt=0,
        step_name=step_name,
        compute_target=ComputeTarget.SLURM,
        job_name=f"qiita-wt{work_ticket_idx}-{step_name}-a0",
    )


async def test_resume_adopts_orphan_job_by_name(postgres_pool, slurm_ticket, tmp_path):
    """The write-ahead gap closer: a 'submitting' row with no persisted id but
    a recorded job_name resumes by finding the orphaned SLURM job by name and
    adopting it — NOT re-submitting a duplicate. The adopted id is persisted
    and the ticket completes."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitting_no_id(postgres_pool, slurm_ticket, step_name="compute")

    job_name = f"qiita-wt{slurm_ticket}-compute-a0"
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.RUNNING, StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
        found_jobs=[
            FoundJobWire(
                slurm_job_id=950,
                job_name=job_name,
                status=StepStatusWire(status=StepStatus.RUNNING, raw_state="RUNNING"),
            )
        ],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    # Adopted by name — no duplicate submit; the lookup keyed on the recorded name.
    assert backend.submit_calls == 0
    assert backend.find_by_name_calls == [job_name]
    rows = await step_progress.load_step_progress(postgres_pool, slurm_ticket)
    assert rows[0].slurm_job_id == 950  # the adopted orphan's id, now persisted
    assert rows[0].state is StepProgressState.COMPLETED


async def test_resume_submits_when_orphan_not_found(postgres_pool, slurm_ticket, tmp_path):
    """If slurmrestd has no job under the name (the submit never reached SLURM,
    or the job was purged), the find-by-name lookup is empty and the runner
    falls through to a fresh submit — exactly once."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitting_no_id(postgres_pool, slurm_ticket, step_name="compute")

    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
        found_jobs=[],  # no orphan to adopt
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.find_by_name_calls == [f"qiita-wt{slurm_ticket}-compute-a0"]
    assert backend.submit_calls == 1  # nothing to adopt → fresh submit


async def test_fresh_dispatch_does_not_look_up_by_name(postgres_pool, slurm_ticket, tmp_path):
    """A fresh (non-resume) dispatch wrote its own 'submitting' row this
    process, so there is no orphan to find — the (cluster-wide) find-by-name
    lookup is skipped entirely and the step submits normally."""
    backend = FakeSlurmBackendClient(
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
        found_jobs=[
            FoundJobWire(  # would be adopted if the lookup ran — it must not
                slurm_job_id=999,
                job_name=f"qiita-wt{slurm_ticket}-compute-a0",
                status=StepStatusWire(status=StepStatus.RUNNING, raw_state="RUNNING"),
            )
        ],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")  # resume=False

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
    )
    assert state == "completed"
    assert backend.find_by_name_calls == []  # never looked up on a fresh dispatch
    assert backend.submit_calls == 1
    rows = await step_progress.load_step_progress(postgres_pool, slurm_ticket)
    assert rows[0].slurm_job_id == 4242  # the fresh submit's id, not the orphan's 999


async def test_resume_co_unreachable_does_not_fail_ticket(postgres_pool, slurm_ticket, tmp_path):
    """A CO outage during reconcile keeps the resumed poll loop retrying and
    completes when the orchestrator returns — the ticket is never failed."""
    await _mark_processing(postgres_pool, slurm_ticket)
    await _seed_submitted_step(postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=904)

    unreachable = BackendFailure(
        kind=FailureKind.ORCHESTRATOR_UNREACHABLE,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name="compute",
        reason="co down (simulated reconcile)",
    )
    backend = FakeSlurmBackendClient(
        status_script=[unreachable] * 4 + [StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "completed"
    assert row["failure_type"] is None


# --- infra-retry escapability, backoff, visibility -------------------


def test_infra_backoff_delay_is_capped_exponential():
    """The in-place infra-retry backoff grows geometrically from the base
    interval and is clamped at the cap — and base=0 (the test cadence)
    stays 0 so suites never sleep."""
    from qiita_control_plane.runner import _infra_backoff_delay

    assert _infra_backoff_delay(0, base=1.0, cap=60.0) == 1.0
    assert _infra_backoff_delay(1, base=1.0, cap=60.0) == 2.0
    assert _infra_backoff_delay(2, base=1.0, cap=60.0) == 4.0
    # Geometric growth is clamped at the cap, never unbounded.
    assert _infra_backoff_delay(20, base=1.0, cap=60.0) == 60.0
    # base=0 (tests pass poll_interval_seconds=0) → never sleeps.
    assert _infra_backoff_delay(5, base=0.0, cap=60.0) == 0.0
    # A very long outage (huge n) must still yield a real, sleepable number —
    # the exponent clamp prevents 2**n -> inf and 0.0*inf -> nan (which would
    # crash asyncio.sleep). Holds for a real base and the base=0 test cadence.
    assert _infra_backoff_delay(5000, base=1.0, cap=60.0) == 60.0
    assert _infra_backoff_delay(5000, base=0.0, cap=60.0) == 0.0


async def test_infra_retry_bails_when_ticket_force_failed(postgres_pool, slurm_ticket, tmp_path):
    """An operator `force-fail` (a direct-DB FAILED transition) must stop the
    runner's in-place infra-unreachable retry loop, which otherwise spins
    forever. The runner re-checks the ticket's DB state each iteration
    and bails when it has gone terminal — WITHOUT clobbering the operator's
    failure surface."""
    from qiita_common.backend_failure import BackendFailure, FailureKind
    from qiita_common.models import WorkTicketFailureStage

    class _ForceFailMidSubmit:
        """submit_step simulates the force-fail landing while the runner is
        mid-outage: flip the ticket terminal, then raise the unreachable
        failure the runner would otherwise retry forever."""

        def __init__(self, pool, idx):
            self._pool = pool
            self._idx = idx
            self.submit_calls = 0

        async def submit_step(self, *, step_name, **kwargs):
            self.submit_calls += 1
            await self._pool.execute(
                "UPDATE qiita.work_ticket"
                " SET state = $3, failure_type = $4,"
                "     failure_stage = $5, failure_reason = $2"
                " WHERE work_ticket_idx = $1",
                self._idx,
                "operator force-fail",
                WorkTicketState.FAILED.value,
                FailureType.PERMANENT.value,
                WorkTicketFailureStage.SUBMISSION.value,
            )
            raise BackendFailure(
                kind=FailureKind.ORCHESTRATOR_UNREACHABLE,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason="co down (simulated outage)",
            )

    backend = _ForceFailMidSubmit(postgres_pool, slurm_ticket)
    # Must RETURN (bail), not hang in the retry loop or raise. The wait_for
    # bound turns a regression (the pre-fix unbounded loop) into a fast test
    # failure instead of a hung suite — poll_interval_seconds=0 yields at the
    # backoff sleep, so the cancellation lands.
    import asyncio

    await asyncio.wait_for(_run(slurm_ticket, postgres_pool, backend, tmp_path / "ws"), timeout=10)

    # Bailed on the first post-force-fail iteration — did not spin.
    assert backend.submit_calls == 1
    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    # The operator's failure surface is preserved, not overwritten.
    assert row["state"] == "failed"
    assert row["failure_reason"] == "operator force-fail"


async def test_infra_retry_surfaces_then_clears_transient_reason(
    postgres_pool, slurm_ticket, tmp_path
):
    """While the runner retries an unreachable orchestrator in place, it
    surfaces *why* on the ticket (transient_reason / transient_since) so the
    status route doesn't show a silently-wedged ticket; once it makes
    progress the marker is cleared."""

    class _CapturingBackend(FakeSlurmBackendClient):
        """Captures the ticket's transient marker on the submit that finally
        succeeds — i.e. after the unreachable retries set it."""

        def __init__(self, *, pool, idx, **kw):
            super().__init__(**kw)
            self._pool = pool
            self._idx = idx
            self.seen_transient: str | None = None
            self.seen_since = None

        async def submit_step(self, **kw):
            if self.submit_calls >= self._submit_unreachable_times:
                row = await self._pool.fetchrow(
                    "SELECT transient_reason, transient_since"
                    " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                    self._idx,
                )
                self.seen_transient = row["transient_reason"]
                self.seen_since = row["transient_since"]
            return await super().submit_step(**kw)

    backend = _CapturingBackend(
        pool=postgres_pool,
        idx=slurm_ticket,
        submit_unreachable_times=2,
        status_script=[StepStatus.COMPLETED],
        result_script=[{"result": "result.parquet"}],
    )
    await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws")

    # The retries surfaced the reason + a since-timestamp before recovery.
    assert backend.seen_transient is not None
    assert "orchestrator_unreachable" in backend.seen_transient
    assert backend.seen_since is not None
    # Recovery (and completion) cleared the marker — not left stale.
    row = await postgres_pool.fetchrow(
        "SELECT state, transient_reason, transient_since"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        slurm_ticket,
    )
    assert row["state"] == "completed"
    assert row["transient_reason"] is None
    assert row["transient_since"] is None


# --- multi-step resume: bound rebuild + action fast-forward -----------------


_MULTI_STEP_WORKFLOW = [
    {
        "kind": "step",
        "name": "compute",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/hash.sh",
        "inputs": ["fasta_path"],
        "outputs": ["manifest"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "mint-features",
        "inputs": ["manifest"],
        "outputs": ["feature_map"],
    },
    {
        "kind": "step",
        "name": "finish",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "inputs": ["feature_map"],
        "outputs": ["result"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


@pytest.fixture
async def multi_step_ticket(postgres_pool, reference_idx, tmp_path):
    action_id = "slurm-multi-step"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "          $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        ["feature:mint", "reference:write"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_MULTI_STEP_WORKFLOW),
    )
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    yield idx
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
    )


async def test_resume_multi_step_rebuilds_bound_and_skips_completed_action(
    postgres_pool, multi_step_ticket, library_spy, tmp_path
):
    """Resume of a 3-entry workflow where step 0 (compute) and the action
    (mint-features) already completed: both are fast-forwarded (the action is
    NOT re-run — not idempotent), their outputs are rebuilt into `bound`, and
    the final step runs with the rebuilt feature_map input."""
    await _mark_processing(postgres_pool, multi_step_ticket)
    # Step 0: completed SLURM step.
    await _seed_submitted_step(
        postgres_pool, multi_step_ticket, step_name="compute", slurm_job_id=950, step_index=0
    )
    await step_progress.record_running(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=0, attempt=0
    )
    await step_progress.record_completed(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=0, attempt=0
    )
    # Step 1: completed in-process action.
    await step_progress.record_submitting(
        postgres_pool,
        work_ticket_idx=multi_step_ticket,
        step_index=1,
        attempt=0,
        step_name="mint-features",
        compute_target=ComputeTarget.CONTROL_PLANE,
    )
    await step_progress.record_completed(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=1, attempt=0
    )

    backend = FakeSlurmBackendClient(
        # result_script[0] = compute's reconstruct (fast-forward via result_step);
        # result_script[1] = finish's fresh result. status_script drives only
        # the fresh `finish` poll (the reconstruct doesn't poll).
        status_script=[StepStatus.COMPLETED],
        result_script=[{"manifest": "manifest.parquet"}, {"result": "result.parquet"}],
    )
    await _run(multi_step_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", multi_step_ticket
    )
    assert state == "completed"
    # mint-features was fast-forwarded, NOT re-run.
    assert [c[0] for c in library_spy.calls] == []
    # Only the final step submitted fresh; compute was reconstructed, not resubmitted.
    assert backend.submit_calls == 1
    # The reconstruct is marked as a re-read, so the orchestrator checks the
    # declared outputs rather than files a later step may have moved; the fresh
    # step's result is not.
    assert [s.recovered for s in backend.result_statuses] == [True, False]
    # All three entries end completed in the progress table.
    rows = await step_progress.load_step_progress(postgres_pool, multi_step_ticket)
    by_index = {r.step_index: r for r in rows}
    assert by_index[0].state is StepProgressState.COMPLETED
    assert by_index[1].state is StepProgressState.COMPLETED
    assert by_index[2].state is StepProgressState.COMPLETED


async def test_resume_runs_an_entry_appended_after_the_recorded_ones(
    postgres_pool, multi_step_ticket, library_spy, tmp_path
):
    """Rows recorded under the 3-entry list resume into a list with a fourth entry
    appended: no StepProgressMismatch, the recorded entries are fast-forwarded and
    only the appended one runs."""
    await _mark_processing(postgres_pool, multi_step_ticket)
    for index, name in ((0, "compute"), (2, "finish")):
        await _seed_submitted_step(
            postgres_pool,
            multi_step_ticket,
            step_name=name,
            slurm_job_id=952 + index,
            step_index=index,
        )
        await step_progress.record_running(
            postgres_pool, work_ticket_idx=multi_step_ticket, step_index=index, attempt=0
        )
    await step_progress.record_submitting(
        postgres_pool,
        work_ticket_idx=multi_step_ticket,
        step_index=1,
        attempt=0,
        step_name="mint-features",
        compute_target=ComputeTarget.CONTROL_PLANE,
    )
    for index in (0, 1, 2):
        await step_progress.record_completed(
            postgres_pool, work_ticket_idx=multi_step_ticket, step_index=index, attempt=0
        )
    appended = {
        "kind": "action",
        "name": "write-membership",
        "inputs": ["manifest", "feature_map"],
        "outputs": [],
    }
    await postgres_pool.execute(
        "UPDATE qiita.action SET steps = $1::jsonb WHERE (action_id, version) ="
        " (SELECT action_id, action_version FROM qiita.work_ticket WHERE work_ticket_idx = $2)",
        json.dumps([*_MULTI_STEP_WORKFLOW, appended]),
        multi_step_ticket,
    )

    backend = FakeSlurmBackendClient(
        status_script=[],
        result_script=[{"manifest": "manifest.parquet"}, {"result": "result.parquet"}],
    )
    await _run(multi_step_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", multi_step_ticket
    )
    assert state == "completed"
    assert backend.submit_calls == 0
    assert [c[0] for c in library_spy.calls] == ["write-membership"]
    rows = await step_progress.load_step_progress(postgres_pool, multi_step_ticket)
    assert {r.step_index: r.state for r in rows} == dict.fromkeys(
        range(4), StepProgressState.COMPLETED
    )


async def test_resume_fails_a_ticket_whose_completed_entry_moved(
    postgres_pool, multi_step_ticket, library_spy, tmp_path
):
    """Rows written under an earlier steps list, where mint-features sat at
    index 2 (a since-removed entry at index 1 never wrote a row), resume against
    the current list where index 2 is `finish`. The row names an entry the list
    no longer has at that position, so the ticket fails at submission rather
    than skipping `finish` as done."""
    await _mark_processing(postgres_pool, multi_step_ticket)
    await _seed_submitted_step(
        postgres_pool, multi_step_ticket, step_name="compute", slurm_job_id=951, step_index=0
    )
    await step_progress.record_running(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=0, attempt=0
    )
    await step_progress.record_completed(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=0, attempt=0
    )
    await step_progress.record_submitting(
        postgres_pool,
        work_ticket_idx=multi_step_ticket,
        step_index=2,
        attempt=0,
        step_name="mint-features",
        compute_target=ComputeTarget.CONTROL_PLANE,
    )
    await step_progress.record_completed(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=2, attempt=0
    )

    backend = FakeSlurmBackendClient(status_script=[], result_script=[])
    with pytest.raises(BackendFailure):
        await _run(multi_step_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_stage, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        multi_step_ticket,
    )
    assert row["state"] == "failed"
    assert row["failure_type"] == "permanent"
    assert row["failure_stage"] == "submission"
    assert "'mint-features' at step 2" in row["failure_reason"]
    assert "submit a new ticket instead" in row["failure_reason"]
    assert backend.submit_calls == 0
    assert library_spy.calls == []


async def test_resume_fails_a_ticket_whose_rows_name_a_removed_entry(
    postgres_pool, multi_step_ticket, library_spy, tmp_path
):
    """A completed row for an entry the current steps list no longer has fails
    the ticket permanently, at submission, before any entry runs."""
    await _mark_processing(postgres_pool, multi_step_ticket)
    await step_progress.record_submitting(
        postgres_pool,
        work_ticket_idx=multi_step_ticket,
        step_index=0,
        attempt=0,
        step_name="dropped-entry",
        compute_target=ComputeTarget.CONTROL_PLANE,
    )
    await step_progress.record_completed(
        postgres_pool, work_ticket_idx=multi_step_ticket, step_index=0, attempt=0
    )

    backend = FakeSlurmBackendClient(status_script=[], result_script=[])
    with pytest.raises(BackendFailure):
        await _run(multi_step_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_type, failure_stage, failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        multi_step_ticket,
    )
    assert row["state"] == "failed"
    assert row["failure_type"] == "permanent"
    assert row["failure_stage"] == "submission"
    assert row["failure_step_name"] is None
    assert "'dropped-entry' at step 0" in row["failure_reason"]
    assert backend.submit_calls == 0
    assert library_spy.calls == []


_TARGET_STATUS_WORKFLOW = [
    {
        "kind": "step",
        "name": "s0",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/hash.sh",
        "target_status": "hashing",
        "inputs": ["fasta_path"],
        "outputs": ["manifest"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "s1",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "target_status": "minting",
        "inputs": ["manifest"],
        "outputs": ["result"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


async def test_resume_with_target_status_does_not_re_patch_or_go_backward(
    postgres_pool, reference_idx, tmp_path
):
    """Resume of a workflow whose entries declare `target_status`: a crash
    after step 1's status PATCH fired (resource at 'minting') but before it
    completed must NOT re-issue that PATCH (redundant 'minting'→'minting') nor
    the already-completed step 0's PATCH (backward 'minting'→'hashing') — both
    raise IllegalStatusTransition and would wrongly fail a healthy ticket. The
    PATCH is keyed off the resource's actual status, so both are skipped."""
    action_id = "slurm-target-status"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "          $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_TARGET_STATUS_WORKFLOW),
    )
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb, 'processing'::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    try:
        # The crash left the reference at 'minting' (step 1's PATCH fired) with
        # step 0 completed and step 1 in flight (job id persisted).
        await postgres_pool.execute(
            "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
            reference_idx,
            ReferenceStatus.MINTING.value,
        )
        await _seed_submitted_step(
            postgres_pool, idx, step_name="s0", slurm_job_id=960, step_index=0
        )
        await step_progress.record_completed(
            postgres_pool, work_ticket_idx=idx, step_index=0, attempt=0
        )
        await _seed_submitted_step(
            postgres_pool, idx, step_name="s1", slurm_job_id=961, step_index=1
        )

        backend = FakeSlurmBackendClient(
            status_script=[StepStatus.COMPLETED],  # s1 re-attach → completed
            result_script=[{"manifest": "manifest.parquet"}, {"result": "result.parquet"}],
        )
        # No success_status on the action → finalize issues no reference PATCH,
        # isolating the in-loop resume PATCH behavior under test.
        await _run(idx, postgres_pool, backend, tmp_path / "ws", resume=True)

        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
        )
        assert state == "completed"
        assert backend.submit_calls == 0  # s1 adopted, s0 reconstructed
    finally:
        await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
        )


_REDRIVE_REWALK_WORKFLOW = [
    {
        "kind": "step",
        "name": "s0",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/hash.sh",
        "target_status": "hashing",
        "inputs": ["fasta_path"],
        "outputs": ["manifest"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "s1",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "target_status": "minting",
        "inputs": ["manifest"],
        "outputs": ["feature_map"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "s2",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "target_status": "loading",
        "inputs": ["feature_map"],
        "outputs": ["staged"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "s3",
        "step_type": "singleton",
        "container": REFERENCE_LOAD_CONTAINER,
        "entrypoint": "/opt/qiita/load.sh",
        "target_status": "indexing",
        "inputs": ["staged"],
        "outputs": ["result"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


async def test_redrive_rewalks_status_fsm_for_completed_steps(
    postgres_pool, reference_idx, tmp_path
):
    """A `/run` redrive of a FAILED multi-transition reference workflow resets
    the reference to `pending` (its only legal exit from `failed`) while keeping
    the completed step rows. The runner must RE-WALK the FSM as it fast-forwards
    those completed steps — `pending → hashing` (s0), `hashing → minting` (s1),
    `minting → loading` (s2) — so the first re-run step (s3) can legally advance
    `loading → indexing`. Without the re-walk the reference is stuck at `pending`
    and s3's `pending → indexing` raises IllegalStatusTransition, dead-ending the
    redrive (the bug). The re-run step targets `indexing` because it is
    unreachable from `pending`; `loading` is not (a derived reference enters it
    directly). s0-s2 are fast-forwarded (reconstructed, not resubmitted); only s3
    submits fresh."""
    action_id = "slurm-redrive-rewalk"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "          $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_REDRIVE_REWALK_WORKFLOW),
    )
    fasta = tmp_path / "input.fasta"
    fasta.write_text(">seq1\nACGT\n")
    # The redrive already reset the ticket to `pending` and the reference to
    # `pending`, keeping the completed step rows. Reproduce that exact shape.
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb, 'pending'::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps({"fasta_path": str(fasta)}),
    )
    try:
        await postgres_pool.execute(
            "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
            reference_idx,
            ReferenceStatus.PENDING.value,
        )
        await _seed_submitted_step(
            postgres_pool, idx, step_name="s0", slurm_job_id=970, step_index=0
        )
        await step_progress.record_completed(
            postgres_pool, work_ticket_idx=idx, step_index=0, attempt=0
        )
        await _seed_submitted_step(
            postgres_pool, idx, step_name="s1", slurm_job_id=971, step_index=1
        )
        await step_progress.record_completed(
            postgres_pool, work_ticket_idx=idx, step_index=1, attempt=0
        )
        await _seed_submitted_step(
            postgres_pool, idx, step_name="s2", slurm_job_id=972, step_index=2
        )
        await step_progress.record_completed(
            postgres_pool, work_ticket_idx=idx, step_index=2, attempt=0
        )

        backend = FakeSlurmBackendClient(
            status_script=[StepStatus.COMPLETED],  # s3's only poll
            # s0-s2 reconstruct (fast-forward via result_step), then s3's fresh result.
            result_script=[
                {"manifest": "manifest.parquet"},
                {"feature_map": "feature_map.parquet"},
                {"staged": "staged.parquet"},
                {"result": "result.parquet"},
            ],
        )
        await _run(idx, postgres_pool, backend, tmp_path / "ws", resume=False)

        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
        )
        assert state == "completed"
        # The FSM was re-walked through the completed steps and on into s3: the
        # reference ends at `indexing` (no success_status on this action), proving
        # `pending → hashing → minting → loading → indexing` all fired.
        ref_status = await postgres_pool.fetchval(
            "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
        )
        assert ref_status == ReferenceStatus.INDEXING
        assert backend.submit_calls == 1  # only s3 ran fresh; s0-s2 reconstructed
    finally:
        await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
        )


# =============================================================================
# Local (--local) by-path ingest — runner passthrough
# =============================================================================
#
# The local workflows (local-reference-add / local-host-reference-add) prepend a
# `stage_local_fasta` step that reads a raw `fasta_manifest_path` and produces
# `fasta_path`; companions (taxonomy / genome_map / ...) ride in action_context
# as raw absolute `*_path` strings rather than DoPut `*_upload_idx` handles. The
# whole point of the design is that the runner needs ZERO code change to support
# this: `_resolve_upload_handles` only touches `*_upload_idx` keys, so the raw
# `*_path` keys flow through `bound` untouched, and the existing output-threading
# (`bound.update(outputs)`) wires `stage_local_fasta.fasta_path` into the next
# step's `inputs:[fasta_path]`. These tests lock that passthrough.

_LOCAL_REFERENCE_ADD_STEPS = [
    {
        # The one new step: manifest path in, fasta_path out. Module step,
        # like the real YAML; the fake backend ignores container/module.
        "kind": "step",
        "name": "stage_local_fasta",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.stage_local_fasta",
        "inputs": ["fasta_manifest_path"],
        "outputs": ["fasta_path"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        # Unchanged from reference-add: consumes the staged fasta_path.
        "kind": "step",
        "name": "hash_sequences",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.hash_sequences",
        "target_status": "hashing",
        "inputs": ["fasta_path"],
        "outputs": ["manifest"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "mint-features",
        "target_status": "minting",
        "inputs": ["manifest"],
        "outputs": ["feature_map"],
    },
    {
        "kind": "action",
        "name": "write-membership",
        "inputs": ["manifest", "feature_map"],
        "outputs": [],
    },
    {
        # taxonomy_path is an optional_input — for the local path it comes from
        # action_context as a raw path, exactly like the remote path's resolved
        # taxonomy_path.
        "kind": "step",
        "name": "load",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.reference_load",
        "target_status": "loading",
        "inputs": ["manifest", "feature_map"],
        "optional_inputs": ["taxonomy_path"],
        "outputs": ["staging_dir"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "action",
        "name": "register-files",
        "inputs": ["staging_dir"],
        "outputs": [],
    },
]


@pytest.fixture
async def local_reference_add_action(postgres_pool):
    """A `local-reference-add` action row whose first step is stage_local_fasta."""
    action_id = "local-reference-add"
    version = f"runner-test-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, "
        "  context_schema, steps, "
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, "
        "  success_status, failure_status"
        ") VALUES ($1, $2, 'reference', $3::text[], $4::jsonb,"
        "  $5::jsonb, $6::jsonb, 1, 1, '1 minute', $7, $8)",
        action_id,
        version,
        ["feature:mint", "reference:write", "reference:register_files"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps({}),
        json.dumps(_LOCAL_REFERENCE_ADD_STEPS),
        "active",
        "failed",
    )
    yield action_id, version
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        action_id,
        version,
    )


@pytest.fixture
async def local_pending_work_ticket(
    postgres_pool, local_reference_add_action, reference_idx, tmp_path
):
    """A pending work_ticket whose action_context carries raw `*_path` keys
    (manifest + companions) instead of `*_upload_idx` handles."""
    action_id, version = local_reference_add_action
    manifest = tmp_path / "manifest.txt"
    fasta = tmp_path / "g1.fa"
    fasta.write_text(">g1\nACGT\n")
    manifest.write_text(f"{fasta}\n")
    taxonomy = tmp_path / "tax.parquet"
    taxonomy.write_text("taxonomy-bytes")
    genome_map = tmp_path / "gmap.parquet"
    genome_map.write_text("genome-map-bytes")

    action_context = {
        "fasta_manifest_path": str(manifest),
        "taxonomy_path": str(taxonomy),
        "genome_map_path": str(genome_map),
        "allow_genome_conflicts": True,
    }
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ($1, $2, 1, 'reference', $3, $4::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        reference_idx,
        json.dumps(action_context),
    )
    yield {
        "work_ticket_idx": idx,
        "reference_idx": reference_idx,
        "manifest_path": manifest,
        "taxonomy_path": taxonomy,
        "genome_map_path": genome_map,
        "action": (action_id, version),
    }
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)


def _populate_local_step_outputs(backend: FakeBackendClient, workspace: Path) -> None:
    """Configure the fake backend so stage_local_fasta/hash_sequences/load
    outputs land on disk and a staging Parquet exists for register-files."""
    backend.outputs_for["stage_local_fasta"] = {"fasta_path": workspace / "fasta.parquet"}
    backend.outputs_for["hash_sequences"] = {"manifest": workspace / "manifest.parquet"}
    backend.outputs_for["load"] = {"staging_dir": workspace / "staging"}
    staging = workspace / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    (staging / "reference_sequences.parquet").touch(exist_ok=True)


async def test_resolve_upload_handles_leaves_raw_paths_untouched(
    postgres_pool, upload_staging_root
):
    """`_resolve_upload_handles` only resolves `*_upload_idx` keys. An
    action_context of pure raw `*_path` keys (the local-ingest shape) resolves
    to nothing and consumes no uploads — so the keys flow through `bound`
    verbatim and no DB upload row is touched."""
    from qiita_control_plane.runner import _resolve_upload_handles

    resolved, to_consume = await _resolve_upload_handles(
        postgres_pool,
        action_context={
            "fasta_manifest_path": "/data/refs/manifest.txt",
            "taxonomy_path": "/data/refs/tax.parquet",
            "genome_map_path": "/data/refs/gmap.parquet",
        },
        originator_principal_idx=1,
        upload_staging_root=upload_staging_root,
    )
    assert resolved == {}
    assert to_consume == []


async def test_runner_local_passthrough_threads_paths(
    postgres_pool, local_pending_work_ticket, library_spy, tmp_path
):
    """End-to-end runner passthrough for the local workflow with ZERO runner
    code change:

      * raw `fasta_manifest_path` reaches stage_local_fasta as an input;
      * stage_local_fasta's `fasta_path` output threads into hash_sequences'
        `inputs:[fasta_path]`;
      * the raw `taxonomy_path` reaches the load step via optional_inputs;
      * the raw `genome_map_path` and `allow_genome_conflicts` reach mint-features
        via bound.get(...);
      * the ticket completes and the reference goes active.
    """
    workspace_root = tmp_path / "ws"
    wt = local_pending_work_ticket
    work_ticket_idx = wt["work_ticket_idx"]

    backend = FakeBackendClient()
    workspace = workspace_root / str(work_ticket_idx)
    _populate_local_step_outputs(backend, workspace)

    await _run(work_ticket_idx, postgres_pool, backend, workspace_root)

    # Ticket + reference terminal state.
    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
    )
    assert state == "completed"
    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1", wt["reference_idx"]
    )
    assert ref_status == "active"

    # Steps ran in declared order: the stager first, then the unchanged pipeline.
    assert [c[0] for c in backend.calls] == ["stage_local_fasta", "hash_sequences", "load"]

    by_step = {c[0]: c[1] for c in backend.calls}
    # stage_local_fasta received the RAW manifest path straight from action_context.
    assert by_step["stage_local_fasta"]["fasta_manifest_path"] == wt["manifest_path"]
    # hash_sequences received the stage step's fasta_path output (threaded via bound),
    # NOT anything from action_context.
    assert by_step["hash_sequences"]["fasta_path"] == workspace / "fasta.parquet"
    # The raw taxonomy_path reached the load step as an optional input.
    assert by_step["load"]["taxonomy_path"] == wt["taxonomy_path"]

    # mint-features picked up the raw genome_map_path from bound (4th tuple slot
    # in the library_spy record).
    mint_call = next(c for c in library_spy.calls if c[0] == "mint-features")
    assert mint_call[3] == wt["genome_map_path"]
    assert mint_call[4] is True

    # No upload rows were consumed — the local path mints/uploads nothing.
    assert [c[0] for c in library_spy.calls] == [
        "mint-features",
        "write-membership",
        "register-files",
    ]


async def test_dispatch_mint_features_rejects_unknown_inputs(postgres_pool, library_spy, tmp_path):
    """An `inputs:` list mint-features cannot resolve fails the entry rather than
    minting features out of whichever binding sat first."""
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    entry = WorkflowAction(
        kind="action", name="mint-features", inputs=["contig_manifest"], outputs=["feature_map"]
    )
    with pytest.raises(RuntimeError, match="mint-features expects inputs"):
        await _run_action_primitive(
            run_context(
                pool=postgres_pool,
                scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                work_ticket_idx=1,
                signing_key=b"\x00" * 32,
                data_plane_url="grpc://unused:50051",
            ),
            entry,
            {"contig_manifest": str(tmp_path / "m.parquet")},
            tmp_path / "ws",
        )
    assert library_spy.calls == []


# --- deliberate output shadowing (read-mask: lima_mask self-shadows partial_mask) ---
#
# The read-mask chain threads a `partial_mask` binding through syndna -> lima -> qc.
# `lima_mask` (when lima_enabled) both CONSUMES `partial_mask` (syndna's) and
# PRODUCES it, so its output overwrites the incoming binding (bound.update is
# last-writer-wins) and qc reads whichever ran latest; when lima is skipped,
# syndna's binding stands. This self-shadow is safe because _bind_step_inputs reads
# `bound` BEFORE bound.update(outputs).
#
# The shape below exercises that mechanism generically, without read-mask's reads /
# adapters / rype machinery: `first` always runs, `second` is `when:`-gated and both
# reads and overwrites the binding, `consumer` reads whichever value stands. A
# regression in the read/update ordering would otherwise miscount silently.

_SHADOW_STEPS = [
    {
        "kind": "step",
        "name": "first",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_rype_index",
        "inputs": [],
        "outputs": ["shared_out"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "second",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_minimap2_index",
        # Reads the binding it also writes — the self-shadow lima_mask relies on.
        "inputs": ["shared_out"],
        "when": "second_enabled",
        "outputs": ["shared_out"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {
        "kind": "step",
        "name": "consumer",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.build_rype_index",
        "inputs": ["shared_out"],
        "outputs": [],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
]


async def _make_shadow_ticket(pool, reference_idx, action_context: dict) -> tuple[int, str]:
    version = f"shadow-{uuid.uuid4()}"
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ('host-reference-add', $1, 'reference', $2::text[], $3::jsonb,"
        "  '{}'::jsonb, $4::jsonb, 4, 32, '1 hour', NULL, 'failed')",
        version,
        ["reference:write"],
        json.dumps({"service": False, "human_roles": ["wet_lab_admin"]}),
        json.dumps(_SHADOW_STEPS),
    )
    wt_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context"
        ") VALUES ('host-reference-add', $1, 1, 'reference', $2, $3::jsonb)"
        " RETURNING work_ticket_idx",
        version,
        reference_idx,
        json.dumps(action_context),
    )
    return wt_idx, version


async def _run_shadow(postgres_pool, reference_idx, tmp_path, *, second_enabled: bool):
    backend = FakeBackendClient()
    first_out = tmp_path / "first" / "out.parquet"
    second_out = tmp_path / "second" / "out.parquet"
    for p in (first_out, second_out):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    backend.outputs_for["first"] = {"shared_out": first_out}
    backend.outputs_for["second"] = {"shared_out": second_out}

    wt_idx, version = await _make_shadow_ticket(
        postgres_pool, reference_idx, {"second_enabled": second_enabled}
    )
    try:
        await _run(wt_idx, postgres_pool, backend, tmp_path)
        by_name = {name: inputs for name, inputs, *_ in backend.calls}
        return [name for name, *_ in backend.calls], by_name, first_out, second_out
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'host-reference-add' AND version = $1",
            version,
        )


async def test_gated_step_shadows_the_earlier_steps_output_binding(
    postgres_pool, reference_idx, tmp_path
):
    """Gate ON: the consumer sees the SECOND step's output, not the first's. This
    is what makes register-files persist syndna's extended mask rather than
    host_filter's pre-syndna one."""
    calls, by_name, first_out, second_out = await _run_shadow(
        postgres_pool, reference_idx, tmp_path, second_enabled=True
    )
    assert calls == ["first", "second", "consumer"]
    # The self-shadow: `second` reads the binding it also writes, and reads the
    # value bound BEFORE its own outputs land.
    assert by_name["second"]["shared_out"] == first_out
    assert by_name["consumer"]["shared_out"] == second_out


async def test_skipped_gated_step_leaves_the_earlier_binding_standing(
    postgres_pool, reference_idx, tmp_path
):
    """Gate OFF: the consumer sees the FIRST step's output. Distinct output names
    would break exactly this case — the consumer takes one input binding."""
    calls, by_name, first_out, _second_out = await _run_shadow(
        postgres_pool, reference_idx, tmp_path, second_enabled=False
    )
    assert calls == ["first", "consumer"]
    assert by_name["consumer"]["shared_out"] == first_out


# =============================================================================
# Consumed-mask traceability: a workflow that ASSEMBLES a mask's pass-set
# =============================================================================


_ASSEMBLE_STEPS = [
    {
        "kind": "step",
        "name": "assemble",
        "step_type": "singleton",
        "container": REFERENCE_HASH_CONTAINER,
        "entrypoint": "/opt/qiita/assemble.sh",
        "inputs": ["masked_reads_fastq"],
        "outputs": ["contigs"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
]

# What the qiita.assembly_sample gate needs on top of consuming masked reads: a step
# threading `processing_idx` (so the runner mints the run identity the gate row is
# keyed on) and the terminal `finalize-assembly-sample` action.
_ASSEMBLY_GATE_STEPS = [
    {
        "kind": "step",
        "name": "assembly_load",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.assembly_load",
        "params": {"processing_idx": "processing_idx"},
        "inputs": ["masked_reads_fastq"],
        "outputs": ["staging_dir"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    {"kind": "action", "name": "finalize-assembly-sample", "inputs": [], "outputs": []},
]


async def _seed_assembly_ticket(pool, *, prefix="mask-consume", steps=None, extra_context=None):
    """A prep_sample-scoped ticket for an action consuming `masked_reads_fastq` —
    the binding `_workflow_needs_staged_masked_reads` keys on, which is all the
    pre-loop path needs. `steps` defaults to a single container `assemble` entry;
    `extra_context` merges onto the `{mask_idx}` action_context. Returns the ids
    plus a teardown."""
    from qiita_control_plane.testing.db_seeds import (
        seed_biosample_with_sequenced_prep_sample,
        seed_user_principal,
    )

    principal_idx = await seed_user_principal(pool, prefix=prefix, suffix=uuid.uuid4().hex[:8])
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=principal_idx
    )
    mask_idx = await pool.fetchval(
        "INSERT INTO qiita.mask_definition"
        " (params_hash, filter_workflow, filter_version, params, created_by_idx)"
        " VALUES ($1, 'read-mask', '1.0.0', '{}'::jsonb, $2) RETURNING mask_idx",
        uuid.uuid4().bytes + uuid.uuid4().bytes,  # 32-byte params_hash
        principal_idx,
    )
    action_id = LONG_READ_ASSEMBLY_ACTION_ID
    version = f"runner-test-{uuid.uuid4()}"
    steps = _ASSEMBLE_STEPS if steps is None else steps
    await pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience,"
        "  context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, 'prep_sample', $3::text[], $4::jsonb,"
        "  $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
        action_id,
        version,
        [],
        json.dumps({"service": False, "human_roles": ["user"]}),
        json.dumps({}),
        json.dumps(steps),
    )
    work_ticket_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, prep_sample_idx, action_context"
        ") VALUES ($1, $2, $3, 'prep_sample', $4, $5::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        principal_idx,
        prep_sample_idx,
        json.dumps({"mask_idx": mask_idx, **(extra_context or {})}),
    )

    async def _teardown():
        await pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
        )
        await pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
        )
        await teardown_entity_graph(
            pool,
            study_idxs=[],
            biosample_idxs=[biosample_idx],
            prep_sample_idxs=[prep_sample_idx],
        )
        await pool.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)
        await delete_principal(pool, principal_idx)

    return work_ticket_idx, mask_idx, prep_sample_idx, _teardown


@pytest.mark.parametrize(
    ("resolver_outcome", "expected_state"),
    [("reads", "completed"), ("no_data", "no_data")],
    ids=["completed", "no_data"],
)
async def test_masked_reads_workflow_persists_the_consumed_mask_onto_the_ticket(
    postgres_pool, monkeypatch, tmp_path, resolver_outcome, expected_state
):
    """A workflow that CONSUMES a mask records it on `work_ticket.mask_idx` — see
    the shared-mask guard in `qiita_control_plane.cli.admin.mask` for what reads it.

    Both terminal outcomes of the staging resolver are covered, because only one of
    them is at risk: an empty pass-set is a NO_DATA, which is TERMINAL and NOT
    failed, so a ticket that ends there is one the guard still protects. Persisting
    after the resolver would leave exactly those tickets NULL forever — and NO_DATA
    is a routine outcome for an aggressively filtered sample, not a corner.
    """
    from qiita_control_plane.runner import _workflow

    work_ticket_idx, mask_idx, _ps_idx, teardown = await _seed_assembly_ticket(postgres_pool)

    fastq = tmp_path / "masked_reads.fastq.gz"
    fastq.parent.mkdir(parents=True, exist_ok=True)
    fastq.touch()

    async def _fake_resolve(pool, scope_target, mask, **kwargs):
        assert mask == mask_idx
        if resolver_outcome == "no_data":
            raise StepNoData(reason=f"no reads pass mask_idx {mask} — nothing to assemble")
        return {"masked_reads_fastq": fastq}

    monkeypatch.setattr(_workflow, "_resolve_staged_masked_reads", _fake_resolve)

    backend = FakeBackendClient()
    backend.outputs_for["assemble"] = {"contigs": tmp_path / "contigs.fasta"}

    try:
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

        row = await postgres_pool.fetchrow(
            "SELECT state, mask_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == expected_state
        assert row["mask_idx"] == mask_idx
    finally:
        await teardown()


async def _seed_assembly_gate_ticket(pool, *, extra_context=None):
    """`_seed_assembly_ticket` shaped like long-read-assembly's gated form: the
    steps thread `processing_idx` and declare the terminal
    `finalize-assembly-sample` action, so the runner writes qiita.assembly_sample.
    `extra_context` merges onto the action_context. Returns the prep_sample the
    gate row is keyed on, plus a teardown."""
    work_ticket_idx, _mask_idx, prep_sample_idx, teardown = await _seed_assembly_ticket(
        pool,
        prefix="asm-gate",
        steps=_ASSEMBLY_GATE_STEPS,
        extra_context={"assembler": "hifiasm_meta", **(extra_context or {})},
    )
    return work_ticket_idx, prep_sample_idx, teardown


def _stub_masked_reads(monkeypatch, tmp_path, *, empty: bool = False):
    """Stand in for the pre-loop masked-reads resolver: either hand the workflow a
    FASTQ, or raise the StepNoData an empty pass-set produces."""
    from qiita_control_plane.runner import _workflow

    fastq = tmp_path / "masked_reads.fastq.gz"
    fastq.parent.mkdir(parents=True, exist_ok=True)
    fastq.touch()

    async def _fake_resolve(pool, scope_target, mask, **kwargs):
        if empty:
            raise StepNoData(reason=f"no reads pass mask_idx {mask} — nothing to assemble")
        return {"masked_reads_fastq": fastq}

    monkeypatch.setattr(_workflow, "_resolve_staged_masked_reads", _fake_resolve)


async def test_assembly_gate_is_pending_at_mint_then_completed_at_the_terminal_action(
    postgres_pool, monkeypatch, tmp_path
):
    """The gate row exists from the moment the run identity does — so a consumer
    polling mid-run reads 'pending', not absence — and the terminal action closes
    it at 'completed'."""
    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)
    backend = FakeBackendClient()
    backend.outputs_for["assembly_load"] = {"staging_dir": tmp_path / "staging"}
    seen: list[str | None] = []
    run_step = backend.run_step

    async def _record_gate(**kwargs):
        seen.append(
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
        )
        return await run_step(**kwargs)

    monkeypatch.setattr(backend, "run_step", _record_gate)
    try:
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")
        assert seen == ["pending"]
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
            == "completed"
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == "completed"
        )
    finally:
        await teardown()


async def test_assembly_gate_closes_at_no_data_when_a_step_produced_none(
    postgres_pool, monkeypatch, tmp_path
):
    """StepNoData abandons the remaining entries, so `finalize-assembly-sample` never
    runs. Without the runner's own write the row would sit at 'pending' forever,
    reading "still running" for a ticket that is terminal — a consumer could not
    tell "assembled, nothing to show" from "not assembled yet"."""
    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)
    backend = FakeBackendClient()

    async def _no_data(*_args, **_kwargs):
        raise StepNoData(step_name="assembly_hash", reason="no contigs to hash")

    monkeypatch.setattr(backend, "run_step", _no_data)
    try:
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
            == "no_data"
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == "no_data"
        )
    finally:
        await teardown()


async def test_assembly_gate_write_that_raises_leaves_a_recoverable_ticket(
    postgres_pool, monkeypatch, tmp_path
):
    """Why the StepNoData handler writes the gate before the NO_DATA transition.
    A gate write that raises escapes run_workflow and leaves the ticket PROCESSING
    with NULL failure_*, which reconcile still selects and a resume re-drive
    finishes. Reversed, the ticket would already be terminal — reconcile skips
    those — leaving the 'pending' row with nothing to move it."""
    from qiita_control_plane.dispatch import _inflight_ticket_versions
    from qiita_control_plane.runner import _workflow

    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)
    backend = FakeBackendClient()

    async def _no_data(*_args, **_kwargs):
        raise StepNoData(step_name="assembly_hash", reason="no contigs to hash")

    monkeypatch.setattr(backend, "run_step", _no_data)

    gate_write = _workflow._record_assembly_gate_no_data
    attempts: list[int] = []

    async def _raise_on_the_first_attempt(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            raise asyncpg.exceptions.ConnectionDoesNotExistError(
                "connection was closed in the middle of operation"
            )
        return await gate_write(*args, **kwargs)

    monkeypatch.setattr(_workflow, "_record_assembly_gate_no_data", _raise_on_the_first_attempt)
    try:
        with pytest.raises(asyncpg.exceptions.ConnectionDoesNotExistError):
            await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")

        stranded = await postgres_pool.fetchrow(
            "SELECT state, failure_type, failure_stage, failure_reason FROM qiita.work_ticket"
            " WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert stranded["state"] == "processing"
        assert (
            stranded["failure_type"],
            stranded["failure_stage"],
            stranded["failure_reason"],
        ) == (None, None, None)
        assert (
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == "pending"
        )
        # Non-terminal is what keeps the ticket in reconcile's selection.
        assert work_ticket_idx in await _inflight_ticket_versions(postgres_pool)

        async def _no_jobs(_job_name):
            return []

        # A resume looks for a job to adopt; this local-shaped fake submitted none.
        monkeypatch.setattr(backend, "find_jobs_by_name", _no_jobs, raising=False)
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws", resume=True)
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
            == "no_data"
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == "no_data"
        )
    finally:
        await teardown()


async def test_assembly_gate_is_absent_when_no_data_precedes_the_mint(
    postgres_pool, monkeypatch, tmp_path
):
    """The other StepNoData: an empty masked pass-set raises in the pre-loop input
    resolver, which runs before the processing_idx mint, so there is no key to write
    a gate row under and none is written. The ticket carries that outcome; the gate
    does not. Pinned so the asymmetry with the no-contigs case above stays a
    decision — see repositories.assembly.fetch_assembly_sample_state."""
    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path, empty=True)
    try:
        await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
            == "no_data"
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT count(*) FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == 0
        )
    finally:
        await teardown()


async def _mint_unrelated_processing(pool) -> int:
    """A processing_idx belonging to some other run, for the test below."""
    from qiita_control_plane.repositories.processing import mint_processing

    version = uuid.uuid4().hex
    async with pool.acquire() as conn:
        row = await mint_processing(
            conn,
            workflow="some-other-workflow",
            version=version,
            params={"workflow": "some-other-workflow", "version": version},
        )
    return row["processing_idx"]


async def test_assembly_gate_ignores_a_processing_idx_from_action_context(
    postgres_pool, monkeypatch, tmp_path
):
    """Both gate writes key on the processing_idx the runner minted, never on a
    `processing_idx` a submitter put in action_context — which reaches the
    runner's bindings intact, see `minted_processing_idx` in `runner/_workflow.py`.

    The pre-mint StepNoData above is where the two differ: the mint never runs, so
    `bound` still carries whatever the submitter sent. Keyed off `bound`, this
    ticket closes a gate row belonging to another run of another identity for this
    sample — a row its submitter does not own."""
    other = await _mint_unrelated_processing(postgres_pool)
    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(
        postgres_pool, extra_context={"processing_idx": other}
    )
    # A live 'pending' row under the submitted key, as a concurrent run of that
    # identity over this sample would have left.
    await postgres_pool.execute(
        f"INSERT INTO {ASSEMBLY_SAMPLE_TABLE} (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'pending')",
        other,
        prep_sample_idx,
    )
    _stub_masked_reads(monkeypatch, tmp_path, empty=True)
    try:
        await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", work_ticket_idx
            )
            == "no_data"
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE}"
                " WHERE processing_idx = $1 AND prep_sample_idx = $2",
                other,
                prep_sample_idx,
            )
            == "pending"
        )
    finally:
        await postgres_pool.execute(
            f"DELETE FROM {ASSEMBLY_SAMPLE_TABLE} WHERE processing_idx = $1", other
        )
        await teardown()
        await postgres_pool.execute("DELETE FROM qiita.processing WHERE processing_idx = $1", other)


async def test_assembly_gate_ignores_an_action_context_processing_idx_that_does_not_exist(
    postgres_pool, monkeypatch, tmp_path
):
    """The same submitted key pointing at no qiita.processing row at all.

    Keyed off action_context, the gate write raises ForeignKeyViolationError from
    inside the StepNoData handler, before the NO_DATA transition — leaving the
    ticket PROCESSING with NULL failure_* and reproducing on every re-drive,
    because the resolver raises StepNoData deterministically. Keyed off the mint
    there is no key, so nothing is written and the ticket reaches NO_DATA."""
    gone = (
        await postgres_pool.fetchval(
            "SELECT coalesce(max(processing_idx), 0) FROM qiita.processing"
        )
    ) + 10_000
    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(
        postgres_pool, extra_context={"processing_idx": gone}
    )
    _stub_masked_reads(monkeypatch, tmp_path, empty=True)
    try:
        await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        row = await postgres_pool.fetchrow(
            "SELECT state, failure_type, failure_stage, failure_reason FROM qiita.work_ticket"
            " WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == "no_data"
        assert (row["failure_type"], row["failure_stage"], row["failure_reason"]) == (
            None,
            None,
            None,
        )
        assert (
            await postgres_pool.fetchval(
                f"SELECT count(*) FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == 0
        )
    finally:
        await teardown()


async def test_assembly_gate_declared_without_a_threaded_processing_idx_fails_at_submission(
    postgres_pool, monkeypatch, tmp_path
):
    """A workflow that declares the terminal action without threading
    `processing_idx` has no key to write the gate row under. Seeded straight into
    qiita.action, bypassing the YAML load, so it reaches `_fetch_action` — whose
    `ActionDefinition.model_validate` applies the same refusal the load does. The
    ticket fails at the SUBMISSION stage with no gate row written either way."""
    from pydantic import ValidationError

    ungated_step = {k: v for k, v in _ASSEMBLY_GATE_STEPS[0].items() if k != "params"}
    work_ticket_idx, _mask_idx, prep_sample_idx, teardown = await _seed_assembly_ticket(
        postgres_pool,
        prefix="asm-gate",
        steps=[ungated_step, _ASSEMBLY_GATE_STEPS[1]],
        extra_context={"assembler": "hifiasm_meta"},
    )
    _stub_masked_reads(monkeypatch, tmp_path)
    try:
        with pytest.raises(ValidationError):
            await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        row = await postgres_pool.fetchrow(
            "SELECT state, failure_stage, failure_reason FROM qiita.work_ticket"
            " WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == "failed"
        assert row["failure_stage"] == "submission"
        assert "processing_idx" in row["failure_reason"]
        assert (
            await postgres_pool.fetchval(
                f"SELECT count(*) FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == 0
        )
    finally:
        await teardown()


async def test_assembly_gate_backstop_refuses_the_pair_validation_cannot_produce(
    postgres_pool, monkeypatch, tmp_path
):
    """The runner's per-ticket refusal, which `_fetch_action`'s model_validate now
    keeps a real ticket from reaching (the test above meets the load-time one
    instead). Reached by handing the runner an ActionDefinition assembled past
    validation — `model_copy` re-runs no validators — so the guard stays exercised
    rather than becoming an untested branch: `_workflow_writes_assembly_gate` and
    `_workflow_needs_processing` are separate reads of `action.steps`, and this is
    where they would disagree."""
    from qiita_control_plane.runner import _workflow

    work_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)

    fetch_action = _workflow._fetch_action

    async def _drop_the_threaded_params(*args, **kwargs):
        action = await fetch_action(*args, **kwargs)
        loader, gate = action.steps
        return action.model_copy(update={"steps": [loader.model_copy(update={"params": {}}), gate]})

    monkeypatch.setattr(_workflow, "_fetch_action", _drop_the_threaded_params)
    try:
        with pytest.raises(BackendFailure) as ei:
            await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        assert ei.value.stage == WorkTicketFailureStage.SUBMISSION
        assert "processing_idx" in ei.value.reason
        row = await postgres_pool.fetchrow(
            "SELECT state, failure_stage FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == "failed"
        assert row["failure_stage"] == "submission"
        assert (
            await postgres_pool.fetchval(
                f"SELECT count(*) FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                prep_sample_idx,
            )
            == 0
        )
    finally:
        await teardown()


async def test_assembly_gate_reopens_a_no_data_row_for_a_re_run_of_the_same_identity(
    postgres_pool, monkeypatch, tmp_path
):
    """A re-run under the same params re-resolves the same processing_idx, so the
    pre-loop pending write lands on the row the previous run closed at 'no_data'
    and reopens it — the rule and its reasoning are on
    `repositories.assembly.create_assembly_sample_pending`. Pinned here end to
    end: the same key, 'pending' while the second run is in flight, and still
    'pending' after it FAILs (the gate contract's stale-'pending' case)."""
    first_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)

    backend = FakeBackendClient()

    async def _no_data(*_args, **_kwargs):
        raise StepNoData(step_name="assembly_hash", reason="no contigs to hash")

    monkeypatch.setattr(backend, "run_step", _no_data)
    second_ticket_idx = None
    try:
        await _run(first_ticket_idx, postgres_pool, backend, tmp_path / "ws1")
        first_gate = await postgres_pool.fetchrow(
            f"SELECT processing_idx, state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
            prep_sample_idx,
        )
        assert first_gate["state"] == "no_data"

        # A second ticket for the same action version, sample, and action_context,
        # so the mint re-resolves the SAME processing_idx.
        source = await postgres_pool.fetchrow(
            "SELECT action_id, action_version, originator_principal_idx, prep_sample_idx,"
            " action_context FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            first_ticket_idx,
        )
        second_ticket_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, prep_sample_idx, action_context"
            ") VALUES ($1, $2, $3, 'prep_sample', $4, $5::jsonb) RETURNING work_ticket_idx",
            source["action_id"],
            source["action_version"],
            source["originator_principal_idx"],
            source["prep_sample_idx"],
            source["action_context"],
        )

        seen: list[str | None] = []
        second_backend = FakeBackendClient()

        async def _record_gate_then_fail(**_kwargs):
            seen.append(
                await postgres_pool.fetchval(
                    f"SELECT state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
                    prep_sample_idx,
                )
            )
            raise RuntimeError("the assembler died")

        monkeypatch.setattr(second_backend, "run_step", _record_gate_then_fail)
        with pytest.raises(RuntimeError):
            await _run(second_ticket_idx, postgres_pool, second_backend, tmp_path / "ws2")

        assert seen == ["pending"]
        second_gate = await postgres_pool.fetchrow(
            f"SELECT processing_idx, state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
            prep_sample_idx,
        )
        assert second_gate["processing_idx"] == first_gate["processing_idx"]
        assert second_gate["state"] == "pending"
        # Each ticket records the processing it minted, the failed one included.
        recorded = await postgres_pool.fetch(
            "SELECT processing_idx FROM qiita.work_ticket"
            " WHERE work_ticket_idx = ANY($1::bigint[])",
            [first_ticket_idx, second_ticket_idx],
        )
        assert [r["processing_idx"] for r in recorded] == [first_gate["processing_idx"]] * 2
        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                second_ticket_idx,
            )
            == "failed"
        )
    finally:
        if second_ticket_idx is not None:
            await postgres_pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", second_ticket_idx
            )
        await teardown()


async def test_assembly_gate_keeps_completed_and_logs_when_a_later_run_finds_none(
    postgres_pool, monkeypatch, tmp_path, caplog
):
    """The other direction of the reopen above, and the one shape in which gate and
    ticket disagree: a second ticket over the same identity assembles nothing, so it
    ends NO_DATA while the gate keeps the 'completed' the first run wrote (the guard
    on `repositories.assembly.upsert_assembly_sample_no_data`). The runner WARNs
    when it keeps it — the write is dropped either way, and the log is the only
    thing that says which (run, sample) it was dropped for."""
    first_ticket_idx, prep_sample_idx, teardown = await _seed_assembly_gate_ticket(postgres_pool)
    _stub_masked_reads(monkeypatch, tmp_path)
    backend = FakeBackendClient()
    backend.outputs_for["assembly_load"] = {"staging_dir": tmp_path / "staging"}
    second_ticket_idx = None
    try:
        await _run(first_ticket_idx, postgres_pool, backend, tmp_path / "ws1")
        first_gate = await postgres_pool.fetchrow(
            f"SELECT processing_idx, state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
            prep_sample_idx,
        )
        assert first_gate["state"] == "completed"

        source = await postgres_pool.fetchrow(
            "SELECT action_id, action_version, originator_principal_idx, prep_sample_idx,"
            " action_context FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            first_ticket_idx,
        )
        second_ticket_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, prep_sample_idx, action_context"
            ") VALUES ($1, $2, $3, 'prep_sample', $4, $5::jsonb) RETURNING work_ticket_idx",
            source["action_id"],
            source["action_version"],
            source["originator_principal_idx"],
            source["prep_sample_idx"],
            source["action_context"],
        )

        second_backend = FakeBackendClient()

        async def _no_data(*_args, **_kwargs):
            raise StepNoData(step_name="assembly_hash", reason="no contigs to hash")

        monkeypatch.setattr(second_backend, "run_step", _no_data)
        with caplog.at_level(logging.WARNING, logger="qiita_control_plane.runner"):
            await _run(second_ticket_idx, postgres_pool, second_backend, tmp_path / "ws2")

        assert (
            await postgres_pool.fetchval(
                "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1",
                second_ticket_idx,
            )
            == "no_data"
        )
        second_gate = await postgres_pool.fetchrow(
            f"SELECT processing_idx, state FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = $1",
            prep_sample_idx,
        )
        assert second_gate["processing_idx"] == first_gate["processing_idx"]
        assert second_gate["state"] == "completed"

        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        kept = [m for m in warnings if "assembly_sample gate" in m]
        assert kept, warnings
        assert str(first_gate["processing_idx"]) in kept[0]
        assert str(prep_sample_idx) in kept[0]
    finally:
        if second_ticket_idx is not None:
            await postgres_pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", second_ticket_idx
            )
        await teardown()


async def test_masked_reads_workflow_rejects_a_mask_that_does_not_exist(
    postgres_pool, monkeypatch, tmp_path
):
    """A context naming no mask fails with that as the reason, not with the
    ForeignKeyViolationError the persist would otherwise raise."""
    from qiita_control_plane.runner import _workflow

    work_ticket_idx, mask_idx, _ps_idx, teardown = await _seed_assembly_ticket(postgres_pool)
    try:
        gone = mask_idx + 10_000
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET action_context = $2::jsonb WHERE work_ticket_idx = $1",
            work_ticket_idx,
            json.dumps({"mask_idx": gone}),
        )

        async def _unreached(*a, **k):
            raise AssertionError("resolver must not run for a mask that does not exist")

        monkeypatch.setattr(_workflow, "_resolve_staged_masked_reads", _unreached)

        with pytest.raises(BackendFailure) as ei:
            await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        assert f"mask_idx {gone}" in str(ei.value)

        row = await postgres_pool.fetchrow(
            "SELECT state, mask_idx, failure_reason FROM qiita.work_ticket"
            " WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        assert row["state"] == "failed"
        assert row["mask_idx"] is None
        assert f"mask_idx {gone}" in row["failure_reason"]
        assert "does not exist" in row["failure_reason"]
    finally:
        await teardown()


@pytest.mark.parametrize("bind_none", [False, True])
async def test_run_action_primitive_persist_qc_checks_refuses_an_unresolved_producer(
    tmp_path, bind_none
):
    from qiita_common.actions import WorkflowAction
    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.runner import _run_action_primitive
    from qiita_control_plane.runner._reconstruct import QC_PRODUCER_BINDING

    entry = WorkflowAction(
        kind="action", name=LibraryPrimitive.PERSIST_QC_CHECKS, inputs=["qc_checks"], outputs=[]
    )
    match = "cannot be counted" if bind_none else "did not bind"
    with pytest.raises(RuntimeError, match=match):
        await _run_action_primitive(
            run_context(
                pool=None,
                scope_target={"kind": "prep_sample", "prep_sample_idx": 5},
                work_ticket_idx=1,
                signing_key=b"x",
                data_plane_url="grpc://x",
            ),
            entry,
            {"qc_checks": "x", **({QC_PRODUCER_BINDING: None} if bind_none else {})},
            tmp_path,
        )


@pytest.mark.parametrize(
    ("steps", "expected"),
    [
        (
            [LibraryPrimitive.FINALIZE_ALIGNMENT_SAMPLE, LibraryPrimitive.FINALIZE_MASK_SAMPLE],
            QcProducer.ALIGNMENT,
        ),
        (
            [LibraryPrimitive.FINALIZE_ALIGNMENT_SAMPLE, LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE],
            QcProducer.ALIGNMENT,
        ),
        ([LibraryPrimitive.FINALIZE_MASK_SAMPLE], QcProducer.MASK),
        ([LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE], None),
        ([LibraryPrimitive.FINALIZE_MASK_SAMPLE, LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE], None),
        ([], QcProducer.NONE),
    ],
)
def test_qc_producer_follows_the_workflow_gates(steps, expected):
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner._reconstruct import _workflow_qc_producer

    entries = [WorkflowAction(kind="action", name=n, inputs=[], outputs=[]) for n in steps]
    assert _workflow_qc_producer(entries) == expected


def test_qc_producer_covers_every_per_sample_gate():
    """A new finalize-*-sample gate must be accounted for in `_workflow_qc_producer`
    before it can fall through to an ungated `QcProducer.NONE`. Amplicon and sylph-profile
    declare no QC checks, so they intentionally take the NONE fall-through."""
    gates = {p for p in LibraryPrimitive if p.startswith("finalize-") and p.endswith("-sample")}
    assert gates == {
        LibraryPrimitive.FINALIZE_ALIGNMENT_SAMPLE,
        LibraryPrimitive.FINALIZE_MASK_SAMPLE,
        LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE,
        LibraryPrimitive.FINALIZE_AMPLICON_SAMPLE,
        LibraryPrimitive.FINALIZE_SYLPH_SAMPLE,
    }


# =============================================================================
# The mask_sample gate for a sample ingest found empty
# =============================================================================

# A per-sample masking workflow pared to what the empty-sample path reads: a step
# threading `mask_idx` (so the runner mints the mask) and the terminal
# `finalize-mask-sample` action (so it writes the gate). read-mask binds `reads`
# from the stored reads; fastq-to-parquet produces them in its first step.
_HOST_FILTER_STEP = {
    "kind": "step",
    "name": "host_filter",
    "step_type": "singleton",
    "module": "qiita_compute_orchestrator.jobs.host_filter",
    "params": {"mask_idx": "mask_idx"},
    "inputs": ["reads"],
    "outputs": ["read_mask"],
    "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
}
_FINALIZE_MASK_SAMPLE = {
    "kind": "action",
    "name": LibraryPrimitive.FINALIZE_MASK_SAMPLE.value,
    "inputs": [],
    "outputs": [],
}
_READ_MASK_GATE_STEPS = [_HOST_FILTER_STEP, _FINALIZE_MASK_SAMPLE]
_FASTQ_TO_PARQUET_GATE_STEPS = [
    {
        "kind": "step",
        "name": "fastq",
        "step_type": "singleton",
        "module": "qiita_compute_orchestrator.jobs.fastq_to_parquet",
        "inputs": [],
        "outputs": ["reads"],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    },
    _HOST_FILTER_STEP,
    _FINALIZE_MASK_SAMPLE,
]


async def _seed_mask_gate_ticket(pool, *, action_id, steps, ingest_state=None):
    """A pooled prep_sample with no reads and a ticket for a masking `action_id`
    running `steps`. With `ingest_state`, the sample also has a bam-to-parquet ticket
    that ended in that state. Returns the ids plus a teardown."""
    from qiita_common.actions import BAM_TO_PARQUET_ACTION_ID

    from qiita_control_plane.testing.db_seeds import (
        seed_biosample_with_sequenced_prep_sample,
        seed_sequenced_sample_subtype,
        seed_user_principal,
    )
    from qiita_control_plane.testing.db_teardown import delete_idxs

    principal_idx = await seed_user_principal(pool, prefix="mask-gate", suffix=uuid.uuid4().hex[:8])
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=principal_idx
    )
    run_idx, pool_idx, _ss_idx = await seed_sequenced_sample_subtype(
        pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=principal_idx,
        sequenced_pool_item_id=f"item-{uuid.uuid4().hex[:8]}",
    )
    version = f"runner-test-{uuid.uuid4()}"
    actions = [(action_id, version, steps)]
    if ingest_state is not None:
        actions.append((BAM_TO_PARQUET_ACTION_ID, version, []))
    for a_id, a_version, a_steps in actions:
        await pool.execute(
            "INSERT INTO qiita.action ("
            "  action_id, version, target_kind, scopes, audience,"
            "  context_schema, steps,"
            "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
            ") VALUES ($1, $2, 'prep_sample', $3::text[], $4::jsonb,"
            "  $5::jsonb, $6::jsonb, 1, 1, '1 minute')",
            a_id,
            a_version,
            [],
            json.dumps({"service": False, "human_roles": ["user"]}),
            json.dumps({}),
            json.dumps(a_steps),
        )
    if ingest_state is not None:
        # work_ticket_failure_consistent: a FAILED ticket carries its failure columns.
        failed = ingest_state == "failed"
        await pool.execute(
            "INSERT INTO qiita.work_ticket ("
            "  action_id, action_version, originator_principal_idx,"
            "  scope_target_kind, prep_sample_idx, state,"
            "  failure_type, failure_stage, failure_reason"
            ") VALUES ($1, $2, $3, 'prep_sample', $4, $5::qiita.work_ticket_state,"
            "  $6::qiita.failure_type, $7::qiita.work_ticket_failure_stage, $8)",
            BAM_TO_PARQUET_ACTION_ID,
            version,
            principal_idx,
            prep_sample_idx,
            ingest_state,
            "permanent" if failed else None,
            "submission" if failed else None,
            "test failure" if failed else None,
        )
    work_ticket_idx = await pool.fetchval(
        "INSERT INTO qiita.work_ticket ("
        "  action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, prep_sample_idx, action_context"
        ") VALUES ($1, $2, $3, 'prep_sample', $4, $5::jsonb) RETURNING work_ticket_idx",
        action_id,
        version,
        principal_idx,
        prep_sample_idx,
        json.dumps({"host_filter_enabled": False, "lima_enabled": False, "syndna_enabled": False}),
    )

    async def _teardown():
        mask_idxs = await pool.fetch(
            "SELECT mask_idx FROM qiita.work_ticket"
            " WHERE action_version = $1 AND mask_idx IS NOT NULL",
            version,
        )
        await pool.execute("DELETE FROM qiita.work_ticket WHERE action_version = $1", version)
        await pool.execute("DELETE FROM qiita.action WHERE version = $1", version)
        await teardown_entity_graph(
            pool,
            study_idxs=[],
            biosample_idxs=[biosample_idx],
            prep_sample_idxs=[prep_sample_idx],
        )
        await delete_idxs(pool, "sequenced_pool", pool_idx)
        await delete_idxs(pool, "sequencing_run", run_idx)
        await pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = ANY($1::bigint[])",
            [r["mask_idx"] for r in mask_idxs],
        )
        await delete_principal(pool, principal_idx)

    return work_ticket_idx, prep_sample_idx, _teardown


def _stub_no_stored_reads(monkeypatch, *, control: bool = False):
    """The data plane holds no reads for the sample; `control` answers the
    expected-empty-control lookup."""
    from qiita_control_plane.runner import _read_ingest

    monkeypatch.setattr(
        "qiita_control_plane.runner._do_action_export_read",
        lambda _url, _token: {"count": 0, "dest": "unused"},
    )

    async def _is_control(_pool, _prep_sample_idx):
        return control

    monkeypatch.setattr(_read_ingest, "_prep_sample_is_expected_empty_control", _is_control)


async def _ticket_and_gate(pool, work_ticket_idx, prep_sample_idx):
    ticket = await pool.fetchrow(
        "SELECT state, mask_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    gate = await pool.fetchval(
        "SELECT state FROM qiita.mask_sample WHERE mask_idx = $1 AND prep_sample_idx = $2",
        ticket["mask_idx"],
        prep_sample_idx,
    )
    counts = await pool.fetchrow(
        "SELECT raw_read_count_r1r2, quality_filtered_read_count_r1r2"
        "  FROM qiita.sequenced_sample WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )
    return ticket["state"], ticket["mask_idx"], gate, tuple(counts)


async def test_read_mask_records_a_sample_ingest_found_empty_as_masked(
    postgres_pool, monkeypatch, tmp_path
):
    """The sample's BAM held no reads (bam-to-parquet ended NO_DATA). read-mask ends
    NO_DATA too, and the sample is masked-complete under the mask the ticket minted,
    with zero read counts: there was nothing to mask."""
    work_ticket_idx, ps, teardown = await _seed_mask_gate_ticket(
        postgres_pool,
        action_id=READ_MASK_ACTION_ID,
        steps=_READ_MASK_GATE_STEPS,
        ingest_state="no_data",
    )
    _stub_no_stored_reads(monkeypatch)
    try:
        await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        state, mask_idx, gate, counts = await _ticket_and_gate(postgres_pool, work_ticket_idx, ps)
        assert state == "no_data"
        assert mask_idx is not None
        assert gate == "completed"
        assert counts == (0, 0)
    finally:
        await teardown()


async def test_read_mask_writes_no_gate_for_an_empty_control_no_ingest_explains(
    postgres_pool, monkeypatch, tmp_path
):
    """An expected-empty control with no finished ingest still ends NO_DATA, but its
    reads may simply not be ingested yet, so no gate row claims it masked."""
    work_ticket_idx, ps, teardown = await _seed_mask_gate_ticket(
        postgres_pool, action_id=READ_MASK_ACTION_ID, steps=_READ_MASK_GATE_STEPS
    )
    _stub_no_stored_reads(monkeypatch, control=True)
    try:
        await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        state, mask_idx, gate, counts = await _ticket_and_gate(postgres_pool, work_ticket_idx, ps)
        assert state == "no_data"
        assert mask_idx is not None
        assert gate is None
        assert counts == (None, None)
    finally:
        await teardown()


async def test_read_mask_for_a_never_ingested_sample_fails_and_carries_its_mask(
    postgres_pool, monkeypatch, tmp_path
):
    """No reads, and the only ingest record is a failed one, which does not show the
    prep_sample was read: it must be ingested first. The mask is minted before the
    reads are bound, so the failed ticket names it."""
    work_ticket_idx, ps, teardown = await _seed_mask_gate_ticket(
        postgres_pool,
        action_id=READ_MASK_ACTION_ID,
        steps=_READ_MASK_GATE_STEPS,
        ingest_state="failed",
    )
    _stub_no_stored_reads(monkeypatch)
    try:
        with pytest.raises(BackendFailure, match="must be ingested"):
            await _run(work_ticket_idx, postgres_pool, FakeBackendClient(), tmp_path / "ws")
        state, mask_idx, gate, _counts = await _ticket_and_gate(postgres_pool, work_ticket_idx, ps)
        assert state == "failed"
        assert mask_idx is not None
        assert gate is None
    finally:
        await teardown()


async def test_fastq_to_parquet_records_its_own_empty_input_as_masked(
    postgres_pool, monkeypatch, tmp_path
):
    """fastq-to-parquet ingests and masks in one ticket. When its FASTQ is empty the
    `fastq` step raises StepNoData after the mask is minted, and the ticket itself is
    the ingest that found the sample empty."""
    work_ticket_idx, ps, teardown = await _seed_mask_gate_ticket(
        postgres_pool, action_id=FASTQ_TO_PARQUET_ACTION_ID, steps=_FASTQ_TO_PARQUET_GATE_STEPS
    )
    backend = FakeBackendClient()

    async def _empty_fastq(*_args, **_kwargs):
        raise StepNoData(step_name="fastq", reason="FASTQ holds no records")

    monkeypatch.setattr(backend, "run_step", _empty_fastq)
    try:
        await _run(work_ticket_idx, postgres_pool, backend, tmp_path / "ws")
        state, mask_idx, gate, counts = await _ticket_and_gate(postgres_pool, work_ticket_idx, ps)
        assert state == "no_data"
        assert mask_idx is not None
        assert gate == "completed"
        assert counts == (0, 0)
    finally:
        await teardown()


async def _mint_definition(pool, kind: DefinitionKind, principal_idx: int) -> int:
    """A fresh mask, alignment or processing to record on a ticket."""
    from qiita_control_plane.repositories.alignment_definition import mint_alignment_definition
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition
    from qiita_control_plane.repositories.processing import mint_processing

    probe = str(uuid.uuid4())
    async with pool.acquire() as conn:
        if kind is DefinitionKind.MASK:
            return (
                await mint_mask_definition(
                    conn,
                    filter_workflow="read-mask",
                    filter_version="1.0.0",
                    params={"filter_workflow": "read-mask", "probe": probe},
                    principal_idx=principal_idx,
                )
            )["mask_idx"]
        if kind is DefinitionKind.ALIGNMENT:
            return (
                await mint_alignment_definition(
                    conn,
                    params={"reference_idx": 1, "aligner": "minimap2", "probe": probe},
                    principal_idx=principal_idx,
                )
            )["alignment_idx"]
        return (
            await mint_processing(
                conn,
                workflow="long-read-assembly",
                version="1.0.0",
                params={"workflow": "long-read-assembly", "version": "1.0.0", "probe": probe},
            )
        )["processing_idx"]


_DEFINITION_TABLE = {
    DefinitionKind.MASK: ("qiita.mask_definition", "mask_idx"),
    DefinitionKind.ALIGNMENT: ("qiita.alignment_definition", "alignment_idx"),
    DefinitionKind.PROCESSING: ("qiita.processing", "processing_idx"),
}

# Each case: (edit kind, edit after the ticket's creation, a kept step row, refused).
_EDIT_CASES = {
    "admin-edit-after-with-a-kept-step": (DefinitionSettingsEditKind.ADMIN_EDIT, True, True, True),
    "admin-edit-before": (DefinitionSettingsEditKind.ADMIN_EDIT, False, True, False),
    "admin-edit-after-with-no-step-row": (
        DefinitionSettingsEditKind.ADMIN_EDIT,
        True,
        False,
        False,
    ),
    "rekey-after-with-a-kept-step": (
        DefinitionSettingsEditKind.ADAPTER_HASH_REKEY,
        True,
        True,
        False,
    ),
}


@pytest.mark.parametrize("kind", list(DefinitionKind))
@pytest.mark.parametrize("case", list(_EDIT_CASES))
async def test_a_dispatch_reusing_work_from_before_a_settings_edit_fails_the_ticket(
    postgres_pool, slurm_ticket, human_admin_session, tmp_path, kind, case
):
    """A ticket records a definition an admin edited after the ticket was created, and
    the dispatch keeps a step row from an earlier attempt: that work was done under
    the earlier settings, so the ticket fails as bad submission input before any
    step. An edit before the ticket's creation, a dispatch with no step row (a first
    run, or a rerun-block re-arm, which deletes every row), and a mask adapter-hash
    re-key each pass this `run_workflow` check. This ticket's workflow mints no
    processing, so a processing ticket's own refusal at the mint is not reached here
    (`test_a_resume_after_its_processing_was_edited_fails_the_ticket` covers it)."""
    edit_kind, after, kept_step, refused = _EDIT_CASES[case]
    if edit_kind is not DefinitionSettingsEditKind.ADMIN_EDIT and kind is not DefinitionKind.MASK:
        pytest.skip("a re-key is a mask's only")
    table, column = _DEFINITION_TABLE[kind]
    admin = human_admin_session["principal_idx"]
    definition_idx = await _mint_definition(postgres_pool, kind, admin)
    try:
        await postgres_pool.execute(
            f"UPDATE qiita.work_ticket SET {column} = $1 WHERE work_ticket_idx = $2",
            definition_idx,
            slurm_ticket,
        )
        created_at = await postgres_pool.fetchval(
            "SELECT created_at FROM qiita.work_ticket WHERE work_ticket_idx = $1", slurm_ticket
        )
        await postgres_pool.execute(
            "INSERT INTO qiita.definition_settings_edit (definition_kind, definition_ref,"
            "  edit_kind, actor_principal_idx, old_settings, new_settings, reason,"
            "  occurred_at)"
            " VALUES ($1, $2, $3, $4, '{\"params\": 1}', '{\"params\": 2}',"
            "         'corrected in a test', $5)",
            kind.value,
            definition_idx,
            edit_kind,
            admin if edit_kind is DefinitionSettingsEditKind.ADMIN_EDIT else None,
            created_at + timedelta(minutes=1 if after else -1),
        )
        backend = FakeSlurmBackendClient(
            status_script=[StepStatus.COMPLETED],
            result_script=[{"result": "result.parquet"}],
        )
        if kept_step:
            await _mark_processing(postgres_pool, slurm_ticket)
            await _seed_submitted_step(
                postgres_pool, slurm_ticket, step_name="compute", slurm_job_id=990
            )
        if refused:
            with pytest.raises(BackendFailure, match="cannot resume"):
                await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=True)
            assert backend.submit_calls == 0
        else:
            await _run(slurm_ticket, postgres_pool, backend, tmp_path / "ws", resume=kept_step)

        row = await postgres_pool.fetchrow(
            "SELECT state, failure_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            slurm_ticket,
        )
        if refused:
            assert row["state"] == WorkTicketState.FAILED
            assert f"records {kind.value} {definition_idx}" in row["failure_reason"]
            assert "cannot resume" in row["failure_reason"]
        else:
            assert row["state"] == WorkTicketState.COMPLETED, row["failure_reason"]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket_step WHERE work_ticket_idx = $1", slurm_ticket
        )
        await postgres_pool.execute(
            f"UPDATE qiita.work_ticket SET {column} = NULL WHERE work_ticket_idx = $1",
            slurm_ticket,
        )
        await postgres_pool.execute(f"DELETE FROM {table} WHERE {column} = $1", definition_idx)


# =============================================================================
# workflows/build-sylph-index: the staged exclusion set reaches the build step
# =============================================================================


async def test_build_sylph_index_hands_its_step_the_staged_exclusion_set(
    postgres_pool, reference_idx, register_index_spy, tmp_path
):
    """The real YAML through the runner: the exclusion set the control plane stages
    before the loop is the file the native step is handed, and it holds the blocked
    feature. The step itself is stubbed."""
    from qiita_common.models import INDEX_TYPE_SYLPH

    from qiita_control_plane.actions import load_actions, sync_actions
    from qiita_control_plane.runner._reference import SYLPH_EXCLUDED_FEATURE_BINDING

    src = Path(__file__).resolve().parents[2] / "workflows" / "build-sylph-index"
    version = f"runner-test-{uuid.uuid4()}"
    dest = tmp_path / "workflows" / "build-sylph-index"
    dest.mkdir(parents=True)
    text = (src / "1.0.0.yaml").read_text()
    assert text.count("version: 1.0.0") == 1
    (dest / "1.0.0.yaml").write_text(text.replace("version: 1.0.0", f"version: {version}"))
    async with postgres_pool.acquire() as conn:
        await sync_actions(conn, load_actions(tmp_path / "workflows"))

    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    feature = await postgres_pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )
    blocked = await postgres_pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )
    genome = await postgres_pool.fetchval(
        "INSERT INTO qiita.genome (source, source_id) VALUES ('refseq', $1) RETURNING genome_idx",
        f"GCF_{uuid.uuid4().hex[:12]}",
    )
    for f in (feature, blocked):
        await postgres_pool.execute(
            "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
            reference_idx,
            f,
        )
        await postgres_pool.execute(
            "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)", f, genome
        )
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion (feature_idx, reason, excluded_by_idx)"
        " VALUES ($1, 'test', 1)",
        blocked,
    )
    backend = FakeBackendClient()
    meta = tmp_path / "steps" / "sylph_index_meta.json"
    meta.parent.mkdir(parents=True)
    meta.write_text(
        json.dumps({"index_type": INDEX_TYPE_SYLPH, "fs_path": "/srv/x.syl2db", "params": {}})
    )
    backend.outputs_for["build_sylph_index"] = {"sylph_index_meta": meta}
    wt_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket (action_id, action_version, originator_principal_idx,"
        " scope_target_kind, reference_idx, action_context)"
        " VALUES ('build-sylph-index', $1, 1, $2, $3, '{}'::jsonb) RETURNING work_ticket_idx",
        version,
        ScopeTargetKind.REFERENCE.value,
        reference_idx,
    )
    try:
        await _run(wt_idx, postgres_pool, backend, tmp_path / "workspace")
        [(step, inputs, *_)] = backend.calls
        assert step == "build_sylph_index"
        staged = inputs[SYLPH_EXCLUDED_FEATURE_BINDING]
        excluded = {r[0] for r in duckdb.sql(f"SELECT feature_idx FROM '{staged}'").fetchall()}
        assert blocked in excluded and feature not in excluded
        assert [t for t, _ in register_index_spy] == [INDEX_TYPE_SYLPH]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", wt_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = 'build-sylph-index' AND version = $1",
            version,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_exclusion WHERE feature_idx = $1", blocked
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE genome_idx = $1", genome
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", [feature, blocked]
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome)

"""DB-bound tests for the batch multi-study ENA import driver.

Network-free: the resolver seam (`miint_resolver._query_ena_*`) is monkeypatched per
accession and `_run_and_log` is a no-op so no real orchestrator is reached.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import tempfile
import uuid
from pathlib import Path

import duckdb
import httpx
import pytest
import pytest_asyncio
from fastapi import HTTPException
from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.auth_constants import MSG_PRINCIPAL_DISABLED_OR_RETIRED, SystemRole
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    FailureType,
    ReferenceStatus,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.models.ena_import import (
    MAX_ENA_DOWNLOAD_RUN_CONCURRENCY,
    BatchItemState,
    DownloadSource,
    IntegrityCheck,
)
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

from qiita_control_plane.actions.library import persist_ena_run_outcomes
from qiita_control_plane.auth.principal import HumanUser
from qiita_control_plane.db import ENA_IMPORT_STUDY_CONCURRENCY
from qiita_control_plane.dispatch import build_dispatch_semaphore
from qiita_control_plane.ena_import import (
    DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    miint_resolver,
)
from qiita_control_plane.ena_import.availability import EnaAvailabilityClient
from qiita_control_plane.ena_import.batch import (
    _reusable_download_ticket,
    build_ena_import_study_semaphore,
    create_ena_import_batch,
    fetch_batch_status,
    reconcile_inflight_batches,
    schedule_ena_import_batch,
)
from qiita_control_plane.ena_import.registration import EnaRunRegistrationStatus
from qiita_control_plane.repositories import study as study_module
from qiita_control_plane.repositories.ena_import_batch import (
    fetch_partial_download_counts,
    fetch_runs_needing_download,
    update_ena_import_batch_item_study_created,
)
from qiita_control_plane.repositories.sequence_range import mint_sequence_range
from qiita_control_plane.repositories.study import STUDY_ACCESSION_LOCK_CLASS, create_study
from qiita_control_plane.runner._read_ingest import ENA_RUN_MAP_BINDING, _stage_ena_run_roster
from qiita_control_plane.testing.db_seeds import (
    disable_principal,
    retire_principal,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import (
    delete_auth_events,
    delete_principal,
    resolve_ena_study_idxs,
    teardown_ena_import_batch,
    teardown_ena_study_graph,
)
from qiita_control_plane.testing.dispatch import (
    closed_data_plane_gate,
    opened_data_plane_gate,
    wait_until_gated,
)
from qiita_control_plane.testing.postgres import POSTGRES_POOL_MAX_SIZE, until_advisory_lock_awaited
from qiita_control_plane.testing.unique_names import (
    unique_accession,
    unique_ena_accession,
)

from .conftest import _http_error

pytestmark = pytest.mark.db

_QUERY_STUDY = "qiita_control_plane.ena_import.miint_resolver._query_ena_study_header"
_QUERY_RUNS = "qiita_control_plane.ena_import.miint_resolver._query_ena_runs"
_QUERY_ATTRS = "qiita_control_plane.ena_import.miint_resolver._query_ena_sample_attributes"

_RUN_COLUMNS = (
    "run_accession",
    "experiment_accession",
    "sample_accession",
    "study_accession",
    "library_layout",
    "library_strategy",
    "library_source",
    "library_selection",
    "instrument_platform",
    "fastq_ftp",
    "fastq_aspera",
    "fastq_bytes",
    "fastq_md5",
    "read_count",
    "base_count",
    "status",
)


def _fake_study_header(accession: str, *, status: str = "public") -> tuple[list[str], list[tuple]]:
    return (
        ["study_accession", "secondary_study_accession", "study_title", "status"],
        [(accession, None, f"title for {accession}", status)],
    )


def _fake_runs(accession: str, *, status: str = "public") -> tuple[list[str], list[tuple]]:
    row = (
        f"SRR-{accession}",
        f"SRX-{accession}",
        f"SAMN-{accession}",
        accession,
        "SINGLE",
        "WGS",
        "GENOMIC",
        None,
        "ILLUMINA",
        [],
        [],
        [],
        [],
        None,
        None,
        status,
    )
    return list(_RUN_COLUMNS), [row]


def _fake_attrs(accession: str) -> list[tuple[str, dict[str, list[str]]]]:
    # At least one sample so most tests exercise the harmonized-metadata path; the
    # empty-attributes case is covered separately by monkeypatching _QUERY_ATTRS to [].
    return [(f"SAMN-{accession}", {"collection date": ["2020-01-01"]})]


@pytest.fixture(autouse=True)
def _monkeypatch_resolver_seam(monkeypatch):
    """Network-free resolver keyed on the accession, so distinct items land on
    distinct studies/runs/samples."""
    monkeypatch.setattr(_QUERY_STUDY, lambda accession: _fake_study_header(accession))
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: _fake_runs(accession))
    monkeypatch.setattr(_QUERY_ATTRS, lambda accession: _fake_attrs(accession))


@pytest.fixture(autouse=True)
def _patch_run_and_log(monkeypatch):
    """No-op the workflow dispatch -- these tests only assert the ticket row was
    submitted, not that an orchestrator ran it."""

    async def _noop(_app, _idx, **_kwargs):
        return None

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _noop)


@pytest_asyncio.fixture
async def batch_app(postgres_pool):
    """The shared main.app configured for direct (non-HTTP) calls into the batch driver."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
    )
    # Save/restore: `app` is a process-wide singleton, so a stub left on
    # compute_backend_client would leak into a later test on the same xdist worker.
    saved_compute_backend_client = getattr(app.state, "compute_backend_client", None)
    app.state.compute_backend_client = object()
    app.state.running_dispatches = set()
    app.state.running_ena_import_batches = set()
    app.state.ena_import_study_semaphore = build_ena_import_study_semaphore()
    app.state.dispatch_semaphore = build_dispatch_semaphore()
    app.state.data_plane_gate = opened_data_plane_gate()

    yield app

    pending = list(app.state.running_dispatches) + list(app.state.running_ena_import_batches)
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    app.state.compute_backend_client = saved_compute_backend_client


@pytest_asyncio.fixture
async def admin_principal(postgres_pool):
    """A real seeded wet_lab_admin principal (needed for the work_ticket FK and the
    download-ena-study action's audience)."""
    pidx = await seed_user_principal(
        postgres_pool,
        prefix="ena-batch-admin",
        suffix="t06",
        system_role=SystemRole.WET_LAB_ADMIN,
    )
    principal = HumanUser(
        principal_idx=pidx,
        email="ena-batch-admin@test.local",
        system_role=SystemRole.WET_LAB_ADMIN,
        scopes=frozenset(),
        profile_complete=True,
        disabled=False,
        retired=False,
    )
    yield principal
    await delete_principal(postgres_pool, pidx)


@pytest_asyncio.fixture
async def download_ena_study_action(postgres_pool):
    """Seed the pinned `download-ena-study`/`1.0.0` action row so
    `submit_work_ticket_core` can resolve it."""
    steps = [
        {
            "kind": "step",
            "name": "ingest_ena_reads",
            "step_type": "singleton",
            "module": "qiita_compute_orchestrator.jobs.ingest_ena_reads",
            "inputs": ["ena_run_map", "reads_staging_root"],
            "outputs": ["read_staging_dir"],
            "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
        }
    ]
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ($1, $2, 'sequenced_pool'::qiita.scope_target_kind,"
        "          '{}'::qiita.processing_kind[], '{}'::text[], $3::jsonb,"
        "          $4::jsonb, $5::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        json.dumps({"service": False, "human_roles": ["wet_lab_admin", "system_admin"]}),
        json.dumps(
            {
                "type": "object",
                "required": ["ena_study_accession"],
                "properties": {
                    "ena_study_accession": {"type": "string", "minLength": 1},
                    "download_method": {"type": "string", "enum": ["http"]},
                    "run_concurrency": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_ENA_DOWNLOAD_RUN_CONCURRENCY,
                    },
                },
            }
        ),
        json.dumps(steps),
    )
    yield DOWNLOAD_ENA_STUDY_ACTION_ID, DOWNLOAD_ENA_STUDY_ACTION_VERSION
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )


async def _cleanup_study(postgres_pool, study_accession: str) -> None:
    """Tear down one study this test created, looked up by either accession
    column, along with its entity graph and the runs it registered."""
    study_idxs = await resolve_ena_study_idxs(
        postgres_pool, [study_accession], by_ena_accession=True
    )
    await teardown_ena_study_graph(
        postgres_pool, study_idxs=study_idxs, run_accessions=[study_accession]
    )


async def _assert_no_import_residue(postgres_pool, accession: str) -> None:
    """A rolled-back first import leaves neither the study nor its pools behind."""
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", accession
        )
        == 0
    )
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
            f"{accession}:%",
        )
        == 0
    )


async def _cleanup_two_studies_sharing_biosample(
    postgres_pool, *, study_accessions: list[str], shared_sample_accession: str
) -> None:
    """Teardown for the case where two studies share ONE biosample row.

    Both studies and the shared biosample go in one call, which is what lets
    the biosample be dropped once: its inbound links are cleared for every
    study in range before any entity is deleted. The biosample is named
    directly because it may carry no link to either study by now.
    """
    study_idxs = await resolve_ena_study_idxs(postgres_pool, study_accessions)
    shared_idx = await postgres_pool.fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        shared_sample_accession,
    )
    await teardown_ena_study_graph(
        postgres_pool,
        study_idxs=study_idxs,
        run_accessions=study_accessions,
        extra_biosample_idxs=[] if shared_idx is None else [shared_idx],
    )


@pytest_asyncio.fixture
async def dummy_reference_idx(postgres_pool, admin_principal):
    """A bare `qiita.reference` row to satisfy the scope-target constraint for the
    reference-scoped tickets the rollup tests INSERT directly."""
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
        " RETURNING reference_idx",
        f"ena-batch-rollup-{uuid.uuid4()}",
        admin_principal.principal_idx,
        ReferenceStatus.PENDING.value,
    )
    yield idx
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", idx)
    await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", idx)


@pytest_asyncio.fixture
async def batch_cleanup(postgres_pool):
    """Tracks batch idxs created by a test; tears them and their items down after it."""
    batch_idxs: list[int] = []
    yield batch_idxs
    await teardown_ena_import_batch(postgres_pool, batch_idxs)


# ---------------------------------------------------------------------------
# create_ena_import_batch
# ---------------------------------------------------------------------------


async def test_create_ena_import_batch_seeds_pending_items(
    postgres_pool, admin_principal, batch_cleanup
):
    accessions = [unique_ena_accession("PRJNA"), unique_ena_accession("PRJEB")]
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=accessions,
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    assert {item.ena_study_accession for item in items} == set(accessions)

    batch_row = await postgres_pool.fetchrow(
        "SELECT submitted_by_principal_idx FROM qiita.ena_import_batch WHERE idx = $1",
        batch_idx,
    )
    assert batch_row["submitted_by_principal_idx"] == admin_principal.principal_idx

    item_rows = await postgres_pool.fetch(
        "SELECT ena_study_accession, state FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1 ORDER BY idx",
        batch_idx,
    )
    assert len(item_rows) == 2
    assert {r["ena_study_accession"] for r in item_rows} == set(accessions)
    assert {r["state"] for r in item_rows} == {BatchItemState.PENDING.value}


async def test_create_ena_import_batch_rejects_invalid_accession_writes_nothing(
    postgres_pool, admin_principal, batch_cleanup
):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    good = unique_ena_accession("PRJNA")
    bad = "SAMN0000001"  # a SAMPLE accession, not a study accession

    with pytest.raises(InvalidInsdcAccessionError):
        await create_ena_import_batch(
            postgres_pool,
            accessions=[good, bad],
            principal=admin_principal,
        )

    count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.ena_import_batch_item WHERE ena_study_accession = $1", good
    )
    assert count == 0


async def test_create_ena_import_batch_refuses_an_account_deleted_meanwhile(
    postgres_pool, admin_principal
):
    from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

    with pytest.raises(HTTPException) as exc:
        await respond_during_principal_delete(
            postgres_pool,
            admin_principal.principal_idx,
            lambda: create_ena_import_batch(
                postgres_pool,
                accessions=[unique_ena_accession("PRJNA")],
                principal=admin_principal,
            ),
        )
    try:
        assert exc.value.status_code == 401
        assert not await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.ena_import_batch WHERE submitted_by_principal_idx = $1",
            admin_principal.principal_idx,
        )
    finally:
        await delete_auth_events(postgres_pool, [admin_principal.principal_idx])


# ---------------------------------------------------------------------------
# Resolve + register + submit ONE download ticket per pool
# ---------------------------------------------------------------------------


async def test_process_one_study_registers_and_submits_download_ticket(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, download_work_ticket_idxs, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.DOWNLOADING.value
    assert item_row["failure_reason"] is None
    assert item_row["study_idx"] is not None
    assert len(item_row["download_work_ticket_idxs"]) == 1

    work_ticket_idx = item_row["download_work_ticket_idxs"][0]
    ticket_row = await postgres_pool.fetchrow(
        "SELECT action_id, action_version, scope_target_kind, sequenced_pool_idx,"
        " action_context, state, originator_principal_idx"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    assert ticket_row["action_id"] == DOWNLOAD_ENA_STUDY_ACTION_ID
    assert ticket_row["action_version"] == DOWNLOAD_ENA_STUDY_ACTION_VERSION
    assert ticket_row["scope_target_kind"] == "sequenced_pool"
    assert ticket_row["sequenced_pool_idx"] is not None
    assert ticket_row["originator_principal_idx"] == admin_principal.principal_idx
    context = json.loads(ticket_row["action_context"])
    assert context["ena_study_accession"] == accession

    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_fails_when_its_submitter_is_disabled_meanwhile(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """The driver holds the principal it loaded at submission; the ticket re-checks it."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    await disable_principal(postgres_pool, admin_principal.principal_idx)

    await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    item = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, download_work_ticket_idxs"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item["state"] == BatchItemState.FAILED.value
    assert MSG_PRINCIPAL_DISABLED_OR_RETIRED in item["failure_reason"]
    assert item["download_work_ticket_idxs"] == []
    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_carries_configured_run_concurrency_into_the_ticket(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The deploy-wide `ENA_DOWNLOAD_RUN_CONCURRENCY` reaches the batch ticket's stored context."""
    monkeypatch.setattr(
        batch_app.state,
        "settings",
        dataclasses.replace(batch_app.state.settings, ena_download_run_concurrency=6),
    )
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    item_row = await postgres_pool.fetchrow(
        "SELECT download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    ticket_row = await postgres_pool.fetchrow(
        "SELECT action_context FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        item_row["download_work_ticket_idxs"][0],
    )
    assert json.loads(ticket_row["action_context"])["run_concurrency"] == 6

    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_empty_sample_attributes_registers_not_failed(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Real DDBJ finding: a sample can have ZERO ENA attributes (PRJDB40364's
    SAMD01818724). An empty resolve result must register normally, never fail the item."""
    monkeypatch.setattr(_QUERY_ATTRS, lambda accession: [])

    accession = unique_ena_accession("PRJDB")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    # NOT failed -- an empty attribute set is a legitimate resolve result.
    assert item_row["state"] == BatchItemState.DOWNLOADING.value
    assert item_row["failure_reason"] is None
    assert item_row["study_idx"] is not None

    sample_accession = f"SAMN-{accession}"
    biosample_row = await postgres_pool.fetchrow(
        "SELECT idx, metadata_checklist_idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        sample_accession,
    )
    assert biosample_row is not None
    assert biosample_row["metadata_checklist_idx"] is not None

    # Nothing harmonized -- there were no attributes; the two global rows are the
    # taxon fields.
    global_metadata_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx IS NOT NULL",
        biosample_row["idx"],
    )
    assert global_metadata_count == 2

    prep_sample_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1",
        item_row["study_idx"],
    )
    assert prep_sample_count == 1

    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_rejects_non_audience_principal_no_ticket_created(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """The action's own audience is enforced against the batch's submitting principal,
    not bypassed because the batch route is admin-gated. A plain `user`-role submitter is
    outside the action's audience: the ticket is rejected (403) with no work_ticket row,
    while the (ungated) study/pool registration still succeeds.
    """
    non_audience_pidx = await seed_user_principal(
        postgres_pool, prefix="ena-batch-non-audience", suffix="t06", system_role=SystemRole.USER
    )
    non_audience_principal = HumanUser(
        principal_idx=non_audience_pidx,
        email=f"ena-batch-non-audience-{non_audience_pidx}@test.local",
        system_role=SystemRole.USER,
        scopes=frozenset(),
        profile_complete=True,
        disabled=False,
        retired=False,
    )

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=non_audience_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=non_audience_principal,
    )
    # Must not raise -- a rejected submission is a per-item failure, not a batch failure.
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, download_work_ticket_idxs, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    # register_ena_study has no audience gate -- the study itself registers.
    assert item_row["study_idx"] is not None
    assert item_row["state"] == BatchItemState.FAILED.value
    assert item_row["download_work_ticket_idxs"] == []
    assert "403" in item_row["failure_reason"]
    assert "audience" in item_row["failure_reason"].lower()

    ticket_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    assert ticket_count == 0

    await _cleanup_study(postgres_pool, accession)
    # Drop the batch before its submitting principal -- submitted_by_principal_idx
    # FKs (RESTRICT) into qiita.principal, and batch_cleanup only runs at teardown.
    await teardown_ena_import_batch(postgres_pool, batch_idx)
    await delete_principal(postgres_pool, non_audience_pidx)


# ---------------------------------------------------------------------------
# Batch-driver-level de-dup: two items of the SAME batch whose runs resolve to a
# SHARED sample_accession still land as one biosample row (the register-level
# concurrency case is covered in test_registration.py).
# ---------------------------------------------------------------------------


def _make_shared_sample_fakes(shared_sample_accession: str):
    """Build a (runs, attrs) fake-resolver pair where every accession's run carries the
    SAME `sample_accession` but distinct study/run/experiment accessions."""

    def _fake_runs_shared(accession: str) -> tuple[list[str], list[tuple]]:
        row = (
            f"SRR-{accession}",
            f"SRX-{accession}",
            shared_sample_accession,
            accession,
            "SINGLE",
            "WGS",
            "GENOMIC",
            None,
            "ILLUMINA",
            [],
            [],
            [],
            [],
            None,
            None,
            "public",
        )
        return list(_RUN_COLUMNS), [row]

    def _fake_attrs_shared(accession: str) -> list[tuple[str, dict[str, list[str]]]]:
        return [(shared_sample_accession, {"collection date": ["2020-01-01"]})]

    return _fake_runs_shared, _fake_attrs_shared


async def test_batch_dedupes_shared_biosample_across_two_items(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    shared_sample_accession = unique_accession("SAMN")
    fake_runs, fake_attrs = _make_shared_sample_fakes(shared_sample_accession)
    monkeypatch.setattr(_QUERY_RUNS, fake_runs)
    monkeypatch.setattr(_QUERY_ATTRS, fake_attrs)

    accession_a = unique_ena_accession("PRJNA")
    accession_b = unique_ena_accession("PRJEB")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession_a, accession_b],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    await task

    item_rows = await postgres_pool.fetch(
        "SELECT ena_study_accession, state, failure_reason, study_idx"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert len(item_rows) == 2
    for row in item_rows:
        assert row["state"] == BatchItemState.DOWNLOADING.value, row["failure_reason"]
        assert row["study_idx"] is not None

    biosample_rows = await postgres_pool.fetch(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        shared_sample_accession,
    )
    assert len(biosample_rows) == 1
    biosample_idx = biosample_rows[0]["idx"]

    link_rows = await postgres_pool.fetch(
        "SELECT study_idx FROM qiita.biosample_to_study WHERE biosample_idx = $1", biosample_idx
    )
    assert len(link_rows) == 2
    assert {r["study_idx"] for r in link_rows} == {r["study_idx"] for r in item_rows}

    await _cleanup_two_studies_sharing_biosample(
        postgres_pool,
        study_accessions=[accession_a, accession_b],
        shared_sample_accession=shared_sample_accession,
    )


# ---------------------------------------------------------------------------
# Per-item isolation -- one accession's failure never affects siblings or the batch
# ---------------------------------------------------------------------------


async def test_run_batch_isolates_per_study_failure(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    ok_accession = unique_ena_accession("PRJNA")
    bad_accession = unique_ena_accession("PRJEB")

    real_query_runs = __import__(
        "qiita_control_plane.ena_import.miint_resolver", fromlist=["_query_ena_runs"]
    )._query_ena_runs

    def _maybe_fail(accession: str):
        if accession == bad_accession:
            raise RuntimeError(f"simulated resolver failure for {accession}")
        return real_query_runs(accession)

    monkeypatch.setattr(_QUERY_RUNS, _maybe_fail)

    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[ok_accession, bad_accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    # Must not raise -- the batch as a whole never fails.
    await task

    rows = await postgres_pool.fetch(
        "SELECT ena_study_accession, state, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    by_accession = {r["ena_study_accession"]: r for r in rows}

    ok_row = by_accession[ok_accession]
    assert ok_row["state"] == BatchItemState.DOWNLOADING.value
    assert ok_row["failure_reason"] is None

    bad_row = by_accession[bad_accession]
    assert bad_row["state"] == BatchItemState.FAILED.value
    assert "simulated resolver failure" in bad_row["failure_reason"]

    await _cleanup_study(postgres_pool, ok_accession)


async def test_run_batch_names_an_exception_raised_without_a_message(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A failure whose exception carries no message (a bare timeout) still records
    what it was, never an empty failure reason."""

    def _time_out(accession: str):
        raise TimeoutError()

    monkeypatch.setattr(_QUERY_RUNS, _time_out)

    accession = unique_ena_accession("PRJEB")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == "TimeoutError (no message)"


# ---------------------------------------------------------------------------
# Transient ENA HTTP statuses at resolve
# ---------------------------------------------------------------------------


def _fail_on_calls(monkeypatch, seam: str, status: int, *, on_call: int | None = 1):
    """Make the `seam` resolver query raise HTTP `status` on its `on_call`-th call
    (every call when None); returns the list of calls seen."""
    real = getattr(miint_resolver, seam)
    calls: list = []

    def _query(accession):
        calls.append(accession)
        if on_call is None or len(calls) == on_call:
            raise _http_error(status)
        return real(accession)

    monkeypatch.setattr(miint_resolver, seam, _query)
    return calls


@pytest.mark.parametrize(
    "seam", ["_query_ena_study_header", "_query_ena_runs", "_query_ena_sample_attributes"]
)
async def test_whole_study_item_proceeds_after_a_transient_resolve_failure(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    no_backoff,
    seam,
):
    accession = unique_ena_accession("PRJNA")
    calls = _fail_on_calls(monkeypatch, seam, 500)

    batch_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    assert len(calls) == 2
    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.DOWNLOADING.value, row["failure_reason"]
    assert len(row["download_work_ticket_idxs"]) == 1

    await _cleanup_study(postgres_pool, accession)


@pytest.mark.parametrize(
    ("seam", "on_call"),
    [
        ("_query_ena_runs", 1),
        ("_query_ena_runs", 2),
        ("_query_ena_sample_attributes", 1),
    ],
    ids=["expansion-runs", "child-runs", "child-attributes"],
)
async def test_run_list_item_proceeds_after_a_transient_resolve_failure(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    no_backoff,
    seam,
    on_call,
):
    study = unique_ena_accession("PRJEB")
    all_runs = _runs(5)
    _EnaWorld(monkeypatch, {study: all_runs})
    calls = _fail_on_calls(monkeypatch, seam, 503, on_call=on_call)

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, all_runs[:3]
    )

    assert len(calls) >= on_call + 1
    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.DOWNLOADING.value, row["failure_reason"]
    assert len(row["download_work_ticket_idxs"]) == 1

    await _cleanup_study(postgres_pool, study)


async def test_resolve_failing_past_the_deadline_fails_the_item_naming_the_outage(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    no_backoff,
):
    monkeypatch.setattr(miint_resolver, "_RESOLVE_DEADLINE_S", 0)
    accession = unique_ena_accession("PRJNA")
    calls = _fail_on_calls(monkeypatch, "_query_ena_study_header", 500, on_call=None)

    batch_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    assert len(calls) == 1
    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    for expected in ("ENA", "unavailable", "HTTP 500"):
        assert expected in row["failure_reason"]


async def test_a_permanent_resolve_status_fails_the_item_on_the_first_attempt(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    no_backoff,
):
    accession = unique_ena_accession("PRJNA")
    calls = _fail_on_calls(monkeypatch, "_query_ena_study_header", 404, on_call=None)

    batch_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    assert len(calls) == 1
    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert "HTTP 404" in row["failure_reason"]


# ---------------------------------------------------------------------------
# fetch_batch_status -- download-ticket rollup
# ---------------------------------------------------------------------------


async def test_fetch_batch_status_rolls_up_downloading_to_done(
    postgres_pool, admin_principal, download_ena_study_action, dummy_reference_idx, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)
    item = items[0]

    action_id, version = download_ena_study_action
    ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state)"
        " VALUES ($1, $2, $3, 'reference'::qiita.scope_target_kind, $4, '{}'::jsonb,"
        "         $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_principal.principal_idx,
        dummy_reference_idx,
        WorkTicketState.COMPLETED.value,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $3, download_work_ticket_idxs = $2"
        " WHERE idx = $1",
        item.idx,
        [ticket_idx],
        BatchItemState.DOWNLOADING.value,
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status is not None
    assert status.items[0].state == BatchItemState.DONE

    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    )


async def test_fetch_batch_status_rolls_up_in_flight_ticket_to_downloading(
    postgres_pool, admin_principal, download_ena_study_action, dummy_reference_idx, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)
    item = items[0]

    action_id, version = download_ena_study_action
    ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state)"
        " VALUES ($1, $2, $3, 'reference'::qiita.scope_target_kind, $4, '{}'::jsonb,"
        "         $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_principal.principal_idx,
        dummy_reference_idx,
        WorkTicketState.PROCESSING.value,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $3, download_work_ticket_idxs = $2"
        " WHERE idx = $1",
        item.idx,
        [ticket_idx],
        BatchItemState.DOWNLOADING.value,
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status.items[0].state == BatchItemState.DOWNLOADING

    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    )


async def test_fetch_batch_status_rolls_up_failed_ticket_without_failing_batch(
    postgres_pool, admin_principal, download_ena_study_action, dummy_reference_idx, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)
    item = items[0]

    action_id, version = download_ena_study_action
    ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference'::qiita.scope_target_kind, $4, '{}'::jsonb,"
        "         $5::qiita.work_ticket_state,"
        "         'permanent'::qiita.failure_type, 'submission'::qiita.work_ticket_failure_stage,"
        "         'boom')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_principal.principal_idx,
        dummy_reference_idx,
        WorkTicketState.FAILED.value,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $3, download_work_ticket_idxs = $2"
        " WHERE idx = $1",
        item.idx,
        [ticket_idx],
        BatchItemState.DOWNLOADING.value,
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status.items[0].state == BatchItemState.FAILED
    assert str(ticket_idx) in status.items[0].failure_reason

    # The rollup is read-only/on-demand -- the underlying item row is not mutated.
    persisted_state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.ena_import_batch_item WHERE idx = $1", item.idx
    )
    assert persisted_state == "downloading"

    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    )


async def test_fetch_batch_status_missing_batch_returns_none(postgres_pool):
    missing_idx = 999_999_999
    status = await fetch_batch_status(postgres_pool, batch_idx=missing_idx)
    assert status is None


# ---------------------------------------------------------------------------
# reconcile_inflight_batches -- restart durability
# ---------------------------------------------------------------------------


async def test_reconcile_inflight_batches_redrives_pending_items(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 1

    # Let the re-driven background task run to completion.
    tasks = list(batch_app.state.running_ena_import_batches)
    assert len(tasks) == 1
    await tasks[0]

    item_row = await postgres_pool.fetchrow(
        "SELECT state, download_work_ticket_idxs FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.DOWNLOADING.value

    await _cleanup_study(postgres_pool, accession)


async def test_a_batch_redriven_before_the_data_plane_is_up_dispatches_once_it_is(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The startup re-drive registers the study and submits its download tickets while
    the data plane gate is closed; the tickets wait PENDING and run once it opens."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)
    ran: list[int] = []

    async def _record(_app, idx, **_kwargs):
        ran.append(idx)

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _record)

    async with closed_data_plane_gate(batch_app) as gate:
        assert await reconcile_inflight_batches(batch_app) == 1
        await asyncio.gather(*batch_app.state.running_ena_import_batches)
        tickets = await postgres_pool.fetchval(
            "SELECT download_work_ticket_idxs FROM qiita.ena_import_batch_item"
            " WHERE batch_idx = $1",
            batch_idx,
        )
        assert tickets
        for idx in tickets:
            await wait_until_gated(postgres_pool, idx)
        assert ran == []

        gate.set()
        await asyncio.gather(*batch_app.state.running_dispatches)
    assert sorted(ran) == sorted(tickets)

    await _cleanup_study(postgres_pool, accession)


async def test_reconcile_inflight_batches_no_op_when_nothing_in_flight(batch_app):
    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 0
    assert len(batch_app.state.running_ena_import_batches) == 0


# ---------------------------------------------------------------------------
# reconcile_inflight_batches -- a disabled/retired submitting principal must NOT
# be re-driven on their behalf
# ---------------------------------------------------------------------------


async def test_reconcile_inflight_batches_refuses_disabled_principal(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """A batch whose admin was DISABLED after submission is not re-driven on their
    behalf: the item fails with the reason, no study or ticket is created."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    await disable_principal(postgres_pool, admin_principal.principal_idx)

    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 0
    assert len(batch_app.state.running_ena_import_batches) == 0

    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, study_idx, download_work_ticket_idxs"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert MSG_PRINCIPAL_DISABLED_OR_RETIRED in item_row["failure_reason"]
    assert str(admin_principal.principal_idx) not in item_row["failure_reason"]
    assert item_row["study_idx"] is None
    assert item_row["download_work_ticket_idxs"] == []

    ticket_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    assert ticket_count == 0

    study_idx = await postgres_pool.fetchval(
        "SELECT idx FROM qiita.study WHERE bioproject_accession = $1", accession
    )
    assert study_idx is None


async def test_reconcile_inflight_batches_refuses_retired_principal(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """Same guard, retired instead of disabled -- failed identically."""
    accession = unique_ena_accession("PRJEB")
    batch_idx, _items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    await retire_principal(postgres_pool, admin_principal.principal_idx)

    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 0
    assert len(batch_app.state.running_ena_import_batches) == 0

    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, study_idx FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert MSG_PRINCIPAL_DISABLED_OR_RETIRED in item_row["failure_reason"]
    assert item_row["study_idx"] is None


# ---------------------------------------------------------------------------
# Review follow-ups: batch-creation dedup, zero-pool terminal state, and
# rollup strictness on a missing / unknown ticket state.
# ---------------------------------------------------------------------------


async def test_create_ena_import_batch_dedupes_repeated_accession(
    postgres_pool, admin_principal, batch_cleanup
):
    """A repeated accession in one request fans out a single item, not two
    concurrent items registering the same study."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession, accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    assert [item.ena_study_accession for item in items] == [accession]
    item_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.ena_import_batch_item WHERE batch_idx = $1", batch_idx
    )
    assert item_count == 1


async def test_process_one_study_zero_pools_reaches_terminal_failed(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A study whose only run maps to a rejected platform registers zero pools.
    The item must reach a terminal state (failed), not sit in `downloading`
    forever with an empty ticket list."""

    def _fake_runs_unmappable(accession):
        cols, rows = _fake_runs(accession)
        row = list(rows[0])
        row[8] = "UNMAPPABLE_PLATFORM_XYZ"  # index 8 = instrument_platform
        return cols, [tuple(row)]

    monkeypatch.setattr(_QUERY_RUNS, _fake_runs_unmappable)

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, download_work_ticket_idxs, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert list(item_row["download_work_ticket_idxs"]) == []
    assert item_row["failure_reason"] == _NO_POOL_ROLLED_BACK
    await _assert_no_import_residue(postgres_pool, accession)
    assert (
        await postgres_pool.fetchval(
            "SELECT study_idx FROM qiita.ena_import_batch_item WHERE batch_idx = $1", batch_idx
        )
        is None
    )

    await _cleanup_study(postgres_pool, accession)


async def test_fetch_batch_status_missing_ticket_row_stays_downloading(
    postgres_pool, admin_principal, batch_cleanup
):
    """A ticket idx with no matching work_ticket row yields state None in the
    rollup -- not terminal-success -- so the item stays `downloading`, never
    reads as `done`."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    batch_cleanup.append(batch_idx)

    missing_ticket_idx = 2_000_000_000  # no work_ticket row exists for this idx
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $3, download_work_ticket_idxs = $2"
        " WHERE idx = $1",
        items[0].idx,
        [missing_ticket_idx],
        BatchItemState.DOWNLOADING.value,
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status is not None
    assert status.items[0].state == BatchItemState.DOWNLOADING


# ---------------------------------------------------------------------------
# Per-run outcomes surfaced on the status endpoint; all-runs-failed terminal;
# registered-item re-drive durability + idempotent re-submit.
# ---------------------------------------------------------------------------


_ROLLED_BACK = "the import-created study was rolled back"
_NO_POOL_ROLLED_BACK = f"no run mapped to a downloadable pool; {_ROLLED_BACK}"


async def _drive_one_study(batch_app, postgres_pool, admin_principal, accession):
    """Create a one-accession batch and run it to completion; return (batch_idx, items)."""
    batch_idx, items = await create_ena_import_batch(
        postgres_pool,
        accessions=[accession],
        principal=admin_principal,
    )
    task = schedule_ena_import_batch(
        batch_app,
        items=items,
        principal=admin_principal,
    )
    await task
    return batch_idx, items


async def test_process_one_study_surfaces_per_run_outcomes(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """GET /ena-import-batch/{idx} carries per-run outcomes: each run's status,
    which the driver used to compute and store."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status is not None
    item = status.items[0]
    assert len(item.ena_runs) == 1
    run = item.ena_runs[0]
    assert run.status == EnaRunRegistrationStatus.REGISTERED.value
    assert run.failure_reason is None

    await _cleanup_study(postgres_pool, accession)


async def test_run_outcomes_carry_the_metadata_warnings_of_the_biosample_they_created(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """The default fake run has no ENA taxon fields, so both are reported."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)

    (run,) = status.items[0].ena_runs
    assert run.status == EnaRunRegistrationStatus.REGISTERED.value
    assert len(run.metadata_warnings) == 2
    assert all(f"SAMN-{accession}" in w for w in run.metadata_warnings)

    await _cleanup_study(postgres_pool, accession)


async def test_stored_run_outcome_without_warnings_still_parses(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item SET ena_run_outcomes = $2::jsonb WHERE idx = $1",
        items[0].idx,
        json.dumps([{"run_accession": "SRR1", "status": "registered", "failure_reason": None}]),
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)

    assert status.items[0].ena_runs[0].metadata_warnings == []

    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_all_runs_failed_reaches_terminal_failed(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A study whose platform maps (a pool IS created) but whose every run then
    fails registration must reach terminal `failed`, not `downloading` -- otherwise
    it reports success over an all-failed study, and submits doomed download
    tickets. The per-run reason is surfaced on the endpoint."""

    def _unmappable_strategy_runs(accession):
        # ILLUMINA maps (pool created), but a library strategy no prep protocol covers
        # fails the run -- the created_pools-non-empty / all-runs-failed case.
        cols, (row,) = _fake_runs(accession)
        row = list(row)
        row[_RUN_COLUMNS.index("library_strategy")] = "OTHER"
        row[_RUN_COLUMNS.index("library_source")] = "OTHER"
        return cols, [tuple(row)]

    monkeypatch.setattr(_QUERY_RUNS, _unmappable_strategy_runs)

    accession = unique_ena_accession("PRJNA")
    batch_idx, _items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, download_work_ticket_idxs"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "every run failed to register" in item_row["failure_reason"]
    assert item_row["failure_reason"].endswith(_ROLLED_BACK)
    assert list(item_row["download_work_ticket_idxs"]) == []
    ticket_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    assert ticket_count == 0

    # The failed run's detail is on the endpoint, not only the item-level reason.
    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    failed_run = status.items[0].ena_runs[0]
    assert failed_run.status == EnaRunRegistrationStatus.UNSUPPORTED.value
    assert failed_run.failure_reason is not None
    await _assert_no_import_residue(postgres_pool, accession)
    assert (
        await postgres_pool.fetchval(
            "SELECT study_idx FROM qiita.ena_import_batch_item WHERE batch_idx = $1", batch_idx
        )
        is None
    )

    await _cleanup_study(postgres_pool, accession)


# ---------------------------------------------------------------------------
# Non-public studies and runs: refuse a suppressed study; exclude a suppressed
# run; fail loud on a status this codebase doesn't recognize.
# ---------------------------------------------------------------------------


async def test_process_one_study_suppressed_study_fails_before_any_write(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A suppressed study must fail the item before `get_or_create_study_by_ena_accessions`
    even runs -- nothing (no study, no run, no ticket) is written."""
    monkeypatch.setattr(
        _QUERY_STUDY, lambda accession: _fake_study_header(accession, status="suppressed")
    )

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert item_row["study_idx"] is None
    assert f"study {accession} is suppressed" in item_row["failure_reason"]

    study_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", accession
    )
    assert study_count == 0


async def test_process_one_study_all_runs_suppressed_fails_before_any_write(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A study whose every run is suppressed must fail before the study is even
    resolved/created -- there is nothing public left to import."""
    monkeypatch.setattr(_QUERY_RUNS, lambda accession: _fake_runs(accession, status="suppressed"))

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert item_row["study_idx"] is None
    assert item_row["failure_reason"] == f"no public runs: SRR-{accession} is suppressed"

    study_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", accession
    )
    assert study_count == 0


async def test_process_one_study_one_suppressed_run_excluded_other_registered(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A study with one public and one suppressed run registers the public one
    and reports the suppressed one `excluded`, with no sequenced_sample for it."""
    accession = unique_ena_accession("PRJNA")

    def _mixed_runs(a):
        _, (ok_row,) = _fake_runs(a, status="public")
        suppressed_row = list(ok_row)
        run_i = list(_RUN_COLUMNS).index("run_accession")
        exp_i = list(_RUN_COLUMNS).index("experiment_accession")
        sample_i = list(_RUN_COLUMNS).index("sample_accession")
        status_i = list(_RUN_COLUMNS).index("status")
        suppressed_row[run_i] = f"SRR-{a}-suppressed"
        suppressed_row[exp_i] = f"SRX-{a}-suppressed"
        suppressed_row[sample_i] = f"SAMN-{a}-suppressed"
        suppressed_row[status_i] = "suppressed"
        return list(_RUN_COLUMNS), [ok_row, tuple(suppressed_row)]

    monkeypatch.setattr(_QUERY_RUNS, _mixed_runs)

    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    status_result = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    item = status_result.items[0]
    assert item.state == BatchItemState.DOWNLOADING
    by_accession = {r.run_accession: r for r in item.ena_runs}
    ok_outcome = by_accession[f"SRR-{accession}"]
    assert ok_outcome.status == EnaRunRegistrationStatus.REGISTERED.value

    excluded_outcome = by_accession[f"SRR-{accession}-suppressed"]
    assert excluded_outcome.status == EnaRunRegistrationStatus.EXCLUDED.value
    assert excluded_outcome.failure_reason is not None
    assert "suppressed" in excluded_outcome.failure_reason

    orphan_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        f"SRR-{accession}-suppressed",
    )
    assert orphan_count == 0

    await _cleanup_study(postgres_pool, accession)


async def test_process_one_study_unknown_status_item_fails_naming_value(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A status ENA reports that this codebase doesn't model must fail the item
    loudly (via the model's own ValidationError, caught by _process_one_study's
    outer handler), naming the offending value -- never silently treated as
    public."""
    monkeypatch.setattr(
        _QUERY_STUDY, lambda accession: _fake_study_header(accession, status="cancelled")
    )

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    task = schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
    await task

    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "cancelled" in item_row["failure_reason"]


async def test_process_one_study_mixed_excluded_and_failed_every_run_failed_message(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A study with one suppressed (excluded) run and one run that maps a
    platform (a pool IS created) but then fails on its library strategy has no
    successful run either way -- terminal `failed`, and the reasons string
    names both."""
    accession = unique_ena_accession("PRJNA")

    def _mixed_runs(a):
        _, (template,) = _fake_runs(a, status="public")
        run_i = list(_RUN_COLUMNS).index("run_accession")
        exp_i = list(_RUN_COLUMNS).index("experiment_accession")
        sample_i = list(_RUN_COLUMNS).index("sample_accession")
        status_i = list(_RUN_COLUMNS).index("status")

        suppressed_row = list(template)
        suppressed_row[run_i] = f"SRR-{a}-suppressed"
        suppressed_row[exp_i] = f"SRX-{a}-suppressed"
        suppressed_row[sample_i] = f"SAMN-{a}-suppressed"
        suppressed_row[status_i] = "suppressed"

        bad_harmonization_row = list(template)
        bad_harmonization_row[run_i] = f"SRR-{a}-badharm"
        bad_harmonization_row[exp_i] = f"SRX-{a}-badharm"
        bad_harmonization_row[sample_i] = f"SAMN-{a}-badharm"
        bad_harmonization_row[_RUN_COLUMNS.index("library_strategy")] = "OTHER"
        bad_harmonization_row[_RUN_COLUMNS.index("library_source")] = "OTHER"

        return list(_RUN_COLUMNS), [tuple(suppressed_row), tuple(bad_harmonization_row)]

    monkeypatch.setattr(_QUERY_RUNS, _mixed_runs)

    batch_idx, _items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, download_work_ticket_idxs"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        batch_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "every run failed to register" in item_row["failure_reason"]
    assert item_row["failure_reason"].endswith(_ROLLED_BACK)
    assert f"SRR-{accession}-suppressed" in item_row["failure_reason"]
    assert f"SRR-{accession}-badharm" in item_row["failure_reason"]
    assert list(item_row["download_work_ticket_idxs"]) == []

    await _cleanup_study(postgres_pool, accession)


async def test_reconcile_redrives_registered_item_stranded_before_submit(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """A crash in the registered->downloading window leaves the item at `registered`
    with no tickets. reconcile must re-drive it -- previously it stranded because
    the filter matched pending/resolving only."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    # Simulate the crash: delete the submitted ticket, clear the array, and rewind
    # the item to `registered` (its study + pool already exist, and are idempotent).
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $2, download_work_ticket_idxs = '{}'"
        " WHERE idx = $1",
        items[0].idx,
        BatchItemState.REGISTERED.value,
    )

    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 1
    await asyncio.gather(*list(batch_app.state.running_ena_import_batches))

    item_row = await postgres_pool.fetchrow(
        "SELECT state, download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert item_row["state"] == BatchItemState.DOWNLOADING.value
    assert len(item_row["download_work_ticket_idxs"]) == 1

    await _cleanup_study(postgres_pool, accession)


async def test_reconcile_registered_item_reuses_already_submitted_ticket(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """Re-driving a `registered` item that already submitted its ticket must REUSE
    it, not re-submit -- a sequenced_pool re-submit would 409 and wrongly fail the
    whole item. Exactly one ticket, no duplicate."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    ticket_idxs_before = await postgres_pool.fetchval(
        "SELECT download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert len(ticket_idxs_before) == 1

    # Rewind to `registered` but KEEP the ticket + array (crash after the submit,
    # before the downloading flip).
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1",
        items[0].idx,
        BatchItemState.REGISTERED.value,
    )

    scheduled = await reconcile_inflight_batches(batch_app)
    assert scheduled == 1
    await asyncio.gather(*list(batch_app.state.running_ena_import_batches))

    item_row = await postgres_pool.fetchrow(
        "SELECT state, download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert item_row["state"] == BatchItemState.DOWNLOADING.value
    assert list(item_row["download_work_ticket_idxs"]) == list(ticket_idxs_before)

    ticket_count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_VERSION,
    )
    assert ticket_count == 1

    await _cleanup_study(postgres_pool, accession)


async def test_item_canceled_while_creating_its_study_leaves_no_study_and_redrives(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """An item canceled (e.g. by the shutdown drain) before its study commits
    leaves nothing behind, and its re-drive creates the study afresh."""
    from qiita_control_plane.ena_import import batch as batch_module

    real_register = batch_module.register_ena_study

    async def _cancelled(*_args, **_kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(batch_module, "register_ena_study", _cancelled)

    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    with pytest.raises(asyncio.CancelledError):
        await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, study_created FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.RESOLVING.value
    assert row["study_idx"] is None
    assert row["study_created"] is False
    await _assert_no_import_residue(postgres_pool, accession)

    monkeypatch.setattr(batch_module, "register_ena_study", real_register)
    assert await reconcile_inflight_batches(batch_app) == 1
    await asyncio.gather(*list(batch_app.state.running_ena_import_batches))

    row = await postgres_pool.fetchrow(
        "SELECT state, study_created FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.DOWNLOADING.value
    assert row["study_created"] is True

    await _cleanup_study(postgres_pool, accession)


async def test_failed_first_import_leaves_no_study_behind(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    from qiita_control_plane.ena_import import batch as batch_module

    real_register = batch_module.register_ena_study
    attempted_study_idxs = []

    async def _boom(*_args, **kwargs):
        attempted_study_idxs.append(kwargs["study_idx"])
        raise RuntimeError("boom")

    monkeypatch.setattr(batch_module, "register_ena_study", _boom)
    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, study_created, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE idx = $1",
        first_items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["study_idx"] is None
    assert row["study_created"] is False
    # The reason is all an operator sees of the item; it must say the study is gone.
    assert row["failure_reason"] == "boom; the import-created study was rolled back"
    await _assert_no_import_residue(postgres_pool, accession)
    (study_idx,) = attempted_study_idxs
    for table in ("exported_entity", "study_access"):
        assert (
            await postgres_pool.fetchval(
                f"SELECT count(*) FROM qiita.{table} WHERE study_idx = $1", study_idx
            )
            == 0
        )

    monkeypatch.setattr(batch_module, "register_ena_study", real_register)
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)
    row = await postgres_pool.fetchrow(
        "SELECT state, study_created FROM qiita.ena_import_batch_item WHERE idx = $1",
        second_items[0].idx,
    )
    assert row["state"] == BatchItemState.DOWNLOADING.value
    assert row["study_created"] is True

    await _cleanup_study(postgres_pool, accession)


async def test_first_import_failing_after_its_study_commits_keeps_it_and_says_nothing_of_a_rollback(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A failure after the creating transaction commits (here, the download ticket's
    submit) leaves the study and its registration in place, so the item's reason must
    not tell an operator the study was rolled back."""
    from qiita_control_plane import work_ticket_submit as work_ticket_module

    async def _boom(**_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(work_ticket_module, "submit_work_ticket_core", _boom)
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, study_idx, study_created, failure_reason"
        " FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == "boom"
    assert row["study_created"] is True
    assert (
        await postgres_pool.fetchval(
            "SELECT idx FROM qiita.study WHERE bioproject_accession = $1", accession
        )
        == row["study_idx"]
    )

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_by_a_submitter_below_admin_fails_naming_their_tier(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """A re-import into a study that an earlier import created, by a submitter
    who holds neither admin on it nor the wet_lab_admin role, as when the role
    is revoked before a re-drive. The item fails with a reason that names the
    submitter's tier, before anything is written."""
    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    study_idx = await postgres_pool.fetchval(
        "SELECT study_idx FROM qiita.ena_import_batch_item WHERE idx = $1", first_items[0].idx
    )
    linked_before = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1", study_idx
    )
    tickets_before = await postgres_pool.fetchval("SELECT count(*) FROM qiita.work_ticket")
    demoted_idx = await seed_user_principal(
        postgres_pool, prefix="ena-batch-demoted", suffix="t07", system_role=SystemRole.USER
    )
    demoted = HumanUser(
        principal_idx=demoted_idx,
        email=f"ena-batch-demoted-{demoted_idx}@test.local",
        system_role=SystemRole.USER,
        scopes=frozenset(),
        profile_complete=True,
        disabled=False,
        retired=False,
    )

    second_idx, second_items = await _drive_one_study(batch_app, postgres_pool, demoted, accession)
    batch_cleanup.append(second_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1",
        second_items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert f"the submitter holds 'public' on study {study_idx}" in row["failure_reason"]
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1", study_idx
        )
        == linked_before
    )
    assert await postgres_pool.fetchval("SELECT count(*) FROM qiita.work_ticket") == tickets_before

    await _cleanup_study(postgres_pool, accession)


async def test_import_refuses_a_study_no_import_created(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """A study Qiita created natively and later deposited carries a
    bioproject_accession too, so the accession lookup matches it. Importing must
    refuse rather than merge ENA samples into curated data -- and refuse before
    writing anything."""
    accession = unique_ena_accession("PRJNA")
    async with postgres_pool.acquire() as conn, conn.transaction():
        native = await create_study(
            conn,
            owner_idx=admin_principal.principal_idx,
            created_by_idx=admin_principal.principal_idx,
            title=f"natively created {accession}",
            bioproject_accession=accession,
        )
    native_idx = native["idx"]

    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, study_idx FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert "not created by an ENA import" in row["failure_reason"]
    # Refused before any write: no sample linked, and no download ticket.
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1", native_idx
        )
        == 0
    )
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
            DOWNLOAD_ENA_STUDY_ACTION_ID,
            DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        )
        == 0
    )

    await _cleanup_study(postgres_pool, accession)


async def test_import_refuses_a_study_no_import_created_matched_by_secondary_accession(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Same guard as `test_import_refuses_a_study_no_import_created`, but the
    native study is matched via ena_study_accession (bioproject_accession
    NULL) rather than bioproject_accession."""
    ena_accession = unique_ena_accession("ERP")
    async with postgres_pool.acquire() as conn, conn.transaction():
        native = await create_study(
            conn,
            owner_idx=admin_principal.principal_idx,
            created_by_idx=admin_principal.principal_idx,
            title=f"natively created {ena_accession}",
            ena_study_accession=ena_accession,
        )
    native_idx = native["idx"]

    fresh_bioproject = unique_ena_accession("PRJEB")
    monkeypatch.setattr(
        _QUERY_STUDY,
        lambda accession: (
            ["study_accession", "secondary_study_accession", "study_title", "status"],
            [(fresh_bioproject, accession, f"title for {accession}", "public")],
        ),
    )

    batch_idx, items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, ena_accession
    )
    batch_cleanup.append(batch_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, study_idx FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert "not created by an ENA import" in row["failure_reason"]
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1", native_idx
        )
        == 0
    )
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
            DOWNLOAD_ENA_STUDY_ACTION_ID,
            DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        )
        == 0
    )

    await _cleanup_study(postgres_pool, ena_accession)


async def test_import_allows_a_study_an_earlier_batch_created(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """The guard must not block the ongoing-bioproject case: an accession a
    previous batch imported is re-importable, which is how a study that gains
    runs over time picks them up."""
    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    rows = await postgres_pool.fetch(
        "SELECT idx, state, study_idx, study_created FROM qiita.ena_import_batch_item"
        " WHERE idx = ANY($1::bigint[]) ORDER BY idx",
        [first_items[0].idx, second_items[0].idx],
    )
    first, second = rows
    assert first["state"] == BatchItemState.DOWNLOADING.value
    assert second["state"] == BatchItemState.DOWNLOADING.value
    assert first["study_idx"] == second["study_idx"]
    # Only the batch that actually created the study records it.
    assert first["study_created"] is True
    assert second["study_created"] is False

    await _cleanup_study(postgres_pool, accession)


async def test_failed_reimport_keeps_the_study_an_earlier_batch_created(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    from qiita_control_plane.ena_import import batch as batch_module

    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)

    async def _boom(*_args, **_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(batch_module, "register_ena_study", _boom)
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    first_study = await postgres_pool.fetchval(
        "SELECT study_idx FROM qiita.ena_import_batch_item WHERE idx = $1", first_items[0].idx
    )
    row = await postgres_pool.fetchrow(
        "SELECT state, study_created, failure_reason FROM qiita.ena_import_batch_item"
        " WHERE idx = $1",
        second_items[0].idx,
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["study_created"] is False
    # The study survives, so the reason must not say it was rolled back.
    assert row["failure_reason"] == "boom"
    assert (
        await postgres_pool.fetchval(
            "SELECT idx FROM qiita.study WHERE bioproject_accession = $1", accession
        )
        == first_study
    )

    await _cleanup_study(postgres_pool, accession)


async def _wait_for_a_study_lock_waiter(postgres_pool, accession: str, task) -> None:
    """Wait until `task` waits on *accession*'s study lock, failing if it ended first.
    The lock's second key is `hashtext(accession)`, as `pg_locks` shows it."""
    key = await postgres_pool.fetchval("SELECT hashtext($1)::oid", accession)
    await asyncio.wait_for(
        until_advisory_lock_awaited(
            postgres_pool, lock_class=STUDY_ACCESSION_LOCK_CLASS, key=key, task=task
        ),
        timeout=10,
    )
    assert not task.done(), "the second import ended without waiting on the study lock"


async def test_study_lock_wait_gives_up_naming_the_accession(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    monkeypatch.setattr(study_module, "STUDY_LOCK_WAIT_TIMEOUT_S", 0.3)
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    async with postgres_pool.acquire() as holder, holder.transaction():
        await holder.execute(
            "SELECT pg_advisory_xact_lock($1, hashtext($2))", STUDY_ACCESSION_LOCK_CLASS, accession
        )
        await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    row = await postgres_pool.fetchrow(
        "SELECT state, study_idx FROM qiita.ena_import_batch_item WHERE idx = $1", items[0].idx
    )
    reason = await postgres_pool.fetchval(
        "SELECT failure_reason FROM qiita.ena_import_batch_item WHERE idx = $1", items[0].idx
    )
    assert row["state"] == BatchItemState.FAILED.value
    assert row["study_idx"] is None
    assert accession in reason
    assert "another import" in reason
    await _assert_no_import_residue(postgres_pool, accession)


@pytest.mark.parametrize("first_import_fails", [True, False])
async def test_concurrent_first_imports_of_one_accession_serialize_on_the_study(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    first_import_fails,
):
    from qiita_control_plane.ena_import import batch as batch_module

    real_register = batch_module.register_ena_study
    entered, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def _gated(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls > 1:
            return await real_register(*args, **kwargs)
        entered.set()
        await release.wait()
        if first_import_fails:
            raise RuntimeError("boom")
        return await real_register(*args, **kwargs)

    monkeypatch.setattr(batch_module, "register_ena_study", _gated)
    accession = unique_ena_accession("PRJNA")
    batch_a, items_a = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_b, items_b = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.extend([batch_a, batch_b])

    task_a = schedule_ena_import_batch(batch_app, items=items_a, principal=admin_principal)
    await entered.wait()
    task_b = schedule_ena_import_batch(batch_app, items=items_b, principal=admin_principal)
    await _wait_for_a_study_lock_waiter(postgres_pool, accession, task_b)
    release.set()
    await asyncio.gather(task_a, task_b)

    rows = {
        r["idx"]: r
        for r in await postgres_pool.fetch(
            "SELECT idx, state, study_idx, study_created FROM qiita.ena_import_batch_item"
            " WHERE idx = ANY($1::bigint[])",
            [items_a[0].idx, items_b[0].idx],
        )
    }
    a, b = rows[items_a[0].idx], rows[items_b[0].idx]
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", accession
        )
        == 1
    )
    assert b["state"] == BatchItemState.DOWNLOADING.value
    if first_import_fails:
        assert a["state"] == BatchItemState.FAILED.value
        assert b["study_created"] is True
    else:
        assert a["state"] == BatchItemState.DOWNLOADING.value
        assert a["study_created"] is True
        assert b["study_created"] is False
        assert a["study_idx"] == b["study_idx"]

    await _cleanup_study(postgres_pool, accession)


async def test_first_imports_of_two_accessions_by_one_submitter_do_not_wait_on_each_other(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A first import holds its study and biosamples uncommitted until registration
    ends, and both name the submitter as owner. A sibling item creating another
    study for the same submitter must not wait for that: in production the wait
    outlasts the pool's command_timeout and fails the sibling."""
    from qiita_control_plane.ena_import import batch as batch_module

    held, other = unique_ena_accession("PRJNA"), unique_ena_accession("PRJNA")
    real_register = batch_module.register_ena_study
    entered, release = asyncio.Event(), asyncio.Event()

    async def _gated(*args, **kwargs):
        if kwargs["study_header"].study_accession == held:
            entered.set()
            await release.wait()
        return await real_register(*args, **kwargs)

    monkeypatch.setattr(batch_module, "register_ena_study", _gated)
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[held, other], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    other_item = next(i for i in items if i.ena_study_accession == other)

    task = schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
    try:
        await asyncio.wait_for(entered.wait(), timeout=10)

        async def _other_settled() -> str:
            while True:
                state = await postgres_pool.fetchval(
                    "SELECT state FROM qiita.ena_import_batch_item WHERE idx = $1",
                    other_item.idx,
                )
                if state in (BatchItemState.DOWNLOADING.value, BatchItemState.FAILED.value):
                    return state
                await asyncio.sleep(0.05)

        assert await asyncio.wait_for(_other_settled(), timeout=10) == (
            BatchItemState.DOWNLOADING.value
        )
    finally:
        release.set()
        await task

    await _cleanup_study(postgres_pool, held)
    await _cleanup_study(postgres_pool, other)


# ---------------------------------------------------------------------------
# Download tickets across re-imports, multi-platform studies, and cancellation.
# ---------------------------------------------------------------------------


def _fake_run_rows(accession: str, runs: list[tuple[str, str]]) -> tuple[list[str], list[tuple]]:
    """One row per `(run_suffix, instrument_platform)`, each with its own sample."""
    _, (template,) = _fake_runs(accession)
    rows = []
    for suffix, platform in runs:
        row = list(template)
        row[0] = f"SRR-{accession}-{suffix}"
        row[1] = f"SRX-{accession}-{suffix}"
        row[2] = f"SAMN-{accession}-{suffix}"
        row[8] = platform
        rows.append(tuple(row))
    return list(_RUN_COLUMNS), rows


async def _item_ticket_idxs(postgres_pool, item_idx: int) -> list[int]:
    return list(
        await postgres_pool.fetchval(
            "SELECT download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
            item_idx,
        )
    )


async def _ticket_restriction(postgres_pool, ticket_idx: int) -> list[str] | None:
    context = await postgres_pool.fetchval(
        "SELECT action_context::text FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        ticket_idx,
    )
    return json.loads(context).get(ENA_RUN_ACCESSIONS_KEY)


async def _ticket_pool_run_accessions(postgres_pool, ticket_idx: int) -> set[str]:
    """The runs the ticket's dispatch would stage, read through the runner's own roster read."""
    row = await postgres_pool.fetchrow(
        "SELECT wt.sequenced_pool_idx, sp.sequencing_run_idx FROM qiita.work_ticket wt"
        " JOIN qiita.sequenced_pool sp ON sp.idx = wt.sequenced_pool_idx"
        " WHERE wt.work_ticket_idx = $1",
        ticket_idx,
    )
    with tempfile.TemporaryDirectory() as workspace:
        staged = await _stage_ena_run_roster(
            postgres_pool,
            row["sequenced_pool_idx"],
            sequencing_run_idx=row["sequencing_run_idx"],
            workspace=Path(workspace),
            ena_run_accessions=await _ticket_restriction(postgres_pool, ticket_idx),
        )
        with duckdb.connect(":memory:") as conn:
            rows = conn.execute(
                f"SELECT ena_run_accession FROM read_parquet('{staged[ENA_RUN_MAP_BINDING]}')"
            ).fetchall()
    return {r[0] for r in rows}


async def test_reimport_puts_new_runs_in_a_new_pool_once_the_old_download_completed(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A completed download will not see runs added to its pool (its roster was
    read at dispatch, and a resubmit would re-register the old reads), so a
    re-import's new runs get their own pool and ticket, and the item reports
    `done` only once that ticket completes too."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    await _store_reads(postgres_pool, admin_principal, f"SRR-{accession}-1")
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        first_ticket,
        WorkTicketState.COMPLETED.value,
    )

    monkeypatch.setattr(
        _QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA"), ("2", "ILLUMINA")])
    )
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    ticket_idxs = await _item_ticket_idxs(postgres_pool, second_items[0].idx)
    assert len(ticket_idxs) == 2
    assert ticket_idxs[0] == first_ticket
    assert await _ticket_pool_run_accessions(postgres_pool, first_ticket) == {f"SRR-{accession}-1"}
    assert await _ticket_pool_run_accessions(postgres_pool, ticket_idxs[1]) == {
        f"SRR-{accession}-2"
    }

    status = await fetch_batch_status(postgres_pool, batch_idx=second_idx)
    assert status.items[0].state == BatchItemState.DOWNLOADING

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_with_no_new_runs_reuses_the_completed_ticket(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    await _store_reads(postgres_pool, admin_principal, f"SRR-{accession}")
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        first_ticket,
        WorkTicketState.COMPLETED.value,
    )

    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    assert await _item_ticket_idxs(postgres_pool, second_items[0].idx) == [first_ticket]
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.sequenced_pool sp"
            " JOIN qiita.sequencing_run sr ON sr.idx = sp.sequencing_run_idx"
            " WHERE sr.instrument_run_id LIKE $1",
            f"{accession}:%",
        )
        == 1
    )
    status = await fetch_batch_status(postgres_pool, batch_idx=second_idx)
    assert status.items[0].state == BatchItemState.DONE

    await _cleanup_study(postgres_pool, accession)


@pytest.mark.parametrize("ended_state", [WorkTicketState.FAILED, WorkTicketState.CANCELLED])
async def test_reimport_resubmits_a_download_that_did_not_complete(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    ended_state,
):
    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    if ended_state is WorkTicketState.FAILED:
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state = $2, failure_type = 'permanent',"
            " failure_stage = 'submission', failure_reason = 'boom'"
            " WHERE work_ticket_idx = $1",
            first_ticket,
            WorkTicketState.FAILED.value,
        )
    else:
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
            first_ticket,
            WorkTicketState.CANCELLED.value,
        )

    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    (second_ticket,) = await _item_ticket_idxs(postgres_pool, second_items[0].idx)
    assert second_ticket != first_ticket
    assert await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        second_ticket,
    ) == await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        first_ticket,
    )

    await _cleanup_study(postgres_pool, accession)


async def test_submit_conflict_reuses_the_ticket_a_concurrent_batch_submitted(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Two batches can both read a pool as uncovered; the second's submit then
    409s and must reuse the first's in-flight ticket, not fail the item. The
    conflict recovery reads that one pool's ticket directly rather than
    re-running the run-wide fetch."""
    from qiita_control_plane.ena_import import batch as batch_module

    accession = unique_ena_accession("PRJNA")
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    expected_pool_idx = await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", first_ticket
    )

    real_fetch = batch_module.fetch_download_pool_states
    reads = 0

    async def stale_first_read(pool_or_conn, sequencing_run_idx):
        nonlocal reads
        reads += 1
        rows = await real_fetch(pool_or_conn, sequencing_run_idx)
        if reads == 1:
            return [{**r, "work_ticket_idx": None, "work_ticket_state": None} for r in rows]
        return rows

    monkeypatch.setattr(batch_module, "fetch_download_pool_states", stale_first_read)

    real_pool_ticket = batch_module.fetch_pool_download_ticket
    pool_ticket_calls: list[int] = []

    async def counting_pool_ticket(pool_or_conn, *, sequenced_pool_idx):
        pool_ticket_calls.append(sequenced_pool_idx)
        return await real_pool_ticket(pool_or_conn, sequenced_pool_idx=sequenced_pool_idx)

    monkeypatch.setattr(batch_module, "fetch_pool_download_ticket", counting_pool_ticket)

    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    # Conflict recovery reads only the conflicted pool, never the run-wide states.
    assert reads == 1
    assert pool_ticket_calls == [expected_pool_idx]
    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, download_work_ticket_idxs"
        " FROM qiita.ena_import_batch_item WHERE idx = $1",
        second_items[0].idx,
    )
    assert item_row["failure_reason"] is None
    assert item_row["state"] == BatchItemState.DOWNLOADING.value
    assert list(item_row["download_work_ticket_idxs"]) == [first_ticket]
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
            DOWNLOAD_ENA_STUDY_ACTION_ID,
            DOWNLOAD_ENA_STUDY_ACTION_VERSION,
        )
        == 1
    )

    await _cleanup_study(postgres_pool, accession)


async def test_platform_whose_runs_all_failed_gets_no_ticket(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A failed platform must neither submit a ticket that can only fail on an empty
    pool nor drag the item to `failed` when the other platform downloads."""
    accession = unique_ena_accession("PRJNA")

    def _runs(a):
        # The nanopore run's platform maps, but its library strategy maps to no
        # prep protocol, so that platform's only run fails.
        cols, (ok_row, bad_row) = _fake_run_rows(
            a, [("ok", "ILLUMINA"), ("bad", "OXFORD_NANOPORE")]
        )
        bad_row = list(bad_row)
        bad_row[_RUN_COLUMNS.index("library_strategy")] = "OTHER"
        bad_row[_RUN_COLUMNS.index("library_source")] = "OTHER"
        return cols, [ok_row, tuple(bad_row)]

    monkeypatch.setattr(_QUERY_RUNS, _runs)
    monkeypatch.setattr(
        _QUERY_ATTRS, lambda a: [(f"SAMN-{a}-ok", {"collection date": ["2020-01-01"]})]
    )
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)

    row = await postgres_pool.fetchrow(
        "SELECT state, download_work_ticket_idxs FROM qiita.ena_import_batch_item WHERE idx = $1",
        items[0].idx,
    )
    assert row["state"] == BatchItemState.DOWNLOADING.value
    (ticket_idx,) = row["download_work_ticket_idxs"]
    assert await _ticket_pool_run_accessions(postgres_pool, ticket_idx) == {f"SRR-{accession}-ok"}

    await _cleanup_study(postgres_pool, accession)


async def test_fetch_batch_status_rolls_up_cancelled_ticket_to_failed(
    postgres_pool, admin_principal, download_ena_study_action, dummy_reference_idx, batch_cleanup
):
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[accession], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    action_id, version = download_ena_study_action
    ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, action_context, state)"
        " VALUES ($1, $2, $3, 'reference'::qiita.scope_target_kind, $4, '{}'::jsonb,"
        "         $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_principal.principal_idx,
        dummy_reference_idx,
        WorkTicketState.CANCELLED.value,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item"
        " SET state = $3, download_work_ticket_idxs = $2"
        " WHERE idx = $1",
        items[0].idx,
        [ticket_idx],
        BatchItemState.DOWNLOADING.value,
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status.items[0].state == BatchItemState.FAILED
    assert f"{ticket_idx} (cancelled)" in status.items[0].failure_reason

    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    )


async def test_redrive_drops_a_ticket_it_replaced(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup
):
    """A ticket that failed before a restart is replaced on re-drive, and must not
    stay on the item to roll it up as `failed` once its replacement completes."""
    accession = unique_ena_accession("PRJNA")
    batch_idx, items = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(batch_idx)
    (failed_ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        failed_ticket,
        WorkTicketState.CANCELLED.value,
    )
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1",
        items[0].idx,
        BatchItemState.REGISTERED.value,
    )

    assert await reconcile_inflight_batches(batch_app) == 1
    await asyncio.gather(*list(batch_app.state.running_ena_import_batches))

    (replacement,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    assert replacement != failed_ticket
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        replacement,
        WorkTicketState.COMPLETED.value,
    )
    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert status.items[0].state == BatchItemState.DONE

    await _cleanup_study(postgres_pool, accession)


# ---------------------------------------------------------------------------
# The concurrency bound is process-wide: three batches scheduled together must
# never together hold more than ENA_IMPORT_STUDY_CONCURRENCY connections.
# ---------------------------------------------------------------------------


async def test_concurrency_bound_is_shared_across_batches(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Three batches scheduled at once are throttled by ONE process-wide limit,
    not one limit per batch. Gated at ticket submission -- the last thing
    `_process_one_study` does -- so the semaphore permit must still be held
    that far into the item's flow, not just across `register_ena_study`."""
    from qiita_control_plane import work_ticket_submit as work_ticket_module

    concurrency = ENA_IMPORT_STUDY_CONCURRENCY
    # A misconfigured `ENA_IMPORT_STUDY_CONCURRENCY` must fail here with a clear message,
    # not as the spare-connection acquire timing out below.
    assert concurrency <= POSTGRES_POOL_MAX_SIZE - 1, (
        f"ENA_IMPORT_STUDY_CONCURRENCY ({concurrency}) leaves the test pool"
        f" (max_size={POSTGRES_POOL_MAX_SIZE}) no spare connection"
    )

    real_submit = work_ticket_module.submit_work_ticket_core
    current_holders = 0
    max_holders = 0
    all_slots_held = asyncio.Event()
    release = asyncio.Event()

    async def _gated_submit_work_ticket_core(*, app, principal, body):
        nonlocal current_holders, max_holders
        async with postgres_pool.acquire():
            current_holders += 1
            max_holders = max(max_holders, current_holders)
            if current_holders == concurrency:
                all_slots_held.set()
            await release.wait()
            current_holders -= 1
        return await real_submit(app=app, principal=principal, body=body)

    monkeypatch.setattr(
        work_ticket_module, "submit_work_ticket_core", _gated_submit_work_ticket_core
    )

    # Fewer items per batch than the concurrency limit, so saturating it draws
    # from more than one batch -- proving the bound is shared, not per-batch --
    # while the total leaves items pending behind the gate.
    items_per_batch = concurrency - 1
    num_batches = 3
    total_items = items_per_batch * num_batches

    batches: list[tuple[int, list, list[str]]] = []
    for _ in range(num_batches):
        accessions = [unique_ena_accession("PRJNA") for _ in range(items_per_batch)]
        batch_idx, items = await create_ena_import_batch(
            postgres_pool, accessions=accessions, principal=admin_principal
        )
        batch_cleanup.append(batch_idx)
        batches.append((batch_idx, items, accessions))

    tasks = [
        schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
        for _, items, _ in batches
    ]

    batch_idxs = [batch_idx for batch_idx, _, _ in batches]
    try:
        # Hang guard only -- the assertions below are what proves the bound.
        await asyncio.wait_for(all_slots_held.wait(), timeout=10)

        assert max_holders == concurrency

        # A saturated pool must still have a spare connection for an unrelated
        # caller -- every query below uses an explicit short timeout so a bound
        # that leaks past the pool's max_size fails fast here instead of hanging
        # the test on an un-timed-out acquire.
        async with postgres_pool.acquire(timeout=2) as conn:
            pending_count = await conn.fetchval(
                "SELECT count(*) FROM qiita.ena_import_batch_item"
                " WHERE batch_idx = ANY($1::bigint[]) AND state = $2",
                batch_idxs,
                BatchItemState.PENDING.value,
            )
        assert pending_count == total_items - concurrency

        async with postgres_pool.acquire(timeout=2) as conn:
            assert await conn.fetchval("SELECT 1") == 1

        release.set()
        await asyncio.gather(*tasks)

        assert max_holders == concurrency

        item_states = await postgres_pool.fetch(
            "SELECT state FROM qiita.ena_import_batch_item WHERE batch_idx = ANY($1::bigint[])",
            batch_idxs,
        )
        assert len(item_states) == total_items
        assert {r["state"] for r in item_states} == {BatchItemState.DOWNLOADING.value}
    finally:
        # Always unblock the gate and let the batch tasks run to completion,
        # even on assertion failure -- otherwise they keep running past the
        # test, and the cleanup below (needed so admin_principal's teardown FK
        # delete doesn't fail against rows a still-running task just wrote)
        # never happens.
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        for _, _, accessions in batches:
            for accession in accessions:
                await _cleanup_study(postgres_pool, accession)


# ---------------------------------------------------------------------------
# ENA availability re-check on re-import: a run Qiita already holds that the
# Portal's fresh response no longer names is checked against the Browser API
# and flagged/cleared; the study itself being absent is a variant of the same
# detection.
# ---------------------------------------------------------------------------


def _empty_study_header(accession: str) -> tuple[list[str], list[tuple]]:
    """Zero rows -- the shape `MiintEnaResolver.resolve_study_header` turns
    into `EnaAccessionNotFoundError`."""
    return ["study_accession", "secondary_study_accession", "study_title", "status"], []


class _FakeAvailabilityClient:
    """Network-free stand-in for `EnaAvailabilityClient`, injected by
    monkeypatching the name `ena_import.batch` imports it under. `results`
    maps run_accession -> the status `check_runs` should report; a lookup for a
    run not in `results` is a test bug (KeyError), not a silent None.

    `raise_after_calls`, if given, lets the first N lookups succeed normally and
    raises on the next one -- for proving a multi-candidate re-import
    writes no flags at all when a later lookup fails, not just the one that
    failed."""

    def __init__(
        self,
        results: dict[str, str | None] | None = None,
        *,
        raises: Exception | None = None,
        raise_after_calls: int | None = None,
    ):
        self._results = results or {}
        self._raises = raises
        self._raise_after_calls = raise_after_calls
        self._calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def check_runs(self, run_accessions: list[str]) -> dict[str, str | None]:
        statuses = {}
        for accession in run_accessions:
            self._calls += 1
            if self._raise_after_calls is not None and self._calls > self._raise_after_calls:
                raise RuntimeError(f"boom after {self._raise_after_calls} lookup(s)")
            if self._raises is not None:
                raise self._raises
            statuses[accession] = self._results[accession]
        return statuses


def _patch_availability_client(monkeypatch, **kwargs):
    monkeypatch.setattr(
        "qiita_control_plane.ena_import.batch.EnaAvailabilityClient",
        lambda: _FakeAvailabilityClient(**kwargs),
    )


async def _ena_status(postgres_pool, run_accession: str) -> str | None:
    return await postgres_pool.fetchval(
        "SELECT ena_status FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        run_accession,
    )


async def test_reimport_flags_a_held_run_the_portal_stopped_returning(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    assert await _ena_status(postgres_pool, held_run) is None

    # The Portal now returns only a new run -- run "1" is a candidate.
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) == "suppressed"
    status = await fetch_batch_status(postgres_pool, batch_idx=second_idx)
    flagged = [o for o in status.items[0].ena_runs if o.run_accession == held_run]
    assert len(flagged) == 1
    assert flagged[0].status == EnaRunRegistrationStatus.FLAGGED_UNAVAILABLE.value
    assert flagged[0].failure_reason == "suppressed"

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_clears_flag_when_public_again(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(
        _QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA"), ("2", "ILLUMINA")])
    )
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed',"
        " ena_availability_checked_at = now()"
        " WHERE ena_run_accession = $1",
        held_run,
    )

    # The Portal reports both runs again -- run "1" reappeared, so its flag clears
    # with no Browser API lookup.
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) is None

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_absent_study_flags_held_runs_and_fails_naming_why(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"

    monkeypatch.setattr(_QUERY_STUDY, lambda a: _empty_study_header(a))
    _patch_availability_client(monkeypatch, results={held_run: "withdrawn"})
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) == "withdrawn"
    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        second_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "held runs re-checked" in item_row["failure_reason"]
    assert held_run in item_row["failure_reason"]

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_availability_check_failure_writes_no_flags(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Any Browser API failure -- a non-200 response or an unparseable body --
    fails the item and leaves every held run's flag exactly as found."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, raises=RuntimeError("boom"))
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) is None
    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        second_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "boom" in item_row["failure_reason"]

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_availability_failure_registers_no_new_run(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A held run's Browser API lookup failing must fail the item before
    `register_ena_study` writes anything -- a new public run the same
    re-import would otherwise register must not land either, or the item's
    audit trail would undercount what was durably written."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    new_run = f"SRR-{accession}-2"

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, raises=RuntimeError("boom"))
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) is None
    assert (
        await postgres_pool.fetchval(
            "SELECT idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1", new_run
        )
        is None
    )
    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason, ena_run_outcomes FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1",
        second_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "boom" in item_row["failure_reason"]
    assert json.loads(item_row["ena_run_outcomes"]) == []

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_held_run_http_500_fails_with_no_flags(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """End-to-end through the real `EnaAvailabilityClient` (no `_FakeAvailabilityClient`
    stand-in): a held run's Browser API summary returning HTTP 500 fails the
    re-import with a clear reason and writes no flag, exactly like any other
    HTTP error -- there is no `not_retrievable` flag to write."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, content=b"{}")

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    monkeypatch.setattr(
        "qiita_control_plane.ena_import.batch.EnaAvailabilityClient",
        lambda: EnaAvailabilityClient(
            http_client=httpx.AsyncClient(
                base_url="https://www.ebi.ac.uk/ena/browser/api",
                transport=httpx.MockTransport(handler),
            )
        ),
    )
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) is None
    item_row = await postgres_pool.fetchrow(
        "SELECT state, failure_reason FROM qiita.ena_import_batch_item WHERE batch_idx = $1",
        second_idx,
    )
    assert item_row["state"] == BatchItemState.FAILED.value
    assert "500" in item_row["failure_reason"]

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_availability_check_partial_failure_writes_no_flags(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Two held runs are candidates; the Browser API check succeeds for the
    first and raises on the second. Neither flag is written -- every lookup
    must succeed before any write lands, not just the ones checked before the
    failure (see `batch._reconcile_held_run_availability`)."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(
        _QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA"), ("2", "ILLUMINA")])
    )
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run_1 = f"SRR-{accession}-1"
    held_run_2 = f"SRR-{accession}-2"

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("3", "ILLUMINA")]))
    _patch_availability_client(
        monkeypatch,
        results={held_run_1: "suppressed", held_run_2: "suppressed"},
        raise_after_calls=1,
    )
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run_1) is None
    assert await _ena_status(postgres_pool, held_run_2) is None
    item_row = await postgres_pool.fetchrow(
        "SELECT state FROM qiita.ena_import_batch_item WHERE batch_idx = $1", second_idx
    )
    assert item_row["state"] == BatchItemState.FAILED.value

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_flagged_run_stays_in_its_pool(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Flagging is a read-time exclusion, not a deletion or retirement -- the
    row and its pool membership are untouched."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    before = await postgres_pool.fetchrow(
        "SELECT idx, sequenced_pool_idx, prep_sample_idx FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = $1",
        held_run,
    )

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    after = await postgres_pool.fetchrow(
        "SELECT idx, sequenced_pool_idx, prep_sample_idx, ena_status FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = $1",
        held_run,
    )
    assert after["idx"] == before["idx"]
    assert after["sequenced_pool_idx"] == before["sequenced_pool_idx"]
    assert after["prep_sample_idx"] == before["prep_sample_idx"]
    assert after["ena_status"] == "suppressed"
    ps_retired = await postgres_pool.fetchval(
        "SELECT retired FROM qiita.prep_sample WHERE idx = $1", after["prep_sample_idx"]
    )
    assert ps_retired is False

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_logs_non_terminal_ticket_for_flagged_run(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    caplog,
):
    """A flagged run is not auto-cancelled; any non-terminal work_ticket
    touching its pool is logged for an operator to act on."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    ticket_state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", first_ticket
    )
    assert ticket_state in NON_TERMINAL_WORK_TICKET_STATES  # precondition: still in flight

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    with caplog.at_level("WARNING"):
        second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert any(
        held_run in record.message and str(first_ticket) in record.message
        for record in caplog.records
    )

    await _cleanup_study(postgres_pool, accession)


async def test_flagged_only_pool_gets_no_download_ticket_in_the_batch_flow(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """`fetch_download_pool_states` (`has_sequenced_sample`) is read per
    sequencing_run, so a re-import that opens a NEW pool for a new run also
    re-reads every OLDER pool sharing that run. A pool whose only sample was
    just flagged must not surface a download ticket in the batch flow -- only
    the new pool's ticket does."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)

    # Run "1" is now a candidate (missing from the Portal); run "2" is new and
    # needs its own pool, since the first pool's ticket (still pending) covers it.
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    second_idx, second_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) == "suppressed"
    ticket_idxs = await _item_ticket_idxs(postgres_pool, second_items[0].idx)
    assert first_ticket not in ticket_idxs
    assert len(ticket_idxs) == 1
    assert await _ticket_pool_run_accessions(postgres_pool, ticket_idxs[0]) == {
        f"SRR-{accession}-2"
    }

    await _cleanup_study(postgres_pool, accession)


async def _item_row(postgres_pool, batch_idx: int):
    return await postgres_pool.fetchrow(
        "SELECT state, failure_reason, ena_run_outcomes FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1",
        batch_idx,
    )


def _outcome_statuses(item_row) -> dict[str, str]:
    return {o["run_accession"]: o["status"] for o in json.loads(item_row["ena_run_outcomes"])}


@pytest.mark.parametrize(
    "portal",
    ["no_runs", "study_not_public", "no_public_runs"],
)
async def test_reimport_early_exit_still_checks_held_runs(
    portal,
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    """Every exit that fails a re-import before registration still re-checks
    the held runs: the Portal drops non-public runs, so "every run suppressed"
    arrives as one of these."""
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"

    if portal == "no_runs":
        monkeypatch.setattr(_QUERY_RUNS, lambda a: (list(_RUN_COLUMNS), []))
    elif portal == "study_not_public":
        monkeypatch.setattr(_QUERY_STUDY, lambda a: _fake_study_header(a, status="suppressed"))
        monkeypatch.setattr(_QUERY_RUNS, lambda a: (list(_RUN_COLUMNS), []))
    else:
        monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_runs(a, status="suppressed"))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) == "suppressed"
    row = await _item_row(postgres_pool, second_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert held_run in row["failure_reason"]
    assert _outcome_statuses(row) == {held_run: "flagged_unavailable"}

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_keeps_flagged_outcomes_when_registration_then_fails(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("2", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})

    async def _boom(*_args, **_kwargs):
        raise RuntimeError("register blew up")

    with monkeypatch.context() as m:
        m.setattr("qiita_control_plane.ena_import.batch.register_ena_study", _boom)
        second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    row = await _item_row(postgres_pool, second_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert "register blew up" in row["failure_reason"]
    assert _outcome_statuses(row) == {held_run: "flagged_unavailable"}

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_tickets_a_held_run_its_completed_download_never_fetched(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """Run 1 was flagged before its pool's download read the roster, the download
    completed without it, and ENA then re-released it. The re-import tickets just
    that run, forced past the completed pool's gate."""
    accession = unique_ena_accession("PRJNA")
    both = lambda a: _fake_run_rows(a, [("1", "ILLUMINA"), ("3", "ILLUMINA")])  # noqa: E731
    monkeypatch.setattr(_QUERY_RUNS, both)
    first_idx, first_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(first_idx)
    run1, run3 = f"SRR-{accession}-1", f"SRR-{accession}-3"
    (ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)

    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("3", "ILLUMINA")]))
    _patch_availability_client(monkeypatch, results={run1: "suppressed"})
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    await _store_reads(postgres_pool, admin_principal, run3)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.COMPLETED.value,
    )

    monkeypatch.setattr(_QUERY_RUNS, both)
    third_idx, third_items = await _drive_one_study(
        batch_app, postgres_pool, admin_principal, accession
    )
    batch_cleanup.append(third_idx)

    assert await _ena_status(postgres_pool, run1) is None
    row = await _item_row(postgres_pool, third_idx)
    assert _outcome_statuses(row) == {
        run1: "skipped_already_present",
        run3: "skipped_already_present",
    }
    (new_ticket,) = await _item_ticket_idxs(postgres_pool, third_items[0].idx)
    assert new_ticket != ticket
    assert await _ticket_restriction(postgres_pool, new_ticket) == [run1]
    assert await _ticket_pool_run_accessions(postgres_pool, new_ticket) == {run1}
    assert await _ticket_pool(postgres_pool, new_ticket) == await _ticket_pool(
        postgres_pool, ticket
    )

    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        new_ticket,
        WorkTicketState.COMPLETED.value,
    )
    await _record_download_failure(postgres_pool, run1)
    counts = await fetch_partial_download_counts(postgres_pool, ticket_idxs=[ticket, new_ticket])
    assert counts == {new_ticket: (1, third_idx)}

    await _cleanup_study(postgres_pool, accession)


async def test_reimport_does_not_clear_a_flag_for_a_run_returned_as_non_public(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    accession = unique_ena_accession("PRJNA")
    monkeypatch.setattr(_QUERY_RUNS, lambda a: _fake_run_rows(a, [("1", "ILLUMINA")]))
    first_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(first_idx)
    held_run = f"SRR-{accession}-1"
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed',"
        " ena_availability_checked_at = now() WHERE ena_run_accession = $1",
        held_run,
    )

    def _runs(a):
        cols, rows = _fake_run_rows(a, [("1", "ILLUMINA"), ("2", "ILLUMINA")])
        status_i = cols.index("status")
        first = list(rows[0])
        first[status_i] = "suppressed"
        return cols, [tuple(first), rows[1]]

    monkeypatch.setattr(_QUERY_RUNS, _runs)
    _patch_availability_client(monkeypatch, results={held_run: "suppressed"})
    second_idx, _ = await _drive_one_study(batch_app, postgres_pool, admin_principal, accession)
    batch_cleanup.append(second_idx)

    assert await _ena_status(postgres_pool, held_run) == "suppressed"

    await _cleanup_study(postgres_pool, accession)


# ---------------------------------------------------------------------------
# Run-list imports
# ---------------------------------------------------------------------------


class _EnaWorld:
    """Network-free ENA keyed on `studies` (study accession -> its run accessions): the
    study-wide seams take a study accession, the run-list seams a list."""

    def __init__(self, monkeypatch, studies: dict[str, list[str]]):
        self.studies = studies
        self.run_calls: list = []
        self.attr_calls: list = []
        monkeypatch.setattr(_QUERY_RUNS, self._runs)
        monkeypatch.setattr(_QUERY_ATTRS, self._attrs)

    @staticmethod
    def sample_of(run: str) -> str:
        return f"SAMN{run[3:]}"

    def _row(self, study: str, run: str) -> tuple:
        _, (template,) = _fake_runs(study)
        row = list(template)
        row[0], row[1], row[2], row[3] = run, f"SRX{run[3:]}", self.sample_of(run), study
        return tuple(row)

    def _runs(self, accession):
        self.run_calls.append(accession)
        if isinstance(accession, str):
            return list(_RUN_COLUMNS), [self._row(accession, r) for r in self.studies[accession]]
        by_run = {r: s for s, runs in self.studies.items() for r in runs}
        return list(_RUN_COLUMNS), [self._row(by_run[r], r) for r in accession if r in by_run]

    def _attrs(self, accession):
        self.attr_calls.append(accession)
        if isinstance(accession, str):
            samples = [self.sample_of(r) for r in self.studies[accession]]
        else:
            samples = accession
        return [(s, {"collection date": ["2020-01-01"]}) for s in samples]


def _runs(count: int) -> list[str]:
    return [unique_ena_accession("SRR") for _ in range(count)]


async def _drive_accessions(batch_app, postgres_pool, admin_principal, batch_cleanup, accessions):
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=accessions, principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
    return batch_idx, items


async def _batch_items(postgres_pool, batch_idx: int):
    return await postgres_pool.fetch(
        "SELECT idx, ena_study_accession, requested_run_accessions, state, failure_reason,"
        "       download_work_ticket_idxs, ena_run_outcomes"
        " FROM qiita.ena_import_batch_item WHERE batch_idx = $1 ORDER BY idx",
        batch_idx,
    )


async def _registered_runs(postgres_pool, runs: list[str]) -> set[str]:
    rows = await postgres_pool.fetch(
        "SELECT ena_run_accession FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = ANY($1::text[])",
        runs,
    )
    return {r["ena_run_accession"] for r in rows}


async def test_create_ena_import_batch_makes_one_ungrouped_item_for_all_runs(
    postgres_pool, admin_principal, batch_cleanup
):
    study = unique_ena_accession("PRJEB")
    r1, r2 = _runs(2)
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[r1, study, r2, r1], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)

    assert [(i.ena_study_accession, i.requested_run_accessions) for i in items] == [
        (study, None),
        (None, [r1, r2]),
    ]
    rows = await _batch_items(postgres_pool, batch_idx)
    assert [i.idx for i in items] == [r["idx"] for r in rows]


@pytest.mark.parametrize("bad", ["SAMEA3610311", "ERX1111111"])
async def test_create_ena_import_batch_rejects_sample_and_experiment_writing_nothing(
    postgres_pool, admin_principal, bad
):
    from qiita_common.insdc_accession import InvalidInsdcAccessionError

    before = await postgres_pool.fetchval("SELECT count(*) FROM qiita.ena_import_batch")
    with pytest.raises(InvalidInsdcAccessionError):
        await create_ena_import_batch(
            postgres_pool, accessions=[unique_ena_accession("SRR"), bad], principal=admin_principal
        )
    assert await postgres_pool.fetchval("SELECT count(*) FROM qiita.ena_import_batch") == before


async def test_run_list_registers_only_the_listed_runs(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    all_runs = _runs(5)
    listed = all_runs[:3]
    _EnaWorld(monkeypatch, {study: all_runs})

    batch_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, listed
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["idx"] == items[0].idx
    assert row["ena_study_accession"] == study
    assert list(row["requested_run_accessions"]) == listed
    assert row["state"] == BatchItemState.DOWNLOADING.value
    assert len(row["download_work_ticket_idxs"]) == 1
    assert await _registered_runs(postgres_pool, all_runs) == set(listed)
    counts = await postgres_pool.fetchrow(
        "SELECT count(DISTINCT b.idx) AS biosamples, count(DISTINCT ps.idx) AS prep_samples,"
        "       count(DISTINCT ss.idx) AS sequenced_samples,"
        "       count(DISTINCT ss.sequenced_pool_idx) AS pools"
        " FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.biosample b ON b.idx = ps.biosample_idx"
        " WHERE ss.ena_run_accession = ANY($1::text[])",
        all_runs,
    )
    assert dict(counts) == {"biosamples": 3, "prep_samples": 3, "sequenced_samples": 3, "pools": 1}

    await _cleanup_study(postgres_pool, study)


async def test_run_list_into_a_study_no_import_created_fails_with_nothing_written(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    async with postgres_pool.acquire() as conn, conn.transaction():
        await create_study(
            conn,
            owner_idx=admin_principal.principal_idx,
            created_by_idx=admin_principal.principal_idx,
            title="native study",
            bioproject_accession=study,
        )

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert "not created by an ENA import" in row["failure_reason"]
    assert await _registered_runs(postgres_pool, runs) == set()

    await _cleanup_study(postgres_pool, study)


async def test_whole_study_import_after_a_run_list_registers_only_the_rest(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    all_runs = _runs(5)
    _EnaWorld(monkeypatch, {study: all_runs})
    first_idx, first_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, all_runs[:3]
    )
    (first_ticket,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    for run in all_runs[:3]:
        await mint_sequence_range(
            postgres_pool,
            prep_sample_idx=await postgres_pool.fetchval(
                "SELECT prep_sample_idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
                run,
            ),
            count=10,
            principal_idx=admin_principal.principal_idx,
            work_ticket_idx=None,
        )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        first_ticket,
        WorkTicketState.COMPLETED.value,
    )

    second_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (row,) = await _batch_items(postgres_pool, second_idx)
    statuses = _outcome_statuses(row)
    assert statuses == {
        **{r: "skipped_already_present" for r in all_runs[:3]},
        **{r: "registered" for r in all_runs[3:]},
    }
    first, second = row["download_work_ticket_idxs"]
    assert first == first_ticket
    assert await _ticket_pool_run_accessions(postgres_pool, second) == set(all_runs[3:])

    await _cleanup_study(postgres_pool, study)


async def test_run_list_across_studies_makes_one_item_per_study_under_one_permit(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The ungrouped item must release its permit before its children need one."""
    study_a, study_b = unique_ena_accession("PRJEB"), unique_ena_accession("PRJEB")
    runs_a, runs_b = _runs(3), _runs(3)
    _EnaWorld(monkeypatch, {study_a: runs_a, study_b: runs_b})
    batch_app.state.ena_import_study_semaphore = asyncio.Semaphore(1)

    batch_idx, items = await asyncio.wait_for(
        _drive_accessions(
            batch_app,
            postgres_pool,
            admin_principal,
            batch_cleanup,
            [runs_a[0], runs_b[0], runs_a[1]],
        ),
        timeout=60,
    )

    rows = await _batch_items(postgres_pool, batch_idx)
    assert [(r["ena_study_accession"], list(r["requested_run_accessions"])) for r in rows] == [
        (study_a, [runs_a[0], runs_a[1]]),
        (study_b, [runs_b[0]]),
    ]
    assert rows[0]["idx"] == items[0].idx
    assert {r["state"] for r in rows} == {BatchItemState.DOWNLOADING.value}
    assert await _registered_runs(postgres_pool, runs_a + runs_b) == {
        runs_a[0],
        runs_a[1],
        runs_b[0],
    }

    await _cleanup_study(postgres_pool, study_a)
    await _cleanup_study(postgres_pool, study_b)


async def test_run_list_with_an_unresolved_run_fails_the_item_and_writes_nothing(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    known = _runs(2)
    unknown = unique_ena_accession("SRR")
    _EnaWorld(monkeypatch, {study: known})

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [known[0], unknown, known[1]]
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == f"run(s) unavailable at ENA: {unknown}"
    assert row["ena_study_accession"] is None
    assert await _registered_runs(postgres_pool, known) == set()
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", study
        )
        == 0
    )


async def test_run_list_where_no_run_resolves_fails_naming_them(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    _EnaWorld(monkeypatch, {})
    unknown = _runs(2)

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, unknown
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert all(r in row["failure_reason"] for r in unknown)


async def test_run_list_with_a_non_public_run_fails_the_item(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    world = _EnaWorld(monkeypatch, {study: runs})
    base_runs = world._runs

    def _one_suppressed(accession):
        columns, rows = base_runs(accession)
        status_i = columns.index("status")
        return columns, [
            (*row[:status_i], "suppressed", *row[status_i + 1 :]) if row[0] == runs[1] else row
            for row in rows
        ]

    monkeypatch.setattr(_QUERY_RUNS, _one_suppressed)

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert runs[1] in row["failure_reason"]
    assert await _registered_runs(postgres_pool, runs) == set()


async def test_run_list_folds_into_a_whole_study_item_of_the_same_accession(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study_a, study_b = unique_ena_accession("PRJEB"), unique_ena_accession("PRJEB")
    runs_a, runs_b = _runs(3), _runs(2)
    _EnaWorld(monkeypatch, {study_a: runs_a, study_b: runs_b})

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study_a, runs_a[0], runs_b[1]]
    )

    rows = await _batch_items(postgres_pool, batch_idx)
    assert [(r["ena_study_accession"], r["requested_run_accessions"]) for r in rows] == [
        (study_a, None),
        (study_b, [runs_b[1]]),
    ]
    assert await _registered_runs(postgres_pool, runs_a + runs_b) == {*runs_a, runs_b[1]}

    await _cleanup_study(postgres_pool, study_a)
    await _cleanup_study(postgres_pool, study_b)


async def test_run_list_wholly_covered_by_whole_study_items_follows_their_downloads(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study, runs[0]]
    )

    whole, ungrouped = await _batch_items(postgres_pool, batch_idx)
    assert whole["state"] == BatchItemState.DOWNLOADING.value
    assert ungrouped["state"] == BatchItemState.DOWNLOADING.value
    assert ungrouped["failure_reason"] is None
    assert ungrouped["download_work_ticket_idxs"] == whole["download_work_ticket_idxs"]

    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = ANY($1::bigint[])",
        list(whole["download_work_ticket_idxs"]),
        WorkTicketState.COMPLETED.value,
    )
    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)
    assert [i.state for i in status.items] == [BatchItemState.DONE, BatchItemState.DONE]

    await _cleanup_study(postgres_pool, study)


async def test_redriving_an_absorbed_run_list_follows_an_item_already_downloading(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study, runs[0]]
    )
    _, ungrouped = await _batch_items(postgres_pool, batch_idx)
    await postgres_pool.execute(
        "UPDATE qiita.ena_import_batch_item SET state = $2, download_work_ticket_idxs = '{}'"
        " WHERE idx = $1",
        ungrouped["idx"],
        BatchItemState.RESOLVING.value,
    )

    await _run_reconcile(batch_app)

    whole, ungrouped = await _batch_items(postgres_pool, batch_idx)
    assert ungrouped["state"] == BatchItemState.DOWNLOADING.value
    assert ungrouped["download_work_ticket_idxs"] == whole["download_work_ticket_idxs"]

    await _cleanup_study(postgres_pool, study)


async def test_run_list_absorbed_by_a_failed_whole_study_item_fails_naming_it(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    async with postgres_pool.acquire() as conn, conn.transaction():
        await create_study(
            conn,
            owner_idx=admin_principal.principal_idx,
            created_by_idx=admin_principal.principal_idx,
            title="native study",
            bioproject_accession=study,
        )

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study, runs[0]]
    )

    whole, ungrouped = await _batch_items(postgres_pool, batch_idx)
    assert whole["state"] == BatchItemState.FAILED.value
    assert ungrouped["state"] == BatchItemState.FAILED.value
    assert ungrouped["failure_reason"] == (
        f"every requested run belongs to a study this batch imports whole, which failed: {study}"
    )

    await _cleanup_study(postgres_pool, study)


async def test_run_list_names_an_exception_raised_without_a_message(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A run-list item that fails on a message-less exception records what it was, as a
    study item does, never an empty failure reason."""

    def _time_out(accessions):
        raise TimeoutError()

    monkeypatch.setattr(_QUERY_RUNS, _time_out)

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, _runs(2)
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == "TimeoutError (no message)"


async def test_absorbed_run_list_names_an_exception_raised_without_a_message(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The same for a run-list item that a whole-study item absorbed, which fails while it
    follows that item's downloads."""
    from qiita_control_plane.ena_import import batch as batch_module

    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[study, runs[0]], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    (run_list_idx,) = [i.idx for i in items if i.ena_study_accession is None]
    mark_downloading = batch_module._mark_item_downloading

    async def _time_out_for_the_run_list(pool, item_idx):
        if item_idx == run_list_idx:
            raise TimeoutError()
        await mark_downloading(pool, item_idx)

    monkeypatch.setattr(batch_module, "_mark_item_downloading", _time_out_for_the_run_list)

    await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)

    whole, ungrouped = await _batch_items(postgres_pool, batch_idx)
    assert whole["state"] == BatchItemState.DOWNLOADING.value
    assert ungrouped["state"] == BatchItemState.FAILED.value
    assert ungrouped["failure_reason"] == "TimeoutError (no message)"

    await _cleanup_study(postgres_pool, study)


async def test_run_list_naming_a_held_run_ena_stopped_returning_fails_it_unflagged(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    world = _EnaWorld(monkeypatch, {study: list(runs)})
    await _drive_accessions(batch_app, postgres_pool, admin_principal, batch_cleanup, [study])
    world.studies[study] = [runs[0]]

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [runs[1]]
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"] == f"run(s) unavailable at ENA: {runs[1]}"
    assert await _ena_status(postgres_pool, runs[1]) is None

    await _cleanup_study(postgres_pool, study)


async def _run_reconcile(batch_app) -> None:
    await reconcile_inflight_batches(batch_app)
    await asyncio.gather(*batch_app.state.running_ena_import_batches)


@pytest.mark.parametrize("stage", ["ungrouped", "split"])
async def test_redriving_a_run_list_batch_adds_no_items(
    stage,
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    study_a, study_b = unique_ena_accession("PRJEB"), unique_ena_accession("PRJEB")
    runs_a, runs_b = _runs(2), _runs(2)
    _EnaWorld(monkeypatch, {study_a: runs_a, study_b: runs_b})
    batch_idx, items = await create_ena_import_batch(
        postgres_pool, accessions=[runs_a[0], runs_b[0]], principal=admin_principal
    )
    batch_cleanup.append(batch_idx)
    if stage == "split":
        await schedule_ena_import_batch(batch_app, items=items, principal=admin_principal)
        await postgres_pool.execute(
            "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE batch_idx = $1",
            batch_idx,
            BatchItemState.PENDING.value,
        )
    await _run_reconcile(batch_app)

    rows = await _batch_items(postgres_pool, batch_idx)
    assert [(r["ena_study_accession"], list(r["requested_run_accessions"])) for r in rows] == [
        (study_a, [runs_a[0]]),
        (study_b, [runs_b[0]]),
    ]
    assert {r["state"] for r in rows} == {BatchItemState.DOWNLOADING.value}
    assert await _registered_runs(postgres_pool, runs_a + runs_b) == {runs_a[0], runs_b[0]}

    await _cleanup_study(postgres_pool, study_a)
    await _cleanup_study(postgres_pool, study_b)


async def _seed_failed_pool_with_one_run(
    batch_app, postgres_pool, admin_principal, batch_cleanup, study, run
):
    """Whole-study import of a one-run study whose download then fails; return its pool idx."""
    batch_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2, failure_type = $3,"
        " failure_stage = $4, failure_reason = 'boom' WHERE work_ticket_idx = $1",
        ticket,
        WorkTicketState.FAILED.value,
        FailureType.PERMANENT.value,
        WorkTicketFailureStage.SUBMISSION.value,
    )
    return await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket
    )


async def test_run_list_tickets_only_the_pools_holding_its_runs(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    first, second = _runs(2)
    world = _EnaWorld(monkeypatch, {study: [first]})
    old_pool = await _seed_failed_pool_with_one_run(
        batch_app, postgres_pool, admin_principal, batch_cleanup, study, first
    )
    run_idx = await postgres_pool.fetchval(
        "SELECT sequencing_run_idx FROM qiita.sequenced_pool WHERE idx = $1", old_pool
    )
    newer_pool = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        admin_principal.principal_idx,
    )
    world.studies[study] = [first, second]

    batch_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [second]
    )

    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    assert await _ticket_pool(postgres_pool, ticket) == newer_pool
    assert await _ticket_pool_run_accessions(postgres_pool, ticket) == {second}

    whole_idx, whole_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    tickets = await _item_ticket_idxs(postgres_pool, whole_items[0].idx)
    assert {await _ticket_pool(postgres_pool, t) for t in tickets} == {old_pool, newer_pool}

    await _cleanup_study(postgres_pool, study)


async def _ticket_pool(postgres_pool, ticket_idx: int) -> int:
    return await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1", ticket_idx
    )


async def test_run_list_into_a_failed_pool_downloads_only_its_own_runs(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    first, second = _runs(2)
    world = _EnaWorld(monkeypatch, {study: [first]})
    old_pool = await _seed_failed_pool_with_one_run(
        batch_app, postgres_pool, admin_principal, batch_cleanup, study, first
    )
    world.studies[study] = [first, second]

    _, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [second]
    )

    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    assert await _ticket_pool(postgres_pool, ticket) == old_pool
    assert await _ticket_pool_run_accessions(postgres_pool, ticket) == {second}

    await _cleanup_study(postgres_pool, study)


async def test_run_list_fetches_attributes_for_its_samples_only(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(4)
    world = _EnaWorld(monkeypatch, {study: runs})

    await _drive_accessions(batch_app, postgres_pool, admin_principal, batch_cleanup, runs[:2])

    (attr_call,) = world.attr_calls
    assert sorted(attr_call) == sorted(world.sample_of(r) for r in runs[:2])
    assert all(isinstance(c, list) for c in world.run_calls)

    await _cleanup_study(postgres_pool, study)


async def test_run_list_leaves_held_runs_outside_its_roster_alone(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(4)
    _EnaWorld(monkeypatch, {study: runs})
    await _drive_accessions(batch_app, postgres_pool, admin_principal, batch_cleanup, [study])
    for run in runs[:2]:
        await postgres_pool.execute(
            "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed',"
            " ena_availability_checked_at = now() WHERE ena_run_accession = $1",
            run,
        )

    def _no_browser_api():
        raise AssertionError("a run list must not query the Browser API")

    monkeypatch.setattr(
        "qiita_control_plane.ena_import.batch.EnaAvailabilityClient", _no_browser_api
    )
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [runs[0]]
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["failure_reason"] is None
    assert await _ena_status(postgres_pool, runs[0]) is None
    assert await _ena_status(postgres_pool, runs[1]) == "suppressed"

    await _cleanup_study(postgres_pool, study)


@pytest.mark.parametrize("gate", ["whole_study", "run_list"])
async def test_run_list_and_whole_study_import_of_one_study_strand_no_run(
    gate,
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    """Whichever import registers first, every run lands once in a ticketed pool."""
    from qiita_control_plane.ena_import import batch as batch_module

    study = unique_ena_accession("PRJEB")
    runs = _runs(5)
    _EnaWorld(monkeypatch, {study: runs})
    gated_len = 5 if gate == "whole_study" else 2
    release = asyncio.Event()
    real_register = batch_module.register_ena_study

    async def _gated_register(pool, **kwargs):
        if len(kwargs["ena_runs"]) == gated_len:
            await release.wait()
        return await real_register(pool, **kwargs)

    monkeypatch.setattr(batch_module, "register_ena_study", _gated_register)

    # The study exists first: an item that creates it registers alone, so only
    # imports into an existing study register concurrently.
    seed_idx, seed_items = await create_ena_import_batch(
        postgres_pool, accessions=[study], principal=admin_principal
    )
    batch_cleanup.append(seed_idx)
    async with postgres_pool.acquire() as conn, conn.transaction():
        seeded = await create_study(
            conn,
            owner_idx=admin_principal.principal_idx,
            created_by_idx=admin_principal.principal_idx,
            title=study,
            bioproject_accession=study,
        )
        await update_ena_import_batch_item_study_created(
            conn, item_idx=seed_items[0].idx, study_idx=seeded["idx"]
        )

    whole_idx, whole_items = await create_ena_import_batch(
        postgres_pool, accessions=[study], principal=admin_principal
    )
    listed_idx, listed_items = await create_ena_import_batch(
        postgres_pool, accessions=runs[:2], principal=admin_principal
    )
    batch_cleanup.extend([whole_idx, listed_idx])
    whole_task = schedule_ena_import_batch(batch_app, items=whole_items, principal=admin_principal)
    listed_task = schedule_ena_import_batch(
        batch_app, items=listed_items, principal=admin_principal
    )
    await (listed_task if gate == "whole_study" else whole_task)
    release.set()
    await asyncio.gather(whole_task, listed_task)

    rows = [
        *await _batch_items(postgres_pool, whole_idx),
        *await _batch_items(postgres_pool, listed_idx),
    ]
    assert {r["state"] for r in rows} == {BatchItemState.DOWNLOADING.value}
    registered = await postgres_pool.fetch(
        "SELECT ena_run_accession, sequenced_pool_idx FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = ANY($1::text[])",
        runs,
    )
    assert sorted(r["ena_run_accession"] for r in registered) == sorted(runs)
    ticketed = {
        r["sequenced_pool_idx"]
        for r in await postgres_pool.fetch(
            "SELECT sequenced_pool_idx FROM qiita.work_ticket WHERE action_id = $1",
            DOWNLOAD_ENA_STUDY_ACTION_ID,
        )
    }
    assert {r["sequenced_pool_idx"] for r in registered} <= ticketed
    staged = [
        await _ticket_pool_run_accessions(postgres_pool, t)
        for t in {t for row in rows for t in row["download_work_ticket_idxs"]}
    ]
    assert sorted(run for roster in staged for run in roster) == sorted(runs)

    await _cleanup_study(postgres_pool, study)


async def test_fetch_batch_status_reports_idx_and_requested_runs(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    batch_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs[:1]
    )

    status = await fetch_batch_status(postgres_pool, batch_idx=batch_idx)

    (item,) = status.items
    assert (item.idx, item.ena_study_accession, item.requested_run_accessions) == (
        items[0].idx,
        study,
        runs[:1],
    )

    await _cleanup_study(postgres_pool, study)


# ---------------------------------------------------------------------------
# Partially landed pools: a recorded download failure rolls the item up to
# completed_partial and shows on the run
# ---------------------------------------------------------------------------

_NO_DATA_REASON = "ENA run: fetch failed (IOException): no sequence data found"


async def _record_download_failure(
    postgres_pool, run_accession: str, failure_type: FailureType = FailureType.PERMANENT
) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample"
        " SET download_failure_reason = $2, download_failure_type = $3"
        " WHERE ena_run_accession = $1",
        run_accession,
        _NO_DATA_REASON,
        failure_type.value,
    )


async def _complete_download_tickets(postgres_pool, batch_idx: int) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = ANY("
        " SELECT unnest(download_work_ticket_idxs) FROM qiita.ena_import_batch_item"
        " WHERE batch_idx = $1)",
        batch_idx,
        WorkTicketState.COMPLETED.value,
    )


async def _store_reads(
    postgres_pool, admin_principal, run_accession: str, *, work_ticket_idx: int | None = None
) -> None:
    prep_sample_idx = await postgres_pool.fetchval(
        "SELECT prep_sample_idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        run_accession,
    )
    await mint_sequence_range(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        count=10,
        principal_idx=admin_principal.principal_idx,
        work_ticket_idx=work_ticket_idx,
    )


@pytest.mark.parametrize("failure_type", list(FailureType))
async def test_completed_download_with_a_recorded_failure_reads_completed_partial(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    failure_type,
):
    study = unique_ena_accession("PRJEB")
    ok_run, bad_run = _runs(2)
    _EnaWorld(monkeypatch, {study: [ok_run, bad_run]})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _complete_download_tickets(postgres_pool, batch_idx)
    await _record_download_failure(postgres_pool, bad_run, failure_type)

    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items

    assert item.state == BatchItemState.COMPLETED_PARTIAL
    assert item.failure_reason == f"{bad_run} ({failure_type.value})"
    by_run = {r.run_accession: r for r in item.ena_runs}
    assert by_run[bad_run].status == EnaRunRegistrationStatus.DOWNLOAD_FAILED.value
    assert by_run[bad_run].failure_reason == _NO_DATA_REASON
    assert by_run[bad_run].failure_type == failure_type
    assert by_run[ok_run].status == EnaRunRegistrationStatus.REGISTERED.value
    assert by_run[ok_run].failure_type is None

    await _cleanup_study(postgres_pool, study)


async def _record_reads_source(postgres_pool, run_accession: str, source, check) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample"
        " SET reads_source = $2, download_integrity_check = $3"
        " WHERE ena_run_accession = $1",
        run_accession,
        source.value,
        check.value,
    )


async def test_each_stored_run_names_the_source_its_reads_came_from(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    """The batch status says where each landed run's reads came from and the check they
    passed, so a landed read set's provenance is readable without the job's logs. A run
    stored before sources were recorded names none, and claims none."""
    study = unique_ena_accession("PRJEB")
    sra_run, ena_run, unrecorded_run = _runs(3)
    _EnaWorld(monkeypatch, {study: [sra_run, ena_run, unrecorded_run]})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    for run in (sra_run, ena_run, unrecorded_run):
        await _store_reads(postgres_pool, admin_principal, run)
    await _complete_download_tickets(postgres_pool, batch_idx)
    await _record_reads_source(
        postgres_pool, sra_run, DownloadSource.SRA, IntegrityCheck.PORTAL_COUNTS
    )
    await _record_reads_source(postgres_pool, ena_run, DownloadSource.ENA, IntegrityCheck.FASTQ_MD5)

    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items

    assert item.state == BatchItemState.DONE
    by_run = {r.run_accession: (r.reads_source, r.download_integrity_check) for r in item.ena_runs}
    assert by_run == {
        sra_run: (DownloadSource.SRA, IntegrityCheck.PORTAL_COUNTS),
        ena_run: (DownloadSource.ENA, IntegrityCheck.FASTQ_MD5),
        unrecorded_run: (None, None),
    }

    await _cleanup_study(postgres_pool, study)


async def test_a_failed_run_whose_range_the_completed_ticket_minted_is_downloaded_again(
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
    tmp_path,
):
    """An earlier attempt minted both ranges; the final attempt's fetch of one failed
    retriably, and persisting that outcome releases its range."""
    study = unique_ena_accession("PRJEB")
    ok_run, bad_run = _runs(2)
    _EnaWorld(monkeypatch, {study: [ok_run, bad_run]})
    batch_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    await _store_reads(postgres_pool, admin_principal, ok_run, work_ticket_idx=ticket)
    await _store_reads(postgres_pool, admin_principal, bad_run, work_ticket_idx=ticket)
    await _complete_download_tickets(postgres_pool, batch_idx)
    bad_psi, pool_idx = await postgres_pool.fetchrow(
        "SELECT prep_sample_idx, sequenced_pool_idx FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = $1",
        bad_run,
    )
    outcomes = tmp_path / "run_outcomes.json"
    outcomes.write_text(
        json.dumps(
            [
                {
                    "prep_sample_idx": bad_psi,
                    "ena_run_accession": bad_run,
                    "failure_reason": _NO_DATA_REASON,
                    "failure_type": FailureType.RETRIABLE.value,
                }
            ]
        )
    )

    await persist_ena_run_outcomes(postgres_pool, pool_idx, outcomes, work_ticket_idx=ticket)

    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items
    assert item.state == BatchItemState.COMPLETED_PARTIAL
    by_run = {r.run_accession: r.status for r in item.ena_runs}
    assert by_run == {
        ok_run: EnaRunRegistrationStatus.REGISTERED.value,
        bad_run: EnaRunRegistrationStatus.DOWNLOAD_FAILED.value,
    }
    sample_idxs = await postgres_pool.fetch(
        "SELECT idx FROM qiita.sequenced_sample WHERE ena_run_accession = ANY($1::text[])",
        [ok_run, bad_run],
    )
    needing = await fetch_runs_needing_download(
        postgres_pool, sequenced_sample_idxs=[r["idx"] for r in sample_idxs]
    )
    assert needing == {pool_idx: [bad_run]}

    await _cleanup_study(postgres_pool, study)


async def test_a_recorded_failure_on_a_run_with_stored_reads_is_ignored(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """A later download that stored the run makes its old failure harmless."""
    study = unique_ena_accession("PRJEB")
    (run,) = _runs(1)
    _EnaWorld(monkeypatch, {study: [run]})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _complete_download_tickets(postgres_pool, batch_idx)
    await _record_download_failure(postgres_pool, run)
    await _store_reads(postgres_pool, admin_principal, run)

    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items

    assert item.state == BatchItemState.DONE
    assert item.failure_reason is None
    assert item.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED.value

    await _cleanup_study(postgres_pool, study)


async def test_partial_item_lists_a_bounded_number_of_failed_runs(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    runs = _runs(23)
    _EnaWorld(monkeypatch, {study: runs})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _complete_download_tickets(postgres_pool, batch_idx)
    for run in runs:
        await _record_download_failure(postgres_pool, run)

    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items

    assert item.state == BatchItemState.COMPLETED_PARTIAL
    assert item.failure_reason.endswith("and 3 more")
    assert item.failure_reason.count(f"({FailureType.PERMANENT.value})") == 20
    assert {r.status for r in item.ena_runs} == {EnaRunRegistrationStatus.DOWNLOAD_FAILED.value}

    await _cleanup_study(postgres_pool, study)


async def test_reimport_of_a_partially_landed_pool_stays_partial_and_is_not_reticketed(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The completed ticket is reused. The failed run has no reads and its pool's
    download completed, but it was fetched and failed, so it is not re-ticketed, and
    the recorded failure replaces `skipped_already_present`."""
    study = unique_ena_accession("PRJEB")
    ok_run, bad_run = _runs(2)
    _EnaWorld(monkeypatch, {study: [ok_run, bad_run]})
    first_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _complete_download_tickets(postgres_pool, first_idx)
    await _store_reads(postgres_pool, admin_principal, ok_run)
    await _record_download_failure(postgres_pool, bad_run)

    second_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (stored,) = await _batch_items(postgres_pool, second_idx)
    assert set(_outcome_statuses(stored).values()) == {"skipped_already_present"}
    (item,) = (await fetch_batch_status(postgres_pool, batch_idx=second_idx)).items
    assert item.state == BatchItemState.COMPLETED_PARTIAL
    by_run = {r.run_accession: r.status for r in item.ena_runs}
    assert by_run == {
        ok_run: EnaRunRegistrationStatus.SKIPPED_ALREADY_PRESENT.value,
        bad_run: EnaRunRegistrationStatus.DOWNLOAD_FAILED.value,
    }

    await _cleanup_study(postgres_pool, study)


async def test_reimport_retickets_a_run_whose_download_failed_retriably(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The pool's completed ticket cannot be redriven, so the retriable run gets a new
    ticket restricted to it, and the run whose failure was permanent stays out."""
    study = unique_ena_accession("PRJEB")
    ok_run, retry_run, permanent_run = _runs(3)
    _EnaWorld(monkeypatch, {study: [ok_run, retry_run, permanent_run]})
    first_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _complete_download_tickets(postgres_pool, first_idx)
    await _store_reads(postgres_pool, admin_principal, ok_run)
    await _record_download_failure(postgres_pool, retry_run, FailureType.RETRIABLE)
    await _record_download_failure(postgres_pool, permanent_run, FailureType.PERMANENT)

    second_idx, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (row,) = await _batch_items(postgres_pool, second_idx)
    assert row["state"] == BatchItemState.DOWNLOADING.value
    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    assert await _ticket_restriction(postgres_pool, ticket) == [retry_run]

    await _cleanup_study(postgres_pool, study)


async def test_run_list_item_is_partial_only_for_a_failed_run_it_asked_for(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """An item absorbed into a whole-study item follows that item's download but
    answers only for its own runs."""
    study = unique_ena_accession("PRJEB")
    asked, other = _runs(2)
    _EnaWorld(monkeypatch, {study: [asked, other]})
    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study, asked]
    )
    await _complete_download_tickets(postgres_pool, batch_idx)

    await _record_download_failure(postgres_pool, other)
    whole, listed = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items
    assert (whole.state, listed.state) == (BatchItemState.COMPLETED_PARTIAL, BatchItemState.DONE)

    await _record_download_failure(postgres_pool, asked)
    whole, listed = (await fetch_batch_status(postgres_pool, batch_idx=batch_idx)).items
    assert (whole.state, listed.state) == (
        BatchItemState.COMPLETED_PARTIAL,
        BatchItemState.COMPLETED_PARTIAL,
    )
    assert listed.failure_reason == f"{asked} ({FailureType.PERMANENT.value})"

    await _cleanup_study(postgres_pool, study)


async def test_fetch_runs_needing_download_excludes_every_run_a_roster_read_would_not_fetch(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    stored, failed, retired, flagged, needed, retriable = _runs(6)
    _EnaWorld(monkeypatch, {study: [stored, failed, retired, flagged, needed, retriable]})
    await _drive_accessions(batch_app, postgres_pool, admin_principal, batch_cleanup, [study])
    await _store_reads(postgres_pool, admin_principal, stored)
    await _record_download_failure(postgres_pool, failed)
    await _record_download_failure(postgres_pool, retriable, FailureType.RETRIABLE)
    await postgres_pool.execute(
        "UPDATE qiita.prep_sample SET retired = true, retired_at = now(),"
        " retired_by_idx = $2, retire_reason = 'test' WHERE idx = ("
        " SELECT prep_sample_idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1)",
        retired,
        admin_principal.principal_idx,
    )
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed',"
        " ena_availability_checked_at = now() WHERE ena_run_accession = $1",
        flagged,
    )
    rows = await postgres_pool.fetch(
        "SELECT idx, sequenced_pool_idx FROM qiita.sequenced_sample"
        " WHERE ena_run_accession = ANY($1::text[])",
        [stored, failed, retired, flagged, needed, retriable],
    )

    result = await fetch_runs_needing_download(
        postgres_pool, sequenced_sample_idxs=[r["idx"] for r in rows]
    )

    assert result == {rows[0]["sequenced_pool_idx"]: sorted([needed, retriable])}

    await _cleanup_study(postgres_pool, study)


def test_reusable_download_ticket_rejects_an_unknown_state():
    ticket = {"work_ticket_idx": 9, "work_ticket_state": "bogus", ENA_RUN_ACCESSIONS_KEY: None}
    with pytest.raises(ValueError, match="bogus"):
        _reusable_download_ticket(ticket, ["a"], sequenced_pool_idx=4)


@pytest.mark.parametrize(
    ("state", "restriction", "needed", "expected"),
    [
        (None, None, ["a"], False),
        (WorkTicketState.FAILED.value, None, ["a"], False),
        (WorkTicketState.CANCELLED.value, ["a"], ["a"], False),
        (WorkTicketState.PENDING.value, None, ["a", "b"], True),
        (WorkTicketState.PROCESSING.value, ["a", "b"], ["a"], True),
        (WorkTicketState.QUEUED.value, ["a"], ["a"], True),
        (WorkTicketState.PENDING.value, ["a"], [], True),
        (WorkTicketState.PENDING.value, ["a"], ["a", "b"], RuntimeError),
        (WorkTicketState.PROCESSING.value, ["b"], ["a"], RuntimeError),
        (WorkTicketState.COMPLETED.value, None, [], True),
        (WorkTicketState.COMPLETED.value, ["a"], [], True),
        (WorkTicketState.COMPLETED.value, None, ["a"], False),
        (WorkTicketState.COMPLETED.value, ["b"], ["a"], False),
        (WorkTicketState.NO_DATA.value, ["b"], ["a"], True),
        (WorkTicketState.NO_DATA.value, None, [], True),
    ],
)
def test_reusable_download_ticket_rule(state, restriction, needed, expected):
    ticket = {"work_ticket_idx": 9, "work_ticket_state": state, ENA_RUN_ACCESSIONS_KEY: restriction}
    if expected is RuntimeError:
        with pytest.raises(RuntimeError, match="sequenced_pool 4 is held by download ticket 9"):
            _reusable_download_ticket(ticket, needed, sequenced_pool_idx=4)
    else:
        assert _reusable_download_ticket(ticket, needed, sequenced_pool_idx=4) is expected


async def _hold_pool_with_a_restricted_ticket(
    batch_app, postgres_pool, admin_principal, batch_cleanup, monkeypatch, listed: int
):
    """A pool holding a run whose download failed, then a run-list import of the last
    `listed` of the study's two runs, which leaves a pending ticket restricted to them.
    Returns (study, runs, that ticket)."""
    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    world = _EnaWorld(monkeypatch, {study: runs[:1]})
    await _seed_failed_pool_with_one_run(
        batch_app, postgres_pool, admin_principal, batch_cleanup, study, runs[0]
    )
    world.studies[study] = runs
    _, items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs[-listed:]
    )
    (ticket,) = await _item_ticket_idxs(postgres_pool, items[0].idx)
    return study, runs, ticket


async def test_whole_study_import_fails_loud_while_another_imports_ticket_holds_its_pool(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study, runs, blocking = await _hold_pool_with_a_restricted_ticket(
        batch_app, postgres_pool, admin_principal, batch_cleanup, monkeypatch, listed=1
    )

    whole_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (row,) = await _batch_items(postgres_pool, whole_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert f"download ticket {blocking}" in row["failure_reason"]
    assert list(row["download_work_ticket_idxs"]) == []

    await _store_reads(postgres_pool, admin_principal, runs[1])
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
        blocking,
        WorkTicketState.COMPLETED.value,
    )
    retry_idx, retry_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (retry,) = await _batch_items(postgres_pool, retry_idx)
    assert retry["state"] == BatchItemState.DOWNLOADING.value
    (ticket,) = await _item_ticket_idxs(postgres_pool, retry_items[0].idx)
    assert ticket != blocking
    assert await _ticket_restriction(postgres_pool, ticket) == [runs[0]]
    assert await _ticket_pool_run_accessions(postgres_pool, ticket) == {runs[0]}

    await _cleanup_study(postgres_pool, study)


@pytest.mark.parametrize("listed", [1, 2], ids=["not_covering", "covering"])
async def test_submit_conflict_with_a_restricted_ticket_reuses_it_only_if_it_covers_the_item(
    listed,
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    from qiita_control_plane.ena_import import batch as batch_module

    study, runs, held = await _hold_pool_with_a_restricted_ticket(
        batch_app, postgres_pool, admin_principal, batch_cleanup, monkeypatch, listed=listed
    )
    real_fetch = batch_module.fetch_download_pool_states
    reads = 0

    async def stale_first_read(pool_or_conn, sequencing_run_idx):
        nonlocal reads
        reads += 1
        rows = await real_fetch(pool_or_conn, sequencing_run_idx)
        if reads == 1:
            return [
                {
                    **r,
                    "work_ticket_idx": None,
                    "work_ticket_state": None,
                    ENA_RUN_ACCESSIONS_KEY: None,
                }
                for r in rows
            ]
        return rows

    monkeypatch.setattr(batch_module, "fetch_download_pool_states", stale_first_read)

    whole_idx, whole_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (row,) = await _batch_items(postgres_pool, whole_idx)
    if listed == 2:
        assert row["state"] == BatchItemState.DOWNLOADING.value
        assert await _item_ticket_idxs(postgres_pool, whole_items[0].idx) == [held]
    else:
        assert row["state"] == BatchItemState.FAILED.value
        assert f"download ticket {held}" in row["failure_reason"]

    await _cleanup_study(postgres_pool, study)


async def test_reimport_after_a_failed_forced_reschedule_is_forced_again(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The completed-pool gate looks for any completed ticket, not the latest, so a
    re-import whose latest ticket failed must still be forced."""
    study = unique_ena_accession("PRJEB")
    stored, missed = _runs(2)
    _EnaWorld(monkeypatch, {study: [stored, missed]})
    first_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    await _store_reads(postgres_pool, admin_principal, stored)
    await _complete_download_tickets(postgres_pool, first_idx)

    _, second_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )
    (forced,) = await _item_ticket_idxs(postgres_pool, second_items[0].idx)
    assert await _ticket_restriction(postgres_pool, forced) == [missed]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2, failure_type = $3,"
        " failure_stage = $4, failure_reason = 'boom' WHERE work_ticket_idx = $1",
        forced,
        WorkTicketState.FAILED.value,
        FailureType.PERMANENT.value,
        WorkTicketFailureStage.SUBMISSION.value,
    )

    third_idx, third_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [study]
    )

    (row,) = await _batch_items(postgres_pool, third_idx)
    assert row["failure_reason"] is None
    (again,) = await _item_ticket_idxs(postgres_pool, third_items[0].idx)
    assert again not in {forced}
    assert await _ticket_restriction(postgres_pool, again) == [missed]

    await _cleanup_study(postgres_pool, study)


async def test_run_list_with_nothing_left_to_download_fails_with_its_own_reason(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    study = unique_ena_accession("PRJEB")
    (run,) = _runs(1)
    _EnaWorld(monkeypatch, {study: [run]})
    await _seed_failed_pool_with_one_run(
        batch_app, postgres_pool, admin_principal, batch_cleanup, study, run
    )
    await _record_download_failure(postgres_pool, run)

    batch_idx, _ = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, [run]
    )

    (row,) = await _batch_items(postgres_pool, batch_idx)
    assert row["state"] == BatchItemState.FAILED.value
    assert row["failure_reason"].startswith("nothing to download: every run this import names")

    await _cleanup_study(postgres_pool, study)


@pytest.mark.parametrize("minted", [True, False], ids=["ranges_minted", "no_ranges"])
async def test_reimport_after_a_failed_ticket_gets_a_new_ticket_even_if_it_minted_ranges(
    minted,
    batch_app,
    postgres_pool,
    admin_principal,
    download_ena_study_action,
    batch_cleanup,
    monkeypatch,
):
    """A failed ticket's range does not mean its reads were registered."""
    study = unique_ena_accession("PRJEB")
    runs = _runs(3)
    _EnaWorld(monkeypatch, {study: runs})
    first_idx, first_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )
    (failed,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2, failure_type = $3,"
        " failure_stage = $4, failure_reason = 'boom' WHERE work_ticket_idx = $1",
        failed,
        WorkTicketState.FAILED.value,
        FailureType.PERMANENT.value,
        WorkTicketFailureStage.SUBMISSION.value,
    )
    if minted:
        for run in runs:
            await _store_reads(postgres_pool, admin_principal, run, work_ticket_idx=failed)

    second_idx, second_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )

    (row,) = await _batch_items(postgres_pool, second_idx)
    assert row["failure_reason"] is None
    (new,) = await _item_ticket_idxs(postgres_pool, second_items[0].idx)
    assert new != failed
    assert await _ticket_restriction(postgres_pool, new) == sorted(runs)

    await _cleanup_study(postgres_pool, study)


async def test_ticket_completing_during_a_reimport_is_reused_not_forced_again(
    batch_app, postgres_pool, admin_principal, download_ena_study_action, batch_cleanup, monkeypatch
):
    """The runs a pool still needs are read with its state, so a ticket that completes
    in between does not get a forced ticket over reads it just registered."""
    from qiita_control_plane.ena_import import batch as batch_module

    study = unique_ena_accession("PRJEB")
    runs = _runs(2)
    _EnaWorld(monkeypatch, {study: runs})
    _, first_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )
    (first,) = await _item_ticket_idxs(postgres_pool, first_items[0].idx)
    real_fetch = batch_module.fetch_download_pool_states
    reads = 0

    async def completing_first_read(pool_or_conn, sequencing_run_idx):
        nonlocal reads
        reads += 1
        if reads == 1:
            for run in runs:
                await _store_reads(postgres_pool, admin_principal, run, work_ticket_idx=first)
            await postgres_pool.execute(
                "UPDATE qiita.work_ticket SET state = $2 WHERE work_ticket_idx = $1",
                first,
                WorkTicketState.COMPLETED.value,
            )
        return await real_fetch(pool_or_conn, sequencing_run_idx)

    monkeypatch.setattr(batch_module, "fetch_download_pool_states", completing_first_read)

    second_idx, second_items = await _drive_accessions(
        batch_app, postgres_pool, admin_principal, batch_cleanup, runs
    )

    assert await _item_ticket_idxs(postgres_pool, second_items[0].idx) == [first]
    (row,) = await _batch_items(postgres_pool, second_idx)
    assert row["failure_reason"] is None

    await _cleanup_study(postgres_pool, study)

"""DB-bound integration tests for /api/v1/work-ticket/*.

Covers submission (with the implicit dispatch fired by the route), the
state-aware /run override, and the dispatch-side recovery helper. The
asyncio task lifecycle itself is covered by tests/test_dispatch.py —
here we patch `_run_and_log` to a no-op so the route returns 202
without actually executing a workflow.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import secrets
import uuid

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.actions import GOLAY_DEMUX_ACTION_ID, GOLAY_DEMUX_FASTQ_ACTION_ID
from qiita_common.api_paths import (
    URL_WORK_TICKET_BY_IDX,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_PREFIX,
    URL_WORK_TICKET_RUN,
    URL_WORK_TICKET_STEP_LOGS,
)
from qiita_common.auth_constants import Scope, SystemRole, TokenOrigin
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    ComputeTarget,
    FailureType,
    MaskDefinitionStatus,
    ReferenceStatus,
    ScopeTargetKind,
    StepProgressState,
    Tier,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.work_ticket_constants import POOL_REMOVAL_RECOVERY

from qiita_control_plane.dispatch import DATA_PLANE_GATE_REASON, build_dispatch_semaphore
from qiita_control_plane.repositories.mask_definition import transition_mask_definition_status
from qiita_control_plane.testing.db_seeds import (
    record_terms_acceptance,
    retire_prep_sample_to_study_link,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_to_study_link,
    seed_sequence_range,
    seed_sequenced_sample_subtype,
    seed_study,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph, teardown_principals
from qiita_control_plane.testing.dispatch import (
    closed_data_plane_gate,
    opened_data_plane_gate,
    wait_until_gated,
)

pytestmark = pytest.mark.db


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
async def stub_compute_backend_client():
    """A non-None object stand-in. The route only checks that
    `app.state.compute_backend_client is not None`; the actual HTTP
    work happens inside `_run_and_log` (which we patch to a no-op).
    Anything truthy works."""
    return object()


@pytest.fixture(autouse=True)
async def _patch_run_and_log(monkeypatch):
    """Replace `_run_and_log` with a no-op so route tests don't fan out
    to the orchestrator. Each test that wants to verify dispatch
    happened can re-patch with a recorder."""

    async def _noop(_app, _idx, **_kwargs):
        return None

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _noop)


@pytest.fixture
async def wt_client(postgres_pool, stub_compute_backend_client, ingest_root):
    """App configured for work-ticket route tests.

    Overrides the Settings `_route_settings` stashes, so it has to carry
    `path_ingest_roots` too — the submit gate refuses an action_context host
    path outside them, and several tests here submit one.
    """
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.oidc_verifier = None
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_ingest_roots=(ingest_root,),
    )
    saved_compute_backend_client = getattr(app.state, "compute_backend_client", None)
    app.state.compute_backend_client = stub_compute_backend_client
    app.state.running_dispatches = set()
    app.state.dispatch_semaphore = build_dispatch_semaphore()
    app.state.data_plane_gate = opened_data_plane_gate()

    created_principals: list[int] = []
    created_tickets: list[int] = []
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        ac._created_principals = created_principals  # type: ignore[attr-defined]
        ac._created_tickets = created_tickets  # type: ignore[attr-defined]
        yield ac

    app.state.compute_backend_client = saved_compute_backend_client
    # Cleanup. work_tickets first (FK to action / reference / principal).
    if created_tickets:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            created_tickets,
        )
    await teardown_principals(postgres_pool, created_principals)

    # Drain any tasks the routes scheduled (the no-op `_run_and_log`
    # finishes quickly, but make sure none leak across tests).
    import asyncio

    pending = list(app.state.running_dispatches)
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


@pytest.fixture
async def admin_token(postgres_pool, wt_client):
    """A throwaway system_admin with the scopes our test action requires."""
    from qiita_control_plane.auth.token import mint_api_token

    email = f"wt-admin-{uuid.uuid4()}@example.com"
    pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, 1) RETURNING idx",
        email,
        SystemRole.SYSTEM_ADMIN,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
        " VALUES ($1, $2, 'X', 'Y', 'Z')",
        pidx,
        email,
    )
    await record_terms_acceptance(postgres_pool, pidx)
    wt_client._created_principals.append(pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="wt-admin",
        scopes=[
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_WRITE,
            Scope.ADMIN_USER,
        ],
        origin=TokenOrigin.CLI,
    )
    return plaintext, pidx


@pytest.fixture
async def regular_token(postgres_pool, wt_client):
    """A throwaway 'user'-role human; for audience-mismatch tests."""
    from qiita_control_plane.auth.token import mint_api_token

    email = f"wt-user-{uuid.uuid4()}@example.com"
    pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, 1) RETURNING idx",
        email,
        SystemRole.USER,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
        " VALUES ($1, $2, 'X', 'Y', 'Z')",
        pidx,
        email,
    )
    await record_terms_acceptance(postgres_pool, pidx)
    wt_client._created_principals.append(pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="wt-user",
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ],
        origin=TokenOrigin.CLI,
    )
    return plaintext, pidx


@pytest.fixture
async def reference_idx(postgres_pool, admin_token):
    """A 'pending' reference owned by the admin principal — the
    scope_target our submission tests aim at. (`pending` here is a
    qiita.reference_status value, distinct from the work_ticket_state
    enum tracked elsewhere in this file.)"""
    _, admin_idx = admin_token
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
        " RETURNING reference_idx",
        f"wt-test-{uuid.uuid4()}",
        admin_idx,
        ReferenceStatus.PENDING.value,
    )
    yield idx
    # work_ticket has FK RESTRICT on reference_idx — drop dependents first.
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", idx)
    await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", idx)


@pytest.fixture
async def prep_sample_idx(postgres_pool, admin_token):
    """A minimal qiita.prep_sample row (the supertype)
    owned by the admin principal, with processing_kind='sequenced'.

    Uses the shared db_seeds composer so this fixture stays in sync with
    every other "I need a sequenced prep_sample" site (route tests,
    repository tests, integration smoke). The sequenced_sample 1:1
    subtype row is intentionally NOT created — the work_ticket scope
    target is the supertype, and the tests here exercise scope/action
    plumbing only (not sequencing-specific fields).

    All seeded rows are cleaned up in reverse-FK order after the test."""
    from qiita_control_plane.testing.db_seeds import (
        seed_biosample_with_sequenced_prep_sample,
    )

    _, admin_idx = admin_token
    biosample_idx, idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=admin_idx
    )
    yield idx
    # The composer used the seeded `short_read_metagenomics` prep_protocol
    # (system-owned), so we don't delete the protocol here.
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE prep_sample_idx = $1", idx)
    await teardown_entity_graph(
        postgres_pool, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[idx]
    )


@pytest.fixture
async def prep_sample_with_pool_item(postgres_pool, prep_sample_idx, admin_token):
    """The shared sequenced prep_sample with its 1:1 sequenced_sample
    subtype attached, carrying a known `sequenced_pool_item_id`. Returns
    `(prep_sample_idx, sequenced_pool_item_id)`.

    The bare `prep_sample_idx` fixture deliberately omits the subtype
    row; this fixture adds the run -> pool -> sequenced_sample chain so
    the work_ticket fastq-filename-prefix gate has a pool item id to
    resolve. Teardown drops the subtype chain in reverse-FK order: the
    pool is this fixture's own to delete and the sequenced_sample
    references it under RESTRICT, so that row goes here rather than
    waiting for the sweep `prep_sample_idx` runs afterwards."""
    from qiita_control_plane.testing.db_seeds import seed_sequenced_sample_subtype

    _, admin_idx = admin_token
    pool_item_id = f"wt-item-{uuid.uuid4()}"
    run_idx, pool_idx, ss_idx = await seed_sequenced_sample_subtype(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=admin_idx,
        sequenced_pool_item_id=pool_item_id,
    )
    yield prep_sample_idx, pool_item_id
    await postgres_pool.execute("DELETE FROM qiita.sequenced_sample WHERE idx = $1", ss_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


_TEST_STEPS = [
    {
        "kind": "step",
        "name": "noop",
        "step_type": "singleton",
        "container": "qiita/noop:1.0.0",
        "entrypoint": "/opt/qiita/noop.sh",
        "inputs": [],
        "outputs": [],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
]


async def _seed_action(
    postgres_pool,
    *,
    context_schema: dict,
    target_kind: str = "reference",
    action_id: str = "wt-test-action",
    scopes: list[str] | None = None,
    target_processing_kinds: list[str] | None = None,
    human_roles: list[str] | None = None,
    mem_ceiling_gb: int = 1,
    steps: list[dict] | None = None,
) -> tuple[str, str]:
    """Insert an enabled action with the given context_schema and
    target_kind. Returns (action_id, version). Caller is responsible
    for cleanup — fixtures wrap this with teardown.

    `target_kind` selects the scope kind the action accepts; `scopes`
    overrides the default scope list (REFERENCE_WRITE) for targets that
    don't fit that grant. `target_processing_kinds` only applies when
    target_kind = 'prep_sample'; left as default-empty otherwise (the
    DB CHECK action_processing_kinds_only_for_prep_sample enforces
    that pairing). `human_roles` overrides the default audience
    ([system_admin]) — pass [user, wet_lab_admin, system_admin] to
    exercise the wider audience the fastq-to-parquet YAML declares.

    Every action here shares one `action_id` and varies only by `version`;
    `action_id` overrides that for a test that needs two distinct ids."""
    version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling,"
        "  success_status, failure_status"
        ") VALUES ($1, $2, $3::qiita.scope_target_kind,"
        "          $4::qiita.processing_kind[], $5::text[], $6::jsonb,"
        f"          $7::jsonb, $8::jsonb, 1, {mem_ceiling_gb}, '1 minute', $9, $10)",
        action_id,
        version,
        target_kind,
        target_processing_kinds or [],
        scopes if scopes is not None else [Scope.REFERENCE_WRITE.value],
        json.dumps(
            {
                "service": False,
                "human_roles": (
                    human_roles if human_roles is not None else [SystemRole.SYSTEM_ADMIN.value]
                ),
            }
        ),
        json.dumps(context_schema),
        json.dumps(steps if steps is not None else _TEST_STEPS),
        "active",
        "failed",
    )
    return action_id, version


# The entries the redrive tests' seeded progress rows were written for: a
# redrive refuses rows that name no entry of the action's steps.
_HASH_LOAD_STEPS = [
    {**_TEST_STEPS[0], "name": "hash"},
    {**_TEST_STEPS[0], "name": "load"},
]


async def _drop_action(postgres_pool, action_id: str, version: str) -> None:
    """Delete dependent work_tickets first (FK RESTRICT), then the action."""
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
        action_id,
        version,
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
        action_id,
        version,
    )


@pytest.fixture
async def reference_action(postgres_pool):
    """An enabled, reference-targeting action requiring system_admin and
    reference:write, with an empty context_schema (accepts any object)
    — matches the admin_token fixture's grant."""
    action_id, version = await _seed_action(postgres_pool, context_schema={})
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def hash_load_action(postgres_pool):
    """`reference_action`, with `hash` and `load` steps for the redrive tests
    that seed progress rows for them."""
    action_id, version = await _seed_action(
        postgres_pool, context_schema={}, steps=_HASH_LOAD_STEPS
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def reference_action_open(postgres_pool):
    """A reference-targeting action with NO scope requirement, an audience
    admitting USER (plus the two admin roles), and a 64 GB mem ceiling. Lets
    the resource_override tests isolate the override's own role gate (a regular
    user clears audience + scope and is stopped only by the override gate) and
    exercise a meaningful below-ceiling override."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="reference",
        scopes=[],
        human_roles=[
            SystemRole.USER.value,
            SystemRole.WET_LAB_ADMIN.value,
            SystemRole.SYSTEM_ADMIN.value,
        ],
        mem_ceiling_gb=64,
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def prep_sample_action(postgres_pool):
    """An enabled, prep_sample-targeting action accepting any context
    object and any processing_kind (target_processing_kinds=[] = "any").
    Reuses the noop step shape so route-side dispatch tests don't fan out
    — `_patch_run_and_log` short-circuits real execution."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="prep_sample",
        # No reference / sample-specific scope exists yet; REFERENCE_WRITE
        # is the closest grant the admin_token fixture carries.
        scopes=[Scope.REFERENCE_WRITE.value],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def sequenced_only_prep_sample_action(postgres_pool):
    """A prep_sample-targeting action that ONLY accepts
    processing_kind='sequenced' — drives the option-(b) check that
    rejects submissions against a non-sequenced prep_sample. Mirrors
    fastq-to-parquet's YAML declaration."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="prep_sample",
        target_processing_kinds=["sequenced"],
        scopes=[Scope.REFERENCE_WRITE.value],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def user_audience_prep_sample_action(postgres_pool):
    """An enabled, prep_sample-targeting action whose audience admits
    USER (plus wet_lab_admin / system_admin) — mirrors the audience
    fastq-to-parquet declares in its YAML. Drives the per-resource
    study-access gate the work_ticket POST applies for prep_sample-
    scoped submissions. Scopes left empty (the gate runs independent of
    scope checks); target_processing_kinds left empty so the test
    doesn't have to wrestle with the kind-match arm too."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="prep_sample",
        scopes=[],
        human_roles=[
            SystemRole.USER.value,
            SystemRole.WET_LAB_ADMIN.value,
            SystemRole.SYSTEM_ADMIN.value,
        ],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def sequenced_pool_for_wt(postgres_pool, admin_token):
    """A bare sequencing_run + sequenced_pool owned by the admin
    principal — the scope_target the bcl-convert-shaped submission tests
    aim at. No sequenced_sample subtype is attached; the work_ticket's
    scope target is the pool itself. Returns
    `(sequencing_run_idx, sequenced_pool_idx)`.

    Teardown is FK-reverse: drop dependent work_tickets, then the pool,
    then the run."""
    _, admin_idx = admin_token
    run_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        f"wt-pool-run-{uuid.uuid4()}",
        admin_idx,
    )
    pool_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
        " VALUES ($1, $2) RETURNING idx",
        run_idx,
        admin_idx,
    )
    yield run_idx, pool_idx
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", pool_idx
    )
    await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


@pytest.fixture
async def sequenced_pool_action(postgres_pool):
    """An enabled, sequenced_pool-targeting action — the bcl-convert
    shape. Empty scopes (bcl-convert declares `scopes: []`) and a
    context_schema requiring an absolute `bcl_input_dir`, mirroring
    workflows/bcl-convert/1.0.0.yaml. Default audience ([system_admin])
    matches the admin_token fixture."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={
            "type": "object",
            "required": ["bcl_input_dir"],
            "properties": {"bcl_input_dir": {"type": "string", "pattern": "^/"}},
        },
        target_kind="sequenced_pool",
        scopes=[],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def block_action(postgres_pool):
    """An enabled, block-targeting action — the read-mask-block shape. Empty
    scopes and any-object context, default audience ([system_admin]) matching
    the admin_token fixture."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="block",
        scopes=[],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def block_for_wt(postgres_pool):
    """A bare qiita.block row with no back-filled work_ticket_idx yet — the
    scope target a block-scoped submission aims at. Returns block_idx.

    Teardown is FK-reverse: drop dependent work_tickets (work_ticket.block_idx
    is a deferred NO ACTION, so the tickets must go first), then the block
    (its block_member rows cascade)."""
    block_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.block (state) VALUES ('pending') RETURNING block_idx"
    )
    yield block_idx
    await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE block_idx = $1", block_idx)
    await postgres_pool.execute("DELETE FROM qiita.block WHERE block_idx = $1", block_idx)


@pytest.fixture
async def prep_sample_with_study_link(postgres_pool, prep_sample_idx, admin_token):
    """The shared sequenced prep_sample plus a non-retired
    `prep_sample_to_study` link against a freshly-seeded study owned by
    the admin principal. Returns `(prep_sample_idx, study_idx,
    study_owner_idx)`. No `study_access` row is seeded by default — the
    test chooses whether to insert a grant.

    The biosample-side link is required by the
    `prep_sample_to_study_reject_without_biosample_link` trigger: a
    `prep_sample_to_study` insert raises unless a non-retired
    `biosample_to_study` already exists on the same study. Without
    this, the fixture's INSERT fails with a confusing RaiseError instead
    of yielding."""
    _, admin_idx = admin_token
    study_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
        " VALUES ($1, $2, $1) RETURNING idx",
        admin_idx,
        f"wt-prep-sample-study-{uuid.uuid4()}",
    )
    # The biosample side has no such trigger; we resolve the prep_sample's
    # biosample via the supertype column and link it to the new study.
    biosample_idx = await postgres_pool.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1",
        prep_sample_idx,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.biosample_to_study (biosample_idx, study_idx, created_by_idx)"
        " VALUES ($1, $2, $3)",
        biosample_idx,
        study_idx,
        admin_idx,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.prep_sample_to_study (prep_sample_idx, study_idx, created_by_idx)"
        " VALUES ($1, $2, $3)",
        prep_sample_idx,
        study_idx,
        admin_idx,
    )

    yield prep_sample_idx, study_idx, admin_idx

    # Just the rows this fixture created: the samples it links are the shared
    # prep_sample fixture's, which tears them down itself.
    await teardown_entity_graph(
        postgres_pool, study_idxs=[study_idx], biosample_idxs=[], prep_sample_idxs=[]
    )


@pytest.fixture
async def user_audience_pool_action(postgres_pool):
    """An enabled, sequenced_pool-targeting action whose audience admits USER, as
    amplicon's does. Drives the pool submit gate; scopes left empty."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={},
        target_kind="sequenced_pool",
        action_id="wt-test-pool-action",
        scopes=[],
        human_roles=[
            SystemRole.USER.value,
            SystemRole.WET_LAB_ADMIN.value,
            SystemRole.SYSTEM_ADMIN.value,
        ],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


@pytest.fixture
async def pool_with_study_link(postgres_pool, prep_sample_with_study_link, admin_token):
    """A pool, created by the admin principal, holding the shared prep_sample,
    which is linked to a study the admin owns. Returns `(sequenced_pool_idx,
    sequencing_run_idx, study_idx, study_owner_idx)`; no study_access row is
    seeded."""
    prep_sample_idx, study_idx, admin_idx = prep_sample_with_study_link
    run_idx, pool_idx, ss_idx = await seed_sequenced_sample_subtype(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=admin_idx,
        sequenced_pool_item_id=f"wt-pool-item-{uuid.uuid4()}",
    )
    yield pool_idx, run_idx, study_idx, admin_idx
    # This fixture deletes its own sequenced_sample here, before the pool it
    # references under RESTRICT, rather than leaving it to the sweep that the shared
    # prep_sample fixture runs afterwards.
    await postgres_pool.execute(
        "DELETE FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", pool_idx
    )
    await postgres_pool.execute("DELETE FROM qiita.sequenced_sample WHERE idx = $1", ss_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


@pytest.fixture
async def second_pool_member(postgres_pool, pool_with_study_link, admin_token):
    """A second prep_sample on `pool_with_study_link`'s pool, linked to a second
    study the admin owns. Returns `(prep_sample_idx, study_idx)`."""
    pool_idx, run_idx, _, admin_idx = pool_with_study_link
    study_idx = await seed_study(
        postgres_pool, owner_idx=admin_idx, title=f"wt-pool-second-{uuid.uuid4()}"
    )
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=admin_idx
    )
    await seed_sequenced_sample_subtype(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=admin_idx,
        sequenced_pool_item_id=f"wt-pool-item-{uuid.uuid4()}",
        sequencing_run_idx=run_idx,
        sequenced_pool_idx=pool_idx,
    )
    await seed_biosample_to_study_link(
        postgres_pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=admin_idx
    )
    await seed_prep_sample_to_study_link(
        postgres_pool,
        prep_sample_idx=prep_sample_idx,
        study_idx=study_idx,
        created_by_idx=admin_idx,
    )
    yield prep_sample_idx, study_idx
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[study_idx],
        biosample_idxs=[biosample_idx],
        prep_sample_idxs=[prep_sample_idx],
    )


@pytest.fixture
async def reference_action_with_schema(postgres_pool):
    """Same shape as `reference_action` but the context_schema requires a
    `sample_count: integer` — drives the 422-on-invalid-context tests."""
    schema = {
        "type": "object",
        "properties": {"sample_count": {"type": "integer"}},
        "required": ["sample_count"],
    }
    action_id, version = await _seed_action(postgres_pool, context_schema=schema)
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


# Helper: the standard request body shape.
def _body(action_id: str, version: str, reference_idx: int, **overrides) -> dict:
    base = {
        "action_id": action_id,
        "action_version": version,
        "scope_target": {"kind": "reference", "reference_idx": reference_idx},
        "action_context": {},
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# POST /api/v1/work-ticket
# ---------------------------------------------------------------------------


async def test_submit_happy_path(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """Successful submission returns 202 + ticket_idx; ticket lands in
    PENDING and dispatch task is registered on app.state."""
    token, _ = admin_token
    action_id, version = reference_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    body = resp.json()
    idx = body["work_ticket_idx"]
    wt_client._created_tickets.append(idx)
    assert body["state"] == WorkTicketState.PENDING.value

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert state == WorkTicketState.PENDING.value


async def test_submit_refused_for_an_account_deleted_meanwhile(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    from qiita_control_plane.testing.principal_delete import respond_during_principal_delete

    token, admin_idx = admin_token
    resp = await respond_during_principal_delete(
        postgres_pool,
        admin_idx,
        lambda: wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(*reference_action, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        ),
    )
    assert resp.status_code == 401, resp.text
    assert not await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE originator_principal_idx = $1", admin_idx
    )


async def test_submit_resets_failed_reference_scope_to_pending(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx
):
    """A fresh submission bound to a reference a prior ticket left at `failed`
    resets it to `pending` before dispatch, so the run's first status PATCH
    (`pending → hashing`) is legal instead of the illegal `failed → hashing`
    that killed the ticket on a `reference load --resume` retry."""
    token, _ = admin_token
    action_id, version = reference_action_open
    # A prior failed run leaves the reference at `failed`.
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.FAILED.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])

    status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    assert status == "pending"


async def test_submit_leaves_non_failed_reference_untouched(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx, caplog
):
    """The dispatch reset only fires from `failed`. A reference in any other
    state (here `active`) is left as-is — the illegal `active → pending` is
    swallowed and logged at WARNING, the submission still 202s, and the status
    is unchanged."""
    token, _ = admin_token
    action_id, version = reference_action_open
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )

    with caplog.at_level(logging.WARNING, logger="qiita_control_plane.work_ticket_submit"):
        resp = await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(action_id, version, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])

    status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    assert status == "active"
    # The swallowed IllegalStatusTransition is surfaced, not silent.
    assert any("not 'failed'" in r.getMessage() for r in caplog.records)


async def test_submit_rolls_back_ticket_if_scope_reset_fails(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx, monkeypatch
):
    """INSERT + the failed→pending reset are one transaction. An UNEXPECTED
    reset failure (not the swallowed IllegalStatusTransition/ReferenceNotFound)
    must roll the new ticket back — never leave a committed-but-undispatched
    PENDING ticket that `_check_disallow_without_delete` would wedge."""
    token, _ = admin_token
    action_id, version = reference_action_open
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.FAILED.value,
    )

    async def _boom(*_args, **_kwargs):
        raise RuntimeError("injected reset failure")

    # Patch the symbol as imported into the submit module (where the gate runs).
    monkeypatch.setattr("qiita_control_plane.work_ticket_submit.transition_reference_status", _boom)

    with pytest.raises(RuntimeError, match="injected reset failure"):
        await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(action_id, version, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        )

    # The INSERT rolled back with the failed reset — no orphan ticket left.
    count = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx
    )
    assert count == 0


async def test_submit_resource_override_persisted(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx
):
    """A wet_lab_admin+ caller's resource_override (<= ceiling) is accepted
    and persisted verbatim on the work_ticket row."""
    token, _ = admin_token
    action_id, version = reference_action_open
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx, resource_override={"mem_gb": 48}),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)
    stored = await postgres_pool.fetchval(
        "SELECT resource_override FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert json.loads(stored) == {"mem_gb": 48}


async def test_submit_resource_override_above_ceiling_422(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx
):
    """An override above the action's mem ceiling is a clean 422 at
    submission, not a ticket that fails later at dispatch."""
    token, _ = admin_token
    action_id, version = reference_action_open
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx, resource_override={"mem_gb": 128}),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    assert "ceiling" in resp.text


async def test_submit_resource_override_requires_admin_403(
    wt_client, postgres_pool, regular_token, reference_action_open, reference_idx
):
    """A regular user who clears the action's audience + (empty) scope is
    still forbidden from setting resource_override — it is gated to
    wet_lab_admin / system_admin regardless of the action's own audience."""
    token, _ = regular_token
    action_id, version = reference_action_open
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx, resource_override={"mem_gb": 16}),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403, resp.text
    assert str(SystemRole.WET_LAB_ADMIN) in resp.text


async def test_submit_prep_sample_scope_persists_idx(
    wt_client,
    postgres_pool,
    admin_token,
    prep_sample_action,
    prep_sample_idx,
):
    """Submitting a prep_sample-scoped ticket round-trips the scope
    kind through the INSERT path: 202 with PENDING, and the persisted
    row carries scope_target_kind='prep_sample' plus the
    prep_sample_idx the body declared (with all other scope arms NULL,
    per the work_ticket_scope_target_consistent CHECK)."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {
                "kind": "prep_sample",
                "prep_sample_idx": prep_sample_idx,
            },
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)

    row = await postgres_pool.fetchrow(
        "SELECT scope_target_kind, study_idx, prep_idx, reference_idx,"
        "       prep_sample_idx, state"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    assert row["scope_target_kind"] == "prep_sample"
    assert row["prep_sample_idx"] == prep_sample_idx
    assert row["study_idx"] is None
    assert row["prep_idx"] is None
    assert row["reference_idx"] is None
    assert row["state"] == WorkTicketState.PENDING.value


async def test_submit_prep_sample_disallow_without_delete(
    wt_client,
    postgres_pool,
    admin_token,
    prep_sample_action,
    prep_sample_idx,
):
    """A second prep_sample submission against the same (action, sample)
    triple while the first is non-terminal must 409 — same
    disallow-without-delete contract reference and study_prep have,
    now exercised through the work_ticket_one_in_flight_per_prep_sample
    partial unique index."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    body = {
        "action_id": action_id,
        "action_version": version,
        "scope_target": {
            "kind": "prep_sample",
            "prep_sample_idx": prep_sample_idx,
        },
        "action_context": {},
    }
    first = await wt_client.post(
        URL_WORK_TICKET_PREFIX, json=body, headers={"Authorization": f"Bearer {token}"}
    )
    assert first.status_code == 202
    wt_client._created_tickets.append(first.json()["work_ticket_idx"])

    second = await wt_client.post(
        URL_WORK_TICKET_PREFIX, json=body, headers={"Authorization": f"Bearer {token}"}
    )
    assert second.status_code == 409, second.text
    assert "in flight" in second.text.lower()


async def test_submit_prep_sample_completed_does_not_block(
    wt_client,
    postgres_pool,
    admin_token,
    prep_sample_action,
    prep_sample_idx,
):
    """A COMPLETED prep_sample ticket does NOT block a fresh submission of the
    same (action, sample) triple — no force, no admin role needed.

    The prep_sample arm of `_check_disallow_without_delete` binds only
    `NON_TERMINAL_WORK_TICKET_STATES`; the COMPLETED gate is sequenced_pool-only.
    `long-read-assembly` has no downstream gate either, so this 202 is what a
    re-run of an already-assembled sample gets.
    """
    token, admin_idx = admin_token
    action_id, version = prep_sample_action

    completed_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, prep_sample_idx, state)"
        " VALUES ($1, $2, $3, 'prep_sample', $4, $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        prep_sample_idx,
        WorkTicketState.COMPLETED.value,
    )
    wt_client._created_tickets.append(completed_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    new_idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(new_idx)
    assert new_idx != completed_idx


async def test_submit_prep_sample_kind_match_passes(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_only_prep_sample_action,
    prep_sample_idx,
):
    """Option (b): a sequenced-only action accepts a sequenced
    prep_sample. The prep_sample fixture seeds processing_kind='sequenced'
    and the action's target_processing_kinds=['sequenced'] — the
    submit-time check fires and passes."""
    token, _ = admin_token
    action_id, version = sequenced_only_prep_sample_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {
                "kind": "prep_sample",
                "prep_sample_idx": prep_sample_idx,
            },
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_prep_sample_kind_check_404_on_missing_prep(
    wt_client,
    admin_token,
    sequenced_only_prep_sample_action,
):
    """A prep_sample-scoped submission against an action that declares
    target_processing_kinds=['sequenced'] returns 404 when the prep_sample
    row doesn't exist. The check fires `SELECT processing_kind FROM
    qiita.prep_sample WHERE idx = $1`, gets NULL, and 404s rather than
    leaking a downstream FK error."""
    token, _ = admin_token
    action_id, version = sequenced_only_prep_sample_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {
                "kind": "prep_sample",
                # Vanishingly unlikely to collide with a real row in the
                # short-lived test DB; the route resolves this against
                # qiita.prep_sample.idx (BIGINT) and 404s on miss.
                "prep_sample_idx": 99_999_999,
            },
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404, resp.text
    assert "prep_sample" in resp.text.lower()


# A real kind-mismatch test (action target_processing_kinds=['sequenced']
# against a prep_sample with processing_kind != 'sequenced') will become
# meaningful when a second qiita.processing_kind enum value lands. Today
# the enum only contains 'sequenced'; every seedable prep_sample matches
# every sequenced-only action by construction, so the negative path
# cannot be exercised without amending the ENUM and a new subtype.


# ---------------------------------------------------------------------------
# Per-resource study-access gate for prep_sample-scoped tickets
# ---------------------------------------------------------------------------


async def test_submit_prep_sample_user_without_admin_tier_403(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
):
    """USER caller submitting against a prep_sample whose only non-retired
    linked study they have no ADMIN access to gets 403 from the new
    per-resource gate. Pins both that the gate runs and that the 403
    detail names the offending study (so a USER caller can ask for
    access by study_idx)."""
    token, _ = regular_token
    action_id, version = user_audience_prep_sample_action
    prep_sample_idx, study_idx, _ = prep_sample_with_study_link

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403, resp.text
    assert f"study {study_idx}" in resp.json()["detail"]


async def test_submit_prep_sample_user_with_admin_tier_passes(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
):
    """USER caller granted Tier.ADMIN on the prep_sample's linked study
    passes the per-resource gate and the submission lands."""
    token, user_idx = regular_token
    action_id, version = user_audience_prep_sample_action
    prep_sample_idx, study_idx, granted_by_idx = prep_sample_with_study_link

    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=granted_by_idx,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_prep_sample_admin_bypasses_study_access(
    wt_client,
    admin_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
):
    """system_admin submits against a prep_sample whose linked study they
    have no `study_access` row on — `require_caller_has_admin_on_all_studies`
    short-circuits on `has_role_at_least(WET_LAB_ADMIN)` before any DB
    lookup runs. Pins the bypass invariant for the wider audience."""
    token, _ = admin_token
    action_id, version = user_audience_prep_sample_action
    prep_sample_idx, _study_idx, _granted_by_idx = prep_sample_with_study_link

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def _submit_pool(
    wt_client, token: str, action, sequenced_pool_idx: int, sequencing_run_idx: int
):
    action_id, version = action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {
                "kind": "sequenced_pool",
                "sequenced_pool_idx": sequenced_pool_idx,
                "sequencing_run_idx": sequencing_run_idx,
            },
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    if resp.status_code == 202:
        wt_client._created_tickets.append(resp.json()["work_ticket_idx"])
    return resp


def _pool_refusal(pool_idx: int, *, no_study_answers: bool) -> str:
    """The pool gate's 403 detail, written out here so a test pins its text."""
    pool_label = f"{ScopeTargetKind.SEQUENCED_POOL.value} {pool_idx}"
    in_use = "prep_samples in use (not retired, not flagged unavailable at ENA)"
    roles = "a wet_lab_admin or a system_admin"
    if no_study_answers:
        return (
            f"{pool_label} has no {in_use}, or has one that is linked to no study: only"
            f" its creator, {roles} may submit on it"
        )
    return (
        f"{pool_label}: only its creator, {roles}, or a caller with admin on every study"
        f" that its {in_use} are linked to may submit on it"
    )


async def test_submit_pool_user_without_admin_on_its_study_is_403(
    wt_client, postgres_pool, regular_token, user_audience_pool_action, pool_with_study_link
):
    """A USER who did not create the pool and is not `admin` on its prep_sample's
    study is refused with a 403 that names only the pool: with no grant, when the
    study is public, and as a `member` of it."""
    token, user_idx = regular_token
    pool_idx, run_idx, study_idx, owner_idx = pool_with_study_link
    refusal = _pool_refusal(pool_idx, no_study_answers=False)

    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    assert (resp.status_code, resp.json()["detail"]) == (403, refusal)

    await postgres_pool.execute(
        "UPDATE qiita.study SET default_tier = $2 WHERE idx = $1", study_idx, Tier.PUBLIC
    )
    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    assert (resp.status_code, resp.json()["detail"]) == (403, refusal)

    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.MEMBER,
        granted_by_idx=owner_idx,
    )
    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    assert (resp.status_code, resp.json()["detail"]) == (403, refusal)


async def _retire(postgres_pool, prep_sample_idx: int, by_idx: int) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.prep_sample SET retired = true, retired_at = now(), retired_by_idx = $2"
        " WHERE idx = $1",
        prep_sample_idx,
        by_idx,
    )


async def _flag_unavailable_at_ena(postgres_pool, prep_sample_idx: int, by_idx: int) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed',"
        " ena_availability_checked_at = now() WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )


# Each condition of ACTIVE_POOL_SAMPLE that takes a prep_sample out of a pool's
# members in use.
_TAKE_OUT_OF_USE = {"retired": _retire, "flagged_unavailable_at_ena": _flag_unavailable_at_ena}


@pytest.mark.parametrize("take_out_of_use", sorted(_TAKE_OUT_OF_USE))
async def test_submit_pool_needs_admin_on_every_study_of_its_active_members(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_pool_action,
    pool_with_study_link,
    second_pool_member,
    take_out_of_use,
):
    """The pool's two prep_samples are in two studies: ADMIN on one is refused.
    Take the second prep_sample out of use (retired, or flagged unavailable at ENA)
    and ADMIN on the first study alone passes, as a pool job does not read it."""
    token, user_idx = regular_token
    pool_idx, run_idx, study_idx, owner_idx = pool_with_study_link
    second_idx, _second_study = second_pool_member
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=owner_idx,
    )

    refused = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    await _TAKE_OUT_OF_USE[take_out_of_use](postgres_pool, second_idx, owner_idx)
    passed = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert refused.status_code == 403, refused.text
    assert passed.status_code == 202, passed.text


async def test_submit_pool_user_with_admin_on_its_study_passes(
    wt_client, postgres_pool, regular_token, user_audience_pool_action, pool_with_study_link
):
    token, user_idx = regular_token
    pool_idx, run_idx, study_idx, owner_idx = pool_with_study_link
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=owner_idx,
    )

    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert resp.status_code == 202, resp.text


async def test_submit_pool_its_creator_passes_without_study_access(
    wt_client, postgres_pool, regular_token, user_audience_pool_action, pool_with_study_link
):
    token, user_idx = regular_token
    pool_idx, run_idx, _, _ = pool_with_study_link
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_pool SET created_by_idx = $2 WHERE idx = $1", pool_idx, user_idx
    )

    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert resp.status_code == 202, resp.text


async def test_submit_pool_with_no_linked_study_is_403_to_all_but_its_creator(
    wt_client, postgres_pool, regular_token, user_audience_pool_action, sequenced_pool_for_wt
):
    """An empty pool has no study whose admin could answer for it: only its
    creator, or a wet_lab_admin+, submits on it."""
    token, user_idx = regular_token
    run_idx, pool_idx = sequenced_pool_for_wt

    refused = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_pool SET created_by_idx = $2 WHERE idx = $1", pool_idx, user_idx
    )
    passed = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert (refused.status_code, refused.json()["detail"]) == (
        403,
        _pool_refusal(pool_idx, no_study_answers=True),
    )
    assert passed.status_code == 202, passed.text


async def test_submit_pool_with_an_unlinked_active_member_is_403_to_all_but_its_creator(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_pool_action,
    pool_with_study_link,
    second_pool_member,
):
    """`admin` on the study of every linked member does not admit a pool that also
    holds an active prep_sample linked to no study: only its creator submits on it."""
    token, user_idx = regular_token
    pool_idx, run_idx, study_idx, owner_idx = pool_with_study_link
    second_idx, second_study = second_pool_member
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=owner_idx,
    )
    await retire_prep_sample_to_study_link(
        postgres_pool, prep_sample_idx=second_idx, study_idx=second_study, retired_by_idx=owner_idx
    )

    refused = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"] == _pool_refusal(pool_idx, no_study_answers=True)

    await postgres_pool.execute(
        "UPDATE qiita.sequenced_pool SET created_by_idx = $2 WHERE idx = $1", pool_idx, user_idx
    )
    passed = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)
    assert passed.status_code == 202, passed.text


async def test_submit_pool_wet_lab_admin_bypasses(
    wt_client, postgres_pool, user_audience_pool_action, sequenced_pool_for_wt
):
    """A wet_lab_admin submits on a pool they did not create and that no study
    answers for, which only the role admits."""
    token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    run_idx, pool_idx = sequenced_pool_for_wt

    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert resp.status_code == 202, resp.text


async def test_submit_pool_system_admin_bypasses(
    wt_client,
    postgres_pool,
    admin_token,
    regular_token,
    user_audience_pool_action,
    sequenced_pool_for_wt,
):
    """A system_admin submits on a pool another user created and that no study
    answers for, which only the role admits."""
    token, _ = admin_token
    _, user_idx = regular_token
    run_idx, pool_idx = sequenced_pool_for_wt
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_pool SET created_by_idx = $2 WHERE idx = $1", pool_idx, user_idx
    )

    resp = await _submit_pool(wt_client, token, user_audience_pool_action, pool_idx, run_idx)

    assert resp.status_code == 202, resp.text


async def test_submit_pool_unknown_pool_is_404(
    wt_client,
    postgres_pool,
    regular_token,
    admin_token,
    user_audience_pool_action,
    pool_with_study_link,
):
    """An unknown pool is a 404 to every caller kind, the roles that bypass the
    study check included."""
    _, run_idx, _, _ = pool_with_study_link
    wet_lab_token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    unknown = 2**62

    answers = {
        role: await _submit_pool(wt_client, token, user_audience_pool_action, unknown, run_idx)
        for role, token in (
            (SystemRole.USER, regular_token[0]),
            (SystemRole.WET_LAB_ADMIN, wet_lab_token),
            (SystemRole.SYSTEM_ADMIN, admin_token[0]),
        )
    }

    assert {role: resp.status_code for role, resp in answers.items()} == {
        SystemRole.USER: 404,
        SystemRole.WET_LAB_ADMIN: 404,
        SystemRole.SYSTEM_ADMIN: 404,
    }


async def test_submit_unknown_action_returns_404(wt_client, admin_token, reference_idx):
    token, _ = admin_token
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body("does-not-exist", "v0", reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404
    assert "not found" in resp.text


async def test_submit_deprecated_action_returns_410(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """An action whose row exists but is `enabled=false` returns HTTP
    410 Gone — distinct from the 404 returned for an unknown
    action_id+version. The distinction lets clients that retry on 404
    stop trying a permanently-deprecated version."""
    from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX

    from qiita_control_plane.actions.sync import AUTO_DEPRECATE_REASON

    token, _ = admin_token
    action_id, version = reference_action

    await postgres_pool.execute(
        "UPDATE qiita.action"
        "   SET enabled = false,"
        "       disabled_at = NOW(),"
        "       disabled_reason = $4,"
        "       disabled_by_idx = $3"
        " WHERE action_id = $1 AND version = $2",
        action_id,
        version,
        SYSTEM_PRINCIPAL_IDX,
        AUTO_DEPRECATE_REASON,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 410
    assert "deprecated" in resp.text


async def test_submit_wrong_role_returns_403(
    wt_client, regular_token, reference_action, reference_idx
):
    """A 'user'-role principal calling a system_admin-only action gets 403."""
    token, _ = regular_token
    action_id, version = reference_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403
    assert "audience" in resp.json()["detail"]


async def test_submit_scope_target_kind_mismatch_returns_422(
    wt_client, admin_token, reference_action
):
    """Action target_kind=reference, body sends study_prep — 422."""
    token, _ = admin_token
    action_id, version = reference_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "study_prep", "study_idx": 1, "prep_idx": 1},
            "action_context": {},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert detail["scope_target_kind"] == "study_prep"
    assert detail["action_target_kind"] == "reference"


async def test_submit_in_flight_blocks_with_409(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """Two consecutive submissions for the same (scope_target, action) →
    second returns 409 with the blocking ticket idx."""
    token, _ = admin_token
    action_id, version = reference_action
    body = _body(action_id, version, reference_idx)
    headers = {"Authorization": f"Bearer {token}"}

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202
    first_idx = first.json()["work_ticket_idx"]
    wt_client._created_tickets.append(first_idx)

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409
    detail = second.json()["detail"]
    assert detail["blocking_work_ticket_idx"] == first_idx


async def test_submit_unique_index_catches_select_race(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, monkeypatch
):
    """If two submissions race past the SELECT-LIMIT-1 fast path, the
    unique partial index `work_ticket_one_in_flight_per_reference` is
    the atomic gate. Simulate the race by short-circuiting the SELECT
    check to a no-op so both submissions reach INSERT; the second one
    must hit the constraint and surface as 409."""
    token, _ = admin_token
    action_id, version = reference_action
    body = _body(action_id, version, reference_idx)
    headers = {"Authorization": f"Bearer {token}"}

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202
    wt_client._created_tickets.append(first.json()["work_ticket_idx"])

    async def _noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(
        "qiita_control_plane.work_ticket_submit._check_disallow_without_delete",
        _noop,
    )

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409
    assert "in flight" in second.json()["detail"]["reason"]


def _sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir, **overrides):
    base = {
        "action_id": action_id,
        "action_version": version,
        "scope_target": {
            "kind": "sequenced_pool",
            "sequenced_pool_idx": pool_idx,
            "sequencing_run_idx": run_idx,
        },
        "action_context": {"bcl_input_dir": ingest_dir("runs/240101_M00001_0001_000000000-ABCDE")},
    }
    base.update(overrides)
    return base


async def test_submit_sequenced_pool_scope_round_trips_both_idxs(
    wt_client, postgres_pool, admin_token, sequenced_pool_action, sequenced_pool_for_wt, ingest_dir
):
    """A sequenced_pool-scoped submission (the bcl-convert shape) persists
    sequenced_pool_idx with every other scope arm NULL, and a GET round-
    trips the full scope_target — including the parent sequencing_run_idx,
    which the table does not store on the work_ticket row but the GET route
    reconstructs via the LEFT JOIN onto sequenced_pool."""
    token, _ = admin_token
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    headers = {"Authorization": f"Bearer {token}"}

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir),
        headers=headers,
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)

    # Persisted row: sequenced_pool_idx set, every other scope arm NULL
    # (per the work_ticket_scope_target_consistent CHECK).
    row = await postgres_pool.fetchrow(
        "SELECT scope_target_kind, study_idx, prep_idx, reference_idx,"
        "       prep_sample_idx, sequenced_pool_idx, state"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    assert row["scope_target_kind"] == "sequenced_pool"
    assert row["sequenced_pool_idx"] == pool_idx
    assert row["study_idx"] is None
    assert row["prep_idx"] is None
    assert row["reference_idx"] is None
    assert row["prep_sample_idx"] is None
    assert row["state"] == WorkTicketState.PENDING.value

    # GET round-trips both idxs — run_idx comes back via the JOIN, not a
    # stored work_ticket column.
    got = await wt_client.get(URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx), headers=headers)
    assert got.status_code == 200, got.text
    assert got.json()["scope_target"] == {
        "kind": "sequenced_pool",
        "sequenced_pool_idx": pool_idx,
        "sequencing_run_idx": run_idx,
    }


async def test_submit_sequenced_pool_disallow_without_delete(
    wt_client, admin_token, sequenced_pool_action, sequenced_pool_for_wt, ingest_dir
):
    """A second sequenced_pool submission against the same (action, pool)
    while the first is non-terminal must 409 via the SELECT-side
    disallow-without-delete check, naming the blocking ticket idx."""
    token, _ = admin_token
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    headers = {"Authorization": f"Bearer {token}"}
    body = _sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir)

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202, first.text
    first_idx = first.json()["work_ticket_idx"]
    wt_client._created_tickets.append(first_idx)

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409, second.text
    detail = second.json()["detail"]
    assert detail["blocking_work_ticket_idx"] == first_idx


async def test_submit_sequenced_pool_completed_blocks_without_force(
    wt_client, postgres_pool, admin_token, sequenced_pool_action, sequenced_pool_for_wt, ingest_dir
):
    """A re-submit over an already-COMPLETED pool ticket is refused (409)
    without force — a re-run would re-register the pool's reads into the lake.
    The 409 names the blocking COMPLETED ticket and points at the override."""
    token, admin_idx = admin_token
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    headers = {"Authorization": f"Bearer {token}"}

    completed_idx = await _insert_pool_ticket(
        postgres_pool, action_id, version, admin_idx, pool_idx, WorkTicketState.COMPLETED
    )
    wt_client._created_tickets.append(completed_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir),
        headers=headers,
    )
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["blocking_work_ticket_idx"] == completed_idx
    assert "COMPLETED" in detail["reason"]
    assert "force" in detail["reason"]


async def test_submit_sequenced_pool_completed_force_allows(
    wt_client, postgres_pool, admin_token, sequenced_pool_action, sequenced_pool_for_wt, ingest_dir
):
    """force=true (here a system_admin) intentionally re-submits over a
    COMPLETED pool ticket: 202 with a fresh PENDING ticket alongside the
    COMPLETED one."""
    token, admin_idx = admin_token
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    headers = {"Authorization": f"Bearer {token}"}

    completed_idx = await _insert_pool_ticket(
        postgres_pool, action_id, version, admin_idx, pool_idx, WorkTicketState.COMPLETED
    )
    wt_client._created_tickets.append(completed_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir, force=True),
        headers=headers,
    )
    assert resp.status_code == 202, resp.text
    new_idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(new_idx)
    assert new_idx != completed_idx


async def _insert_pool_ticket(
    postgres_pool, action_id, version, principal_idx, pool_idx, state: WorkTicketState
) -> int:
    """Insert a sequenced_pool work_ticket in `state` directly, bypassing submit;
    returns its idx."""
    return await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, sequenced_pool_idx, state)"
        " VALUES ($1, $2, $3, $4::qiita.scope_target_kind, $5, $6::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        principal_idx,
        ScopeTargetKind.SEQUENCED_POOL.value,
        pool_idx,
        state.value,
    )


@pytest.fixture
async def two_demux_actions(postgres_pool):
    """golay-demux and golay-demux-fastq, each at a fresh version, in the
    sequenced_pool shape of `sequenced_pool_action`."""
    seeded = [
        await _seed_action(
            postgres_pool,
            context_schema={
                "type": "object",
                "required": ["bcl_input_dir"],
                "properties": {"bcl_input_dir": {"type": "string", "pattern": "^/"}},
            },
            target_kind="sequenced_pool",
            action_id=action_id,
            scopes=[],
        )
        for action_id in (GOLAY_DEMUX_ACTION_ID, GOLAY_DEMUX_FASTQ_ACTION_ID)
    ]
    yield seeded
    for action_id, version in seeded:
        await _drop_action(postgres_pool, action_id, version)


@pytest.mark.parametrize(
    ("state", "force"),
    [(WorkTicketState.COMPLETED, False), (WorkTicketState.PENDING, True)],
    ids=["completed", "in-flight-even-forced"],
)
async def test_submit_a_second_demux_action_on_a_pool_is_refused(
    wt_client,
    postgres_pool,
    admin_token,
    two_demux_actions,
    sequenced_pool_for_wt,
    ingest_dir,
    state,
    force,
):
    """A golay-demux ticket on the pool (COMPLETED, or in flight) refuses a
    golay-demux-fastq submit for the same pool: the demux actions gate as one."""
    token, admin_idx = admin_token
    (first_id, first_version), (second_id, second_version) = two_demux_actions
    run_idx, pool_idx = sequenced_pool_for_wt
    blocking_idx = await _insert_pool_ticket(
        postgres_pool, first_id, first_version, admin_idx, pool_idx, state
    )
    wt_client._created_tickets.append(blocking_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_sequenced_pool_body(
            second_id, second_version, pool_idx, run_idx, ingest_dir, force=force
        ),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["blocking_work_ticket_idx"] == blocking_idx
    assert GOLAY_DEMUX_FASTQ_ACTION_ID in detail["reason"]


@pytest.mark.parametrize("state", [WorkTicketState.COMPLETED, WorkTicketState.PENDING])
async def test_submit_a_non_demux_pool_action_over_a_demux_ticket_is_accepted(
    wt_client,
    postgres_pool,
    admin_token,
    two_demux_actions,
    sequenced_pool_action,
    sequenced_pool_for_wt,
    ingest_dir,
    state,
):
    """A demux ticket on the pool does not block a pool action outside the demux
    set: only the demux actions gate as one."""
    token, admin_idx = admin_token
    (demux_id, demux_version), _ = two_demux_actions
    other_id, other_version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    demux_idx = await _insert_pool_ticket(
        postgres_pool, demux_id, demux_version, admin_idx, pool_idx, state
    )
    wt_client._created_tickets.append(demux_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_sequenced_pool_body(other_id, other_version, pool_idx, run_idx, ingest_dir),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_force_requires_admin_403(
    wt_client, regular_token, reference_action_open, reference_idx
):
    """force is privileged regardless of the action's audience: a regular user
    who clears audience + (empty) scope is still 403'd for force=true — mirrors
    the resource_override gate."""
    token, _ = regular_token
    action_id, version = reference_action_open
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx, force=True),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403, resp.text
    assert str(SystemRole.WET_LAB_ADMIN) in resp.text


async def test_submit_force_noop_on_non_pool_scope(
    wt_client, admin_token, reference_action, reference_idx
):
    """An authorized force=true is a no-op outside the sequenced_pool COMPLETED
    gate: an admin submitting a reference action with force=true still gets a
    clean 202 (the flag changes nothing for non-pool scopes)."""
    token, _ = admin_token
    action_id, version = reference_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx, force=True),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_sequenced_pool_unique_index_catches_select_race(
    wt_client, admin_token, sequenced_pool_action, sequenced_pool_for_wt, monkeypatch, ingest_dir
):
    """The atomic gate for a sequenced_pool double-submit is the partial
    unique index `work_ticket_one_in_flight_per_sequenced_pool`. Short-
    circuit the SELECT-side check so both submissions reach INSERT; the
    second must trip the constraint and surface as the same 409 the
    SELECT path returns."""
    token, _ = admin_token
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = sequenced_pool_for_wt
    headers = {"Authorization": f"Bearer {token}"}
    body = _sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir)

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202, first.text
    wt_client._created_tickets.append(first.json()["work_ticket_idx"])

    async def _noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(
        "qiita_control_plane.work_ticket_submit._check_disallow_without_delete",
        _noop,
    )

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409, second.text
    assert "in flight" in second.json()["detail"]["reason"]


# ---------------------------------------------------------------------------
# block scope target (bulk-block read-mask)
# ---------------------------------------------------------------------------


def _block_body(action_id, version, block_idx, **overrides):
    base = {
        "action_id": action_id,
        "action_version": version,
        "scope_target": {"kind": "block", "block_idx": block_idx},
        "action_context": {},
    }
    base.update(overrides)
    return base


async def test_submit_block_scope_round_trips(
    wt_client, postgres_pool, admin_token, block_action, block_for_wt
):
    """A block-scoped submission persists block_idx with every other scope arm
    NULL (per work_ticket_scope_target_consistent), and a GET round-trips the
    block scope_target."""
    token, _ = admin_token
    action_id, version = block_action
    block_idx = block_for_wt
    headers = {"Authorization": f"Bearer {token}"}

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_block_body(action_id, version, block_idx),
        headers=headers,
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)

    row = await postgres_pool.fetchrow(
        "SELECT scope_target_kind, study_idx, prep_idx, reference_idx,"
        "       prep_sample_idx, sequenced_pool_idx, block_idx, state"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    assert row["scope_target_kind"] == "block"
    assert row["block_idx"] == block_idx
    assert row["study_idx"] is None
    assert row["prep_idx"] is None
    assert row["reference_idx"] is None
    assert row["prep_sample_idx"] is None
    assert row["sequenced_pool_idx"] is None
    assert row["state"] == WorkTicketState.PENDING.value

    got = await wt_client.get(URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx), headers=headers)
    assert got.status_code == 200, got.text
    assert got.json()["scope_target"] == {"kind": "block", "block_idx": block_idx}


async def test_submit_block_disallow_without_delete(
    wt_client, admin_token, block_action, block_for_wt
):
    """A second block submission against the same (action, block) while the
    first is non-terminal must 409 via the SELECT-side disallow-without-delete
    check, naming the blocking ticket idx."""
    token, _ = admin_token
    action_id, version = block_action
    block_idx = block_for_wt
    headers = {"Authorization": f"Bearer {token}"}
    body = _block_body(action_id, version, block_idx)

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202, first.text
    first_idx = first.json()["work_ticket_idx"]
    wt_client._created_tickets.append(first_idx)

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409, second.text
    assert second.json()["detail"]["blocking_work_ticket_idx"] == first_idx


async def test_submit_block_distinct_blocks_allowed(
    wt_client, postgres_pool, admin_token, block_action, block_for_wt
):
    """The in-flight gate is per-block: a second, distinct block submits
    cleanly alongside a non-terminal ticket for the first block."""
    token, _ = admin_token
    action_id, version = block_action
    first_block = block_for_wt
    headers = {"Authorization": f"Bearer {token}"}

    first = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_block_body(action_id, version, first_block),
        headers=headers,
    )
    assert first.status_code == 202, first.text
    wt_client._created_tickets.append(first.json()["work_ticket_idx"])

    second_block = await postgres_pool.fetchval(
        "INSERT INTO qiita.block (state) VALUES ('pending') RETURNING block_idx"
    )
    try:
        second = await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_block_body(action_id, version, second_block),
            headers=headers,
        )
        assert second.status_code == 202, second.text
        wt_client._created_tickets.append(second.json()["work_ticket_idx"])
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE block_idx = $1", second_block
        )
        await postgres_pool.execute("DELETE FROM qiita.block WHERE block_idx = $1", second_block)


async def test_submit_block_unique_index_catches_select_race(
    wt_client, admin_token, block_action, block_for_wt, monkeypatch
):
    """The atomic gate for a block double-submit is the partial unique index
    work_ticket_one_in_flight_per_block. Short-circuit the SELECT-side check so
    both submissions reach INSERT; the second must trip the constraint and
    surface as the same 409 the SELECT path returns."""
    token, _ = admin_token
    action_id, version = block_action
    block_idx = block_for_wt
    headers = {"Authorization": f"Bearer {token}"}
    body = _block_body(action_id, version, block_idx)

    first = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert first.status_code == 202, first.text
    wt_client._created_tickets.append(first.json()["work_ticket_idx"])

    async def _noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(
        "qiita_control_plane.work_ticket_submit._check_disallow_without_delete",
        _noop,
    )

    second = await wt_client.post(URL_WORK_TICKET_PREFIX, json=body, headers=headers)
    assert second.status_code == 409, second.text
    assert "in flight" in second.json()["detail"]["reason"]


async def test_submit_valid_context_against_schema(
    wt_client,
    postgres_pool,
    admin_token,
    reference_action_with_schema,
    reference_idx,
):
    """Submission whose action_context satisfies the action's
    context_schema lands in PENDING (no 422)."""
    token, _ = admin_token
    action_id, version = reference_action_with_schema
    body = _body(action_id, version, reference_idx, action_context={"sample_count": 12})
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=body,
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_invalid_context_returns_422_with_errors_list(
    wt_client, admin_token, reference_action_with_schema, reference_idx
):
    """Submission whose action_context fails the schema returns 422
    with a structured `errors` list — every violation reported, not
    just the first."""
    token, _ = admin_token
    action_id, version = reference_action_with_schema
    # `sample_count` is required and must be an integer; provide neither.
    body = _body(action_id, version, reference_idx, action_context={"unrelated": "value"})
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=body,
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == "action_context does not match action.context_schema"
    assert isinstance(detail["errors"], list)
    assert len(detail["errors"]) >= 1
    # Each error has the documented shape.
    err = detail["errors"][0]
    assert "path" in err
    assert "message" in err
    assert "schema_path" in err


async def test_submit_invalid_context_type_returns_422(
    wt_client, admin_token, reference_action_with_schema, reference_idx
):
    """`sample_count: "twelve"` (string instead of integer) → 422 with a
    type-mismatch error pointing at /sample_count."""
    token, _ = admin_token
    action_id, version = reference_action_with_schema
    body = _body(
        action_id,
        version,
        reference_idx,
        action_context={"sample_count": "twelve"},
    )
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=body,
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422
    errs = resp.json()["detail"]["errors"]
    paths = {e["path"] for e in errs}
    assert "/sample_count" in paths


# ---------------------------------------------------------------------------
# ingest-path gate: naming a host path is wet_lab_admin+, and the path must
# resolve under a configured PATH_INGEST_ROOTS entry.
# ---------------------------------------------------------------------------


async def test_submit_host_path_by_user_returns_403(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
    ingest_file,
):
    """A USER who clears the action's audience AND the study-access gate is
    still refused when the action_context names a host path: the path is
    re-opened later under the job account, so naming one reaches every file
    that account can read. The detail names the upload handle to use instead."""
    token, user_idx = regular_token
    action_id, version = user_audience_prep_sample_action
    prep_sample_idx, study_idx, granted_by_idx = prep_sample_with_study_link
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=granted_by_idx,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": ingest_file("sample_R1.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403, resp.text
    detail = resp.json()["detail"]
    assert str(SystemRole.WET_LAB_ADMIN) in detail["reason"]
    assert detail["context_keys"] == ["fastq_path"]
    assert detail["upload_instead"] == ["fastq_upload_idx"]


async def test_submit_upload_handle_by_user_passes(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
):
    """The same USER submitting an upload handle instead of a path clears the
    gate — the handle is the route left open to them."""
    token, user_idx = regular_token
    action_id, version = user_audience_prep_sample_action
    prep_sample_idx, study_idx, granted_by_idx = prep_sample_with_study_link
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=granted_by_idx,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_upload_idx": 1},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_host_path_outside_ingest_root_returns_422(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item
):
    """The laptop-path case the gate exists for: an absolute path that resolves
    on the submitting machine but sits outside every configured root is refused
    at submit, naming the roots, instead of failing inside a job hours later."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": f"/home/me/{pool_item_id}_R1.fastq"},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert detail["errors"][0]["context_key"] == "fastq_path"
    assert "outside every configured ingest root" in detail["errors"][0]["reason"]
    assert detail["ingest_roots"]


async def test_submit_missing_host_path_returns_422(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_root
):
    """A typo'd path inside the root is caught at submit too — the second of the
    gate's two rules."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": str(ingest_root / f"{pool_item_id}_typo.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["errors"][0]["reason"] == "host path does not exist"


async def test_submit_reports_every_bad_host_path_at_once(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_root
):
    """Both offending paths land in one 422 body, so a submission with two bad
    paths takes one round-trip to fix rather than two."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {
                "fastq_path": f"/home/me/{pool_item_id}_R1.fastq",
                "reverse_fastq_path": str(ingest_root / f"{pool_item_id}_R2.fastq"),
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    errors = resp.json()["detail"]["errors"]
    assert [e["context_key"] for e in errors] == ["fastq_path", "reverse_fastq_path"]


# ---------------------------------------------------------------------------
# fastq filename-prefix gate: a fastq path in action_context must carry a
# basename prefixed by the prep_sample's sequenced_pool_item_id.
# ---------------------------------------------------------------------------


async def test_submit_fastq_path_prefix_match_passes(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_file
):
    """fastq_path and reverse_fastq_path whose basenames both start with
    the prep_sample's sequenced_pool_item_id clear the filename-prefix
    gate → 202."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {
                "fastq_path": ingest_file(f"{pool_item_id}_R1.fastq"),
                "reverse_fastq_path": ingest_file(f"{pool_item_id}_R2.fastq"),
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_single_end_fastq_path_prefix_match_passes(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_file
):
    """Forward-only (single-end) submission stays valid: a lone fastq_path
    with no reverse_fastq_path, basename prefixed by the
    sequenced_pool_item_id, clears the gate → 202. The prefix rule fires
    on the one read present rather than requiring a pair."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": ingest_file(f"{pool_item_id}.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_fastq_path_prefix_mismatch_returns_422(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_file
):
    """A fastq_path whose basename does not start with the prep_sample's
    sequenced_pool_item_id is rejected with 422; the detail names the
    pool item id and the offending path."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": ingest_file("wrong-prefix_R1.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "sequenced_pool_item_id" in detail["reason"]
    assert detail["sequenced_pool_item_id"] == pool_item_id
    assert len(detail["mismatched"]) == 1
    assert detail["mismatched"][0]["context_key"] == "fastq_path"
    assert detail["mismatched"][0]["basename"] == "wrong-prefix_R1.fastq"


async def test_submit_fastq_path_prefix_segment_anchored(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_file
):
    """The gate is segment-anchored, not a bare substring match: a
    basename carrying the pool item id followed straight by another
    character — no `_`/`.` separator — is rejected (422). `<id>9_R1.fastq`
    must not pass for pool item id `<id>`."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": ingest_file(f"{pool_item_id}9_R1.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["mismatched"][0]["context_key"] == "fastq_path"


async def test_submit_reverse_fastq_path_prefix_checked(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, ingest_file
):
    """The gate covers reverse_fastq_path too: a matching fastq_path
    paired with a mismatched reverse_fastq_path still 422s, and the
    detail flags only the reverse key."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {
                "fastq_path": ingest_file(f"{pool_item_id}_R1.fastq"),
                "reverse_fastq_path": ingest_file("other-sample_R2.fastq"),
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    mismatched = resp.json()["detail"]["mismatched"]
    assert [m["context_key"] for m in mismatched] == ["reverse_fastq_path"]


@pytest.fixture
async def upload_slot(postgres_pool, admin_token):
    """Mint a `qiita.upload` row owned by the admin, with a chosen
    `source_filename`. Returns a factory so one test can mint an R1 and an R2.
    """
    _, admin_idx = admin_token
    created: list[int] = []

    async def _make(source_filename: str | None, *, owner_idx: int | None = None) -> int:
        idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.upload (created_by_idx, source_filename)"
            " VALUES ($1, $2) RETURNING upload_idx",
            admin_idx if owner_idx is None else owner_idx,
            source_filename,
        )
        created.append(idx)
        return idx

    yield _make
    if created:
        await postgres_pool.execute(
            "DELETE FROM qiita.upload WHERE upload_idx = ANY($1::bigint[])", created
        )


async def test_submit_fastq_upload_prefix_match_passes(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, upload_slot
):
    """An upload-fed submission whose `upload.source_filename` carries the
    pool item id clears the same gate a path-fed one does."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {
                "fastq_upload_idx": await upload_slot(f"{pool_item_id}_R1.fastq.gz")
            },
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_fastq_upload_prefix_mismatch_returns_422(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, upload_slot
):
    """The rule is not vacuous on the upload route: a filename that does not
    carry the pool item id is refused, and the detail names the key the
    submitter wrote (`fastq_upload_idx`), not its resolved `fastq_path` twin."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, _pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_upload_idx": await upload_slot("other-sample_R1.fastq.gz")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 422, resp.text
    mismatched = resp.json()["detail"]["mismatched"]
    assert [m["context_key"] for m in mismatched] == ["fastq_upload_idx"]
    assert mismatched[0]["source_filename"] == "other-sample_R1.fastq.gz"


async def test_another_principals_upload_filename_is_not_disclosed(
    wt_client,
    admin_token,
    regular_token,
    prep_sample_action,
    prep_sample_with_pool_item,
    upload_slot,
):
    """The filename lookup is scoped to the caller's own uploads.

    A filename here carries a `sequenced_pool_item_id`, and the mismatch 422
    quotes it back. Unscoped, naming someone else's `upload_idx` against a
    prep_sample of one's own would answer "what is upload N called" for any N.
    The runner still refuses the upload itself, so nothing is gained by
    admitting the submit — but nothing is leaked by it either.
    """
    token, _ = admin_token
    _, other_idx = regular_token
    action_id, version = prep_sample_action
    prep_sample_idx, _pool_item_id = prep_sample_with_pool_item
    theirs = await upload_slot("their-sample_R1.fastq.gz", owner_idx=other_idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_upload_idx": theirs},
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert "their-sample_R1.fastq.gz" not in resp.text
    if resp.status_code == 202:
        wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_fastq_upload_without_source_filename_skips_the_rule(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item, upload_slot
):
    """An upload row carrying no `source_filename` — one that predates the
    column, or a client that sent none — leaves the rule nothing to anchor
    against, so the submission proceeds. Same shape as the NULL
    `sequenced_pool_item_id` arm."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, _pool_item_id = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_upload_idx": await upload_slot(None)},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_fastq_path_prefix_skipped_without_pool_item(
    wt_client, admin_token, prep_sample_action, prep_sample_idx, ingest_file
):
    """When the prep_sample has no sequenced_sample subtype row (hence no
    sequenced_pool_item_id), the filename-prefix gate is vacuous and
    skipped — any fastq_path passes. Uses the bare `prep_sample_idx`
    fixture, which deliberately omits the subtype row."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": ingest_file("anything-goes_R1.fastq")},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_non_string_fastq_path_skipped(
    wt_client, admin_token, prep_sample_action, prep_sample_with_pool_item
):
    """A non-string value under fastq_path is not a path: the gate's
    isinstance guard skips it rather than 422-ing. For fastq-to-parquet
    proper, context_schema would 422 a non-string upstream — this pins
    the defense-in-depth branch for a permissive-schema action
    (prep_sample_action carries context_schema={})."""
    token, _ = admin_token
    action_id, version = prep_sample_action
    prep_sample_idx, _ = prep_sample_with_pool_item
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": action_id,
            "action_version": version,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": prep_sample_idx},
            "action_context": {"fastq_path": 123},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    wt_client._created_tickets.append(resp.json()["work_ticket_idx"])


async def test_submit_503_when_compute_backend_unconfigured(
    wt_client, admin_token, reference_action, reference_idx
):
    """If the orchestrator URL was not set, the route 503s rather than
    silently creating a ticket that nothing will dispatch."""
    from qiita_control_plane.main import app

    saved = app.state.compute_backend_client
    app.state.compute_backend_client = None
    try:
        token, _ = admin_token
        action_id, version = reference_action
        resp = await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(action_id, version, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 503
    finally:
        app.state.compute_backend_client = saved


# ---------------------------------------------------------------------------
# GET /api/v1/work-ticket/{idx}
# ---------------------------------------------------------------------------


async def _submit_reference_ticket(
    wt_client, *, token: str, action_id: str, version: str, reference_idx: int
) -> int:
    """Submit a reference-scoped ticket and return its work_ticket_idx;
    track for cleanup. Used by the GET tests to land a real row to read
    back."""
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)
    return idx


async def test_get_work_ticket_404_on_missing(wt_client, admin_token):
    token, _ = admin_token
    resp = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=99_999_999),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404


async def test_get_work_ticket_401_on_anonymous(
    wt_client, admin_token, reference_action, reference_idx
):
    # Submit so a row exists, then GET without an Authorization header.
    token, _ = admin_token
    action_id, version = reference_action
    idx = await _submit_reference_ticket(
        wt_client, token=token, action_id=action_id, version=version, reference_idx=reference_idx
    )
    resp = await wt_client.get(URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx))
    assert resp.status_code == 401


async def test_get_work_ticket_originator_reads_own(
    wt_client, admin_token, reference_action, reference_idx
):
    """The originator (the admin who submitted) can read the ticket back.
    Returned payload matches the full WorkTicket shape: discriminated
    scope_target, state, action info, retry accounting, null failure
    surface for a fresh ticket."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await _submit_reference_ticket(
        wt_client, token=token, action_id=action_id, version=version, reference_idx=reference_idx
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["work_ticket_idx"] == idx
    assert body["originator_principal_idx"] == admin_idx
    assert body["action_id"] == action_id
    assert body["action_version"] == version
    assert body["state"] in {WorkTicketState.PENDING.value, WorkTicketState.QUEUED.value}
    assert body["scope_target"] == {"kind": "reference", "reference_idx": reference_idx}
    assert body["failure_type"] is None
    assert body["failure_stage"] is None


async def test_get_work_ticket_non_originator_404(
    wt_client, admin_token, regular_token, reference_action, reference_idx
):
    """A different USER (non-originator, no admin role) gets 404 — the
    same response a genuinely missing idx returns — so they cannot probe
    work_ticket_idx values to learn which tickets exist."""
    token, _ = admin_token
    user_token, _ = regular_token
    action_id, version = reference_action
    idx = await _submit_reference_ticket(
        wt_client, token=token, action_id=action_id, version=version, reference_idx=reference_idx
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert resp.status_code == 404
    # Detail is identical to the missing-idx case — no existence signal.
    assert resp.json()["detail"] == f"work_ticket {idx} not found"


async def _seed_wet_lab_admin_token(postgres_pool, wt_client) -> tuple[str, int]:
    """Build a throwaway wet_lab_admin and an authenticated PAT. Mirrors
    the `admin_token` / `regular_token` fixtures inline."""
    from qiita_control_plane.auth.token import mint_api_token

    email = f"wt-wla-{uuid.uuid4()}@example.com"
    pidx = await postgres_pool.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, 1) RETURNING idx",
        email,
        SystemRole.WET_LAB_ADMIN,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
        " VALUES ($1, $2, 'X', 'Y', 'Z')",
        pidx,
        email,
    )
    await record_terms_acceptance(postgres_pool, pidx)
    wt_client._created_principals.append(pidx)
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=pidx,
        label="wt-wla",
        scopes=[Scope.SELF_PROFILE, Scope.SELF_TOKEN, Scope.REFERENCE_READ],
        origin=TokenOrigin.CLI,
    )
    return plaintext, pidx


async def test_get_work_ticket_wet_lab_admin_bypasses(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A wet_lab_admin who did not originate the ticket still reads it
    via the role bypass — pins the operator-view path."""
    token, _ = admin_token
    action_id, version = reference_action
    idx = await _submit_reference_ticket(
        wt_client, token=token, action_id=action_id, version=version, reference_idx=reference_idx
    )
    wla_token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    resp = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {wla_token}"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["work_ticket_idx"] == idx


async def test_get_work_ticket_surfaces_transient_reason(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """The runner records why it is retrying an unreachable orchestrator in
    place on the ticket (transient_reason / transient_since); GET surfaces
    them so a wedged-looking 'processing' ticket is explainable, not silent."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await _submit_reference_ticket(
        wt_client, token=token, action_id=action_id, version=version, reference_idx=reference_idx
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket"
        " SET state = 'processing', transient_reason = $2, transient_since = now()"
        " WHERE work_ticket_idx = $1",
        idx,
        "submit: orchestrator_unreachable",
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["transient_reason"] == "submit: orchestrator_unreachable"
    assert body["transient_since"] is not None


# ---------------------------------------------------------------------------
# POST /api/v1/work-ticket/{idx}/run
# ---------------------------------------------------------------------------


async def test_run_unknown_idx_returns_404(wt_client, admin_token):
    token, _ = admin_token
    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=999999999),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404


async def test_run_anonymous_gets_401_before_the_compute_backend_check(wt_client):
    """The principal dependency resolves before the compute-backend one, so an
    anonymous caller gets 401 even when no compute backend is configured (503)."""
    from qiita_control_plane.main import app

    saved = app.state.compute_backend_client
    app.state.compute_backend_client = None
    try:
        resp = await wt_client.post(URL_WORK_TICKET_RUN.format(work_ticket_idx=999999999))
    finally:
        app.state.compute_backend_client = saved
    assert resp.status_code == 401, resp.text


async def test_run_on_completed_returns_409(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """COMPLETED is terminal — /run refuses with 409."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.COMPLETED.value,
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"]["current_state"] == WorkTicketState.COMPLETED.value


async def test_run_on_failed_resets_to_pending(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """FAILED → /run flips state back to PENDING, resets retry_count,
    and clears failure_* (DB CHECK requires failure_* all-NULL when
    state != failed)."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    # Seed a FAILED ticket directly. DB CHECK requires failure_type,
    # failure_stage, and failure_reason all set when state=failed; the
    # step_name/stage coupling forces step_name=NULL for stage=submission.
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, retry_count,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 2,"
        "  $6::qiita.failure_type, $7::qiita.work_ticket_failure_stage, $8)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
        "permanent",
        "submission",
        "test seed: simulated failure",
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count,"
        "       failure_type, failure_stage, failure_step_name, failure_reason"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    assert row["state"] == WorkTicketState.PENDING.value
    # /run resets retry_count and clears failure_*: an operator-driven
    # restart gets a clean budget and the post-mortem column lineage
    # cleared so a successful retry doesn't carry stale failure data.
    assert row["retry_count"] == 0
    assert row["failure_type"] is None
    assert row["failure_stage"] is None
    assert row["failure_step_name"] is None
    assert row["failure_reason"] is None


@pytest.mark.parametrize(
    "state, failure",
    [
        (
            WorkTicketState.FAILED,
            (FailureType.PERMANENT.value, WorkTicketFailureStage.SUBMISSION.value, "x"),
        ),
        (WorkTicketState.CANCELLED, (None, None, None)),
    ],
)
async def test_an_admin_reruns_a_deleted_users_ticket(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, state, failure
):
    """The rerun keeps the deleted principal as the ticket's originator."""
    from qiita_control_plane.auth.principal_delete import delete_user_principal

    token, admin_idx = admin_token
    originator = await seed_user_principal(postgres_pool, prefix="wt", suffix="deleted")
    wt_client._created_principals.append(originator)
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  reference_idx, state, failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state,"
        "         $6::qiita.failure_type, $7::qiita.work_ticket_failure_stage, $8)"
        " RETURNING work_ticket_idx",
        *reference_action,
        originator,
        reference_idx,
        state.value,
        *failure,
    )
    wt_client._created_tickets.append(idx)
    async with postgres_pool.acquire() as conn, conn.transaction():
        await delete_user_principal(
            conn, principal_idx=originator, actor_principal_idx=admin_idx, reason="left"
        )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )

    assert resp.status_code == 202, resp.text
    row = await postgres_pool.fetchrow(
        "SELECT state, originator_principal_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    assert tuple(row) == (WorkTicketState.PENDING.value, originator)


async def test_run_on_cancelled_resets_to_pending(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """CANCELLED → /run redrives just like FAILED: state → PENDING with a clean
    retry budget, so an operator can restart a cancelled ticket once the blocker
    is fixed. A cancelled ticket already carries NULL failure_*."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, retry_count)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state, 3)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.CANCELLED.value,
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert row["state"] == WorkTicketState.PENDING.value
    assert row["retry_count"] == 0


async def test_run_is_refused_while_a_cancels_reap_is_pending_and_allowed_once_cleared(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A cancelled ticket whose reap failed may still have a job running under it:
    /run is refused, naming the failure and the retry, until a reap clears the mark."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, reap_pending_since, reap_note)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state, now(),"
        "         'RuntimeError: orchestrator unreachable')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.CANCELLED.value,
    )
    wt_client._created_tickets.append(idx)
    url = URL_WORK_TICKET_RUN.format(work_ticket_idx=idx)
    headers = {"Authorization": f"Bearer {token}"}

    resp = await wt_client.post(url, headers=headers)
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == "reap_pending"
    assert "orchestrator unreachable" in detail["detail"]
    assert f"qiita-admin ticket cancel {idx}" in detail["detail"]
    assert (
        await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
        )
        == WorkTicketState.CANCELLED.value
    )

    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET reap_pending_since = NULL, reap_note = NULL"
        " WHERE work_ticket_idx = $1",
        idx,
    )
    resp = await wt_client.post(url, headers=headers)
    assert resp.status_code == 202, resp.text


async def test_runs_reap_pending_refusal_shows_the_note_to_a_system_admin_only(
    wt_client, postgres_pool, admin_token, regular_token, reference_action_open, reference_idx
):
    """A redriving caller who is not a system_admin is told the reap failed, without the
    orchestrator client's error text, as on the ticket reads; a system_admin sees it."""
    user_tok, user_idx = regular_token
    admin_tok, _ = admin_token
    action_id, version = reference_action_open
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, reap_pending_since, reap_note)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state, now(),"
        "         'RuntimeError: orchestrator unreachable')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        user_idx,
        reference_idx,
        WorkTicketState.CANCELLED.value,
    )
    wt_client._created_tickets.append(idx)
    url = URL_WORK_TICKET_RUN.format(work_ticket_idx=idx)

    by_user = await wt_client.post(url, headers={"Authorization": f"Bearer {user_tok}"})
    assert by_user.status_code == 409, by_user.text
    detail = by_user.json()["detail"]
    assert detail["reason"] == "reap_pending"
    assert "failed" in detail["detail"]
    assert "orchestrator unreachable" not in detail["detail"]
    assert f"qiita-admin ticket cancel {idx}" in detail["detail"]

    by_admin = await wt_client.post(url, headers={"Authorization": f"Bearer {admin_tok}"})
    assert by_admin.status_code == 409, by_admin.text
    assert "orchestrator unreachable" in by_admin.json()["detail"]["detail"]


async def test_run_on_failed_resets_reference_scope_target_to_pending(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A FAILED reference workflow leaves its reference pinned at the
    'failed' status (the failure_status PATCH put it there). The reference
    FSM's ONLY legal exit from 'failed' is '-> pending', so a redrive must
    reset the scope_target reference too — otherwise the redriven
    workflow's first status PATCH ('failed -> hashing') is illegal and the
    redrive dies on the spot. /run sends the reference back to
    'pending' so the workflow can re-walk pending -> hashing -> ...."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    # The reference the workflow failed against — pin it where a real
    # failure leaves it.
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $1 WHERE reference_idx = $2",
        ReferenceStatus.FAILED.value,
        reference_idx,
    )
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state, retry_count,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 1,"
        "  'permanent'::qiita.failure_type,"
        "  'submission'::qiita.work_ticket_failure_stage, 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    assert ref_status == ReferenceStatus.PENDING.value


async def test_run_on_failed_drops_dead_step_rows_keeps_completed(
    wt_client, postgres_pool, admin_token, hash_load_action, reference_idx
):
    """A redrive re-enters every not-yet-completed entry at attempt 0, but a
    prior FAILED run leaves terminal 'failed' work_ticket_step rows behind.
    Re-using that attempt would collide — the step_progress writers reject
    any transition out of 'failed' (and record_failed refuses
    failed->failed), so the redrive would die re-adjudicating the dead row.
    /run drops the terminal 'failed' step rows so the redrive's attempt-0
    writes land on a clean slate, while KEEPING 'completed' rows so the
    runner still fast-forwards already-finished steps. (Whether an in-flight
    row survives depends on the state redriven from — see
    `test_run_on_failed_keeps_inflight_step_rows_so_their_jobs_are_adoptable`
    and `test_run_after_cancel_drops_inflight_rows_whose_jobs_were_reaped`.)"""
    token, admin_idx = admin_token
    action_id, version = hash_load_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'permanent'::qiita.failure_type,"
        "  'submission'::qiita.work_ticket_failure_stage, 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )
    wt_client._created_tickets.append(idx)
    # An earlier step that finished (fast-forward depends on this row
    # surviving) and a later step's dead 'failed' attempt (must clear).
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target, state)"
        " VALUES ($1, 0, 0, 'hash', $2, $3)",
        idx,
        ComputeTarget.LOCAL.value,
        StepProgressState.COMPLETED.value,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, slurm_job_id, job_name, failure_kind, failure_reason)"
        " VALUES ($1, 1, 0, 'load', $2, $3, 987654, 'qiita-wt-load-a0',"
        "  'contract_violation', 'boom')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.FAILED.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    rows = await postgres_pool.fetch(
        "SELECT step_index, attempt, state FROM qiita.work_ticket_step"
        " WHERE work_ticket_idx = $1 ORDER BY step_index, attempt",
        idx,
    )
    surviving = [(r["step_index"], r["attempt"], r["state"]) for r in rows]
    assert surviving == [(0, 0, StepProgressState.COMPLETED.value)]


async def _seed_failed_reference_ticket(
    postgres_pool, action_id, version, admin_idx, reference_idx
):
    """A FAILED reference ticket under the given action."""
    return await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'permanent'::qiita.failure_type,"
        "  'submission'::qiita.work_ticket_failure_stage, 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )


async def test_run_refuses_rows_no_entry_of_the_steps_matches(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A completed row for an entry the action's steps no longer have would fail
    the ticket again at submission; /run refuses it instead and changes nothing."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await _seed_failed_reference_ticket(
        postgres_pool, action_id, version, admin_idx, reference_idx
    )
    wt_client._created_tickets.append(idx)
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target, state)"
        " VALUES ($1, 0, 0, 'renamed-away', $2, $3)",
        idx,
        ComputeTarget.LOCAL.value,
        StepProgressState.COMPLETED.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )

    assert resp.status_code == 409, resp.text
    assert "'renamed-away' at step 0" in resp.json()["detail"]
    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert state == WorkTicketState.FAILED.value


@pytest.mark.parametrize("minted_by", ["this ticket", "another ticket"])
async def test_run_tells_a_refused_ticket_that_holds_read_numbering_to_remove_its_pool(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, minted_by
):
    """A ticket that minted a prep_sample's read numbering, refused for rows its steps
    no longer match, is told to remove the pool: a new ticket would stop at that
    numbering. When another ticket minted the numbering, the refused ticket is told to
    submit a new ticket: the advice reads only the ranges that the refused ticket
    minted."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=admin_idx
    )
    try:
        idx = await _seed_failed_reference_ticket(
            postgres_pool, action_id, version, admin_idx, reference_idx
        )
        wt_client._created_tickets.append(idx)
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket_step"
            " (work_ticket_idx, step_index, attempt, step_name, compute_target, state)"
            " VALUES ($1, 0, 0, 'renamed-away', $2, $3)",
            idx,
            ComputeTarget.LOCAL.value,
            StepProgressState.COMPLETED.value,
        )
        minter = idx
        if minted_by == "another ticket":
            minter = await _seed_failed_reference_ticket(
                postgres_pool, action_id, version, admin_idx, reference_idx
            )
            wt_client._created_tickets.append(minter)
        await seed_sequence_range(
            postgres_pool,
            prep_sample_idx=prep_sample_idx,
            created_by_idx=admin_idx,
            minted_by_work_ticket_idx=minter,
        )

        resp = await wt_client.post(
            URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
            headers={"Authorization": f"Bearer {token}"},
        )

        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        holds = minted_by == "this ticket"
        assert (POOL_REMOVAL_RECOVERY in detail) is holds
        assert ("submit a new ticket instead" in detail) is not holds
    finally:
        await teardown_entity_graph(
            postgres_pool,
            study_idxs=[],
            biosample_idxs=[biosample_idx],
            prep_sample_idxs=[prep_sample_idx],
        )


async def test_run_refuses_a_ticket_under_a_deprecated_mask(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A redrive fast-forwards the completed mint, so the mint never refuses the
    deprecated config; /run does, and the ticket stays FAILED."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    mask_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.mask_definition"
        " (params_hash, filter_workflow, filter_version, params, created_by_idx)"
        " VALUES ($1, 'read-mask', '1.0.0', '{}'::jsonb, $2) RETURNING mask_idx",
        secrets.token_bytes(32),
        admin_idx,
    )
    try:
        await transition_mask_definition_status(
            postgres_pool,
            mask_idx=mask_idx,
            status=MaskDefinitionStatus.DEPRECATED,
            reason="test",
            superseded_by=None,
            principal_idx=admin_idx,
        )
        idx = await _seed_failed_reference_ticket(
            postgres_pool, action_id, version, admin_idx, reference_idx
        )
        wt_client._created_tickets.append(idx)
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET mask_idx = $2 WHERE work_ticket_idx = $1", idx, mask_idx
        )

        resp = await wt_client.post(
            URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
            headers={"Authorization": f"Bearer {token}"},
        )

        assert resp.status_code == 409, resp.text
        assert "deprecated" in resp.json()["detail"]
        state = await postgres_pool.fetchval(
            "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
        )
        assert state == WorkTicketState.FAILED.value
    finally:
        await postgres_pool.execute(
            "UPDATE qiita.work_ticket SET mask_idx = NULL WHERE mask_idx = $1", mask_idx
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
        )


async def test_run_on_failed_keeps_inflight_step_rows_so_their_jobs_are_adoptable(
    wt_client, postgres_pool, admin_token, hash_load_action, reference_idx
):
    """A FAILED ticket CAN still have a live SLURM job, and /run must not
    strand it.

    When a step OOM-kills, the runner escalates and submits attempt N+1; if the
    ticket then fails for any reason, that attempt's row is left live
    ('submitted') carrying a real slurm_job_id. Deleting it on redrive would
    orphan the job outright — the CP would forget the id, nothing would poll it,
    and `_adopt_or_submit` (which re-attaches by exactly that persisted id)
    could never reclaim it. So the redrive keeps live rows and drops only the
    terminal 'failed' one, letting the runner adopt the job already paid for
    instead of resubmitting the work."""
    token, admin_idx = admin_token
    action_id, version = hash_load_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_step_name, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'permanent'::qiita.failure_type,"
        "  'step_run'::qiita.work_ticket_failure_stage, 'load', 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )
    wt_client._created_tickets.append(idx)
    # attempt 0 died (OOM); attempt 1 is the escalated retry, still live.
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, slurm_job_id, job_name, failure_kind, failure_reason)"
        " VALUES ($1, 1, 0, 'load', $2, $3, 605016, 'qiita-wt-load-a0',"
        "  'oom_killed', 'OUT_OF_MEMORY')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.FAILED.value,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, slurm_job_id, job_name)"
        " VALUES ($1, 1, 1, 'load', $2, $3, 605029, 'qiita-wt-load-a1')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.SUBMITTED.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    rows = await postgres_pool.fetch(
        "SELECT step_index, attempt, state, slurm_job_id FROM qiita.work_ticket_step"
        " WHERE work_ticket_idx = $1 ORDER BY step_index, attempt",
        idx,
    )
    surviving = [(r["step_index"], r["attempt"], r["state"]) for r in rows]
    # The dead attempt is gone; the live one survives WITH its job id intact,
    # which is the whole point — that id is the only handle on the running job.
    assert surviving == [(1, 1, StepProgressState.SUBMITTED.value)]
    assert rows[0]["slurm_job_id"] == 605029


async def test_run_preserves_the_escalated_resource_floor(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A redrive must NOT reset the ladder a ticket already climbed.

    The redrive drops the `failed` step rows, so the escalation history they
    carry is gone by the time the runner re-enters — which is exactly why the
    learned floor lives on the work_ticket row instead of being reconstructed
    from that history. Nothing in the reset UPDATE touches it today; this pins
    that, because adding the column to that reset (or "clearing the ticket
    cleanly") would silently reintroduce the re-climb: the ticket would come
    back at its YAML baseline and burn a failing attempt getting back to a size
    it had already reached."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_step_name, failure_reason,"
        "  escalated_resource_floor)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'retriable'::qiita.failure_type,"
        "  'step_run'::qiita.work_ticket_failure_stage, 'load', 'OOM',"
        "  $6::jsonb)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
        json.dumps({"load": {"mem_gb": 384, "walltime_seconds": 115200}}),
    )
    wt_client._created_tickets.append(idx)
    # The attempt that taught the ticket it needs 384 GB. The redrive deletes
    # this row — the floor must outlive it.
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, slurm_job_id, job_name, failure_kind, failure_reason)"
        " VALUES ($1, 0, 0, 'load', $2, $3, 605016, 'qiita-wt-load-a0',"
        "  'oom_killed', 'OUT_OF_MEMORY')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.FAILED.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    row = await postgres_pool.fetchrow(
        "SELECT state, retry_count, escalated_resource_floor"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    # The redrive did its usual reset...
    assert row["state"] == WorkTicketState.PENDING.value
    assert row["retry_count"] == 0
    # ... and the escalation history it drops is indeed gone ...
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket_step WHERE work_ticket_idx = $1", idx
        )
        == 0
    )
    # ... but the learned floor survived, so the next run resumes the ladder.
    # asyncpg hands JSONB back as a string — no codec is registered on this pool.
    floor = row["escalated_resource_floor"]
    decoded = json.loads(floor) if isinstance(floor, str) else floor
    assert decoded == {"load": {"mem_gb": 384, "walltime_seconds": 115200}}


async def test_escalated_resource_floor_rejects_a_jsonb_null(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """The read side can't distinguish jsonb `null` from SQL NULL — both decode
    to Python None, which the runner reads as "nothing escalated yet". Clearing
    this column by hand is a documented operator step, so the CHECK makes the
    near-miss (`'null'::jsonb` instead of NULL) fail loudly at the DB instead of
    silently resetting a ticket's ladder. The write path needs no such guard:
    `jsonb_set` errors on a non-object target."""
    _token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx)"
        " VALUES ($1, $2, $3, 'reference', $4) RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
    )
    wt_client._created_tickets.append(idx)

    for bad in ("null", "[]", "42"):
        with pytest.raises(asyncpg.exceptions.CheckViolationError):
            await postgres_pool.execute(
                "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
                " WHERE work_ticket_idx = $1",
                idx,
                bad,
            )
    # The control: SQL NULL (the documented way to clear it) and a real object
    # both pass, so the CHECK isn't just rejecting everything.
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = NULL WHERE work_ticket_idx = $1",
        idx,
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET escalated_resource_floor = $2::jsonb"
        " WHERE work_ticket_idx = $1",
        idx,
        json.dumps({"load": {"mem_gb": 384}}),
    )


async def test_run_after_cancel_drops_inflight_rows_whose_jobs_were_reaped(
    wt_client, postgres_pool, admin_token, hash_load_action, reference_idx
):
    """The CANCELLED carve-out: a post-cancel redrive drops in-flight rows.

    Cancel is terminal-flip-then-scancel, and the runner's abort path stops
    without recording the step row terminal — so a cancelled ticket keeps a
    'submitted'/'running' row naming a job the reap ALREADY KILLED. Keeping it
    (correct for FAILED, where the job may still be live) would make the redrive
    adopt a dead job: slurmrestd purges it, the poll loop's filesystem
    tiebreaker synthesizes COMPLETED, and verification fails on a workspace with
    no manifest — the same failure this commit fixes, reached through a live row
    instead of a dead one. So after a cancel, every non-completed row goes."""
    token, admin_idx = admin_token
    action_id, version = hash_load_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.CANCELLED.value,
    )
    wt_client._created_tickets.append(idx)
    # A finished step (must survive) and an in-flight row whose job the cancel
    # already scancelled (must NOT survive).
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target, state)"
        " VALUES ($1, 0, 0, 'hash', $2, $3)",
        idx,
        ComputeTarget.LOCAL.value,
        StepProgressState.COMPLETED.value,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, slurm_job_id, job_name)"
        " VALUES ($1, 1, 0, 'load', $2, $3, 605016, 'qiita-wt-load-a0')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.RUNNING.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    rows = await postgres_pool.fetch(
        "SELECT step_index, attempt, state FROM qiita.work_ticket_step"
        " WHERE work_ticket_idx = $1 ORDER BY step_index, attempt",
        idx,
    )
    surviving = [(r["step_index"], r["attempt"], r["state"]) for r in rows]
    assert surviving == [(0, 0, StepProgressState.COMPLETED.value)]


async def test_run_on_failed_drops_submitting_row_with_no_job_id(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """A write-ahead 'submitting' row with no persisted job id is dropped even
    when redriving a FAILED ticket.

    Its only handle is the deterministic job_name, and the find-by-name orphan
    closer that would use it runs solely on a startup resume; /run is a fresh
    dispatch. A kept row would therefore fall through to a fresh submit
    writing into the SAME attempt dir a possibly-live orphan job is already
    using. Dropping it restores the advance-to-a-fresh-dir guard."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_step_name, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'permanent'::qiita.failure_type,"
        "  'step_run'::qiita.work_ticket_failure_stage, 'load', 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )
    wt_client._created_tickets.append(idx)
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
        "  state, job_name)"
        " VALUES ($1, 0, 0, 'load', $2, $3, 'qiita-wt-load-a0')",
        idx,
        ComputeTarget.SLURM.value,
        StepProgressState.SUBMITTING.value,
    )

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text

    remaining = await postgres_pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket_step WHERE work_ticket_idx = $1", idx
    )
    assert remaining == 0


async def test_run_on_failed_with_non_failed_reference_does_not_abort_redrive(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """If the reference is NOT at 'failed' on a redrive (e.g. the workflow
    died before any status PATCH, so the reference is still 'pending'), the
    scope-target reset is a no-op — `failed -> pending` is illegal from
    'pending', and that IllegalStatusTransition must be swallowed, not abort
    the redrive. The redrive still succeeds (202), the ticket resets, and
    the reference is left where it was ('pending' redrives fine on its own)."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    # reference_idx is seeded 'pending'; leave it there (the not-'failed' case).
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, 'reference', $4,"
        "  $5::qiita.work_ticket_state, 'permanent'::qiita.failure_type,"
        "  'submission'::qiita.work_ticket_failure_stage, 'test seed')"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.FAILED.value,
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    # The redrive is NOT aborted by the un-resettable reference.
    assert resp.status_code == 202, resp.text

    ticket_state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert ticket_state == WorkTicketState.PENDING.value
    ref_status = await postgres_pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    assert ref_status == ReferenceStatus.PENDING.value


async def test_run_on_pending_dispatches_without_state_change(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """PENDING → /run fires dispatch (recovery from a lost create-task);
    state stays PENDING because the runner itself transitions it."""
    token, admin_idx = admin_token
    action_id, version = reference_action
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        "  scope_target_kind, reference_idx, state)"
        " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        reference_idx,
        WorkTicketState.PENDING.value,
    )
    wt_client._created_tickets.append(idx)

    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202

    state = await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )
    assert state == WorkTicketState.PENDING.value


# ---------------------------------------------------------------------------
# POST /api/v1/work-ticket/{idx}/run — caller authorization
# ---------------------------------------------------------------------------


@pytest.fixture
def dispatched(monkeypatch) -> list[int]:
    """Idxs `/run` handed to dispatch."""
    calls: list[int] = []
    monkeypatch.setattr(
        "qiita_control_plane.routes.work_ticket.schedule_dispatch",
        lambda _app, idx, **_kw: calls.append(idx),
    )
    return calls


async def _run(wt_client, token: str, idx: int):
    return await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )


async def _state(postgres_pool, idx: int) -> str:
    return await postgres_pool.fetchval(
        "SELECT state FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx
    )


async def test_run_by_non_originator_is_404_and_dispatches_nothing(
    wt_client,
    postgres_pool,
    admin_token,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    """A user-audience action does not let a user re-run someone else's ticket."""
    token, _ = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=admin_token[1],
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 404, resp.text
    assert dispatched == []
    assert await _state(postgres_pool, idx) == WorkTicketState.FAILED.value


async def _tighten_context_schema(postgres_pool, action) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.action SET context_schema = $3::jsonb WHERE action_id = $1 AND version = $2",
        *action,
        json.dumps({"type": "object", "required": ["x"]}),
    )


async def test_run_of_a_ticket_the_current_definition_refuses_is_422_and_says_so(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    token, user_idx = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=user_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    await _tighten_context_schema(postgres_pool, reference_action_open)
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "no longer satisfies" in detail["reason"]
    assert detail["refused"]["reason"] == "action_context does not match action.context_schema"
    assert dispatched == []


async def test_run_of_a_ticket_whose_stored_override_no_longer_validates_is_422(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    token, user_idx = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=user_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET resource_override = $2::jsonb WHERE work_ticket_idx = $1",
        idx,
        '{"mem_gb": 0}',
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 422, resp.text
    (error,) = resp.json()["detail"]["refused"]["errors"]
    assert error["loc"] == ["mem_gb"]
    assert dispatched == []
    assert await _state(postgres_pool, idx) == WorkTicketState.FAILED.value


async def test_run_answers_a_state_409_before_the_gates(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    token, user_idx = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=user_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.COMPLETED,
    )
    await _tighten_context_schema(postgres_pool, reference_action_open)
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["current_state"] == WorkTicketState.COMPLETED.value


async def test_run_by_originator_redrives(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    token, user_idx = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=user_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]
    assert await _state(postgres_pool, idx) == WorkTicketState.PENDING.value


async def test_run_by_wet_lab_admin_redrives_another_users_ticket(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=regular_token[1],
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]


async def test_run_by_wet_lab_admin_is_still_gated_by_the_action_audience(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, dispatched
):
    """`reference_action` admits only system_admin: the role bypass on the ticket
    does not widen the action's audience."""
    token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action,
        originator_idx=admin_token[1],
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 403, resp.text
    assert dispatched == []


async def test_run_rechecks_stored_resource_override(
    wt_client,
    postgres_pool,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    """The runner replays the stored override, so a caller who could not set it
    cannot re-run it, even as the originator (an originator whose role has since
    dropped is the real way this arises)."""
    token, user_idx = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=user_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
        resource_override={"mem_gb": 48},
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 403, resp.text
    assert "resource_override" in resp.text
    assert dispatched == []
    assert await _state(postgres_pool, idx) == WorkTicketState.FAILED.value


async def test_run_of_stored_resource_override_by_admin_redrives(
    wt_client, postgres_pool, admin_token, reference_action_open, reference_idx, dispatched
):
    token, admin_idx = admin_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
        resource_override={"mem_gb": 48},
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]


@pytest.fixture
async def host_path_ticket(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
    ingest_file,
):
    """A FAILED ticket whose stored context names a host path, originated by a user
    with admin access on its study."""
    _, user_idx = regular_token
    prep_sample_idx, study_idx, granted_by_idx = prep_sample_with_study_link
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=granted_by_idx,
    )
    return await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=user_audience_prep_sample_action,
        originator_idx=user_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
        state=WorkTicketState.FAILED,
        action_context={"fastq_path": ingest_file("sample_R1.fastq")},
    )


async def test_run_rechecks_stored_host_path(
    wt_client, regular_token, host_path_ticket, dispatched
):
    resp = await _run(wt_client, regular_token[0], host_path_ticket)
    assert resp.status_code == 403, resp.text
    assert resp.json()["detail"]["context_keys"] == ["fastq_path"]
    assert dispatched == []


async def test_run_of_stored_host_path_by_wet_lab_admin_redrives(
    wt_client, postgres_pool, host_path_ticket, dispatched
):
    token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    resp = await _run(wt_client, token, host_path_ticket)
    assert resp.status_code == 202, resp.text
    assert dispatched == [host_path_ticket]


async def test_run_applies_the_study_access_gate(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_prep_sample_action,
    prep_sample_with_study_link,
    dispatched,
):
    token, user_idx = regular_token
    prep_sample_idx, study_idx, granted_by_idx = prep_sample_with_study_link
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=user_audience_prep_sample_action,
        originator_idx=user_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 403, resp.text
    assert dispatched == []

    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=granted_by_idx,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]


async def test_run_applies_the_pool_access_gate(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_pool_action,
    pool_with_study_link,
    dispatched,
):
    """A redrive runs the pool gate against the caller who redrives: the pool
    ticket they submitted is refused with the submit's 403 while they are not
    `admin` on its prep_sample's study, and redriven once they are."""
    token, user_idx = regular_token
    pool_idx, _, study_idx, owner_idx = pool_with_study_link
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=user_audience_pool_action,
        originator_idx=user_idx,
        kind=ScopeTargetKind.SEQUENCED_POOL,
        idx=pool_idx,
        state=WorkTicketState.FAILED,
    )
    resp = await _run(wt_client, token, idx)
    assert (resp.status_code, resp.json()["detail"]) == (
        403,
        _pool_refusal(pool_idx, no_study_answers=False),
    )
    assert dispatched == []

    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=user_idx,
        access_tier=Tier.ADMIN,
        granted_by_idx=owner_idx,
    )
    resp = await _run(wt_client, token, idx)
    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]


async def test_run_gates_the_redriving_caller_not_the_originator(
    wt_client,
    postgres_pool,
    regular_token,
    user_audience_pool_action,
    pool_with_study_link,
    dispatched,
):
    """A wet_lab_admin redrives a failed pool ticket that a `user` with no access to
    its study originated: the gate asks about the wet_lab_admin, so it is redriven."""
    _, user_idx = regular_token
    pool_idx, _, _, _ = pool_with_study_link
    wet_lab_token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=user_audience_pool_action,
        originator_idx=user_idx,
        kind=ScopeTargetKind.SEQUENCED_POOL,
        idx=pool_idx,
        state=WorkTicketState.FAILED,
    )

    resp = await _run(wt_client, wet_lab_token, idx)

    assert resp.status_code == 202, resp.text
    assert dispatched == [idx]


async def test_run_unauthorized_and_missing_tickets_are_indistinguishable(
    wt_client, postgres_pool, admin_token, regular_token, reference_action_open, reference_idx
):
    token, _ = regular_token
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=admin_token[1],
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    missing = idx + 1_000_000
    unauthorized = await _run(wt_client, token, idx)
    absent = await _run(wt_client, token, missing)
    assert unauthorized.status_code == absent.status_code == 404
    assert unauthorized.json()["detail"].replace(str(idx), "N") == absent.json()["detail"].replace(
        str(missing), "N"
    )


async def test_run_of_a_disabled_action_is_409_only_for_a_caller_who_may_see_the_ticket(
    wt_client,
    postgres_pool,
    admin_token,
    regular_token,
    reference_action_open,
    reference_idx,
    dispatched,
):
    from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX

    from qiita_control_plane.actions.sync import AUTO_DEPRECATE_REASON

    action_id, version = reference_action_open
    idx = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=reference_action_open,
        originator_idx=admin_token[1],
        kind=ScopeTargetKind.REFERENCE,
        idx=reference_idx,
        state=WorkTicketState.FAILED,
    )
    await postgres_pool.execute(
        "UPDATE qiita.action"
        "   SET enabled = false, disabled_at = NOW(), disabled_reason = $4, disabled_by_idx = $3"
        " WHERE action_id = $1 AND version = $2",
        action_id,
        version,
        SYSTEM_PRINCIPAL_IDX,
        AUTO_DEPRECATE_REASON,
    )
    assert (await _run(wt_client, regular_token[0], idx)).status_code == 404
    assert (await _run(wt_client, admin_token[0], idx)).status_code == 409
    assert dispatched == []


# ---------------------------------------------------------------------------
# Startup recovery
# ---------------------------------------------------------------------------


async def test_reconcile_schedules_resume_for_non_terminal_only(
    postgres_pool, admin_token, reference_action, monkeypatch
):
    """Startup reconcile schedules a resume dispatch for every non-terminal
    ticket and leaves terminal ones alone — the re-attach replaces the old
    blanket fail-all. Each ticket targets its own reference so the
    one-in-flight-per-reference unique index doesn't fire on insert."""
    from types import SimpleNamespace

    from qiita_control_plane import dispatch

    _, admin_idx = admin_token
    action_id, version = reference_action

    # state → seeded work_ticket_idx, for the three non-terminal states plus
    # the two terminal ones (which must NOT be scheduled).
    seeded: dict[str, int] = {}
    created_refs: list[int] = []
    created_idxs: list[int] = []

    async def _seed(state: str, *, failed: bool = False) -> int:
        ref_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
            " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
            " RETURNING reference_idx",
            f"wt-reconcile-{uuid.uuid4()}",
            admin_idx,
            ReferenceStatus.PENDING.value,
        )
        created_refs.append(ref_idx)
        if failed:
            idx = await postgres_pool.fetchval(
                "INSERT INTO qiita.work_ticket"
                " (action_id, action_version, originator_principal_idx, scope_target_kind,"
                "  reference_idx, state, failure_type, failure_stage, failure_reason)"
                " VALUES ($1, $2, $3, 'reference', $4, 'failed'::qiita.work_ticket_state,"
                "  'permanent'::qiita.failure_type, 'submission'::qiita.work_ticket_failure_stage,"
                "  'seed')"
                " RETURNING work_ticket_idx",
                action_id,
                version,
                admin_idx,
                ref_idx,
            )
        else:
            idx = await postgres_pool.fetchval(
                "INSERT INTO qiita.work_ticket"
                " (action_id, action_version, originator_principal_idx,"
                "  scope_target_kind, reference_idx, state)"
                " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state)"
                " RETURNING work_ticket_idx",
                action_id,
                version,
                admin_idx,
                ref_idx,
                state,
            )
        created_idxs.append(idx)
        return idx

    try:
        # Drive the loops off the shared constant rather than a hand-written tuple:
        # a new WorkTicketState joins the derived non-terminal set automatically,
        # and this test must move with it instead of quietly ignoring it.
        for s in NON_TERMINAL_WORK_TICKET_STATES:
            seeded[s] = await _seed(s)
        completed_idx = await _seed("completed")
        no_data_idx = await _seed("no_data")
        failed_idx = await _seed("failed", failed=True)

        scheduled: list[tuple[int, dict]] = []
        monkeypatch.setattr(
            dispatch,
            "schedule_dispatch",
            lambda app, idx, **kw: scheduled.append((idx, kw)),
        )

        app = SimpleNamespace(
            state=SimpleNamespace(
                pool=postgres_pool,
                compute_backend_client=object(),
                settings=SimpleNamespace(data_plane_url="grpc://unused"),
                running_dispatches=set(),
                reconcile_resume_task=None,
                data_plane_gate=opened_data_plane_gate(),
            )
        )
        count = await dispatch.reconcile_inflight_tickets(app)
        await app.state.reconcile_resume_task

        scheduled_idxs = {idx for idx, _ in scheduled}
        # Every non-terminal ticket scheduled for resume.
        for s in NON_TERMINAL_WORK_TICKET_STATES:
            assert seeded[s] in scheduled_idxs
        # Each from the updated_at it was seen at, which its claim compares.
        seen = dict(
            await postgres_pool.fetch(
                "SELECT work_ticket_idx, updated_at FROM qiita.work_ticket"
                " WHERE work_ticket_idx = ANY($1::bigint[])",
                list(seeded.values()),
            )
        )
        assert {idx: kw for idx, kw in scheduled if idx in seen} == {
            idx: {"resume_from": at} for idx, at in seen.items()
        }
        # No terminal ticket is scheduled — all THREE of them, no_data included.
        assert completed_idx not in scheduled_idxs
        assert no_data_idx not in scheduled_idxs
        assert failed_idx not in scheduled_idxs
        # Count covers at least ours (earlier tests may leave orphans).
        assert count >= len(NON_TERMINAL_WORK_TICKET_STATES)
    finally:
        if created_idxs:
            await postgres_pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
                created_idxs,
            )
        if created_refs:
            await postgres_pool.execute(
                "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
                created_refs,
            )


async def test_a_resume_cannot_claim_a_ticket_run_while_it_waited_for_the_data_plane(
    wt_client, postgres_pool, admin_token, reference_action, ticket_seeder, monkeypatch
):
    """A ticket `/run` dispatches during the data-plane wait must not be resumed on top of it.

    `/run` on a non-held PENDING ticket changes no column value; the resume's claim
    sees it only because the row is written at all, which moves `updated_at`.
    """
    from types import SimpleNamespace

    from qiita_control_plane import dispatch
    from qiita_control_plane.routes import work_ticket as work_ticket_routes
    from qiita_control_plane.runner._db import _claim_for_dispatch

    token, admin_idx = admin_token
    run_by_route = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state=WorkTicketState.PENDING.value
    )
    untouched = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state=WorkTicketState.PENDING.value
    )

    release = asyncio.Event()
    resumed: dict[int, dict] = {}
    dispatched_by_route: list[int] = []
    monkeypatch.setattr(
        dispatch, "schedule_dispatch", lambda _app, idx, **kw: resumed.__setitem__(idx, kw)
    )
    monkeypatch.setattr(
        work_ticket_routes,
        "schedule_dispatch",
        lambda _app, idx, **_kw: dispatched_by_route.append(idx),
    )
    app = SimpleNamespace(
        state=SimpleNamespace(
            pool=postgres_pool,
            compute_backend_client=object(),
            settings=SimpleNamespace(data_plane_url="grpc://unused"),
            running_dispatches=set(),
            reconcile_resume_task=None,
            data_plane_gate=release,
        )
    )
    await dispatch.reconcile_inflight_tickets(app)
    resp = await wt_client.post(
        URL_WORK_TICKET_RUN.format(work_ticket_idx=run_by_route),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    assert dispatched_by_route == [run_by_route]
    release.set()
    await app.state.reconcile_resume_task

    assert not await _claim_for_dispatch(postgres_pool, run_by_route, **resumed[run_by_route])
    assert await _claim_for_dispatch(postgres_pool, untouched, **resumed[untouched])


# ---------------------------------------------------------------------------
# GET /api/v1/work-ticket  (list / summary)
# ---------------------------------------------------------------------------


@pytest.fixture
async def ticket_seeder(postgres_pool):
    """Seed work_tickets — each with its own throwaway reference so the
    one-in-flight-per-reference unique index never fires — and optional
    work_ticket_step progress rows, directly via the pool. Returns a
    namespace of `ticket(...)` / `step(...)` coroutines; cleans up every
    seeded ticket (its progress rows cascade) and reference at teardown.

    Seeding through the pool (not the route) lets a test pin an arbitrary
    work_ticket state and an arbitrary current-entry compute shape, which
    the no-op-dispatch route flow can't produce on its own."""
    from types import SimpleNamespace

    refs: list[int] = []
    idxs: list[int] = []

    async def seed_ticket(*, action, originator_idx: int, state: str = "pending") -> int:
        action_id, version = action
        ref_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
            " VALUES ($1, '1.0', 'sequence_reference', $3, $2)"
            " RETURNING reference_idx",
            f"wt-list-{uuid.uuid4()}",
            originator_idx,
            ReferenceStatus.PENDING.value,
        )
        refs.append(ref_idx)
        if state == WorkTicketState.FAILED.value:
            # DB CHECK requires failure_* set when state=failed.
            idx = await postgres_pool.fetchval(
                "INSERT INTO qiita.work_ticket"
                " (action_id, action_version, originator_principal_idx, scope_target_kind,"
                "  reference_idx, state, failure_type, failure_stage, failure_reason)"
                " VALUES ($1, $2, $3, 'reference', $4, 'failed'::qiita.work_ticket_state,"
                "  'permanent'::qiita.failure_type,"
                "  'submission'::qiita.work_ticket_failure_stage, 'seed')"
                " RETURNING work_ticket_idx",
                action_id,
                version,
                originator_idx,
                ref_idx,
            )
        else:
            idx = await postgres_pool.fetchval(
                "INSERT INTO qiita.work_ticket"
                " (action_id, action_version, originator_principal_idx,"
                "  scope_target_kind, reference_idx, state)"
                " VALUES ($1, $2, $3, 'reference', $4, $5::qiita.work_ticket_state)"
                " RETURNING work_ticket_idx",
                action_id,
                version,
                originator_idx,
                ref_idx,
                state,
            )
        idxs.append(idx)
        return idx

    async def seed_step(
        *,
        work_ticket_idx: int,
        compute_target: str,
        state: str,
        slurm_job_id: int | None = None,
        job_name: str | None = None,
        step_index: int = 0,
        attempt: int = 0,
        step_name: str = "step-0",
        failure_kind: str | None = None,
        failure_reason: str | None = None,
    ) -> None:
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket_step"
            " (work_ticket_idx, step_index, attempt, step_name, compute_target,"
            "  state, slurm_job_id, job_name, failure_kind, failure_reason)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            work_ticket_idx,
            step_index,
            attempt,
            step_name,
            compute_target,
            state,
            slurm_job_id,
            job_name,
            failure_kind,
            failure_reason,
        )

    yield SimpleNamespace(ticket=seed_ticket, step=seed_step)

    # work_ticket_step rows cascade on the ticket delete (ON DELETE CASCADE).
    if idxs:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
            idxs,
        )
    if refs:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
            refs,
        )


def _summary_by_idx(body: dict, idx: int) -> dict | None:
    """Find the summary dict for `idx` in a WorkTicketListResponse body, or None."""
    return next((row for row in body["tickets"] if row["work_ticket_idx"] == idx), None)


async def test_list_work_ticket_401_on_anonymous(wt_client):
    """No Authorization header → 401, same as the single-ticket GET."""
    resp = await wt_client.get(URL_WORK_TICKET_LIST)
    assert resp.status_code == 401


async def test_list_work_ticket_originator_sees_own_only(
    wt_client, admin_token, regular_token, reference_action, ticket_seeder
):
    """Default (no `all`) scoping is caller-relative: the originating admin
    sees the ticket; an unrelated USER does not (and cannot enumerate it)."""
    _, admin_idx = admin_token
    user_token, _ = regular_token
    admin_tok, _ = admin_token
    idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), idx) is not None

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {user_token}"}
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), idx) is None


async def test_list_work_ticket_all_requires_admin_403(wt_client, regular_token):
    """A non-admin requesting the cross-tenant view (`?all=true`) is
    refused — the role gate mirrors the single-ticket wet_lab_admin bypass."""
    user_token, _ = regular_token
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"all": "true"},
        headers={"Authorization": f"Bearer {user_token}"},
    )
    assert resp.status_code == 403


async def test_list_work_ticket_admin_all_sees_other_originators(
    wt_client, postgres_pool, admin_token, reference_action, ticket_seeder
):
    """`?all=true` from a wet_lab_admin returns tickets they did not
    originate — the operator-wide view."""
    _, admin_idx = admin_token
    idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )
    wla_token, _ = await _seed_wet_lab_admin_token(postgres_pool, wt_client)

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"all": "true"},
        headers={"Authorization": f"Bearer {wla_token}"},
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), idx) is not None


async def test_list_work_ticket_reports_current_slurm_entry(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """The current entry = the highest (step_index, attempt) progress row.
    A multi-step ticket whose step 0 (a control_plane action) completed and
    whose step 1 is on its second attempt running a SLURM job reports
    step 1 / slurm / the live job id / running."""
    admin_tok, admin_idx = admin_token
    idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )
    await ticket_seeder.step(
        work_ticket_idx=idx,
        step_index=0,
        attempt=0,
        compute_target=ComputeTarget.CONTROL_PLANE.value,
        state=StepProgressState.COMPLETED.value,
        step_name="prep",
    )
    await ticket_seeder.step(
        work_ticket_idx=idx,
        step_index=1,
        attempt=0,
        compute_target=ComputeTarget.SLURM.value,
        state=StepProgressState.SUBMITTED.value,
        slurm_job_id=4241,
        job_name="qiita-wt-x-a0",
        step_name="align",
    )
    await ticket_seeder.step(
        work_ticket_idx=idx,
        step_index=1,
        attempt=1,
        compute_target=ComputeTarget.SLURM.value,
        state=StepProgressState.RUNNING.value,
        slurm_job_id=4242,
        job_name="qiita-wt-x-a1",
        step_name="align",
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
    )
    assert resp.status_code == 200, resp.text
    summary = _summary_by_idx(resp.json(), idx)
    assert summary is not None
    assert summary["current_step_index"] == 1
    assert summary["current_step_name"] == "align"
    assert summary["compute_target"] == ComputeTarget.SLURM.value
    assert summary["slurm_job_id"] == 4242
    assert summary["step_state"] == StepProgressState.RUNNING.value
    # A reference-scoped ticket has no prep_sample, so no read outcome.
    assert summary["read_outcome"] is None


async def test_list_work_ticket_reports_prep_sample_read_outcome(
    wt_client, postgres_pool, admin_token, prep_sample_action, prep_sample_with_pool_item
):
    """A prep_sample-scoped ticket's summary nests read_outcome from the ticket's
    sequenced_sample — the per-stage read counts plus the recomputed passing
    fraction — so a read-mask ticket is assessable without a separate lookup."""
    admin_tok, admin_idx = admin_token
    prep_sample_idx, _item = prep_sample_with_pool_item
    action_id, version = prep_sample_action
    await postgres_pool.execute(
        "UPDATE qiita.sequenced_sample SET raw_read_count_r1r2=1000,"
        " biological_read_count_r1r2=900, quality_filtered_read_count_r1r2=800,"
        " spikein_read_count_r1r2=10 WHERE prep_sample_idx=$1",
        prep_sample_idx,
    )
    idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  prep_sample_idx, state)"
        " VALUES ($1, $2, $3, 'prep_sample', $4, 'processing'::qiita.work_ticket_state)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        admin_idx,
        prep_sample_idx,
    )
    try:
        resp = await wt_client.get(
            URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
        )
        assert resp.status_code == 200, resp.text
        summary = _summary_by_idx(resp.json(), idx)
        assert summary is not None
        ro = summary["read_outcome"]
        assert ro is not None
        assert ro["raw_read_count_r1r2"] == 1000
        assert ro["biological_read_count_r1r2"] == 900
        assert ro["quality_filtered_read_count_r1r2"] == 800
        assert ro["spikein_read_count_r1r2"] == 10
        assert ro["fraction_passing_quality_filter"] == pytest.approx(0.8)
    finally:
        await postgres_pool.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx=$1", idx)


async def test_list_work_ticket_reports_control_plane_entry_without_job_id(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """An in-process `action:` entry reports control_plane and no job id."""
    admin_tok, admin_idx = admin_token
    idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )
    await ticket_seeder.step(
        work_ticket_idx=idx,
        compute_target=ComputeTarget.CONTROL_PLANE.value,
        state=StepProgressState.RUNNING.value,
        step_name="mint",
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
    )
    summary = _summary_by_idx(resp.json(), idx)
    assert summary is not None
    assert summary["compute_target"] == ComputeTarget.CONTROL_PLANE.value
    assert summary["slurm_job_id"] is None
    assert summary["step_state"] == StepProgressState.RUNNING.value


async def test_list_work_ticket_pending_has_no_compute_fields(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """A ticket with no progress rows yet (PENDING before first write-ahead)
    reports all current-entry fields as null."""
    admin_tok, admin_idx = admin_token
    idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="pending"
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
    )
    summary = _summary_by_idx(resp.json(), idx)
    assert summary is not None
    assert summary["current_step_index"] is None
    assert summary["current_step_name"] is None
    assert summary["compute_target"] is None
    assert summary["slurm_job_id"] is None
    assert summary["step_state"] is None


async def test_list_work_ticket_state_filter(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """`?state=processing` returns only tickets in that state (scoped to
    the caller's own, so the assertion is exact)."""
    admin_tok, admin_idx = admin_token
    pending_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="pending"
    )
    processing_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )
    completed_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="completed"
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"state": "processing"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert processing_idx in returned
    assert pending_idx not in returned
    assert completed_idx not in returned


async def test_list_work_ticket_failure_type_filter(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx
):
    """`?failure_type=retriable` returns only FAILED tickets whose failure was
    retriable — the selection `qiita ticket redrive --failure-type` asks for."""
    admin_tok, admin_idx = admin_token
    action_id, version = reference_action
    permanent_idx = await _seed_failed_reference_ticket(
        postgres_pool, action_id, version, admin_idx, reference_idx
    )
    retriable_idx = await _seed_failed_reference_ticket(
        postgres_pool, action_id, version, admin_idx, reference_idx
    )
    wt_client._created_tickets.extend([permanent_idx, retriable_idx])
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET failure_type = 'retriable'::qiita.failure_type"
        " WHERE work_ticket_idx = $1",
        retriable_idx,
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"failure_type": "retriable"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )

    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert retriable_idx in returned
    assert permanent_idx not in returned


async def test_list_work_ticket_active_filter(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """`?active=true` returns only non-terminal tickets (excludes COMPLETED
    and FAILED)."""
    admin_tok, admin_idx = admin_token
    pending_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="pending"
    )
    processing_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )
    completed_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="completed"
    )
    failed_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="failed"
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"active": "true"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert {pending_idx, processing_idx} <= returned
    assert completed_idx not in returned
    assert failed_idx not in returned


async def test_list_work_ticket_state_and_active_intersect(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """`state` and `active` AND-compose: `?state=completed&active=true` is a
    valid query that returns the empty intersection (completed is terminal),
    not an error — pins the docstring's contract."""
    admin_tok, admin_idx = admin_token
    completed_idx = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="completed"
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"state": "completed", "active": "true"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), completed_idx) is None


async def test_list_work_ticket_orders_newest_first(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """Results are ordered work_ticket_idx DESC (newest first). Own-scoped,
    so the seeded ids are the only rows and their relative order is exact."""
    admin_tok, admin_idx = admin_token
    seeded = [
        await ticket_seeder.ticket(
            action=reference_action, originator_idx=admin_idx, state="processing"
        )
        for _ in range(3)
    ]
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST, headers={"Authorization": f"Bearer {admin_tok}"}
    )
    assert resp.status_code == 200, resp.text
    returned = [row["work_ticket_idx"] for row in resp.json()["tickets"]]
    assert returned == sorted(seeded, reverse=True)


async def test_list_work_ticket_limit_caps_results(
    wt_client, admin_token, reference_action, ticket_seeder
):
    """`?limit=N` caps the page size and says so: a capped page reports
    `truncated` true with `count` at the cap, an uncapped one false — the
    caller never has to infer a cut from the row count. Own-scoped, so both
    counts are exact."""
    admin_tok, admin_idx = admin_token
    for _ in range(3):
        await ticket_seeder.ticket(
            action=reference_action, originator_idx=admin_idx, state="processing"
        )
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"limit": "2"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert len(body["tickets"]) == 2
    assert body["count"] == 2
    assert body["truncated"] is True

    # limit == the exact row count: the limit+1 fetch finds no extra row, so
    # this is a complete page, not a truncated one.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"limit": "3"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 3
    assert body["truncated"] is False


# The tagged-union idx column each scope kind fills in (mirrors the DB CHECK on
# qiita.work_ticket). Keyed on the enum, so the column name interpolated into
# the INSERT is always one of these literals.
_SCOPE_IDX_COLUMN = {
    ScopeTargetKind.REFERENCE: "reference_idx",
    ScopeTargetKind.PREP_SAMPLE: "prep_sample_idx",
    ScopeTargetKind.SEQUENCED_POOL: "sequenced_pool_idx",
    ScopeTargetKind.BLOCK: "block_idx",
}


async def _seed_scoped_ticket(
    wt_client,
    postgres_pool,
    *,
    action,
    originator_idx,
    kind: ScopeTargetKind,
    idx,
    state: WorkTicketState = WorkTicketState.PROCESSING,
    action_context: dict | None = None,
    resource_override: dict | None = None,
):
    """Insert one work_ticket of `kind` pointing at `idx` (the tagged-union
    column that kind uses), register it for wt_client teardown, and return its
    work_ticket_idx. A FAILED ticket carries the failure columns its CHECK
    requires. Only the column NAME is interpolated — each closed-set label binds
    through its enum twin."""
    action_id, version = action
    column = _SCOPE_IDX_COLUMN[kind]
    failed = state is WorkTicketState.FAILED
    work_ticket_idx = await postgres_pool.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx,"
        f"  scope_target_kind, {column}, state, action_context, resource_override,"
        "  failure_type, failure_stage, failure_reason)"
        " VALUES ($1, $2, $3, $4::qiita.scope_target_kind, $5,"
        "         $6::qiita.work_ticket_state, $7::jsonb, $8::jsonb,"
        "         $9::qiita.failure_type, $10::qiita.work_ticket_failure_stage, $11)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        originator_idx,
        kind.value,
        idx,
        state.value,
        json.dumps(action_context or {}),
        None if resource_override is None else json.dumps(resource_override),
        FailureType.PERMANENT.value if failed else None,
        WorkTicketFailureStage.SUBMISSION.value if failed else None,
        "test seed" if failed else None,
    )
    wt_client._created_tickets.append(work_ticket_idx)
    return work_ticket_idx


@pytest.fixture
async def pool_of_prep_sample(postgres_pool, prep_sample_with_pool_item):
    """The sequenced_pool_idx behind `prep_sample_with_pool_item` — the pool a
    `?sequenced_pool_idx=` filter names when the ticket is sample-scoped."""
    prep_sample_idx, _item = prep_sample_with_pool_item
    return await postgres_pool.fetchval(
        "SELECT sequenced_pool_idx FROM qiita.sequenced_sample WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )


async def test_list_work_ticket_pool_filter_matches_all_three_scope_kinds(
    wt_client,
    postgres_pool,
    admin_token,
    reference_action,
    ticket_seeder,
    prep_sample_action,
    prep_sample_with_pool_item,
    pool_of_prep_sample,
    sequenced_pool_action,
    block_action,
    block_for_wt,
):
    """`?sequenced_pool_idx=P` returns every ticket that touches P by any of the
    three routes a ticket reaches a pool — the pool itself, one of its samples,
    or a block covering one of its samples — and nothing else."""
    admin_tok, admin_idx = admin_token
    prep_sample_idx, _item = prep_sample_with_pool_item
    await postgres_pool.execute(
        "INSERT INTO qiita.block_member"
        " (block_idx, prep_sample_idx, min_sequence_idx, max_sequence_idx)"
        " VALUES ($1, $2, 1, 10)",
        block_for_wt,
        prep_sample_idx,
    )
    sample_scoped = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=prep_sample_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
    )
    pool_scoped = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=sequenced_pool_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.SEQUENCED_POOL,
        idx=pool_of_prep_sample,
    )
    block_scoped = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=block_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.BLOCK,
        idx=block_for_wt,
    )
    # Control: same originator, touches no pool at all.
    unrelated = await ticket_seeder.ticket(
        action=reference_action, originator_idx=admin_idx, state="processing"
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample)},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = [row["work_ticket_idx"] for row in resp.json()["tickets"]]
    assert set(returned) == {sample_scoped, pool_scoped, block_scoped}
    assert unrelated not in returned
    # One row per ticket: the block arm covers many samples and the sample arm
    # rides a UNIQUE join, so neither can fan a ticket into duplicate rows.
    assert len(returned) == len(set(returned))
    # The sample-scoped ticket carries read_outcome; the block ticket spans many
    # samples and carries none.
    assert _summary_by_idx(resp.json(), sample_scoped)["read_outcome"] is not None
    assert _summary_by_idx(resp.json(), block_scoped)["read_outcome"] is None

    # AND-composes with the state filters: all three are PROCESSING, so
    # ?state=completed intersects to empty and ?active=true keeps all three.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={
            "sequenced_pool_idx": str(pool_of_prep_sample),
            "state": WorkTicketState.COMPLETED.value,
        },
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["tickets"] == []

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample), "active": "true"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert {row["work_ticket_idx"] for row in resp.json()["tickets"]} == {
        sample_scoped,
        pool_scoped,
        block_scoped,
    }


async def test_list_work_ticket_pool_filter_excludes_other_pools(
    wt_client,
    postgres_pool,
    admin_token,
    prep_sample_action,
    prep_sample_with_pool_item,
    pool_of_prep_sample,
    sequenced_pool_action,
    sequenced_pool_for_wt,
):
    """A ticket on a DIFFERENT pool is excluded — the filter narrows to the
    named pool rather than to "has a pool"."""
    admin_tok, admin_idx = admin_token
    prep_sample_idx, _item = prep_sample_with_pool_item
    _run_idx, other_pool_idx = sequenced_pool_for_wt
    mine = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=prep_sample_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
    )
    theirs = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=sequenced_pool_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.SEQUENCED_POOL,
        idx=other_pool_idx,
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample)},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert mine in returned
    assert theirs not in returned


async def test_list_work_ticket_pool_filter_keeps_originator_scoping(
    wt_client,
    postgres_pool,
    admin_token,
    regular_token,
    prep_sample_action,
    prep_sample_with_pool_item,
    pool_of_prep_sample,
):
    """The pool filter composes with the originator scoping instead of
    replacing it: another principal's ticket on the pool stays invisible
    without `?all=true`."""
    user_tok, user_idx = regular_token
    admin_tok, _admin_idx = admin_token
    prep_sample_idx, _item = prep_sample_with_pool_item
    theirs = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=prep_sample_action,
        originator_idx=user_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample)},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), theirs) is None

    # The originator sees it under the same filter.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample)},
        headers={"Authorization": f"Bearer {user_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), theirs) is not None

    # ...and so does the operator view: ?all=true widens across originators
    # with the pool filter still applied, rather than the two cancelling out.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"sequenced_pool_idx": str(pool_of_prep_sample), "all": "true"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert _summary_by_idx(resp.json(), theirs) is not None


@pytest.fixture
async def other_id_reference_action(postgres_pool):
    """A reference-targeting action under a DIFFERENT action_id. The module's
    other action fixtures all share `wt-test-action`, so an action_id filter
    needs this one to have anything to exclude."""
    action_id, version = await _seed_action(
        postgres_pool, context_schema={}, action_id="wt-test-other-action"
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


async def test_list_work_ticket_prep_sample_and_action_id_filters(
    wt_client,
    postgres_pool,
    admin_token,
    other_id_reference_action,
    ticket_seeder,
    prep_sample_action,
    prep_sample_with_pool_item,
):
    """`?prep_sample_idx=` narrows to one sample's tickets and `?action_id=`
    to one action; both AND-compose with the rest of the filters."""
    admin_tok, admin_idx = admin_token
    prep_sample_idx, _item = prep_sample_with_pool_item
    sample_ticket = await _seed_scoped_ticket(
        wt_client,
        postgres_pool,
        action=prep_sample_action,
        originator_idx=admin_idx,
        kind=ScopeTargetKind.PREP_SAMPLE,
        idx=prep_sample_idx,
    )
    other_action_ticket = await ticket_seeder.ticket(
        action=other_id_reference_action, originator_idx=admin_idx, state="processing"
    )

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"prep_sample_idx": str(prep_sample_idx)},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert {row["work_ticket_idx"] for row in resp.json()["tickets"]} == {sample_ticket}

    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"action_id": other_id_reference_action[0]},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert other_action_ticket in returned
    assert sample_ticket not in returned

    # The other direction: the sample's own action_id excludes the other action.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={"action_id": prep_sample_action[0]},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    returned = {row["work_ticket_idx"] for row in resp.json()["tickets"]}
    assert sample_ticket in returned
    assert other_action_ticket not in returned

    # AND-composed: this sample has no ticket for the other action.
    resp = await wt_client.get(
        URL_WORK_TICKET_LIST,
        params={
            "prep_sample_idx": str(prep_sample_idx),
            "action_id": other_id_reference_action[0],
        },
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["tickets"] == []


async def test_list_work_ticket_unknown_filter_idx_is_empty_not_404(wt_client, admin_token):
    """An idx that matches nothing returns an empty list — these are filters on
    a list, and the route does not confirm which pools or samples exist."""
    admin_tok, _ = admin_token
    for params in (
        {"sequenced_pool_idx": "999999999"},
        {"prep_sample_idx": "999999999"},
        {"action_id": "no-such-action"},
    ):
        resp = await wt_client.get(
            URL_WORK_TICKET_LIST,
            params=params,
            headers={"Authorization": f"Bearer {admin_tok}"},
        )
        assert resp.status_code == 200, (params, resp.text)
        assert resp.json()["tickets"] == []


async def test_list_work_ticket_filter_idx_out_of_range_422(wt_client, admin_token):
    """The two idx filters are positive integers (gt=0), like every other idx
    on this surface."""
    admin_tok, _ = admin_token
    for params in ({"sequenced_pool_idx": "0"}, {"prep_sample_idx": "0"}, {"action_id": ""}):
        resp = await wt_client.get(
            URL_WORK_TICKET_LIST,
            params=params,
            headers={"Authorization": f"Bearer {admin_tok}"},
        )
        assert resp.status_code == 422, (params, resp.text)


async def test_list_work_ticket_limit_out_of_range_422(wt_client, admin_token):
    """`limit` is bounded (ge=1, le=max) like the audit-log query param.
    Pin the exact configured boundaries, not arbitrary values, so a change
    to the bound is caught here."""
    from qiita_common.models.work_ticket import WORK_TICKET_LIST_MAX_LIMIT

    admin_tok, _ = admin_token
    for bad in ("0", str(WORK_TICKET_LIST_MAX_LIMIT + 1)):
        resp = await wt_client.get(
            URL_WORK_TICKET_LIST,
            params={"limit": bad},
            headers={"Authorization": f"Bearer {admin_tok}"},
        )
        assert resp.status_code == 422, (bad, resp.text)


# ---------------------------------------------------------------------------
# GET /api/v1/work-ticket/{idx}/step/{step_index}/logs
# ---------------------------------------------------------------------------

_LOGS_STEP_NAME = "stage_local_fasta"


async def _seed_ticket_with_step_logs(
    wt_client,
    postgres_pool,
    token,
    action,
    reference_idx,
    tmp_path,
    *,
    attempts=(0,),
    stderr_by_attempt=None,
    stdout_by_attempt=None,
):
    """Create a real ticket (as `token`'s principal), seed one or more
    `work_ticket_step` rows for step 0, write their on-disk log files under
    `tmp_path`, and point the CP's `path_scratch_ticket` at `tmp_path`. Returns
    the ticket idx. The work_ticket_step rows cascade-delete with the ticket in
    the wt_client teardown."""
    action_id, version = action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)

    for attempt in attempts:
        # state='failed' requires the (failure_kind, failure_reason) pair per
        # the work_ticket_step_failure_consistent CHECK.
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket_step"
            " (work_ticket_idx, step_index, attempt, step_name, compute_target, state,"
            "  failure_kind, failure_reason)"
            " VALUES ($1, 0, $2, $3, 'slurm', 'failed', 'oom_killed', 'seeded for logs test')",
            idx,
            attempt,
            _LOGS_STEP_NAME,
        )
        logs_dir = tmp_path / str(idx) / _LOGS_STEP_NAME / f"attempt-{attempt}" / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        if stderr_by_attempt and attempt in stderr_by_attempt:
            (logs_dir / "stderr").write_text(stderr_by_attempt[attempt])
        if stdout_by_attempt and attempt in stdout_by_attempt:
            (logs_dir / "stdout").write_text(stdout_by_attempt[attempt])

    from qiita_control_plane.main import app

    app.state.settings = dataclasses.replace(app.state.settings, path_scratch_ticket=tmp_path)
    return idx


async def test_get_step_logs_originator_reads_stderr_tail(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """The originator gets a step attempt's stdout/stderr tail off shared
    scratch — the no-sudo diagnosis path."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: "loading reference...\noom_kill event\n"},
        stdout_by_attempt={0: "starting\n"},
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["work_ticket_idx"] == idx
    assert body["step_index"] == 0
    assert body["attempt"] == 0
    assert body["step_name"] == _LOGS_STEP_NAME
    assert "oom_kill event" in body["stderr"]
    assert "starting" in body["stdout"]
    assert body["stderr_truncated"] is False


async def test_get_step_logs_reads_the_files_off_the_event_loop(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path, monkeypatch
):
    """Both stream reads run in a worker thread, not on the event loop's thread, so a
    slow read of shared scratch does not stall every other request."""
    import threading

    from qiita_control_plane.routes import work_ticket as work_ticket_routes

    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: "err\n"},
        stdout_by_attempt={0: "out\n"},
    )
    read = work_ticket_routes.read_step_log_tail
    threads: list[int] = []

    def _recording(log, *, max_lines):
        threads.append(threading.get_ident())
        return read(log, max_lines=max_lines)

    monkeypatch.setattr(work_ticket_routes, "read_step_log_tail", _recording)
    loop_thread = threading.get_ident()

    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )

    assert resp.status_code == 200, resp.text
    assert (resp.json()["stdout"], resp.json()["stderr"]) == ("out", "err")
    assert len(threads) == 2
    assert loop_thread not in threads


async def test_get_step_logs_of_a_ticket_deleted_after_its_visibility_check(
    wt_client,
    postgres_pool,
    postgres_url,
    admin_token,
    reference_action,
    reference_idx,
    tmp_path,
    monkeypatch,
):
    """Another connection deletes the ticket, and its step rows with it, after the
    route has checked that the caller may read it and before it reads the step rows.
    The rows come from the check's snapshot, so the logs are served; at READ
    COMMITTED the route would find no step row and answer 404."""
    import threading

    from qiita_control_plane.routes import work_ticket as work_ticket_routes

    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: "err\n"},
    )
    deleted: list[str] = []

    async def _delete() -> None:
        conn = await asyncpg.connect(postgres_url)
        try:
            deleted.append(
                await conn.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
            )
        finally:
            await conn.close()

    load_step_progress = work_ticket_routes.load_step_progress

    async def _delete_concurrently_then_load(*args, **kwargs):
        # The delete commits on a connection of its own, in a thread with its own
        # event loop, after the visibility check and before the step rows are read.
        thread = threading.Thread(target=asyncio.run, args=(_delete(),))
        thread.start()
        thread.join()
        return await load_step_progress(*args, **kwargs)

    monkeypatch.setattr(work_ticket_routes, "load_step_progress", _delete_concurrently_then_load)

    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )

    assert deleted == ["DELETE 1"]
    assert resp.status_code == 200, resp.text
    assert (resp.json()["attempt"], resp.json()["stderr"]) == (0, "err")


async def test_get_step_logs_defaults_to_latest_attempt(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """With no `attempt` query param the route returns the highest recorded
    attempt; an explicit `attempt` pins an earlier one."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        attempts=(0, 1),
        stderr_by_attempt={0: "first attempt\n", 1: "second attempt\n"},
    )
    headers = {"Authorization": f"Bearer {token}"}

    latest = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0), headers=headers
    )
    assert latest.status_code == 200, latest.text
    assert latest.json()["attempt"] == 1
    assert "second attempt" in latest.json()["stderr"]

    pinned = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        params={"attempt": 0},
        headers=headers,
    )
    assert pinned.status_code == 200, pinned.text
    assert pinned.json()["attempt"] == 0
    assert "first attempt" in pinned.json()["stderr"]


async def test_get_step_logs_tail_lines_bounds_and_flags_truncation(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """`tail_lines` bounds each stream from the end and sets the truncation
    flag when older lines were dropped."""
    token, _ = admin_token
    body_text = "\n".join(f"line{i}" for i in range(50)) + "\n"
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: body_text},
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        params={"tail_lines": 3},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["stderr"].splitlines() == ["line47", "line48", "line49"]
    assert body["stderr_truncated"] is True


async def test_get_step_logs_tail_lines_out_of_range_422(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """`tail_lines` is bounded (ge=1, le=max); both ends 422, pinned to the
    configured boundary so a change to the bound is caught here."""
    from qiita_control_plane.routes.work_ticket import _STEP_LOGS_MAX_TAIL_LINES

    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client, postgres_pool, token, reference_action, reference_idx, tmp_path
    )
    headers = {"Authorization": f"Bearer {token}"}
    for bad in ("0", str(_STEP_LOGS_MAX_TAIL_LINES + 1)):
        resp = await wt_client.get(
            URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
            params={"tail_lines": bad},
            headers=headers,
        )
        assert resp.status_code == 422, (bad, resp.text)


async def test_get_step_logs_step_name_with_separator_500(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """A step_name carrying a path separator (would escape the ticket root) is a
    contract violation — the route fails loud with 500, never reads the file."""
    token, _ = admin_token
    action_id, version = reference_action
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json=_body(action_id, version, reference_idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    wt_client._created_tickets.append(idx)
    await postgres_pool.execute(
        "INSERT INTO qiita.work_ticket_step"
        " (work_ticket_idx, step_index, attempt, step_name, compute_target, state,"
        "  failure_kind, failure_reason)"
        " VALUES ($1, 0, 0, $2, 'slurm', 'failed', 'oom_killed', 'seeded')",
        idx,
        "evil/../etc",
    )
    from qiita_control_plane.main import app

    app.state.settings = dataclasses.replace(app.state.settings, path_scratch_ticket=tmp_path)
    got = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert got.status_code == 500, got.text


async def test_get_step_logs_missing_log_file_is_empty_not_error(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """A step that never wrote a stream comes back as an empty string, 200 —
    not a 404 / 500."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: "only stderr here\n"},
        # no stdout file written
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["stdout"] == ""
    assert resp.json()["stderr"] == "only stderr here"


@pytest.mark.parametrize("tail_lines", [200, 5000])
async def test_get_step_logs_after_scratch_reclaim_serves_the_same_tail(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path, tail_lines
):
    """Reclaim gzips the logs; the route serves the same text and truncation flags
    from the tail it kept, with a stderr past the byte cap and a stdout under it."""
    from qiita_control_plane.scratch_reclaim import reclaim_workspace

    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client,
        postgres_pool,
        token,
        reference_action,
        reference_idx,
        tmp_path,
        stderr_by_attempt={0: "".join(f"binning warning {i}\n" for i in range(100_000))},
        stdout_by_attempt={0: '{"status": "ok"}\n'},
    )

    async def logs() -> dict:
        resp = await wt_client.get(
            URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
            params={"tail_lines": tail_lines},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200, resp.text
        return resp.json()

    before = await logs()
    assert reclaim_workspace(tmp_path, idx) == []
    logs_dir = tmp_path / str(idx) / _LOGS_STEP_NAME / "attempt-0" / "logs"
    assert sorted(p.name for p in logs_dir.iterdir()) == [
        "stderr.gz",
        "stderr.tail",
        "stdout.gz",
        "stdout.tail",
    ]

    after = await logs()

    assert after == before
    assert before["stderr_truncated"] is True
    assert before["stderr"].endswith("binning warning 99999")


async def test_get_step_logs_unknown_step_or_attempt_404(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """An out-of-range step index and an unknown attempt both 404 (the same
    response a genuinely missing ticket returns)."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client, postgres_pool, token, reference_action, reference_idx, tmp_path
    )
    headers = {"Authorization": f"Bearer {token}"}

    bad_step = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=9), headers=headers
    )
    assert bad_step.status_code == 404, bad_step.text

    bad_attempt = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        params={"attempt": 99},
        headers=headers,
    )
    assert bad_attempt.status_code == 404, bad_attempt.text


async def test_get_step_logs_missing_ticket_404(wt_client, admin_token):
    """An unknown ticket idx → 404."""
    token, _ = admin_token
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=99_999_999, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404, resp.text


async def test_get_step_logs_anonymous_401(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """No credentials → 401, before any ownership disclosure."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client, postgres_pool, token, reference_action, reference_idx, tmp_path
    )
    resp = await wt_client.get(URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0))
    assert resp.status_code == 401, resp.text


async def test_get_step_logs_non_owner_404(
    wt_client, postgres_pool, admin_token, regular_token, reference_action, reference_idx, tmp_path
):
    """A non-originator without the bypass role gets 404, not 403 — the same
    enumeration-safe response GET /work-ticket/{idx} returns."""
    owner_tok, _ = admin_token
    other_tok, _ = regular_token
    idx = await _seed_ticket_with_step_logs(
        wt_client, postgres_pool, owner_tok, reference_action, reference_idx, tmp_path
    )
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {other_tok}"},
    )
    assert resp.status_code == 404, resp.text


async def test_get_step_logs_unconfigured_scratch_500(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, tmp_path
):
    """A CP with no `path_scratch_ticket` configured is a misconfigured deploy,
    not a client error — fail loud with 500."""
    token, _ = admin_token
    idx = await _seed_ticket_with_step_logs(
        wt_client, postgres_pool, token, reference_action, reference_idx, tmp_path
    )
    from qiita_control_plane.main import app

    app.state.settings = dataclasses.replace(app.state.settings, path_scratch_ticket=None)
    resp = await wt_client.get(
        URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=idx, step_index=0),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 500, resp.text


# ---------------------------------------------------------------------------
# Follow-on tickets (on_success)
# ---------------------------------------------------------------------------


@pytest.fixture
async def follow_on_action(postgres_pool):
    """A second sequenced_pool action, the shape a follow-on names: requires an
    integer `trim`, so a context without one is refused."""
    action_id, version = await _seed_action(
        postgres_pool,
        context_schema={
            "type": "object",
            "required": ["trim"],
            "properties": {"trim": {"type": "integer", "minimum": 6}},
        },
        target_kind="sequenced_pool",
        action_id="wt-follow-on-action",
        scopes=[],
    )
    yield action_id, version
    await _drop_action(postgres_pool, action_id, version)


def _with_follow_on(body: dict, action_id: str, version: str, context: dict) -> dict:
    return {
        **body,
        "on_success": {
            "action_id": action_id,
            "action_version": version,
            "action_context": context,
        },
    }


async def _ticket_gate_state(postgres_pool, idx: int) -> tuple:
    row = await postgres_pool.fetchrow(
        "SELECT state::text, transient_reason FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        idx,
    )
    return tuple(row.values())


def _record_runs(monkeypatch) -> list[int]:
    """Replace the autouse no-op `_run_and_log` with one that records each ticket run."""
    ran: list[int] = []

    async def _record(_app, idx, **_kwargs):
        ran.append(idx)

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _record)
    return ran


async def test_a_submission_before_the_data_plane_is_up_waits_for_it(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, monkeypatch
):
    """A ticket submitted while the data plane gate is closed is accepted, waits
    PENDING with a transient_reason, and runs once the gate opens."""
    from qiita_control_plane.main import app

    ran = _record_runs(monkeypatch)
    token, _ = admin_token
    action_id, version = reference_action
    async with closed_data_plane_gate(app) as gate:
        resp = await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(action_id, version, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 202, resp.text
        idx = resp.json()["work_ticket_idx"]
        wt_client._created_tickets.append(idx)
        await wait_until_gated(postgres_pool, idx)
        assert ran == []
        assert await _ticket_gate_state(postgres_pool, idx) == (
            WorkTicketState.PENDING.value,
            DATA_PLANE_GATE_REASON,
        )

        gate.set()
        await asyncio.gather(*app.state.running_dispatches)
    assert ran == [idx]
    assert await _ticket_gate_state(postgres_pool, idx) == (WorkTicketState.PENDING.value, None)


async def test_a_dispatch_cancelled_while_it_waits_for_the_data_plane_clears_its_reason(
    wt_client, postgres_pool, admin_token, reference_action, reference_idx, monkeypatch
):
    """Shutdown cancels a dispatch still waiting on the gate; the ticket must not keep
    a reason that no longer holds."""
    from qiita_control_plane.main import app

    ran = _record_runs(monkeypatch)
    token, _ = admin_token
    action_id, version = reference_action
    async with closed_data_plane_gate(app):
        resp = await wt_client.post(
            URL_WORK_TICKET_PREFIX,
            json=_body(action_id, version, reference_idx),
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 202, resp.text
        idx = resp.json()["work_ticket_idx"]
        wt_client._created_tickets.append(idx)
        await wait_until_gated(postgres_pool, idx)
        tasks = list(app.state.running_dispatches)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert ran == []
    assert await _ticket_gate_state(postgres_pool, idx) == (WorkTicketState.PENDING.value, None)


async def _submit_with_follow_on(
    wt_client, token, sequenced_pool_action, follow_on_action, pool, ingest_dir, context
):
    action_id, version = sequenced_pool_action
    run_idx, pool_idx = pool
    body = _with_follow_on(
        _sequenced_pool_body(action_id, version, pool_idx, run_idx, ingest_dir),
        *follow_on_action,
        context,
    )
    return await wt_client.post(
        URL_WORK_TICKET_PREFIX, json=body, headers={"Authorization": f"Bearer {token}"}
    )


async def _complete(postgres_pool, idx: int) -> None:
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state"
        " WHERE work_ticket_idx = $1",
        idx,
        WorkTicketState.COMPLETED.value,
    )


async def _follow_on_outcome(postgres_pool, parent_idx: int) -> tuple:
    row = await postgres_pool.fetchrow(
        "SELECT follow_on_work_ticket_idx, follow_on_error"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        parent_idx,
    )
    return tuple(row.values())


async def _pool_tickets(postgres_pool, pool, action_id: str) -> list[int]:
    _, pool_idx = pool
    rows = await postgres_pool.fetch(
        "SELECT work_ticket_idx FROM qiita.work_ticket"
        " WHERE sequenced_pool_idx = $1 AND action_id = $2 ORDER BY work_ticket_idx",
        pool_idx,
        action_id,
    )
    return [r["work_ticket_idx"] for r in rows]


async def test_submit_on_success_persists_and_round_trips(
    wt_client,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """The follow-on is stored with the ticket and returned on GET, with no
    outcome yet."""
    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    assert resp.status_code == 202, resp.text
    idx = resp.json()["work_ticket_idx"]
    got = await wt_client.get(
        URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=idx),
        headers={"Authorization": f"Bearer {token}"},
    )
    assert got.status_code == 200, got.text
    ticket = got.json()
    assert ticket["on_success"] == {
        "action_id": follow_on_action[0],
        "action_version": follow_on_action[1],
        "action_context": {"trim": 150},
        "on_success": None,
    }
    assert ticket["follow_on_work_ticket_idx"] is None
    assert ticket["follow_on_error"] is None


async def test_submit_on_success_invalid_context_refused_up_front(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A follow-on that could never pass its own gate refuses the parent, and
    nothing is inserted."""
    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 2},
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == "on_success was refused"
    assert detail["on_success_detail"]["reason"] == (
        "action_context does not match action.context_schema"
    )
    _, pool_idx = sequenced_pool_for_wt
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", pool_idx
        )
        == 0
    )


async def test_submit_on_success_unknown_action_404(
    wt_client, admin_token, sequenced_pool_action, sequenced_pool_for_wt, ingest_dir
):
    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        ("no-such-action", "0.0.0"),
        sequenced_pool_for_wt,
        ingest_dir,
        {},
    )
    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"]["reason"] == "on_success was refused"


async def test_submit_on_success_target_kind_mismatch_422(
    wt_client,
    admin_token,
    sequenced_pool_action,
    reference_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """The follow-on runs on the parent's scope, so its action must target the
    same kind."""
    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        reference_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {},
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["on_success_detail"]["reason"] == (
        "scope_target.kind does not match action.target_kind"
    )


async def test_follow_on_submitted_once_when_parent_completes(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """On completion the follow-on is submitted as the originator on the same
    pool, recorded on the parent, and a second hook call is a no-op."""
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, admin_idx = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)

    await submit_follow_on(app, parent_idx)
    await submit_follow_on(app, parent_idx)

    _, pool_idx = sequenced_pool_for_wt
    parent = await postgres_pool.fetchrow(
        "SELECT follow_on_work_ticket_idx, follow_on_error"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        parent_idx,
    )
    assert parent["follow_on_error"] is None
    children = await postgres_pool.fetch(
        "SELECT work_ticket_idx, action_id, originator_principal_idx, action_context, state"
        " FROM qiita.work_ticket WHERE sequenced_pool_idx = $1 AND work_ticket_idx <> $2",
        pool_idx,
        parent_idx,
    )
    assert len(children) == 1
    child = children[0]
    assert child["work_ticket_idx"] == parent["follow_on_work_ticket_idx"]
    assert child["action_id"] == follow_on_action[0]
    assert child["originator_principal_idx"] == admin_idx
    assert json.loads(child["action_context"]) == {"trim": 150}
    assert child["state"] == WorkTicketState.PENDING.value


async def test_follow_on_refusal_recorded_on_parent(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A follow-on refused at completion (here: the same action already in
    flight on the pool) is recorded, not dropped."""
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, _ = admin_token
    run_idx, pool_idx = sequenced_pool_for_wt
    blocker = await wt_client.post(
        URL_WORK_TICKET_PREFIX,
        json={
            "action_id": follow_on_action[0],
            "action_version": follow_on_action[1],
            "scope_target": {
                "kind": "sequenced_pool",
                "sequenced_pool_idx": pool_idx,
                "sequencing_run_idx": run_idx,
            },
            "action_context": {"trim": 150},
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert blocker.status_code == 202, blocker.text
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)

    await submit_follow_on(app, parent_idx)

    parent = await postgres_pool.fetchrow(
        "SELECT follow_on_work_ticket_idx, follow_on_error"
        " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        parent_idx,
    )
    assert parent["follow_on_work_ticket_idx"] is None
    assert parent["follow_on_error"].startswith("HTTP 409: ")
    assert str(blocker.json()["work_ticket_idx"]) in parent["follow_on_error"]


@pytest.mark.parametrize(
    "state",
    [
        WorkTicketState.FAILED,
        WorkTicketState.NO_DATA,
        WorkTicketState.PROCESSING,
        WorkTicketState.CANCELLED,
    ],
)
async def test_follow_on_not_submitted_unless_completed(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
    state,
):
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    failure = state == WorkTicketState.FAILED
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state,"
        " failure_type = $3, failure_stage = $4, failure_reason = $5"
        " WHERE work_ticket_idx = $1",
        parent_idx,
        state.value,
        "permanent" if failure else None,
        "finalize" if failure else None,
        "x" if failure else None,
    )

    await submit_follow_on(app, parent_idx)

    assert await _follow_on_outcome(postgres_pool, parent_idx) == (None, None)
    assert await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0]) == []


async def test_reconcile_follow_ons_submits_one_with_no_outcome(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A completed ticket whose follow-on has no outcome (no hook saw it complete)
    is submitted at startup."""
    from qiita_control_plane.follow_on import reconcile_follow_ons
    from qiita_control_plane.main import app

    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)

    await reconcile_follow_ons(app)

    children = await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0])
    assert await _follow_on_outcome(postgres_pool, parent_idx) == (children[0], None)
    assert len(children) == 1


async def test_a_follow_on_reconciled_before_the_data_plane_is_up_waits_for_it(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
    monkeypatch,
):
    """A follow-on submitted by the startup reconcile while the data plane gate is
    closed is created but not run, and runs once the gate opens."""
    from qiita_control_plane.follow_on import reconcile_follow_ons
    from qiita_control_plane.main import app

    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await asyncio.gather(*app.state.running_dispatches)
    await _complete(postgres_pool, parent_idx)

    ran = _record_runs(monkeypatch)
    async with closed_data_plane_gate(app) as gate:
        await reconcile_follow_ons(app)
        (child,) = await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0])
        await wait_until_gated(postgres_pool, child)
        assert ran == []

        gate.set()
        await asyncio.gather(*app.state.running_dispatches)
    assert ran == [child]


async def test_follow_on_is_never_created_twice(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """The parent records its follow-on in the transaction that creates it, so a
    second submission — even after the first follow-on FAILED, which no dedupe
    blocks — is rolled back, and a recorded follow-on is never re-submitted."""
    from qiita_control_plane.auth.principal import load_human_user
    from qiita_control_plane.follow_on import reconcile_follow_ons, submit_follow_on
    from qiita_control_plane.main import app
    from qiita_control_plane.routes.work_ticket import fetch_work_ticket
    from qiita_control_plane.work_ticket_submit import (
        FollowOnAlreadyRecordedError,
        submit_work_ticket_core,
    )

    token, admin_idx = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)
    await submit_follow_on(app, parent_idx)
    (child_idx,) = await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0])
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state,"
        " failure_type = 'permanent', failure_stage = 'finalize', failure_reason = 'x'"
        " WHERE work_ticket_idx = $1",
        child_idx,
        WorkTicketState.FAILED.value,
    )

    parent = await fetch_work_ticket(postgres_pool, parent_idx)
    with pytest.raises(FollowOnAlreadyRecordedError):
        await submit_work_ticket_core(
            app=app,
            principal=await load_human_user(postgres_pool, admin_idx),
            body=parent.on_success.as_request(parent.scope_target),
            follow_on_of=parent_idx,
        )
    await submit_follow_on(app, parent_idx)
    await reconcile_follow_ons(app)

    assert await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0]) == [
        child_idx
    ]
    assert await _follow_on_outcome(postgres_pool, parent_idx) == (child_idx, None)


async def test_concurrent_follow_on_submissions_create_one_ticket(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """Two callers racing to submit one parent's follow-on (the completion hook
    and the startup reconcile, say) leave exactly one ticket, recorded as created."""
    import asyncio

    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)

    await asyncio.gather(*(submit_follow_on(app, parent_idx) for _ in range(4)))

    children = await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0])
    assert len(children) == 1
    assert await _follow_on_outcome(postgres_pool, parent_idx) == (children[0], None)


async def test_follow_on_transient_failure_is_left_for_retry(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
    monkeypatch,
):
    """A 5xx during submission records nothing, so the startup reconcile
    submits the follow-on once the cause is gone."""
    from fastapi import HTTPException

    from qiita_control_plane import work_ticket_submit as work_ticket_submit_mod
    from qiita_control_plane.follow_on import reconcile_follow_ons, submit_follow_on
    from qiita_control_plane.main import app

    token, _ = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)

    async def _unavailable(**_kwargs):
        raise HTTPException(status_code=503, detail="compute backend unavailable")

    with monkeypatch.context() as m:
        m.setattr(work_ticket_submit_mod, "submit_work_ticket_core", _unavailable)
        with pytest.raises(HTTPException):
            await submit_follow_on(app, parent_idx)
    assert await _follow_on_outcome(postgres_pool, parent_idx) == (None, None)

    await reconcile_follow_ons(app)

    (child_idx,) = await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0])
    assert await _follow_on_outcome(postgres_pool, parent_idx) == (child_idx, None)


async def test_follow_on_refused_when_the_originator_is_disabled(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """The originator is re-loaded at completion; one who can no longer act gets
    the follow-on refused and recorded, not submitted."""
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, admin_idx = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await _complete(postgres_pool, parent_idx)
    await postgres_pool.execute(
        "UPDATE qiita.principal SET disabled = true, disabled_at = now(),"
        " disabled_by_idx = idx, disable_reason = 'test' WHERE idx = $1",
        admin_idx,
    )
    try:
        await submit_follow_on(app, parent_idx)
    finally:
        await postgres_pool.execute(
            "UPDATE qiita.principal SET disabled = false, disabled_at = NULL,"
            " disabled_by_idx = NULL, disable_reason = NULL WHERE idx = $1",
            admin_idx,
        )

    created, error = await _follow_on_outcome(postgres_pool, parent_idx)
    assert created is None
    assert error.startswith("the submitting user can no longer submit")
    assert await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0]) == []


async def test_follow_on_refused_when_the_originator_was_deleted(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A failed or cancelled ticket does not refuse its originator's delete, so its rerun can
    complete with a follow-on and no user to submit it as."""
    from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX

    from qiita_control_plane.auth.principal_delete import delete_user_principal
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, admin_idx = admin_token
    resp = await _submit_with_follow_on(
        wt_client,
        token,
        sequenced_pool_action,
        follow_on_action,
        sequenced_pool_for_wt,
        ingest_dir,
        {"trim": 150},
    )
    parent_idx = resp.json()["work_ticket_idx"]
    await postgres_pool.execute(
        "UPDATE qiita.work_ticket SET state = $2::qiita.work_ticket_state"
        " WHERE work_ticket_idx = $1",
        parent_idx,
        WorkTicketState.CANCELLED.value,
    )
    async with postgres_pool.acquire() as conn, conn.transaction():
        await delete_user_principal(
            conn, principal_idx=admin_idx, actor_principal_idx=SYSTEM_PRINCIPAL_IDX, reason="left"
        )
    await _complete(postgres_pool, parent_idx)

    await submit_follow_on(app, parent_idx)

    created, error = await _follow_on_outcome(postgres_pool, parent_idx)
    assert created is None
    assert error.startswith("the submitting user can no longer submit")
    assert await _pool_tickets(postgres_pool, sequenced_pool_for_wt, follow_on_action[0]) == []


async def test_on_success_refused_from_a_service_account(postgres_pool):
    from fastapi import HTTPException
    from qiita_common.models import WorkTicketCreateRequest

    from qiita_control_plane.auth.principal import ServiceAccount
    from qiita_control_plane.work_ticket_submit import _gate_follow_on

    body = WorkTicketCreateRequest.model_validate(
        {
            "action_id": "a",
            "action_version": "1.0.0",
            "scope_target": {
                "kind": "sequenced_pool",
                "sequenced_pool_idx": 1,
                "sequencing_run_idx": 1,
            },
            "on_success": {"action_id": "b", "action_version": "1.0.0"},
        }
    )
    service = ServiceAccount(
        principal_idx=1, name="svc", scopes=frozenset(), disabled=False, retired=False
    )
    with pytest.raises(HTTPException) as exc:
        await _gate_follow_on(pool=postgres_pool, settings=None, principal=service, parent=body)
    assert exc.value.status_code == 422
    assert exc.value.detail == {"reason": "on_success is only accepted from a human caller"}


async def test_follow_on_chain_runs_in_order(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A follow-on that carries its own on_success runs as a chain: completing
    each stage arms the next, on the same pool as the originator, and the last
    stage carries no follow-on."""
    from qiita_control_plane.follow_on import submit_follow_on
    from qiita_control_plane.main import app

    token, admin_idx = admin_token
    stage_c = await _seed_action(
        postgres_pool,
        context_schema={"type": "object", "properties": {}},
        target_kind="sequenced_pool",
        action_id="wt-follow-on-stage-c",
        scopes=[],
    )
    try:
        a_id, a_ver = sequenced_pool_action
        b_id, b_ver = follow_on_action
        run_idx, pool_idx = sequenced_pool_for_wt
        body = _sequenced_pool_body(a_id, a_ver, pool_idx, run_idx, ingest_dir)
        body["on_success"] = {
            "action_id": b_id,
            "action_version": b_ver,
            "action_context": {"trim": 150},
            "on_success": {
                "action_id": stage_c[0],
                "action_version": stage_c[1],
                "action_context": {},
            },
        }
        resp = await wt_client.post(
            URL_WORK_TICKET_PREFIX, json=body, headers={"Authorization": f"Bearer {token}"}
        )
        assert resp.status_code == 202, resp.text
        a_idx = resp.json()["work_ticket_idx"]

        # A completes -> B is submitted, carrying C as its own on_success.
        await _complete(postgres_pool, a_idx)
        await submit_follow_on(app, a_idx)
        b_idx, b_err = await _follow_on_outcome(postgres_pool, a_idx)
        assert b_err is None
        assert b_idx is not None
        b = await postgres_pool.fetchrow(
            "SELECT action_id, on_success FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            b_idx,
        )
        assert b["action_id"] == b_id
        assert json.loads(b["on_success"])["action_id"] == stage_c[0]

        # B completes -> C is submitted; the last stage carries no follow-on.
        await _complete(postgres_pool, b_idx)
        await submit_follow_on(app, b_idx)
        c_idx, c_err = await _follow_on_outcome(postgres_pool, b_idx)
        assert c_err is None
        assert c_idx is not None
        c = await postgres_pool.fetchrow(
            "SELECT action_id, on_success, originator_principal_idx"
            " FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            c_idx,
        )
        assert c["action_id"] == stage_c[0]
        assert c["on_success"] is None
        assert c["originator_principal_idx"] == admin_idx
    finally:
        await _drop_action(postgres_pool, *stage_c)


async def test_submit_on_success_chain_deep_link_refused_up_front(
    wt_client,
    postgres_pool,
    admin_token,
    sequenced_pool_action,
    follow_on_action,
    sequenced_pool_for_wt,
    ingest_dir,
):
    """A later link of a chain that could never pass its own gate refuses the
    parent at submit, before anything is inserted."""
    token, _ = admin_token
    a_id, a_ver = sequenced_pool_action
    b_id, b_ver = follow_on_action
    run_idx, pool_idx = sequenced_pool_for_wt
    body = _sequenced_pool_body(a_id, a_ver, pool_idx, run_idx, ingest_dir)
    body["on_success"] = {
        "action_id": b_id,
        "action_version": b_ver,
        "action_context": {"trim": 150},  # valid
        "on_success": {
            "action_id": b_id,
            "action_version": b_ver,
            "action_context": {"trim": 2},  # invalid: trim below the schema minimum
        },
    }
    resp = await wt_client.post(
        URL_WORK_TICKET_PREFIX, json=body, headers={"Authorization": f"Bearer {token}"}
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == "on_success was refused"
    assert detail["on_success_detail"]["reason"] == (
        "action_context does not match action.context_schema"
    )
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", pool_idx
        )
        == 0
    )

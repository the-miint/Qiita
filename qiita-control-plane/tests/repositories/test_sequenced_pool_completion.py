"""DB tests for fetch_sequenced_pool_completion — the compute-on-read pool
completion rollup — and fetch_sequenced_pool_demux_state.

The masking buckets come from two sources: the `qiita.mask_sample` gate decides
completed and invalidated, work tickets supply the rest. Both span the per-sample
and the block masking paths. The ingest buckets come from each sample's newest
ingest record.

Each test seeds one principal + one run + one pool + the masking and ingest
actions, then attaches samples via `add_sample`, per-sample read-mask tickets via
`add_ticket`, gate rows via `add_gate`, block work via `add_block` (a block, its
members, and its block-scoped ticket), ingest tickets via `add_ingest` and reads
via `add_range`.
"""

import json
import secrets
import uuid
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from qiita_common.actions import (
    BAM_TO_PARQUET_ACTION_ID,
    BCL_CONVERT_ACTION_ID,
    BCL_CONVERT_SAMPLE_MAP_KEY,
    BLOCK_MASK_ACTION_ID,
    DOWNLOAD_ENA_STUDY_ACTION_ID,
    FASTQ_TO_PARQUET_ACTION_ID,
    GOLAY_DEMUX_ACTION_ID,
    GOLAY_DEMUX_BARCODE_MAP_KEY,
    READ_MASK_ACTION_ID,
)
from qiita_common.models import PoolCompletionStatus
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

from qiita_control_plane.repositories.sequencing_run import (
    fetch_sequenced_pool_completion,
    fetch_sequenced_pool_demux_state,
    fetch_sequenced_pool_read_mask_coverage,
    fetch_sequenced_pool_read_mask_ticket_state_counts,
)

pytestmark = pytest.mark.db


async def _delete_work_tickets(pool, actions) -> None:
    """Delete every work_ticket raised against these (action_id, version) pairs.

    Runs before the blocks: work_ticket.block_idx is a NO ACTION FK, so a block
    still referenced by a live ticket cannot be deleted.
    """
    for action_id, version in actions:
        await pool.execute(
            "DELETE FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
            action_id,
            version,
        )


@pytest_asyncio.fixture
async def pool_ctx(pool_ctx, postgres_pool):
    """Add the read-mask, read-mask-block, feature-to-profile, bcl-convert and
    golay-demux actions to the shared pool fixture, plus the helpers built on them:
    `add_ticket(prep_sample_idx, state)` (a per-sample read-mask ticket),
    `add_gate(prep_sample_idx, mask_idx, state)` (a qiita.mask_sample gate row)
    and `add_block(prep_sample_idxs, state, ...)` (a block, its members, and its
    block-scoped ticket). `add_sample` comes from the shared fixture.
    """
    owner_idx = pool_ctx["owner_idx"]
    pool_idx = pool_ctx["pool_idx"]
    # A read-mask action row so the work_ticket (action_id, action_version)
    # FK resolves. The completion query matches on the bare action_id (a sample
    # is "processed" once it has a mask), so the version is arbitrary here.
    action_id = READ_MASK_ACTION_ID
    action_version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
        ") VALUES ($1, $2, 'prep_sample'::qiita.scope_target_kind,"
        "          ARRAY['sequenced']::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
        "          $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        action_id,
        action_version,
        json.dumps({"service": False, "human_roles": ["user"]}),
    )
    # A bcl-convert action row so a pool-scoped demux work_ticket's FK resolves.
    # target_processing_kinds must be empty for a non-prep_sample target_kind
    # (action_processing_kinds_only_for_prep_sample CHECK).
    bcl_action_id = BCL_CONVERT_ACTION_ID
    bcl_action_version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
        ") VALUES ($1, $2, 'sequenced_pool'::qiita.scope_target_kind,"
        "          ARRAY[]::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
        "          $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        bcl_action_id,
        bcl_action_version,
        json.dumps({"service": False, "human_roles": ["user"]}),
    )
    # Its amplicon twin, golay-demux, demultiplexes a pool the same way.
    golay_action_id = GOLAY_DEMUX_ACTION_ID
    golay_action_version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
        ") VALUES ($1, $2, 'sequenced_pool'::qiita.scope_target_kind,"
        "          ARRAY[]::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
        "          $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        golay_action_id,
        golay_action_version,
        json.dumps({"service": False, "human_roles": ["user"]}),
    )

    # The block-scoped masking action. Its target_kind is 'block', and
    # target_processing_kinds must be empty for any non-prep_sample target_kind
    # (action_processing_kinds_only_for_prep_sample CHECK).
    block_action_id = BLOCK_MASK_ACTION_ID
    block_action_version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
        ") VALUES ($1, $2, 'block'::qiita.scope_target_kind,"
        "          ARRAY[]::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
        "          $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        block_action_id,
        block_action_version,
        json.dumps({"service": False, "human_roles": ["user"]}),
    )

    f2p_action_id = FASTQ_TO_PARQUET_ACTION_ID
    f2p_action_version = f"v-{uuid.uuid4()}"
    await postgres_pool.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, target_processing_kinds,"
        "  scopes, audience, context_schema, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
        ") VALUES ($1, $2, 'prep_sample'::qiita.scope_target_kind,"
        "          ARRAY['sequenced']::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
        "          $3::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
        f2p_action_id,
        f2p_action_version,
        json.dumps({"service": False, "human_roles": ["user"]}),
    )
    # The other ingest actions, so a sample's ingest records can be seeded.
    ingest_versions = {
        BCL_CONVERT_ACTION_ID: bcl_action_version,
        GOLAY_DEMUX_ACTION_ID: golay_action_version,
        FASTQ_TO_PARQUET_ACTION_ID: f2p_action_version,
    }
    for ingest_action_id, target_kind, kinds in (
        (BAM_TO_PARQUET_ACTION_ID, "prep_sample", ["sequenced"]),
        (DOWNLOAD_ENA_STUDY_ACTION_ID, "sequenced_pool", []),
    ):
        ingest_versions[ingest_action_id] = f"v-{uuid.uuid4()}"
        await postgres_pool.execute(
            "INSERT INTO qiita.action ("
            "  action_id, version, target_kind, target_processing_kinds,"
            "  scopes, audience, context_schema, steps,"
            "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status, failure_status"
            ") VALUES ($1, $2, $3::qiita.scope_target_kind,"
            "          $4::qiita.processing_kind[], ARRAY['prep_sample:write']::text[],"
            "          $5::jsonb, '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')",
            ingest_action_id,
            ingest_versions[ingest_action_id],
            target_kind,
            kinds,
            json.dumps({"service": False, "human_roles": ["user"]}),
        )
    seeded_actions = (
        (action_id, action_version),
        (bcl_action_id, bcl_action_version),
        (golay_action_id, golay_action_version),
        (block_action_id, block_action_version),
        (f2p_action_id, f2p_action_version),
        (BAM_TO_PARQUET_ACTION_ID, ingest_versions[BAM_TO_PARQUET_ACTION_ID]),
        (DOWNLOAD_ENA_STUDY_ACTION_ID, ingest_versions[DOWNLOAD_ENA_STUDY_ACTION_ID]),
    )

    masks: list[int] = []
    blocks: list[int] = []

    async def mint_mask(*, rype_ref=None, minimap2_ref=None):
        """Insert a mask_definition whose params name host references, so the
        reference-scoped completion can match a ticket's mask against a reference."""
        mask_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.mask_definition"
            "  (params_hash, filter_workflow, filter_version, params, created_by_idx)"
            " VALUES ($1, 'read-mask', '1.0', $2::jsonb, $3) RETURNING mask_idx",
            secrets.token_bytes(32),
            json.dumps(
                {"host_rype_reference_idx": rype_ref, "host_minimap2_reference_idx": minimap2_ref}
            ),
            owner_idx,
        )
        masks.append(mask_idx)
        return mask_idx

    _default_mask: list[int] = []

    async def default_mask():
        """One shared mask for tests that don't care which mask masked a sample.

        Minted lazily so a test that never needs a gate row doesn't seed one, and
        reused so two samples in the same test land under the same mask (which is
        what a real pool-wide submit produces)."""
        if not _default_mask:
            _default_mask.append(await mint_mask())
        return _default_mask[0]

    async def add_ticket(prep_sample_idx, state, mask_idx=None, gate=True):
        """Attach a per-sample read-mask ticket.

        A COMPLETED one also writes the 'completed' qiita.mask_sample gate row,
        because that is what the production terminal step does
        (`upsert_mask_sample_completed`) and the rollup reads the gate. Pass
        `gate=False` to seed the divergence the withdrawal cases need: a ticket
        that completed under a gate row that is no longer 'completed'.
        """
        # The work_ticket_failure_consistent CHECK requires the failure columns to
        # be set together on a FAILED ticket and all-NULL otherwise.
        failed = state == "failed"
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket"
            "  (action_id, action_version, originator_principal_idx,"
            "   scope_target_kind, prep_sample_idx, mask_idx, state,"
            "   failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, $3, 'prep_sample'::qiita.scope_target_kind, $4, $5,"
            "         $6::qiita.work_ticket_state,"
            "         $7::qiita.failure_type, $8::qiita.work_ticket_failure_stage, $9)",
            action_id,
            action_version,
            owner_idx,
            prep_sample_idx,
            mask_idx,
            state,
            "permanent" if failed else None,
            "finalize" if failed else None,
            "test failure" if failed else None,
        )
        if state == "completed" and gate:
            await add_gate(prep_sample_idx, mask_idx or await default_mask(), "completed")

    async def add_gate(prep_sample_idx, mask_idx, state):
        """Write the qiita.mask_sample gate row the masked-read consumers read.

        Inserted directly rather than through the repo writers: those refuse to
        complete over an invalidated row (that guard is `test_mask_lifecycle`'s
        subject), and what this module pins is what the ROLLUP makes of a row
        that already exists in each state."""
        withdrawn = state == "invalidated"
        await postgres_pool.execute(
            "INSERT INTO qiita.mask_sample"
            "  (mask_idx, prep_sample_idx, state,"
            "   invalidated_at, invalidated_by_idx, invalidation_reason)"
            " VALUES ($1, $2, $3, $4, $5, $6)",
            mask_idx,
            prep_sample_idx,
            state,
            # mask_sample_invalidation_fields is a biconditional: the three
            # provenance columns are set exactly when the state is 'invalidated'.
            datetime.now(UTC) if withdrawn else None,
            owner_idx if withdrawn else None,
            "test withdrawal" if withdrawn else None,
        )

    async def add_block(prep_sample_idxs, state, mask_idx=None):
        """Seed one block covering `prep_sample_idxs` plus its block-scoped ticket.

        Mint order follows the production one (block first, ticket scoped to it,
        then back-fill block.work_ticket_idx) because qiita.block.work_ticket_idx
        and qiita.work_ticket.block_idx reference each other."""
        block_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.block (state) VALUES ('pending') RETURNING block_idx"
        )
        blocks.append(block_idx)
        for ps_idx in prep_sample_idxs:
            await postgres_pool.execute(
                "INSERT INTO qiita.block_member"
                "  (block_idx, prep_sample_idx, min_sequence_idx, max_sequence_idx)"
                " VALUES ($1, $2, 0, 1)",
                block_idx,
                ps_idx,
            )
        failed = state == "failed"
        ticket_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.work_ticket"
            "  (action_id, action_version, originator_principal_idx,"
            "   scope_target_kind, block_idx, mask_idx, state,"
            "   failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, $3, 'block'::qiita.scope_target_kind, $4, $5,"
            "         $6::qiita.work_ticket_state,"
            "         $7::qiita.failure_type, $8::qiita.work_ticket_failure_stage, $9)"
            " RETURNING work_ticket_idx",
            block_action_id,
            block_action_version,
            owner_idx,
            block_idx,
            mask_idx,
            state,
            "permanent" if failed else None,
            "finalize" if failed else None,
            "test failure" if failed else None,
        )
        await postgres_pool.execute(
            "UPDATE qiita.block SET work_ticket_idx = $2 WHERE block_idx = $1",
            block_idx,
            ticket_idx,
        )
        return block_idx

    async def add_f2p_ticket(prep_sample_idx, state, mask_idx=None):
        """A fastq-to-parquet (ingest-and-mask) ticket — the other member of
        PER_SAMPLE_MASK_ACTION_IDS."""
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket"
            "  (action_id, action_version, originator_principal_idx,"
            "   scope_target_kind, prep_sample_idx, mask_idx, state)"
            " VALUES ($1, $2, $3, 'prep_sample'::qiita.scope_target_kind, $4, $5,"
            "         $6::qiita.work_ticket_state)",
            f2p_action_id,
            f2p_action_version,
            owner_idx,
            prep_sample_idx,
            mask_idx,
            state,
        )

    async def add_demux_ticket(state, *, golay=False):
        # The pool-scoped demux ticket (sequenced_pool scope target): bcl-convert,
        # or golay-demux for an amplicon pool.
        failed = state == "failed"
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket"
            "  (action_id, action_version, originator_principal_idx,"
            "   scope_target_kind, sequenced_pool_idx, state,"
            "   failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, $3, 'sequenced_pool'::qiita.scope_target_kind, $4,"
            "         $5::qiita.work_ticket_state,"
            "         $6::qiita.failure_type, $7::qiita.work_ticket_failure_stage, $8)",
            golay_action_id if golay else bcl_action_id,
            golay_action_version if golay else bcl_action_version,
            owner_idx,
            pool_idx,
            state,
            "permanent" if failed else None,
            "finalize" if failed else None,
            "test failure" if failed else None,
        )

    async def add_ingest(ingest_action_id, state, *, prep_sample_idx=None, roster=None, runs=None):
        """An ingest ticket: per-sample when `prep_sample_idx` is given, otherwise
        on the pool, carrying a bcl-convert / golay-demux `roster` of prep_sample_idxs
        or a download-ena-study's optional `runs` narrowing."""
        context = {}
        if ingest_action_id == BCL_CONVERT_ACTION_ID:
            context[BCL_CONVERT_SAMPLE_MAP_KEY] = [
                {"prep_sample_idx": ps, "pool_item_id": f"item-{ps}"} for ps in roster
            ]
        elif ingest_action_id == GOLAY_DEMUX_ACTION_ID:
            context[GOLAY_DEMUX_BARCODE_MAP_KEY] = [
                {"prep_sample_idx": ps, "barcode": f"B{ps}", "barcodes_are_rc": False}
                for ps in roster
            ]
        elif runs is not None:
            context[ENA_RUN_ACCESSIONS_KEY] = runs
        failed = state == "failed"
        await postgres_pool.execute(
            "INSERT INTO qiita.work_ticket"
            "  (action_id, action_version, originator_principal_idx, scope_target_kind,"
            "   prep_sample_idx, sequenced_pool_idx, state, action_context,"
            "   failure_type, failure_stage, failure_reason)"
            " VALUES ($1, $2, $3, $4::qiita.scope_target_kind, $5, $6,"
            "         $7::qiita.work_ticket_state, $8::jsonb,"
            "         $9::qiita.failure_type, $10::qiita.work_ticket_failure_stage, $11)",
            ingest_action_id,
            ingest_versions[ingest_action_id],
            owner_idx,
            "prep_sample" if prep_sample_idx else "sequenced_pool",
            prep_sample_idx,
            None if prep_sample_idx else pool_idx,
            state,
            json.dumps(context),
            "permanent" if failed else None,
            "finalize" if failed else None,
            "test failure" if failed else None,
        )

    async def add_range(prep_sample_idx):
        # A start far from anything else this worker seeds; ranges must not overlap.
        start = 10**12 + secrets.randbelow(10**9) * 1000
        await postgres_pool.execute(
            "INSERT INTO qiita.sequence_range"
            " (prep_sample_idx, sequence_idx_start, sequence_idx_stop, created_by_idx)"
            " VALUES ($1, $2, $3, $4)",
            prep_sample_idx,
            start,
            start + 9,
            owner_idx,
        )

    async def fail_download(sequenced_sample_idx):
        await postgres_pool.execute(
            "UPDATE qiita.sequenced_sample SET download_failure_reason = 'test',"
            " download_failure_type = 'permanent' WHERE idx = $1",
            sequenced_sample_idx,
        )

    pool_ctx.update(
        {
            "add_ingest": add_ingest,
            "add_range": add_range,
            "fail_download": fail_download,
            "add_ticket": add_ticket,
            "add_demux_ticket": add_demux_ticket,
            "add_gate": add_gate,
            "add_block": add_block,
            "add_f2p_ticket": add_f2p_ticket,
            "mint_mask": mint_mask,
        }
    )
    yield pool_ctx

    # This fixture finalizes before the shared one, so everything here lands
    # ahead of the entity sweep — which the work tickets require, since they
    # reference the prep_samples under RESTRICT.
    await _delete_work_tickets(postgres_pool, seeded_actions)
    # Gate rows and block membership before the masks and blocks they reference.
    if masks:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_sample WHERE mask_idx = ANY($1::bigint[])", masks
        )
    if blocks:
        await postgres_pool.execute(
            "DELETE FROM qiita.block_member WHERE block_idx = ANY($1::bigint[])", blocks
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.block WHERE block_idx = ANY($1::bigint[])", blocks
        )
    if masks:
        await postgres_pool.execute(
            "DELETE FROM qiita.mask_definition WHERE mask_idx = ANY($1::bigint[])", masks
        )
    for seeded_action_id, seeded_version in seeded_actions:
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
            seeded_action_id,
            seeded_version,
        )


async def test_empty_pool_is_all_zero(pool_ctx):
    """A pool with no samples: all buckets zero (the aggregate over zero rows is
    one all-zero row)."""
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 0
    assert row["samples_completed"] == 0
    assert row["samples_in_flight"] == 0
    assert row["samples_no_data"] == 0
    assert row["samples_failed"] == 0
    assert row["samples_not_submitted"] == 0


async def test_sample_without_ticket_is_not_submitted(pool_ctx):
    await pool_ctx["add_sample"]()
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_not_submitted"] == 1
    assert row["samples_completed"] == 0


async def test_each_terminal_state_buckets(pool_ctx):
    """One sample per bucket: completed, in-flight (processing), no-data, failed,
    and not-submitted — each lands in exactly one count, and the five sum to
    sample_count."""
    ps_done = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_done, "completed")
    ps_run = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_run, "processing")
    ps_empty = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_empty, "no_data")
    ps_fail = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_fail, "failed")
    await pool_ctx["add_sample"]()  # not submitted

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 5
    assert row["samples_completed"] == 1
    assert row["samples_in_flight"] == 1
    assert row["samples_no_data"] == 1
    assert row["samples_failed"] == 1
    assert row["samples_not_submitted"] == 1
    bucketed = (
        row["samples_completed"]
        + row["samples_in_flight"]
        + row["samples_no_data"]
        + row["samples_failed"]
        + row["samples_not_submitted"]
    )
    assert bucketed == row["sample_count"]


async def test_no_data_excluded_from_failed_bucket(pool_ctx):
    """A sample whose only ticket is NO_DATA (an empty well) counts as no_data,
    NOT failed — the whole point of the distinct terminal outcome."""
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "no_data")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_no_data"] == 1
    assert row["samples_failed"] == 0


async def test_no_data_wins_over_failed_retry(pool_ctx):
    """A sample with both a stale FAILED ticket and a NO_DATA ticket counts as
    no_data — no_data outranks failed, so an empty well that was retried then
    superseded doesn't get stuck in the failed bucket (and the pool can still
    reach `complete`)."""
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "failed")
    await pool_ctx["add_ticket"](ps, "no_data")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_no_data"] == 1
    assert row["samples_failed"] == 0


async def test_completed_plus_no_data_makes_pool_complete(pool_ctx):
    """A pool of real data with empty wells: completed + no_data == sample_count,
    so the PoolCompletionStatus `complete` flag fires (verified at the model
    layer; here we assert the buckets the flag reads)."""
    ps_done = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_done, "completed")
    ps_empty = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_empty, "no_data")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 2
    assert row["samples_completed"] + row["samples_no_data"] == row["sample_count"]
    assert row["samples_failed"] == 0


async def test_completed_wins_over_failed_retry(pool_ctx):
    """A sample with both a FAILED (first attempt) and a COMPLETED ticket counts
    as completed — completed has top precedence."""
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "failed")
    await pool_ctx["add_ticket"](ps, "completed")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_completed"] == 1
    assert row["samples_failed"] == 0


async def test_in_flight_wins_over_failed(pool_ctx):
    """A sample with a FAILED first attempt and a QUEUED resubmission (no
    COMPLETED) counts as in-flight, not failed — work is ongoing."""
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "failed")
    await pool_ctx["add_ticket"](ps, "queued")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_in_flight"] == 1
    assert row["samples_failed"] == 0


async def test_retired_sample_excluded(pool_ctx):
    """A retired prep_sample contributes to no bucket, even with a COMPLETED
    ticket — it is out of the pool's active set."""
    ps_active = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_active, "completed")
    ps_retired = (await pool_ctx["add_sample"](retired=True)).prep_sample_idx
    await pool_ctx["add_ticket"](ps_retired, "completed")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_completed"] == 1


async def test_flagged_sample_excluded(pool_ctx):
    """An ENA-flagged prep_sample contributes to no bucket, even with a
    COMPLETED ticket — the same exclusion as a retired one."""
    ps_active = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_active, "completed")
    ps_flagged = (await pool_ctx["add_sample"](ena_status="suppressed")).prep_sample_idx
    await pool_ctx["add_ticket"](ps_flagged, "completed")
    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_completed"] == 1


async def test_flagged_sample_excluded_from_read_mask_ticket_state_counts(pool_ctx):
    ps_active = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_active, "completed")
    ps_flagged = (await pool_ctx["add_sample"](ena_status="suppressed")).prep_sample_idx
    await pool_ctx["add_ticket"](ps_flagged, "completed")
    counts = await fetch_sequenced_pool_read_mask_ticket_state_counts(
        pool_ctx["pool"], pool_ctx["pool_idx"]
    )
    assert counts == {"completed": 1}


async def test_flagged_sample_excluded_from_read_mask_coverage(pool_ctx):
    ps_active = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_active, "completed")
    ps_flagged = (await pool_ctx["add_sample"](ena_status="suppressed")).prep_sample_idx
    await pool_ctx["add_ticket"](ps_flagged, "completed")
    coverage = await fetch_sequenced_pool_read_mask_coverage(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert coverage["sample_count"] == 1
    assert coverage["samples_with_ticket"] == 1


# ---------------------------------------------------------------------------
# The gate decides completed / invalidated — a withdrawn run is not usable
# ---------------------------------------------------------------------------


async def test_withdrawn_run_is_invalidated_not_completed(pool_ctx):
    """A withdrawn run keeps its COMPLETED work ticket, so only the gate can
    report it — see `fetch_sequenced_pool_completion` for why."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask, gate=False)
    await pool_ctx["add_gate"](ps, mask, "invalidated")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 1
    assert row["samples_invalidated"] == 1
    assert row["samples_completed"] == 0


async def test_the_ticket_alone_would_have_called_it_completed(pool_ctx):
    """The control: the identical sample, differing only in the gate row's state,
    counts as completed — so the invalidated result above is attributable to the
    withdrawal and not to the ticket being miscounted."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask, gate=False)
    await pool_ctx["add_gate"](ps, mask, "completed")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_completed"] == 1
    assert row["samples_invalidated"] == 0


async def test_withdrawal_outranks_a_running_remask(pool_ctx):
    """`invalidated` outranks `in_flight`: the sample reads withdrawn even while a
    re-mask runs."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask, gate=False)
    await pool_ctx["add_gate"](ps, mask, "invalidated")
    await pool_ctx["add_ticket"](ps, "queued", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_invalidated"] == 1
    assert row["samples_in_flight"] == 0


async def test_a_second_mask_that_completed_keeps_the_sample_usable(pool_ctx):
    """Withdrawal is per (mask, sample). A sample withdrawn under one mask but
    completed under another still has a usable pass-set, so completed outranks
    invalidated."""
    withdrawn_mask = await pool_ctx["mint_mask"]()
    good_mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_gate"](ps, withdrawn_mask, "invalidated")
    await pool_ctx["add_gate"](ps, good_mask, "completed")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_completed"] == 1
    assert row["samples_invalidated"] == 0


async def test_a_completed_ticket_with_no_gate_row_still_counts_as_masked(pool_ctx):
    """The gate is the primary source but not a replacement for the ticket arm.

    `repositories.mask_definition._MASKED_SAMPLE_CTE` resolves the two by
    anti-join — gate row wins wherever one exists, the ticket arm supplies the
    pairs it does not cover — and this rollup has to agree with it, or the same
    sample is `completed` in `GET /mask-definition` and never-submitted here.
    """
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask, gate=False)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_completed"] == 1
    assert row["samples_not_submitted"] == 0


async def test_a_gate_row_still_overrides_its_own_ticket(pool_ctx):
    """The control for the case above, and the reason it is an anti-join rather
    than an OR: where a gate row exists it decides, so a withdrawal is not undone
    by the COMPLETED ticket underneath it."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask, gate=False)
    await pool_ctx["add_gate"](ps, mask, "invalidated")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_invalidated"] == 1
    assert row["samples_completed"] == 0


async def test_a_cancelled_ticket_is_not_reported_as_never_submitted(pool_ctx):
    """CANCELLED is terminal and is neither no_data nor failed, so it falls to the
    residual. `WorkTicketState` names the pool rollups as a place a deliberate
    stop should stay legible, so it gets its own bucket rather than reading as a
    sample nobody tried to mask."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "cancelled", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_cancelled"] == 1
    assert row["samples_not_submitted"] == 0


async def test_a_pending_gate_awaiting_its_flip_is_outstanding_not_unsubmitted(pool_ctx):
    """'pending' is the third MaskSampleState and needs an arm of its own.

    A gate row exists (so the ticket arm is anti-joined away) while every
    covering ticket has reached COMPLETED and the flip has not landed. With no
    arm for it the sample matched nothing and fell to the residual — reported as
    never submitted, which tells the operator to re-submit a sample a block
    re-plan then refuses with BlockMaskResubmitError."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_gate"](ps, mask, "pending")
    await pool_ctx["add_block"]([ps], "completed", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_in_flight"] == 1
    assert row["samples_not_submitted"] == 0


async def test_a_pending_gate_does_not_hide_a_failed_block(pool_ctx):
    """The control that bounds the arm above: 'pending' only rescues a sample
    when no terminal ticket state says what became of it. A block that failed
    leaves the gate at 'pending' forever, and reading that as outstanding would
    hide the failure behind a bucket that says "still coming"."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_gate"](ps, mask, "pending")
    await pool_ctx["add_block"]([ps], "failed", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_failed"] == 1
    assert row["samples_in_flight"] == 0


async def test_a_deliberate_stop_outranks_the_failure_it_stopped(pool_ctx):
    """`WorkTicketState` keeps CANCELLED distinct from FAILED so a deliberate stop
    stays legible in the pool rollups "rather than masquerading as a genuine
    failure". An operator cancels to stop a failing retry loop, so the stale
    FAILED is exactly what would hide the cancel if failed outranked it."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "failed", mask_idx=mask)
    await pool_ctx["add_ticket"](ps, "cancelled", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_cancelled"] == 1
    assert row["samples_failed"] == 0


# ---------------------------------------------------------------------------
# The block masking path — one ticket, many samples, no prep_sample_idx
# ---------------------------------------------------------------------------


async def test_block_masked_sample_is_completed_not_not_submitted(pool_ctx):
    """A block ticket carries block_idx with prep_sample_idx NULL, so the gate is
    what makes block-path masking visible here."""
    mask = await pool_ctx["mint_mask"]()
    ps_a = (await pool_ctx["add_sample"]()).prep_sample_idx
    ps_b = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_block"]([ps_a, ps_b], "completed", mask_idx=mask)
    await pool_ctx["add_gate"](ps_a, mask, "completed")
    await pool_ctx["add_gate"](ps_b, mask, "completed")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 2
    assert row["samples_completed"] == 2
    assert row["samples_not_submitted"] == 0


async def test_coverage_and_completion_disagree_on_a_block_masked_sample(pool_ctx):
    """The two rollups behind `work-ticket/summary` and `completion` answer
    different questions, which is why the first has its own coverage query rather
    than subtracting the second's residual.

    A block-masked sample is the case that separates them: it is masked, and it
    has no read-mask ticket of its own. Anything that re-derived one from the
    other would have to make one of these two assertions false."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_block"]([ps], "completed", mask_idx=mask)
    await pool_ctx["add_gate"](ps, mask, "completed")

    completion = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    coverage = await fetch_sequenced_pool_read_mask_coverage(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert completion["samples_completed"] == 1
    assert completion["samples_not_submitted"] == 0
    assert coverage["samples_with_ticket"] == 0


async def test_a_running_block_puts_every_member_in_flight(pool_ctx):
    """Reached through block_member: the block's ticket state describes each sample
    it covers, which is the only in-flight signal a block-path sample has while
    its gate row is still pending. The pending gate rows below are what the plan
    writes in production; the block ticket, not they, is what this asserts."""
    mask = await pool_ctx["mint_mask"]()
    ps_a = (await pool_ctx["add_sample"]()).prep_sample_idx
    ps_b = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_block"]([ps_a, ps_b], "processing", mask_idx=mask)
    await pool_ctx["add_gate"](ps_a, mask, "pending")
    await pool_ctx["add_gate"](ps_b, mask, "pending")

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_in_flight"] == 2
    assert row["samples_not_submitted"] == 0


async def test_a_failed_block_puts_every_member_in_failed(pool_ctx):
    mask = await pool_ctx["mint_mask"]()
    ps_a = (await pool_ctx["add_sample"]()).prep_sample_idx
    ps_b = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_gate"](ps_a, mask, "pending")
    await pool_ctx["add_gate"](ps_b, mask, "pending")
    await pool_ctx["add_block"]([ps_a, ps_b], "failed", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_failed"] == 2
    assert row["samples_not_submitted"] == 0


async def test_a_sample_outside_the_block_is_untouched_by_it(pool_ctx):
    """The control for the three above: block membership is what attributes a
    block ticket to a sample, so a sample the block does not cover keeps its own
    classification."""
    mask = await pool_ctx["mint_mask"]()
    ps_in = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_sample"]()  # not a member of the block
    await pool_ctx["add_gate"](ps_in, mask, "pending")
    await pool_ctx["add_block"]([ps_in], "failed", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 2
    assert row["samples_failed"] == 1
    assert row["samples_not_submitted"] == 1


async def test_fastq_to_parquet_masking_counts_as_masked(pool_ctx):
    """The other per-sample masking action. The rollup binds
    PER_SAMPLE_MASK_ACTION_IDS, not `read-mask` alone, so an ingest-and-mask
    ticket is not invisible to it."""
    mask = await pool_ctx["mint_mask"]()
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_f2p_ticket"](ps, "processing", mask_idx=mask)

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["samples_in_flight"] == 1
    assert row["samples_not_submitted"] == 0


async def test_every_sample_lands_in_exactly_one_bucket(pool_ctx):
    """One sample per bucket, across both masking paths, asserting the partition
    the docstring promises: the seven buckets sum to sample_count."""
    mask = await pool_ctx["mint_mask"]()
    ps_done = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_done, "completed", mask_idx=mask)
    ps_gone = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_gate"](ps_gone, mask, "invalidated")
    ps_run = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_block"]([ps_run], "processing", mask_idx=mask)
    ps_empty = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_empty, "no_data")
    ps_fail = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_fail, "failed")
    ps_stopped = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_stopped, "cancelled")
    await pool_ctx["add_sample"]()  # never submitted

    row = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert row["sample_count"] == 7
    assert row["samples_completed"] == 1
    assert row["samples_invalidated"] == 1
    assert row["samples_in_flight"] == 1
    assert row["samples_no_data"] == 1
    assert row["samples_failed"] == 1
    assert row["samples_cancelled"] == 1
    assert row["samples_not_submitted"] == 1
    assert (
        row["samples_completed"]
        + row["samples_invalidated"]
        + row["samples_in_flight"]
        + row["samples_no_data"]
        + row["samples_failed"]
        + row["samples_cancelled"]
        + row["samples_not_submitted"]
    ) == row["sample_count"]


# ---------------------------------------------------------------------------
# fetch_sequenced_pool_demux_state — the pool-scoped demux stage
# ---------------------------------------------------------------------------


async def test_demux_state_not_submitted_without_ticket(pool_ctx):
    """A pool with no demux ticket reads as not_submitted."""
    state = await fetch_sequenced_pool_demux_state(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert state == "not_submitted"


async def test_demux_state_completed(pool_ctx):
    await pool_ctx["add_demux_ticket"]("completed")
    state = await fetch_sequenced_pool_demux_state(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert state == "completed"


async def test_demux_state_failed(pool_ctx):
    await pool_ctx["add_demux_ticket"]("failed")
    state = await fetch_sequenced_pool_demux_state(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert state == "failed"


async def test_demux_state_completed_wins_over_failed(pool_ctx):
    """A force re-submit can leave a stale FAILED bcl-convert beside a COMPLETED
    one; completed outranks failed (precedence), so the pool reads completed."""
    await pool_ctx["add_demux_ticket"]("failed")
    await pool_ctx["add_demux_ticket"]("completed")
    state = await fetch_sequenced_pool_demux_state(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert state == "completed"


async def test_demux_state_reads_an_amplicon_pools_golay_demux(pool_ctx):
    """An amplicon pool is demultiplexed by golay-demux, not bcl-convert; its
    tickets are the pool's demux stage all the same."""
    pool, pool_idx = pool_ctx["pool"], pool_ctx["pool_idx"]
    await pool_ctx["add_demux_ticket"]("processing", golay=True)
    assert await fetch_sequenced_pool_demux_state(pool, pool_idx) == "in_flight"
    await pool_ctx["add_demux_ticket"]("completed", golay=True)
    assert await fetch_sequenced_pool_demux_state(pool, pool_idx) == "completed"


# ---------------------------------------------------------------------------
# reference-scoped completion (per-host-reference breakdown)
# ---------------------------------------------------------------------------


async def test_reference_scoped_completion_distinguishes_per_reference(pool_ctx):
    """With a reference_idx, host-masking completion counts only masks that used
    that reference. Sample A is masked against reference 100, sample B against
    reference 200. Scoped to 100: A completed, B not_submitted (masked, but not
    against 100) — which the reference-agnostic form cannot tell apart."""
    ref_a, ref_b = 100, 200
    mask_a = await pool_ctx["mint_mask"](rype_ref=ref_a)
    mask_b = await pool_ctx["mint_mask"](minimap2_ref=ref_b)

    ps_a = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_a, "completed", mask_idx=mask_a)
    ps_b = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps_b, "completed", mask_idx=mask_b)

    # Reference-agnostic: both masked → both completed.
    allref = await fetch_sequenced_pool_completion(pool_ctx["pool"], pool_ctx["pool_idx"])
    assert allref["sample_count"] == 2
    assert allref["samples_completed"] == 2
    assert allref["samples_not_submitted"] == 0

    # Scoped to reference 100: only A counts as masked; B is not_submitted.
    scoped = await fetch_sequenced_pool_completion(
        pool_ctx["pool"], pool_ctx["pool_idx"], reference_idx=ref_a
    )
    assert scoped["sample_count"] == 2
    assert scoped["samples_completed"] == 1
    assert scoped["samples_not_submitted"] == 1

    # A reference nobody masked against → every sample not_submitted.
    none_match = await fetch_sequenced_pool_completion(
        pool_ctx["pool"], pool_ctx["pool_idx"], reference_idx=999
    )
    assert none_match["samples_completed"] == 0
    assert none_match["samples_not_submitted"] == 2


async def test_reference_scoped_matches_rype_or_minimap2(pool_ctx):
    """A reference used as EITHER the rype or the minimap2 host reference matches:
    a mask that names reference 300 only as its minimap2 reference still counts
    when scoped to 300."""
    mask = await pool_ctx["mint_mask"](minimap2_ref=300)
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask)
    scoped = await fetch_sequenced_pool_completion(
        pool_ctx["pool"], pool_ctx["pool_idx"], reference_idx=300
    )
    assert scoped["samples_completed"] == 1
    assert scoped["samples_not_submitted"] == 0


async def test_reference_scope_matches_real_build_mask_params_keys(pool_ctx):
    """Pin the producer<->consumer JSONB-key contract. The reference-scoped
    completion SQL reads md.params->>'host_rype_reference_idx' /
    'host_minimap2_reference_idx'; those keys are produced by
    runner._mask._build_mask_params (the single source of the mask identity
    shape). Mint a mask with its REAL output and assert the scope matches — so a
    future key rename there fails loudly here instead of silently reading every
    sample as not_submitted."""
    from qiita_control_plane.runner._mask import _build_mask_params

    ref = 777
    params = _build_mask_params(
        action_id="read-mask",
        action_version="1.0.0",
        prep_protocol_idx=None,
        instrument_model=None,
        adapter_set_hash=None,
        host_rype_reference_idx=ref,
        host_minimap2_reference_idx=None,
        resolved_lima=None,
        resolved_syndna=None,
    )
    db = pool_ctx["pool"]
    mask_idx = await db.fetchval(
        "INSERT INTO qiita.mask_definition"
        "  (params_hash, filter_workflow, filter_version, params, created_by_idx)"
        " VALUES ($1, $2, $3, $4::jsonb,"
        "  (SELECT created_by_idx FROM qiita.sequenced_pool WHERE idx = $5))"
        " RETURNING mask_idx",
        secrets.token_bytes(32),
        params["filter_workflow"],
        params["filter_version"],
        json.dumps(params),
        pool_ctx["pool_idx"],
    )
    try:
        ps = (await pool_ctx["add_sample"]()).prep_sample_idx
        await pool_ctx["add_ticket"](ps, "completed", mask_idx=mask_idx)
        scoped = await fetch_sequenced_pool_completion(db, pool_ctx["pool_idx"], reference_idx=ref)
        assert scoped["samples_completed"] == 1
        assert scoped["samples_not_submitted"] == 0
    finally:
        # mask_idx on work_ticket is ON DELETE SET NULL, so deleting the mask
        # clears the ticket's ref; the ticket itself is cleaned by the fixture.
        await db.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)


# ---------------------------------------------------------------------------
# ingest buckets, samples_processed and fully_processed, per platform
# ---------------------------------------------------------------------------

_INGEST_BUCKETS = ("completed", "in_flight", "no_data", "cancelled", "failed", "not_submitted")


async def _status(ctx):
    """The PoolCompletionStatus the route builds from the two reads."""
    row = await fetch_sequenced_pool_completion(ctx["pool"], ctx["pool_idx"])
    demux_state = await fetch_sequenced_pool_demux_state(ctx["pool"], ctx["pool_idx"])
    return PoolCompletionStatus(
        sequenced_pool_idx=ctx["pool_idx"],
        sequencing_run_idx=ctx["run_idx"],
        demux_state=demux_state,
        **row,
    )


def _ingest(status):
    """The non-zero ingest buckets."""
    counts = {b: getattr(status, f"ingest_{b}") for b in _INGEST_BUCKETS}
    return {b: n for b, n in counts.items() if n}


@pytest_asyncio.fixture
async def unknown_protocol(postgres_pool):
    """A prep_protocol that DATA_TYPE_THRESHOLD_KINDS does not list. Requested
    before `pool_ctx`, so it outlives the prep_samples that reference it."""
    name = f"test_unknown_{secrets.token_hex(4)}"
    await postgres_pool.execute(
        "INSERT INTO qiita.prep_protocol (name, created_by_idx) VALUES ($1, 1)", name
    )
    yield name
    await postgres_pool.execute("DELETE FROM qiita.prep_protocol WHERE name = $1", name)


async def test_each_ingest_bucket(pool_ctx):
    """One sample per ingest bucket, by the newest ingest record's precedence."""
    add_sample, add_ingest, add_range = (
        pool_ctx["add_sample"],
        pool_ctx["add_ingest"],
        pool_ctx["add_range"],
    )
    stored = (await add_sample()).prep_sample_idx
    await add_range(stored)
    reloading = (await add_sample()).prep_sample_idx
    await add_range(reloading)
    await add_ingest(BAM_TO_PARQUET_ACTION_ID, "processing", prep_sample_idx=reloading)
    empty = (await add_sample()).prep_sample_idx
    await add_ingest(BAM_TO_PARQUET_ACTION_ID, "no_data", prep_sample_idx=empty)
    stopped = (await add_sample()).prep_sample_idx
    await add_ingest(BAM_TO_PARQUET_ACTION_ID, "cancelled", prep_sample_idx=stopped)
    broken = (await add_sample()).prep_sample_idx
    await add_ingest(BAM_TO_PARQUET_ACTION_ID, "failed", prep_sample_idx=broken)
    await add_sample()

    status = await _status(pool_ctx)
    assert _ingest(status) == {b: 1 for b in _INGEST_BUCKETS}
    assert status.ingest_complete is False


async def test_a_newer_failed_ena_download_overrides_an_older_no_data(pool_ctx):
    """The download is a record, so a failed one newer than a per-sample no_data
    leaves the sample failed rather than empty."""
    run = f"SRR{secrets.randbelow(10**9):09d}"
    ps = (await pool_ctx["add_sample"](ena_run_accession=run)).prep_sample_idx
    await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "no_data", prep_sample_idx=ps)
    assert _ingest(await _status(pool_ctx)) == {"no_data": 1}
    await pool_ctx["add_ingest"](DOWNLOAD_ENA_STUDY_ACTION_ID, "failed", runs=[run])
    assert _ingest(await _status(pool_ctx)) == {"failed": 1}


async def test_illumina_shotgun_pool_done_after_demux_and_masking(pool_ctx):
    """bcl-convert stores one well's reads and finds the other empty; the pool is
    fully processed once both are masked (the empty one as no_data)."""
    reads, blank = [(await pool_ctx["add_sample"]()).prep_sample_idx for _ in range(2)]
    await pool_ctx["add_ingest"](BCL_CONVERT_ACTION_ID, "completed", roster=[reads, blank])
    await pool_ctx["add_range"](reads)

    ingested = await _status(pool_ctx)
    assert ingested.demux_state == "completed"
    assert _ingest(ingested) == {"completed": 1, "no_data": 1}
    assert ingested.ingest_complete is True
    assert ingested.samples_processed == 0
    assert ingested.fully_processed is False

    await pool_ctx["add_ticket"](reads, "completed")
    await pool_ctx["add_ticket"](blank, "no_data")
    masked = await _status(pool_ctx)
    assert masked.samples_processed == 2
    assert masked.fully_processed is True


async def test_amplicon_pool_done_at_ingest(pool_ctx):
    """An amplicon pool's completion stops at ingest, so a golay-demux that stores one
    sequenced_sample and finds the other's barcode empty finishes the pool with no
    masking at all."""
    reads, blank = [
        (await pool_ctx["add_sample"](protocol_name="short_read_amplicon")).prep_sample_idx
        for _ in range(2)
    ]
    await pool_ctx["add_ingest"](GOLAY_DEMUX_ACTION_ID, "completed", roster=[reads, blank])
    await pool_ctx["add_range"](reads)

    status = await _status(pool_ctx)
    assert status.demux_state == "completed"
    assert _ingest(status) == {"completed": 1, "no_data": 1}
    assert status.samples_not_submitted == 2
    assert status.complete is False
    assert status.samples_processed == 2
    assert status.fully_processed is True


async def test_an_amplicon_pool_with_nothing_stored_is_not_done(pool_ctx):
    """A golay-demux in which no read matched any barcode finds every
    sequenced_sample empty. Each is ingested and processed, but nothing was stored,
    so the pool is not done: that outcome usually means the wrong barcode set."""
    samples = [
        (await pool_ctx["add_sample"](protocol_name="short_read_amplicon")).prep_sample_idx
        for _ in range(2)
    ]
    await pool_ctx["add_ingest"](GOLAY_DEMUX_ACTION_ID, "no_data", roster=samples)

    status = await _status(pool_ctx)
    assert status.demux_state == "no_data"
    assert _ingest(status) == {"no_data": 2}
    assert status.ingest_complete is True
    assert status.samples_processed == 2
    assert status.fully_processed is False


async def test_an_illumina_pool_with_nothing_stored_is_not_done(pool_ctx):
    """bcl-convert finds every well empty and each read-mask ends no_data: the
    masking stage is complete, but with nothing stored the pool is not done."""
    samples = [(await pool_ctx["add_sample"]()).prep_sample_idx for _ in range(2)]
    await pool_ctx["add_ingest"](BCL_CONVERT_ACTION_ID, "no_data", roster=samples)
    for ps in samples:
        await pool_ctx["add_ticket"](ps, "no_data")

    status = await _status(pool_ctx)
    assert _ingest(status) == {"no_data": 2}
    assert status.complete is True
    assert status.samples_processed == 2
    assert status.fully_processed is False


async def test_pacbio_pool_done_after_bam_loads_and_masking(pool_ctx):
    """A PacBio pool has no demux ticket: demux_state is not_applicable and does
    not hold fully_processed back."""
    samples = [
        (await pool_ctx["add_sample"](protocol_name="long_read_metagenomics")).prep_sample_idx
        for _ in range(2)
    ]
    for ps in samples:
        await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "completed", prep_sample_idx=ps)
        await pool_ctx["add_range"](ps)

    loaded = await _status(pool_ctx)
    assert loaded.demux_state == "not_applicable"
    assert loaded.ingest_complete is True
    assert loaded.fully_processed is False

    for ps in samples:
        await pool_ctx["add_ticket"](ps, "completed")
    assert (await _status(pool_ctx)).fully_processed is True


async def test_ena_pool_with_a_failed_run_download_is_not_done(pool_ctx):
    """A run whose download failed is recorded on its sequenced_sample while the
    ticket completes; it counts as failed ingest and keeps the pool from done."""
    stored = await pool_ctx["add_sample"](ena_run_accession=f"SRR{secrets.randbelow(10**9):09d}")
    lost = await pool_ctx["add_sample"](ena_run_accession=f"SRR{secrets.randbelow(10**9):09d}")
    await pool_ctx["add_ingest"](DOWNLOAD_ENA_STUDY_ACTION_ID, "completed")
    await pool_ctx["add_range"](stored.prep_sample_idx)
    await pool_ctx["fail_download"](lost.sequenced_sample_idx)
    await pool_ctx["add_ticket"](stored.prep_sample_idx, "completed")

    status = await _status(pool_ctx)
    assert status.demux_state == "not_applicable"
    assert _ingest(status) == {"completed": 1, "failed": 1}
    assert status.samples_processed == 1
    assert status.fully_processed is False


async def test_a_mixed_protocol_pool_takes_each_samples_own_last_stage(pool_ctx):
    amplicon = (await pool_ctx["add_sample"](protocol_name="short_read_amplicon")).prep_sample_idx
    shotgun = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ingest"](BCL_CONVERT_ACTION_ID, "completed", roster=[amplicon, shotgun])
    for ps in (amplicon, shotgun):
        await pool_ctx["add_range"](ps)
    assert (await _status(pool_ctx)).samples_processed == 1

    await pool_ctx["add_ticket"](shotgun, "completed")
    status = await _status(pool_ctx)
    assert status.samples_processed == 2
    assert status.fully_processed is True


async def test_an_unknown_protocol_needs_masking(unknown_protocol, pool_ctx):
    ps = (await pool_ctx["add_sample"](protocol_name=unknown_protocol)).prep_sample_idx
    await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "completed", prep_sample_idx=ps)
    await pool_ctx["add_range"](ps)
    assert (await _status(pool_ctx)).samples_processed == 0

    await pool_ctx["add_ticket"](ps, "completed")
    assert (await _status(pool_ctx)).fully_processed is True


async def test_demux_state_is_not_submitted_beside_a_cancelled_demux(pool_ctx):
    """A pool whose only demux ticket was cancelled has a demux stage that did not
    finish, so it reads not_submitted even when it holds other ingest records."""
    ps = (await pool_ctx["add_sample"]()).prep_sample_idx
    await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "completed", prep_sample_idx=ps)
    assert (await _status(pool_ctx)).demux_state == "not_applicable"
    await pool_ctx["add_demux_ticket"]("cancelled")
    assert (await _status(pool_ctx)).demux_state == "not_submitted"


async def test_demux_state_ignores_a_retired_samples_ingest(pool_ctx):
    """Only the sequenced_samples the rollup counts can make a pool's demux stage
    not_applicable."""
    ps = (await pool_ctx["add_sample"](retired=True)).prep_sample_idx
    await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "completed", prep_sample_idx=ps)
    assert (await _status(pool_ctx)).demux_state == "not_submitted"


async def test_demux_state_ignores_an_ena_flagged_samples_ingest(pool_ctx):
    ps = (await pool_ctx["add_sample"](ena_status="suppressed")).prep_sample_idx
    await pool_ctx["add_ingest"](BAM_TO_PARQUET_ACTION_ID, "completed", prep_sample_idx=ps)
    assert (await _status(pool_ctx)).demux_state == "not_submitted"

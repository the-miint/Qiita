"""Schema-level invariants for qiita.host_contig_flag and the derivation tables that
snapshot it (qiita.reference_derivation, qiita.reference_derivation_to_host_contig_flag).

Talks to Postgres directly (no routes). Every test runs inside a transaction that is
rolled back, so nothing it seeds outlives the test.
"""

import uuid

import asyncpg
import pytest
from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models import HOST_CONTIG_EXCLUSION

from qiita_control_plane.testing.db_seeds import seed_host_reference_with_members
from qiita_control_plane.testing.postgres import rolled_back

pytestmark = pytest.mark.db


async def _principal(conn) -> int:
    return await conn.fetchval("SELECT MIN(idx) FROM qiita.principal")


async def _host_reference_with_members(conn, n: int) -> tuple[int, list[int]]:
    """A host reference holding `n` fresh features; returns (reference_idx, feature_idxs)."""
    reference_idx, features = await seed_host_reference_with_members(
        conn,
        name=f"hcf-schema-{uuid.uuid4()}",
        created_by_idx=await _principal(conn),
        accessions=[f"contig{i}" for i in range(n)],
    )
    return reference_idx, list(features.values())


async def _flag(conn, reference_idx: int, feature_idx: int, reason: str = "EBV") -> int:
    return await conn.fetchval(
        "INSERT INTO qiita.host_contig_flag (reference_idx, feature_idx, reason, flagged_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING host_contig_flag_idx",
        reference_idx,
        feature_idx,
        reason,
        await _principal(conn),
    )


async def _unflag(conn, host_contig_flag_idx: int) -> None:
    await conn.execute(
        "UPDATE qiita.host_contig_flag SET unflagged_at = now(), unflagged_by_idx = $2"
        " WHERE host_contig_flag_idx = $1",
        host_contig_flag_idx,
        await _principal(conn),
    )


# ---------------------------------------------------------------------------
# host_contig_flag
# ---------------------------------------------------------------------------


async def test_flag_must_name_a_member_of_its_reference(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, _ = await _host_reference_with_members(conn, 1)
        _, (foreign_feature,) = await _host_reference_with_members(conn, 1)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await _flag(conn, reference_idx, foreign_feature)


async def test_one_active_flag_per_contig(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        await _flag(conn, reference_idx, feature_idx)
        with pytest.raises(asyncpg.UniqueViolationError):
            await _flag(conn, reference_idx, feature_idx)


async def test_reflag_after_unflag_keeps_both_records(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        first = await _flag(conn, reference_idx, feature_idx)
        await _unflag(conn, first)
        second = await _flag(conn, reference_idx, feature_idx, reason="EBV, re-confirmed")
        assert second != first
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM qiita.host_contig_flag WHERE reference_idx = $1",
                reference_idx,
            )
            == 2
        )


@pytest.mark.parametrize("reason", ["", "x" * (MAX_REASON_LENGTH + 1)], ids=["empty", "too-long"])
async def test_flag_reason_is_bounded(postgres_pool, reason):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        with pytest.raises(asyncpg.CheckViolationError):
            await _flag(conn, reference_idx, feature_idx, reason=reason)


async def test_flag_reason_at_the_model_cap_is_admitted(postgres_pool):
    """The CHECK and `MAX_REASON_LENGTH` state one bound twice; if the two drift apart,
    this test fails."""
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        await _flag(conn, reference_idx, feature_idx, reason="x" * MAX_REASON_LENGTH)


async def test_unflag_sets_when_and_who_together(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag(conn, reference_idx, feature_idx)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "UPDATE qiita.host_contig_flag SET unflagged_at = now()"
                " WHERE host_contig_flag_idx = $1",
                flag_idx,
            )


async def test_flagged_member_cannot_be_dropped_from_membership(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        await _flag(conn, reference_idx, feature_idx)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                "DELETE FROM qiita.reference_membership"
                " WHERE reference_idx = $1 AND feature_idx = $2",
                reference_idx,
                feature_idx,
            )


# ---------------------------------------------------------------------------
# host_contig_flag by sequence + its mask intervals
# ---------------------------------------------------------------------------


async def _flag_by_sequence(conn, reference_idx: int, feature_idx: int, length: int) -> int:
    """A flag that recorded the curator's header, orientation and length."""
    return await conn.fetchval(
        "INSERT INTO qiita.host_contig_flag (reference_idx, feature_idx, reason, flagged_by_idx,"
        " contig_name, oriented_sequence_hash, sequence_length_bp)"
        " VALUES ($1, $2, 'EBV', $3, 'chrX', $4, $5) RETURNING host_contig_flag_idx",
        reference_idx,
        feature_idx,
        await _principal(conn),
        uuid.uuid4(),
        length,
    )


async def _mask(conn, flag_idx: int, length: int, start: int, stop: int) -> None:
    await conn.execute(
        "INSERT INTO qiita.host_contig_flag_mask_interval"
        " (host_contig_flag_idx, sequence_length_bp, start_bp, stop_bp) VALUES ($1, $2, $3, $4)",
        flag_idx,
        length,
        start,
        stop,
    )


async def test_flag_records_orientation_and_length_together(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO qiita.host_contig_flag"
                " (reference_idx, feature_idx, reason, flagged_by_idx, sequence_length_bp)"
                " VALUES ($1, $2, 'EBV', $3, 100)",
                reference_idx,
                feature_idx,
                await _principal(conn),
            )


async def test_flag_records_its_contig_name_with_its_orientation(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO qiita.host_contig_flag"
                " (reference_idx, feature_idx, reason, flagged_by_idx, contig_name)"
                " VALUES ($1, $2, 'EBV', $3, 'chrEBV')",
                reference_idx,
                feature_idx,
                await _principal(conn),
            )


async def test_mask_interval_needs_a_flag_that_recorded_its_length(postgres_pool):
    """A flag made by accession has no orientation, so its intervals could be counted on
    either strand of the stored bytes; the composite foreign key refuses them."""
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag(conn, reference_idx, feature_idx)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await _mask(conn, flag_idx, 100, 10, 20)


async def test_mask_interval_must_carry_its_flags_length(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag_by_sequence(conn, reference_idx, feature_idx, 100)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await _mask(conn, flag_idx, 1000, 10, 500)


@pytest.mark.parametrize(
    ("start", "stop"),
    [(-1, 10), (20, 20), (30, 20), (90, 101)],
    ids=["negative", "empty", "reversed", "past-the-end"],
)
async def test_mask_interval_lies_inside_its_contig(postgres_pool, start, stop):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag_by_sequence(conn, reference_idx, feature_idx, 100)
        with pytest.raises(asyncpg.CheckViolationError):
            await _mask(conn, flag_idx, 100, start, stop)


async def test_a_flags_mask_intervals_do_not_overlap(postgres_pool):
    """Touching intervals are two stretches; overlapping ones are refused, since the
    masking builds the contig from the stretches between them."""
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag_by_sequence(conn, reference_idx, feature_idx, 100)
        await _mask(conn, flag_idx, 100, 10, 20)
        await _mask(conn, flag_idx, 100, 20, 30)
        with pytest.raises(asyncpg.ExclusionViolationError):
            await _mask(conn, flag_idx, 100, 25, 40)


async def test_masked_flag_cannot_be_deleted_from_under_its_intervals(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        flag_idx = await _flag_by_sequence(conn, reference_idx, feature_idx, 100)
        await _mask(conn, flag_idx, 100, 0, 100)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                "DELETE FROM qiita.host_contig_flag WHERE host_contig_flag_idx = $1", flag_idx
            )


# ---------------------------------------------------------------------------
# reference_derivation + its flag snapshot
# ---------------------------------------------------------------------------


async def _derive(conn, reference_idx: int, source_reference_idx: int, method: str) -> None:
    await conn.execute(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, $3)",
        reference_idx,
        source_reference_idx,
        method,
    )


async def _snapshot(conn, reference_idx: int, source_reference_idx: int, flag_idx: int) -> None:
    await conn.execute(
        "INSERT INTO qiita.reference_derivation_to_host_contig_flag"
        " (reference_idx, source_reference_idx, host_contig_flag_idx) VALUES ($1, $2, $3)",
        reference_idx,
        source_reference_idx,
        flag_idx,
    )


async def test_derivation_records_source_and_snapshot(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        source_idx, (feature_idx, _) = await _host_reference_with_members(conn, 2)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        flag_idx = await _flag(conn, source_idx, feature_idx)
        await _derive(conn, derived_idx, source_idx, HOST_CONTIG_EXCLUSION)
        await _snapshot(conn, derived_idx, source_idx, flag_idx)
        assert (
            await conn.fetchval(
                "SELECT source_reference_idx FROM qiita.reference_derivation"
                " WHERE reference_idx = $1",
                derived_idx,
            )
            == source_idx
        )


async def test_snapshot_holds_only_flags_of_the_source(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        source_idx, _ = await _host_reference_with_members(conn, 1)
        other_idx, (other_feature,) = await _host_reference_with_members(conn, 1)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        foreign_flag = await _flag(conn, other_idx, other_feature)
        await _derive(conn, derived_idx, source_idx, HOST_CONTIG_EXCLUSION)
        # Each expected violation runs in its own savepoint, so the first does not
        # abort the transaction the second runs in.
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            async with conn.transaction():
                await _snapshot(conn, derived_idx, source_idx, foreign_flag)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            async with conn.transaction():
                await _snapshot(conn, derived_idx, other_idx, foreign_flag)


async def test_derivation_is_never_from_itself(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        reference_idx, _ = await _host_reference_with_members(conn, 0)
        with pytest.raises(asyncpg.CheckViolationError):
            await _derive(conn, reference_idx, reference_idx, HOST_CONTIG_EXCLUSION)


async def test_derivation_method_is_closed(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        source_idx, _ = await _host_reference_with_members(conn, 0)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        with pytest.raises(asyncpg.CheckViolationError):
            await _derive(conn, derived_idx, source_idx, "something_else")


async def test_one_derivation_per_reference(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        source_idx, _ = await _host_reference_with_members(conn, 0)
        other_source_idx, _ = await _host_reference_with_members(conn, 0)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        await _derive(conn, derived_idx, source_idx, HOST_CONTIG_EXCLUSION)
        with pytest.raises(asyncpg.UniqueViolationError):
            await _derive(conn, derived_idx, other_source_idx, HOST_CONTIG_EXCLUSION)


async def test_snapshotted_flag_cannot_be_deleted(postgres_pool):
    """An unflag is a soft delete; a hard delete of a flag a derivation used would
    erase what that derived reference claims to exclude."""
    async with rolled_back(postgres_pool) as conn:
        source_idx, (feature_idx,) = await _host_reference_with_members(conn, 1)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        flag_idx = await _flag(conn, source_idx, feature_idx)
        await _derive(conn, derived_idx, source_idx, HOST_CONTIG_EXCLUSION)
        await _snapshot(conn, derived_idx, source_idx, flag_idx)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                "DELETE FROM qiita.host_contig_flag WHERE host_contig_flag_idx = $1", flag_idx
            )


async def test_source_with_a_derivation_cannot_be_deleted(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        source_idx, _ = await _host_reference_with_members(conn, 0)
        derived_idx, _ = await _host_reference_with_members(conn, 0)
        await _derive(conn, derived_idx, source_idx, HOST_CONTIG_EXCLUSION)
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", source_idx)

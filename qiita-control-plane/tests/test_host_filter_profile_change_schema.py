"""Schema-level invariants for qiita.host_filter_profile_change, the append-only audit
trail of host-filter profile repoints.

Talks to Postgres directly (no routes). Every test runs inside a transaction that is
rolled back. The profile is keyed on a terminology term minted inside that
transaction, so it never contends with a real (host, platform) row.
"""

import uuid

import asyncpg
import pytest
from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models import Platform

from qiita_control_plane.repositories.host_filter_profile import insert_host_filter_profile
from qiita_control_plane.testing.db_seeds import seed_host_reference, seed_unclaimed_host_term
from qiita_control_plane.testing.postgres import rolled_back

pytestmark = pytest.mark.db


async def _seed_profile(conn) -> dict[str, int]:
    principal_idx = await conn.fetchval("SELECT MIN(idx) FROM qiita.principal")
    old_rype, new_rype, minimap2 = [
        await seed_host_reference(
            conn, name=f"hfpc-{label}-{uuid.uuid4()}", created_by_idx=principal_idx
        )
        for label in ("old", "new", "mm2")
    ]
    profile = await insert_host_filter_profile(
        conn,
        host_term_idx=await seed_unclaimed_host_term(conn),
        platform=Platform.ILLUMINA,
        rype_reference_idx=old_rype,
        minimap2_reference_idx=minimap2,
        principal_idx=principal_idx,
    )
    return {
        "principal_idx": principal_idx,
        "profile_idx": profile.idx,
        "old_rype": old_rype,
        "new_rype": new_rype,
        "minimap2": minimap2,
    }


async def _record(conn, s, *, rype, minimap2, reason="EBV-clean rebuild"):
    return await conn.fetchval(
        "INSERT INTO qiita.host_filter_profile_change"
        " (host_filter_profile_idx, previous_rype_reference_idx,"
        "  previous_minimap2_reference_idx, rype_reference_idx, minimap2_reference_idx,"
        "  reason, changed_by_idx)"
        " VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING host_filter_profile_change_idx",
        s["profile_idx"],
        s["old_rype"],
        s["minimap2"],
        rype,
        minimap2,
        reason,
        s["principal_idx"],
    )


async def test_change_records_before_and_after(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        change_idx = await _record(conn, s, rype=s["new_rype"], minimap2=s["minimap2"])
        row = await conn.fetchrow(
            "SELECT * FROM qiita.host_filter_profile_change"
            " WHERE host_filter_profile_change_idx = $1",
            change_idx,
        )
        assert row["previous_rype_reference_idx"] == s["old_rype"]
        assert row["rype_reference_idx"] == s["new_rype"]
        assert row["changed_at"] is not None


async def test_change_must_change_something(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        with pytest.raises(asyncpg.CheckViolationError):
            await _record(conn, s, rype=s["old_rype"], minimap2=s["minimap2"])


async def test_clearing_stage_two_is_a_change(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        await _record(conn, s, rype=s["old_rype"], minimap2=None)


@pytest.mark.parametrize("reason", ["", "x" * (MAX_REASON_LENGTH + 1)], ids=["empty", "too-long"])
async def test_change_reason_is_bounded(postgres_pool, reason):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        with pytest.raises(asyncpg.CheckViolationError):
            await _record(conn, s, rype=s["new_rype"], minimap2=s["minimap2"], reason=reason)


async def test_change_reason_at_the_model_cap_is_admitted(postgres_pool):
    """The CHECK and `MAX_REASON_LENGTH` state one bound twice; if the two drift apart,
    this test fails."""
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        await _record(
            conn, s, rype=s["new_rype"], minimap2=s["minimap2"], reason="x" * MAX_REASON_LENGTH
        )


async def test_profile_with_history_cannot_be_deleted(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        await _record(conn, s, rype=s["new_rype"], minimap2=s["minimap2"])
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                "DELETE FROM qiita.host_filter_profile WHERE idx = $1", s["profile_idx"]
            )


async def test_reference_named_in_history_cannot_be_deleted(postgres_pool):
    async with rolled_back(postgres_pool) as conn:
        s = await _seed_profile(conn)
        await _record(conn, s, rype=s["new_rype"], minimap2=s["minimap2"])
        await conn.execute(
            "UPDATE qiita.host_filter_profile SET rype_reference_idx = $2 WHERE idx = $1",
            s["profile_idx"],
            s["new_rype"],
        )
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await conn.execute(
                "DELETE FROM qiita.reference WHERE reference_idx = $1", s["old_rype"]
            )

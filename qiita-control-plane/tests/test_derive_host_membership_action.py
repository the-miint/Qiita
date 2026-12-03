"""The derive-host-membership library primitive: copy a derived host reference's
membership from its source, minus the flags its derivation snapshotted, and write
the roster the reference_derive job reads.
"""

import secrets

import duckdb
import pytest
import pytest_asyncio
from qiita_common.models import ReferenceStatus

from qiita_control_plane.actions.library import (
    DERIVATION_ROSTER_OUTPUT_BASENAME,
    derive_host_membership,
)
from qiita_control_plane.repositories.host_contig_flag import flag_contigs, unflag_contigs
from qiita_control_plane.repositories.reference_derivation import create_derived_reference
from qiita_control_plane.testing.db_seeds import (
    delete_host_reference_graph,
    seed_host_reference_with_members,
)

pytestmark = pytest.mark.db

_EBV = "chrEBV"
_HG = "HG02738#2#JBJXQK010000057.1"


@pytest_asyncio.fixture
async def ctx(postgres_pool):
    suffix = secrets.token_hex(4)
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"dhm-src-{suffix}",
        created_by_idx=principal_idx,
        accessions=["chr1", "chr2", _EBV, _HG],
        status=ReferenceStatus.ACTIVE,
    )
    await flag_contigs(
        postgres_pool,
        reference_idx=source_idx,
        feature_idxs=[features[_EBV], features[_HG]],
        reason="EBV",
        flagged_by_idx=principal_idx,
    )
    async with postgres_pool.acquire() as conn, conn.transaction():
        derived_idx = await create_derived_reference(
            conn,
            source_reference_idx=source_idx,
            name=f"dhm-derived-{suffix}",
            version="1.1",
            created_by_idx=principal_idx,
        )
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        derived_idx,
        str(ReferenceStatus.LOADING),
    )
    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "source_idx": source_idx,
        "derived_idx": derived_idx,
        "features": features,
    }
    await delete_host_reference_graph(postgres_pool, [derived_idx, source_idx])


async def _membership(pool, reference_idx) -> dict[int, str]:
    rows = await pool.fetch(
        "SELECT feature_idx, accession FROM qiita.reference_membership WHERE reference_idx = $1",
        reference_idx,
    )
    return {r["feature_idx"]: r["accession"] for r in rows}


def _roster(path) -> dict[int, bool]:
    rows = duckdb.sql(f"SELECT feature_idx, excluded FROM read_parquet('{path}')").fetchall()
    return dict(rows)


async def test_copies_membership_minus_the_snapshot(ctx, tmp_path):
    roster = await derive_host_membership(
        ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path
    )

    f = ctx["features"]
    assert await _membership(ctx["pool"], ctx["derived_idx"]) == {
        f["chr1"]: "chr1",
        f["chr2"]: "chr2",
    }
    assert roster == tmp_path / DERIVATION_ROSTER_OUTPUT_BASENAME
    assert _roster(roster) == {f["chr1"]: False, f["chr2"]: False, f[_EBV]: True, f[_HG]: True}


async def test_replay_uses_the_snapshot_not_the_current_flags(ctx, tmp_path):
    first = await derive_host_membership(
        ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path / "a"
    )
    f = ctx["features"]
    await unflag_contigs(
        ctx["pool"],
        reference_idx=ctx["source_idx"],
        feature_idxs=[f[_HG]],
        unflagged_by_idx=ctx["principal_idx"],
    )
    await flag_contigs(
        ctx["pool"],
        reference_idx=ctx["source_idx"],
        feature_idxs=[f["chr1"]],
        reason="late",
        flagged_by_idx=ctx["principal_idx"],
    )

    second = await derive_host_membership(
        ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path / "b"
    )

    assert _roster(second) == _roster(first)
    assert set(await _membership(ctx["pool"], ctx["derived_idx"])) == {f["chr1"], f["chr2"]}


async def test_refuses_a_source_other_than_the_recorded_one(ctx, tmp_path):
    with pytest.raises(RuntimeError, match="derived from"):
        await derive_host_membership(
            ctx["pool"], ctx["derived_idx"], ctx["derived_idx"] + 10**9, tmp_path
        )


async def test_refuses_a_reference_with_no_derivation(ctx, tmp_path):
    with pytest.raises(RuntimeError, match="no derivation"):
        await derive_host_membership(ctx["pool"], ctx["source_idx"], ctx["derived_idx"], tmp_path)


async def test_refuses_a_target_not_in_loading(ctx, tmp_path):
    await ctx["pool"].execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        ctx["derived_idx"],
        str(ReferenceStatus.INDEXING),
    )
    with pytest.raises(RuntimeError, match="loading"):
        await derive_host_membership(ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path)


async def test_refuses_membership_that_disagrees_with_the_snapshot(ctx, tmp_path):
    """A replay finding membership it would not have written fails loudly rather
    than build an index over it."""
    await ctx["pool"].execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
        " VALUES ($1, $2, $3)",
        ctx["derived_idx"],
        ctx["features"][_EBV],
        _EBV,
    )
    with pytest.raises(RuntimeError, match="membership"):
        await derive_host_membership(ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path)

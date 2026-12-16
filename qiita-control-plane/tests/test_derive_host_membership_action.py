"""The derive-host-membership library primitive: copy a derived host reference's
membership from its source, minus the flags its derivation snapshotted, and write
the roster the reference_derive job reads.
"""

import secrets
import uuid

import duckdb
import pytest
import pytest_asyncio
from qiita_common.models import HostContigSequence, ReferenceStatus

from qiita_control_plane.actions import library
from qiita_control_plane.actions.library import (
    DERIVATION_ROSTER_OUTPUT_BASENAME,
    derive_host_membership,
)
from qiita_control_plane.actions.reference import transition_reference_status
from qiita_control_plane.repositories.host_contig_flag import (
    flag_sequences,
    unflag_contigs,
)
from qiita_control_plane.repositories.reference_derivation import create_derived_reference
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    flag_contigs_committed,
    seed_host_reference_with_members,
    seed_reference_membership,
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
        # Seeded in this order, so feature_idx order puts the excluded members between
        # kept ones: the batched copy has to step past them.
        accessions=["chr1", _EBV, _HG, "chr2"],
        status=ReferenceStatus.ACTIVE,
    )
    await flag_contigs_committed(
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
    await transition_reference_status(postgres_pool, derived_idx, ReferenceStatus.LOADING)
    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "source_idx": source_idx,
        "derived_idx": derived_idx,
        "features": features,
    }
    await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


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


@pytest.mark.parametrize("batch_size", [1, 2, 3])
async def test_copies_membership_in_batches(ctx, tmp_path, monkeypatch, batch_size):
    """The copy runs in batches of the source's members, in feature_idx order: chr1,
    the two excluded members, chr2. With one member per batch, the batches holding
    only an excluded member must still advance the copy to chr2; with two or three, a
    batch mixes kept and excluded members. It checks the membership each batch size
    leaves, not that the copy is split into statements."""
    f = ctx["features"]
    assert f["chr1"] < f[_EBV] < f[_HG] < f["chr2"]
    monkeypatch.setattr(library, "_DERIVE_MEMBERSHIP_BATCH_SIZE", batch_size)
    await derive_host_membership(ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path)

    assert await _membership(ctx["pool"], ctx["derived_idx"]) == {
        f["chr1"]: "chr1",
        f["chr2"]: "chr2",
    }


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
    await flag_contigs_committed(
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
    with pytest.raises(RuntimeError, match="has no host_contig_exclusion derivation"):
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
    await seed_reference_membership(
        ctx["pool"],
        reference_idx=ctx["derived_idx"],
        feature_idx=ctx["features"][_EBV],
        accession=_EBV,
    )
    with pytest.raises(RuntimeError, match="membership"):
        await derive_host_membership(ctx["pool"], ctx["derived_idx"], ctx["source_idx"], tmp_path)


async def test_a_masked_contig_is_left_out_and_its_masks_ride_the_roster(postgres_pool, tmp_path):
    """The masked copy is minted and added later; here the contig is left out like
    any flagged one, and the roster carries what the masking job needs. A member with
    no accession (a reference loaded before the column existed) is named by the
    header it was flagged under."""
    suffix = secrets.token_hex(4)
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"dhm-mask-{suffix}",
        created_by_idx=principal_idx,
        accessions=["chr1", _HG],
        status=ReferenceStatus.ACTIVE,
    )
    await postgres_pool.execute(
        "UPDATE qiita.reference_membership SET accession = NULL"
        " WHERE reference_idx = $1 AND feature_idx = $2",
        source_idx,
        features[_HG],
    )
    sequence = HostContigSequence(
        contig_name=_HG,
        sequence_hash=uuid.uuid4(),
        oriented_sequence_hash=uuid.uuid4(),
        sequence_length_bp=1_167_810,
        mask_intervals=[
            {"start_bp": 30_000, "stop_bp": 30_100},
            {"start_bp": 292, "stop_bp": 23_647},
        ],
    )
    derived_idx = None
    try:
        async with postgres_pool.acquire() as conn, conn.transaction():
            await flag_sequences(
                conn,
                reference_idx=source_idx,
                sequences=[sequence],
                feature_idxs={_HG: features[_HG]},
                reason="EBV",
                flagged_by_idx=principal_idx,
            )
            derived_idx = await create_derived_reference(
                conn,
                source_reference_idx=source_idx,
                name=f"dhm-mask-derived-{suffix}",
                version="1.1",
                created_by_idx=principal_idx,
            )
        await transition_reference_status(postgres_pool, derived_idx, ReferenceStatus.LOADING)

        roster = await derive_host_membership(postgres_pool, derived_idx, source_idx, tmp_path)

        assert set(await _membership(postgres_pool, derived_idx)) == {features["chr1"]}
        rows = {
            r[0]: r[1:]
            for r in duckdb.sql(
                "SELECT feature_idx, excluded, accession, oriented_sequence_hash,"
                f" sequence_length_bp, mask_intervals FROM read_parquet('{roster}')"
            ).fetchall()
        }
        # Only a masked member carries the masking columns.
        assert rows[features["chr1"]] == (False, None, None, None, None)
        assert rows[features[_HG]] == (
            True,
            _HG,
            sequence.oriented_sequence_hash,
            1_167_810,
            [{"start_bp": 292, "stop_bp": 23_647}, {"start_bp": 30_000, "stop_bp": 30_100}],
        )
    finally:
        await delete_derived_reference_graph(
            postgres_pool, [i for i in (derived_idx, source_idx) if i is not None]
        )


async def test_a_derivation_whose_only_survivors_are_masked_keeps_them(postgres_pool):
    suffix = secrets.token_hex(4)
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"dhm-only-masked-{suffix}",
        created_by_idx=principal_idx,
        accessions=[_HG],
        status=ReferenceStatus.ACTIVE,
    )
    derived_idx = None
    try:
        async with postgres_pool.acquire() as conn, conn.transaction():
            await flag_sequences(
                conn,
                reference_idx=source_idx,
                sequences=[
                    HostContigSequence(
                        contig_name=_HG,
                        sequence_hash=uuid.uuid4(),
                        oriented_sequence_hash=uuid.uuid4(),
                        sequence_length_bp=100,
                        mask_intervals=[{"start_bp": 10, "stop_bp": 20}],
                    )
                ],
                feature_idxs={_HG: features[_HG]},
                reason="EBV",
                flagged_by_idx=principal_idx,
            )
            derived_idx = await create_derived_reference(
                conn,
                source_reference_idx=source_idx,
                name=f"dhm-only-masked-derived-{suffix}",
                version="1.1",
                created_by_idx=principal_idx,
            )
    finally:
        await delete_derived_reference_graph(
            postgres_pool, [i for i in (derived_idx, source_idx) if i is not None]
        )
    assert derived_idx is not None

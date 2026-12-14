"""Repository-layer tests for qiita.host_contig_flag.

Resolution of accessions / feature idxs to a host reference's members, flagging
(idempotent per active flag), soft unflagging, and listing with the member's
accession joined in.
"""

import secrets

import pytest
import pytest_asyncio

from qiita_control_plane.repositories.host_contig_flag import (
    AmbiguousAccession,
    UnresolvedContig,
    list_host_contig_flags,
    resolve_member_features,
    unflag_contigs,
)
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    flag_contigs_committed,
    seed_bare_feature,
    seed_host_reference_with_members,
    seed_reference_membership,
    seed_user_principal,
)

pytestmark = pytest.mark.db

_ACCESSIONS = ["chr1", "chrEBV", "HG02738#2#JBJXQK010000057.1"]


@pytest_asyncio.fixture
async def ctx(postgres_pool):
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix="hcf", suffix=suffix)
    reference_idx, features = await seed_host_reference_with_members(
        postgres_pool,
        name=f"hcf-repo-{suffix}",
        created_by_idx=principal_idx,
        accessions=_ACCESSIONS,
    )

    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "reference_idx": reference_idx,
        "features": features,
    }

    await delete_derived_reference_graph(postgres_pool, [reference_idx])
    await postgres_pool.execute("DELETE FROM qiita.user WHERE principal_idx = $1", principal_idx)
    await postgres_pool.execute("DELETE FROM qiita.principal WHERE idx = $1", principal_idx)


async def test_resolve_by_accession(ctx):
    resolved = await resolve_member_features(
        ctx["pool"], ctx["reference_idx"], accessions=["chrEBV", "HG02738#2#JBJXQK010000057.1"]
    )
    assert resolved == sorted(
        [ctx["features"]["chrEBV"], ctx["features"]["HG02738#2#JBJXQK010000057.1"]]
    )


async def test_resolve_reports_every_missing_accession(ctx):
    with pytest.raises(UnresolvedContig) as exc:
        await resolve_member_features(
            ctx["pool"], ctx["reference_idx"], accessions=["chrEBV", "chrNOPE", "chrALSO_NOPE"]
        )
    assert exc.value.missing == ["chrALSO_NOPE", "chrNOPE"]


async def test_resolve_by_feature_idx_rejects_non_members(ctx):
    outsider = await seed_bare_feature(ctx["pool"])
    try:
        with pytest.raises(UnresolvedContig) as exc:
            await resolve_member_features(
                ctx["pool"],
                ctx["reference_idx"],
                feature_idxs=[ctx["features"]["chr1"], outsider],
            )
        assert exc.value.missing == [outsider]
    finally:
        await ctx["pool"].execute("DELETE FROM qiita.feature WHERE feature_idx = $1", outsider)


async def test_resolve_refuses_an_accession_held_by_two_members(ctx):
    """Nothing in the schema makes an accession unique within a reference, so a
    repeated header must be refused rather than resolved to an arbitrary member."""
    twin = await seed_bare_feature(ctx["pool"])
    await seed_reference_membership(
        ctx["pool"], reference_idx=ctx["reference_idx"], feature_idx=twin, accession="chr1"
    )
    with pytest.raises(AmbiguousAccession) as exc:
        await resolve_member_features(ctx["pool"], ctx["reference_idx"], accessions=["chr1"])
    assert exc.value.accessions == ["chr1"]


async def test_flag_is_idempotent_per_active_flag(ctx):
    ebv = ctx["features"]["chrEBV"]
    created = await flag_contigs_committed(
        ctx["pool"],
        reference_idx=ctx["reference_idx"],
        feature_idxs=[ebv],
        reason="EBV",
        flagged_by_idx=ctx["principal_idx"],
    )
    assert [r["feature_idx"] for r in created] == [ebv]
    assert created[0]["accession"] == "chrEBV"

    again = await flag_contigs_committed(
        ctx["pool"],
        reference_idx=ctx["reference_idx"],
        feature_idxs=[ebv],
        reason="EBV again",
        flagged_by_idx=ctx["principal_idx"],
    )
    assert again == []
    (only,) = await list_host_contig_flags(ctx["pool"], ctx["reference_idx"])
    assert only["reason"] == "EBV"


async def test_unflag_is_soft_and_listing_hides_it_by_default(ctx):
    ebv = ctx["features"]["chrEBV"]
    await flag_contigs_committed(
        ctx["pool"],
        reference_idx=ctx["reference_idx"],
        feature_idxs=[ebv],
        reason="EBV",
        flagged_by_idx=ctx["principal_idx"],
    )
    unflagged = await unflag_contigs(
        ctx["pool"],
        reference_idx=ctx["reference_idx"],
        feature_idxs=[ebv],
        unflagged_by_idx=ctx["principal_idx"],
    )
    assert [r["feature_idx"] for r in unflagged] == [ebv]
    assert unflagged[0]["unflagged_by_idx"] == ctx["principal_idx"]

    assert await list_host_contig_flags(ctx["pool"], ctx["reference_idx"]) == []
    (history,) = await list_host_contig_flags(
        ctx["pool"], ctx["reference_idx"], include_unflagged=True
    )
    assert history["unflagged_at"] is not None

    # Nothing active left to unflag: a no-op, not an error.
    assert (
        await unflag_contigs(
            ctx["pool"],
            reference_idx=ctx["reference_idx"],
            feature_idxs=[ebv],
            unflagged_by_idx=ctx["principal_idx"],
        )
        == []
    )


@pytest.mark.parametrize("writer", ["flag_contigs", "flag_sequences"])
async def test_flag_writes_refuse_a_connection_outside_a_transaction(ctx, writer):
    """They insert before they refuse a conflict; without a transaction the insert
    would stand."""
    import uuid

    from qiita_common.models import HostContigSequence

    from qiita_control_plane.repositories import host_contig_flag

    feature_idx = ctx["features"]["chrEBV"]
    targets = (
        {"feature_idxs": [feature_idx]}
        if writer == "flag_contigs"
        else {
            "sequences": [
                HostContigSequence(
                    contig_name="chrEBV",
                    sequence_hash=uuid.UUID(int=1),
                    oriented_sequence_hash=uuid.UUID(int=1),
                    sequence_length_bp=100,
                )
            ],
            "feature_idxs": {"chrEBV": feature_idx},
        }
    )
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(RuntimeError, match="outside a transaction"):
            await getattr(host_contig_flag, writer)(
                conn,
                reference_idx=ctx["reference_idx"],
                reason="EBV",
                flagged_by_idx=ctx["principal_idx"],
                **targets,
            )
    assert await list_host_contig_flags(ctx["pool"], ctx["reference_idx"]) == []

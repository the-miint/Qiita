"""Route tests for deriving a host reference from another.

POST /reference/{source_idx}/derive creates the derived host reference, its
qiita.reference_derivation row and the snapshot of the source's active flags in one
transaction (`reference:write`); host-reference-derive then fills it in. GET
/reference/{idx}/derivation reads where a reference came from and what it excluded.
"""

import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import (
    URL_REFERENCE_DERIVATION,
    URL_REFERENCE_DERIVE,
    URL_REFERENCE_HOST_CONTIG_FLAG,
    URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
)
from qiita_common.models import HOST_CONTIG_EXCLUSION, ReferenceStatus

from qiita_control_plane.testing.db_seeds import (
    delete_host_reference_graph,
    respond_during_reference_delete,
    seed_bare_feature,
    seed_bare_reference,
    seed_host_reference_with_members,
    seed_reference_membership,
)

pytestmark = pytest.mark.db

_EBV = "chrEBV"
_HG = "HG02738#2#JBJXQK010000057.1"


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    pool = role_keyed_clients["pool"]
    suffix = secrets.token_hex(4)
    source_idx, features = await seed_host_reference_with_members(
        pool,
        name=f"derive-src-{suffix}",
        created_by_idx=role_keyed_clients["admin_session"]["principal_idx"],
        accessions=["chr1", "chr2", _EBV, _HG],
        status=ReferenceStatus.ACTIVE,
    )
    refs = [source_idx]
    yield {
        **role_keyed_clients,
        "source_idx": source_idx,
        "features": features,
        "suffix": suffix,
        "refs": refs,
    }
    # Derived references first: their snapshot rows hold the source's flags.
    await delete_host_reference_graph(pool, refs[::-1])


async def _flag(ctx, accessions, reason="EBV contamination"):
    resp = await ctx["admin"].post(
        URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=ctx["source_idx"]),
        json={"accessions": accessions, "reason": reason},
    )
    assert resp.status_code == 201, resp.text


async def _derive(ctx, client=None, *, source_idx=None, version="1.1"):
    resp = await (client or ctx["wet"]).post(
        URL_REFERENCE_DERIVE.format(reference_idx=source_idx or ctx["source_idx"]),
        json={"name": f"derive-{ctx['suffix']}", "version": version},
    )
    if resp.status_code == 201:
        ctx["refs"].append(resp.json()["reference_idx"])
    return resp


async def test_derive_creates_a_pending_host_reference_with_its_snapshot(ctx):
    await _flag(ctx, ["chr2"], reason="later reversed")
    unflag = await ctx["admin"].post(
        URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=ctx["source_idx"]),
        json={"accessions": ["chr2"]},
    )
    assert unflag.status_code == 200, unflag.text
    await _flag(ctx, [_EBV, _HG])

    resp = await _derive(ctx)

    assert resp.status_code == 201, resp.text
    body = resp.json()
    derived_idx = body["reference_idx"]
    assert body["source_reference_idx"] == ctx["source_idx"]
    assert body["method"] == HOST_CONTIG_EXCLUSION
    assert sorted(f["accession"] for f in body["excluded"]) == sorted([_EBV, _HG])

    ref = await ctx["pool"].fetchrow(
        "SELECT name, version, kind, status, is_host FROM qiita.reference WHERE reference_idx = $1",
        derived_idx,
    )
    assert dict(ref) == {
        "name": f"derive-{ctx['suffix']}",
        "version": "1.1",
        "kind": "sequence_reference",
        "status": ReferenceStatus.PENDING,
        "is_host": True,
    }
    # Membership is the action's job, not the route's.
    assert (
        await ctx["pool"].fetchval(
            "SELECT count(*) FROM qiita.reference_membership WHERE reference_idx = $1",
            derived_idx,
        )
        == 0
    )


async def test_derivation_read_keeps_the_snapshot_after_the_source_changes(ctx):
    await _flag(ctx, [_EBV, _HG])
    derived_idx = (await _derive(ctx)).json()["reference_idx"]
    await ctx["admin"].post(
        URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=ctx["source_idx"]),
        json={"accessions": [_HG]},
    )
    await _flag(ctx, ["chr1"])

    resp = await ctx["user"].get(URL_REFERENCE_DERIVATION.format(reference_idx=derived_idx))

    assert resp.status_code == 200, resp.text
    assert sorted(f["accession"] for f in resp.json()["excluded"]) == sorted([_EBV, _HG])


async def test_derivation_read_404s_a_reference_that_was_not_derived(ctx):
    resp = await ctx["user"].get(URL_REFERENCE_DERIVATION.format(reference_idx=ctx["source_idx"]))
    assert resp.status_code == 404, resp.text
    resp = await ctx["user"].get(URL_REFERENCE_DERIVATION.format(reference_idx=2**62))
    assert resp.status_code == 404, resp.text


async def test_derive_needs_an_active_flag(ctx):
    resp = await _derive(ctx)
    assert resp.status_code == 409, resp.text
    assert "flag" in resp.text


async def test_derive_unknown_source_is_404(ctx):
    resp = await _derive(ctx, source_idx=2**62)
    assert resp.status_code == 404, resp.text


async def test_derive_from_a_non_host_reference_is_422(ctx):
    plain_idx = await seed_bare_reference(ctx["pool"], label="derive-plain")
    ctx["refs"].insert(0, plain_idx)
    await seed_reference_membership(
        ctx["pool"],
        reference_idx=plain_idx,
        feature_idx=await seed_bare_feature(ctx["pool"]),
        accession=_EBV,
    )
    resp = await _derive(ctx, source_idx=plain_idx)
    assert resp.status_code == 422, resp.text


async def test_derive_from_an_inactive_source_is_409(ctx):
    await _flag(ctx, [_EBV])
    await ctx["pool"].execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        ctx["source_idx"],
        str(ReferenceStatus.FAILED),
    )
    resp = await _derive(ctx)
    assert resp.status_code == 409, resp.text


async def test_derive_to_a_taken_name_and_version_is_409(ctx):
    await _flag(ctx, [_EBV])
    assert (await _derive(ctx)).status_code == 201
    again = await _derive(ctx)
    assert again.status_code == 409, again.text


async def test_derive_needs_reference_write(ctx):
    await _flag(ctx, [_EBV])
    resp = await _derive(ctx, client=ctx["user"])
    assert resp.status_code == 403, resp.text


async def test_derive_refuses_a_source_whose_every_member_is_flagged(ctx):
    """The job would refuse a roster that keeps nothing, but only after the derived
    reference exists and blocks deleting its source; the route refuses first."""
    await _flag(ctx, ["chr1", "chr2", _EBV, _HG])
    resp = await _derive(ctx)
    assert resp.status_code == 409, resp.text
    assert "keep nothing" in resp.json()["detail"]
    assert (
        await ctx["pool"].fetchval(
            "SELECT count(*) FROM qiita.reference_derivation WHERE source_reference_idx = $1",
            ctx["source_idx"],
        )
        == 0
    )


async def test_derive_waits_out_a_delete_of_its_source(ctx):
    """The derive reads its source FOR SHARE, which the reference delete's FOR UPDATE
    excludes: a derive racing a delete waits for it, then finds the source gone (404)
    rather than passing the check and failing on the derivation's foreign key."""
    pool = ctx["pool"]
    try:
        resp = await respond_during_reference_delete(pool, ctx["source_idx"], lambda: _derive(ctx))
    finally:
        await pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
            list(ctx["features"].values()),
        )
    assert resp.status_code == 404, resp.text

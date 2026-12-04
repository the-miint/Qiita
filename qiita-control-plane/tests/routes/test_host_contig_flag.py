"""Route tests for /reference/{idx}/host-contig-flag.

POST flags contigs of a host reference (system_admin, `reference:exclusion:write`),
all-or-nothing; DELETE soft-unflags; GET lists (`reference:read`). Pins the
reference guards (unknown, not a host reference, not active), resolution failures,
the scope gate, and that an accession carrying pangenome `#` separators works.
"""

import asyncio
import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import (
    URL_REFERENCE_HOST_CONTIG_FLAG,
    URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
)
from qiita_common.models import ReferenceStatus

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
    host_idx, features = await seed_host_reference_with_members(
        pool,
        name=f"hcf-route-{secrets.token_hex(4)}",
        created_by_idx=role_keyed_clients["admin_session"]["principal_idx"],
        accessions=["chr1", _EBV, _HG],
        status=ReferenceStatus.ACTIVE,
    )
    created_refs = [host_idx]

    yield {**role_keyed_clients, "host_idx": host_idx, "features": features, "refs": created_refs}

    await delete_host_reference_graph(pool, created_refs)


def _url(reference_idx: int) -> str:
    return URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=reference_idx)


def _unflag_url(reference_idx: int) -> str:
    return URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=reference_idx)


async def test_flag_by_accession_round_trips(ctx):
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"accessions": [_EBV, _HG], "reason": "EBV contamination"}
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["reference_idx"] == ctx["host_idx"]
    assert sorted(f["accession"] for f in body["changed"]) == sorted([_EBV, _HG])
    assert body["unchanged_feature_idxs"] == []

    listed = await ctx["admin"].get(_url(ctx["host_idx"]))
    assert listed.status_code == 200, listed.text
    assert sorted(f["accession"] for f in listed.json()) == sorted([_EBV, _HG])
    assert {f["reason"] for f in listed.json()} == {"EBV contamination"}


async def test_reflag_reports_unchanged(ctx):
    body = {"accessions": [_EBV], "reason": "EBV"}
    await ctx["admin"].post(_url(ctx["host_idx"]), json=body)
    resp = await ctx["admin"].post(_url(ctx["host_idx"]), json=body)
    assert resp.status_code == 201, resp.text
    assert resp.json()["changed"] == []
    assert resp.json()["unchanged_feature_idxs"] == [ctx["features"][_EBV]]


async def test_flag_by_feature_idx(ctx):
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]),
        json={"feature_idxs": [ctx["features"][_EBV]], "reason": "EBV"},
    )
    assert resp.status_code == 201, resp.text
    assert [f["accession"] for f in resp.json()["changed"]] == [_EBV]


async def test_one_unresolved_accession_flags_nothing(ctx):
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"accessions": [_EBV, "chrNOPE"], "reason": "EBV"}
    )
    assert resp.status_code == 422, resp.text
    assert "chrNOPE" in resp.text
    assert "feature_idxs" in resp.text  # the collapsed-accession hint
    assert (await ctx["admin"].get(_url(ctx["host_idx"]))).json() == []


async def test_ambiguous_accession_is_a_conflict(ctx):
    twin = await seed_bare_feature(ctx["pool"])
    await seed_reference_membership(
        ctx["pool"], reference_idx=ctx["host_idx"], feature_idx=twin, accession="chr1"
    )
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"accessions": ["chr1"], "reason": "x"}
    )
    assert resp.status_code == 409, resp.text
    assert "chr1" in resp.text


async def test_unknown_reference_is_404(ctx):
    resp = await ctx["admin"].post(_url(2**62), json={"accessions": [_EBV], "reason": "EBV"})
    assert resp.status_code == 404, resp.text


async def test_non_host_reference_is_422(ctx):
    plain_idx = await seed_bare_reference(ctx["pool"], label="hcf-plain")
    ctx["refs"].append(plain_idx)
    await seed_reference_membership(
        ctx["pool"],
        reference_idx=plain_idx,
        feature_idx=await seed_bare_feature(ctx["pool"]),
        accession=_EBV,
    )
    resp = await ctx["admin"].post(_url(plain_idx), json={"accessions": [_EBV], "reason": "EBV"})
    assert resp.status_code == 422, resp.text
    assert "host" in resp.text


async def test_inactive_host_reference_is_409(ctx):
    await ctx["pool"].execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        ctx["host_idx"],
        str(ReferenceStatus.FAILED),
    )
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"}
    )
    assert resp.status_code == 409, resp.text


async def test_wet_lab_admin_cannot_flag(ctx):
    resp = await ctx["wet"].post(
        _url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"}
    )
    assert resp.status_code == 403, resp.text


async def test_any_reader_can_list(ctx):
    await ctx["admin"].post(_url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"})
    resp = await ctx["user"].get(_url(ctx["host_idx"]))
    assert resp.status_code == 200, resp.text
    assert [f["accession"] for f in resp.json()] == [_EBV]


async def test_list_unknown_reference_is_404(ctx):
    resp = await ctx["admin"].get(_url(2**62))
    assert resp.status_code == 404, resp.text


async def test_unflag_is_soft(ctx):
    await ctx["admin"].post(_url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"})
    resp = await ctx["admin"].post(_unflag_url(ctx["host_idx"]), json={"accessions": [_EBV]})
    assert resp.status_code == 200, resp.text
    (unflagged,) = resp.json()["changed"]
    assert unflagged["unflagged_at"] is not None

    assert (await ctx["admin"].get(_url(ctx["host_idx"]))).json() == []
    history = await ctx["admin"].get(_url(ctx["host_idx"]), params={"include_unflagged": True})
    assert [f["accession"] for f in history.json()] == [_EBV]

    again = await ctx["admin"].post(_unflag_url(ctx["host_idx"]), json={"accessions": [_EBV]})
    assert again.status_code == 200, again.text
    assert again.json()["changed"] == []
    assert again.json()["unchanged_feature_idxs"] == [ctx["features"][_EBV]]


async def test_unflag_resolves_all_or_nothing(ctx):
    await ctx["admin"].post(_url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"})
    resp = await ctx["admin"].post(
        _unflag_url(ctx["host_idx"]), json={"accessions": [_EBV, "chrNOPE"]}
    )
    assert resp.status_code == 422, resp.text
    assert [f["accession"] for f in (await ctx["admin"].get(_url(ctx["host_idx"]))).json()] == [
        _EBV
    ]


async def test_unflag_unknown_reference_is_404(ctx):
    resp = await ctx["admin"].post(_unflag_url(2**62), json={"accessions": [_EBV]})
    assert resp.status_code == 404, resp.text


async def test_wet_lab_admin_cannot_unflag(ctx):
    resp = await ctx["wet"].post(_unflag_url(ctx["host_idx"]), json={"accessions": [_EBV]})
    assert resp.status_code == 403, resp.text


async def test_a_flag_waits_out_a_delete_of_its_reference(ctx):
    """The flag reads its reference FOR SHARE, which the reference delete's FOR UPDATE
    excludes: a flag racing a delete waits for it, then finds the reference gone (404)
    rather than passing the check and failing on the membership foreign key."""
    pool = ctx["pool"]
    host_idx = ctx["host_idx"]
    resp = await respond_during_reference_delete(
        pool,
        host_idx,
        lambda: ctx["admin"].post(_url(host_idx), json={"accessions": [_EBV], "reason": "x"}),
    )
    assert resp.status_code == 404, resp.text


async def test_a_flag_that_outwaits_the_lock_timeout_is_refused_to_retry(ctx, monkeypatch):
    """A delete holds its reference through the data removal, which can outlast the
    pool's statement timeout. A flag waiting on it gives up at the lock timeout with a
    409 to retry, not the pool's timeout (a 500)."""
    monkeypatch.setattr("qiita_control_plane.routes._helpers.REFERENCE_SHARE_LOCK_TIMEOUT", "100ms")
    host_idx = ctx["host_idx"]
    async with ctx["pool"].acquire() as deleter, deleter.transaction():
        await deleter.execute(
            "SELECT 1 FROM qiita.reference WHERE reference_idx = $1 FOR UPDATE", host_idx
        )
        resp = await asyncio.wait_for(
            ctx["admin"].post(_url(host_idx), json={"accessions": [_EBV], "reason": "x"}), 10
        )
    assert resp.status_code == 409, resp.text
    assert "retry" in resp.json()["detail"]


async def test_an_unflag_waits_out_a_delete_of_its_reference(ctx):
    """The unflag takes the same FOR SHARE as the flag: racing a delete, it waits for
    it, then finds the reference gone (404), rather than resolving its accessions
    against members that the delete already removed (422)."""
    pool = ctx["pool"]
    host_idx = ctx["host_idx"]
    resp = await respond_during_reference_delete(
        pool,
        host_idx,
        lambda: ctx["admin"].post(
            URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG.format(reference_idx=host_idx),
            json={"accessions": [_EBV]},
        ),
    )
    assert resp.status_code == 404, resp.text

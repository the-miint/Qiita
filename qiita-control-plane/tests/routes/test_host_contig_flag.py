"""Route tests for /reference/{idx}/host-contig-flag.

POST flags contigs of a host reference (system_admin, `reference:exclusion:write`),
all-or-nothing; DELETE soft-unflags; GET lists (`reference:read`). Pins the
reference guards (unknown, not a host reference, not active), resolution failures,
the scope gate, and that an accession carrying pangenome `#` separators works.
"""

import asyncio
import secrets
import uuid

import pytest
import pytest_asyncio
from qiita_common.api_paths import (
    URL_REFERENCE_HOST_CONTIG_FLAG,
    URL_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
)
from qiita_common.models import ReferenceStatus

from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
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

    await delete_derived_reference_graph(pool, created_refs)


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


# ---------------------------------------------------------------------------
# By sequence, whole or masked
# ---------------------------------------------------------------------------


async def _hash_of(ctx, accession: str) -> str:
    """The canonical hash the member's feature was minted under."""
    return str(
        await ctx["pool"].fetchval(
            "SELECT sequence_hash FROM qiita.feature WHERE feature_idx = $1",
            ctx["features"][accession],
        )
    )


async def _sequence(ctx, accession: str, *, length: int = 1000, intervals=None) -> dict:
    """The body entry naming `accession`'s member by its sequence, as the CLI builds it
    from a FASTA (the oriented hash stands in for the md5 the CLI would compute)."""
    entry = {
        "contig_name": accession,
        "sequence_hash": await _hash_of(ctx, accession),
        "oriented_sequence_hash": str(uuid.uuid4()),
        "sequence_length_bp": length,
    }
    if intervals is not None:
        entry["mask_intervals"] = [{"start_bp": a, "stop_bp": b} for a, b in intervals]
    return entry


async def test_flag_by_sequence_leaves_out_or_masks(ctx):
    """A member with no accession (a reference loaded before the column existed) is
    found by its sequence; one contig is left out, the other masked over a region."""
    await ctx["pool"].execute(
        "UPDATE qiita.reference_membership SET accession = NULL WHERE reference_idx = $1",
        ctx["host_idx"],
    )
    whole = await _sequence(ctx, _EBV, length=171_823)
    masked = await _sequence(ctx, _HG, length=1_167_810, intervals=[(292, 23_647)])
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"sequences": [whole, masked], "reason": "EBV"}
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["unchanged_feature_idxs"] == []

    listed = {f["contig_name"]: f for f in (await ctx["admin"].get(_url(ctx["host_idx"]))).json()}
    assert listed[_EBV]["feature_idx"] == ctx["features"][_EBV]
    assert listed[_EBV]["accession"] is None
    assert listed[_EBV]["mask_intervals"] is None
    assert listed[_EBV]["sequence_length_bp"] == 171_823
    assert listed[_HG]["mask_intervals"] == [{"start_bp": 292, "stop_bp": 23_647}]
    assert listed[_HG]["oriented_sequence_hash"] == masked["oriented_sequence_hash"]


async def test_reflag_by_sequence_with_the_same_masks_is_unchanged(ctx):
    body = {"sequences": [await _sequence(ctx, _HG, intervals=[(10, 20)])], "reason": "EBV"}
    await ctx["admin"].post(_url(ctx["host_idx"]), json=body)
    resp = await ctx["admin"].post(_url(ctx["host_idx"]), json=body)
    assert resp.status_code == 201, resp.text
    assert resp.json()["changed"] == []
    assert resp.json()["unchanged_feature_idxs"] == [ctx["features"][_HG]]


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ([(10, 20)], [(10, 30)]),
        ([(10, 20)], None),
        (None, [(10, 20)]),
    ],
    ids=["other-intervals", "now-whole", "now-masked"],
)
async def test_reflag_with_other_masks_is_refused_and_writes_nothing(ctx, first, second):
    """Keeping the active flag would report the contig unchanged while ignoring the
    intervals asked for."""
    first_body = {"sequences": [await _sequence(ctx, _HG, intervals=first)], "reason": "EBV"}
    assert (await ctx["admin"].post(_url(ctx["host_idx"]), json=first_body)).status_code == 201
    second_body = {
        "sequences": [
            await _sequence(ctx, _EBV),
            await _sequence(ctx, _HG, intervals=second),
        ],
        "reason": "EBV",
    }
    resp = await ctx["admin"].post(_url(ctx["host_idx"]), json=second_body)
    assert resp.status_code == 409, resp.text
    assert _HG in resp.json()["detail"]
    listed = (await ctx["admin"].get(_url(ctx["host_idx"]))).json()
    assert [f["contig_name"] for f in listed] == [_HG]


async def test_reflag_whole_after_a_flag_by_accession_is_unchanged(ctx):
    await ctx["admin"].post(_url(ctx["host_idx"]), json={"accessions": [_EBV], "reason": "EBV"})
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"sequences": [await _sequence(ctx, _EBV)], "reason": "EBV"}
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["unchanged_feature_idxs"] == [ctx["features"][_EBV]]


async def test_a_sequence_no_member_has_is_422_and_flags_nothing(ctx):
    stranger = {
        **(await _sequence(ctx, _EBV)),
        "contig_name": "elsewhere",
        "sequence_hash": str(uuid.uuid4()),
    }
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]),
        json={"sequences": [await _sequence(ctx, _HG), stranger], "reason": "EBV"},
    )
    assert resp.status_code == 422, resp.text
    assert "elsewhere" in resp.json()["detail"]
    assert (await ctx["admin"].get(_url(ctx["host_idx"]))).json() == []


async def test_a_sequence_of_another_references_member_is_422(ctx):
    other_idx, other = await seed_host_reference_with_members(
        ctx["pool"],
        name=f"hcf-other-{secrets.token_hex(4)}",
        created_by_idx=ctx["admin_session"]["principal_idx"],
        accessions=["elsewhere"],
    )
    ctx["refs"].append(other_idx)
    foreign = await ctx["pool"].fetchval(
        "SELECT sequence_hash FROM qiita.feature WHERE feature_idx = $1", other["elsewhere"]
    )
    entry = {
        **(await _sequence(ctx, _HG)),
        "contig_name": "elsewhere",
        "sequence_hash": str(foreign),
    }
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"sequences": [entry], "reason": "EBV"}
    )
    assert resp.status_code == 422, resp.text


async def test_wet_lab_admin_cannot_flag_by_sequence(ctx):
    resp = await ctx["wet"].post(
        _url(ctx["host_idx"]), json={"sequences": [await _sequence(ctx, _HG)], "reason": "EBV"}
    )
    assert resp.status_code == 403, resp.text


async def test_reflag_by_feature_idx_of_a_masked_contig_is_refused(ctx):
    """Leaving a contig out is other masking than the active flag's; reporting it
    unchanged would leave the contig kept and masked."""
    masked = {"sequences": [await _sequence(ctx, _HG, intervals=[(10, 20)])], "reason": "EBV"}
    assert (await ctx["admin"].post(_url(ctx["host_idx"]), json=masked)).status_code == 201
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]),
        json={"feature_idxs": [ctx["features"][_EBV], ctx["features"][_HG]], "reason": "EBV"},
    )
    assert resp.status_code == 409, resp.text
    assert str(ctx["features"][_HG]) in resp.json()["detail"]
    listed = (await ctx["admin"].get(_url(ctx["host_idx"]))).json()
    assert [f["feature_idx"] for f in listed] == [ctx["features"][_HG]]


async def test_reflag_by_feature_idx_of_a_contig_left_out_by_sequence_is_unchanged(ctx):
    """Only a masking flag conflicts with leaving a contig out: one made by sequence
    that leaves it out already says the same."""
    whole = {"sequences": [await _sequence(ctx, _HG)], "reason": "EBV"}
    assert (await ctx["admin"].post(_url(ctx["host_idx"]), json=whole)).status_code == 201
    resp = await ctx["admin"].post(
        _url(ctx["host_idx"]), json={"feature_idxs": [ctx["features"][_HG]], "reason": "EBV"}
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["unchanged_feature_idxs"] == [ctx["features"][_HG]]


async def test_a_leave_out_flag_racing_a_masking_flag_is_refused(ctx):
    """The leave-out insert waits on the masking flag's uncommitted row, then sees it
    once it commits and refuses, rather than reporting the contig unchanged."""
    from qiita_common.models import HostContigSequence

    from qiita_control_plane.repositories.host_contig_flag import (
        MaskConflict,
        flag_contigs,
        flag_sequences,
    )

    pool, hg = ctx["pool"], ctx["features"][_HG]
    principal_idx = ctx["admin_session"]["principal_idx"]
    sequence = HostContigSequence(**await _sequence(ctx, _HG, intervals=[(10, 20)]))
    async with pool.acquire() as masker, pool.acquire() as leaver:
        masking = masker.transaction()
        await masking.start()
        await flag_sequences(
            masker,
            reference_idx=ctx["host_idx"],
            sequences=[sequence],
            feature_idxs={_HG: hg},
            reason="EBV",
            flagged_by_idx=principal_idx,
        )

        async def leave_out():
            async with leaver.transaction():
                await flag_contigs(
                    leaver,
                    reference_idx=ctx["host_idx"],
                    feature_idxs=[hg],
                    reason="EBV",
                    flagged_by_idx=principal_idx,
                )

        racing = asyncio.create_task(leave_out())
        await asyncio.sleep(0.2)
        assert not racing.done()  # blocked on the masking flag's row
        await masking.commit()
        with pytest.raises(MaskConflict):
            await asyncio.wait_for(racing, 10)
    listed = (await ctx["admin"].get(_url(ctx["host_idx"]))).json()
    assert [(f["feature_idx"], f["mask_intervals"]) for f in listed] == [
        (hg, [{"start_bp": 10, "stop_bp": 20}])
    ]

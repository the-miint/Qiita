"""Route tests for /host-filter-profile: the catalog of what we can deplete, and the
repoint that moves a profile to other builds, with its change history.

The catalog is the menu an operator reads before overriding a prep_sample's resolved
host filtering: you cannot sensibly force a prep_sample onto a profile you cannot see.
For the catalog, the two things worth pinning are that the platform filter actually narrows
(a long-read profile must not show up as an option for an Illumina run) and that
the gate matches the audience that submits masks.
"""

import asyncio
import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import (
    URL_HOST_FILTER_PROFILE_BY_IDX,
    URL_HOST_FILTER_PROFILE_CHANGE,
    URL_HOST_FILTER_PROFILE_LIST,
)
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    Platform,
    ReferenceStatus,
)

from qiita_control_plane.testing.db_seeds import (
    NCBI_TAXONOMY_HUMAN_TERM_ID,
    delete_host_filter_profile,
    delete_host_reference_graph,
    fetch_ncbi_taxonomy_term,
    seed_host_filter_profile,
    seed_host_reference,
    seed_ready_host_reference,
    seed_unclaimed_host_term,
)
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Seed a host reference pair plus two profiles for human — one illumina
    (both stages) and one pacbio_smrt (rype only). Between them the platform
    filter has something to actually discriminate.
    """
    pool = role_keyed_clients["pool"]
    principal_idx = role_keyed_clients["wet_session"]["principal_idx"]
    suffix = secrets.token_hex(4)

    rype_idx = await seed_host_reference(
        pool, name=f"cat-rype-{suffix}", created_by_idx=principal_idx
    )
    minimap2_idx = await seed_host_reference(
        pool, name=f"cat-mm2-{suffix}", created_by_idx=principal_idx
    )
    human_term = await fetch_ncbi_taxonomy_term(pool, NCBI_TAXONOMY_HUMAN_TERM_ID)

    illumina_idx = await seed_host_filter_profile(
        pool,
        host_term_idx=human_term["idx"],
        platform=Platform.ILLUMINA,
        rype_reference_idx=rype_idx,
        minimap2_reference_idx=minimap2_idx,
        created_by_idx=principal_idx,
    )
    pacbio_idx = await seed_host_filter_profile(
        pool,
        host_term_idx=human_term["idx"],
        platform=Platform.PACBIO_SMRT,
        rype_reference_idx=rype_idx,
        created_by_idx=principal_idx,
    )

    yield {
        **role_keyed_clients,
        "human_term_idx": human_term["idx"],
        "rype_idx": rype_idx,
        "minimap2_idx": minimap2_idx,
        "illumina_idx": illumina_idx,
        "pacbio_idx": pacbio_idx,
    }

    await pool.execute(
        "DELETE FROM qiita.host_filter_profile WHERE idx = ANY($1::bigint[])",
        [illumina_idx, pacbio_idx],
    )
    await pool.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
        [rype_idx, minimap2_idx],
    )


def _ours(body, rype_idx):
    """Scope a response to this test's own profiles — the table is shared."""
    return [p for p in body if p["rype_reference_idx"] == rype_idx]


async def test_platform_filter_narrows_to_that_platform(ctx):
    """?platform=illumina must not surface the pacbio profile. Getting this wrong
    would offer an operator a rype-only long-read build as an option for a
    short-read run."""
    resp = await ctx["wet"].get(
        URL_HOST_FILTER_PROFILE_LIST, params={"platform": Platform.ILLUMINA.value}
    )
    assert resp.status_code == 200, resp.text

    ours = _ours(resp.json(), ctx["rype_idx"])
    assert [p["idx"] for p in ours] == [ctx["illumina_idx"]]
    assert ours[0]["platform"] == Platform.ILLUMINA
    assert ours[0]["minimap2_reference_idx"] == ctx["minimap2_idx"]


async def test_unfiltered_list_returns_every_platform(ctx):
    """No platform param -> both profiles, and the long-read one reports no
    minimap2 stage (None, not a sentinel)."""
    resp = await ctx["wet"].get(URL_HOST_FILTER_PROFILE_LIST)
    assert resp.status_code == 200, resp.text

    ours = {p["platform"]: p for p in _ours(resp.json(), ctx["rype_idx"])}
    assert sorted(ours) == [Platform.ILLUMINA, Platform.PACBIO_SMRT]
    assert ours[Platform.PACBIO_SMRT]["minimap2_reference_idx"] is None
    assert ours[Platform.ILLUMINA]["minimap2_reference_idx"] == ctx["minimap2_idx"]


async def test_platform_with_no_profiles_returns_empty(ctx):
    """A platform nobody has a build for is an empty list, not a 404 — "nothing
    available here" is a legitimate answer for a catalog."""
    resp = await ctx["wet"].get(
        URL_HOST_FILTER_PROFILE_LIST, params={"platform": Platform.OXFORD_NANOPORE.value}
    )
    assert resp.status_code == 200, resp.text
    assert _ours(resp.json(), ctx["rype_idx"]) == []


async def test_unknown_platform_is_422(ctx):
    """The platform param is the Platform enum, so a bogus value is rejected at
    the boundary rather than reaching Postgres as a bad ENUM cast."""
    resp = await ctx["wet"].get(URL_HOST_FILTER_PROFILE_LIST, params={"platform": "nanopore"})
    assert resp.status_code == 422, resp.text


async def test_regular_user_is_403(ctx):
    """Gated to the audience that submits read masks (wet_lab_admin) — stricter
    than the reference reads whose rows this route points at, which are
    anonymous-OK. See the route docstring for why that asymmetry is deliberate."""
    resp = await ctx["user"].get(URL_HOST_FILTER_PROFILE_LIST)
    assert resp.status_code == 403, resp.text


# ---------------------------------------------------------------------------
# PATCH /host-filter-profile/{idx} (repoint) and GET .../change (history)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def repoint(role_keyed_clients):
    """A profile on an unclaimed term at (old rype, minimap2), plus candidate builds in
    every readiness state."""
    pool = role_keyed_clients["pool"]
    principal_idx = role_keyed_clients["admin_session"]["principal_idx"]
    suffix = secrets.token_hex(4)

    async def ready(label, *index_types):
        return await seed_ready_host_reference(
            pool,
            name=f"repoint-{label}-{suffix}",
            created_by_idx=principal_idx,
            index_types=index_types,
        )

    refs = {
        "old": await ready("old", HOST_FILTER_INDEX_TYPE_RYPE),
        "new": await ready("new", HOST_FILTER_INDEX_TYPE_RYPE),
        "mm2": await ready("mm2", HOST_FILTER_INDEX_TYPE_MINIMAP2),
        "no_index": await ready("no-index"),
        "pending": await seed_host_reference(
            pool, name=f"repoint-pending-{suffix}", created_by_idx=principal_idx
        ),
        "not_host": await ready(
            "not-host", HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2
        ),
    }
    await pool.execute(
        "UPDATE qiita.reference SET is_host = false WHERE reference_idx = $1", refs["not_host"]
    )
    profile_idx = await seed_host_filter_profile(
        pool,
        host_term_idx=await seed_unclaimed_host_term(pool),
        platform=Platform.ILLUMINA,
        rype_reference_idx=refs["old"],
        minimap2_reference_idx=refs["mm2"],
        created_by_idx=principal_idx,
    )
    yield {**role_keyed_clients, **refs, "profile_idx": profile_idx}

    await delete_host_filter_profile(pool, profile_idx)
    await delete_host_reference_graph(pool, list(refs.values()))


_NO_RYPE = f"no {HOST_FILTER_INDEX_TYPE_RYPE!r} index"
_NO_MINIMAP2 = f"no {HOST_FILTER_INDEX_TYPE_MINIMAP2!r} index"


def _profile_url(r):
    return URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=r["profile_idx"])


def _change_url(r):
    return URL_HOST_FILTER_PROFILE_CHANGE.format(host_filter_profile_idx=r["profile_idx"])


def _body(rype, minimap2, reason="EBV-clean rebuild"):
    return {"rype_reference_idx": rype, "minimap2_reference_idx": minimap2, "reason": reason}


async def _profile_row(r):
    return await r["pool"].fetchrow(
        "SELECT rype_reference_idx, minimap2_reference_idx FROM qiita.host_filter_profile"
        " WHERE idx = $1",
        r["profile_idx"],
    )


async def test_system_admin_repoints_and_the_change_is_in_the_history(repoint):
    resp = await repoint["admin"].patch(
        _profile_url(repoint), json=_body(repoint["new"], repoint["mm2"])
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["profile"]["rype_reference_idx"] == repoint["new"]
    assert body["profile"]["minimap2_reference_idx"] == repoint["mm2"]
    change = body["change"]
    assert (change["previous_rype_reference_idx"], change["rype_reference_idx"]) == (
        repoint["old"],
        repoint["new"],
    )
    assert change["changed_by_idx"] == repoint["admin_session"]["principal_idx"]

    history = await repoint["wet"].get(_change_url(repoint))
    assert history.status_code == 200, history.text
    assert history.json() == [change]


async def test_a_repoint_to_the_current_builds_reports_no_change(repoint):
    resp = await repoint["admin"].patch(
        _profile_url(repoint), json=_body(repoint["old"], repoint["mm2"])
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["change"] is None
    assert (await repoint["admin"].get(_change_url(repoint))).json() == []


async def test_an_omitted_minimap2_keeps_the_second_stage(repoint):
    resp = await repoint["admin"].patch(
        _profile_url(repoint),
        json={"rype_reference_idx": repoint["new"], "reason": "EBV-clean rebuild"},
    )
    assert resp.status_code == 200, resp.text
    assert dict(await _profile_row(repoint)) == {
        "rype_reference_idx": repoint["new"],
        "minimap2_reference_idx": repoint["mm2"],
    }
    assert resp.json()["change"]["minimap2_reference_idx"] == repoint["mm2"]


async def test_a_kept_second_stage_that_can_no_longer_filter_is_refused(repoint):
    """The profile is checked as it would end up, so a kept build is checked too."""
    await repoint["pool"].execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        repoint["mm2"],
        str(ReferenceStatus.FAILED),
    )
    resp = await repoint["admin"].patch(
        _profile_url(repoint),
        json={"rype_reference_idx": repoint["new"], "reason": "EBV-clean rebuild"},
    )
    assert resp.status_code == 409, resp.text
    assert f"'{ReferenceStatus.FAILED}'" in resp.json()["detail"]
    assert (await _profile_row(repoint))["rype_reference_idx"] == repoint["old"]


async def test_a_null_minimap2_drops_the_second_stage(repoint):
    resp = await repoint["admin"].patch(_profile_url(repoint), json=_body(repoint["old"], None))
    assert resp.status_code == 200, resp.text
    assert dict(await _profile_row(repoint)) == {
        "rype_reference_idx": repoint["old"],
        "minimap2_reference_idx": None,
    }


@pytest.mark.parametrize(
    ("rype", "minimap2", "status", "match"),
    [
        pytest.param("pending", "mm2", 409, f"'{ReferenceStatus.PENDING}'", id="rype-not-active"),
        pytest.param("no_index", "mm2", 409, _NO_RYPE, id="rype-not-built"),
        pytest.param("mm2", "mm2", 409, _NO_RYPE, id="rype-wrong-index"),
        pytest.param("new", "new", 409, _NO_MINIMAP2, id="minimap2-not-built"),
        pytest.param("unknown", "mm2", 422, "not found", id="rype-unknown"),
        pytest.param("not_host", "mm2", 422, "not a host reference", id="rype-not-host"),
        pytest.param("new", "not_host", 422, "not a host reference", id="minimap2-not-host"),
    ],
)
async def test_a_build_that_could_not_filter_is_refused(repoint, rype, minimap2, status, match):
    """The readiness check that submit applies (active, with that stage's index built),
    and a host reference: submit does not look at `is_host`."""
    unknown = await repoint["pool"].fetchval(
        "SELECT COALESCE(MAX(reference_idx), 0) + 1000 FROM qiita.reference"
    )
    refs = {**repoint, "unknown": unknown}
    resp = await repoint["admin"].patch(
        _profile_url(repoint), json=_body(refs[rype], refs[minimap2])
    )
    assert resp.status_code == status, resp.text
    assert match in resp.json()["detail"]
    assert dict(await _profile_row(repoint)) == {
        "rype_reference_idx": repoint["old"],
        "minimap2_reference_idx": repoint["mm2"],
    }
    assert (await repoint["admin"].get(_change_url(repoint))).json() == []


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"rype_reference_idx": 1, "minimap2_reference_idx": None}, id="no-reason"),
        pytest.param(
            {"rype_reference_idx": 1, "minimap2_reference_idx": None, "reason": " "},
            id="blank-reason",
        ),
    ],
)
async def test_a_malformed_body_is_refused(repoint, body):
    resp = await repoint["admin"].patch(_profile_url(repoint), json=body)
    assert resp.status_code == 422, resp.text


async def test_wet_lab_admin_cannot_repoint(repoint):
    resp = await repoint["wet"].patch(
        _profile_url(repoint), json=_body(repoint["new"], repoint["mm2"])
    )
    assert resp.status_code == 403, resp.text
    assert (await _profile_row(repoint))["rype_reference_idx"] == repoint["old"]


async def test_unknown_profile_is_404(repoint):
    unknown = await repoint["pool"].fetchval(
        "SELECT COALESCE(MAX(idx), 0) + 1000 FROM qiita.host_filter_profile"
    )
    url = URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=unknown)
    resp = await repoint["admin"].patch(url, json=_body(repoint["new"], None))
    assert resp.status_code == 404, resp.text
    history = await repoint["admin"].get(
        URL_HOST_FILTER_PROFILE_CHANGE.format(host_filter_profile_idx=unknown)
    )
    assert history.status_code == 404, history.text


async def test_a_repoint_waits_out_a_delete_of_the_build_it_names(repoint):
    """The repoint reads its builds FOR SHARE, which the reference delete's FOR UPDATE
    excludes: a repoint racing a delete waits for it, then finds the build gone (422),
    rather than passing the check and failing on the foreign key."""
    pool = repoint["pool"]
    doomed = await seed_ready_host_reference(
        pool,
        name=f"repoint-doomed-{secrets.token_hex(4)}",
        created_by_idx=repoint["admin_session"]["principal_idx"],
        index_types=(HOST_FILTER_INDEX_TYPE_RYPE,),
    )
    patch = None
    async with pool.acquire() as deleter:
        held = deleter.transaction()
        await held.start()
        try:
            await deleter.execute(
                "SELECT 1 FROM qiita.reference WHERE reference_idx = $1 FOR UPDATE", doomed
            )
            await deleter.execute(
                "DELETE FROM qiita.reference_index WHERE reference_idx = $1", doomed
            )
            await deleter.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", doomed)
            patch = asyncio.create_task(
                repoint["admin"].patch(_profile_url(repoint), json=_body(doomed, None))
            )
            await asyncio.wait_for(until_blocked_by(pool, deleter, patch), 10)
            assert not patch.done(), "the repoint must wait for the delete"
        except BaseException:
            await cancel_unfinished(patch)
            await held.rollback()
            await delete_host_reference_graph(pool, [doomed])
            raise
        await held.commit()
    resp = await patch
    assert resp.status_code == 422, resp.text
    assert "not found" in resp.json()["detail"]
    assert (await _profile_row(repoint))["rype_reference_idx"] == repoint["old"]

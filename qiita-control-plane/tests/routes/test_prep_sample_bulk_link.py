"""DB tests for POST /study/{study_idx}/prep-sample/bulk-link, and for what a link
opens: a reader of the study it links into reads the prep_sample, while its other
studies stay as they were."""

import asyncio
import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_ASSEMBLY_PREP_SAMPLE, URL_PREP_SAMPLE_BULK_LINK_BY_STUDY
from qiita_common.models import Tier

from qiita_control_plane.repositories._sample_helpers import insert_entity_to_study
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.prep_sample import (
    fetch_prep_samples_for_study_link,
    set_prep_sample_retired,
)
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    retire_biosample_to_study_link,
    retire_prep_sample_to_study_link,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_to_study_link,
    seed_sequenced_sample_subtype,
    seed_study,
    seed_study_access,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

pytestmark = pytest.mark.db

# A processing_idx no row holds. The assembly roster authorizes a named prep_sample
# before it looks the processing up, so 403 there means the caller may not read the
# prep_sample and 404 means they may.
_NO_SUCH_PROCESSING_IDX = 2**62


@pytest_asyncio.fixture
async def world(role_keyed_clients):
    """An aggregate study AGG (private) holding three prep_samples on one pool, and a
    group study S (private) that the regular user is `admin` on:

        ps_1: biosample linked to AGG and S, prep_sample linked to AGG
        ps_2: biosample linked to AGG and S, prep_sample linked to AGG
        ps_3: biosample linked to AGG only,  prep_sample linked to AGG

    A reader, the regular user, holds nothing on AGG. Seeds and tears down its own rows.
    """
    db = role_keyed_clients["pool"]
    owner = role_keyed_clients["wet_session"]["principal_idx"]
    user = role_keyed_clients["user_session"]["principal_idx"]
    studies = []
    for name in ("agg", "group", "other"):
        studies.append(
            await seed_study(
                db, owner_idx=owner, title=f"ps-bulk-link-{name}-{secrets.token_hex(4)}"
            )
        )
    agg, group, other = studies
    await seed_study_access(
        db, study_idx=group, principal_idx=user, access_tier=Tier.ADMIN, granted_by_idx=owner
    )

    samples = []
    run_idx = pool_idx = None
    for i in range(3):
        bs, ps = await seed_biosample_with_sequenced_prep_sample(db, owner_idx=owner)
        run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
            db,
            prep_sample_idx=ps,
            owner_idx=owner,
            sequenced_pool_item_id=f"link-{i}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
        await seed_biosample_to_study_link(
            db, biosample_idx=bs, study_idx=agg, created_by_idx=owner
        )
        await seed_prep_sample_to_study_link(
            db, prep_sample_idx=ps, study_idx=agg, created_by_idx=owner
        )
        if i < 2:
            await seed_biosample_to_study_link(
                db, biosample_idx=bs, study_idx=group, created_by_idx=owner
            )
        samples.append((bs, ps))

    yield {
        "agg": agg,
        "group": group,
        "other": other,
        "owner": owner,
        "user": user,
        "pool_idx": pool_idx,
        "bs_1": samples[0][0],
        "bs_2": samples[1][0],
        "ps_1": samples[0][1],
        "ps_2": samples[1][1],
        "ps_3": samples[2][1],
    }

    await teardown_entity_graph(
        db,
        study_idxs=studies,
        biosample_idxs=[bs for bs, _ in samples],
        prep_sample_idxs=[ps for _, ps in samples],
    )
    await db.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await db.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


async def _link(client, study_idx: int, **body):
    resp = await client.post(
        URL_PREP_SAMPLE_BULK_LINK_BY_STUDY.format(study_idx=study_idx), json=body
    )
    return resp


async def _linked_studies(db, prep_sample_idx: int) -> list[int]:
    rows = await db.fetch(
        "SELECT study_idx FROM qiita.prep_sample_to_study"
        " WHERE prep_sample_idx = $1 AND NOT retired ORDER BY study_idx",
        prep_sample_idx,
    )
    return [row["study_idx"] for row in rows]


async def _reader_status(client, prep_sample_idx: int) -> int:
    resp = await client.get(
        URL_ASSEMBLY_PREP_SAMPLE.format(processing_idx=_NO_SUCH_PROCESSING_IDX),
        params={"prep_sample_idx": prep_sample_idx},
    )
    return resp.status_code


async def test_a_link_opens_the_prep_sample_to_the_group_study_only(role_keyed_clients, world):
    """The wet lab admin links ps_1 into S. A reader holding `viewer` on S alone
    then reads ps_1 though the private AGG also holds it, and still cannot read
    ps_2, which stays in AGG only."""
    db, w = role_keyed_clients["pool"], world
    await db.execute(
        "UPDATE qiita.study_access SET access_tier = $3"
        " WHERE study_idx = $1 AND principal_idx = $2",
        w["group"],
        w["user"],
        str(Tier.VIEWER),
    )
    reader = role_keyed_clients["user"]
    assert await _reader_status(reader, w["ps_1"]) == 403

    resp = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"]])

    assert (resp.status_code, resp.json()) == (
        201,
        {"linked": [w["ps_1"]], "already_linked": [], "not_in_study": []},
    )
    assert await _linked_studies(db, w["ps_1"]) == sorted([w["agg"], w["group"]])
    assert await _reader_status(reader, w["ps_1"]) == 404
    assert await _reader_status(reader, w["ps_2"]) == 403


async def test_linking_again_is_200_and_already_linked(role_keyed_clients, world):
    w = world
    first = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"]])
    assert first.status_code == 201, first.text

    resp = await _link(
        role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"], w["ps_2"]]
    )

    assert (resp.status_code, resp.json()) == (
        201,
        {
            "linked": [w["ps_2"]],
            "already_linked": [w["ps_1"]],
            "not_in_study": [],
        },
    )
    again = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_2"]])
    assert (again.status_code, again.json()["already_linked"]) == (200, [w["ps_2"]])


async def test_linked_is_ascending_whatever_the_request_order(role_keyed_clients, world):
    w = world
    first, second = sorted([w["ps_1"], w["ps_2"]])

    resp = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[second, first])

    assert (resp.status_code, resp.json()["linked"]) == (201, [first, second])


async def test_a_pool_links_the_samples_whose_biosample_is_in_the_study(role_keyed_clients, world):
    """ps_3's biosample is not linked to S, so a pool link takes ps_1 and ps_2 and
    reports ps_3 under not_in_study instead of refusing."""
    db, w = role_keyed_clients["pool"], world

    resp = await _link(role_keyed_clients["wet"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert (resp.status_code, resp.json()) == (
        201,
        {
            "linked": sorted([w["ps_1"], w["ps_2"]]),
            "already_linked": [],
            "not_in_study": [w["ps_3"]],
        },
    )
    assert await _linked_studies(db, w["ps_3"]) == [w["agg"]]


async def test_named_prep_samples_are_linked_all_or_nothing(role_keyed_clients, world):
    """ps_3's biosample is not in S and the last idx names nothing: 422 listing both,
    and ps_1, linkable on its own, is not linked either."""
    db, w = role_keyed_clients["pool"], world
    missing = _NO_SUCH_PROCESSING_IDX

    resp = await _link(
        role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"], w["ps_3"], missing]
    )

    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert [p["item_id"] for p in detail["problems"]] == [str(w["ps_3"]), str(missing)]
    assert "biosample is not linked" in detail["problems"][0]["message"]
    assert await _linked_studies(db, w["ps_1"]) == [w["agg"]]


async def test_a_study_admin_must_be_admin_where_the_prep_sample_already_is(
    role_keyed_clients, world
):
    """The regular user is `admin` on S but holds nothing on AGG, so AGG's ps_1 is
    refused with the same message as an idx that names nothing, which names no
    study, and nothing is linked. Once they are `admin` on AGG too, it links."""
    db, w = role_keyed_clients["pool"], world
    missing = _NO_SUCH_PROCESSING_IDX

    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_1"], missing])

    assert resp.status_code == 422, resp.text
    messages = [p["message"] for p in resp.json()["detail"]["problems"]]
    assert messages[0].replace(str(w["ps_1"]), "N") == messages[1].replace(str(missing), "N")
    assert await _linked_studies(db, w["ps_1"]) == [w["agg"]]

    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_1"]])
    assert resp.status_code == 201, resp.text


async def test_a_pool_holding_what_the_caller_may_not_link_is_403(role_keyed_clients, world):
    """The regular user, `admin` on S and nothing on AGG, links the pool: every
    prep_sample is AGG's, so the request is refused without naming or counting them,
    and nothing is linked. As `admin` on AGG too, they get the wet lab admin's
    answer."""
    db, w = role_keyed_clients["pool"], world

    resp = await _link(role_keyed_clients["user"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert (resp.status_code, resp.json()["detail"]) == (
        403,
        f"sequenced_pool {w['pool_idx']} holds non-retired prep_samples you may not link: each is"
        " linked to a study you are not admin on, or to no study. Name the prep_samples"
        " to link instead, or ask a wet_lab_admin to link the pool",
    )
    assert await _linked_studies(db, w["ps_1"]) == [w["agg"]]
    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    resp = await _link(role_keyed_clients["user"], w["group"], sequenced_pool_idx=w["pool_idx"])
    assert (resp.status_code, resp.json()["not_in_study"]) == (201, [w["ps_3"]])


async def test_one_prep_sample_the_caller_may_not_link_refuses_the_pool(role_keyed_clients, world):
    """The regular user is `admin` on AGG and S, and ps_2 is also linked to a third
    study they hold nothing on: the pool is refused for ps_2 alone, and ps_1, which
    they may link, is not linked either."""
    db, w = role_keyed_clients["pool"], world
    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    await seed_biosample_to_study_link(
        db, biosample_idx=w["bs_2"], study_idx=w["other"], created_by_idx=w["owner"]
    )
    await seed_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_2"], study_idx=w["other"], created_by_idx=w["owner"]
    )

    resp = await _link(role_keyed_clients["user"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert resp.status_code == 403, resp.text
    assert await _linked_studies(db, w["ps_1"]) == [w["agg"]]


async def test_a_retired_prep_sample_is_refused_by_name_and_left_out_of_a_pool(
    role_keyed_clients, world
):
    db, w = role_keyed_clients["pool"], world
    async with db.acquire() as conn:
        await set_prep_sample_retired(
            conn, prep_sample_idx=w["ps_2"], retired=True, retired_by_idx=w["owner"], reason=None
        )

    by_name = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_2"]])
    by_pool = await _link(role_keyed_clients["wet"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert by_name.status_code == 422, by_name.text
    biosample = await fetch_export_entity_id(db, kind=EntityKind.BIOSAMPLE, entity_idx=w["bs_2"])
    assert by_name.json()["detail"]["problems"][0]["message"] == (
        f"prep_sample {w['ps_2']} is retired (biosample {biosample})"
    )
    assert (by_pool.status_code, by_pool.json()) == (
        201,
        {
            "linked": [w["ps_1"]],
            "already_linked": [],
            "not_in_study": [w["ps_3"]],
        },
    )


async def test_a_biosample_not_in_the_study_is_named_by_its_handles(role_keyed_clients, world):
    """ps_3's biosample is not linked to S: the refusal names the biosample by its
    export_entity_id and accession, the identifiers `biosample bulk-link` takes."""
    db, w = role_keyed_clients["pool"], world
    bs_3 = await db.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1", w["ps_3"]
    )
    accession = f"SAMEA{secrets.randbelow(10**9)}"
    await db.execute(
        "UPDATE qiita.biosample SET biosample_accession = $2 WHERE idx = $1", bs_3, accession
    )
    biosample = await fetch_export_entity_id(db, kind=EntityKind.BIOSAMPLE, entity_idx=bs_3)

    resp = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_3"]])

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["problems"][0]["message"] == (
        f"prep_sample {w['ps_3']}'s biosample is not linked to study {w['group']}; link the"
        f" biosample first (biosample {biosample}, biosample_accession {accession})"
    )


async def test_a_study_admin_sees_the_handles_of_a_biosample_they_may_read(
    role_keyed_clients, world
):
    """The regular user, `admin` on AGG and S, links ps_3, whose biosample is in AGG
    only: they read that biosample through AGG, so the refusal names it."""
    db, w = role_keyed_clients["pool"], world
    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    bs_3 = await db.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1", w["ps_3"]
    )
    biosample = await fetch_export_entity_id(db, kind=EntityKind.BIOSAMPLE, entity_idx=bs_3)

    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_3"]])

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["problems"][0]["message"] == (
        f"prep_sample {w['ps_3']}'s biosample is not linked to study {w['group']}; link the"
        f" biosample first (biosample {biosample})"
    )


async def test_a_study_admin_does_not_see_the_handles_of_a_biosample_they_may_not_read(
    role_keyed_clients, world
):
    """As above, but the biosample's only link, to AGG, is retired: the regular user
    may still link ps_3 (its prep_sample link to AGG is active), and may not read the
    biosample (GET /biosample/{idx} is 403 to them), so the refusal names no
    biosample. The wet lab admin reads every biosample and gets the handle."""
    db, w = role_keyed_clients["pool"], world
    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    bs_3 = await db.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1", w["ps_3"]
    )
    await retire_biosample_to_study_link(
        db, biosample_idx=bs_3, study_idx=w["agg"], retired_by_idx=w["owner"]
    )
    refusal = (
        f"prep_sample {w['ps_3']}'s biosample is not linked to study {w['group']}; link the"
        " biosample first"
    )

    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_3"]])
    by_wet = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_3"]])

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["problems"][0]["message"] == refusal
    assert by_wet.json()["detail"]["problems"][0]["message"].startswith(refusal + " (biosample QB")


@pytest.mark.parametrize("tier", [Tier.VIEWER, Tier.MEMBER])
async def test_below_admin_on_the_target_study_is_403(role_keyed_clients, world, tier):
    db, w = role_keyed_clients["pool"], world
    await db.execute(
        "UPDATE qiita.study_access SET access_tier = $3"
        " WHERE study_idx = $1 AND principal_idx = $2",
        w["group"],
        w["user"],
        str(tier),
    )

    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_1"]])

    assert resp.status_code == 403, resp.text
    assert await _linked_studies(db, w["ps_1"]) == [w["agg"]]


async def test_a_sample_with_no_active_link_is_linked_only_by_a_wet_lab_admin(
    role_keyed_clients, world
):
    """ps_1's only link is retired, so no study admin could share it: the regular
    user, `admin` on S, gets the 422 an unknown idx gets, and the wet lab admin
    links it."""
    db, w = role_keyed_clients["pool"], world
    await retire_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["agg"], retired_by_idx=w["owner"]
    )

    resp = await _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_1"]])

    assert resp.status_code == 422, resp.text
    assert "does not exist" in resp.json()["detail"]["problems"][0]["message"]
    resp = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"]])
    assert resp.status_code == 201, resp.text


async def test_a_retired_link_to_the_study_is_422(role_keyed_clients, world):
    db, w = role_keyed_clients["pool"], world
    await seed_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], created_by_idx=w["owner"]
    )
    await retire_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], retired_by_idx=w["owner"]
    )

    resp = await _link(role_keyed_clients["wet"], w["group"], prep_sample_idx=[w["ps_1"]])

    assert resp.status_code == 422, resp.text
    assert "retired link" in resp.json()["detail"]["problems"][0]["message"]


async def test_a_retired_link_refuses_a_pool_when_the_biosample_is_in_the_study(
    role_keyed_clients, world
):
    """ps_1's link to S is retired and its biosample's link to S is active: the pool
    link is a 422 naming ps_1, and ps_2 is not linked either."""
    db, w = role_keyed_clients["pool"], world
    await seed_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], created_by_idx=w["owner"]
    )
    await retire_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], retired_by_idx=w["owner"]
    )

    resp = await _link(role_keyed_clients["wet"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert resp.status_code == 422, resp.text
    problems = resp.json()["detail"]["problems"]
    assert [p["item_id"] for p in problems] == [str(w["ps_1"])]
    assert "retired link" in problems[0]["message"]
    assert await _linked_studies(db, w["ps_2"]) == [w["agg"]]


async def test_a_retired_link_does_not_refuse_a_pool_once_the_biosample_left_the_study(
    role_keyed_clients, world
):
    """ps_1's link to S and its biosample's link to S are both retired: the pool link
    lists ps_1 under not_in_study and links ps_2."""
    db, w = role_keyed_clients["pool"], world
    await seed_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], created_by_idx=w["owner"]
    )
    await retire_prep_sample_to_study_link(
        db, prep_sample_idx=w["ps_1"], study_idx=w["group"], retired_by_idx=w["owner"]
    )
    await retire_biosample_to_study_link(
        db, biosample_idx=w["bs_1"], study_idx=w["group"], retired_by_idx=w["owner"]
    )

    resp = await _link(role_keyed_clients["wet"], w["group"], sequenced_pool_idx=w["pool_idx"])

    assert (resp.status_code, resp.json()) == (
        201,
        {
            "linked": [w["ps_2"]],
            "already_linked": [],
            "not_in_study": sorted([w["ps_1"], w["ps_3"]]),
        },
    )


async def test_an_unknown_pool_is_404(role_keyed_clients, world):
    resp = await _link(
        role_keyed_clients["wet"], world["group"], sequenced_pool_idx=_NO_SUCH_PROCESSING_IDX
    )
    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize(
    "body",
    [{}, {"prep_sample_idx": [1], "sequenced_pool_idx": 1}, {"prep_sample_idx": [1, 1]}],
    ids=["neither", "both", "repeated"],
)
async def test_a_malformed_selector_is_422(role_keyed_clients, world, body):
    resp = await _link(role_keyed_clients["wet"], world["group"], **body)
    assert resp.status_code == 422, resp.text


async def test_a_biosample_link_retirement_waits_for_the_link_checked_against_it(
    role_keyed_clients, world
):
    """The link's read share-locks the biosample link it found active, so a
    retirement of that biosample link waits until the transaction ends, and the
    prep_sample link insert, which the trigger allows only beside an active
    biosample link, goes through."""
    db, w = role_keyed_clients["pool"], world
    conn = await db.acquire()
    tr = conn.transaction()
    await tr.start()
    retire = None
    committed = False
    try:
        candidates = await fetch_prep_samples_for_study_link(
            conn, study_idx=w["group"], prep_sample_idxs=[w["ps_1"]]
        )
        assert [c.biosample_linked for c in candidates] == [True]
        retire = asyncio.create_task(
            retire_biosample_to_study_link(
                db, biosample_idx=w["bs_1"], study_idx=w["group"], retired_by_idx=w["owner"]
            )
        )
        await asyncio.wait_for(until_blocked_by(db, conn, retire), 10)
        assert not retire.done()

        await insert_entity_to_study(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=w["ps_1"],
            study_idx=w["group"],
            created_by_idx=w["owner"],
        )
        await tr.commit()
        committed = True
        # Released, the retirement goes through: nothing refuses retiring a
        # biosample link that a prep_sample link stands beside
        await asyncio.wait_for(retire, 10)
        retired = await db.fetchval(
            "SELECT retired FROM qiita.biosample_to_study"
            " WHERE biosample_idx = $1 AND study_idx = $2",
            w["bs_1"],
            w["group"],
        )
        assert retired is True
    finally:
        if not committed:
            await tr.rollback()
        await cancel_unfinished(retire)
        await db.release(conn)


async def test_a_prep_sample_retirement_waits_for_the_link(role_keyed_clients, world):
    """The link's read locks the prep_sample row, so retiring the prep_sample waits
    until the link's transaction ends instead of landing between the read and the
    insert, which the insert trigger would not refuse."""
    db, w = role_keyed_clients["pool"], world
    conn = await db.acquire()
    tr = conn.transaction()
    await tr.start()
    retire = None
    committed = False
    try:
        candidates = await fetch_prep_samples_for_study_link(
            conn, study_idx=w["group"], prep_sample_idxs=[w["ps_1"]]
        )
        assert [c.retired for c in candidates] == [False]

        async def _retire_prep_sample() -> None:
            async with db.acquire() as other, other.transaction():
                await set_prep_sample_retired(
                    other,
                    prep_sample_idx=w["ps_1"],
                    retired=True,
                    retired_by_idx=w["owner"],
                    reason=None,
                )

        retire = asyncio.create_task(_retire_prep_sample())
        await asyncio.wait_for(until_blocked_by(db, conn, retire), 10)
        assert not retire.done()

        await insert_entity_to_study(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=w["ps_1"],
            study_idx=w["group"],
            created_by_idx=w["owner"],
        )
        await tr.commit()
        committed = True
        await asyncio.wait_for(retire, 10)
    finally:
        if not committed:
            await tr.rollback()
        await cancel_unfinished(retire)
        await db.release(conn)


async def test_a_second_link_is_checked_against_the_links_the_first_made(role_keyed_clients, world):
    """ps_1 is linked to AGG. While a link of ps_1 into a third study, which the
    regular user holds nothing on, holds its read, the regular user (`admin` on AGG
    and S) links ps_1 into S: their link waits, then finds ps_1 also linked to the
    third study and is refused, so ps_1 ends up linked to AGG and the third study
    only."""
    db, w = role_keyed_clients["pool"], world
    await seed_study_access(
        db,
        study_idx=w["agg"],
        principal_idx=w["user"],
        access_tier=Tier.ADMIN,
        granted_by_idx=w["owner"],
    )
    await seed_biosample_to_study_link(
        db, biosample_idx=w["bs_1"], study_idx=w["other"], created_by_idx=w["owner"]
    )
    conn = await db.acquire()
    tr = conn.transaction()
    await tr.start()
    second = None
    committed = False
    try:
        await fetch_prep_samples_for_study_link(
            conn, study_idx=w["other"], prep_sample_idxs=[w["ps_1"]]
        )
        second = asyncio.create_task(
            _link(role_keyed_clients["user"], w["group"], prep_sample_idx=[w["ps_1"]])
        )
        await asyncio.wait_for(until_blocked_by(db, conn, second), 10)
        assert not second.done()

        await insert_entity_to_study(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=w["ps_1"],
            study_idx=w["other"],
            created_by_idx=w["owner"],
        )
        await tr.commit()
        committed = True
        resp = await asyncio.wait_for(second, 10)

        assert resp.status_code == 422, resp.text
        assert resp.json()["detail"]["problems"][0]["message"] == (
            f"prep_sample {w['ps_1']} does not exist, or you may not link it"
        )
        assert await _linked_studies(db, w["ps_1"]) == sorted([w["agg"], w["other"]])
    finally:
        if not committed:
            await tr.rollback()
        await cancel_unfinished(second)
        await db.release(conn)

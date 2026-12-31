"""`GET /work-ticket?study=`: tickets whose target reaches a study, for each target
kind, and the refusals a study the caller cannot read gets, before any filtering."""

import asyncio
import secrets
import threading
import types

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_STUDY_BY_IDX, URL_WORK_TICKET_LIST
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import (
    LEGACY_IDX_RESERVED_CEILING,
    STUDY_EXPORT_PREFIX,
    ScopeTargetKind,
    Tier,
)

from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.routes import work_ticket as work_ticket_routes
from qiita_control_plane.routes.work_ticket import _STUDY_FILTER_MAX_LENGTH
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    retire_prep_sample_to_study_link,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_to_study_link,
    seed_sequenced_sample_subtype,
    seed_study,
)
from qiita_control_plane.testing.db_teardown import (
    delete_idxs,
    teardown_entity_graph,
    teardown_entity_graph_and_blocks,
)

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def graph(ticket_env):
    """Two studies owned by the caller, each with one prep_sample linked to it, that
    prep_sample in a pool of its own and in a block of its own; and a third study,
    not the caller's and not public, with a prep_sample of the caller's linked to it.
    Returns the caller, the targets of each kind per study, and the handles."""
    caller = await ticket_env.caller()
    owner = await ticket_env.caller()
    pool = ticket_env.pool
    studies, biosamples, samples, pools, runs = [], [], [], [], []
    target_by_study: dict[int, dict[ScopeTargetKind, dict]] = {}

    async def study_with_sample(owner_idx: int, sample_owner_idx: int, *, tier=None) -> int:
        study_idx = await seed_study(
            pool,
            owner_idx=owner_idx,
            title=f"study-filter-{secrets.token_hex(4)}",
            default_tier=tier,
        )
        studies.append(study_idx)
        biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
            pool, owner_idx=sample_owner_idx
        )
        biosamples.append(biosample_idx)
        samples.append(prep_sample_idx)
        await seed_biosample_to_study_link(
            pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
        )
        await seed_prep_sample_to_study_link(
            pool, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=owner_idx
        )
        run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
            pool,
            prep_sample_idx=prep_sample_idx,
            owner_idx=sample_owner_idx,
            sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
        )
        runs.append(run_idx)
        pools.append(pool_idx)
        block_idx = await pool.fetchval(
            "INSERT INTO qiita.block (state) VALUES ('completed') RETURNING block_idx"
        )
        await pool.execute(
            "INSERT INTO qiita.block_member"
            " (block_idx, prep_sample_idx, min_sequence_idx, max_sequence_idx)"
            " VALUES ($1, $2, 1, 10)",
            block_idx,
            prep_sample_idx,
        )
        target_by_study[study_idx] = {
            ScopeTargetKind.STUDY_PREP: {
                "scope_target_kind": "study_prep",
                "study_idx": study_idx,
                "prep_idx": 1,
            },
            ScopeTargetKind.PREP_SAMPLE: {
                "scope_target_kind": "prep_sample",
                "prep_sample_idx": prep_sample_idx,
            },
            ScopeTargetKind.SEQUENCED_POOL: {
                "scope_target_kind": "sequenced_pool",
                "sequenced_pool_idx": pool_idx,
            },
            ScopeTargetKind.BLOCK: {"scope_target_kind": "block", "block_idx": block_idx},
        }
        return study_idx

    mine = await study_with_sample(caller.principal_idx, caller.principal_idx)
    other_mine = await study_with_sample(caller.principal_idx, caller.principal_idx)
    hidden = await study_with_sample(owner.principal_idx, caller.principal_idx, tier=Tier.MEMBER)

    yield types.SimpleNamespace(
        caller=caller,
        owner=owner,
        samples=dict(zip(studies, samples, strict=True)),
        mine=mine,
        other_mine=other_mine,
        hidden=hidden,
        targets=target_by_study,
        handle={
            s: await fetch_export_entity_id(pool, kind=EntityKind.STUDY, entity_idx=s)
            for s in studies
        },
    )

    await ticket_env.delete_tickets()
    await teardown_entity_graph_and_blocks(
        pool, study_idxs=studies, biosample_idxs=biosamples, prep_sample_idxs=samples
    )
    await delete_idxs(pool, "sequenced_pool", pools)
    await delete_idxs(pool, "sequencing_run", runs)


async def _listed(client, study) -> list[int]:
    resp = await client.get(URL_WORK_TICKET_LIST, params={"study": study, "limit": 500})
    assert resp.status_code == 200, resp.text
    return [t["work_ticket_idx"] for t in resp.json()["tickets"]]


@pytest.mark.parametrize(
    "kind",
    [
        ScopeTargetKind.STUDY_PREP,
        ScopeTargetKind.PREP_SAMPLE,
        ScopeTargetKind.SEQUENCED_POOL,
        ScopeTargetKind.BLOCK,
    ],
)
async def test_a_ticket_of_each_kind_is_listed_under_the_study_its_target_reaches(
    ticket_env, graph, kind
):
    on_mine = await ticket_env.ticket(
        graph.caller.principal_idx, target=graph.targets[graph.mine][kind]
    )
    on_other = await ticket_env.ticket(
        graph.caller.principal_idx, target=graph.targets[graph.other_mine][kind]
    )

    assert await _listed(graph.caller.client, graph.handle[graph.mine]) == [on_mine]
    assert await _listed(graph.caller.client, graph.handle[graph.other_mine]) == [on_other]


async def test_the_walk_and_the_collecting_query_answer_the_same_page(
    ticket_env, graph, monkeypatch
):
    """A page that the walk over the newest tickets fills is its answer; with the walk
    reading no ticket, the collecting query answers the same page."""
    kinds = [
        ScopeTargetKind.STUDY_PREP,
        ScopeTargetKind.PREP_SAMPLE,
        ScopeTargetKind.SEQUENCED_POOL,
        ScopeTargetKind.BLOCK,
    ]
    on_mine = []
    for kind in kinds:
        on_mine.append(
            await ticket_env.ticket(
                graph.caller.principal_idx, target=graph.targets[graph.mine][kind]
            )
        )
        await ticket_env.ticket(
            graph.caller.principal_idx, target=graph.targets[graph.other_mine][kind]
        )
    study_arms = work_ticket_routes._study_arms
    collected: list[bool] = []

    def _recording_study_arms(alias, placeholder, *, collect):
        collected.append(collect)
        return study_arms(alias, placeholder, collect=collect)

    monkeypatch.setattr(work_ticket_routes, "_study_arms", _recording_study_arms)

    async def _page():
        resp = await graph.caller.client.get(
            URL_WORK_TICKET_LIST, params={"study": graph.handle[graph.mine], "limit": 3}
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        return [t["work_ticket_idx"] for t in body["tickets"]], body["truncated"]

    walked = await _page()
    assert collected == [False]
    collected.clear()
    monkeypatch.setattr(work_ticket_routes, "_STUDY_WALK_TICKETS_PER_ROW", 0)
    collected_page = await _page()
    assert collected == [False, True]

    assert walked == collected_page == (sorted(on_mine, reverse=True)[:3], True)


async def test_a_page_the_walk_does_not_fill_comes_from_the_collecting_query(
    ticket_env, graph, monkeypatch
):
    """With the walk reading only the newest three tickets, it finds the newest
    ticket on the study and not the oldest; the page holds both."""
    target = graph.targets[graph.mine][ScopeTargetKind.PREP_SAMPLE]
    elsewhere = graph.targets[graph.other_mine][ScopeTargetKind.PREP_SAMPLE]
    oldest = await ticket_env.ticket(graph.caller.principal_idx, target=target)
    for _ in range(2):
        await ticket_env.ticket(graph.caller.principal_idx, target=elsewhere)
    newest = await ticket_env.ticket(graph.caller.principal_idx, target=target)
    # A page of 2 makes the walk read the tickets within 3 of the newest one.
    monkeypatch.setattr(work_ticket_routes, "_STUDY_WALK_TICKETS_PER_ROW", 1)

    resp = await graph.caller.client.get(
        URL_WORK_TICKET_LIST, params={"study": graph.handle[graph.mine], "limit": 2}
    )

    assert resp.status_code == 200, resp.text
    assert [t["work_ticket_idx"] for t in resp.json()["tickets"]] == [newest, oldest]
    assert resp.json()["truncated"] is False


async def test_a_walk_holding_exactly_the_page_still_asks_the_collecting_query(
    ticket_env, graph, monkeypatch
):
    """The walk reads the newest three tickets and finds exactly a page of two on the
    study; an older ticket on the study is below it, so the collecting query answers
    and the page is cut."""
    target = graph.targets[graph.mine][ScopeTargetKind.PREP_SAMPLE]
    elsewhere = graph.targets[graph.other_mine][ScopeTargetKind.PREP_SAMPLE]
    oldest = await ticket_env.ticket(graph.caller.principal_idx, target=target)
    await ticket_env.ticket(graph.caller.principal_idx, target=elsewhere)
    middle = await ticket_env.ticket(graph.caller.principal_idx, target=target)
    await ticket_env.ticket(graph.caller.principal_idx, target=elsewhere)
    newest = await ticket_env.ticket(graph.caller.principal_idx, target=target)
    # A page of 2 makes the walk read the tickets within 3 of the newest one:
    # newest, the one elsewhere below it, and middle.
    monkeypatch.setattr(work_ticket_routes, "_STUDY_WALK_TICKETS_PER_ROW", 1)

    resp = await graph.caller.client.get(
        URL_WORK_TICKET_LIST, params={"study": graph.handle[graph.mine], "limit": 2}
    )

    assert resp.status_code == 200, resp.text
    assert [t["work_ticket_idx"] for t in resp.json()["tickets"]] == [newest, middle]
    assert resp.json()["truncated"] is True
    assert oldest < middle


@pytest.mark.parametrize("per_row", [work_ticket_routes._STUDY_WALK_TICKETS_PER_ROW, 0])
async def test_another_filter_and_other_originators_tickets_inside_the_walk(
    ticket_env, graph, monkeypatch, per_row
):
    """Among the newest tickets on the study are other users' tickets in the filtered
    state and the caller's in another; the walk (filling the page) and the collecting
    query (with the walk reading no ticket) each keep the caller's in that state."""
    someone = await ticket_env.caller()
    target = graph.targets[graph.mine][ScopeTargetKind.PREP_SAMPLE]
    older = await ticket_env.ticket(graph.caller.principal_idx, state="processing", target=target)
    await ticket_env.ticket(graph.caller.principal_idx, state="completed", target=target)
    await ticket_env.ticket(someone.principal_idx, state="processing", target=target)
    newer = await ticket_env.ticket(graph.caller.principal_idx, state="processing", target=target)
    await ticket_env.ticket(someone.principal_idx, state="processing", target=target)
    await ticket_env.ticket(graph.caller.principal_idx, state="completed", target=target)
    monkeypatch.setattr(work_ticket_routes, "_STUDY_WALK_TICKETS_PER_ROW", per_row)
    study_arms = work_ticket_routes._study_arms
    collected: list[bool] = []

    def _recording_study_arms(alias, placeholder, *, collect):
        collected.append(collect)
        return study_arms(alias, placeholder, collect=collect)

    monkeypatch.setattr(work_ticket_routes, "_study_arms", _recording_study_arms)

    pages = []
    for limit in (1, 5):
        resp = await graph.caller.client.get(
            URL_WORK_TICKET_LIST,
            params={"study": graph.handle[graph.mine], "state": "processing", "limit": limit},
        )
        assert resp.status_code == 200, resp.text
        pages.append(
            ([t["work_ticket_idx"] for t in resp.json()["tickets"]], resp.json()["truncated"])
        )

    assert pages == [([newer], True), ([newer, older], False)]
    # limit 1: the walk fills the page at 40 per row; limit 5: neither walk fills it.
    assert collected == ([False, False, True] if per_row else [False, True, False, True])


async def test_a_ticket_deleted_after_the_studys_check_is_still_listed(
    ticket_env, graph, postgres_url, monkeypatch
):
    """Another connection deletes the caller's ticket on the study after the route has
    checked that the caller may read the study and before it reads the tickets. The
    tickets come from the check's snapshot; at READ COMMITTED the list would leave the
    ticket out."""
    idx = await ticket_env.ticket(
        graph.caller.principal_idx, target=graph.targets[graph.mine][ScopeTargetKind.STUDY_PREP]
    )
    deleted: list[str] = []

    async def _delete() -> None:
        conn = await asyncpg.connect(postgres_url)
        try:
            deleted.append(
                await conn.execute("DELETE FROM qiita.work_ticket WHERE work_ticket_idx = $1", idx)
            )
        finally:
            await conn.close()

    resolve_study_filter = work_ticket_routes._resolve_study_filter

    async def _resolve_then_delete_concurrently(*args, **kwargs):
        study_idx = await resolve_study_filter(*args, **kwargs)
        # The delete commits on a connection of its own, in a thread with its own
        # event loop, before the route reads the tickets.
        thread = threading.Thread(target=asyncio.run, args=(_delete(),))
        thread.start()
        thread.join()
        return study_idx

    monkeypatch.setattr(
        work_ticket_routes, "_resolve_study_filter", _resolve_then_delete_concurrently
    )

    listed = await _listed(graph.caller.client, graph.handle[graph.mine])

    assert deleted == ["DELETE 1"]
    assert listed == [idx]


@pytest.mark.parametrize(
    "kind",
    [ScopeTargetKind.PREP_SAMPLE, ScopeTargetKind.SEQUENCED_POOL, ScopeTargetKind.BLOCK],
)
async def test_a_retired_prep_sample_to_study_link_still_reaches_the_study(ticket_env, graph, kind):
    """The list keeps a retired prep_sample's tickets, so a retired link counts."""
    idx = await ticket_env.ticket(
        graph.caller.principal_idx, target=graph.targets[graph.mine][kind]
    )
    await retire_prep_sample_to_study_link(
        ticket_env.pool,
        prep_sample_idx=graph.samples[graph.mine],
        study_idx=graph.mine,
        retired_by_idx=graph.caller.principal_idx,
    )

    assert await _listed(graph.caller.client, graph.handle[graph.mine]) == [idx]


async def test_a_reference_ticket_reaches_no_study(ticket_env, graph):
    await ticket_env.ticket(graph.caller.principal_idx)  # reference-scoped

    assert await _listed(graph.caller.client, graph.handle[graph.mine]) == []


async def test_the_study_filter_keeps_to_the_callers_own_tickets(ticket_env, graph):
    someone = await ticket_env.caller()
    await ticket_env.ticket(
        someone.principal_idx, target=graph.targets[graph.mine][ScopeTargetKind.PREP_SAMPLE]
    )

    assert await _listed(graph.caller.client, graph.handle[graph.mine]) == []


async def test_a_classic_study_id_names_a_legacy_study(ticket_env, graph):
    legacy_idx = await ticket_env.pool.fetchval(
        "SELECT i FROM generate_series(1, $1::int - 1) AS i"
        " WHERE NOT EXISTS (SELECT 1 FROM qiita.study WHERE idx = i)"
        " ORDER BY random() LIMIT 1",
        LEGACY_IDX_RESERVED_CEILING,
    )
    await ticket_env.pool.execute(
        "INSERT INTO qiita.study (idx, owner_idx, title, created_by_idx) OVERRIDING SYSTEM VALUE"
        " VALUES ($1, $2, $3, $2)",
        legacy_idx,
        graph.caller.principal_idx,
        f"study-filter-legacy-{secrets.token_hex(4)}",
    )
    try:
        idx = await ticket_env.ticket(
            graph.caller.principal_idx,
            target={"scope_target_kind": "study_prep", "study_idx": legacy_idx, "prep_idx": 1},
        )
        handle = await fetch_export_entity_id(
            ticket_env.pool, kind=EntityKind.STUDY, entity_idx=legacy_idx
        )
        assert await _listed(graph.caller.client, str(legacy_idx)) == [idx]
        assert await _listed(graph.caller.client, handle) == [idx]
    finally:
        await ticket_env.delete_tickets()
        await teardown_entity_graph(
            ticket_env.pool, study_idxs=[legacy_idx], biosample_idxs=[], prep_sample_idxs=[]
        )


# ---------------------------------------------------------------------------
# A study the caller cannot read gets GET /study/{idx}'s refusal, before filtering
# ---------------------------------------------------------------------------


async def test_an_unreadable_study_is_refused_though_the_callers_targets_reach_it(
    ticket_env, graph
):
    """The caller's own prep_sample is linked to the hidden study; the answer is the
    403 GET /study/{idx} gives, not the caller's ticket, and the handle is named as
    the caller sent it."""
    await ticket_env.ticket(
        graph.caller.principal_idx,
        target=graph.targets[graph.hidden][ScopeTargetKind.PREP_SAMPLE],
    )
    handle = graph.handle[graph.hidden]

    by_handle = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": handle})
    direct = await graph.caller.client.get(URL_STUDY_BY_IDX.format(study_idx=graph.hidden))

    assert direct.status_code == 403, direct.text
    assert by_handle.status_code == 403, by_handle.text
    assert by_handle.json()["detail"] == direct.json()["detail"].replace(str(graph.hidden), handle)
    assert str(graph.hidden) not in by_handle.text


async def test_without_study_read_the_refusal_is_the_one_get_study_gives(ticket_env, graph):
    reader = await ticket_env.caller(scopes=[Scope.SELF_PROFILE])
    handle = graph.handle[graph.mine]

    listed = await reader.client.get(URL_WORK_TICKET_LIST, params={"study": handle})
    direct = await reader.client.get(URL_STUDY_BY_IDX.format(study_idx=graph.mine))
    missing = await reader.client.get(URL_WORK_TICKET_LIST, params={"study": "QS999999999999"})

    assert listed.status_code == direct.status_code == 403
    assert listed.json()["detail"] == direct.json()["detail"]
    # Before the lookup, so a missing handle cannot be told from an existing one.
    assert missing.status_code == 403
    assert missing.json()["detail"] == direct.json()["detail"]


async def test_a_handle_no_study_holds_is_404(graph):
    resp = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": "QS999999999999"})

    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"] == "study QS999999999999 not found"


async def test_an_unused_classic_id_is_the_404_get_study_gives(ticket_env, graph):
    unused = await ticket_env.pool.fetchval(
        "SELECT i FROM generate_series(1, $1::int - 1) AS i"
        " WHERE NOT EXISTS (SELECT 1 FROM qiita.study WHERE idx = i)"
        " ORDER BY random() LIMIT 1",
        LEGACY_IDX_RESERVED_CEILING,
    )

    resp = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": str(unused)})
    direct = await graph.caller.client.get(URL_STUDY_BY_IDX.format(study_idx=unused))

    assert resp.status_code == direct.status_code == 404, resp.text
    assert resp.json()["detail"] == f"study {unused} not found"


async def test_the_longest_handle_is_accepted_and_one_more_character_is_refused(graph):
    # The handle of the largest BIGINT idx, which no study holds.
    longest = STUDY_EXPORT_PREFIX + str(2**63 - 1)
    assert len(longest) == _STUDY_FILTER_MAX_LENGTH

    at_most = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": longest})
    past = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": longest + "9"})

    assert at_most.status_code == 404, at_most.text
    assert past.status_code == 422, past.text


async def test_an_integer_at_or_above_the_legacy_ceiling_is_404_even_for_a_readable_study(graph):
    assert graph.mine >= LEGACY_IDX_RESERVED_CEILING

    resp = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": str(graph.mine)})

    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"] == f"study {graph.mine} not found"


@pytest.mark.parametrize("spelling", ["QB12", "qs12", "QS", "12a", "-3", "QS1 "])
async def test_any_other_spelling_is_422(graph, spelling):
    resp = await graph.caller.client.get(URL_WORK_TICKET_LIST, params={"study": spelling})

    assert resp.status_code == 422, resp.text


async def test_a_wet_lab_admin_reads_any_study_and_sees_only_their_own_tickets(ticket_env, graph):
    admin = await ticket_env.caller(SystemRole.WET_LAB_ADMIN)
    await ticket_env.ticket(
        graph.caller.principal_idx, target=graph.targets[graph.hidden][ScopeTargetKind.BLOCK]
    )
    own = await ticket_env.ticket(
        admin.principal_idx, target=graph.targets[graph.hidden][ScopeTargetKind.STUDY_PREP]
    )

    assert await _listed(admin.client, graph.handle[graph.hidden]) == [own]

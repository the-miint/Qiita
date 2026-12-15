"""Repository-layer tests for qiita.host_filter_profile.

Exercises get / insert / list plus the two constraints the resolver leans on:
UNIQUE (host_term_idx, platform) — which is what lets the lookup fetchrow a
single unambiguous row — and ON DELETE RESTRICT on the reference FKs, which
stops a referenced host build from being deleted out from under a live profile.

Seeds its own principal, references, and terminology term so cleanup runs in
FK-reverse order and the file can run alongside the rest of the suite against
the shared postgres_pool fixture.
"""

import asyncio
import secrets

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.models import Platform

from qiita_control_plane.repositories.host_filter_profile import (
    get_host_filter_profile,
    insert_host_filter_profile,
    list_host_filter_profiles,
)
from qiita_control_plane.testing.db_seeds import (
    NCBI_TAXONOMY_HUMAN_TERM_ID,
    fetch_ncbi_taxonomy_term,
    seed_host_reference,
    seed_unclaimed_host_term,
    seed_user_principal,
)

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(postgres_pool):
    """Seed a principal, two host references, and grab the seeded human taxon.

    Human (9606) is seeded by the water-metadata terminology migration, so the
    tests read it rather than minting their own — that keeps them honest about
    the term the live seed will actually point at.
    """
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix="hfp", suffix=suffix)
    rype_idx = await seed_host_reference(
        postgres_pool, name=f"hfp-rype-{suffix}", created_by_idx=principal_idx
    )
    minimap2_idx = await seed_host_reference(
        postgres_pool, name=f"hfp-mm2-{suffix}", created_by_idx=principal_idx
    )
    human_term = await fetch_ncbi_taxonomy_term(postgres_pool, NCBI_TAXONOMY_HUMAN_TERM_ID)
    human_term_idx = human_term["idx"] if human_term else None
    assert human_term_idx is not None, "NCBI 9606 should be seeded by migration"

    yield {
        "pool": postgres_pool,
        "principal_idx": principal_idx,
        "rype_idx": rype_idx,
        "minimap2_idx": minimap2_idx,
        "human_term_idx": human_term_idx,
    }

    # FK-reverse: profiles reference both the references and the principal.
    await postgres_pool.execute(
        "DELETE FROM qiita.host_filter_profile WHERE created_by_idx = $1", principal_idx
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
        [rype_idx, minimap2_idx],
    )
    await postgres_pool.execute("DELETE FROM qiita.user WHERE principal_idx = $1", principal_idx)
    await postgres_pool.execute("DELETE FROM qiita.principal WHERE idx = $1", principal_idx)


# ---------------------------------------------------------------------------
# insert + get round-trip
# ---------------------------------------------------------------------------


async def test_insert_and_get_round_trip_with_minimap2(ctx):
    """A short-read profile carries both stages and reads back intact."""
    async with ctx["pool"].acquire() as conn:
        inserted = await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.ILLUMINA,
            rype_reference_idx=ctx["rype_idx"],
            minimap2_reference_idx=ctx["minimap2_idx"],
            principal_idx=ctx["principal_idx"],
        )

    fetched = await get_host_filter_profile(
        ctx["pool"], host_term_idx=ctx["human_term_idx"], platform=Platform.ILLUMINA
    )
    assert fetched == inserted
    assert fetched.rype_reference_idx == ctx["rype_idx"]
    assert fetched.minimap2_reference_idx == ctx["minimap2_idx"]


async def test_insert_and_get_round_trip_without_minimap2(ctx):
    """A long-read profile omits the minimap2 stage; the column stays NULL and
    surfaces as None on the model rather than as a sentinel."""
    async with ctx["pool"].acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.PACBIO_SMRT,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )

    fetched = await get_host_filter_profile(
        ctx["pool"], host_term_idx=ctx["human_term_idx"], platform=Platform.PACBIO_SMRT
    )
    assert fetched.rype_reference_idx == ctx["rype_idx"]
    assert fetched.minimap2_reference_idx is None


# ---------------------------------------------------------------------------
# constraints
# ---------------------------------------------------------------------------


async def test_duplicate_host_platform_pair_is_rejected(ctx):
    """UNIQUE (host_term_idx, platform). This is the constraint that makes the
    resolver's single-row lookup unambiguous — a host-DB rebuild UPDATEs the
    existing row rather than inserting a competing one."""
    async with ctx["pool"].acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.ILLUMINA,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )

    with pytest.raises(asyncpg.UniqueViolationError):
        async with ctx["pool"].acquire() as conn:
            await insert_host_filter_profile(
                conn,
                host_term_idx=ctx["human_term_idx"],
                platform=Platform.ILLUMINA,
                rype_reference_idx=ctx["minimap2_idx"],
                principal_idx=ctx["principal_idx"],
            )


async def test_same_host_on_a_different_platform_is_allowed(ctx):
    """The same host on two platforms is two profiles, not a duplicate — the
    stages are chosen per platform, which is why platform is in the key.

    The assertion is that BOTH rows exist and are distinct: the previous test
    shows the same pair collides, so this one has to show the platform is what
    breaks the tie, not merely that the second insert didn't raise.
    """
    async with ctx["pool"].acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.ILLUMINA,
            rype_reference_idx=ctx["rype_idx"],
            minimap2_reference_idx=ctx["minimap2_idx"],
            principal_idx=ctx["principal_idx"],
        )
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.PACBIO_SMRT,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )

    # Scope to this fixture's own rows — the table is shared with other tests.
    ours = [
        p
        for p in await list_host_filter_profiles(ctx["pool"])
        if p.rype_reference_idx == ctx["rype_idx"]
    ]
    assert sorted(p.platform for p in ours) == ["illumina", "pacbio_smrt"]
    assert len({p.idx for p in ours}) == 2


async def test_referenced_reference_cannot_be_deleted(ctx):
    """ON DELETE RESTRICT: a host build cannot be deleted while a profile points
    at it. Otherwise a submit would resolve to a reference that no longer exists."""
    async with ctx["pool"].acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.ILLUMINA,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )

    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ctx["pool"].execute(
            "DELETE FROM qiita.reference WHERE reference_idx = $1", ctx["rype_idx"]
        )


# ---------------------------------------------------------------------------
# get / list
# ---------------------------------------------------------------------------


async def test_get_returns_none_for_unknown_pair(ctx):
    """A host with no profile on this platform is None, not an error — the
    resolver decides whether that is fatal."""
    assert (
        await get_host_filter_profile(
            ctx["pool"], host_term_idx=ctx["human_term_idx"], platform=Platform.OXFORD_NANOPORE
        )
        is None
    )


async def test_list_filters_by_platform(ctx):
    """The platform filter narrows the set; omitting it returns everything."""
    async with ctx["pool"].acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.ILLUMINA,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )
        await insert_host_filter_profile(
            conn,
            host_term_idx=ctx["human_term_idx"],
            platform=Platform.PACBIO_SMRT,
            rype_reference_idx=ctx["rype_idx"],
            principal_idx=ctx["principal_idx"],
        )

    # Scope the assertions to this fixture's own rows: the table is shared and
    # a parallel test may have seeded its own profiles.
    ours = [
        p
        for p in await list_host_filter_profiles(ctx["pool"], platform=Platform.ILLUMINA)
        if p.rype_reference_idx == ctx["rype_idx"]
    ]
    assert [p.platform for p in ours] == ["illumina"]

    both = [
        p
        for p in await list_host_filter_profiles(ctx["pool"])
        if p.rype_reference_idx == ctx["rype_idx"]
    ]
    assert sorted(p.platform for p in both) == ["illumina", "pacbio_smrt"]


# ---------------------------------------------------------------------------
# repoint + change history
# ---------------------------------------------------------------------------
#
# Each test runs on a profile keyed on an unclaimed term, so it never contends with
# a real (host, platform) row; all but the lock test run in a rolled-back transaction.


@pytest_asyncio.fixture
async def repoint_ctx(postgres_pool):
    """A profile at (old rype, minimap2) plus a new rype build, inside a transaction
    that is rolled back."""
    import uuid

    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            principal_idx = await conn.fetchval("SELECT MIN(idx) FROM qiita.principal")
            old_rype, new_rype, minimap2 = [
                await seed_host_reference(
                    conn, name=f"hfp-repoint-{label}-{uuid.uuid4()}", created_by_idx=principal_idx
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
            yield {
                "conn": conn,
                "principal_idx": principal_idx,
                "profile": profile,
                "old_rype": old_rype,
                "new_rype": new_rype,
                "minimap2": minimap2,
            }
        finally:
            await tr.rollback()


async def _repoint(c, *, rype, minimap2, reason="EBV-clean rebuild"):
    from qiita_control_plane.repositories.host_filter_profile import (
        lock_host_filter_profile,
        repoint_host_filter_profile,
    )

    current = await lock_host_filter_profile(c["conn"], c["profile"].idx)
    return await repoint_host_filter_profile(
        c["conn"],
        current=current,
        rype_reference_idx=rype,
        minimap2_reference_idx=minimap2,
        reason=reason,
        changed_by_idx=c["principal_idx"],
    )


async def test_repoint_updates_the_profile_and_records_the_change(repoint_ctx):
    from qiita_control_plane.repositories.host_filter_profile import (
        list_host_filter_profile_changes,
    )

    c = repoint_ctx
    profile, change = await _repoint(c, rype=c["new_rype"], minimap2=c["minimap2"])

    assert (profile.rype_reference_idx, profile.minimap2_reference_idx) == (
        c["new_rype"],
        c["minimap2"],
    )
    assert change is not None
    assert (change.previous_rype_reference_idx, change.previous_minimap2_reference_idx) == (
        c["old_rype"],
        c["minimap2"],
    )
    assert (change.rype_reference_idx, change.minimap2_reference_idx) == (
        c["new_rype"],
        c["minimap2"],
    )
    assert (change.reason, change.changed_by_idx) == ("EBV-clean rebuild", c["principal_idx"])
    assert await list_host_filter_profile_changes(c["conn"], c["profile"].idx) == [change]


async def test_a_repoint_to_the_current_builds_writes_nothing(repoint_ctx):
    from qiita_control_plane.repositories.host_filter_profile import (
        list_host_filter_profile_changes,
    )

    c = repoint_ctx
    profile, change = await _repoint(c, rype=c["old_rype"], minimap2=c["minimap2"])

    assert change is None
    assert profile == c["profile"]
    assert await list_host_filter_profile_changes(c["conn"], c["profile"].idx) == []


async def test_repoint_can_clear_the_second_stage(repoint_ctx):
    c = repoint_ctx
    profile, change = await _repoint(c, rype=c["old_rype"], minimap2=None)
    assert profile.minimap2_reference_idx is None
    assert (change.previous_minimap2_reference_idx, change.minimap2_reference_idx) == (
        c["minimap2"],
        None,
    )


async def test_history_lists_changes_in_applied_order(repoint_ctx):
    from qiita_control_plane.repositories.host_filter_profile import (
        list_host_filter_profile_changes,
    )

    c = repoint_ctx
    _, first = await _repoint(c, rype=c["new_rype"], minimap2=c["minimap2"], reason="first")
    _, second = await _repoint(c, rype=c["old_rype"], minimap2=c["minimap2"], reason="revert")
    changes = await list_host_filter_profile_changes(c["conn"], c["profile"].idx)
    assert [ch.reason for ch in changes] == ["first", "revert"]
    assert changes == [first, second]


async def test_lock_returns_none_for_an_unknown_profile(repoint_ctx):
    from qiita_control_plane.repositories.host_filter_profile import lock_host_filter_profile

    unknown = await repoint_ctx["conn"].fetchval(
        "SELECT COALESCE(MAX(idx), 0) + 1 FROM qiita.host_filter_profile"
    )
    assert await lock_host_filter_profile(repoint_ctx["conn"], unknown) is None


async def test_a_repoint_waiting_on_the_lock_records_what_the_other_left(postgres_pool):
    """Two repoints of one profile serialize on its row lock. The waiting one reads the
    profile only once the other commits, so its `previous_*` names the build that the
    other set, and the history lists it second. Without the lock it would read the
    profile before the wait and record a revert from the original build."""
    from qiita_control_plane.repositories.host_filter_profile import (
        list_host_filter_profile_changes,
        lock_host_filter_profile,
        repoint_host_filter_profile,
    )
    from qiita_control_plane.testing.db_seeds import (
        delete_derived_reference_graph,
        delete_host_filter_profile,
    )
    from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    original, first, second = [
        await seed_host_reference(
            postgres_pool,
            name=f"hfp-lock-{label}-{secrets.token_hex(4)}",
            created_by_idx=principal_idx,
        )
        for label in ("original", "first", "second")
    ]
    async with postgres_pool.acquire() as conn:
        profile = await insert_host_filter_profile(
            conn,
            host_term_idx=await seed_unclaimed_host_term(conn),
            platform=Platform.ILLUMINA,
            rype_reference_idx=original,
            principal_idx=principal_idx,
        )

    async def repoint(conn, rype, reason):
        current = await lock_host_filter_profile(conn, profile.idx)
        return await repoint_host_filter_profile(
            conn,
            current=current,
            rype_reference_idx=rype,
            minimap2_reference_idx=None,
            reason=reason,
            changed_by_idx=principal_idx,
        )

    async def waiting_repoint():
        async with postgres_pool.acquire() as conn, conn.transaction():
            return await repoint(conn, second, "second")

    waiting = None
    try:
        async with postgres_pool.acquire() as holder:
            held = holder.transaction()
            await held.start()
            try:
                await repoint(holder, first, "first")
                waiting = asyncio.create_task(waiting_repoint())
                await asyncio.wait_for(until_blocked_by(postgres_pool, holder, waiting), 10)
                assert not waiting.done(), "the second repoint must wait for the first"
            except BaseException:
                await cancel_unfinished(waiting)
                await held.rollback()
                raise
            await held.commit()
        _, change = await waiting
        assert (change.previous_rype_reference_idx, change.rype_reference_idx) == (first, second)
        history = await list_host_filter_profile_changes(postgres_pool, profile.idx)
        assert [ch.reason for ch in history] == ["first", "second"]
    finally:
        await cancel_unfinished(waiting)
        await delete_host_filter_profile(postgres_pool, profile.idx)
        await delete_derived_reference_graph(postgres_pool, [original, first, second])

"""Route tests for POST /mask-definition/{idx}/successor: after a host-filter profile is
repointed, mint the mask that a submission through the profile would now mint for an
existing mask's config, without a submission.

The first test pins that a later submission lands on the successor rather than minting
a third mask, by minting through the runner's own per-sample path after the route.
"""

import asyncio
import json
import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import (
    URL_HOST_FILTER_PROFILE_BY_IDX,
    URL_MASK_DEFINITION_STATUS,
    URL_MASK_DEFINITION_SUCCESSOR,
)
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    Platform,
    ReferenceStatus,
)

from qiita_control_plane import runner
from qiita_control_plane.repositories.mask_definition import (
    RESOLVED_QC_KEY,
    fetch_mask_definition_by_idx,
    mint_mask_definition,
)
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    delete_host_filter_profile,
    delete_reference_with_sequences,
    seed_biosample_with_sequenced_prep_sample,
    seed_host_filter_profile,
    seed_legacy_mask_definition,
    seed_ready_host_reference,
    seed_reference_with_sequences,
    seed_sequenced_sample_subtype,
    seed_unclaimed_host_term,
)
from qiita_control_plane.testing.db_teardown import delete_idxs, teardown_entity_graph
from qiita_control_plane.testing.postgres import cancel_unfinished, until_blocked_by

pytestmark = pytest.mark.db

_ACTION_ID = "fastq-to-parquet"
_ACTION_VERSION = "1.3.0"


@pytest_asyncio.fixture
async def ctx(role_keyed_clients, tmp_path):
    """A profile on (S, S), repointed to (D, D), and a sequenced prep_sample to submit
    against. `submit` mints through the runner's per-sample path, as a submission
    does; `created` collects every mask a test makes, for teardown."""
    pool = role_keyed_clients["pool"]
    admin_idx = role_keyed_clients["admin_session"]["principal_idx"]
    suffix = secrets.token_hex(4)
    both = (HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2)
    old = await seed_ready_host_reference(
        pool, name=f"successor-old-{suffix}", created_by_idx=admin_idx, index_types=both
    )
    new = await seed_ready_host_reference(
        pool, name=f"successor-new-{suffix}", created_by_idx=admin_idx, index_types=both
    )
    rype_only = await seed_ready_host_reference(
        pool,
        name=f"successor-rype-only-{suffix}",
        created_by_idx=admin_idx,
        index_types=(HOST_FILTER_INDEX_TYPE_RYPE,),
    )
    unrelated = await seed_ready_host_reference(
        pool, name=f"successor-unrelated-{suffix}", created_by_idx=admin_idx, index_types=both
    )
    # `new` and `rype_only` are cleaned derivations of `old`; `unrelated` is not.
    await pool.executemany(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, 'host_contig_exclusion')",
        [(new, old), (rype_only, old)],
    )
    profile_idx = await seed_host_filter_profile(
        pool,
        host_term_idx=await seed_unclaimed_host_term(pool),
        platform=Platform.ILLUMINA,
        rype_reference_idx=old,
        minimap2_reference_idx=old,
        created_by_idx=admin_idx,
    )
    _, prep_sample_idx = biosample_and_prep = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=admin_idx
    )
    run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
        pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=admin_idx,
        sequenced_pool_item_id=f"item-{suffix}",
    )
    adapter_idx = await seed_reference_with_sequences(
        pool,
        name=f"successor-adapters-{suffix}",
        created_by_idx=admin_idx,
        sequences=["ACGTACGT", "TTTTGGGG"],
    )
    adapter_parquet = tmp_path / "adapters.parquet"
    adapter_parquet.write_bytes(b"adapter-set-bytes")
    created: list[int] = []

    async def submit(rype, minimap2, *, adapters: bool) -> int:
        bound = await runner._mint_read_mask(
            pool,
            action_id=_ACTION_ID,
            action_version=_ACTION_VERSION,
            prep_sample_idx=prep_sample_idx,
            originator_principal_idx=admin_idx,
            instrument_model="NextSeq 550",
            adapter_parquet=adapter_parquet if adapters else None,
            default_adapter_reference_idx=adapter_idx if adapters else None,
            host_rype_reference_idx=rype,
            host_minimap2_reference_idx=minimap2,
            resolved_lima=None,
            resolved_syndna=None,
        )
        created.append(bound["mask_idx"])
        return bound["mask_idx"]

    repointed = await role_keyed_clients["admin"].patch(
        URL_HOST_FILTER_PROFILE_BY_IDX.format(host_filter_profile_idx=profile_idx),
        json={
            "rype_reference_idx": new,
            "minimap2_reference_idx": new,
            "reason": "contaminated contigs removed",
        },
    )
    assert repointed.status_code == 200, repointed.text

    yield {
        **role_keyed_clients,
        "old": old,
        "new": new,
        "rype_only": rype_only,
        "unrelated": unrelated,
        "profile_idx": profile_idx,
        "host_term_idx": await pool.fetchval(
            "SELECT host_term_idx FROM qiita.host_filter_profile WHERE idx = $1", profile_idx
        ),
        "submit": submit,
        "created": created,
    }

    await pool.execute(
        "DELETE FROM qiita.mask_definition WHERE mask_idx = ANY($1::bigint[])", created
    )
    await delete_reference_with_sequences(pool, adapter_idx)
    await teardown_entity_graph(
        pool,
        study_idxs=[],
        biosample_idxs=[biosample_and_prep[0]],
        prep_sample_idxs=[prep_sample_idx],
    )
    await delete_idxs(pool, "sequenced_pool", pool_idx)
    await delete_idxs(pool, "sequencing_run", run_idx)
    await delete_host_filter_profile(pool, profile_idx)
    await delete_derived_reference_graph(pool, [old, new, rype_only, unrelated])


async def _successor(c, mask_idx, client="admin", profile_idx=None, body=None):
    resp = await c[client].post(
        URL_MASK_DEFINITION_SUCCESSOR.format(mask_idx=mask_idx),
        json=body or {"host_filter_profile_idx": profile_idx or c["profile_idx"]},
    )
    if resp.status_code == 201:
        c["created"].append(resp.json()["mask_idx"])
    return resp


@pytest.mark.parametrize("adapters", [False, True], ids=["no-adapters", "adapters"])
async def test_a_later_submission_lands_on_the_successor(ctx, adapters):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=adapters)

    resp = await _successor(ctx, original)
    assert resp.status_code == 201, resp.text
    successor = resp.json()
    assert successor["mask_idx"] != original
    assert successor["status"] == "active"
    assert successor["superseded_by"] is None

    before = (await fetch_mask_definition_by_idx(ctx["pool"], original))["params"]
    before = json.loads(before) if isinstance(before, str) else before
    swapped = {
        **before,
        "host_rype_reference_idx": ctx["new"],
        "host_minimap2_reference_idx": ctx["new"],
    }
    assert successor["params"] == swapped

    assert await ctx["submit"](ctx["new"], ctx["new"], adapters=adapters) == successor["mask_idx"]
    again = await _successor(ctx, original)
    assert again.status_code == 201, again.text
    assert again.json()["mask_idx"] == successor["mask_idx"]


async def test_a_deprecated_mask_is_refused(ctx):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    deprecated = await ctx["admin"].patch(
        URL_MASK_DEFINITION_STATUS.format(mask_idx=original),
        json={"status": "deprecated", "reason": "withdrawn"},
    )
    assert deprecated.status_code == 200, deprecated.text

    resp = await _successor(ctx, original)
    assert resp.status_code == 409, resp.text
    assert "deprecated" in resp.json()["detail"]


async def test_a_mask_on_builds_the_profile_never_named_is_refused(ctx):
    """(S, no second stage) is not a pair the profile was repointed away from: a
    submission through it would never have minted this mask."""
    other = await ctx["submit"](ctx["old"], None, adapters=False)

    resp = await _successor(ctx, other)
    assert resp.status_code == 409, resp.text
    assert "never repointed away" in resp.json()["detail"]


async def test_a_mask_on_builds_another_profile_also_names_is_refused(ctx):
    """A PacBio profile on the same (S, S) could have minted the mask: it records its
    builds, not its platform, so it cannot be given the illumina profile's builds."""
    pool = ctx["pool"]
    other = await seed_host_filter_profile(
        pool,
        host_term_idx=ctx["host_term_idx"],
        platform=Platform.PACBIO_SMRT,
        rype_reference_idx=ctx["old"],
        minimap2_reference_idx=ctx["old"],
        created_by_idx=ctx["admin_session"]["principal_idx"],
    )
    try:
        original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
        resp = await _successor(ctx, original)
        assert resp.status_code == 409, resp.text
        assert f"also named by profile(s) [{other}]" in resp.json()["detail"]
    finally:
        await pool.execute("DELETE FROM qiita.host_filter_profile WHERE idx = $1", other)


async def test_a_successor_waits_out_a_repoint_of_its_profile(ctx):
    """The profile's builds are read under its row lock, which a repoint also takes,
    so a successor cannot be minted on builds that a concurrent repoint replaces."""
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    task = None
    async with ctx["pool"].acquire() as blocker:
        tr = blocker.transaction()
        await tr.start()
        try:
            await blocker.execute(
                "SELECT 1 FROM qiita.host_filter_profile WHERE idx = $1 FOR UPDATE",
                ctx["profile_idx"],
            )
            task = asyncio.create_task(_successor(ctx, original))
            await asyncio.wait_for(until_blocked_by(ctx["pool"], blocker, task), timeout=10)
            assert not task.done(), "the successor did not wait for the profile's row lock"
        finally:
            await tr.rollback()
    try:
        resp = await asyncio.wait_for(task, timeout=10)
        assert resp.status_code == 201, resp.text
    finally:
        await cancel_unfinished(task)


async def test_a_mask_already_on_the_current_builds_is_refused(ctx):
    current = await ctx["submit"](ctx["new"], ctx["new"], adapters=False)

    resp = await _successor(ctx, current)
    assert resp.status_code == 409, resp.text
    assert "already names" in resp.json()["detail"]


async def test_a_mask_minted_under_params_a_submission_no_longer_builds_is_refused(ctx):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    params = (await fetch_mask_definition_by_idx(ctx["pool"], original))["params"]
    params = json.loads(params) if isinstance(params, str) else params
    params[RESOLVED_QC_KEY]["min_length"] += 1
    async with ctx["pool"].acquire() as conn:
        stale = await mint_mask_definition(
            conn,
            filter_workflow=_ACTION_ID,
            filter_version=_ACTION_VERSION,
            params=params,
            principal_idx=ctx["admin_session"]["principal_idx"],
        )
    ctx["created"].append(stale["mask_idx"])

    resp = await _successor(ctx, stale["mask_idx"])
    assert resp.status_code == 409, resp.text
    assert "no longer builds" in resp.json()["detail"]


async def test_a_mask_on_the_legacy_adapter_hash_is_refused(ctx):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=True)
    params = (await fetch_mask_definition_by_idx(ctx["pool"], original))["params"]
    params = json.loads(params) if isinstance(params, str) else params
    params[RESOLVED_QC_KEY]["adapter_set_hash"] = "ab" * 32
    legacy = await seed_legacy_mask_definition(
        ctx["pool"], params=params, created_by_idx=ctx["admin_session"]["principal_idx"]
    )
    ctx["created"].append(legacy)

    resp = await _successor(ctx, legacy)
    assert resp.status_code == 409, resp.text
    assert "legacy adapter hash" in resp.json()["detail"]


async def test_unknown_mask_is_404(ctx):
    resp = await _successor(ctx, 2**62)
    assert resp.status_code == 404, resp.text


async def test_unknown_profile_is_422(ctx):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    resp = await _successor(ctx, original, profile_idx=2**62)
    assert resp.status_code == 422, resp.text


async def test_wet_lab_admin_cannot_mint_a_successor(ctx):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    resp = await _successor(ctx, original, client="wet")
    assert resp.status_code == 403, resp.text


async def test_a_mask_minted_with_explicit_references_takes_explicit_ones(ctx):
    """(S, no second stage) is a submission's explicit `--host-rype-reference` naming S,
    which no profile named. Named explicitly, its successor is the mask that the same
    submission naming D mints."""
    original = await ctx["submit"](ctx["old"], None, adapters=True)
    unattributed = await _successor(ctx, original)
    assert unattributed.status_code == 409, unattributed.text
    assert "name the host references instead" in unattributed.json()["detail"]

    resp = await _successor(
        ctx,
        original,
        body={"host_rype_reference_idx": ctx["new"], "host_minimap2_reference_idx": None},
    )
    assert resp.status_code == 201, resp.text
    successor = resp.json()
    assert successor["params"]["host_rype_reference_idx"] == ctx["new"]
    assert successor["params"]["host_minimap2_reference_idx"] is None
    assert await ctx["submit"](ctx["new"], None, adapters=True) == successor["mask_idx"]


async def test_a_profile_build_that_can_no_longer_filter_is_refused(ctx):
    """The profile's builds were ready at the repoint; a successor checks them again,
    because a submission would."""
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    await ctx["pool"].execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        ctx["new"],
        ReferenceStatus.FAILED,
    )
    resp = await _successor(ctx, original)
    assert resp.status_code == 409, resp.text
    assert f"must be {ReferenceStatus.ACTIVE.value!r}" in resp.json()["detail"]


@pytest.mark.parametrize(
    ("builds", "status", "match"),
    [
        pytest.param(("rype_only", "rype_only"), 409, "no 'minimap2' index", id="no-index"),
        pytest.param(("new", 2**62), 422, "not found", id="unknown-reference"),
    ],
)
async def test_an_explicit_build_that_could_not_filter_is_refused(ctx, builds, status, match):
    original = await ctx["submit"](ctx["old"], None, adapters=False)
    rype, minimap2 = (ctx.get(b, b) if isinstance(b, str) else b for b in builds)
    resp = await _successor(
        ctx,
        original,
        body={"host_rype_reference_idx": rype, "host_minimap2_reference_idx": minimap2},
    )
    assert resp.status_code == status, resp.text
    assert match in resp.json()["detail"]


@pytest.mark.parametrize(
    ("builds", "match"),
    [
        pytest.param(("unrelated", None), "is not derived from", id="unrelated-build"),
        pytest.param(("new", "new"), "must keep the same stages", id="stage-added"),
    ],
)
async def test_explicit_builds_must_be_the_masks_own_or_derived_from_them(ctx, builds, match):
    """The explicit form swaps a build for its cleaned derivation. A reference with no
    such relation, or a second stage the mask did not have, is refused rather than
    minted as a mask no submission would name."""
    original = await ctx["submit"](ctx["old"], None, adapters=False)
    rype, minimap2 = (ctx[b] if b is not None else None for b in builds)
    resp = await _successor(
        ctx,
        original,
        body={"host_rype_reference_idx": rype, "host_minimap2_reference_idx": minimap2},
    )
    assert resp.status_code == 409, resp.text
    assert match in resp.json()["detail"]


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({}, id="neither"),
        pytest.param({"host_rype_reference_idx": 5}, id="second-stage-left-implied"),
        pytest.param(
            {"host_filter_profile_idx": 5, "host_rype_reference_idx": 5}, id="profile-and-reference"
        ),
    ],
)
async def test_a_body_naming_no_single_set_of_builds_is_422(ctx, body):
    original = await ctx["submit"](ctx["old"], ctx["old"], adapters=False)
    resp = await ctx["admin"].post(
        URL_MASK_DEFINITION_SUCCESSOR.format(mask_idx=original), json=body
    )
    assert resp.status_code == 422, resp.text

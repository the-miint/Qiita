"""Route tests for deriving a reference that holds only some of its source's genomes.

POST /reference/{source_idx}/derive-genome-subset creates the derived reference, its
qiita.reference_derivation row and the snapshot of the genomes it keeps in one
transaction (`reference:write`); reference-genome-subset-derive then fills it in. GET
/reference/{idx}/derivation reads where it came from and how many genomes it keeps.
"""

import secrets

import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_REFERENCE_DERIVATION, URL_REFERENCE_DERIVE_GENOME_SUBSET
from qiita_common.models import GENOME_SUBSET, ReferenceStatus

from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    seed_host_reference_with_members,
    seed_reference_with_genomes,
)

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    pool = role_keyed_clients["pool"]
    suffix = secrets.token_hex(4)
    source_idx, features, genomes = await seed_reference_with_genomes(
        pool,
        label=f"subset-src-{suffix}",
        created_by_idx=role_keyed_clients["admin_session"]["principal_idx"],
        genomes={"a": ["a1", "a2", "shared"], "b": ["b1", "shared"], "c": ["c1"], None: ["x"]},
    )
    refs = [source_idx]
    yield {
        **role_keyed_clients,
        "source_idx": source_idx,
        "features": features,
        "genomes": genomes,
        "suffix": suffix,
        "refs": refs,
    }
    await delete_derived_reference_graph(pool, refs[::-1])


def _ids(ctx, *labels):
    return [ctx["genomes"][label][1] for label in labels]


async def _derive(ctx, ids, *, client=None, source_idx=None, version="ani95"):
    resp = await (client or ctx["wet"]).post(
        URL_REFERENCE_DERIVE_GENOME_SUBSET.format(reference_idx=source_idx or ctx["source_idx"]),
        json={
            "name": f"subset-{ctx['suffix']}",
            "version": version,
            "genome_source": "genbank",
            "genome_source_ids": ids,
        },
    )
    if resp.status_code == 201:
        ctx["refs"].append(resp.json()["reference_idx"])
    return resp


async def _references_named(ctx) -> int:
    return await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.reference WHERE name = $1", f"subset-{ctx['suffix']}"
    )


async def test_derive_creates_a_pending_reference_with_its_genome_snapshot(ctx):
    resp = await _derive(ctx, _ids(ctx, "a", "c"))
    assert resp.status_code == 201, resp.text
    body = resp.json()
    derived = body["reference_idx"]
    assert body == {
        "reference_idx": derived,
        "source_reference_idx": ctx["source_idx"],
        "method": GENOME_SUBSET,
        "excluded": [],
        "kept_genome_count": 2,
    }
    pool = ctx["pool"]
    ref = await pool.fetchrow(
        "SELECT status, kind, is_host FROM qiita.reference WHERE reference_idx = $1", derived
    )
    assert (ref["status"], ref["kind"], ref["is_host"]) == (
        ReferenceStatus.PENDING,
        "sequence_reference",
        False,
    )
    kept = await pool.fetch(
        "SELECT genome_idx FROM qiita.reference_derivation_to_genome WHERE reference_idx = $1",
        derived,
    )
    assert {r["genome_idx"] for r in kept} == {ctx["genomes"]["a"][0], ctx["genomes"]["c"][0]}
    # The membership is the workflow's to copy.
    assert not await pool.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.reference_membership WHERE reference_idx = $1)",
        derived,
    )

    read = await ctx["wet"].get(URL_REFERENCE_DERIVATION.format(reference_idx=derived))
    assert read.status_code == 200, read.text
    assert read.json() == body


async def test_unknown_genomes_are_refused_listing_them_and_nothing_is_created(ctx):
    other, _, other_genomes = await seed_reference_with_genomes(
        ctx["pool"],
        label=f"subset-other-{ctx['suffix']}",
        created_by_idx=ctx["admin_session"]["principal_idx"],
        genomes={"z": ["z1"]},
    )
    ctx["refs"].insert(0, other)
    # A genome of another reference is as unknown here as one that does not exist.
    ids = [*_ids(ctx, "a"), other_genomes["z"][1], "G999999999"]
    resp = await _derive(ctx, ids)
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "2 of the 3 named genome(s)" in detail
    assert other_genomes["z"][1] in detail and "G999999999" in detail
    assert await _references_named(ctx) == 0


async def test_a_repeated_genome_is_refused(ctx):
    resp = await _derive(ctx, [*_ids(ctx, "a"), *_ids(ctx, "a")])
    assert resp.status_code == 422, resp.text
    assert await _references_named(ctx) == 0


async def test_a_host_source_is_refused(ctx):
    host_idx, _ = await seed_host_reference_with_members(
        ctx["pool"],
        name=f"subset-host-{ctx['suffix']}",
        created_by_idx=ctx["admin_session"]["principal_idx"],
        accessions=["chr1"],
        status=ReferenceStatus.ACTIVE,
    )
    ctx["refs"].insert(0, host_idx)
    resp = await _derive(ctx, _ids(ctx, "a"), source_idx=host_idx)
    assert resp.status_code == 422, resp.text
    assert "host reference" in resp.json()["detail"]


async def test_a_source_that_is_not_active_is_refused(ctx):
    await ctx["pool"].execute(
        "UPDATE qiita.reference SET status = 'indexing' WHERE reference_idx = $1",
        ctx["source_idx"],
    )
    resp = await _derive(ctx, _ids(ctx, "a"))
    assert resp.status_code == 409, resp.text
    assert "only an active reference" in resp.json()["detail"]


async def test_an_unknown_source_is_404(ctx):
    missing = await ctx["pool"].fetchval(
        "SELECT coalesce(max(reference_idx), 0) + 1 FROM qiita.reference"
    )
    resp = await _derive(ctx, _ids(ctx, "a"), source_idx=missing)
    assert resp.status_code == 404, resp.text


async def test_a_taken_name_is_409(ctx):
    assert (await _derive(ctx, _ids(ctx, "a"))).status_code == 201
    resp = await _derive(ctx, _ids(ctx, "c"))
    assert resp.status_code == 409, resp.text
    assert "already exists" in resp.json()["detail"]


async def test_derive_needs_reference_write(ctx):
    resp = await _derive(ctx, _ids(ctx, "a"), client=ctx["user"])
    assert resp.status_code == 403, resp.text

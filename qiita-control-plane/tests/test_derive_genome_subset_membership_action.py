"""The derive-genome-subset-membership library primitive: copy a genome-subset derived
reference's membership from its source (the members linked to a genome its derivation
snapshotted) and write the roster the reference_subset_derive job reads. And the
genome set the control plane stages for build-sylph-index.
"""

import secrets

import duckdb
import pytest
import pytest_asyncio
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import GenomeSource, ReferenceStatus

from qiita_control_plane.actions.library import (
    DERIVATION_ROSTER_OUTPUT_BASENAME,
    derive_genome_subset_membership,
)
from qiita_control_plane.actions.reference import transition_reference_status
from qiita_control_plane.repositories.reference_derivation import (
    create_genome_subset_derived_reference,
)
from qiita_control_plane.runner._reference import (
    SYLPH_GENOME_BINDING,
    _stage_sylph_build_inputs,
)
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    seed_reference_with_genomes,
)

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(postgres_pool):
    """Source members: a1, a2 (genome a); shared (a and b); b1 (b); c1 (c); x (none).
    Seeded in that order, so feature_idx order interleaves kept and left-out members."""
    suffix = secrets.token_hex(4)
    principal_idx = await postgres_pool.fetchval("SELECT MIN(idx) FROM qiita.principal")
    source_idx, features, genomes = await seed_reference_with_genomes(
        postgres_pool,
        label=f"dgs-src-{suffix}",
        created_by_idx=principal_idx,
        genomes={"a": ["a1", "a2", "shared"], "b": ["b1", "shared"], "c": ["c1"], None: ["x"]},
    )
    refs = [source_idx]

    async def derive(*labels, loading=True):
        async with postgres_pool.acquire() as conn, conn.transaction():
            derived_idx = await create_genome_subset_derived_reference(
                conn,
                source_reference_idx=source_idx,
                name=f"dgs-derived-{suffix}",
                version=f"v{len(refs)}",
                genome_source=GenomeSource.GENBANK,
                genome_source_ids=[genomes[label][1] for label in labels],
                created_by_idx=principal_idx,
            )
        refs.append(derived_idx)
        if loading:
            await transition_reference_status(postgres_pool, derived_idx, ReferenceStatus.LOADING)
        return derived_idx

    yield {
        "pool": postgres_pool,
        "source_idx": source_idx,
        "features": features,
        "genomes": genomes,
        "derive": derive,
    }
    await delete_derived_reference_graph(postgres_pool, refs[::-1])


async def _membership(pool, reference_idx) -> dict[int, str]:
    rows = await pool.fetch(
        "SELECT feature_idx, accession FROM qiita.reference_membership WHERE reference_idx = $1",
        reference_idx,
    )
    return {r["feature_idx"]: r["accession"] for r in rows}


def _roster(path) -> dict[int, bool]:
    return dict(duckdb.sql(f"SELECT feature_idx, excluded FROM read_parquet('{path}')").fetchall())


async def test_copies_the_members_of_the_kept_genomes(ctx, tmp_path):
    derived = await ctx["derive"]("a", "c")
    f = ctx["features"]
    roster = await derive_genome_subset_membership(
        ctx["pool"], derived, ctx["source_idx"], tmp_path
    )
    # `shared` is kept with genome a, though genome b also holds it.
    assert await _membership(ctx["pool"], derived) == {
        f["a1"]: "a1",
        f["a2"]: "a2",
        f["shared"]: "shared",
        f["c1"]: "c1",
    }
    assert roster == tmp_path / DERIVATION_ROSTER_OUTPUT_BASENAME
    assert _roster(roster) == {
        f["a1"]: False,
        f["a2"]: False,
        f["shared"]: False,
        f["b1"]: True,
        f["c1"]: False,
        f["x"]: True,
    }


async def test_a_replay_writes_what_the_first_run_wrote(ctx, tmp_path):
    derived = await ctx["derive"]("b")
    await derive_genome_subset_membership(ctx["pool"], derived, ctx["source_idx"], tmp_path / "1")
    first = await _membership(ctx["pool"], derived)
    await derive_genome_subset_membership(ctx["pool"], derived, ctx["source_idx"], tmp_path / "2")
    assert await _membership(ctx["pool"], derived) == first
    assert set(first) == {ctx["features"]["b1"], ctx["features"]["shared"]}


async def test_refuses_a_derived_reference_that_is_not_loading(ctx, tmp_path):
    derived = await ctx["derive"]("a", loading=False)
    with pytest.raises(RuntimeError, match="its membership is copied in 'loading'"):
        await derive_genome_subset_membership(ctx["pool"], derived, ctx["source_idx"], tmp_path)
    assert await _membership(ctx["pool"], derived) == {}


async def test_refuses_another_source(ctx, tmp_path):
    derived = await ctx["derive"]("a")
    with pytest.raises(RuntimeError, match=f"is derived from reference {ctx['source_idx']}"):
        await derive_genome_subset_membership(ctx["pool"], derived, derived, tmp_path)


async def test_refuses_a_subset_that_keeps_every_member(ctx, tmp_path):
    """The derive refuses genomes that hold every member; the copy refuses it again when
    the source changed since: here its genome-less member went after the derive."""
    pool, f = ctx["pool"], ctx["features"]
    derived = await ctx["derive"]("a", "b", "c")
    await pool.execute(
        "DELETE FROM qiita.reference_membership WHERE reference_idx = $1 AND feature_idx = $2",
        ctx["source_idx"],
        f["x"],
    )
    with pytest.raises(RuntimeError, match="keeps every member of the source"):
        await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path)
    assert await _membership(pool, derived) == {}


async def test_refuses_a_subset_that_keeps_no_member(ctx, tmp_path):
    pool, f, g = ctx["pool"], ctx["features"], ctx["genomes"]
    derived = await ctx["derive"]("c")
    # Genome c's only link goes after the snapshot is taken.
    await pool.execute(
        "DELETE FROM qiita.feature_genome WHERE feature_idx = $1 AND genome_idx = $2",
        f["c1"],
        g["c"][0],
    )
    with pytest.raises(RuntimeError, match="keeps none of the source's members"):
        await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path)
    assert await _membership(pool, derived) == {}


async def test_a_replay_after_a_kept_link_is_removed_is_refused(ctx, tmp_path):
    pool, f, g = ctx["pool"], ctx["features"], ctx["genomes"]
    derived = await ctx["derive"]("b")
    await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path / "1")
    await pool.execute(
        "DELETE FROM qiita.feature_genome WHERE feature_idx = $1 AND genome_idx = $2",
        f["b1"],
        g["b"][0],
    )
    # The first run's b1 is no longer a member the subset keeps.
    with pytest.raises(RuntimeError, match=r"0 expected row\(s\) missing, 1 unexpected"):
        await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path / "2")


async def test_a_member_held_under_another_accession_is_missing_and_unexpected(ctx, tmp_path):
    """A row already in the derived membership under the kept feature but another
    accession is not overwritten (`ON CONFLICT DO NOTHING`): the source's row is missing
    and the held one unexpected, and the check counts both."""
    pool, f = ctx["pool"], ctx["features"]
    derived = await ctx["derive"]("a")
    await pool.execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
        " VALUES ($1, $2, 'renamed')",
        derived,
        f["a1"],
    )
    with pytest.raises(RuntimeError, match=r"1 expected row\(s\) missing, 1 unexpected"):
        await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path)


def _staged_genomes(path) -> list[int]:
    return [g for (g,) in duckdb.sql(f"SELECT genome_idx FROM read_parquet('{path}')").fetchall()]


async def test_the_sylph_build_stages_a_subsets_genomes_and_none_for_its_source(ctx, tmp_path):
    pool = ctx["pool"]
    derived = await ctx["derive"]("a", "c")
    await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path / "copy")
    await pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        derived,
        ReferenceStatus.ACTIVE,
    )
    subset = await _stage_sylph_build_inputs(pool, derived, tmp_path / "subset")
    assert sorted(_staged_genomes(subset[SYLPH_GENOME_BINDING])) == sorted(
        [ctx["genomes"]["a"][0], ctx["genomes"]["c"][0]]
    )
    whole = await _stage_sylph_build_inputs(pool, ctx["source_idx"], tmp_path / "source")
    assert _staged_genomes(whole[SYLPH_GENOME_BINDING]) == []


async def test_the_sylph_build_refuses_a_kept_genome_linked_since_to_a_feature_outside(
    ctx, tmp_path
):
    pool, f, g = ctx["pool"], ctx["features"], ctx["genomes"]
    derived = await ctx["derive"]("a")
    await derive_genome_subset_membership(pool, derived, ctx["source_idx"], tmp_path / "copy")
    await pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        derived,
        ReferenceStatus.ACTIVE,
    )
    # b1 is a member of the source, not of the subset.
    await pool.execute(
        "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
        f["b1"],
        g["a"][0],
    )
    try:
        with pytest.raises(BackendFailure, match="1 of its genomes are linked to a feature") as ei:
            await _stage_sylph_build_inputs(pool, derived, tmp_path / "subset")
        assert ei.value.kind == FailureKind.BAD_INPUT
    finally:
        await pool.execute(
            "DELETE FROM qiita.feature_genome WHERE feature_idx = $1 AND genome_idx = $2",
            f["b1"],
            g["a"][0],
        )

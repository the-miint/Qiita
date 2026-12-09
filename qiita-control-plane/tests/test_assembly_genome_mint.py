"""DB-bound tests for the assembly genome mint and its backfill.

Two things are under test. First, that `write_assembly_membership` mints one
qiita.genome per assembled SUBJECT — per refined bin, per LCG contig, per unbinned
contig — and stamps it onto `assembly_membership.genome_idx`.

Second, that it does so without touching the reference graph. An assembled contig
whose bytes match a reference sequence resolves to the SAME content-addressed
feature_idx, so the two graphs meet at that feature. Writing the assembly edge into
`qiita.feature_genome` would put sample-derived genomes inside every reference map
sharing a contig and inside the reach of the GLOBAL `qiita.reference_exclusion`
blocklist, which expands a blocked genome to all its features through that junction.
`test_a_shared_contig_never_reaches_the_reference_graph` is what pins the two apart;
it fails the moment the edge moves back.
"""

import secrets

import asyncpg
import duckdb
import pytest
from qiita_common.assembly_constants import KIND_LCG, KIND_MAG, KIND_UNBINNED
from qiita_common.models import GenomeSource
from qiita_common.models.ena import EnaStatus
from qiita_common.placement_constants import MEMBERSHIP_FINGERPRINT_SQL

from qiita_control_plane.actions import library as lib
from qiita_control_plane.actions.sequenced_pool import (
    SequencedPoolDeleteBlocked,
    assert_sequenced_pool_deletable,
)
from qiita_control_plane.backfill.assembly_genome import (
    BackfillPlan,
    SkippedRun,
    apply_backfill,
    plan_backfill,
)
from qiita_control_plane.repositories.assembly import (
    assembly_genome_source_id,
    count_assembly_genome_map,
    count_assembly_membership_without_genome,
    fetch_assembly_genome_map,
)
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.repositories.reference_exclusion import (
    RESOLVE_EXCLUDED_FEATURES_SQL,
)
from qiita_control_plane.testing.db_seeds import (
    canonical_sequence_hashes,
    seed_biosample_with_sequenced_prep_sample,
    seed_feature_genome,
    seed_genome,
    seed_reference_with_sequences,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db

# Four distinct sequences, none the reverse complement of another, so the canonical
# strand-folding hash gives four features rather than collapsing a pair (which
# `test_write_assembly_membership` covers deliberately and this one must not hit).
# `_SHARED` is the one the reference also carries.
#
# They are also distinct from `test_write_assembly_membership`'s contigs under the
# canonical hash, which is case-INSENSITIVE and strand-folding: these modules share
# a worker database, and a sequence colliding across them makes one module's
# teardown delete the other's feature mid-run. Verified with
# `canonical_sequence_hashes`, not by eye.
_SHARED = "GATTACAGGCCTAAGTCCGATTGC"
_MAG2 = "CCTAGGTTACGGATCCATTAAGCG"
_LCG = "TTACGGCATTCCGGAATTACGGCA"
_UNB = "CCAATTGGCCATTACGGTTAGCAT"

# (read_id, kind, bin_id, sequence). A MAG bin groups two contigs under one
# bin_id; LCG and UNBINNED carry the contig id as bin_id, which is what makes each
# of them its own subject.
#
# `c5` REPEATS `c1`'s bytes inside `c1`'s own bin, which is the case
# `ASSEMBLY_MEMBERSHIP_JOIN_SQL`'s GROUP BY exists for: `assembly_hash` composes
# read_id as kind:bin_id:sequence_index, so duplicated bytes in one bin arrive as
# two read_ids resolving to one feature_idx. Without that grouping the write hands
# Postgres the same conflict target twice and `ON CONFLICT DO UPDATE` raises
# `cardinality_violation` — so this row is what makes the suite fail if it is
# dropped. It changes no count below: the pair collapses back to one row.
_CONTIGS = [
    ("c1", KIND_MAG, "bin.1", _SHARED),
    ("c2", KIND_MAG, "bin.1", _MAG2),
    ("c3", KIND_LCG, "c3", _LCG),
    ("c4", KIND_UNBINNED, "c4", _UNB),
    ("c5", KIND_MAG, "bin.1", _SHARED),
]


def _write(path, schema, rows):
    with duckdb.connect(":memory:") as c:
        c.execute(f"CREATE TEMP TABLE t ({schema})")
        c.executemany(f"INSERT INTO t VALUES ({', '.join('?' for _ in rows[0])})", rows)
        c.execute(f"COPY t TO '{path}' (FORMAT PARQUET)")


def _contig_hashes():
    """One canonical hash per `_CONTIGS` entry, positionally aligned.

    ONE CALL PER SEQUENCE, deliberately. `canonical_sequence_hashes` runs a
    `SELECT DISTINCT` with no ORDER BY, so a batch call returns the hashes in an
    arbitrary order — zipping that against `_CONTIGS` silently pairs each contig
    with someone else's feature, and every assertion downstream still passes.
    """
    return [canonical_sequence_hashes([seq])[0] for *_, seq in _CONTIGS]


async def _stage_assembly(pool, tmp_path, feature_idxs):
    """Write the three Parquets `write_assembly_membership` joins, for `_CONTIGS`
    against already-minted features, plus the genomes_dir it reads the per-contig
    attribute sidecar from. Returns the four paths in call order.

    The genomes_dir is left EMPTY: these tests are about the genome mint, and an
    absent sidecar is the state every run assembled before it existed is in, so
    they exercise that path while `test_write_assembly_membership.py` covers the
    attributes themselves."""
    hashes = _contig_hashes()
    bin_map, manifest, feature_map = (
        tmp_path / "bin_map.parquet",
        tmp_path / "manifest.parquet",
        tmp_path / "feature_map.parquet",
    )
    _write(
        bin_map,
        "read_id VARCHAR, kind VARCHAR, bin_id VARCHAR, contig_id VARCHAR",
        [(rid, kind, bid, f"ctg_{rid}") for rid, kind, bid, _ in _CONTIGS],
    )
    _write(
        manifest,
        "read_id VARCHAR, sequence_hash UUID, sequence_length_bp BIGINT",
        [(rid, str(h), len(seq)) for (rid, _, _, seq), h in zip(_CONTIGS, hashes, strict=True)],
    )
    # Keyed by HASH, deduplicated: production's feature_map is one row per
    # sequence_hash, and emitting a repeated hash twice would fan the join across
    # both copies rather than exercising the in-bin duplicate.
    by_hash = dict(zip(hashes, feature_idxs, strict=True))
    _write(
        feature_map,
        "sequence_hash UUID, feature_idx BIGINT",
        [(str(h), f) for h, f in by_hash.items()],
    )
    genomes_dir = tmp_path / "genomes"
    genomes_dir.mkdir(exist_ok=True)
    return bin_map, manifest, feature_map, genomes_dir


async def _setup(postgres_pool, tmp_path, *, label):
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix=label, suffix=suffix)
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )
    version = f"v-{label}-{suffix}"
    async with postgres_pool.acquire() as conn:
        row = await mint_processing(
            conn,
            workflow="long-read-assembly",
            version=version,
            params={"workflow": "long-read-assembly", "version": version},
        )
    processing_idx = row["processing_idx"]
    # The reference carries `_SHARED` only. Seeding it FIRST mints that feature,
    # so the assembly below resolves to the same feature_idx — the collision this
    # module exists to keep out of the reference graph.
    reference_idx = await seed_reference_with_sequences(
        postgres_pool,
        name=f"{label}-ref-{suffix}",
        created_by_idx=principal_idx,
        sequences=[_SHARED],
    )
    hashes = _contig_hashes()
    await postgres_pool.execute(
        "INSERT INTO qiita.feature (sequence_hash) SELECT unnest($1::uuid[])"
        " ON CONFLICT (sequence_hash) DO NOTHING",
        hashes,
    )
    # Positionally aligned with `_CONTIGS`, so a repeated sequence repeats its
    # feature_idx here — `feats[0]` is `_SHARED`'s, which the reference also holds.
    feature_idxs = [
        await postgres_pool.fetchval(
            "SELECT feature_idx FROM qiita.feature WHERE sequence_hash = $1", h
        )
        for h in hashes
    ]
    paths = await _stage_assembly(postgres_pool, tmp_path, feature_idxs)
    return (
        principal_idx,
        biosample_idx,
        prep_sample_idx,
        processing_idx,
        reference_idx,
        feature_idxs,
        paths,
    )


async def _teardown(
    pool, *, owner_idx, biosample_idx, prep_sample_idx, reference_idx, feature_idxs
):
    """The order matters: qiita.genome cannot go while a feature_genome row
    points at it (bare FK) or an assembly_membership row does (likewise). Robust
    to a test that failed part-way, which is when it runs, and to a test that
    deleted the prep_sample itself as its subject: the biosample and owner come
    from `_setup`, not from the prep_sample row."""
    await pool.execute(
        "DELETE FROM qiita.assembly_membership WHERE prep_sample_idx = $1", prep_sample_idx
    )
    await pool.execute(
        "DELETE FROM qiita.reference_exclusion x USING qiita.genome g"
        " WHERE x.genome_idx = g.genome_idx AND g.prep_sample_idx = $1",
        prep_sample_idx,
    )
    await pool.execute(
        "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])", feature_idxs
    )
    await pool.execute(
        "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
    )
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)

    # The genome goes with the sweep, which reaches it through this prep_sample.
    await teardown_entity_graph(
        pool,
        study_idxs=[],
        biosample_idxs=[biosample_idx],
        prep_sample_idxs=[prep_sample_idx],
    )
    await delete_principal(pool, [owner_idx])


async def _subjects(pool, prep_sample_idx):
    """`(kind, bin_id) -> (genome_idx, contig_count)` as actually stamped."""
    rows = await pool.fetch(
        "SELECT kind, bin_id, genome_idx, count(*) AS n"
        "  FROM qiita.assembly_membership WHERE prep_sample_idx = $1"
        " GROUP BY kind, bin_id, genome_idx ORDER BY kind, bin_id",
        prep_sample_idx,
    )
    return {(r["kind"], r["bin_id"]): (r["genome_idx"], r["n"]) for r in rows}


async def test_mint_writes_one_genome_per_subject(postgres_pool, tmp_path):
    """One genome per (prep_sample, processing, kind, bin_id): the MAG's two
    contigs share one, the LCG and the unbinned contig each get their own."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-subjects"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)

        subjects = await _subjects(postgres_pool, prep)
        assert set(subjects) == {(KIND_MAG, "bin.1"), (KIND_LCG, "c3"), (KIND_UNBINNED, "c4")}
        assert subjects[(KIND_MAG, "bin.1")][1] == 2, "a bin groups its contigs under one genome"
        assert subjects[(KIND_LCG, "c3")][1] == 1
        assert subjects[(KIND_UNBINNED, "c4")][1] == 1

        genome_idxs = [g for g, _ in subjects.values()]
        assert None not in genome_idxs, "every row carries a genome"
        assert len(set(genome_idxs)) == 3, "the three subjects are three distinct genomes"

        # Provenance: qiita-origin, pointing at the sample, keyed on the shared
        # derivation rather than on whatever this test would compute by hand.
        for (kind, bin_id), (genome_idx, _) in subjects.items():
            row = await postgres_pool.fetchrow(
                "SELECT source, source_id, prep_sample_idx FROM qiita.genome WHERE genome_idx = $1",
                genome_idx,
            )
            assert row["source"] == GenomeSource.QIITA.value
            assert row["prep_sample_idx"] == prep
            assert row["source_id"] == assembly_genome_source_id(
                prep_sample_idx=prep, processing_idx=proc, kind=kind, bin_id=bin_id
            )
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_a_rerun_restamps_rather_than_leaving_a_null(postgres_pool, tmp_path):
    """The replay case, and why the insert DO UPDATEs.

    A row written before the mint existed — or by a backfill — conflicts on the
    natural PK. Under DO NOTHING it would keep its NULL genome_idx, which a
    genome-level roll-up over these contigs would have to drop rather than report.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-rerun"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        first = await _subjects(postgres_pool, prep)

        # Simulate a row that predates the mint.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL WHERE prep_sample_idx = $1",
            prep,
        )
        assert all(g is None for g, _ in (await _subjects(postgres_pool, prep)).values()), (
            "precondition"
        )

        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        assert await _subjects(postgres_pool, prep) == first, "re-stamped to the same genomes"

        # And no second set of genomes: the upsert re-resolves (source, source_id).
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.genome WHERE prep_sample_idx = $1", prep
            )
            == 3
        )
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_a_shared_contig_never_reaches_the_reference_graph(postgres_pool, tmp_path):
    """Three parts, and together they are why the edge is a column.

    `_SHARED` is a member of the reference AND an assembled contig, on one
    content-addressed feature_idx. The assembly mint must leave every
    reference-side reader of that feature exactly as it found it.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-shared"
    )
    shared_feature = feats[0]
    # The whole test rests on this: `_SHARED` is one content-addressed feature that
    # the reference and the assembly BOTH claim. If the seeds ever stopped colliding
    # here, every assertion below would pass while testing nothing.
    assert (
        await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.reference_membership"
            " WHERE reference_idx = $1 AND feature_idx = $2",
            ref,
            shared_feature,
        )
        == 1
    ), "fixture no longer shares a feature between the reference and the assembly"
    # Give the reference's shared feature a genome of its own, so the reference
    # genome map is non-empty and a change to it would show.
    ref_genome_idx, _ = await seed_genome(postgres_pool)
    await seed_feature_genome(postgres_pool, feature_idx=shared_feature, genome_idx=ref_genome_idx)
    try:
        before = await postgres_pool.fetch(
            "SELECT rm.feature_idx, fg.genome_idx FROM qiita.reference_membership rm"
            " JOIN qiita.feature_genome fg USING (feature_idx)"
            " WHERE rm.reference_idx = $1 ORDER BY 1, 2",
            ref,
        )

        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)

        # 1. No feature_genome row for any assembled contig — the assembly edge
        #    lives on assembly_membership.genome_idx and nowhere else.
        qiita_edges = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.feature_genome fg"
            " JOIN qiita.genome g USING (genome_idx)"
            " WHERE g.prep_sample_idx = $1",
            prep,
        )
        assert qiita_edges == 0

        # 2. The reference's genome map is byte-identical.
        after = await postgres_pool.fetch(
            "SELECT rm.feature_idx, fg.genome_idx FROM qiita.reference_membership rm"
            " JOIN qiita.feature_genome fg USING (feature_idx)"
            " WHERE rm.reference_idx = $1 ORDER BY 1, 2",
            ref,
        )
        assert [tuple(r) for r in after] == [tuple(r) for r in before]

        # 3. Blocking the assembly's genome must not exclude the reference's
        #    feature. This is the consequence that decided the design: the blocklist
        #    resolves through feature_genome, globally and unscoped by reference.
        mag_genome = (await _subjects(postgres_pool, prep))[(KIND_MAG, "bin.1")][0]
        await postgres_pool.execute(
            "INSERT INTO qiita.reference_exclusion (genome_idx, reason, excluded_by_idx)"
            " VALUES ($1, 'test', $2)",
            mag_genome,
            principal_idx,
        )
        excluded = {
            r["feature_idx"] for r in await postgres_pool.fetch(RESOLVE_EXCLUDED_FEATURES_SQL)
        }
        assert shared_feature not in excluded
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.genome WHERE genome_idx = $1", ref_genome_idx
        )


async def test_backfill_stamps_unminted_rows_and_then_reports_nothing(postgres_pool, tmp_path):
    """The backfill converges on the same genomes the inline mint produces, and a
    second run is a no-op — the empty plan being the completeness signal a
    feature-table build reads."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-backfill"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        inline = await _subjects(postgres_pool, prep)

        # Return the rows to their pre-mint state, genomes and all.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL WHERE prep_sample_idx = $1",
            prep,
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE prep_sample_idx = $1", prep)

        plan = await plan_backfill(postgres_pool)
        mine = [s for s in plan.subjects if s.prep_sample_idx == prep]
        assert len(mine) == 3, "one subject per (kind, bin_id), not one per contig"
        assert sum(s.contig_count for s in mine) == 4

        mine_plan = BackfillPlan(subjects=mine, already_stamped_rows=plan.already_stamped_rows)
        stamped = await apply_backfill(postgres_pool, mine_plan)
        assert stamped == 4

        # Same subjects, same grouping. genome_idx values differ from `inline`
        # (those rows were deleted), so compare the shape rather than the ids.
        backfilled = await _subjects(postgres_pool, prep)
        assert set(backfilled) == set(inline)
        assert {k: n for k, (_, n) in backfilled.items()} == {k: n for k, (_, n) in inline.items()}
        assert None not in [g for g, _ in backfilled.values()]

        again = await plan_backfill(postgres_pool)
        assert [s for s in again.subjects if s.prep_sample_idx == prep] == []
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_flagged_sequenced_sample_excluded_from_backfill_plan(postgres_pool, tmp_path):
    """A prep_sample whose sequenced_sample is ENA-flagged is left out of the
    backfill plan's subjects, and only its rows without a genome_idx are counted as
    skipped; an unflagged prep_sample in the same plan is planned, not skipped."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-flagged"
    )
    run_idx = pool_idx = None
    other = None
    try:
        (
            other_owner,
            other_bs,
            other,
            other_proc,
            other_ref,
            other_feats,
            other_paths,
        ) = await _setup(postgres_pool, tmp_path, label="agm-unflagged")
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        # Every row but one loses its genome_idx, so the skipped count must leave the
        # stamped row out.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL WHERE prep_sample_idx = $1"
            " AND feature_idx <> (SELECT min(feature_idx) FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1)",
            prep,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.genome g WHERE g.prep_sample_idx = $1 AND NOT EXISTS"
            " (SELECT 1 FROM qiita.assembly_membership am WHERE am.genome_idx = g.genome_idx)",
            prep,
        )
        await lib.write_assembly_membership(postgres_pool, other, other_proc, *other_paths)
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL WHERE prep_sample_idx = $1",
            other,
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE prep_sample_idx = $1", other)

        run_idx, pool_idx, _ss_idx = await seed_sequenced_sample_subtype(
            postgres_pool,
            prep_sample_idx=prep,
            owner_idx=principal_idx,
            sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
        )
        await postgres_pool.execute(
            "UPDATE qiita.sequenced_sample SET ena_status = $2,"
            " ena_availability_checked_at = now() WHERE prep_sample_idx = $1",
            prep,
            EnaStatus.SUPPRESSED,
        )

        plan = await plan_backfill(postgres_pool)
        assert [s for s in plan.subjects if s.prep_sample_idx == prep] == []
        unstamped = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND genome_idx IS NULL",
            prep,
        )
        stamped = await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND genome_idx IS NOT NULL",
            prep,
        )
        assert stamped == 1
        assert [s for s in plan.skipped_flagged if s.prep_sample_idx == prep] == [
            SkippedRun(prep, proc, unstamped)
        ]
        assert [s for s in plan.subjects if s.prep_sample_idx == other] != []
        assert [s for s in plan.skipped_flagged if s.prep_sample_idx == other] == []
    finally:
        if pool_idx is not None:
            await postgres_pool.execute(
                "DELETE FROM qiita.sequenced_sample WHERE prep_sample_idx = $1", prep
            )
            await postgres_pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
            await postgres_pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )
        if other is not None:
            await _teardown(
                postgres_pool,
                owner_idx=other_owner,
                biosample_idx=other_bs,
                prep_sample_idx=other,
                reference_idx=other_ref,
                feature_idxs=other_feats,
            )


async def test_the_pool_delete_order_is_what_unblocks_a_prep_sample(postgres_pool, tmp_path):
    """The cascade contract, as the schema enforces it.

    `genome.prep_sample_idx` RESTRICTs, so an assembled prep_sample cannot be
    deleted while its genomes exist; and `assembly_membership.genome_idx` is a bare
    FK (NO ACTION), so those genomes cannot be deleted while rows point at them.
    Detach, delete genomes, delete prep_sample — in that order, or not at all.
    """

    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-cascade"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)

        # Skipping the detach: the genome delete is refused.
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await postgres_pool.execute("DELETE FROM qiita.genome WHERE prep_sample_idx = $1", prep)

        # Detaching but not deleting the genomes: the prep_sample delete is refused.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL WHERE prep_sample_idx = $1",
            prep,
        )
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            await postgres_pool.execute("DELETE FROM qiita.prep_sample WHERE idx = $1", prep)

        # Both, in order: the prep_sample goes, and its rows CASCADE with it.
        await postgres_pool.execute(
            "DELETE FROM qiita.genome g WHERE g.prep_sample_idx = $1"
            " AND NOT EXISTS (SELECT 1 FROM qiita.feature_genome fg"
            "                  WHERE fg.genome_idx = g.genome_idx)",
            prep,
        )
        await postgres_pool.execute("DELETE FROM qiita.prep_sample WHERE idx = $1", prep)
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.assembly_membership WHERE prep_sample_idx = $1", prep
            )
            == 0
        )
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_a_reference_claimed_genome_blocks_the_pool_delete_before_it_purges(
    postgres_pool, tmp_path
):
    """The gate `assert_sequenced_pool_deletable` grew, and why it is a gate.

    The cascade's genome delete deliberately skips a genome a reference claims
    through `feature_genome` — dropping the reference's claim is not its call. That
    skip leaves `genome.prep_sample_idx`'s RESTRICT to abort the prep_sample delete,
    and the route purges the pool's DuckLake rows BEFORE the Postgres transaction,
    which a rollback does not restore. So the refusal has to happen up front, and
    `force` must not override it: force cannot make the genome deletable.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-gate"
    )
    shared_feature = feats[0]
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        mag_genome = (await _subjects(postgres_pool, prep))[(KIND_MAG, "bin.1")][0]

        # A reference load claims the assembly's genome: the same row is now spoken
        # for from both sides.
        await seed_feature_genome(postgres_pool, feature_idx=shared_feature, genome_idx=mag_genome)

        # run -> pool -> sequenced_sample, which is the scope
        # `assert_sequenced_pool_deletable` resolves its prep_samples from.
        _run_idx, pool_idx, _ss_idx = await seed_sequenced_sample_subtype(
            postgres_pool,
            prep_sample_idx=prep,
            owner_idx=principal_idx,
            sequenced_pool_item_id="1",
        )

        for force in (False, True):
            with pytest.raises(SequencedPoolDeleteBlocked) as excinfo:
                await assert_sequenced_pool_deletable(postgres_pool, pool_idx, force=force)
            assert excinfo.value.promoted_genomes == 1
            assert "claimed by a reference" in str(excinfo.value)

        # Detach the reference's claim and the same pool becomes deletable.
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE genome_idx = $1", mag_genome
        )
        assert await assert_sequenced_pool_deletable(postgres_pool, pool_idx, force=False) == [prep]
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.sequenced_sample WHERE prep_sample_idx = $1", prep
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.sequenced_pool WHERE sequencing_run_idx IN"
            " (SELECT idx FROM qiita.sequencing_run WHERE created_by_idx = $1)",
            principal_idx,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.sequencing_run WHERE created_by_idx = $1", principal_idx
        )
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_the_genome_map_admits_mag_and_lcg_but_not_unbinned(postgres_pool, tmp_path):
    """The de novo genome map skips the residue, in both of its drivers.

    UNBINNED is minted a genome like any other subject — that is what the mint test
    above pins — so it would otherwise flow into every de novo feature table. It is
    excluded because an unbinned contig is what no refined bin claimed, and its
    bin_id is the contig id, so each one becomes a genome of a single fragment.

    Asserted through both readers, because they share one SQL fragment and the
    reason it is shared is that they must not disagree: the REST map a client reads
    and the cohort Parquet the compute job reads. A filter applied to one only would
    make the two describe different tables.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-mapkinds"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        subjects = await _subjects(postgres_pool, prep)
        unbinned_genome = subjects[(KIND_UNBINNED, "c4")][0]
        admitted = {subjects[(KIND_MAG, "bin.1")][0], subjects[(KIND_LCG, "c3")][0]}

        rest = await fetch_assembly_genome_map(
            postgres_pool, prep_sample_idx=prep, processing_idx=proc, limit=100
        )
        assert {r["genome_idx"] for r in rest} == admitted
        assert unbinned_genome not in {r["genome_idx"] for r in rest}
        assert await count_assembly_genome_map(
            postgres_pool, prep_sample_idx=prep, processing_idx=proc
        ) == len(rest)

        out = tmp_path / "denovo_genome_map.parquet"
        await lib.export_assembly_member_genome(
            postgres_pool, prep_sample_idx=[prep], processing_idx=proc, out_path=out
        )
        with duckdb.connect(":memory:") as con:
            exported = {
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT genome_idx FROM read_parquet('{out}')"
                ).fetchall()
            }
        assert exported == admitted
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_an_unminted_unbinned_row_does_not_refuse_the_cohort(postgres_pool, tmp_path):
    """The completeness counter tracks the map's kinds, not every membership row.

    A caller staging the de novo map refuses on a non-empty count, because a NULL
    genome_idx silently shortens a genome's length denominator. That reasoning only
    reaches rows the map reads — so a NULL on an UNBINNED row, which the map skips
    anyway, must not refuse a cohort whose MAG and LCG rows are all minted.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-mapcount"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        assert (
            await count_assembly_membership_without_genome(
                postgres_pool, prep_sample_idx=[prep], processing_idx=proc
            )
            == {}
        )

        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL"
            " WHERE prep_sample_idx = $1 AND kind = $2",
            prep,
            KIND_UNBINNED,
        )
        assert (
            await count_assembly_membership_without_genome(
                postgres_pool, prep_sample_idx=[prep], processing_idx=proc
            )
            == {}
        ), "an unminted UNBINNED row refused a cohort the map never reads it for"

        # The control: the same NULL on a kind the map DOES read is still reported,
        # so the check above is a scoped filter and not a disabled guard.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL"
            " WHERE prep_sample_idx = $1 AND kind = $2",
            prep,
            KIND_LCG,
        )
        assert await count_assembly_membership_without_genome(
            postgres_pool, prep_sample_idx=[prep], processing_idx=proc
        ) == {prep: 1}
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_a_kind_nobody_listed_does_not_reach_the_map(postgres_pool, tmp_path):
    """The filter is an allowlist, so an unanticipated kind stays out.

    `qiita_common.assembly_constants` states the kind set is meant to extend without
    a migration — a 'plasmid'/'small_circular' kind is named there as intended — and
    `kind` is plain TEXT with no CHECK, so a new producer can write one before anyone
    revisits this query. Under `kind <> 'UNBINNED'` such a row would land in every de
    novo feature table by default; this is the case that tells the two spellings
    apart, since asserting MAG in and UNBINNED out passes under either.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-newkind"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET kind = 'plasmid'"
            " WHERE prep_sample_idx = $1 AND kind = $2",
            prep,
            KIND_UNBINNED,
        )
        rows = await fetch_assembly_genome_map(
            postgres_pool, prep_sample_idx=prep, processing_idx=proc, limit=100
        )
        subjects = await _subjects(postgres_pool, prep)
        assert ("plasmid", "c4") in subjects, "the fixture no longer carries a novel kind"
        novel_genome = subjects[("plasmid", "c4")][0]
        # Non-NULL first: `None not in {...}` would pass this vacuously if the mint
        # ever stopped stamping the residue, which is the case that makes the
        # exclusion below meaningful.
        assert novel_genome is not None
        assert novel_genome not in {r["genome_idx"] for r in rows}
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_one_genome_per_subject_is_enforced_by_the_database(postgres_pool, tmp_path):
    """The subject -> genome invariant is a constraint, not a convention.

    `write_assembly_membership` upserts on a hash of the subject tuple, so it cannot
    produce a violation itself; what the constraint covers is every OTHER writer —
    the backfill, a future one, and a hand-run UPDATE on the deploy host. A violation
    does not surface as a duplicate row, it surfaces as a join to per-subject data
    (CheckM scores, first) fanning out to two rows for one genome with nothing saying
    so, which is why it is worth refusing at the write rather than de-duplicating at
    every read.
    """
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-exclude"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        subjects = await _subjects(postgres_pool, prep)
        # The MAG is the subject with more than one contig, so it is the one whose
        # rows can disagree — a single-contig subject cannot violate this.
        mag_genome, n_contigs = subjects[(KIND_MAG, "bin.1")]
        assert n_contigs > 1, "this test needs a multi-contig subject to be meaningful"
        other_genome = next(g for (k, _b), (g, _n) in subjects.items() if k != KIND_MAG)

        with pytest.raises(asyncpg.ExclusionViolationError):
            await postgres_pool.execute(
                "UPDATE qiita.assembly_membership SET genome_idx = $1"
                " WHERE prep_sample_idx = $2 AND kind = $3 AND bin_id = 'bin.1'"
                "   AND feature_idx = (SELECT min(feature_idx) FROM qiita.assembly_membership"
                "                      WHERE prep_sample_idx = $2 AND kind = $3"
                "                        AND bin_id = 'bin.1')",
                other_genome,
                prep,
                KIND_MAG,
            )

        # Control: the rows are untouched, and re-stamping the SAME genome across the
        # whole subject is still allowed — the constraint forbids disagreement, not
        # writes.
        assert (await _subjects(postgres_pool, prep))[(KIND_MAG, "bin.1")] == (
            mag_genome,
            n_contigs,
        )
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = $1"
            " WHERE prep_sample_idx = $2 AND kind = $3 AND bin_id = 'bin.1'",
            mag_genome,
            prep,
            KIND_MAG,
        )

        # And NULL stays writable: it is what a pre-mint row carries and what the
        # sequenced-pool delete writes before dropping a genome.
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL"
            " WHERE prep_sample_idx = $1 AND kind = $2 AND bin_id = 'bin.1'"
            "   AND feature_idx = (SELECT min(feature_idx) FROM qiita.assembly_membership"
            "                      WHERE prep_sample_idx = $1 AND kind = $2 AND bin_id = 'bin.1')",
            prep,
            KIND_MAG,
        )
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_subject_genome_map_names_each_subject_by_its_minted_genome(postgres_pool, tmp_path):
    """export-subject-genome-map writes one `(kind, bin_id, genome_idx)` row per subject
    the run's membership holds, with the genome write_assembly_membership stamped."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-export"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        out_dir = tmp_path / "export"
        out_dir.mkdir()
        out = await lib.export_subject_genome_map(postgres_pool, prep, proc, out_dir)

        assert out == out_dir / lib.SUBJECT_GENOME_MAP_OUTPUT_BASENAME
        with duckdb.connect(":memory:") as con:
            rows = con.execute(
                f"SELECT kind, bin_id, genome_idx FROM read_parquet('{out}') ORDER BY ALL"
            ).fetchall()
        expected = {k: g for k, (g, _n) in (await _subjects(postgres_pool, prep)).items()}
        assert {(k, b): g for k, b, g in rows} == expected
        assert len(rows) == len(expected), "one row per subject"
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


def _fingerprint(rows) -> str:
    """MEMBERSHIP_FINGERPRINT_SQL over `(feature_idx, kind, bin_id)` rows: what the data
    plane's DoAction answers for a lake that holds them."""
    with duckdb.connect(":memory:") as con:
        con.execute("CREATE TABLE m (feature_idx BIGINT, kind VARCHAR, bin_id VARCHAR)")
        con.executemany("INSERT INTO m VALUES (?, ?, ?)", rows)
        return con.execute(f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM m").fetchone()[0]


async def test_assembly_membership_export_names_each_contigs_subject_and_genome(
    postgres_pool, tmp_path, monkeypatch
):
    """export-assembly-membership writes the run's membership rows with the genome
    write_assembly_membership stamped on each, when the lake's rows are the same; it
    refuses when the lake puts a contig in another subject, and a run with a row without
    a genome or with no rows."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-export-membership"
    )
    lake: list[tuple] = []

    async def lake_fingerprint(**_kwargs):
        return _fingerprint(lake) if lake else None

    monkeypatch.setattr(lib, "lake_membership_fingerprint", lake_fingerprint)
    keys = {"signing_key": b"\x00" * 32, "data_plane_url": "grpc://unused:0"}
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        expected = await postgres_pool.fetch(
            "SELECT feature_idx, kind, bin_id, genome_idx FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND processing_idx = $2",
            prep,
            proc,
        )
        lake.extend((r["feature_idx"], r["kind"], r["bin_id"]) for r in expected)
        out_dir = tmp_path / "export"
        out_dir.mkdir()
        out = await lib.export_assembly_membership(postgres_pool, prep, proc, out_dir, **keys)

        assert out == out_dir / lib.ASSEMBLY_MEMBERSHIP_OUTPUT_BASENAME
        with duckdb.connect(":memory:") as con:
            rows = con.execute(
                f"SELECT feature_idx, kind, bin_id, genome_idx FROM read_parquet('{out}')"
            ).fetchall()
        assert sorted(rows) == sorted(tuple(r) for r in expected)
        assert rows and all(g is not None for *_, g in rows)

        # The lake holds the same contigs, one of them in another subject.
        feature, kind, bin_id = lake[0]
        other = KIND_LCG if kind != KIND_LCG else KIND_MAG
        lake[0] = (feature, other, bin_id)
        with pytest.raises(RuntimeError, match="disagree on which contigs"):
            await lib.export_assembly_membership(postgres_pool, prep, proc, out_dir, **keys)
        lake[0] = (feature, kind, bin_id + "x")
        with pytest.raises(RuntimeError, match="disagree on which contigs"):
            await lib.export_assembly_membership(postgres_pool, prep, proc, out_dir, **keys)
        held = list(lake)
        lake.clear()
        with pytest.raises(RuntimeError, match="no membership rows in the lake"):
            await lib.export_assembly_membership(postgres_pool, prep, proc, out_dir, **keys)
        lake.extend(held)

        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL"
            " WHERE prep_sample_idx = $1 AND kind = $2",
            prep,
            KIND_LCG,
        )
        with pytest.raises(RuntimeError, match="1 without a genome_idx"):
            await lib.export_assembly_membership(postgres_pool, prep, proc, tmp_path, **keys)
        with pytest.raises(RuntimeError, match="0 membership row"):
            await lib.export_assembly_membership(
                postgres_pool, prep, proc + 10_000_000, tmp_path, **keys
            )
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )


async def test_subject_genome_map_refuses_a_run_with_an_unminted_subject(postgres_pool, tmp_path):
    """A membership row without a genome (one written before genomes were minted)
    fails the export rather than leaving its subject out of the map."""
    principal_idx, bs, prep, proc, ref, feats, paths = await _setup(
        postgres_pool, tmp_path, label="agm-export-null"
    )
    try:
        await lib.write_assembly_membership(postgres_pool, prep, proc, *paths)
        await postgres_pool.execute(
            "UPDATE qiita.assembly_membership SET genome_idx = NULL"
            " WHERE prep_sample_idx = $1 AND kind = $2",
            prep,
            KIND_LCG,
        )
        with pytest.raises(RuntimeError, match="1 without a genome_idx"):
            await lib.export_subject_genome_map(postgres_pool, prep, proc, tmp_path)
        with pytest.raises(RuntimeError, match="0 membership row"):
            await lib.export_subject_genome_map(postgres_pool, prep, proc + 10_000_000, tmp_path)
    finally:
        await _teardown(
            postgres_pool,
            owner_idx=principal_idx,
            biosample_idx=bs,
            prep_sample_idx=prep,
            reference_idx=ref,
            feature_idxs=feats,
        )

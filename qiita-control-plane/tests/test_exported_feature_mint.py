"""The genome kind's source predicate: whose `qiita.genome.source_id` gets published.

`_SOURCE_ID_IS_EXTERNAL_ACCESSION` in `repositories/exported_feature.py` is the
single copy of why the predicate is written the way it is. Three things are covered
here:

* every `GenomeSource` member is classified external or not.
* `GenomeSource.QIITA` is classified NON-external, pinned as a literal rather than
  read out of the map.

  Both of those need no database, so they run in the pure-unit tier.
* the behavior that follows, per member: an external source publishes its
  source_id as `export_feature_id`, an internal one gets `QF<idx>`, a NULL
  `accession` and `accession_published` false.

The route tests (`tests/routes/test_exported_feature.py`) cover the rest of the
mint's contract; the schema tests cover what the database guarantees under it.
"""

import uuid

import pytest
from qiita_common.models import GenomeSource

from qiita_control_plane.repositories import IncompleteMintError
from qiita_control_plane.repositories.exported_feature import (
    _SOURCE_ID_IS_EXTERNAL_ACCESSION,
    mint_exported_features,
    mint_genome_features,
    mint_observed_features,
)
from qiita_control_plane.testing.db_seeds import (
    seed_bare_feature,
    seed_biosample_with_sequenced_prep_sample,
    seed_genome,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph


def test_every_genome_source_is_classified_external_or_not():
    """A member absent from the map is absent from `_EXTERNAL_GENOME_SOURCES`, so
    `_INSERT_GENOME` offers it no accession and it publishes a `QF<idx>`. Nothing
    raises at any layer, and the label reaches a published artifact."""
    classified = set(_SOURCE_ID_IS_EXTERNAL_ACCESSION)
    members = set(GenomeSource)
    assert classified == members, (
        f"unclassified={sorted(members - classified)},"
        f" not a GenomeSource={sorted(classified - members)}"
    )


def test_a_qiita_sourced_genome_is_classified_non_external():
    """The classification whose wrong value publishes an internal name, as a literal.

    `GenomeSource.QIITA` marks a genome assembled from one of our own prep_samples,
    so its `source_id` is an internal name and `export_feature_id` is published —
    which the opaque-identifier rule in CLAUDE.md settles, not the map. Every other
    assertion in this module reads its expectation from
    `_SOURCE_ID_IS_EXTERNAL_ACCESSION` and so agrees with whatever it says.

    Only this member is pinned. The two directions differ in what they cost: an
    external repository classified internal publishes a `QF<idx>` where an accession
    existed, while an internal source classified external publishes the internal
    name. Pinning the external members too would copy the map into this file, where
    each future source has to be added in both places.
    """
    assert _SOURCE_ID_IS_EXTERNAL_ACCESSION[GenomeSource.QIITA] is False


@pytest.mark.db
@pytest.mark.parametrize("source", list(GenomeSource), ids=lambda s: s.value)
async def test_the_source_decides_whether_source_id_is_published(postgres_pool, source):
    """Parametrized over the whole `GenomeSource` vocabulary, so a new member is
    exercised as soon as it exists; `_SOURCE_ID_IS_EXTERNAL_ACCESSION[source]` raises
    KeyError if it was added without a classification.

    The seeded source_id spells `GCF_…` for every source, so an internal genome that
    is nonetheless offered its source_id would produce an accession-shaped label and
    the assertion would still catch it.
    """
    external = _SOURCE_ID_IS_EXTERNAL_ACCESSION[source]
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="expfeat-mint", suffix=str(uuid.uuid4())[:8]
    )
    # qiita.biosample.owner_idx is guarded by a role-typed FK trigger that rejects a
    # service account, so the principal above is user-kind.
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )
    genome_idx, source_id = await seed_genome(
        postgres_pool,
        source=source,
        prep_sample_idx=prep_sample_idx if source is GenomeSource.QIITA else None,
    )
    try:
        rows = await mint_exported_features(
            postgres_pool,
            genome_idx=[genome_idx],
            reference_idx=None,
            feature_idx=[],
            created_by_idx=principal_idx,
        )
        assert len(rows) == 1, rows
        row = rows[0]
        assert row["genome_idx"] == genome_idx
        if external:
            assert row["accession"] == source_id
            assert row["accession_published"] is True
            assert row["export_feature_id"] == source_id
        else:
            assert row["accession"] is None
            assert row["accession_published"] is False
            assert row["export_feature_id"].startswith("QF")
            assert row["export_feature_id"][2:].isdigit()
    finally:
        # The sweep reaches a genome only through its prep_sample, which an
        # external-source genome does not carry, so both deletes stay; they
        # match nothing on the qiita-source pass.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE genome_idx = $1", genome_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)
        await teardown_entity_graph(
            postgres_pool,
            study_idxs=[],
            biosample_idxs=[biosample_idx],
            prep_sample_idxs=[prep_sample_idx],
        )
        await delete_principal(postgres_pool, [principal_idx])


@pytest.mark.db
async def test_a_genome_mint_maps_each_genome_to_its_handle_and_is_idempotent(postgres_pool):
    """The genome kind's `genome_idx -> handle`: the accession of a genome with one,
    the same answer on a re-mint, and nothing to mint for no genome."""
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="genome-mint", suffix=str(uuid.uuid4())[:8]
    )
    genome_idx, source_id = await seed_genome(postgres_pool, source=GenomeSource.REFSEQ)
    try:
        handles = await mint_genome_features(
            postgres_pool, genome_idx=[genome_idx], created_by_idx=principal_idx
        )
        assert handles == {genome_idx: source_id}
        again = await mint_genome_features(
            postgres_pool, genome_idx=[genome_idx], created_by_idx=principal_idx
        )
        assert again == handles
        assert await mint_genome_features(postgres_pool, genome_idx=[], created_by_idx=1) == {}
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE genome_idx = $1", genome_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.genome WHERE genome_idx = $1", genome_idx)
        await delete_principal(postgres_pool, [principal_idx])


@pytest.mark.db
async def test_an_observed_feature_mints_a_qf_and_is_idempotent(postgres_pool):
    """A de-novo feature (an ASV) has no accession, so the observed kind always gets a
    QF, and a re-mint returns the same published handle."""
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="obsfeat-mint", suffix=str(uuid.uuid4())[:8]
    )
    feature_idx = await seed_bare_feature(postgres_pool)
    try:
        handles = await mint_observed_features(
            postgres_pool, feature_idx=[feature_idx], created_by_idx=principal_idx
        )
        assert set(handles) == {feature_idx}
        qf = handles[feature_idx]
        assert qf.startswith("QF") and qf[2:].isdigit()
        again = await mint_observed_features(
            postgres_pool, feature_idx=[feature_idx], created_by_idx=principal_idx
        )
        assert again == handles  # idempotent: the published handle is stable
    finally:
        # Outside the entity sweep, which reaches exported_feature only through a
        # prep_sample's genomes; a bare feature belongs to no entity, so its handle and the
        # feature are deleted here.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE feature_idx = $1", feature_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature_idx)
        await delete_principal(postgres_pool, [principal_idx])


@pytest.mark.db
async def test_deleting_an_observed_feature_retires_its_handle_naming_the_feature(
    postgres_pool,
):
    """An observed feature has no reference, so the detach trigger's reason names the
    feature alone, not "feature N of reference " with nothing after it."""
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="obsfeat-detach", suffix=str(uuid.uuid4())[:8]
    )
    feature_idx = await seed_bare_feature(postgres_pool)
    try:
        handles = await mint_observed_features(
            postgres_pool, feature_idx=[feature_idx], created_by_idx=principal_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature_idx)
        row = await postgres_pool.fetchrow(
            "SELECT retired, retire_reason FROM qiita.exported_feature"
            " WHERE export_feature_id = $1",
            handles[feature_idx],
        )
        assert row["retired"]
        assert row["retire_reason"] == (
            f"observed feature {feature_idx} was deleted;"
            " the entity this identifier named no longer exists"
        )
    finally:
        # Outside the entity sweep, as above; the detach NULLed feature_idx, so the row is
        # found by who minted it.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE created_by_idx = $1", principal_idx
        )
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", feature_idx)
        await delete_principal(postgres_pool, [principal_idx])


@pytest.mark.db
async def test_an_unknown_feature_idx_raises_incomplete_and_mints_nothing(postgres_pool):
    """A feature_idx absent from qiita.feature drops out of the mint's JOIN and comes back
    as IncompleteMintError, not a raw foreign-key violation that names the schema. The
    refusal rolls the whole mint back: the known feature beside it gets no handle."""
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="obsfeat-fk", suffix=str(uuid.uuid4())[:8]
    )
    known = await seed_bare_feature(postgres_pool)
    try:
        with pytest.raises(IncompleteMintError) as exc:
            await mint_observed_features(
                postgres_pool, feature_idx=[known, 2**62], created_by_idx=principal_idx
            )
        assert exc.value.missing == {"genome_idx": [], "feature_idx": [2**62]}
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.exported_feature WHERE feature_idx = $1", known
            )
            == 0
        )
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_feature WHERE feature_idx = $1", known
        )
        await postgres_pool.execute("DELETE FROM qiita.feature WHERE feature_idx = $1", known)
        await delete_principal(postgres_pool, [principal_idx])

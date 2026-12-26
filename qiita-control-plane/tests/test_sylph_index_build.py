"""`runner._reference._stage_sylph_build_inputs`: what the `build-sylph-index` ticket
stages before its step loop — the exclusion set — and the references it refuses."""

from __future__ import annotations

import uuid

import duckdb
import pytest
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import GENOME_SUBSET, INDEX_TYPE_SYLPH, ReferenceStatus

from qiita_control_plane.runner._reference import (
    SYLPH_EXCLUDED_FEATURE_BINDING,
    SYLPH_GENOME_BINDING,
    _stage_sylph_build_inputs,
)

pytestmark = pytest.mark.db


@pytest.fixture
async def reference(postgres_pool, human_admin_session):
    """An active reference with features 0,1 in genome A, feature 2 in genome B,
    feature 3 with no genome, and a feature of another reference in genome C. Yields
    `(reference_idx, features, genomes, principal_idx)`."""
    principal_idx = human_admin_session["principal_idx"]
    ref = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"sylph-test-{uuid.uuid4()}",
        principal_idx,
        ReferenceStatus.ACTIVE.value,
    )
    other = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $3, $2) RETURNING reference_idx",
        f"sylph-test-{uuid.uuid4()}",
        principal_idx,
        ReferenceStatus.ACTIVE.value,
    )
    features = [
        await postgres_pool.fetchval(
            "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid())"
            " RETURNING feature_idx"
        )
        for _ in range(5)
    ]
    genomes = [
        await postgres_pool.fetchval(
            "INSERT INTO qiita.genome (source, source_id) VALUES ('refseq', $1)"
            " RETURNING genome_idx",
            f"GCF_{uuid.uuid4().hex[:12]}",
        )
        for _ in range(3)
    ]
    for f in features[:4]:
        await postgres_pool.execute(
            "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
            ref,
            f,
        )
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx) VALUES ($1, $2)",
        other,
        features[4],
    )
    for f, g in ((0, 0), (1, 0), (2, 1), (4, 2)):
        await postgres_pool.execute(
            "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
            features[f],
            genomes[g],
        )
    try:
        yield ref, features, genomes, principal_idx
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_exclusion WHERE excluded_by_idx = $1"
            " AND (feature_idx = ANY($2::bigint[]) OR genome_idx = ANY($3::bigint[]))",
            principal_idx,
            features,
            genomes,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])", features
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = ANY($1::bigint[])",
            [ref, other],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.genome WHERE genome_idx = ANY($1::bigint[])", genomes
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", features
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])", [ref, other]
        )


def _rows(path, columns: str) -> list[tuple]:
    with duckdb.connect(":memory:") as con:
        return con.execute(f"SELECT {columns} FROM read_parquet('{path}') ORDER BY ALL").fetchall()


async def test_stages_the_exclusion_set(postgres_pool, reference, tmp_path):
    ref, features, genomes, principal_idx = reference
    # A feature block in this reference, and a genome block in the other one.
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion (feature_idx, reason, excluded_by_idx)"
        " VALUES ($1, 'test', $2)",
        features[1],
        principal_idx,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion (genome_idx, reason, excluded_by_idx)"
        " VALUES ($1, 'test', $2)",
        genomes[2],
        principal_idx,
    )

    bound = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")

    assert list(bound) == [SYLPH_EXCLUDED_FEATURE_BINDING, SYLPH_GENOME_BINDING]
    # Not a genome-subset derived reference: no rows, every genome of the map.
    assert _rows(bound[SYLPH_GENOME_BINDING], "genome_idx") == []
    excluded = {r[0] for r in _rows(bound[SYLPH_EXCLUDED_FEATURE_BINDING], "feature_idx")}
    assert {features[1], features[4]} <= excluded
    assert not {features[0], features[2], features[3]} & excluded


async def test_a_workspace_holding_only_the_exclusion_set_gets_the_genome_set(
    postgres_pool, reference, tmp_path
):
    """Staging into a workspace that holds the exclusion set and no genome set writes
    the genome set and leaves the exclusion set as it was."""
    ref, *_ = reference
    bound = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    bound[SYLPH_GENOME_BINDING].unlink()
    taken = bound[SYLPH_EXCLUDED_FEATURE_BINDING].read_bytes()
    again = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    assert again[SYLPH_GENOME_BINDING].exists()
    assert again[SYLPH_EXCLUDED_FEATURE_BINDING].read_bytes() == taken


async def test_an_unblocked_exclusion_is_not_staged(postgres_pool, reference, tmp_path):
    ref, features, _, principal_idx = reference
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion"
        " (feature_idx, reason, excluded_by_idx, unblocked_at, unblocked_by_idx)"
        " VALUES ($1, 'test', $2, now(), $2)",
        features[0],
        principal_idx,
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion (feature_idx, reason, excluded_by_idx)"
        " VALUES ($1, 'test', $2)",
        features[2],
        principal_idx,
    )
    bound = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    excluded = {r[0] for r in _rows(bound[SYLPH_EXCLUDED_FEATURE_BINDING], "feature_idx")}
    assert features[0] not in excluded
    assert features[2] in excluded


async def test_inputs_are_taken_once_and_reused(postgres_pool, reference, tmp_path, monkeypatch):
    """A second staging (a resume or a redrive) returns the files the first wrote,
    unchanged, though an exclusion was added in between. The exclusion set is written
    off the event loop."""
    import threading

    from qiita_control_plane.runner import _reference

    ref, features, _, principal_idx = reference
    writer_threads = []
    real_write = _reference.write_exclusion_parquet

    def recording_write(feature_idxs, dest):
        writer_threads.append(threading.get_ident())
        real_write(feature_idxs, dest)

    monkeypatch.setattr(_reference, "write_exclusion_parquet", recording_write)
    first = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    before = _rows(first[SYLPH_EXCLUDED_FEATURE_BINDING], "feature_idx")
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_exclusion (feature_idx, reason, excluded_by_idx)"
        " VALUES ($1, 'test', $2)",
        features[0],
        principal_idx,
    )
    second = await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")

    assert second == first
    assert _rows(second[SYLPH_EXCLUDED_FEATURE_BINDING], "feature_idx") == before
    assert writer_threads and writer_threads != [threading.get_ident()]
    assert len(writer_threads) == 1
    assert not list((tmp_path / "ws").glob("*.partial"))


async def test_a_reference_with_no_genome_map_is_refused(postgres_pool, reference, tmp_path):
    ref, features, *_ = reference
    await postgres_pool.execute(
        "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])", features[:4]
    )
    with pytest.raises(BackendFailure, match="no \\(feature, genome\\) pair") as ei:
        await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    assert ei.value.kind == FailureKind.BAD_INPUT


async def test_a_genome_subset_derivation_with_no_genome_is_refused(
    postgres_pool, reference, tmp_path
):
    """An empty genome set means every genome of the map, so a genome-subset
    derivation whose snapshot is empty is refused rather than built whole."""
    ref, features, *_ = reference
    source = await postgres_pool.fetchval(
        "SELECT reference_idx FROM qiita.reference_membership WHERE feature_idx = $1",
        features[4],
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, $3)",
        ref,
        source,
        GENOME_SUBSET,
    )
    try:
        with pytest.raises(BackendFailure, match="no snapshotted genome") as ei:
            await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
        assert ei.value.kind == FailureKind.BAD_INPUT
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_derivation WHERE reference_idx = $1", ref
        )


@pytest.mark.parametrize(
    "status", [s.value for s in ReferenceStatus if s is not ReferenceStatus.ACTIVE]
)
async def test_a_reference_that_is_not_active_is_refused(
    postgres_pool, reference, tmp_path, status
):
    ref, *_ = reference
    await postgres_pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1", ref, status
    )
    with pytest.raises(BackendFailure) as ei:
        await _stage_sylph_build_inputs(postgres_pool, ref, tmp_path / "ws")
    assert ei.value.kind == FailureKind.BAD_INPUT
    assert f"status is {status!r}" in str(ei.value)


async def test_an_unknown_reference_is_refused(postgres_pool, tmp_path):
    with pytest.raises(BackendFailure, match="does not exist") as ei:
        await _stage_sylph_build_inputs(postgres_pool, 2**62, tmp_path / "ws")
    assert ei.value.kind == FailureKind.BAD_INPUT


async def test_register_index_records_a_sylph_row(postgres_pool, reference):
    """The `reference_index.index_type` CHECK admits `sylph`; a repeat registration
    is the same row and another path a new one. The newest-row resolver refuses the
    type: a sylph database's current one is its newest build ticket's."""
    from qiita_control_plane.actions.library import register_index
    from qiita_control_plane.runner._reference import _resolve_reference_index_path

    ref, *_ = reference
    params = {"k": 31, "c": 200}
    try:
        first = await register_index(postgres_pool, ref, INDEX_TYPE_SYLPH, "/d/1.syl2db", params)
        again = await register_index(postgres_pool, ref, INDEX_TYPE_SYLPH, "/d/1.syl2db", params)
        await register_index(postgres_pool, ref, INDEX_TYPE_SYLPH, "/d/2.syl2db", params)
        assert first == again
        paths = await postgres_pool.fetch(
            "SELECT fs_path FROM qiita.reference_index"
            " WHERE reference_idx = $1 AND index_type = $2 ORDER BY reference_index_idx",
            ref,
            INDEX_TYPE_SYLPH,
        )
        assert [r["fs_path"] for r in paths] == ["/d/1.syl2db", "/d/2.syl2db"]
        with pytest.raises(RuntimeError, match="sylph"):
            await _resolve_reference_index_path(postgres_pool, ref, INDEX_TYPE_SYLPH)
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", ref
        )

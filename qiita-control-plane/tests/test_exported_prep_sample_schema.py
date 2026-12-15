"""Schema-level invariants for `qiita.exported_prep_sample`, the public handle
(`QL<n>`) of a prep_sample.

These are the guarantees that live in the database itself:

* Every prep_sample gets exactly one live handle, minted by a trigger on insert,
  so no code path has to remember to mint it.
* `export_prep_sample_id` is authored by Postgres and unwritable, so a handle
  cannot be forged, cannot drift from `idx`, and cannot be edited after
  publication.
* A handle outlives its prep_sample: deleting the prep_sample retires the row and
  leaves its biosample's public description on it.
"""

import uuid

import asyncpg
import pytest

from qiita_control_plane.testing.db_seeds import (
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db


@pytest.fixture
async def probe(postgres_pool):
    """A prep_sample of a biosample with an accession."""
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="ql-schema", suffix=str(uuid.uuid4())[:8]
    )
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )
    accession = f"SAMEA{uuid.uuid4().int % 10**9}"
    await postgres_pool.execute(
        "UPDATE qiita.biosample SET biosample_accession = $2 WHERE idx = $1",
        biosample_idx,
        accession,
    )
    yield {
        "principal_idx": principal_idx,
        "biosample_idx": biosample_idx,
        "prep_sample_idx": prep_sample_idx,
        "accession": accession,
    }
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[biosample_idx],
        prep_sample_idxs=[prep_sample_idx],
    )
    await delete_principal(postgres_pool, [principal_idx])


async def _rows(postgres_pool, prep_sample_idx: int) -> list[asyncpg.Record]:
    return await postgres_pool.fetch(
        "SELECT * FROM qiita.exported_prep_sample WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )


async def test_a_new_prep_sample_gets_exactly_one_live_ql(postgres_pool, probe):
    rows = await _rows(postgres_pool, probe["prep_sample_idx"])

    assert len(rows) == 1
    row = rows[0]
    assert not row["retired"]
    assert row["export_prep_sample_id"] == f"QL{row['idx']}"
    assert row["created_by_idx"] == probe["principal_idx"]


async def test_the_ql_cannot_be_supplied(postgres_pool, probe):
    with pytest.raises(asyncpg.exceptions.GeneratedAlwaysError):
        await postgres_pool.execute(
            "INSERT INTO qiita.exported_prep_sample"
            "  (export_prep_sample_id, prep_sample_idx, created_by_idx)"
            " VALUES ('QL1', $1, $2)",
            probe["prep_sample_idx"],
            probe["principal_idx"],
        )


async def test_a_second_live_ql_for_one_prep_sample_is_refused(postgres_pool, probe):
    with pytest.raises(asyncpg.UniqueViolationError):
        await postgres_pool.execute(
            "INSERT INTO qiita.exported_prep_sample (prep_sample_idx, created_by_idx)"
            " VALUES ($1, $2)",
            probe["prep_sample_idx"],
            probe["principal_idx"],
        )


async def test_deleting_the_prep_sample_retires_the_ql_and_keeps_what_it_named(
    postgres_pool, probe
):
    """The delete nulls `prep_sample_idx`, retires the row, and leaves the handle
    and the biosample's accession and `QB` on it."""
    (minted,) = await _rows(postgres_pool, probe["prep_sample_idx"])
    entity = await postgres_pool.fetchval(
        "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
        probe["biosample_idx"],
    )
    assert entity is not None
    try:
        await postgres_pool.execute(
            "DELETE FROM qiita.sequenced_sample WHERE prep_sample_idx = $1",
            probe["prep_sample_idx"],
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.prep_sample WHERE idx = $1", probe["prep_sample_idx"]
        )

        row = await postgres_pool.fetchrow(
            "SELECT * FROM qiita.exported_prep_sample WHERE idx = $1", minted["idx"]
        )
        assert row["export_prep_sample_id"] == minted["export_prep_sample_id"]
        assert row["retired"] and row["retired_at"] is not None
        assert row["prep_sample_idx"] is None
        assert (row["named_biosample_accession"], row["named_biosample_export_entity_id"]) == (
            probe["accession"],
            entity,
        )
    finally:
        # The retired row's prep_sample_idx is NULL, so the prep_sample-keyed sweep cannot reach it.
        await postgres_pool.execute(
            "DELETE FROM qiita.exported_prep_sample WHERE idx = $1", minted["idx"]
        )


async def test_a_live_row_names_a_prep_sample(postgres_pool, probe):
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_pool.execute(
            "INSERT INTO qiita.exported_prep_sample (created_by_idx) VALUES ($1)",
            probe["principal_idx"],
        )

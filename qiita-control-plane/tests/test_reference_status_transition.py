"""`transition_reference_status` admits `pending → loading` only for a derived
reference (one with a qiita.reference_derivation row), and `pending → hashing` only
for one that is not: a reference is filled in either from its source or from a FASTA,
never both, and never neither.
"""

import uuid

import pytest
from qiita_common.models import HOST_CONTIG_EXCLUSION, ReferenceStatus

from qiita_control_plane.actions.reference import (
    IllegalStatusTransition,
    transition_reference_status,
)
from qiita_control_plane.testing.db_seeds import (
    delete_derived_reference_graph,
    seed_host_reference_with_members,
)

pytestmark = pytest.mark.db


async def _host_reference(pool, status: ReferenceStatus) -> int:
    reference_idx, _ = await seed_host_reference_with_members(
        pool,
        name=f"transition-{uuid.uuid4()}",
        created_by_idx=await pool.fetchval("SELECT MIN(idx) FROM qiita.principal"),
        accessions=[],
        status=status,
    )
    return reference_idx


async def test_pending_to_loading_refused_without_a_derivation(postgres_pool):
    reference_idx = await _host_reference(postgres_pool, ReferenceStatus.PENDING)
    try:
        with pytest.raises(IllegalStatusTransition) as exc:
            await transition_reference_status(postgres_pool, reference_idx, ReferenceStatus.LOADING)
        assert exc.value.current == ReferenceStatus.PENDING
    finally:
        await delete_derived_reference_graph(postgres_pool, [reference_idx])


async def _derived_pair(pool) -> tuple[int, int]:
    """An active source and a pending reference derived from it."""
    source_idx = await _host_reference(pool, ReferenceStatus.ACTIVE)
    derived_idx = await _host_reference(pool, ReferenceStatus.PENDING)
    await pool.execute(
        "INSERT INTO qiita.reference_derivation (reference_idx, source_reference_idx, method)"
        " VALUES ($1, $2, $3)",
        derived_idx,
        source_idx,
        HOST_CONTIG_EXCLUSION,
    )
    return source_idx, derived_idx


async def test_pending_to_loading_admitted_for_a_derived_reference(postgres_pool):
    source_idx, derived_idx = await _derived_pair(postgres_pool)
    try:
        moved = await transition_reference_status(
            postgres_pool, derived_idx, ReferenceStatus.LOADING
        )
        assert moved.status == ReferenceStatus.LOADING
    finally:
        await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


async def test_pending_to_hashing_refused_for_a_derived_reference(postgres_pool):
    """A FASTA ingest aimed at a derived reference would mint features its
    derivation does not describe."""
    source_idx, derived_idx = await _derived_pair(postgres_pool)
    try:
        with pytest.raises(IllegalStatusTransition) as exc:
            await transition_reference_status(postgres_pool, derived_idx, ReferenceStatus.HASHING)
        assert exc.value.current == ReferenceStatus.PENDING
    finally:
        await delete_derived_reference_graph(postgres_pool, [derived_idx, source_idx])


async def test_pending_to_hashing_admitted_without_a_derivation(postgres_pool):
    reference_idx = await _host_reference(postgres_pool, ReferenceStatus.PENDING)
    try:
        moved = await transition_reference_status(
            postgres_pool, reference_idx, ReferenceStatus.HASHING
        )
        assert moved.status == ReferenceStatus.HASHING
    finally:
        await delete_derived_reference_graph(postgres_pool, [reference_idx])


async def test_minting_to_loading_needs_no_derivation(postgres_pool):
    reference_idx = await _host_reference(postgres_pool, ReferenceStatus.MINTING)
    try:
        moved = await transition_reference_status(
            postgres_pool, reference_idx, ReferenceStatus.LOADING
        )
        assert moved.status == ReferenceStatus.LOADING
    finally:
        await delete_derived_reference_graph(postgres_pool, [reference_idx])

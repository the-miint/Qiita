"""insert_sequenced_pool's explicit-idx checks, which apply to every caller."""

import pytest
from qiita_common.models import LEGACY_IDX_RESERVED_CEILING

from qiita_control_plane.repositories.sequencing_run import insert_sequenced_pool

pytestmark = pytest.mark.db


@pytest.mark.parametrize("idx", [0, LEGACY_IDX_RESERVED_CEILING])
async def test_insert_sequenced_pool_explicit_idx_outside_reserved_band_raises(postgres_pool, idx):
    """insert_sequenced_pool refuses an idx outside the reserved band before any SQL."""
    async with postgres_pool.acquire() as conn:
        with pytest.raises(ValueError, match="explicit sequenced_pool idx"):
            await insert_sequenced_pool(conn, sequencing_run_idx=1, created_by_idx=1, idx=idx)


async def test_insert_sequenced_pool_explicit_idx_without_preflight_raises(postgres_pool):
    """An explicit idx with no preflight is refused before any SQL."""
    async with postgres_pool.acquire() as conn:
        with pytest.raises(ValueError, match="requires a run preflight"):
            await insert_sequenced_pool(conn, sequencing_run_idx=1, created_by_idx=1, idx=1)

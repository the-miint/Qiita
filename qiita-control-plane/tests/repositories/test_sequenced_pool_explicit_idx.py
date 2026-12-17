"""insert_sequenced_pool's explicit-idx band check, which applies to every caller."""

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

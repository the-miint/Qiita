"""SequencedPoolCreateRequest: the explicit sequenced_pool_idx band."""

import pytest
from pydantic import ValidationError

from qiita_common.models import LEGACY_IDX_RESERVED_CEILING, SequencedPoolCreateRequest

_PREFLIGHT = {"run_preflight_blob": "cHJlZmxpZ2h0", "run_preflight_filename": "p.db"}


@pytest.mark.parametrize("sequenced_pool_idx", [1, LEGACY_IDX_RESERVED_CEILING - 1])
def test_pool_create_accepts_idx_inside_reserved_band(sequenced_pool_idx):
    body = SequencedPoolCreateRequest(sequenced_pool_idx=sequenced_pool_idx, **_PREFLIGHT)
    assert body.sequenced_pool_idx == sequenced_pool_idx


@pytest.mark.parametrize(
    "sequenced_pool_idx", [0, -1, LEGACY_IDX_RESERVED_CEILING, True, 12.0, "12"]
)
def test_pool_create_rejects_idx_outside_reserved_band_or_not_an_int(sequenced_pool_idx):
    with pytest.raises(ValidationError, match="sequenced_pool_idx"):
        SequencedPoolCreateRequest(sequenced_pool_idx=sequenced_pool_idx, **_PREFLIGHT)


def test_pool_create_accepts_idx_without_preflight():
    """An already-demultiplexed legacy prep has no pre-flight; its pool still takes
    the prep's idx."""
    body = SequencedPoolCreateRequest(sequenced_pool_idx=12)
    assert body.sequenced_pool_idx == 12
    assert body.run_preflight_blob is None


def test_pool_create_idx_defaults_to_none():
    assert SequencedPoolCreateRequest().sequenced_pool_idx is None

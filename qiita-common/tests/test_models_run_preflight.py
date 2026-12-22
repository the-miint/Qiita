"""The run preflight's size cap on the two request bodies that carry it."""

import base64

import pytest
from pydantic import ValidationError

from qiita_common.models import (
    RUN_PREFLIGHT_MAX_BYTES,
    PreflightPresubmitRequest,
    SequencedPoolCreateRequest,
)


def _pool_body(blob: str) -> SequencedPoolCreateRequest:
    return SequencedPoolCreateRequest.model_validate_json(
        f'{{"run_preflight_blob": "{blob}", "run_preflight_filename": "p.db"}}'
    )


def _presubmit_body(blob: str) -> PreflightPresubmitRequest:
    return PreflightPresubmitRequest.model_validate_json(f'{{"preflight": "{blob}"}}')


@pytest.mark.parametrize(
    ("build", "field"),
    [(_pool_body, "run_preflight_blob"), (_presubmit_body, "preflight")],
    ids=["sequenced-pool-create", "presubmit-preflight"],
)
def test_run_preflight_cap_admits_the_cap_and_refuses_one_byte_more(build, field) -> None:
    """Tests the case where the decoded preflight is RUN_PREFLIGHT_MAX_BYTES, then
    one byte more: the first is accepted whole, the second refused naming the
    field."""
    at_cap = base64.b64encode(b"\x01" * RUN_PREFLIGHT_MAX_BYTES).decode("ascii")
    over_cap = base64.b64encode(b"\x01" * (RUN_PREFLIGHT_MAX_BYTES + 1)).decode("ascii")

    assert len(getattr(build(at_cap), field)) == RUN_PREFLIGHT_MAX_BYTES
    with pytest.raises(ValidationError) as refused:
        build(over_cap)
    assert [(e["loc"], e["type"]) for e in refused.value.errors()] == [((field,), "too_long")]


@pytest.mark.parametrize(
    ("build", "field"),
    [(_pool_body, "run_preflight_blob"), (_presubmit_body, "preflight")],
    ids=["sequenced-pool-create", "presubmit-preflight"],
)
def test_run_preflight_refuses_an_empty_preflight(build, field) -> None:
    """Tests the case where the preflight is empty: it is refused as too short,
    naming the field."""
    with pytest.raises(ValidationError) as refused:
        build("")
    assert [(e["loc"], e["type"]) for e in refused.value.errors()] == [((field,), "too_short")]

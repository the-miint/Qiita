"""The /processing roster entry's two state fields."""

import pytest
from pydantic import ValidationError

from qiita_common.models import ProcessingPrepSample


@pytest.mark.parametrize(
    ("gate_state", "assembly_state"),
    [("completed", "completed"), ("invalidated", "invalidated"), ("no_data", None)],
)
def test_assembly_state_is_none_or_the_gate_state(gate_state, assembly_state):
    entry = ProcessingPrepSample(
        prep_sample_idx=7, gate_state=gate_state, assembly_state=assembly_state
    )
    assert entry.assembly_state == assembly_state


def test_an_assembly_state_other_than_the_gate_state_is_refused():
    with pytest.raises(ValidationError, match="differs from gate_state"):
        ProcessingPrepSample(prep_sample_idx=7, gate_state="completed", assembly_state="pending")


def test_the_gate_state_takes_any_gates_state_and_nothing_else():
    assert ProcessingPrepSample(prep_sample_idx=7, gate_state="invalidated").gate_state == (
        "invalidated"
    )
    with pytest.raises(ValidationError):
        ProcessingPrepSample(prep_sample_idx=7, gate_state="assembled")

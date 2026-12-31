"""`miint.fastq_refusal_is_bad_input`: which exceptions it turns into the job's
bad-input error. The class miint raises is pinned against real miint in
`tests/jobs/test_read_fastx_miint_contract.py`; the jobs' own tests read real files."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from qiita_compute_orchestrator.miint import fastq_refusal_is_bad_input


def test_a_plain_duckdb_error_becomes_a_value_error_naming_the_files():
    cause = duckdb.Error("Mismatched read IDs: x/1 vs y/2")
    with (
        pytest.raises(ValueError) as raised,
        fastq_refusal_is_bad_input([Path("/in/r1.fq"), Path("/in/r2.fq")]),
    ):
        raise cause
    assert str(raised.value) == (
        "could not read FASTQ /in/r1.fq and /in/r2.fq: Mismatched read IDs: x/1 vs y/2"
    )
    assert raised.value.__cause__ is cause


@pytest.mark.parametrize(
    "subclass", [duckdb.OutOfMemoryException, duckdb.IOException, duckdb.InternalException]
)
def test_a_duckdb_error_subclass_propagates_as_raised(subclass):
    cause = subclass("failed")
    with pytest.raises(subclass) as raised, fastq_refusal_is_bad_input([Path("/in/r1.fq")]):
        raise cause
    assert raised.value is cause

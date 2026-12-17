"""The per-sample gates the /processing reads take the union of."""

import pytest
from qiita_common.actions import (
    AMPLICON_SAMPLE_TABLE,
    ASSEMBLY_SAMPLE_TABLE,
    PROCESSING_GATE_TABLES,
    SYLPH_SAMPLE_TABLE,
)

from qiita_control_plane.repositories.processing import (
    ASSEMBLY_GATE,
    SAMPLE_GATES,
    _gate_rows_sql,
)


def test_one_gate_per_finalize_action_named_by_its_table():
    assert dict(SAMPLE_GATES) == {
        "assembly": ASSEMBLY_SAMPLE_TABLE,
        "amplicon": AMPLICON_SAMPLE_TABLE,
        "sylph": SYLPH_SAMPLE_TABLE,
    }
    assert [t for _, t in SAMPLE_GATES] == list(PROCESSING_GATE_TABLES.values())
    assert ASSEMBLY_GATE in dict(SAMPLE_GATES)


def test_the_union_reads_only_known_gates():
    sql = _gate_rows_sql()
    assert all(f"FROM {table}" in sql for _, table in SAMPLE_GATES)
    assert _gate_rows_sql((("sylph", SYLPH_SAMPLE_TABLE),)).count("FROM") == 1
    for unknown in ((("sylph", "qiita.prep_sample"),), (("other", SYLPH_SAMPLE_TABLE),)):
        with pytest.raises(ValueError, match="not per-sample gates"):
            _gate_rows_sql(unknown)

"""The per-sample gates the /processing reads take the union of."""

import pytest
from qiita_common.actions import PROCESSING_GATE_TABLES

from qiita_control_plane.repositories.processing import (
    ASSEMBLY_GATE,
    SAMPLE_GATES,
    _gate_rows_sql,
)


def test_one_gate_per_finalize_action_named_by_its_table():
    assert dict(SAMPLE_GATES) == {
        "assembly": "qiita.assembly_sample",
        "amplicon": "qiita.amplicon_sample",
        "sylph": "qiita.sylph_sample",
    }
    assert [t for _, t in SAMPLE_GATES] == list(PROCESSING_GATE_TABLES.values())
    assert ASSEMBLY_GATE in dict(SAMPLE_GATES)


def test_the_union_reads_only_known_gates():
    sql = _gate_rows_sql()
    assert all(f"FROM {table}" in sql for _, table in SAMPLE_GATES)
    assert _gate_rows_sql((("sylph", "qiita.sylph_sample"),)).count("FROM") == 1
    for unknown in ((("sylph", "qiita.prep_sample"),), (("other", "qiita.sylph_sample"),)):
        with pytest.raises(ValueError, match="not per-sample gates"):
            _gate_rows_sql(unknown)

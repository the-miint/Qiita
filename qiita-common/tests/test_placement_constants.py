"""The placement tables' column contract against the lake DDL."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from qiita_common.placement_constants import (
    JEST_VERSION,
    MEMBERSHIP_FINGERPRINT_SQL,
    PLACEMENT_GENOME_CANDIDATE_COLUMNS,
    PLACEMENT_RUN_KEY,
    PLACEMENT_RUN_TABLE,
    PLACEMENT_TABLES,
)

_DUCKLAKE_RS = Path(__file__).resolve().parents[2] / "qiita-data-plane" / "src" / "ducklake.rs"
_REGISTRATION_RS = (
    Path(__file__).resolve().parents[2]
    / "qiita-data-plane"
    / "src"
    / "flight_service"
    / "registration.rs"
)


def test_the_data_plane_creates_and_lists_exactly_these_tables():
    """A table the DDL creates but the data plane's own list or this contract lacks
    would pile up a copy of its rows on every re-run, and fail no other test."""
    src = _DUCKLAKE_RS.read_text()
    created = set(re.findall(r"CREATE TABLE IF NOT EXISTS qiita_lake\.(placement_\w+)\b", src))
    (listed_src,) = re.findall(r"PLACEMENT_TABLES: &\[&str\] = &\[(.*?)\];", src, re.S)
    listed = set(re.findall(r'"(\w+)"', listed_src))
    assert created == listed == set(PLACEMENT_TABLES)
    assert next(iter(PLACEMENT_TABLES)) == PLACEMENT_RUN_TABLE == listed_src.split('"')[1], (
        "the reference delete reads PLACEMENT_TABLES' first entry as placement_run"
    )


@pytest.mark.parametrize("table", sorted(PLACEMENT_TABLES))
def test_placement_columns_match_the_lake_ddl_exactly(table, lake_table_ddl):
    """The staging Parquet the writer produces and the table register-files loads
    it into must agree on name, type and order."""
    assert list(PLACEMENT_TABLES[table]) == lake_table_ddl(table)


@pytest.mark.parametrize("table", sorted(PLACEMENT_TABLES))
def test_every_table_leads_with_the_run_key(table):
    names = tuple(name for name, _ in PLACEMENT_TABLES[table])
    assert names[: len(PLACEMENT_RUN_KEY)] == PLACEMENT_RUN_KEY


def test_only_placement_run_carries_the_reference():
    """The reference delete deletes the other tables' rows through placement_run's."""
    for table, columns in PLACEMENT_TABLES.items():
        has = "reference_idx" in {name for name, _ in columns}
        assert has == (table == PLACEMENT_RUN_TABLE), table


def test_every_table_is_replaced_on_the_placement_run_key():
    """placement_run owns the run key; every other table borrows it, so an empty table
    of a re-run still deletes the previous run's rows."""
    src = _REGISTRATION_RS.read_text()
    key = ", ".join(f'"{name}"' for name in PLACEMENT_RUN_KEY)
    assert re.search(rf'ReplaceKey::own\(\s*"{PLACEMENT_RUN_TABLE}",\s*&\[{key}\]\s*\)', src), (
        "placement_run must own the placement run key"
    )
    for table in set(PLACEMENT_TABLES) - {PLACEMENT_RUN_TABLE}:
        borrow = rf'ReplaceKey::borrows\(\s*"{table}",\s*"{PLACEMENT_RUN_TABLE}",?\s*\)'
        assert re.search(borrow, src), f"{table} must borrow placement_run's key"


def test_the_lake_macros_compute_the_jobs_fingerprint():
    """A run is current when the fingerprint its placement job recorded equals the one
    the lake macros compute; two texts of the expression would make every run stale."""
    src = _DUCKLAKE_RS.read_text()
    (rust,) = re.findall(r'const PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL: &str =\s*"(.*?)";', src)
    assert rust == MEMBERSHIP_FINGERPRINT_SQL


def test_the_recorded_jest_version_is_the_images():
    def_text = (
        Path(__file__).resolve().parents[2] / "workflows" / "assembly-placement" / "jest.def"
    ).read_text()
    (label,) = re.findall(r"^\s*version (\S+)$", def_text, re.M)
    assert label == JEST_VERSION


def test_no_table_carries_a_contig_name():
    """A contig is named by its `feature_idx`; place_krepp's `fragment` stops at the
    writer."""
    for columns in PLACEMENT_TABLES.values():
        names = {name for name, _ in columns}
        assert not names & {"read_id", "contig_id", "fragment", "genome_id"}


def test_the_data_planes_current_runs_answer_names_the_models_fields():
    """The `current_placement_runs` DoAction serializes a Rust struct that the control
    plane validates into PlacementRunKey; a field renamed on one side fails only at
    runtime."""
    from qiita_common.models import PlacementRunKey

    src = (_DUCKLAKE_RS.parent / "flight_service" / "export.rs").read_text()
    (body,) = re.findall(r"struct PlacementRunKey \{(.*?)\}", src, re.S)
    assert re.findall(r"pub (\w+):", body) == list(PlacementRunKey.model_fields)
    # The envelope key on both sides.
    assert 'json!({ "runs": runs })' in src
    library = (
        Path(__file__).resolve().parents[2]
        / "qiita-control-plane"
        / "src"
        / "qiita_control_plane"
        / "actions"
        / "library.py"
    ).read_text()
    assert 'results[0].body.to_pybytes())["runs"]' in library


def test_the_candidate_placement_columns_match_the_lake_macro():
    """The control plane reads the candidates by these names; the macro writes them."""
    src = _DUCKLAKE_RS.read_text()
    (rust,) = re.findall(r'const PLACEMENT_GENOME_CANDIDATE_COLUMNS: &str =\s*"(.*?)";', src, re.S)
    assert [c.strip() for c in re.sub(r"\\\s*", "", rust).split(",")] == list(
        PLACEMENT_GENOME_CANDIDATE_COLUMNS
    )


def test_the_client_stages_the_candidates_in_the_surface_column_order():
    from qiita_common.analytic import PLACEMENT_CANDIDATE_SCHEMA

    assert tuple(PLACEMENT_CANDIDATE_SCHEMA) == PLACEMENT_GENOME_CANDIDATE_COLUMNS


def test_the_lake_macro_names_the_subject_kinds_as_assembly_constants_does():
    from qiita_common.assembly_constants import KIND_LCG, KIND_MAG

    src = _DUCKLAKE_RS.read_text()
    assert re.findall(r'const PLACEMENT_KIND_MAG: &str = "(\w+)";', src) == [KIND_MAG]
    assert re.findall(r'const PLACEMENT_KIND_LCG: &str = "(\w+)";', src) == [KIND_LCG]


def test_the_membership_fingerprint_answer_names_one_key_on_both_sides():
    src = (_DUCKLAKE_RS.parent / "flight_service" / "export.rs").read_text()
    library = (
        Path(__file__).resolve().parents[2]
        / "qiita-control-plane"
        / "src"
        / "qiita_control_plane"
        / "actions"
        / "library.py"
    ).read_text()
    assert 'json!({ "membership_fingerprint": fingerprint })' in src
    assert 'results[0].body.to_pybytes())["membership_fingerprint"]' in library


def test_the_lake_macro_names_the_run_statuses_as_placement_constants_does():
    from qiita_common.placement_constants import (
        PLACEMENT_RUN_STATUS_CURRENT,
        PLACEMENT_RUN_STATUS_STALE,
        PLACEMENT_RUN_STATUS_UNPLACED,
    )

    src = _DUCKLAKE_RS.read_text()
    for name, value in (
        ("CURRENT", PLACEMENT_RUN_STATUS_CURRENT),
        ("STALE", PLACEMENT_RUN_STATUS_STALE),
        ("UNPLACED", PLACEMENT_RUN_STATUS_UNPLACED),
    ):
        assert re.findall(rf'const PLACEMENT_RUN_{name}: &str = "(\w+)";', src) == [value]

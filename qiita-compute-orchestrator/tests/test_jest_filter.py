"""`workflows/assembly-placement/jest_filter.py`, the JEST image's driver, with JEST's
extension replaced by a recorder: what the driver hands JEST, and how it reads JEST's
answers back. JEST itself runs only in the image (its extension is x86-64 Linux)."""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

import duckdb
import pytest

_DRIVER = (
    Path(__file__).resolve().parents[2] / "workflows" / "assembly-placement" / "jest_filter.py"
)


def _load():
    spec = importlib.util.spec_from_file_location("jest_filter", _DRIVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Recorder:
    """JEST's `_CTree`: every contig passes the first filter; contig 3 fails the
    second; each genome's consensus is its first contig's first edge."""

    def __init__(self):
        self.maps: list[str] = []
        self.get_error: list[bool] = []

    def get_uncertainty_pvalue(self, lab, tree, placements, null, threads, out, fields, flag):
        return {p["n"][0]: 0.0 for p in placements}

    def subgenome_consensus(self, lab, tree, kept, threads, out, get_error, b, fields, mapper, c):
        self.maps.append(Path(mapper).read_text())
        self.get_error.append(get_error)
        first = {}
        for line in Path(mapper).read_text().splitlines():
            name, genome, _bp = line.split("\t")
            first.setdefault(genome, name)
        by_name = {p["n"][0]: p for p in kept}
        genomes = sorted(first)
        edges = [by_name[first[g]]["p"][0][0] for g in genomes]
        return {
            "consensus": [genomes, edges],
            "jplace": [{"n": [g], "p": [[e]]} for g, e in zip(genomes, edges, strict=True)],
        }

    def placement_stat_subgenome(
        self, lab, tree, kept, consensus, threads, out, fields, mapper, null
    ):
        self.maps.append(Path(mapper).read_text())
        return {p["n"][0]: (1.0 if p["n"][0] == "3" else 0.0) for p in kept}


@pytest.fixture
def run(tmp_path, monkeypatch):
    recorder = _Recorder()
    package = types.ModuleType("JEST")
    package._CTree = recorder
    monkeypatch.setitem(sys.modules, "JEST", package)
    monkeypatch.setitem(sys.modules, "JEST._CTree", recorder)

    # feature_idx, genome_idx, kind, bp, placed, edge
    contigs = [
        (1, 900, "MAG", 50_000, True, 7),
        (2, 900, "MAG", 20_000, True, 7),
        (3, 900, "MAG", 5_000, True, 9),
        (4, 901, "MAG", 70_000, True, 4),
        (5, 901, "MAG", 1_000, False, None),
        (6, 902, "LCG", 90_000, True, 2),
    ]
    with duckdb.connect() as con:
        con.execute(
            "CREATE TABLE s (feature_idx BIGINT, genome_idx BIGINT, kind VARCHAR, bp BIGINT,"
            " placed BOOLEAN)"
        )
        con.executemany("INSERT INTO s VALUES (?, ?, ?, ?, ?)", [c[:5] for c in contigs])
        con.execute(f"COPY s TO '{tmp_path}/status.parquet' (FORMAT PARQUET)")
        con.execute(
            "CREATE TABLE p (feature_idx BIGINT, edge_num BIGINT, likelihood DOUBLE,"
            " like_weight_ratio DOUBLE, distal_length DOUBLE, pendant_length DOUBLE,"
            " distance DOUBLE)"
        )
        con.executemany(
            "INSERT INTO p VALUES (?, ?, -1.0, 1.0, 0.1, 0.1, 0.1)",
            [(c[0], c[5]) for c in contigs if c[4]],
        )
        con.execute(f"COPY p TO '{tmp_path}/placements.parquet' (FORMAT PARQUET)")
    jest = tmp_path / "jest"
    jest.mkdir()
    (jest / "labelled.nwk").write_text("((a:1{0},b:1{1})E0:1{2});\n")
    (jest / "null.txt").write_text("1.0\n" * 100_000)
    (jest / "settings.json").write_text(json.dumps({"pre_alpha": 0.001, "post_alpha": 1e-5}))
    params = tmp_path / "params.json"
    params.write_text(
        json.dumps(
            {
                "inputs": {
                    "placements": str(tmp_path / "placements.parquet"),
                    "contig_status": str(tmp_path / "status.parquet"),
                    "jest_inputs": str(jest),
                }
            }
        )
    )
    out, work = tmp_path / "out", tmp_path / "work"
    out.mkdir()
    work.mkdir()
    _load().main(str(params), str(out), str(work), "2")
    return recorder, out / "jest_result"


def test_jest_weights_each_contig_by_its_length(run):
    """Both consensus calls get a genome map whose third column is each placed MAG
    contig's length: JEST's consensus weights. Dropping the column, or writing
    anything but the length, fails here."""
    recorder, _out = run
    expected = "1\t900\t50000\n2\t900\t20000\n3\t900\t5000\n4\t901\t70000\n"
    assert recorder.maps == [expected, expected]


def test_jest_consensus_skips_the_placement_error(run):
    """The driver turns off `subgenome_consensus`'s get_error (the comment at the call
    says why); turning it back on fails here."""
    recorder, _out = run
    assert recorder.get_error == [False]


def test_jest_results_are_matched_to_contigs_by_name(run):
    _recorder, out = run
    with duckdb.connect() as con:
        rows = con.execute(
            f"SELECT genome_idx, feature_idx, post_p, jest_pass FROM '{out}/filter.parquet'"
            " ORDER BY feature_idx"
        ).fetchall()
        consensus = con.execute(f"SELECT * FROM '{out}/consensus.parquet' ORDER BY ALL").fetchall()
    assert rows == [
        (900, 1, 0.0, True),
        (900, 2, 0.0, True),
        (900, 3, 1.0, False),
        (901, 4, 0.0, True),
    ]
    assert consensus == [(900, 7), (901, 4)]


def test_the_drivers_copies_are_the_constants_they_copy():
    """The image cannot import qiita_common or this package; a copy that drifts reads the
    wrong file or the wrong placement columns."""
    from qiita_common.assembly_constants import KIND_MAG
    from qiita_common.placement_constants import (
        JEST_CONSENSUS_FILE,
        JEST_FILTER_FILE,
        JEST_SETTINGS_FILE,
    )

    from qiita_compute_orchestrator.jobs._placement import CANDIDATE_COLUMNS
    from qiita_compute_orchestrator.krepp_build import JEST_LABELLED_TREE, JEST_NULL

    driver = _load()
    assert driver.KIND_MAG == KIND_MAG
    assert driver.SETTINGS_FILE == JEST_SETTINGS_FILE
    assert driver.FILTER_FILE == JEST_FILTER_FILE
    assert driver.CONSENSUS_FILE == JEST_CONSENSUS_FILE
    assert driver.LABELLED_TREE_FILE == Path(JEST_LABELLED_TREE).name
    assert driver.NULL_FILE == Path(JEST_NULL).name
    # JEST reads every placement column but `distance`.
    assert driver.FIELDS == [c for c in CANDIDATE_COLUMNS if c != "distance"]

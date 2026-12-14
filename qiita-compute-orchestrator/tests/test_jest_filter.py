"""`workflows/assembly-placement/jest_filter.py`, the JEST image's driver, with the JEST
command line replaced by a recorder: what the driver hands JEST, and how it reads JEST's
answers back. JEST itself runs only in the image (its extensions are x86-64 Linux)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import duckdb
import pytest

_DRIVER = (
    Path(__file__).resolve().parents[2] / "workflows" / "assembly-placement" / "jest_filter.py"
)
_TRIALS = 10_000_000
_PRE_ALPHA, _POST_ALPHA = 0.01, 1e-5


def _load():
    spec = importlib.util.spec_from_file_location("jest_filter", _DRIVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _option(args: list[str], name: str) -> str:
    return args[args.index(name) + 1]


def _write_tsv(path: Path, header: list[str], rows: list[list]) -> None:
    """A tab-separated file with a header, each value as Python's str() writes it (a
    flag reads `True` / `False`, as JEST writes it)."""
    with duckdb.connect() as conn:
        conn.execute(f"CREATE TABLE t ({', '.join(f'"{h}" VARCHAR' for h in header)})")
        if rows:
            conn.executemany(
                f"INSERT INTO t VALUES ({', '.join('?' * len(header))})",
                [[str(v) for v in row] for row in rows],
            )
        conn.execute(f"COPY t TO '{path}' (HEADER, DELIMITER '\t')")


def _read_map(path: Path) -> list[tuple[str, str]]:
    """The driver's genome map: (contig name, genome) per line, in file order."""
    with duckdb.connect() as conn:
        return conn.execute(
            "SELECT name, genome FROM read_csv(?, delim = '\t', header = false,"
            " columns = {'name': 'VARCHAR', 'genome': 'VARCHAR', 'bp': 'VARCHAR'})",
            [str(path)],
        ).fetchall()


class _Jest:
    """`JEST subgenome-consensus` as far as the driver reads it: contig 2 is flagged by
    the pre-consensus filter, contig 3 by the post-consensus one; each genome's consensus
    is its first contig's first edge. Rows are written in reverse name order, so a
    driver that matched them by position would mislabel them. The keyword arguments
    break one thing each: `drop_pre` / `drop_post` leave a contig out of a filter's
    file, `flag` is what contig 1's pre-consensus `filtered` reads, and `extra_consensus`
    adds a consensus row for a genome."""

    def __init__(
        self,
        drop_pre: str | None = None,
        drop_post: str | None = None,
        flag: str | None = None,
        extra_consensus: str | None = None,
    ):
        self.args: list[str] = []
        self.map = ""
        self.jplace: dict = {}
        self.drop_pre, self.drop_post = drop_pre, drop_post
        self.flag, self.extra_consensus = flag, extra_consensus

    def __call__(self, args: list[str]) -> None:
        self.args = args
        self.map = Path(_option(args, "-g")).read_text()
        rows = _read_map(Path(_option(args, "-g")))
        jplace = Path(_option(args, "-i"))
        self.jplace = json.loads(jplace.read_text())
        out = Path(_option(args, "-o"))
        stem = jplace.stem
        genome = dict(rows)
        names = sorted((p["n"][0] for p in self.jplace["placements"]), reverse=True)
        _write_tsv(
            out / f"{stem}_preconsensus_filter.tsv",
            ["query", "group", "mean_distance", "null_percentile", "filtered"],
            [
                [
                    n,
                    genome[n],
                    0.1,
                    0.5 if n == "2" else 0.0,
                    self.flag if n == "1" and self.flag else n == "2",
                ]
                for n in names
                if n != self.drop_pre
            ],
        )
        _write_tsv(
            out / f"{stem}_postconsensus_filter.tsv",
            ["query", "group", "mean_distance", "null_percentile", "filtered"],
            [
                [n, genome[n], 0.1, 0.25 if n == "3" else 0.0, n == "3"]
                for n in names
                if n != "2" and n != self.drop_post
            ],
        )
        first: dict[str, str] = {}
        for name, g in rows:
            first.setdefault(g, name)
        by_name = {p["n"][0]: p for p in self.jplace["placements"]}
        _write_tsv(
            out / f"{stem}_subgenome_consensus.tsv",
            ["group", "consensus_label", "edge_num", "distal_length"],
            [[g, "x", by_name[first[g]]["p"][0][0], 0.1] for g in sorted(first, reverse=True)]
            + ([[self.extra_consensus, "x", 1, 0.1]] if self.extra_consensus else []),
        )


def _inputs(tmp_path: Path) -> Path:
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
    (jest / "settings.json").write_text(
        json.dumps({"pre_alpha": _PRE_ALPHA, "post_alpha": _POST_ALPHA, "trials": _TRIALS})
    )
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
    return params


def _main(tmp_path: Path, monkeypatch, jest: _Jest) -> Path:
    params = _inputs(tmp_path)
    driver = _load()
    monkeypatch.setattr(driver, "run_jest", jest)
    out, work = tmp_path / "out", tmp_path / "work"
    out.mkdir()
    work.mkdir()
    driver.main(str(params), str(out), str(work), "2")
    return out / "jest_result"


@pytest.fixture
def run(tmp_path, monkeypatch):
    jest = _Jest()
    return jest, _main(tmp_path, monkeypatch, jest)


def test_jest_weights_each_contig_by_its_length(run):
    """The genome map's third column is each placed MAG contig's length: JEST's
    consensus weights. Dropping the column, or writing anything but the length, fails
    here. The LCG and the unplaced MAG contig are not handed to JEST."""
    jest, _out = run
    assert jest.map == "1\t900\t50000\n2\t900\t20000\n3\t900\t5000\n4\t901\t70000\n"
    assert sorted(p["n"][0] for p in jest.jplace["placements"]) == ["1", "2", "3", "4"]
    assert jest.jplace["tree"] == "((a:1{0},b:1{1})E0:1{2});"


def test_jest_is_run_with_the_builds_nulls_and_the_minted_settings(run, tmp_path):
    """JEST refuses a null whose trial count differs from `--trials`; the count is the
    build's, from settings.json. The post-consensus filter is on."""
    jest, _out = run
    jest_dir = tmp_path / "jest"
    assert jest.args[0] == "subgenome-consensus"
    assert _option(jest.args, "--trials") == str(_TRIALS)
    assert _option(jest.args, "--pre-null-path") == str(jest_dir / "pre_null.json")
    assert _option(jest.args, "--post-null-path") == str(jest_dir / "post_null.json")
    assert float(_option(jest.args, "--pre-alpha")) == _PRE_ALPHA
    assert float(_option(jest.args, "--post-alpha")) == _POST_ALPHA
    assert "--post-filter" in jest.args


def test_jest_results_are_matched_to_contigs_by_name(run):
    """Contig 2 failed the first filter (no post percentile), contig 3 the second."""
    _jest, out = run
    with duckdb.connect() as con:
        rows = con.execute(
            f"SELECT genome_idx, feature_idx, pre_p, post_p, jest_pass FROM '{out}/filter.parquet'"
            " ORDER BY feature_idx"
        ).fetchall()
        consensus = con.execute(f"SELECT * FROM '{out}/consensus.parquet' ORDER BY ALL").fetchall()
    assert rows == [
        (900, 1, 0.0, 0.0, True),
        (900, 2, 0.5, None, False),
        (900, 3, 0.0, 0.25, False),
        (901, 4, 0.0, 0.0, True),
    ]
    assert consensus == [(900, 7), (901, 4)]


@pytest.mark.parametrize(
    ("jest", "message"),
    [
        (_Jest(drop_post="4"), "no post-consensus score"),
        (_Jest(drop_pre="4"), "pre-consensus filter does not cover"),
        (_Jest(flag="yes"), "has filtered='yes'"),
        (_Jest(extra_consensus="902"), "consensus for genome '902', which has no contig"),
        (_Jest(extra_consensus="900"), "more than one consensus"),
    ],
)
def test_jest_output_the_driver_cannot_match_is_refused(tmp_path, monkeypatch, jest, message):
    """Each break in what JEST hands back stops the step rather than writing rows for
    the wrong contigs or genomes; genome 902 is the LCG, never handed to JEST."""
    with pytest.raises(SystemExit, match=message):
        _main(tmp_path, monkeypatch, jest)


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
    from qiita_compute_orchestrator.krepp_build import (
        JEST_LABELLED_TREE,
        JEST_POST_NULL,
        JEST_PRE_NULL,
    )

    driver = _load()
    assert driver.KIND_MAG == KIND_MAG
    assert driver.SETTINGS_FILE == JEST_SETTINGS_FILE
    assert driver.FILTER_FILE == JEST_FILTER_FILE
    assert driver.CONSENSUS_FILE == JEST_CONSENSUS_FILE
    assert driver.LABELLED_TREE_FILE == Path(JEST_LABELLED_TREE).name
    assert driver.PRE_NULL_FILE == Path(JEST_PRE_NULL).name
    assert driver.POST_NULL_FILE == Path(JEST_POST_NULL).name
    # JEST reads every placement column but `distance`.
    assert driver.FIELDS == [c for c in CANDIDATE_COLUMNS if c != "distance"]

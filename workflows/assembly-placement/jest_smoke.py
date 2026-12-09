"""The jest_filter image's %test: jest_filter.py end to end with the image's JEST, on a
four-tip tree, so a JEST that names its output files or columns otherwise, or writes
`filtered` otherwise, fails the image build rather than a placement.

Two MAGs: genome 1's three contigs sit on one edge; genome 2's contig 21 is split
evenly between two far edges, so the pre-consensus filter flags it (null percentile
above alpha), while contig 22 sits on one edge. Asserts every placed contig has a row,
contig 21 does not pass and has no post-consensus percentile, and each genome has a
consensus.

Also asserts each null comes out byte for byte the same when made again on another
thread count: reference-index-register's retry accepts a null already in the build only
when it is the one the step made (`krepp_index_register.place_nulls`). And asserts the
driver's JEST run leaves the nulls it is given as they were (bytes, inode, mtime):
`contig_place` hands them over as hard links to the build's sealed master copy.

Run as `python3 jest_smoke.py <work dir>`, with `JEST` on PATH.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb

TREE = "((a:1{0},b:1{1})E0:1{2},(c:1{3},d:1{4})E1:1{5}){6};"
TRIALS = 1000
# feature_idx -> (genome_idx, [(edge, like_weight_ratio)])
CONTIGS = {
    11: (1, [(0, 1.0)]),
    12: (1, [(0, 1.0)]),
    13: (1, [(0, 1.0)]),
    21: (2, [(0, 0.5), (4, 0.5)]),
    22: (2, [(3, 1.0)]),
}


def main(work_dir: str) -> None:
    work = Path(work_dir)
    jest = work / "jest_inputs"
    jest.mkdir(parents=True)
    (jest / "labelled.nwk").write_text(TREE + "\n")
    again = work / "again"
    again.mkdir()
    for command, name in (
        ("random-placement-uncertainty", "pre_null.json"),
        ("random-placement-dispersion", "post_null.json"),
    ):
        for out, threads in ((jest, "1"), (again, "2")):
            subprocess.run(
                ["JEST", command, "-t", str(jest / "labelled.nwk"), "-o", str(out / name),
                 "--trials", str(TRIALS), "-rp", "10", "-n", threads],
                check=True,
            )  # fmt: skip
        assert (jest / name).read_bytes() == (again / name).read_bytes(), name
    (jest / "settings.json").write_text(
        json.dumps({"pre_alpha": 0.05, "post_alpha": 0.05, "trials": TRIALS})
    )
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE s (feature_idx BIGINT, genome_idx BIGINT, kind VARCHAR, bp BIGINT,"
        " placed BOOLEAN)"
    )
    conn.executemany(
        "INSERT INTO s VALUES (?, ?, 'MAG', 10000, true)",
        [(f, g) for f, (g, _) in CONTIGS.items()],
    )
    conn.execute(f"COPY s TO '{work}/status.parquet' (FORMAT PARQUET)")
    conn.execute(
        "CREATE TABLE p (feature_idx BIGINT, edge_num BIGINT, likelihood DOUBLE,"
        " like_weight_ratio DOUBLE, distal_length DOUBLE, pendant_length DOUBLE)"
    )
    conn.executemany(
        "INSERT INTO p VALUES (?, ?, -1.0, ?, 0.5, 0.1)",
        [(f, e, w) for f, (_, edges) in CONTIGS.items() for e, w in edges],
    )
    conn.execute(f"COPY p TO '{work}/placements.parquet' (FORMAT PARQUET)")
    params = work / "params.json"
    params.write_text(
        json.dumps(
            {
                "inputs": {
                    "placements": str(work / "placements.parquet"),
                    "contig_status": str(work / "status.parquet"),
                    "jest_inputs": str(jest),
                }
            }
        )
    )
    nulls = {
        name: ((jest / name).read_bytes(), (jest / name).stat().st_ino, (jest / name).stat().st_mtime_ns)
        for name in ("pre_null.json", "post_null.json")
    }  # fmt: skip
    (work / "out").mkdir()
    (work / "jest_work").mkdir()
    driver = Path(__file__).with_name("jest_filter.py")
    subprocess.run(
        [
            sys.executable,
            str(driver),
            str(params),
            str(work / "out"),
            str(work / "jest_work"),
            "1",
        ],
        check=True,
    )
    for name, before in nulls.items():
        after = (
            (jest / name).read_bytes(),
            (jest / name).stat().st_ino,
            (jest / name).stat().st_mtime_ns,
        )
        assert after == before, f"the driver's JEST run changed {name}"  # fmt: skip
    result = work / "out" / "jest_result"
    rows = {
        f: (post_p, passed)
        for f, post_p, passed in conn.execute(
            f"SELECT feature_idx, post_p, jest_pass FROM '{result}/filter.parquet'"
        ).fetchall()
    }
    assert set(rows) == set(CONTIGS), rows
    assert rows[21] == (None, False), rows[21]
    consensus = conn.execute(
        f"SELECT genome_idx FROM '{result}/consensus.parquet' ORDER BY 1"
    ).fetchall()
    assert consensus == [(1,), (2,)], consensus
    print(f"jest_smoke: ok {rows}")


if __name__ == "__main__":
    main(*sys.argv[1:])

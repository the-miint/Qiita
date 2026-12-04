"""JEST's outlier filters over each MAG's contig placements, inside the
assembly-placement `jest_filter` container.

Reads, from params.json inputs:

- `placements`: `contig_place`'s Parquet of every candidate edge of every placed
  contig (`feature_idx`, `edge_num`, `likelihood`, `like_weight_ratio`,
  `distal_length`, `pendant_length`, ...).
- `contig_status`: one row per subject contig (`feature_idx`, `genome_idx`, `kind`,
  `bp`, `placed`).
- `jest_inputs`: a directory holding `labelled.nwk` (the build's tree with JEST's
  clade labels), `null.txt` (its null distribution) and `settings.json`
  (`pre_alpha`, `post_alpha`), written by `contig_place` from the build and from
  `qiita_common.placement_constants`.

Runs JEST's three calls on the MAG contigs that the index placed: the pre-consensus
uncertainty p-values, the consensus of each MAG over the contigs that pass the first
filter, and the post-consensus p-values of those contigs. p-values are matched to
contigs by name, never by position in what JEST returns; each consensus is matched to
its MAG by the genome name it carries. A contig passes
when its pre-consensus p is at most `pre_alpha` and its post-consensus p at most
`post_alpha`. The cap is not applied here; `njoin_place` applies it.

Writes `$QIITA_OUTPUT_PATH/jest_result/`:

- `filter.parquet`: `genome_idx`, `feature_idx`, `pre_p`, `post_p` (NULL when the
  contig failed the first filter, which is where JEST stops for it), `jest_pass`,
  one row per placed MAG contig.
- `consensus.parquet`: `genome_idx`, `jest_consensus_edge`, one row per MAG that JEST gave a
  consensus.

Contig names handed to JEST are `feature_idx` as text and genome names
`genome_idx` as text; JEST takes names as strings.

Run as `python3 jest_filter.py <params.json> <output dir> <work dir> <threads>`; JEST's
own report files go to the work dir.
"""

from __future__ import annotations

import json
import re
import sys
from collections import defaultdict
from pathlib import Path

import duckdb

FIELDS = [
    "edge_num",
    "likelihood",
    "like_weight_ratio",
    "distal_length",
    "pendant_length",
]
KIND_MAG = "MAG"
# The input and output files' names. This image cannot import qiita_common; a test
# pins each to the constant it copies.
SETTINGS_FILE = "settings.json"
LABELLED_TREE_FILE = "labelled.nwk"
NULL_FILE = "null.txt"
FILTER_FILE = "filter.parquet"
CONSENSUS_FILE = "consensus.parquet"


def _write(conn, rows, columns, path: Path) -> None:
    cols = ", ".join(f"{name} {sqltype}" for name, sqltype in columns)
    conn.execute(f"CREATE OR REPLACE TEMP TABLE out ({cols})")
    if rows:
        conn.executemany(
            f"INSERT INTO out VALUES ({', '.join('?' for _ in columns)})", rows
        )
    conn.execute(f"COPY out TO '{path}' (FORMAT PARQUET)")


def main(params_path: str, out_root: str, work_dir: str, threads: str) -> None:
    # Imported here so the module's helpers load without JEST, whose extension
    # exists only for x86-64 Linux.
    from JEST import _CTree as CTree

    inputs = json.loads(Path(params_path).read_text())["inputs"]
    jest_dir = Path(inputs["jest_inputs"])
    settings = json.loads((jest_dir / SETTINGS_FILE).read_text())
    pre_alpha, post_alpha = float(settings["pre_alpha"]), float(settings["post_alpha"])
    out = Path(out_root) / "jest_result"
    out.mkdir(parents=True, exist_ok=False)
    work = Path(work_dir)

    conn = duckdb.connect()
    conn.execute(
        "CREATE TEMP TABLE mag_contig AS SELECT feature_idx, genome_idx, bp"
        " FROM read_parquet(?) WHERE kind = ? AND placed",
        [inputs["contig_status"], KIND_MAG],
    )
    genome = {
        str(f): str(g)
        for f, g in conn.execute(
            "SELECT feature_idx, genome_idx FROM mag_contig"
        ).fetchall()
    }
    rows = conn.execute(
        f"SELECT p.feature_idx, {', '.join('p.' + f for f in FIELDS)}"
        " FROM read_parquet(?) p SEMI JOIN mag_contig s USING (feature_idx)"
        " ORDER BY p.feature_idx, p.edge_num",
        [inputs["placements"]],
    ).fetchall()
    by_contig: dict[str, list[list]] = defaultdict(list)
    for feature_idx, edge, *values in rows:
        by_contig[str(feature_idx)].append([int(edge), *(float(v) for v in values)])
    if set(by_contig) != set(genome):
        raise SystemExit(
            f"jest_filter: {len(genome)} placed MAG contigs in contig_status,"
            f" {len(by_contig)} with placements"
        )

    filter_rows: list[tuple] = []
    consensus_rows: list[tuple] = []
    if by_contig:
        placements = [{"p": v, "n": [k]} for k, v in by_contig.items()]
        # JEST's genome map: one `contig<TAB>genome<TAB>length` line per contig, no
        # header. JEST groups the contigs of a genome by the second column and weights
        # each contig in the genome's consensus by the third, its length in bases (the
        # JEST developers' setting for the filter Qiita runs).
        mapper = work / "genome_map.tsv"
        quoted = str(mapper).replace("'", "''")
        conn.execute(
            "COPY (SELECT feature_idx, genome_idx, bp FROM mag_contig ORDER BY feature_idx)"
            f" TO '{quoted}' (FORMAT CSV, DELIMITER '\t', HEADER false)"
        )
        null = [float(line) for line in (jest_dir / NULL_FILE).read_text().split()]
        if len(null) * min(pre_alpha, post_alpha) < 1:
            raise SystemExit(
                f"jest_filter: a null of {len(null)} values cannot resolve the alphas"
            )
        labelled = (jest_dir / LABELLED_TREE_FILE).read_text().strip()
        tree = re.sub(r"{[0-9]+}", "", labelled)
        n_threads = int(threads)

        pre = CTree.get_uncertainty_pvalue(
            labelled,
            tree,
            placements,
            null,
            n_threads,
            str(work / "pre_uncertainty.txt"),
            FIELDS,
            True,
        )
        if set(pre) != set(by_contig):
            raise SystemExit(
                "jest_filter: the pre-consensus p-values do not cover the placements"
            )
        kept = [p for p in placements if pre[p["n"][0]] <= pre_alpha]
        post: dict[str, float] = {}
        if kept:
            res = CTree.subgenome_consensus(
                labelled,
                tree,
                kept,
                n_threads,
                str(work / "subgenome_error.txt"),
                # get_error: off. Nothing reads its error file, and JEST 0.3.2 computes
                # it inside an `omp critical` block that copies the whole tree for each
                # placement node, which serializes the threads. Measured on a
                # 100,000-tip synthetic tree, 4 threads: 234.7 s with it, 46.1 s
                # without, consensus and filter identical.
                False,
                False,
                FIELDS,
                str(mapper),
                False,
            )
            post = CTree.placement_stat_subgenome(
                labelled,
                tree,
                kept,
                dict(zip(res["consensus"][0], res["consensus"][1])),
                n_threads,
                str(work / "subgenome_stats.txt"),
                FIELDS,
                str(mapper),
                null,
            )
            if set(post) != {p["n"][0] for p in kept}:
                raise SystemExit(
                    "jest_filter: the post-consensus p-values do not cover the contigs kept"
                )
            consensus_rows = [
                (int(x["n"][0]), int(x["p"][0][0])) for x in res["jplace"]
            ]
        for name in by_contig:
            pre_p = float(pre[name])
            post_p = float(post[name]) if name in post else None
            passed = pre_p <= pre_alpha and post_p is not None and post_p <= post_alpha
            filter_rows.append((int(genome[name]), int(name), pre_p, post_p, passed))

    _write(
        conn,
        filter_rows,
        [
            ("genome_idx", "BIGINT"),
            ("feature_idx", "BIGINT"),
            ("pre_p", "DOUBLE"),
            ("post_p", "DOUBLE"),
            ("jest_pass", "BOOLEAN"),
        ],
        out / FILTER_FILE,
    )
    _write(
        conn,
        consensus_rows,
        [("genome_idx", "BIGINT"), ("jest_consensus_edge", "BIGINT")],
        out / CONSENSUS_FILE,
    )
    print(
        f"jest_filter: {len(by_contig)} placed MAG contigs, {sum(r[4] for r in filter_rows)}"
        f" pass, consensus for {len(consensus_rows)} MAGs",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main(*sys.argv[1:])

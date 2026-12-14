"""JEST's outlier filters over each MAG's contig placements, inside the
assembly-placement `jest_filter` container.

Reads, from params.json inputs:

- `placements`: `contig_place`'s Parquet of every candidate edge of every placed
  contig (`feature_idx`, `edge_num`, `likelihood`, `like_weight_ratio`,
  `distal_length`, `pendant_length`, ...).
- `contig_status`: one row per subject contig (`feature_idx`, `genome_idx`, `kind`,
  `bp`, `placed`).
- `jest_inputs`: a directory holding `labelled.nwk` (the build's tree with JEST's
  edge numbers and clade labels), JEST's two nulls for that tree (`pre_null.json`,
  `post_null.json`) and `settings.json` (`pre_alpha`, `post_alpha`, and `trials`, the
  nulls' trial count). `contig_place` hard-links the first three from the build's
  master copy, which this step reads and does not change, and writes `settings.json`
  from `qiita_common.placement_constants`.

Runs `JEST subgenome-consensus` once over the MAG contigs that the index placed, as a
jplace whose tree is `labelled.nwk`, with a genome map that weights each contig by its
length, method `exponential_mode` and `--keep-all-if-empty`: the pre-consensus filter,
each MAG's consensus over the contigs that pass it, and the post-consensus filter of
those contigs against that consensus (not refitted). When the pre-consensus filter
fails every contig of a MAG, `--keep-all-if-empty` keeps them all: JEST reports them
not flagged, scores them in the post-consensus filter, and gives the MAG a consensus.
JEST reports, per contig and filter, the null percentile and whether it flagged the
contig: a percentile above the alpha flags it, except where `--keep-all-if-empty` keeps
a MAG's contigs. Results are matched to contigs by name and each
consensus to its MAG by the genome name, never by position. A contig passes when
neither filter flagged it. The cap is not applied here; `njoin_place` applies it.

Writes `$QIITA_OUTPUT_PATH/jest_result/`:

- `filter.parquet`: `genome_idx`, `feature_idx`, `pre_p`, `post_p` (the pre and post
  null percentiles; `post_p` NULL when the pre-consensus filter flagged the contig),
  `jest_pass`, one row per placed MAG contig.
- `consensus.parquet`: `genome_idx`, `jest_consensus_edge`, one row per MAG that JEST gave a
  consensus.

Contig names handed to JEST are `feature_idx` as text and genome names
`genome_idx` as text; JEST takes names as strings.

Run as `python3 jest_filter.py <params.json> <output dir> <work dir> <threads>`; JEST's
own report files go to the work dir.
"""

from __future__ import annotations

import json
import subprocess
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
# The input and output files' names. This image cannot import qiita_common or the
# orchestrator; a test pins each to the constant it copies.
SETTINGS_FILE = "settings.json"
LABELLED_TREE_FILE = "labelled.nwk"
PRE_NULL_FILE = "pre_null.json"
POST_NULL_FILE = "post_null.json"
FILTER_FILE = "filter.parquet"
CONSENSUS_FILE = "consensus.parquet"
# The jplace handed to JEST; JEST names its outputs after it (`<stem>_<file>`).
JPLACE_STEM = "placements"
PRE_TSV = f"{JPLACE_STEM}_preconsensus_filter.tsv"
POST_TSV = f"{JPLACE_STEM}_postconsensus_filter.tsv"
CONSENSUS_TSV = f"{JPLACE_STEM}_subgenome_consensus.tsv"


def run_jest(args: list[str]) -> None:
    """Run the JEST command line; its output goes to the step's log."""
    subprocess.run(["JEST", *args], check=True)


def _write(conn, rows, columns, path: Path) -> None:
    cols = ", ".join(f"{name} {sqltype}" for name, sqltype in columns)
    conn.execute(f"CREATE OR REPLACE TEMP TABLE out ({cols})")
    if rows:
        conn.executemany(
            f"INSERT INTO out VALUES ({', '.join('?' for _ in columns)})", rows
        )
    conn.execute(f"COPY out TO '{path}' (FORMAT PARQUET)")


def _read_tsv(conn, path: Path, columns: list[str]) -> list[tuple]:
    if not path.is_file():
        raise SystemExit(f"jest_filter: JEST wrote no {path.name}")
    return conn.execute(
        f"SELECT {', '.join(columns)} FROM read_csv(?, delim='\t', header=true, all_varchar=true)",
        [str(path)],
    ).fetchall()


def _flag(value: str, what: str) -> bool:
    if value not in ("True", "False"):
        raise SystemExit(f"jest_filter: {what} has filtered={value!r}")
    return value == "True"


def main(params_path: str, out_root: str, work_dir: str, threads: str) -> None:
    inputs = json.loads(Path(params_path).read_text())["inputs"]
    jest_dir = Path(inputs["jest_inputs"])
    settings = json.loads((jest_dir / SETTINGS_FILE).read_text())
    pre_alpha, post_alpha = float(settings["pre_alpha"]), float(settings["post_alpha"])
    trials = int(settings["trials"])
    if trials * min(pre_alpha, post_alpha) < 1:
        raise SystemExit(
            f"jest_filter: a null of {trials} trials cannot resolve the alphas"
        )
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
        jplace = work / f"{JPLACE_STEM}.jplace"
        jplace.write_text(
            json.dumps(
                {
                    "tree": (jest_dir / LABELLED_TREE_FILE).read_text().strip(),
                    "placements": [{"p": v, "n": [k]} for k, v in by_contig.items()],
                    "fields": FIELDS,
                    "version": 3,
                    "metadata": {"invocation": "qiita assembly-placement jest_filter"},
                }
            )
        )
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
        run_jest(
            [
                "subgenome-consensus",
                "-i", str(jplace),
                "-w",
                "-o", str(work),
                "-g", str(mapper),
                "-n", str(int(threads)),
                "--trials", str(trials),
                "--pre-null-path", str(jest_dir / PRE_NULL_FILE),
                "--post-null-path", str(jest_dir / POST_NULL_FILE),
                "--method", "exponential_mode",
                "--keep-all-if-empty",
                "--post-filter",
                "--pre-alpha", repr(pre_alpha),
                "--post-alpha", repr(post_alpha),
            ]
        )  # fmt: skip

        pre = {q: (float(p), _flag(f, f"pre {q}")) for q, p, f in _read_tsv(
            conn, work / PRE_TSV, ["query", "null_percentile", "filtered"])}  # fmt: skip
        if set(pre) != set(by_contig):
            raise SystemExit(
                "jest_filter: the pre-consensus filter does not cover the placements"
            )
        post = {q: (float(p), _flag(f, f"post {q}")) for q, p, f in _read_tsv(
            conn, work / POST_TSV, ["query", "null_percentile", "filtered"])}  # fmt: skip
        missing = sorted(
            q for q, (_, flagged) in pre.items() if not flagged and q not in post
        )
        if missing:
            raise SystemExit(
                f"jest_filter: {len(missing)} contigs passed the pre-consensus filter and have"
                f" no post-consensus score, e.g. {missing[:5]}"
            )
        if not set(post) <= set(by_contig):
            raise SystemExit(
                "jest_filter: the post-consensus filter names contigs not placed"
            )
        groups = set(genome.values())
        for group, edge in _read_tsv(
            conn, work / CONSENSUS_TSV, ['"group"', "edge_num"]
        ):
            if group not in groups:
                raise SystemExit(
                    f"jest_filter: a consensus for genome {group!r}, which has no contig"
                )
            consensus_rows.append((int(group), int(edge)))
        if len({g for g, _ in consensus_rows}) != len(consensus_rows):
            raise SystemExit("jest_filter: more than one consensus for a genome")
        for name in by_contig:
            pre_p, pre_flagged = pre[name]
            post_p, post_flagged = (None, None) if pre_flagged else post[name]
            passed = not pre_flagged and not post_flagged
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

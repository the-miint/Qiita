"""Shared test constants and builders for qiita-compute-orchestrator."""

import gzip
import json
import shutil
from pathlib import Path

import duckdb

# Canonical test sequences shared across hash and load job tests.
TEST_SEQUENCES = {
    "seq1": "ATCGATCGATCG",
    "seq2": "GCTAGCTAGCTA",
    "seq3": "AAATTTTCCCGGG",
    "seq4": "TTTTAAAACCCC",
    "seq5": "GGGGCCCCAAAA",
}


def write_fasta(path: Path, records: list[tuple[str, str]]) -> Path:
    """Write `(read_id, sequence)` records as FASTA at `path`, gzipped when it ends
    in `.gz`, creating its directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "".join(f">{read_id}\n{seq}\n" for read_id, seq in records)
    if path.suffix == ".gz":
        with gzip.open(path, "wt") as fh:
            fh.write(text)
    else:
        path.write_text(text)
    return path


def write_chunked_blob_upload(dest: Path, payload: bytes) -> Path:
    """Write the `(chunk_index INTEGER, chunk_data BLOB)` Parquet the data
    plane's DoPut writer produces for a chunked-BLOB upload.

    Two chunks, inserted out of order, so a reassembly that ignores
    `chunk_index` and takes row order produces the wrong bytes rather than
    passing by luck. Every step that resolves a `*_upload_idx` handle meets
    this shape, so the well-formed envelope is built here rather than per test
    module. `test_blob_input` writes two deliberately malformed ones inline
    (no chunks; a NULL `chunk_data`) — those are the shapes under test there,
    not copies of this.
    """
    half = max(1, len(payload) // 2)
    with duckdb.connect(":memory:") as conn:
        conn.execute("CREATE TABLE up (chunk_index INTEGER, chunk_data BLOB)")
        conn.execute("INSERT INTO up VALUES (1, ?), (0, ?)", [payload[half:], payload[:half]])
        conn.execute(f"COPY up TO '{dest}' (FORMAT PARQUET)")
    return dest


# `plan()` is applied by the CP as a down-size only while it is below the step's
# YAML baseline (runner/_dispatch.py), so the allocation a shard actually gets is
# the hint clamped at that baseline. Read from the workflow rather than restated in
# each test: a baseline raised in the YAML has to move both index builders' clamps,
# and a literal in either would keep passing against the old one.
def shard_yaml_baseline_gb(step_name: str) -> int:
    """`build-shard-index`'s declared `mem_gb` for `step_name`.

    Also asserts the step has escalation headroom under the action ceiling, because
    the callers' clamp elides that term: `_resolve_step_resources` applies the hint
    only when `hint < resolved < ceiling`, and it coincides with a plain
    `hint < baseline` only while the baseline sits under the ceiling. Closing that
    gap in the YAML would make the tests' clamp diverge from production silently.
    """
    import yaml

    repo_root = Path(__file__).resolve().parents[2]
    data = yaml.safe_load((repo_root / "workflows/build-shard-index/1.0.0.yaml").read_text())
    for step in data["steps"]:
        if step.get("step") == step_name:
            mem_gb = step["baseline_resources"]["mem_gb"]
            ceiling = data["action_ceiling"]["mem_gb"]
            assert mem_gb < ceiling, (
                f"build-shard-index {step_name} baseline mem_gb={mem_gb} has no headroom "
                f"under ceiling={ceiling}; the down-size would not apply at all and the "
                "callers' clamp no longer matches runner/_dispatch.py"
            )
            return mem_gb
    raise AssertionError(f"build-shard-index declares no {step_name} step")


# The backbone of the conftest `krepp_built_index` fixture; the index numbers its edges
# edge_id = node_index, as Qiita numbers an undecorated tree.
KREPP_TREE_NEWICK = "((g0:1,g1:1):1,(g2:1,g3:1):1);\n"


def krepp_genomes() -> dict[str, str]:
    """The four genomes the conftest `krepp_built_index` index is built from: tips g0..g3
    of KREPP_TREE_NEWICK, 20 kb each, random with a fixed seed."""
    import random

    rng = random.Random(1)
    return {f"g{i}": "".join(rng.choice("ACGT") for _ in range(20000)) for i in range(4)}


def write_jest_nulls(folder: Path, trials: int = 3, *, flat: bool = False) -> None:
    """JEST's two filter nulls, as far as registration reads them: each file's
    `format`, its `trials` and one score per trial. In a build folder's `jest/`, or with
    `flat` directly in `folder` with the version file, as the jest_nulls step writes
    them (JEST_VERSION, as `JEST --version` prints it)."""
    from qiita_common.placement_constants import JEST_VERSION

    from qiita_compute_orchestrator.krepp_build import JEST_NULL_FORMATS, JEST_VERSION_FILE

    for rel, fmt in JEST_NULL_FORMATS.items():
        path = folder / Path(rel).name if flat else folder / rel
        path.write_text(json.dumps({"format": fmt, "trials": trials, "scores": [0.1] * trials}))
    if flat:
        (folder / JEST_VERSION_FILE).write_text(f"JEST {JEST_VERSION}\n")


# JEST's labeled tree for the krepp index the conftest builds: KREPP_TREE_NEWICK with the
# edge numbers krepp writes.
KREPP_JEST_LABELLED = "((g0:1{0},g1:1{1}):1{2},(g2:1{3},g3:1{4}):1{5}){6};\n"


def place_krepp_build(index: Path, folder: Path) -> Path:
    """A krepp build folder as an operator places it: `index` copied to `index/`, and
    `jest/labelled.nwk`."""
    from qiita_compute_orchestrator.krepp_build import JEST_LABELLED_TREE

    shutil.copytree(index, folder / "index")
    (folder / "jest").mkdir()
    (folder / JEST_LABELLED_TREE).write_text(KREPP_JEST_LABELLED)
    return folder


# Read ids that miint's `read_fastx(interleaved_shuffled := true)` refuses, each as
# (pytest id, the file's read ids in order, a fragment of miint's message). The miint
# contract test pins the exception class these raise, and fastq_to_parquet's tests
# that the job fails them as bad input.
INTERLEAVED_IDS_MIINT_REFUSES = [
    ("bare", ["a1", "a1"], "does not end in /1 or /2"),
    (
        "casava-1.8",
        ["M1:1:FC:1:1:1:1 1:N:0:ACGT", "M1:1:FC:1:1:1:1 2:N:0:ACGT"],
        "does not end in /1 or /2",
    ),
    ("repeat-while-waiting", ["p1/1", "p1/1", "p1/2"], "appears more than once"),
]


def fastq_text(read_ids: list[str]) -> str:
    """A FASTQ of one four-base record per id, in the order given."""
    return "".join(f"@{read_id}\nACGT\n+\nIIII\n" for read_id in read_ids)

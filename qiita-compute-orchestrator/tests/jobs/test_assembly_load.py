"""Tests for the assembly_load native job.

Calls execute() directly. Synthesizes assembly_hash's outputs (manifest,
hash-keyed assembly_chunks, bin_map) + mint-features' feature_map + the container
CheckM / DAS_Tool TSVs, and asserts the four DuckLake-shape staging Parquets:
assembled_sequence (reused reference_load writer), assembled_sequence_chunks
(reused writer, re-keyed to feature_idx), assembly_membership (the DuckLake copy),
and bin_quality (CSV-read). No FASTA and no real hashing here — fixtures carry the
sequence_hash/feature_idx directly so the test isolates the re-key + lift logic.
"""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path
from uuid import UUID

import duckdb
import pytest
from qiita_common.assembly_constants import (
    CONTIG_ATTRIBUTE_COLUMNS,
    CONTIG_ATTRIBUTES_FILE,
)
from qiita_common.chunking import reassemble_chunks_expr

# Three contigs across two bins, one circular genome, and one unbinned-residue
# contig, keyed by assembly_hash's synthetic `kind:bin_id:sequence_index`. bin.1 has
# two contigs; bin.2's contig shares bin.1's first contig's bytes (same hash -> same
# feature_idx) to exercise the distinct-membership / dedup path. The LCG and UNBINNED
# rows carry their own contig id as bin_id, the shape assembly_hash emits. CheckM
# scores each class in its own table pair, and the UNBINNED pair covers only the
# residue above the length cut — so a fixture may carry an UNBINNED membership with
# no quality row, which is the production shape.
_SEQUENCES = {
    "LCG:circ1:1": ("AAAACCCCGGGGTTTT", 100),
    "MAG:bin.1:1": ("ACGTACGTACGTACGT", 200),
    "MAG:bin.1:2": ("TTTTGGGGCCCCAAAA", 300),
    "MAG:bin.2:1": ("ACGTACGTACGTACGT", 200),  # identical bytes to bin.1's first
    "UNBINNED:ctgU:1": ("GGGGCCCCAAAATTTT", 400),
}


def _hash(seq: str) -> UUID:
    return UUID(hashlib.md5(seq.encode()).hexdigest())


def _bin_kind(read_id: str) -> tuple[str, str]:
    """`kind:bin_id:sequence_index` -> (kind, bin_id). Neither `kind` nor
    `sequence_index` holds a `:`, so the FIRST and the LAST one are the two
    separators; a bin_id may hold any number in between."""
    kind, rest = read_id.split(":", 1)
    return kind, rest.rsplit(":", 1)[0]


def _write(path: Path, schema: str, rows: list[tuple]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(":memory:") as conn:
        conn.execute(f"CREATE TEMP TABLE t ({schema})")
        if rows:
            placeholders = ", ".join("?" for _ in rows[0])
            conn.executemany(f"INSERT INTO t VALUES ({placeholders})", rows)
        conn.execute(f"COPY t TO '{path}' (FORMAT PARQUET)")


def _run(inputs, workspace) -> dict:
    from qiita_compute_orchestrator.jobs.assembly_load import execute

    return asyncio.run(execute(inputs, workspace))


@pytest.fixture
def staging_inputs(tmp_path):
    """Synthesize assembly_hash's manifest / assembly_chunks / bin_map +
    mint-features' feature_map. Returns the dict spread into Inputs."""
    manifest = tmp_path / "manifest.parquet"
    _write(
        manifest,
        "read_id VARCHAR, sequence_hash UUID, sequence_length_bp BIGINT",
        [(rid, str(_hash(seq)), len(seq)) for rid, (seq, _f) in _SEQUENCES.items()],
    )

    # feature_map: one row per DISTINCT sequence_hash -> feature_idx.
    distinct = {_hash(seq): fidx for _rid, (seq, fidx) in _SEQUENCES.items()}
    feature_map = tmp_path / "feature_map.parquet"
    _write(
        feature_map,
        "sequence_hash UUID, feature_idx BIGINT",
        [(str(h), fidx) for h, fidx in distinct.items()],
    )

    # assembly_chunks: hash-keyed dir of part_*.parquet, one row per distinct hash.
    chunks = tmp_path / "assembly_chunks"
    chunks.mkdir()
    _write(
        chunks / "part_00000.parquet",
        "sequence_hash UUID, chunk_index INTEGER, chunk_data VARCHAR",
        [
            (str(h), 0, seq)
            for seq, h in {seq: _hash(seq) for seq, _ in _SEQUENCES.values()}.items()
        ],
    )

    bin_map = tmp_path / "bin_map.parquet"
    _write(
        bin_map,
        "read_id VARCHAR, kind VARCHAR, bin_id VARCHAR, contig_id VARCHAR",
        # contig_id is the assembler's own id, which assembly_hash carries through
        # and the attribute join keys on. Derived from read_id so each is distinct.
        [(rid, *_bin_kind(rid), f"ctg_{rid}") for rid in _SEQUENCES],
    )

    return {
        "manifest": manifest,
        "feature_map": feature_map,
        "assembly_chunks": chunks,
        "bin_map": bin_map,
    }


# The genome each subject in a bin_map gets from export-subject-genome-map: 9000 plus
# its position in sorted (kind, bin_id) order.
def _subject_genomes(bin_map: Path) -> dict[tuple[str, str], int]:
    with duckdb.connect(":memory:") as con:
        subjects = con.execute(
            f"SELECT DISTINCT kind, bin_id FROM read_parquet('{bin_map}') ORDER BY ALL"
        ).fetchall()
    return {s: 9000 + i for i, s in enumerate(subjects)}


def _gene_file_schema() -> tuple[str, str]:
    """The gene_call step's gene and contig files' columns, as DDL."""
    from qiita_common.gene_call_constants import (
        GENE_CALL_CONTIG_TABLE,
        GENE_CALL_TABLE,
        gene_call_step_columns,
    )

    def cols(table):
        return ", ".join(f"{name} {sqltype}" for name, sqltype in gene_call_step_columns(table))

    return cols(GENE_CALL_TABLE), cols(GENE_CALL_CONTIG_TABLE)


def _gene_inputs(tmp_path: Path, bin_map: Path, *, genes=(), contigs=(), gene_features=()):
    """The three gene-call inputs: the gene_call step's directory (empty unless rows
    are given), mint-gene-features' map, and export-subject-genome-map's map over
    `bin_map`'s subjects."""
    gene_schema, contig_schema = _gene_file_schema()
    gene_calls = tmp_path / "gene_calls"
    _write(gene_calls / "gene.parquet", gene_schema, list(genes))
    _write(gene_calls / "contig.parquet", contig_schema, list(contigs))
    gene_feature_map = tmp_path / "gene_feature_map.parquet"
    _write(gene_feature_map, "sequence_hash UUID, feature_idx BIGINT", list(gene_features))
    subject_genome_map = tmp_path / "subject_genome_map.parquet"
    _write(
        subject_genome_map,
        "kind VARCHAR, bin_id VARCHAR, genome_idx BIGINT",
        [(k, b, g) for (k, b), g in _subject_genomes(bin_map).items()],
    )
    return {
        "gene_calls": gene_calls,
        "gene_feature_map": gene_feature_map,
        "subject_genome_map": subject_genome_map,
    }


def _tsv(path: Path, header: list[str], rows: list[tuple]) -> None:
    """Write a RAW tab-delimited tool table (the shape the containers now emit
    verbatim) — assembly_load parses it with DuckDB read_csv, never Python csv."""
    path.write_text(
        "\t".join(header) + "\n" + "".join("\t".join(str(c) for c in r) + "\n" for r in rows)
    )


def _checkm_pair(checkm_dir, prefix, rows):
    """One CheckM run’s two RAW --tab_table outputs, exactly as checkm.sh emits them.

    `prefix` is "" for the refined-bin run, "lcg_" for the circular-contig one and
    "unbinned_" for the residue one.
    lineage.tsv (lineage_wf) carries the quality columns, qa.tsv (qa -o 2) the genome
    stats. Headers are CheckM 1.x’s verbatim spaced/parenthesized names.
    """
    _tsv(
        checkm_dir / f"{prefix}lineage.tsv",
        ["Bin Id", "Marker lineage", "Completeness", "Contamination", "Strain heterogeneity"],
        [(r[0], r[1], r[2], r[3], r[4]) for r in rows],
    )
    _tsv(
        checkm_dir / f"{prefix}qa.tsv",
        ["Bin Id", "Genome size (bp)", "# contigs"],
        [(r[0], r[5], r[6]) for r in rows],
    )


def _inputs(
    tmp_path,
    staging_inputs,
    *,
    checkm_rows=None,
    lcg_rows=None,
    unbinned_rows=None,
    das_rows=None,
    attr_rows=None,
):
    from qiita_compute_orchestrator.jobs.assembly_load import Inputs

    genomes_dir = tmp_path / "genomes"
    genomes_dir.mkdir(exist_ok=True)
    # attr_rows is a 5-tuple matching the entrypoints' sidecar columns. Left None
    # by default so the existing cases exercise the absent-sidecar path, which is
    # what a run assembled before the sidecar existed hands this job.
    if attr_rows is not None:
        _tsv(
            genomes_dir / CONTIG_ATTRIBUTES_FILE,
            list(CONTIG_ATTRIBUTE_COLUMNS),
            list(attr_rows),
        )
    checkm_dir = tmp_path / "checkm"
    refined_dir = tmp_path / "refined"
    checkm_dir.mkdir(exist_ok=True)
    refined_dir.mkdir(exist_ok=True)
    # checkm_rows / lcg_rows are 7-tuples (bin_id, marker, completeness,
    # contamination, strain, genome_size, n_contigs), one list per CheckM RUN.
    # checkm.sh scores the refined bins, the circular contigs and the unbinned
    # residue separately and publishes a table pair for each, so which pair a row is
    # in IS its kind.
    if checkm_rows is not None:
        _checkm_pair(checkm_dir, "", checkm_rows)
    if lcg_rows is not None:
        _checkm_pair(checkm_dir, "lcg_", lcg_rows)
    if unbinned_rows is not None:
        _checkm_pair(checkm_dir, "unbinned_", unbinned_rows)
    # das_rows is a 3-tuple (bin, bin_score, bin_set) written as DAS_Tool's RAW
    # summary columns (DAS_Tool 1.1.x names).
    if das_rows is not None:
        _tsv(
            refined_dir / "das_tool_summary.tsv",
            ["bin", "bin_score", "bin_set"],
            list(das_rows),
        )
    gene_inputs = (
        {}
        if "subject_genome_map" in staging_inputs
        else _gene_inputs(tmp_path, staging_inputs["bin_map"])
    )
    return Inputs(
        genomes_dir=genomes_dir,
        checkm_dir=checkm_dir,
        refined_bins_dir=refined_dir,
        processing_idx=77,
        prep_sample_idx=42,
        work_ticket_idx=7,
        **staging_inputs,
        **gene_inputs,
    )


def _rows(pq, cols, order, where=None):
    filt = f" WHERE {where}" if where else ""
    with duckdb.connect(":memory:") as con:
        return con.execute(
            f"SELECT {cols} FROM read_parquet('{pq}'){filt} ORDER BY {order}"
        ).fetchall()


def _schema(pq):
    with duckdb.connect(":memory:") as con:
        return {c[0]: c[1] for c in con.execute(f"DESCRIBE SELECT * FROM '{pq}'").fetchall()}


def test_reused_writers_emit_feature_keyed_sequences_and_chunks(tmp_path, staging_inputs):
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        das_rows=[("bin.1", 0.87, "metabat2")],
    )
    out = _run(inputs, tmp_path / "ws")
    staging = out["staging_dir"]

    # assembled_sequence.parquet — one row per DISTINCT feature_idx (reused writer).
    seq = _rows(
        staging / "assembled_sequence.parquet",
        "feature_idx, CAST(sequence_hash AS VARCHAR), sequence_length_bp",
        "feature_idx",
    )
    assert seq == [
        (100, str(_hash("AAAACCCCGGGGTTTT")), 16),
        (200, str(_hash("ACGTACGTACGTACGT")), 16),
        (300, str(_hash("TTTTGGGGCCCCAAAA")), 16),
        (400, str(_hash("GGGGCCCCAAAATTTT")), 16),
    ]

    # assembled_sequence_chunks/ — directory of part files, keyed by feature_idx.
    chunks_dir = staging / "assembled_sequence_chunks"
    assert chunks_dir.is_dir()
    glob = str(chunks_dir / "part_*.parquet")
    assert _schema(chunks_dir / "part_00000.parquet") == {
        "feature_idx": "BIGINT",
        "chunk_index": "INTEGER",
        "chunk_data": "VARCHAR",
    }
    with duckdb.connect(":memory:") as con:
        reassembled = dict(
            con.execute(
                f"SELECT feature_idx, {reassemble_chunks_expr()} "
                "FROM read_parquet(?) GROUP BY feature_idx",
                [glob],
            ).fetchall()
        )
    assert reassembled == {
        100: "AAAACCCCGGGGTTTT",
        200: "ACGTACGTACGTACGT",
        300: "TTTTGGGGCCCCAAAA",
        400: "GGGGCCCCAAAATTTT",
    }


def test_assembly_membership_parquet_lifts_bins_to_feature_idx(tmp_path, staging_inputs):
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        das_rows=[("bin.1", 0.87, "metabat2")],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "assembly_membership.parquet"
    assert _schema(pq) == {
        "prep_sample_idx": "BIGINT",
        "processing_idx": "BIGINT",
        "kind": "VARCHAR",
        "bin_id": "VARCHAR",
        "feature_idx": "BIGINT",
        "raw_name": "VARCHAR",
        "circularity": "VARCHAR",
        "depth": "DOUBLE",
        "mult": "DOUBLE",
        "genome_idx": "BIGINT",
    }
    # This case passes no sidecar, so every attribute is NULL — and the row count
    # below is unchanged by that. The columns exist whether or not the assemble
    # step recorded them, which is what lets one query read runs from both sides
    # of this change.
    assert _rows(pq, "DISTINCT raw_name, circularity, depth, mult", "1") == [
        (None, None, None, None)
    ]
    rows = _rows(pq, "kind, bin_id, feature_idx", "kind, bin_id, feature_idx")
    # bin.2 shares x1's feature (200) but keeps its own distinct membership row.
    # The unbinned contig lifts the same way, its own contig id as bin_id.
    assert rows == [
        ("LCG", "circ1", 100),
        ("MAG", "bin.1", 200),
        ("MAG", "bin.1", 300),
        ("MAG", "bin.2", 200),
        ("UNBINNED", "ctgU", 400),
    ]
    stamps = _rows(pq, "DISTINCT prep_sample_idx, processing_idx", "1")
    assert stamps == [(42, 77)]


def test_membership_collapses_duplicate_contigs_to_one_coherent_row(tmp_path):
    """Two IDENTICAL contigs in one bin become one row, carrying one contig's
    attributes rather than a mix of both.

    The key `(kind, bin_id, feature_idx)` collapses them, but their attribute
    values differ, so a `SELECT DISTINCT` over the widened column list would emit
    one row per variant -- two rows on a key the Postgres twin upserts on, which
    is SQLSTATE 21000 there and a duplicated row here. The general fixture above
    cannot catch that: no two of its contigs share a key.
    """
    dup = "ACGTACGTACGTACGT"
    seqs = {"MAG:bin.1:1": (dup, 200), "MAG:bin.1:2": (dup, 200)}
    manifest = tmp_path / "m.parquet"
    _write(
        manifest,
        "read_id VARCHAR, sequence_hash UUID, sequence_length_bp BIGINT",
        [(rid, str(_hash(s)), len(s)) for rid, (s, _f) in seqs.items()],
    )
    feature_map = tmp_path / "fm.parquet"
    _write(feature_map, "sequence_hash UUID, feature_idx BIGINT", [(str(_hash(dup)), 200)])
    chunks = tmp_path / "ch"
    chunks.mkdir()
    _write(
        chunks / "part_00000.parquet",
        "sequence_hash UUID, chunk_index INTEGER, chunk_data VARCHAR",
        [(str(_hash(dup)), 0, dup)],
    )
    bin_map = tmp_path / "bm.parquet"
    _write(
        bin_map,
        "read_id VARCHAR, kind VARCHAR, bin_id VARCHAR, contig_id VARCHAR",
        [("MAG:bin.1:1", "MAG", "bin.1", "ctgA"), ("MAG:bin.1:2", "MAG", "bin.1", "ctgB")],
    )
    inputs = _inputs(
        tmp_path,
        {
            "manifest": manifest,
            "feature_map": feature_map,
            "assembly_chunks": chunks,
            "bin_map": bin_map,
        },
        # Deliberately disagreeing, so a row mixing the two is distinguishable
        # from a row taking all four from one contig.
        attr_rows=[
            ("ctgA", "rawA", "yes", 5.0, 1.1),
            ("ctgB", "rawB", "no", 9.0, 2.2),
        ],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "assembly_membership.parquet"
    rows = _rows(pq, "kind, bin_id, feature_idx, raw_name, circularity, depth, mult", "1")
    assert rows == [("MAG", "bin.1", 200, "rawA", "yes", 5.0, 1.1)], (
        "the two contigs must collapse to ONE row whose four attributes all come "
        "from the same contig"
    )


def test_membership_carries_the_assembler_attributes(tmp_path, staging_inputs):
    """The sidecar's values reach the membership Parquet, joined on contig_id.

    Row count is asserted against the no-sidecar case above: the join must not
    add or drop a membership row, only decorate it. A contig the sidecar does not
    mention keeps its row with NULLs — the state every MAG contig is in when the
    bin FASTA renamed it, and every run assembled before the sidecar existed.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        attr_rows=[
            ("ctg_LCG:circ1:1", "circ1_raw", "yes", 30.5, 1.02),
            ("ctg_MAG:bin.1:1", "b11_raw", "possibly", 12.0, 1.44),
            # ctg_MAG:bin.1:2, ctg_MAG:bin.2:1 and ctg_UNBINNED:ctgU:1 are absent
            # on purpose: their rows must survive with NULLs.
        ],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "assembly_membership.parquet"
    rows = _rows(
        pq,
        "kind, bin_id, feature_idx, raw_name, circularity, depth, mult",
        "kind, bin_id, feature_idx",
    )
    assert rows == [
        ("LCG", "circ1", 100, "circ1_raw", "yes", 30.5, 1.02),
        ("MAG", "bin.1", 200, "b11_raw", "possibly", 12.0, 1.44),
        ("MAG", "bin.1", 300, None, None, None, None),
        ("MAG", "bin.2", 200, None, None, None, None),
        ("UNBINNED", "ctgU", 400, None, None, None, None),
    ]


def test_a_hifiasm_shaped_sidecar_lands_empty_cells_as_null_doubles(tmp_path, staging_inputs):
    """The shape the DEFAULT assembler always writes reaches the lake correctly.

    hifiasm_meta emits `mult` empty on EVERY row and `depth` empty for any S-line
    with no `dp:f` tag, so the sidecar's two numeric columns can be entirely or
    partly blank. Left to `auto_detect` an all-empty column reads as VARCHAR and
    the Parquet's type would depend on which assembler ran — which is what the
    declared types in `register_contig_attribute_table` prevent. Empty strings,
    not `None`, because `_tsv` stringifies and would write the literal "None".
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        attr_rows=[
            ("ctg_LCG:circ1:1", "s0.ctg000001c", "yes", 29, ""),
            ("ctg_MAG:bin.1:1", "s1.utg000002l", "no", "", ""),
        ],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "assembly_membership.parquet"
    assert _schema(pq)["depth"] == "DOUBLE"
    assert _schema(pq)["mult"] == "DOUBLE"
    assert _rows(pq, "bin_id, feature_idx, circularity, depth, mult", "bin_id, feature_idx") == [
        # depth read, mult blank — the tag-carrying hifiasm segment.
        ("bin.1", 200, "no", None, None),
        ("bin.1", 300, None, None, None),
        ("bin.2", 200, None, None, None),
        ("circ1", 100, "yes", 29.0, None),
        ("ctgU", 400, None, None, None),
    ]


def test_bin_quality_joins_checkm_and_das(tmp_path, staging_inputs):
    """CheckM x DAS_Tool -> one row per refined bin.

    Only the refined-bin table pair is written here, so the fixture's LCG and
    UNBINNED memberships get no row — which is what the exact-equality assertion
    below pins, alongside the join.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        das_rows=[("bin.1", 0.87, "metabat2")],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "bin_quality.parquet"
    assert _schema(pq) == {
        "prep_sample_idx": "BIGINT",
        "processing_idx": "BIGINT",
        "kind": "VARCHAR",
        "bin_id": "VARCHAR",
        "marker_lineage": "VARCHAR",
        "completeness": "DOUBLE",
        "contamination": "DOUBLE",
        "strain_heterogeneity": "DOUBLE",
        "genome_size": "BIGINT",
        "n_contigs": "BIGINT",
        "das_tool_score": "DOUBLE",
        "source_binner": "VARCHAR",
        "genome_idx": "BIGINT",
    }
    rows = _rows(
        pq,
        "prep_sample_idx, processing_idx, kind, bin_id, completeness, contamination, "
        "genome_size, n_contigs, das_tool_score, source_binner",
        "bin_id",
    )
    assert rows == [(42, 77, "MAG", "bin.1", 95.5, 1.2, 10000, 2, 0.87, "metabat2")]


def test_bin_quality_without_das_scores_is_null(tmp_path, staging_inputs):
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        das_rows=None,  # no das_tool_summary.tsv
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "bin_quality.parquet"
    rows = _rows(pq, "bin_id, completeness, das_tool_score, source_binner", "bin_id")
    assert rows == [("bin.1", 95.5, None, None)]


def test_no_checkm_table_writes_empty_bin_quality(tmp_path, staging_inputs):
    """No CheckM table (a sample with no MAG, or a CheckM DB that was absent) ->
    valid empty bin_quality with the right schema; the sequences/membership still
    store."""
    inputs = _inputs(tmp_path, staging_inputs, checkm_rows=None, das_rows=None)
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "bin_quality.parquet"
    # Schema present, zero rows.
    assert _schema(pq)["completeness"] == "DOUBLE"
    with duckdb.connect(":memory:") as con:
        n = con.execute(f"SELECT count(*) FROM read_parquet('{pq}')").fetchone()[0]
    assert n == 0
    # Membership still written.
    assert (out["staging_dir"] / "assembly_membership.parquet").exists()


def test_missing_manifest_raises_file_not_found(tmp_path, staging_inputs):
    si = dict(staging_inputs)
    si["manifest"] = tmp_path / "nope.parquet"
    with pytest.raises(FileNotFoundError):
        _run(_inputs(tmp_path, si), tmp_path / "ws")


def test_missing_checkm_dir_raises_file_not_found(tmp_path, staging_inputs):
    """Tests the case where an `Inputs` path the job's own list never named is
    absent: every path field is checked before any work, so the error names it."""
    inputs = _inputs(tmp_path, staging_inputs)
    inputs.checkm_dir.rmdir()
    with pytest.raises(FileNotFoundError, match=f"checkm_dir not found: {inputs.checkm_dir}"):
        _run(inputs, tmp_path / "ws")


def test_bin_quality_carries_lcg_rows_beside_mag_rows(tmp_path, staging_inputs):
    """Both CheckM runs land, each row tagged by the pair it came from.

    An LCG bypasses binning, so DAS_Tool never sees it: its provenance columns are
    NULL even though this sample HAS a das_tool_summary.tsv, and the MAG row beside
    it is scored from the same file. That is the discriminating case — a fixture with
    no DAS_Tool table would show NULL for both and prove nothing about which arm the
    LEFT JOIN is attached to.

    The `bin_id` values also differ in shape by kind: a MAG's is a refined-bin FASTA
    stem, an LCG's is the contig id, which is what `assembly_hash` wrote into
    `bin_map` for each. Both must survive unmodified or the row joins no membership.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        lcg_rows=[("circ1", "k__Bacteria", 99.1, 0.4, 0.0, 1800000, 1)],
        das_rows=[("bin.1", 0.87, "metabat2")],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "bin_quality.parquet"
    rows = _rows(
        pq,
        "kind, bin_id, completeness, contamination, genome_size, n_contigs, "
        "das_tool_score, source_binner",
        "kind, bin_id",
    )
    assert rows == [
        ("LCG", "circ1", 99.1, 0.4, 1800000, 1, None, None),
        ("MAG", "bin.1", 95.5, 1.2, 10000, 2, 0.87, "metabat2"),
    ]


def test_bin_quality_holds_lcg_rows_with_no_refined_bin(tmp_path, staging_inputs):
    """A sample whose assembly closed genomes but produced no refined bin.

    Before the LCG arm this wrote bin_quality EMPTY, so the one class most likely to
    be a complete genome was the only one stored with no completeness at all. The
    two pairs are read independently, so the absent refined-bin pair costs nothing.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=None,  # no refined bin -> checkm.sh writes no lineage.tsv/qa.tsv
        lcg_rows=[("circ1", "k__Bacteria", 99.1, 0.4, 0.0, 1800000, 1)],
    )
    out = _run(inputs, tmp_path / "ws")
    pq = out["staging_dir"] / "bin_quality.parquet"
    assert _rows(pq, "kind, bin_id, completeness", "bin_id") == [("LCG", "circ1", 99.1)]


def test_the_unbinned_pair_becomes_unbinned_quality_rows(tmp_path, staging_inputs):
    """checkm.sh's third table pair lands as UNBINNED, tagged by which pair it was in.

    The arm's `kind`, its CheckM header contract and its `"Bin Id"` join all run here
    and nowhere else — without this the residue path is exercised by no test at all.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        lcg_rows=[("circ1", "k__Bacteria", 99.1, 0.4, 0.0, 1800000, 1)],
        unbinned_rows=[("ctgU", "k__Bacteria", 42.0, 0.9, 0.0, 410000, 1)],
    )
    out = _run(inputs, tmp_path / "ws")
    staging = out["staging_dir"]

    assert _rows(staging / "bin_quality.parquet", "kind, bin_id, completeness", "bin_id") == [
        ("MAG", "bin.1", 95.5),
        ("LCG", "circ1", 99.1),
        ("UNBINNED", "ctgU", 42.0),
    ]
    # MAG-only provenance: DAS_Tool never sees a residue contig, so the columns are
    # NULL by construction rather than by a missing join.
    unbinned = _rows(
        staging / "bin_quality.parquet",
        "bin_id, das_tool_score, source_binner",
        "bin_id",
        where="kind = 'UNBINNED'",
    )
    assert unbinned == [("ctgU", None, None)], unbinned


def test_a_run_with_no_unbinned_pair_still_stores_unbinned_memberships(tmp_path, staging_inputs):
    """No `unbinned_*` pair is a legitimate outcome, not a missing file.

    A run where nothing in the residue clears the length cut writes no third pair at
    all, and `assembly_load` must still store the UNBINNED memberships. That is the
    same asymmetry the cut produces per-contig, in its whole-run form: `bin_quality`
    is a SUBSET of the UNBINNED memberships, so the two join LEFT.
    """
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        lcg_rows=[("circ1", "k__Bacteria", 99.1, 0.4, 0.0, 1800000, 1)],
    )
    out = _run(inputs, tmp_path / "ws")
    staging = out["staging_dir"]
    quality_kinds = {r[0] for r in _rows(staging / "bin_quality.parquet", "kind", "kind")}
    membership_kinds = {
        r[0] for r in _rows(staging / "assembly_membership.parquet", "kind", "kind")
    }
    assert quality_kinds == {"LCG", "MAG"}
    assert "UNBINNED" in membership_kinds


# --- myloasm provenance ---------------------------------------------------------
#
# A myloasm run's genomes_dir also holds the assemble step's provenance dump. The
# fixture's three primary contigs stand in as one circular genome, one MAG contig and
# one unbinned contig, so bin_map names each by the assembler's own id the way
# assembly_hash carries it.
_MYLOASM_SEQUENCES = {
    "LCG:u982ctg:1": ("AAAACCCCGGGGTTTT", 501, "u982ctg"),
    "MAG:bin.1:1": ("ACGTACGTACGTACGT", 502, "u491ctg"),
    "UNBINNED:u912ctg:1": ("GGGGCCCCAAAATTTT", 503, "u912ctg"),
}


@pytest.fixture
def myloasm_inputs(tmp_path):
    """A myloasm run: assembly_hash / mint-features outputs over the fixture's
    primary contigs, and genomes_dir carrying the provenance dump."""
    from myloasm_fixture import myloasm_raw_dir
    from qiita_common.myloasm_constants import MYLOASM_RAW_DIR

    from qiita_compute_orchestrator.jobs.assembly_load import Inputs

    _write(
        tmp_path / "manifest.parquet",
        "read_id VARCHAR, sequence_hash UUID, sequence_length_bp BIGINT",
        [(rid, str(_hash(s)), len(s)) for rid, (s, _f, _c) in _MYLOASM_SEQUENCES.items()],
    )
    _write(
        tmp_path / "feature_map.parquet",
        "sequence_hash UUID, feature_idx BIGINT",
        [(str(_hash(s)), f) for s, f, _c in _MYLOASM_SEQUENCES.values()],
    )
    chunks = tmp_path / "assembly_chunks"
    _write(
        chunks / "part_00000.parquet",
        "sequence_hash UUID, chunk_index INTEGER, chunk_data VARCHAR",
        [(str(_hash(s)), 0, s) for s, _f, _c in _MYLOASM_SEQUENCES.values()],
    )
    _write(
        tmp_path / "bin_map.parquet",
        "read_id VARCHAR, kind VARCHAR, bin_id VARCHAR, contig_id VARCHAR",
        [(rid, *_bin_kind(rid), c) for rid, (_s, _f, c) in _MYLOASM_SEQUENCES.items()],
    )
    genomes_dir = tmp_path / "genomes"
    genomes_dir.mkdir()
    raw = myloasm_raw_dir(tmp_path / "dump", "0.7.0", sequence_idx_names=True)
    raw.rename(genomes_dir / MYLOASM_RAW_DIR)
    for name in ("checkm", "refined"):
        (tmp_path / name).mkdir()
    return Inputs(
        manifest=tmp_path / "manifest.parquet",
        feature_map=tmp_path / "feature_map.parquet",
        assembly_chunks=chunks,
        bin_map=tmp_path / "bin_map.parquet",
        genomes_dir=genomes_dir,
        checkm_dir=tmp_path / "checkm",
        refined_bins_dir=tmp_path / "refined",
        processing_idx=77,
        prep_sample_idx=42,
        work_ticket_idx=7,
        **_gene_inputs(tmp_path, tmp_path / "bin_map.parquet"),
    )


def test_a_myloasm_run_stages_its_provenance_keyed_to_the_runs_features(tmp_path, myloasm_inputs):
    from qiita_common.myloasm_constants import MYLOASM_TABLES

    staging = _run(myloasm_inputs, tmp_path / "ws")["staging_dir"]
    for table in MYLOASM_TABLES:
        assert _rows(
            staging / f"{table}.parquet", "DISTINCT prep_sample_idx, processing_idx", "1"
        ) == [(42, 77)], table
    assert _rows(
        staging / "myloasm_contig.parquet",
        "contig_num, feature_idx",
        "contig_num",
        where="dereplication_status = 'primary'",
    ) == [(491, 502), (912, 503), (982, 501)]


def test_a_run_without_a_provenance_dump_stages_none(tmp_path, staging_inputs):
    """hifiasm_meta runs, and any run without the dump, register no myloasm table."""
    staging = _run(_inputs(tmp_path, staging_inputs), tmp_path / "ws")["staging_dir"]
    assert not list(staging.glob("myloasm_*"))


def test_a_dump_that_does_not_match_the_run_fails_and_leaves_no_partial_staging(
    tmp_path, myloasm_inputs
):
    """A primary contig the run's bin_map does not name means the dump and the
    hashed contigs came from different assemblies; the load fails and leaves
    nothing for register-files to pick up."""
    _write(
        myloasm_inputs.bin_map,
        "read_id VARCHAR, kind VARCHAR, bin_id VARCHAR, contig_id VARCHAR",
        [
            (rid, *_bin_kind(rid), c)
            for rid, (_s, _f, c) in _MYLOASM_SEQUENCES.items()
            if c != "u912ctg"
        ],
    )
    workspace = tmp_path / "ws"
    with pytest.raises(ValueError, match="u912ctg"):
        _run(myloasm_inputs, workspace)
    assert [p.name for p in (workspace / "assembly_staging").iterdir()] == []


# --- genome_idx and the gene calls -------------------------------------------------


def test_membership_and_quality_name_each_subject_by_its_genome(tmp_path, staging_inputs):
    """Every membership and quality row carries its subject's genome from
    `subject_genome_map`."""
    inputs = _inputs(
        tmp_path,
        staging_inputs,
        checkm_rows=[("bin.1", "k__Bacteria", 95.5, 1.2, 0.0, 10000, 2)],
        lcg_rows=[("circ1", "k__Bacteria", 99.1, 0.4, 0.0, 1800000, 1)],
    )
    genomes = _subject_genomes(staging_inputs["bin_map"])
    staging = _run(inputs, tmp_path / "ws")["staging_dir"]
    for table in ("assembly_membership", "bin_quality"):
        rows = _rows(staging / f"{table}.parquet", "DISTINCT kind, bin_id, genome_idx", "ALL")
        assert rows and all(genomes[(k, b)] == g for k, b, g in rows), table


def test_a_subject_without_a_genome_fails_the_load(tmp_path, staging_inputs):
    """A subject the run's genome map does not name means the map and the run
    disagree; the load fails rather than writing a row without its genome."""
    gene_inputs = _gene_inputs(tmp_path, staging_inputs["bin_map"])
    _write(
        gene_inputs["subject_genome_map"],
        "kind VARCHAR, bin_id VARCHAR, genome_idx BIGINT",
        [
            (k, b, g)
            for (k, b), g in _subject_genomes(staging_inputs["bin_map"]).items()
            if b != "ctgU"
        ],
    )
    inputs = _inputs(tmp_path, {**staging_inputs, **gene_inputs})
    with pytest.raises(RuntimeError, match="no genome_idx"):
        _run(inputs, tmp_path / "ws")


def _write_gene_rows(gene_calls: Path, genes: list[tuple], contigs: list[tuple]) -> None:
    """One gene file row per `(kind, bin_id, call_set, contig hash, gene hash)` and one
    contig file row per `(kind, bin_id, call_set, contig hash)`, the other columns
    fixed."""
    gene_schema, contig_schema = _gene_file_schema()
    gene_calls.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(":memory:") as con:
        con.execute(f"CREATE TABLE g ({gene_schema})")
        for kind, bin_id, call_set, contig, gene in genes:
            con.execute(
                "INSERT INTO g VALUES (?, ?, ?, ?, ?, 1, 301, '+', 50.0, false, false,"
                " 'ATG', 99.9, MAP {'gc_cont': '0.500'}, 'MKV')",
                [kind, bin_id, call_set, str(contig), str(gene)],
            )
        con.execute(f"COPY g TO '{gene_calls / 'gene.parquet'}' (FORMAT PARQUET)")
        con.execute(f"CREATE TABLE c ({contig_schema})")
        for kind, bin_id, call_set, contig in contigs:
            con.execute(
                "INSERT INTO c VALUES (?, ?, ?, ?, 1, true, false, true, 'ok', 11, true,"
                " 3, 'model', 0.5)",
                [kind, bin_id, call_set, str(contig)],
            )
        con.execute(f"COPY c TO '{gene_calls / 'contig.parquet'}' (FORMAT PARQUET)")


def test_gene_calls_are_staged_with_their_genome_and_features(tmp_path, staging_inputs):
    """The gene_call step's rows reach `gene_call` / `gene_call_contig` staging in
    the lake's columns, with the run key, the subject's genome, the contig's
    feature_idx from `feature_map` and the gene's from `gene_feature_map`."""
    from qiita_common.gene_call_constants import GENE_CALL_COLUMNS, GENE_CALL_CONTIG_COLUMNS

    contig = _hash("TTTTGGGGCCCCAAAA")  # MAG bin.1's second contig, feature_idx 300
    gene = _hash("ATGAAAGTGTAA")
    gene_inputs = _gene_inputs(
        tmp_path, staging_inputs["bin_map"], gene_features=[(str(gene), 8800)]
    )
    _write_gene_rows(
        gene_inputs["gene_calls"],
        genes=[("MAG", "bin.1", "prodigal_checkm", contig, gene)],
        contigs=[("MAG", "bin.1", "prodigal_checkm", contig)],
    )
    inputs = _inputs(tmp_path, {**staging_inputs, **gene_inputs})
    staging = _run(inputs, tmp_path / "ws")["staging_dir"]
    genome = _subject_genomes(staging_inputs["bin_map"])[("MAG", "bin.1")]

    gene_pq = staging / "gene_call.parquet"
    assert list(_schema(gene_pq)) == [name for name, _ in GENE_CALL_COLUMNS]
    assert _rows(
        gene_pq,
        "prep_sample_idx, processing_idx, genome_idx, call_set, parent_feature_idx,"
        " feature_idx, position, attributes['gc_cont']",
        "1",
    ) == [(42, 77, genome, "prodigal_checkm", 300, 8800, 1, "0.500")]
    contig_pq = staging / "gene_call_contig.parquet"
    assert list(_schema(contig_pq)) == [name for name, _ in GENE_CALL_CONTIG_COLUMNS]
    assert _rows(
        contig_pq, "prep_sample_idx, processing_idx, genome_idx, feature_idx, status", "1"
    ) == [(42, 77, genome, 300, "ok")]


def test_a_gene_whose_feature_was_not_minted_fails_the_load(tmp_path, staging_inputs):
    """A gene hash `gene_feature_map` does not carry would drop the gene on the inner
    join; the count check fails the load instead."""
    contig = _hash("TTTTGGGGCCCCAAAA")
    gene_inputs = _gene_inputs(tmp_path, staging_inputs["bin_map"])
    _write_gene_rows(
        gene_inputs["gene_calls"],
        genes=[("MAG", "bin.1", "prodigal_checkm", contig, _hash("ATGAAAGTGTAA"))],
        contigs=[("MAG", "bin.1", "prodigal_checkm", contig)],
    )
    inputs = _inputs(tmp_path, {**staging_inputs, **gene_inputs})
    workspace = tmp_path / "ws"
    with pytest.raises(RuntimeError, match="gene.parquet: 1 row"):
        _run(inputs, workspace)
    assert not (workspace / "assembly_staging" / "gene_call.parquet").exists()

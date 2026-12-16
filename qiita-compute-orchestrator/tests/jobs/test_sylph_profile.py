"""Tests for `sylph_profile.execute`, against the real miint `sylph_profile`.

The read stream is stubbed with a registered reader over in-memory reads, through
`counted_reader` as `open_read_masked_stream` registers it, so the job's single pass
over the stream is what is exercised. The database is built once per module with
`sylph_index_create` over two random genomes named by their `genome_idx`, as
`build-sylph-index` names them.
"""

from __future__ import annotations

import asyncio
import random
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from qiita_common.backend_failure import StepNoData
from qiita_common.duckdb_relation import registered
from qiita_common.flight_stream import counted_reader
from qiita_common.sylph_constants import SYLPH_PROFILE_BASENAME
from qiita_common.testing.flight import DoGetStream

from qiita_compute_orchestrator.jobs import sylph_profile
from qiita_compute_orchestrator.jobs.sylph_profile import Inputs, execute
from qiita_compute_orchestrator.miint import open_miint_conn

_PREP_SAMPLE_IDX = 77
_PROCESSING_IDX = 9001
_MASK_IDX = 3
# Two genomes, named by their genome_idx in the database.
_GENOME_A = 11
_GENOME_B = 22
_GENOME_BP = 200_000
_READ_BP = 150

# The lake `sylph_profile` table's columns and types (`ducklake::ensure_sylph_tables`).
_LAKE_COLUMNS = [
    ("prep_sample_idx", "BIGINT"),
    ("processing_idx", "BIGINT"),
    ("genome_idx", "BIGINT"),
    ("sequence_abundance", "DOUBLE"),
    ("taxonomic_abundance", "DOUBLE"),
    ("adjusted_ani", "DOUBLE"),
    ("naive_ani", "DOUBLE"),
    ("eff_cov", "DOUBLE"),
    ("kmers_reassigned", "BIGINT"),
]

_READ_SCHEMA = pa.schema(
    [
        ("sequence_idx", pa.int64()),
        ("sequence1", pa.string()),
        ("sequence2", pa.string()),
    ]
)


@pytest.fixture(scope="module")
def genomes() -> dict[int, str]:
    rng = random.Random(1)
    return {
        g: "".join(rng.choice("ACGT") for _ in range(_GENOME_BP)) for g in (_GENOME_A, _GENOME_B)
    }


@pytest.fixture(scope="module")
def database(genomes, tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("sylph") / "two.syl2db"
    with open_miint_conn() as conn:
        conn.execute(
            "CREATE TABLE refs (genome_id VARCHAR, read_id VARCHAR,"
            " sequence_index INTEGER, sequence1 VARCHAR)"
        )
        for g, seq in genomes.items():
            conn.execute("INSERT INTO refs VALUES (?, ?, 0, ?)", [str(g), f"contig{g}", seq])
        conn.execute(
            "SELECT * FROM sylph_index_create('refs', ?, genome_id := 'genome_id',"
            " two_stage := true)",
            [str(path)],
        ).fetchall()
    return path


def _reads(rng: random.Random, seq: str, n: int, *, start: int, paired: bool = False):
    """`n` reads sampled from `seq`, with sequence_idx from `start`; a pair's mate is
    the next 150 bp."""
    span = 2 * _READ_BP if paired else _READ_BP
    out = []
    for i in range(n):
        p = rng.randrange(0, len(seq) - span)
        mate = seq[p + _READ_BP : p + 2 * _READ_BP] if paired else None
        out.append((start + i, seq[p : p + _READ_BP], mate))
    return out


def _install_stream(monkeypatch, rows: list[tuple[int, str, str | None]], seen: dict) -> None:
    table = pa.Table.from_pylist(
        [{"sequence_idx": i, "sequence1": s1, "sequence2": s2} for i, s1, s2 in rows],
        schema=_READ_SCHEMA,
    )

    @asynccontextmanager
    async def fake(conn, *, prep_sample_idx, mask_idx, relation="masked_reads", columns=None):
        seen.update(prep_sample_idx=prep_sample_idx, mask_idx=mask_idx, columns=columns)
        reader = pa.RecordBatchReader.from_batches(
            _READ_SCHEMA, table.to_batches(max_chunksize=500)
        )
        with (
            counted_reader(
                DoGetStream(reader, sent=len(rows)), name=relation, require_drained=True
            ) as counted,
            registered(conn, relation, counted),
        ):
            yield relation

    monkeypatch.setattr(sylph_profile, "open_read_masked_stream", fake)


def _run(monkeypatch, tmp_path, database, rows) -> tuple[Path, dict]:
    seen: dict = {}
    _install_stream(monkeypatch, rows, seen)
    out = asyncio.run(
        execute(
            Inputs(
                prep_sample_idx=_PREP_SAMPLE_IDX,
                work_ticket_idx=5,
                processing_idx=_PROCESSING_IDX,
                sylph_mask_idx=_MASK_IDX,
                sylph_index_path=database,
            ),
            tmp_path / "ws",
        )
    )
    return out["sylph_profile"], seen


def _rows(parquet: Path) -> list[dict]:
    with duckdb.connect() as conn:
        return conn.sql(f"SELECT * FROM read_parquet('{parquet}')").to_arrow_table().to_pylist()


def test_profile_rows_carry_the_run_and_genome_idx_in_the_lake_columns(
    monkeypatch, tmp_path, genomes, database
):
    rng = random.Random(2)
    rows = _reads(rng, genomes[_GENOME_A], 20_000, start=1)
    parquet, seen = _run(monkeypatch, tmp_path, database, rows)
    assert seen == {
        "prep_sample_idx": _PREP_SAMPLE_IDX,
        "mask_idx": _MASK_IDX,
        "columns": ["sequence_idx", "sequence1", "sequence2"],
    }
    assert parquet.name == SYLPH_PROFILE_BASENAME
    with duckdb.connect() as conn:
        described = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet}')").fetchall()
    assert [(c[0], c[1]) for c in described] == _LAKE_COLUMNS
    [row] = _rows(parquet)
    assert (row["prep_sample_idx"], row["processing_idx"], row["genome_idx"]) == (
        _PREP_SAMPLE_IDX,
        _PROCESSING_IDX,
        _GENOME_A,
    )


def test_two_genomes_are_two_rows(monkeypatch, tmp_path, genomes, database):
    """Reads from both genomes at 3:1, so each row's abundance differs."""
    rng = random.Random(3)
    rows = _reads(rng, genomes[_GENOME_B], 30_000, start=1) + _reads(
        rng, genomes[_GENOME_A], 10_000, start=100_000
    )
    parquet, _ = _run(monkeypatch, tmp_path, database, rows)
    got = _rows(parquet)
    assert sorted(r["genome_idx"] for r in got) == [_GENOME_A, _GENOME_B]
    by_genome = {r["genome_idx"]: r for r in got}
    assert by_genome[_GENOME_B]["sequence_abundance"] > by_genome[_GENOME_A]["sequence_abundance"]


def test_scales_are_percent_abundance_and_fractional_ani(monkeypatch, tmp_path, genomes, database):
    """The scales stored, as miint returns them: abundances in percent and ANI as a
    fraction (duckdb-miint#565, under Open upstream gaps in docs/duckdb-miint.md).
    Every read here is from a genome in the database, so `sequence_abundance` sums to
    about 100 too."""
    rng = random.Random(4)
    rows = _reads(rng, genomes[_GENOME_A], 20_000, start=1) + _reads(
        rng, genomes[_GENOME_B], 20_000, start=100_000
    )
    parquet, _ = _run(monkeypatch, tmp_path, database, rows)
    got = _rows(parquet)
    assert sum(r["taxonomic_abundance"] for r in got) == pytest.approx(100.0)
    assert 90.0 < sum(r["sequence_abundance"] for r in got) <= 100.0 + 1e-6
    for r in got:
        assert 0.9 < r["adjusted_ani"] <= 1.0
        assert 0.9 < r["naive_ani"] <= 1.0


def test_unexplained_reads_lower_sequence_abundance_only(monkeypatch, tmp_path, genomes, database):
    """`estimate_unknown` is on: with half the reads from sequence the database does not
    hold, `sequence_abundance` sums to about the explained half while
    `taxonomic_abundance` still sums to 100 (duckdb-miint#574)."""
    rng = random.Random(9)
    unrelated = "".join(rng.choice("ACGT") for _ in range(10 * _GENOME_BP))
    rows = _reads(rng, genomes[_GENOME_A], 20_000, start=1) + _reads(
        rng, unrelated, 20_000, start=100_000
    )
    parquet, _ = _run(monkeypatch, tmp_path, database, rows)
    [row] = _rows(parquet)
    assert row["taxonomic_abundance"] == pytest.approx(100.0)
    assert 40.0 < row["sequence_abundance"] < 70.0


def test_paired_reads_profile(monkeypatch, tmp_path, genomes, database):
    rng = random.Random(5)
    rows = _reads(rng, genomes[_GENOME_B], 10_000, start=1, paired=True)
    parquet, _ = _run(monkeypatch, tmp_path, database, rows)
    assert [r["genome_idx"] for r in _rows(parquet)] == [_GENOME_B]


def test_long_single_end_reads_profile(monkeypatch, tmp_path, genomes, database):
    """PacBio HiFi-shaped input: 10 kb single-end reads (`sequence2` NULL) at about
    10x of one genome, with one substitution per 1,000 bp."""
    rng = random.Random(8)
    seq = genomes[_GENOME_A]
    read_bp = 10_000
    rows = []
    for i in range(200):
        p = rng.randrange(0, len(seq) - read_bp)
        read = list(seq[p : p + read_bp])
        for j in rng.sample(range(read_bp), read_bp // 1_000):
            read[j] = rng.choice([b for b in "ACGT" if b != read[j]])
        rows.append((1 + i, "".join(read), None))
    parquet, _ = _run(monkeypatch, tmp_path, database, rows)
    assert [r["genome_idx"] for r in _rows(parquet)] == [_GENOME_A]


def test_no_genome_reported_raises_no_data_and_leaves_no_parquet(monkeypatch, tmp_path, database):
    rng = random.Random(6)
    unrelated = "".join(rng.choice("ACGT") for _ in range(_GENOME_BP))
    rows = _reads(rng, unrelated, 20_000, start=1)
    with pytest.raises(StepNoData, match="reported no genome"):
        _run(monkeypatch, tmp_path, database, rows)
    assert not (tmp_path / "ws" / SYLPH_PROFILE_BASENAME).exists()


def test_empty_pass_set_raises_no_data(monkeypatch, tmp_path, database):
    with pytest.raises(StepNoData, match="reported no genome"):
        _run(monkeypatch, tmp_path, database, [])
    assert not (tmp_path / "ws" / SYLPH_PROFILE_BASENAME).exists()


def test_settings_are_passed_to_sylph_profile(monkeypatch, tmp_path, genomes, database):
    """`SYLPH_PROFILE_SETTINGS` reaches the call: a raised `min_number_kmers`
    above any genome's sampled k-mer count leaves nothing to report."""
    monkeypatch.setitem(sylph_profile.SYLPH_PROFILE_SETTINGS, "min_number_kmers", 1_000_000)
    rng = random.Random(7)
    rows = _reads(rng, genomes[_GENOME_A], 20_000, start=1)
    with pytest.raises(StepNoData):
        _run(monkeypatch, tmp_path, database, rows)

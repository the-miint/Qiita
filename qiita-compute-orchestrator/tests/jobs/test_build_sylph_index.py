"""Tests for `build_sylph_index.execute`.

The orchestration tests stub the chunk stream (`open_reference_chunk_stream`, with a
local chunk Parquet) and the build (`_run_sylph_index_create`), and assert what the
build is handed: the source rows, the per-ticket output path, and the meta. The smoke
at the bottom runs the real `sylph_index_create` on chunk rows and checks the database
profiles reads the same as one built from whole contigs.
"""

from __future__ import annotations

import asyncio
import json
import random
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
import pytest

_CHUNK = 65536


def _write_parquet(path: Path, sql: str, params: list | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(":memory:") as conn:
        conn.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)", params or [])
    return path


def _chunks(path: Path, rows: list[tuple[int, int, str]]) -> Path:
    """`(feature_idx BIGINT, chunk_index INTEGER, chunk_data VARCHAR)`, the stream's shape."""
    values = ", ".join("(?::BIGINT, ?::INTEGER, ?::VARCHAR)" for _ in rows)
    return _write_parquet(
        path,
        f"SELECT * FROM (VALUES {values}) t(feature_idx, chunk_index, chunk_data)",
        [v for r in rows for v in r],
    )


def _genome_map(path: Path, rows: list[tuple[int, int]]) -> Path:
    values = ", ".join("(?::BIGINT, ?::BIGINT)" for _ in rows)
    return _write_parquet(
        path,
        f"SELECT * FROM (VALUES {values}) t(feature_idx, genome_idx)",
        [v for r in rows for v in r],
    )


def _excluded(path: Path, feature_idx: list[int]) -> Path:
    if not feature_idx:
        return _write_parquet(path, "SELECT NULL::BIGINT AS feature_idx WHERE false")
    values = ", ".join("(?::BIGINT)" for _ in feature_idx)
    return _write_parquet(path, f"SELECT * FROM (VALUES {values}) t(feature_idx)", feature_idx)


def _fake_stream(parquet: Path, captured: dict):
    @asynccontextmanager
    async def fake(conn, *, reference_idx, feature_idx, relation="reference_chunks"):
        captured["reference_idx"] = reference_idx
        captured["feature_idx"] = feature_idx
        conn.execute(f"CREATE VIEW {relation} AS SELECT * FROM read_parquet('{parquet}')")
        try:
            yield relation
        finally:
            conn.execute(f"DROP VIEW IF EXISTS {relation}")

    return fake


def _inputs(build_sylph_index, tmp_path, *, genome_map, excluded, work_ticket_idx=42):
    return build_sylph_index.Inputs(
        reference_idx=7,
        work_ticket_idx=work_ticket_idx,
        sylph_genome_map_path=genome_map,
        sylph_excluded_feature_path=excluded,
    )


@pytest.fixture
def stubbed(tmp_path, monkeypatch):
    """Stub both seams. Features: 100 (two chunks) and 101 in genome 10; 200 in genome
    20 and also in genome 10 (one feature, two genomes); 300 in genome 30; 400 streamed
    with no genome."""
    from qiita_compute_orchestrator.jobs import build_sylph_index

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    stream = _chunks(
        tmp_path / "stream.parquet",
        [
            (100, 1, "GGGG"),
            (300, 0, "CCCC"),
            (100, 0, "ACGT"),
            (101, 0, "TTTT"),
            (200, 0, "AAAA"),
            (400, 0, "NNNN"),
        ],
    )
    stream_capture: dict = {}
    monkeypatch.setattr(
        build_sylph_index, "open_reference_chunk_stream", _fake_stream(stream, stream_capture)
    )
    build: dict = {}

    def fake_build(conn, source, output_path, *, k, c):
        build["rows"] = conn.execute(
            f"SELECT genome_idx, read_id, chunk_index, sequence1 FROM {source}"
        ).fetchall()
        build.update(output_path=output_path, k=k, c=c)
        Path(output_path).write_bytes(b"syldb")
        genomes = conn.execute(f"SELECT count(DISTINCT genome_idx) FROM {source}").fetchone()[0]
        return build.get("num_genomes", genomes), build.get("status", "ok")

    monkeypatch.setattr(build_sylph_index, "_run_sylph_index_create", fake_build)
    genome_map = _genome_map(
        tmp_path / "map.parquet", [(100, 10), (101, 10), (200, 10), (200, 20), (300, 30)]
    )
    return build_sylph_index, genome_map, stream_capture, build


def test_source_is_the_mapped_unexcluded_chunks_sorted_by_genome(stubbed, tmp_path):
    build_sylph_index, genome_map, stream_capture, build = stubbed
    # 101 is excluded; 999 is an excluded feature of some other reference.
    excluded = _excluded(tmp_path / "excluded.parquet", [101, 999])
    out = asyncio.run(
        build_sylph_index.execute(
            _inputs(build_sylph_index, tmp_path, genome_map=genome_map, excluded=excluded),
            tmp_path / "ws",
        )
    )

    assert stream_capture == {"reference_idx": 7, "feature_idx": None}
    rows = build["rows"]
    assert [r[0] for r in rows] == sorted(r[0] for r in rows), "source not sorted by genome"
    assert sorted(rows) == [
        (10, 100, 0, "ACGT"),
        (10, 100, 1, "GGGG"),
        (10, 200, 0, "AAAA"),
        (20, 200, 0, "AAAA"),
        (30, 300, 0, "CCCC"),
    ]
    assert (build["k"], build["c"]) == (31, 200)

    expected = tmp_path / "derived" / "references" / "7" / "sylph" / "42.syldb"
    assert build["output_path"] == str(expected)
    meta = json.loads(Path(out["sylph_index_meta"]).read_text())
    assert meta == {
        "index_type": "sylph",
        "fs_path": str(expected),
        "params": {
            "k": 31,
            "c": 200,
            "genome_count": 3,
            "feature_count": 3,
            "excluded_feature_count": 1,
        },
    }
    assert not (tmp_path / "ws" / build_sylph_index.SOURCE_FILE).exists()


def test_each_build_ticket_writes_its_own_file(stubbed, tmp_path):
    build_sylph_index, genome_map, _, build = stubbed
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    paths = []
    for ticket in (1, 2):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(
                    build_sylph_index,
                    tmp_path,
                    genome_map=genome_map,
                    excluded=excluded,
                    work_ticket_idx=ticket,
                ),
                tmp_path / f"ws{ticket}",
            )
        )
        paths.append(build["output_path"])
    assert paths[0] != paths[1]
    assert all(Path(p).exists() for p in paths)


def test_mapped_feature_without_chunks_refuses(stubbed, tmp_path):
    build_sylph_index, _, _, _ = stubbed
    genome_map = _genome_map(tmp_path / "map2.parquet", [(100, 10), (555, 10)])
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(ValueError, match=r"1 feature\(s\) of the genome map streamed no"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, tmp_path, genome_map=genome_map, excluded=excluded),
                tmp_path / "ws",
            )
        )


def test_every_pair_excluded_refuses(stubbed, tmp_path):
    build_sylph_index, genome_map, _, _ = stubbed
    excluded = _excluded(tmp_path / "excluded.parquet", [100, 101, 200, 300])
    with pytest.raises(ValueError, match="no \\(feature, genome\\) pair is left"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, tmp_path, genome_map=genome_map, excluded=excluded),
                tmp_path / "ws",
            )
        )


@pytest.mark.parametrize(
    ("override", "match"),
    [({"status": "error"}, "returned status 'error'"), ({"num_genomes": 2}, "wrote 2 genomes")],
)
def test_build_result_is_checked(stubbed, tmp_path, override, match):
    build_sylph_index, genome_map, _, build = stubbed
    build.update(override)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(RuntimeError, match=match):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, tmp_path, genome_map=genome_map, excluded=excluded),
                tmp_path / "ws",
            )
        )


def test_real_build_from_chunks_profiles_like_a_whole_contig_build(tmp_path, monkeypatch):
    """The real `sylph_index_create`, on the chunk rows the job hands it. A database
    built from whole contigs is the oracle: sylph rejoins a contig's pieces in
    `order_by` order, so the two must profile a read set identically. The contigs span
    several chunks and the reads cross chunk boundaries, so a misordered rejoin changes
    the sketches. Each `genome_name` is the `genome_idx`."""
    from qiita_compute_orchestrator.jobs import build_sylph_index
    from qiita_compute_orchestrator.miint import open_miint_conn

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    rng = random.Random(7)
    contigs = {}  # feature_idx -> (genome_idx, sequence)
    for genome_idx, features in ((10, (100, 101)), (20, (200,)), (30, (300, 301))):
        for f in features:
            contigs[f] = (genome_idx, "".join(rng.choice("ACGT") for _ in range(160_000)))
    chunk_rows = [
        (f, i // _CHUNK, s[i : i + _CHUNK])
        for f, (_, s) in contigs.items()
        for i in range(0, len(s), _CHUNK)
    ]
    rng.shuffle(chunk_rows)
    stream = _chunks(tmp_path / "stream.parquet", chunk_rows)
    monkeypatch.setattr(build_sylph_index, "open_reference_chunk_stream", _fake_stream(stream, {}))
    genome_map = _genome_map(tmp_path / "map.parquet", [(f, g) for f, (g, _) in contigs.items()])
    excluded = _excluded(tmp_path / "excluded.parquet", [])

    out = asyncio.run(
        build_sylph_index.execute(
            _inputs(build_sylph_index, tmp_path, genome_map=genome_map, excluded=excluded),
            tmp_path / "ws",
        )
    )
    built = json.loads(Path(out["sylph_index_meta"]).read_text())["fs_path"]

    reads = []
    for read_id in range(20_000):
        _, s = contigs[rng.choice((100, 101, 200))]
        p = rng.randrange(0, len(s) - 300)
        reads.append((read_id, s[p : p + 150], s[p + 150 : p + 300]))
    with open_miint_conn() as conn:
        conn.execute(
            "CREATE TABLE whole AS SELECT * FROM (VALUES "
            + ", ".join("(?::BIGINT, ?::BIGINT, ?::VARCHAR)" for _ in contigs)
            + ") t(genome_idx, read_id, sequence1)",
            [v for f, (g, s) in contigs.items() for v in (g, f, s)],
        )
        conn.execute("CREATE VIEW whole_v AS SELECT *, 0::BIGINT AS ord FROM whole")
        oracle = str(tmp_path / "whole.syldb")
        conn.execute(
            "SELECT * FROM sylph_index_create('whole_v', ?, genome_id := 'genome_idx',"
            " order_by := 'ord')",
            [oracle],
        ).fetchall()
        conn.execute("CREATE TABLE r (read_id BIGINT, sequence1 VARCHAR, sequence2 VARCHAR)")
        conn.executemany("INSERT INTO r VALUES (?, ?, ?)", reads)
        profile = (
            "SELECT genome_name, sequence_abundance, taxonomic_abundance, adjusted_ani,"
            " naive_ani, eff_cov, kmers_reassigned FROM sylph_profile('r', ?)"
            " ORDER BY genome_name"
        )
        from_chunks = conn.execute(profile, [built]).fetchall()
        from_whole = conn.execute(profile, [oracle]).fetchall()

    assert [r[0] for r in from_chunks] == ["10", "20"]
    assert from_chunks == from_whole

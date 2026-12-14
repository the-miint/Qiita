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
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qiita_common import genome_map as genome_map_check
from qiita_common.chunking import CHUNK_SIZE, sequence_split_expr
from qiita_common.duckdb_relation import registered
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.models.reference import ReferenceGenomeMapTicketResponse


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
    """The chunk stream over a local Parquet, registered as an Arrow stream reader the way
    `open_doget_stream` registers the data plane's."""

    @asynccontextmanager
    async def fake(conn, *, reference_idx, feature_idx, relation="reference_chunks"):
        captured["reference_idx"] = reference_idx
        captured["feature_idx"] = feature_idx
        file = pq.ParquetFile(parquet)
        reader = pa.RecordBatchReader.from_batches(file.schema_arrow, file.iter_batches())
        with registered(conn, relation, reader):
            yield relation

    return fake


def _fake_map_stream(parquet: Path, *, pair_count: int | None = None):
    """The genome-map stream over a local `(feature_idx, genome_idx)` Parquet, answered
    with that map's own count and checksum, or with `pair_count` in place of its count."""

    @asynccontextmanager
    async def fake(conn, *, reference_idx, relation="reference_genome_map"):
        assert reference_idx == 7
        conn.execute(f"CREATE VIEW {relation} AS SELECT * FROM read_parquet('{parquet}')")
        [(rows, checksum)] = conn.execute(
            genome_map_check.fingerprint_sql(relation, feature="feature_idx", genome="genome_idx")
        ).fetchall()
        minted = ReferenceGenomeMapTicketResponse(
            ticket="",
            pair_count=rows if pair_count is None else pair_count,
            pair_checksum=str(checksum),
        )
        try:
            yield relation, minted
        finally:
            conn.execute(f"DROP VIEW IF EXISTS {relation}")

    return fake


def _use_map(monkeypatch, build_sylph_index, parquet: Path, **kwargs) -> None:
    monkeypatch.setattr(
        build_sylph_index, "open_reference_genome_map_stream", _fake_map_stream(parquet, **kwargs)
    )


def _genomes(path: Path, genome_idx: list[int]) -> Path:
    """The staged genome set: `(genome_idx BIGINT)`, no rows for every genome."""
    if not genome_idx:
        return _write_parquet(path, "SELECT NULL::BIGINT AS genome_idx WHERE false")
    values = ", ".join("(?::BIGINT)" for _ in genome_idx)
    return _write_parquet(path, f"SELECT * FROM (VALUES {values}) t(genome_idx)", genome_idx)


def _inputs(build_sylph_index, *, excluded, work_ticket_idx=42, genomes=None):
    return build_sylph_index.Inputs(
        reference_idx=7,
        work_ticket_idx=work_ticket_idx,
        sylph_excluded_feature_path=excluded,
        sylph_genome_path=genomes or _genomes(excluded.with_name("genomes.parquet"), []),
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

    def fake_build(conn, source, output_path):
        build["rows"] = conn.execute(
            f"SELECT genome_idx, read_id, chunk_index, sequence1 FROM {source}"
        ).fetchall()
        # Each source file's `genome_idx` column, in file and row order.
        [sorted_dir] = tmp_path.glob(
            f"ws*/{build_sylph_index.SOURCE_DIR}/{build_sylph_index.SORTED_SUBDIR}"
        )
        build["files"] = {
            f.name: [
                g
                for (g,) in duckdb.execute(f"SELECT genome_idx FROM read_parquet('{f}')").fetchall()
            ]
            for f in sorted(sorted_dir.glob("*.parquet"))
        }
        build["output_path"] = output_path
        Path(output_path).write_bytes(b"syldb")

    monkeypatch.setattr(build_sylph_index, "_run_sylph_index_create", fake_build)
    genome_map = _genome_map(
        tmp_path / "map.parquet", [(100, 10), (101, 10), (200, 10), (200, 20), (300, 30)]
    )
    _use_map(monkeypatch, build_sylph_index, genome_map)
    return build_sylph_index, genome_map, stream_capture, build


def test_source_is_the_mapped_unexcluded_chunks_sorted_by_genome(stubbed, tmp_path):
    build_sylph_index, genome_map, stream_capture, build = stubbed
    # 101 is excluded; 999 is an excluded feature of some other reference.
    excluded = _excluded(tmp_path / "excluded.parquet", [101, 999])
    out = asyncio.run(
        build_sylph_index.execute(
            _inputs(build_sylph_index, excluded=excluded),
            tmp_path / "ws",
        )
    )

    assert stream_capture == {"reference_idx": 7, "feature_idx": None}
    rows = build["rows"]
    # Three genomes, so a bucket each.
    assert build["files"] == {
        "00000.parquet": [10, 10, 10],
        "00001.parquet": [20],
        "00002.parquet": [30],
    }
    assert sorted(rows) == [
        (10, 100, 0, "ACGT"),
        (10, 100, 1, "GGGG"),
        (10, 200, 0, "AAAA"),
        (20, 200, 0, "AAAA"),
        (30, 300, 0, "CCCC"),
    ]

    expected = tmp_path / "derived" / "references" / "7" / "sylph" / "42.syl2db"
    # Built beside the final path, then renamed onto it.
    assert build["output_path"] == f"{expected}.partial"
    assert expected.read_bytes() == b"syldb"
    assert not Path(build["output_path"]).exists()
    meta = json.loads(Path(out["sylph_index_meta"]).read_text())
    assert meta == {
        "index_type": INDEX_TYPE_SYLPH,
        "fs_path": str(expected),
        "params": {
            "k": build_sylph_index.K,
            "c": build_sylph_index.C,
            "work_ticket_idx": 42,
            "two_stage": True,
            "screen_c": build_sylph_index.SCREEN_C,
            "min_sparse_kmers": build_sylph_index.MIN_SPARSE_KMERS,
        },
    }
    assert not (tmp_path / "ws" / build_sylph_index.SOURCE_DIR).exists()


def test_source_buckets_hold_consecutive_genomes_each_sorted(stubbed, tmp_path, monkeypatch):
    """With fewer buckets than genomes, each bucket holds a run of consecutive genomes,
    sorted, and no genome is split across two. Batches of two rows and a one-byte buffer
    write every bucket from several batches and several row groups."""
    build_sylph_index, _, _, build = stubbed
    monkeypatch.setattr(build_sylph_index, "_MAX_SOURCE_BUCKETS", 2)
    monkeypatch.setattr(build_sylph_index, "_SPLIT_BATCH_ROWS", 2)
    monkeypatch.setattr(build_sylph_index, "_SPLIT_BUFFER_BYTES", 1)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    asyncio.run(
        build_sylph_index.execute(_inputs(build_sylph_index, excluded=excluded), tmp_path / "ws")
    )
    # Genome ranks 0, 1, 2 into two buckets: 0 * 2 // 3, 1 * 2 // 3 = 0; 2 * 2 // 3 = 1.
    assert build["files"] == {"00000.parquet": [10, 10, 10, 10, 20], "00001.parquet": [30]}
    assert sorted(build["rows"]) == [
        (10, 100, 0, "ACGT"),
        (10, 100, 1, "GGGG"),
        (10, 101, 0, "TTTT"),
        (10, 200, 0, "AAAA"),
        (20, 200, 0, "AAAA"),
        (30, 300, 0, "CCCC"),
    ]


def test_a_split_that_fails_raises_its_own_error(stubbed, tmp_path, monkeypatch):
    """A split that fails partway through the chunk stream raises its own error, not the
    stream's unregister refusing a reader left open, and leaves no source behind."""
    build_sylph_index, _, _, build = stubbed
    monkeypatch.setattr(build_sylph_index, "_SPLIT_BATCH_ROWS", 2)

    def failing_add(self, data):
        raise OSError("disk full")

    monkeypatch.setattr(build_sylph_index.RowGroupBuffer, "add", failing_add)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(OSError, match="disk full"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded), tmp_path / "ws"
            )
        )
    assert "output_path" not in build
    assert not (tmp_path / "ws" / build_sylph_index.SOURCE_DIR).exists()


def test_the_split_raises_the_open_file_limit_for_its_buckets(stubbed, tmp_path, monkeypatch):
    build_sylph_index, _, _, _ = stubbed
    asked = []
    monkeypatch.setattr(build_sylph_index, "_raise_open_file_limit", asked.append)
    monkeypatch.setattr(build_sylph_index, "_MAX_SOURCE_BUCKETS", 2)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    asyncio.run(
        build_sylph_index.execute(_inputs(build_sylph_index, excluded=excluded), tmp_path / "ws")
    )
    assert asked == [2 + build_sylph_index._OPEN_FILE_HEADROOM]


def test_open_file_limit_is_raised_to_what_the_split_needs(monkeypatch):
    import resource

    from qiita_compute_orchestrator.jobs import build_sylph_index

    calls = []
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1024, 4096))
    monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: calls.append(limits))
    build_sylph_index._raise_open_file_limit(1000)
    assert calls == []
    build_sylph_index._raise_open_file_limit(1280)
    assert calls == [(1280, 4096)]
    with pytest.raises(RuntimeError, match="needs 5000 open files; the hard limit is 4096"):
        build_sylph_index._raise_open_file_limit(5000)


def test_a_genome_set_keeps_only_its_genomes_pairs(stubbed, tmp_path):
    """Feature 200 is in genomes 10 and 20. A genome set of 10 and 30 keeps 200 under
    10 and leaves its pair with 20 out, so genome 20 is not built."""
    build_sylph_index, _, _, build = stubbed
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    genomes = _genomes(tmp_path / "subset.parquet", [10, 30])
    asyncio.run(
        build_sylph_index.execute(
            _inputs(build_sylph_index, excluded=excluded, genomes=genomes), tmp_path / "ws"
        )
    )
    assert sorted(build["rows"]) == [
        (10, 100, 0, "ACGT"),
        (10, 100, 1, "GGGG"),
        (10, 101, 0, "TTTT"),
        (10, 200, 0, "AAAA"),
        (30, 300, 0, "CCCC"),
    ]


def test_each_build_ticket_writes_its_own_file(stubbed, tmp_path):
    build_sylph_index, genome_map, _, build = stubbed
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    paths = []
    for ticket in (1, 2):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded, work_ticket_idx=ticket),
                tmp_path / f"ws{ticket}",
            )
        )
        paths.append(build["output_path"].removesuffix(".partial"))
    assert paths[0] != paths[1]
    assert all(Path(p).exists() for p in paths)


def test_mapped_feature_without_chunks_refuses(stubbed, tmp_path, monkeypatch):
    build_sylph_index, _, _, _ = stubbed
    _use_map(
        monkeypatch,
        build_sylph_index,
        _genome_map(tmp_path / "map2.parquet", [(100, 10), (555, 10)]),
    )
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(ValueError, match=r"1 feature\(s\) of the genome map streamed no"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded),
                tmp_path / "ws",
            )
        )


def test_no_mapped_feature_with_chunks_refuses(stubbed, tmp_path, monkeypatch):
    """A stream with no chunk for any mapped feature splits into no bucket, and is refused
    by name rather than by a read of an empty source."""
    build_sylph_index, _, _, build = stubbed
    _use_map(
        monkeypatch,
        build_sylph_index,
        _genome_map(tmp_path / "map2.parquet", [(555, 10), (556, 20)]),
    )
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(ValueError, match=r"2 feature\(s\) of the genome map streamed no"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded),
                tmp_path / "ws",
            )
        )
    assert "output_path" not in build


def test_every_pair_excluded_refuses(stubbed, tmp_path):
    build_sylph_index, genome_map, _, _ = stubbed
    excluded = _excluded(tmp_path / "excluded.parquet", [100, 101, 200, 300])
    with pytest.raises(ValueError, match="no \\(feature, genome\\) pair is left"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded),
                tmp_path / "ws",
            )
        )


@pytest.mark.parametrize("max_buckets", [1024, 2], ids=["bucket-per-genome", "two-buckets"])
def test_real_build_from_chunks_matches_a_whole_contig_build(tmp_path, monkeypatch, max_buckets):
    """The real `sylph_index_create`, on the chunk rows the job hands it. A database
    built from whole contigs, with the job's parameters, is the oracle: sylph rejoins a
    contig's pieces in `order_by` order, so the two files must be byte-identical. The
    chunk rows come from `sequence_split_expr`, as the lake's do, and are written in
    random order; each contig spans several chunks, so a misordered rejoin changes the
    k-mers across a boundary, and with them the file. Both builds run on one thread,
    and the oracle's contigs share one `order_by` value so it names each genome as the
    job's `chunk_index` 0 does; the docs' "Grouping" paragraph and `order_by` parameter
    say why each is needed
    (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create). A profile
    of reads from two of the genomes names them by `genome_idx`. The source is split
    into a bucket per genome, and into two buckets read in batches of three rows."""
    from qiita_compute_orchestrator.jobs import build_sylph_index
    from qiita_compute_orchestrator.miint import open_miint_conn

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    monkeypatch.setattr(build_sylph_index, "_DUCKDB_THREADS", 1)
    monkeypatch.setattr(build_sylph_index, "_MAX_SOURCE_BUCKETS", max_buckets)
    if max_buckets == 2:
        monkeypatch.setattr(build_sylph_index, "_SPLIT_BATCH_ROWS", 3)
    rng = random.Random(7)
    contigs = {}  # feature_idx -> (genome_idx, sequence)
    for genome_idx, features in ((10, (100, 101)), (20, (200,)), (30, (300, 301))):
        for f in features:
            contigs[f] = (genome_idx, "".join(rng.choice("ACGT") for _ in range(160_000)))
    assert all(len(s) > 2 * CHUNK_SIZE for _, s in contigs.values())

    stream = tmp_path / "stream.parquet"
    oracle = tmp_path / "whole.syl2db"
    with open_miint_conn() as conn:
        conn.execute(
            "CREATE TABLE whole AS SELECT * FROM (VALUES "
            + ", ".join("(?::BIGINT, ?::BIGINT, ?::VARCHAR)" for _ in contigs)
            + ") t(genome_idx, read_id, sequence1)",
            [v for f, (g, s) in contigs.items() for v in (g, f, s)],
        )
        conn.execute(
            "COPY (SELECT w.read_id AS feature_idx, c.chunk_index, c.chunk_data"
            f" FROM whole w, UNNEST({sequence_split_expr('w.sequence1')}) u(c)"
            f" ORDER BY random()) TO '{stream}' (FORMAT PARQUET)"
        )
        conn.execute("CREATE VIEW whole_v AS SELECT *, 0::BIGINT AS ord FROM whole")
        conn.execute(
            "SELECT * FROM sylph_index_create('whole_v', ?, genome_id := 'genome_idx',"
            f" order_by := 'ord', k := {build_sylph_index.K}, c := {build_sylph_index.C},"
            f" two_stage := true, screen_c := {build_sylph_index.SCREEN_C},"
            f" min_sparse_kmers := {build_sylph_index.MIN_SPARSE_KMERS}, threads := 1)",
            [str(oracle)],
        ).fetchall()

    monkeypatch.setattr(build_sylph_index, "open_reference_chunk_stream", _fake_stream(stream, {}))
    _use_map(
        monkeypatch,
        build_sylph_index,
        _genome_map(tmp_path / "map.parquet", [(f, g) for f, (g, _) in contigs.items()]),
    )
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    out = asyncio.run(
        build_sylph_index.execute(
            _inputs(build_sylph_index, excluded=excluded),
            tmp_path / "ws",
        )
    )
    built = Path(json.loads(Path(out["sylph_index_meta"]).read_text())["fs_path"])
    assert built.read_bytes() == oracle.read_bytes()

    reads = []
    for read_id in range(20_000):
        _, s = contigs[rng.choice((100, 101, 200))]
        p = rng.randrange(0, len(s) - 300)
        reads.append((read_id, s[p : p + 150], s[p + 150 : p + 300]))
    with open_miint_conn() as conn:
        conn.execute("CREATE TABLE r (read_id BIGINT, sequence1 VARCHAR, sequence2 VARCHAR)")
        conn.executemany("INSERT INTO r VALUES (?, ?, ?)", reads)
        names = conn.execute(
            "SELECT genome_name FROM sylph_profile('r', ?) ORDER BY 1", [str(built)]
        ).fetchall()
    assert names == [("10",), ("20",)]


def test_a_map_out_of_step_with_postgres_refuses(stubbed, tmp_path, monkeypatch):
    """The lake's map is checked against the count Postgres answered with: a map short
    of a pair would build that feature's genome without it."""
    build_sylph_index, genome_map, _, build = stubbed
    _use_map(monkeypatch, build_sylph_index, genome_map, pair_count=6)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(ValueError, match="listed 5 feature-to-genome link"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded), tmp_path / "ws"
            )
        )
    assert "output_path" not in build


def test_a_failed_build_leaves_no_file(stubbed, tmp_path, monkeypatch):
    """A build that fails after sylph started writing leaves nothing at the final path
    or beside it."""
    build_sylph_index, _, _, _ = stubbed
    written: dict = {}

    def failing_build(conn, source, output_path):
        Path(output_path).write_bytes(b"half")
        written["path"] = output_path
        raise RuntimeError("killed")

    monkeypatch.setattr(build_sylph_index, "_run_sylph_index_create", failing_build)
    excluded = _excluded(tmp_path / "excluded.parquet", [])
    with pytest.raises(RuntimeError, match="killed"):
        asyncio.run(
            build_sylph_index.execute(
                _inputs(build_sylph_index, excluded=excluded), tmp_path / "ws"
            )
        )
    final = tmp_path / "derived" / "references" / "7" / "sylph" / "42.syl2db"
    assert written["path"] == f"{final}.partial"
    assert not final.exists()
    assert not Path(written["path"]).exists()

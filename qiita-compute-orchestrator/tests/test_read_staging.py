"""Unit tests for read_staging's per-slot DuckDB caps.

`per_slot_caps` splits a memory budget across `concurrency` in-flight
prep_samples/runs. Under SLURM the budget is the cgroup; off SLURM the literal is a
ceiling bounded by detected host RAM, the same contract as
`resolve_duckdb_memory_gb` — these tests pin that bound (and its fail-soft).
"""

from __future__ import annotations

import contextlib
import os
from pathlib import Path

import duckdb
import pytest
from qiita_common.parquet import parquet_source

from qiita_compute_orchestrator import read_staging


def _caps(
    monkeypatch,
    ram: int | None,
    *,
    concurrency: int = 2,
    threads: int = 4,
    fallback_memory_gb: int = 7,
) -> tuple[int, int]:
    """per_slot_caps off SLURM with `ram` as the detected host RAM."""
    monkeypatch.delenv("SLURM_MEM_PER_NODE", raising=False)
    monkeypatch.setattr(read_staging, "detected_ram_gb", lambda: ram)
    return read_staging.per_slot_caps(
        concurrency, threads=threads, fallback_memory_gb=fallback_memory_gb
    )


def test_roomy_host_keeps_literal(monkeypatch):
    assert _caps(monkeypatch, 128) == (7, 4)


def test_small_host_gets_even_share_of_ram(monkeypatch):
    # 12 GB host, 2 slots x 4 threads: usable = 12 - headroom(8) = 6, so each
    # slot gets 6 // 2 = 3 instead of the 7 GB literal the host can't back.
    assert _caps(monkeypatch, 12) == (3, 4)


def test_tiny_host_floors_at_one(monkeypatch):
    # usable = 7 - headroom(8) = 1 → 1 // 2 = 0 → the same >= 1 floor resolve has.
    assert _caps(monkeypatch, 7) == (1, 4)


def test_detection_failure_keeps_literal(monkeypatch):
    assert _caps(monkeypatch, None) == (7, 4)


def test_under_slurm_detected_ram_is_irrelevant(monkeypatch):
    # The cgroup wins under SLURM: (48 - headroom(8)) // 2 = 21, and a 4 GB
    # detected-RAM reading must not shrink it.
    monkeypatch.setenv("SLURM_MEM_PER_NODE", str(48 * 1024))
    monkeypatch.setattr(read_staging, "detected_ram_gb", lambda: 4)
    assert read_staging.per_slot_caps(2, threads=4, fallback_memory_gb=7) == (21, 4)


# ---------------------------------------------------------------------------
# write_read_parts: the shared per-prep_sample writer.
#   - default mode (sequence_index verbatim): ingest_reads / ingest_ena_reads,
#     whose intermediate is already per-prep_sample.
#   - numbered_across_prep_samples (ROW_NUMBER + per-prep_sample filter): golay_demux,
#     whose demux intermediate numbers its rows across all prep_samples.
# ---------------------------------------------------------------------------

_OUT_COLS = [
    "prep_sample_idx",
    "sequence_idx",
    "read_id",
    "sequence1",
    "qual1",
    "sequence2",
    "qual2",
]


_SOURCE_COLS = ["prep_sample_idx", "sequence_index", *_OUT_COLS[2:]]


def _write_source(path: Path, rows: list[tuple], columns: list[str]) -> None:
    """Write a tiny source parquet from python rows. The index columns are BIGINT
    (the writer does arithmetic on the local index); the rest VARCHAR."""
    col_defs = ", ".join(
        f"{c} BIGINT" if c in ("sequence_index", "prep_sample_idx") else f"{c} VARCHAR"
        for c in columns
    )
    with duckdb.connect() as conn:
        conn.execute(f"CREATE TABLE src ({col_defs})")
        placeholders = ", ".join("?" for _ in columns)
        conn.executemany(f"INSERT INTO src VALUES ({placeholders})", rows)
        conn.execute(f"COPY src TO '{path}' (FORMAT PARQUET)")


def _read_out(path: Path) -> list[dict]:
    with duckdb.connect() as conn:
        cur = conn.execute(
            f"SELECT {', '.join(_OUT_COLS)} FROM read_parquet('{parquet_source(path)}') "
            "ORDER BY sequence_idx"
        )
        names = [d[0] for d in cur.description]
        return [dict(zip(names, r)) for r in cur.fetchall()]


def test_write_read_parts_default_mode(tmp_path):
    """ingest shape: sequence_idx = sequence_index + start - 1, verbatim."""
    src = tmp_path / "intermediate.parquet"
    _write_source(
        src,
        [
            (1, "rA", "ACGT", "IIII", "TTTT", "JJJJ"),
            (2, "rB", "GGCC", "IIII", "AAAA", "JJJJ"),
            (3, "rC", "TTAA", "IIII", "CCCC", "JJJJ"),
        ],
        ["sequence_index", "read_id", "sequence1", "qual1", "sequence2", "qual2"],
    )
    out = tmp_path / "read.parquet"
    assert read_staging.write_read_parts(src, 42, 100, out, tmp_path, 1, 1, minted_count=3) == 1
    rows = _read_out(out)
    assert [r["sequence_idx"] for r in rows] == [100, 101, 102]
    assert all(r["prep_sample_idx"] == 42 for r in rows)
    assert [r["read_id"] for r in rows] == ["rA", "rB", "rC"]
    assert rows[0]["sequence2"] == "TTTT"  # R2 carries through
    assert not (tmp_path / "read.parquet.partial").exists()


def test_write_read_parts_numbered_across_prep_samples_renumbers_per_prep_sample(tmp_path):
    """An intermediate numbered across ALL prep_samples (golay's) is re-numbered
    densely 1..count per prep_sample via ROW_NUMBER + a per-prep_sample filter, regardless
    of the gappy global sequence_index."""
    src = tmp_path / "demuxed.parquet"
    _write_source(
        src,
        [
            (9, 1, "s9a", "AAAA", "IIII", None, None),
            (7, 2, "s7a", "CCCC", "IIII", None, None),
            (9, 3, "s9b", "GGGG", "IIII", None, None),
            (7, 4, "s7b", "TTTT", "IIII", None, None),
            (7, 5, "s7c", "ACAC", "IIII", None, None),
        ],
        _SOURCE_COLS,
    )
    out = tmp_path / "read.parquet"
    read_staging.write_read_parts(
        src,
        7,
        500,
        out,
        tmp_path,
        1,
        1,
        minted_count=3,
        numbered_across_prep_samples=True,
    )
    rows = _read_out(out)
    assert [r["read_id"] for r in rows] == ["s7a", "s7b", "s7c"]
    assert [r["sequence_idx"] for r in rows] == [500, 501, 502]
    assert all(r["prep_sample_idx"] == 7 for r in rows)


@pytest.mark.parametrize(
    ("mates", "expected"),
    [
        (read_staging.Mates.PAIRS_ONLY, [(100, "rA", "TTTT"), (101, "rC", "CCCC")]),
        (read_staging.Mates.DROP, [(100, "rA", None), (101, "rB", None), (102, "rC", None)]),
    ],
)
def test_write_read_parts_mates(tmp_path, mates, expected):
    """PAIRS_ONLY renumbers the pairs densely; DROP keeps every row's numbering."""
    src = tmp_path / "intermediate.parquet"
    _write_source(
        src,
        [
            (1, "rA", "ACGT", "IIII", "TTTT", "JJJJ"),
            (2, "rB", "GGCC", "IIII", None, None),
            (3, "rC", "TTAA", "IIII", "CCCC", "JJJJ"),
        ],
        ["sequence_index", "read_id", "sequence1", "qual1", "sequence2", "qual2"],
    )
    out = tmp_path / "read.parquet"
    read_staging.write_read_parts(
        src, 42, 100, out, tmp_path, 1, 1, minted_count=len(expected), mates=mates
    )
    rows = _read_out(out)
    assert [(r["sequence_idx"], r["read_id"], r["sequence2"]) for r in rows] == expected
    assert all((r["qual2"] is None) == (r["sequence2"] is None) for r in rows)


def test_write_read_parts_numbered_across_prep_samples_filters_on_a_bound_prep_sample_idx(tmp_path):
    """The per-prep_sample slice is `prep_sample_idx = ?` with the writer's own argument bound,
    not caller SQL: a prep_sample absent from the pool fails loudly and publishes
    nothing, and a present one gets only its own rows."""
    src = tmp_path / "demuxed.parquet"
    _write_source(
        src,
        [(70, 1, "s70", "AAAA", "IIII", None, None), (7, 2, "s7", "CCCC", "IIII", None, None)],
        _SOURCE_COLS,
    )
    out = tmp_path / "read.parquet"
    with pytest.raises(ValueError, match="no reads to write for prep_sample 8"):
        read_staging.write_read_parts(
            src, 8, 1, out, tmp_path, 1, 1, minted_count=1, numbered_across_prep_samples=True
        )
    assert not out.exists()
    read_staging.write_read_parts(
        src, 7, 1, out, tmp_path, 1, 1, minted_count=1, numbered_across_prep_samples=True
    )
    assert [r["read_id"] for r in _read_out(out)] == ["s7"]


def test_write_read_parts_numbered_across_prep_samples_filters_every_scan(tmp_path, monkeypatch):
    """Every scan of an intermediate numbered across prep_samples in a part's write carries the
    `prep_sample_idx` filter."""
    src = tmp_path / "demuxed.parquet"
    _write_source(
        src,
        [(9, 1, "s9", "AAAA", "IIII", None, None), (7, 2, "s7", "CCCC", "IIII", None, None)],
        _SOURCE_COLS,
    )
    copies: list[tuple[str, list]] = []
    real_open_conn = read_staging.open_conn

    @contextlib.contextmanager
    def recording_open_conn():
        with real_open_conn() as conn:

            class Recorder:
                def execute(self, sql, params=None):
                    if sql.startswith("COPY"):
                        copies.append((sql, params))
                    return conn.execute(sql, params)

                def __getattr__(self, name):
                    return getattr(conn, name)

            yield Recorder()

    monkeypatch.setattr(read_staging, "open_conn", recording_open_conn)
    read_staging.write_read_parts(
        src,
        7,
        1,
        tmp_path / "read.parquet",
        tmp_path,
        1,
        1,
        minted_count=1,
        numbered_across_prep_samples=True,
    )
    assert copies
    with duckdb.connect() as conn:
        for sql, params in copies:
            select = sql[len("COPY (") : sql.rindex(") TO")]
            plan = "\n".join(row[1] for row in conn.execute(f"EXPLAIN {select}", params).fetchall())
            scans = plan.count("READ_PARQUET")
            assert scans == 2, plan
            assert plan.count("Filters: prep_sample_idx = 7") == scans, plan


def _many_reads(path: Path, n: int, *, gap_at: int | None = None) -> None:
    """`n` reads with a dense 1..n `sequence_index`, written out of order, or with one
    index skipped at `gap_at`."""
    gap = gap_at if gap_at is not None else n + 1
    with duckdb.connect() as conn:
        conn.execute(
            f"COPY (SELECT i + (CASE WHEN i >= {gap} THEN 1 ELSE 0 END) "
            f"AS sequence_index, 'r' || i AS read_id, repeat(md5(i::VARCHAR), 4) AS sequence1, "
            f"NULL::UTINYINT[] AS qual1, NULL::VARCHAR AS sequence2, NULL::UTINYINT[] AS qual2 "
            f"FROM range(1, {n} + 1) t(i) ORDER BY hash(i)) TO '{path}' (FORMAT PARQUET)"
        )


def test_write_read_parts_writes_ordered_parts_with_disjoint_ranges(tmp_path, monkeypatch):
    """Each part is sorted, every part's range sits below the next one's, and together
    they hold every read once, even from an intermediate written out of order."""
    src = tmp_path / "intermediate.parquet"
    _many_reads(src, 20_000)
    monkeypatch.setattr(read_staging, "READ_PART_TARGET_BYTES", 500_000)
    out = tmp_path / "read.parquet"
    parts = read_staging.write_read_parts(src, 42, 1_000, out, tmp_path, 1, 2, minted_count=20_000)
    assert parts > 2
    with duckdb.connect() as conn:
        conn.execute("SET preserve_insertion_order=true")
        ranges = conn.execute(
            f"SELECT min(sequence_idx), max(sequence_idx), count(*) "
            f"FROM read_parquet('{out}/*.parquet', filename=true) "
            "GROUP BY filename ORDER BY filename"
        ).fetchall()
        steps = conn.execute(
            f"SELECT count(*) FILTER (WHERE d <> 1) FROM (SELECT sequence_idx - lag(sequence_idx) "
            f"OVER (ORDER BY filename, file_row_number) AS d FROM read_parquet('{out}/*.parquet', "
            "filename=true, file_row_number=true))"
        ).fetchone()[0]
    assert len(ranges) == parts
    assert ranges[0][0] == 1_000 and ranges[-1][1] == 20_999
    assert all(a[1] < b[0] for a, b in zip(ranges, ranges[1:]))
    assert sum(r[2] for r in ranges) == 20_000
    assert steps == 0, "rows at rest are not in sequence_idx order"
    assert not (tmp_path / "read.parquet.partial").exists()


def test_write_read_parts_pairs_only_numbers_the_pairs_densely_across_parts(tmp_path, monkeypatch):
    """The filter applies to the count and to every part's slice: half the rows are
    unpaired, and the pairs alone fill 1_000.. with no gap between parts."""
    src = tmp_path / "intermediate.parquet"
    with duckdb.connect() as conn:
        conn.execute(
            "COPY (SELECT i AS sequence_index, 'r' || i AS read_id, "
            "repeat(md5(i::VARCHAR), 4) AS sequence1, NULL::UTINYINT[] AS qual1, "
            "CASE WHEN i % 2 = 0 THEN 'ACGT' END AS sequence2, NULL::UTINYINT[] AS qual2 "
            f"FROM range(1, 20_001) t(i) ORDER BY hash(i)) TO '{src}' (FORMAT PARQUET)"
        )
    monkeypatch.setattr(read_staging, "READ_PART_TARGET_BYTES", 500_000)
    out = tmp_path / "read.parquet"
    parts = read_staging.write_read_parts(
        src,
        42,
        1_000,
        out,
        tmp_path,
        1,
        2,
        minted_count=10_000,
        mates=read_staging.Mates.PAIRS_ONLY,
    )
    assert parts > 2
    rows = _read_out(out)
    assert [r["sequence_idx"] for r in rows] == list(range(1_000, 11_000))
    assert [r["read_id"] for r in rows] == [f"r{i}" for i in range(2, 20_001, 2)]
    assert not (tmp_path / "read.parquet.partial").exists()


def test_write_read_parts_refuses_an_index_with_a_gap_and_publishes_nothing(tmp_path, monkeypatch):
    """The slicing assumes a dense local index; a gap would drop a read silently, so
    the row count is checked and nothing is published."""
    src = tmp_path / "intermediate.parquet"
    _many_reads(src, 5_000, gap_at=2_500)
    monkeypatch.setattr(read_staging, "READ_PART_TARGET_BYTES", 100_000)
    out = tmp_path / "read.parquet"
    with pytest.raises(ValueError, match="dropped rows"):
        read_staging.write_read_parts(src, 42, 1, out, tmp_path, 1, 2, minted_count=5_000)
    assert not out.exists()
    assert not (tmp_path / "read.parquet.partial").exists()


def _three_rows_one_unpaired(path: Path) -> None:
    _write_source(
        path,
        [
            (1, "rA", "ACGT", "IIII", "TTTT", "JJJJ"),
            (2, "rB", "GGCC", "IIII", None, None),
            (3, "rC", "TTAA", "IIII", "CCCC", "JJJJ"),
        ],
        ["sequence_index", "read_id", "sequence1", "qual1", "sequence2", "qual2"],
    )


@pytest.mark.parametrize("minted", [2, 4])
def test_write_read_parts_refuses_a_count_other_than_the_minted_one(tmp_path, minted):
    """Fewer rows than minted would leave part of the range unused, and more would
    number rows past its end; either is refused and nothing is published."""
    src = tmp_path / "intermediate.parquet"
    _three_rows_one_unpaired(src)
    out = tmp_path / "read.parquet"
    with pytest.raises(ValueError, match=f"keeps 3 reads .* but {minted} sequence_idx"):
        read_staging.write_read_parts(src, 42, 100, out, tmp_path, 1, 1, minted_count=minted)
    assert not out.exists()
    assert not (tmp_path / "read.parquet.partial").exists()


@pytest.mark.parametrize("mates", list(read_staging.Mates))
def test_count_kept_rows_is_the_count_write_read_parts_writes(tmp_path, mates):
    """A caller that mints `count_kept_rows` gets a range that the write fills exactly."""
    src = tmp_path / "intermediate.parquet"
    _three_rows_one_unpaired(src)
    with duckdb.connect() as conn:
        count = read_staging.count_kept_rows(conn, src, mates)
    out = tmp_path / "read.parquet"
    read_staging.write_read_parts(
        src, 42, 100, out, tmp_path, 1, 1, minted_count=count, mates=mates
    )
    assert count == len(_read_out(out)) == (2 if mates == read_staging.Mates.PAIRS_ONLY else 3)


def test_count_kept_rows_keeps_one_prep_sample_of_an_intermediate_numbered_across_them(
    tmp_path,
):
    src = tmp_path / "demuxed.parquet"
    _write_source(
        src,
        [
            (9, 1, "s9a", "AAAA", "IIII", "TTTT", "JJJJ"),
            (7, 2, "s7a", "CCCC", "IIII", "GGGG", "JJJJ"),
            (7, 3, "s7b", "TTTT", "IIII", None, None),
        ],
        _SOURCE_COLS,
    )
    with duckdb.connect() as conn:
        assert read_staging.count_kept_rows(conn, src, prep_sample_idx=7) == 2
        assert (
            read_staging.count_kept_rows(
                conn, src, read_staging.Mates.PAIRS_ONLY, prep_sample_idx=7
            )
            == 1
        )


def test_kept_rows_filter_refuses_a_value_that_is_not_a_mates_member():
    with pytest.raises(ValueError, match="unknown mates"):
        read_staging._kept_rows_filter("other", None)


def test_stage_fastq_intermediate_refuses_interleaved_with_a_reverse_file(tmp_path):
    """`interleaved` names one file holding both mates, so a second file is refused
    before anything is read."""
    with pytest.raises(ValueError, match="interleaved names one file"):
        read_staging.stage_fastq_intermediate(
            tmp_path / "R1.fastq",
            tmp_path / "R2.fastq",
            tmp_path / "intermediate.parquet",
            tmp_path,
            1,
            1,
            interleaved=True,
        )
    assert not (tmp_path / "intermediate.parquet").exists()


def test_link_read_parts_links_each_part_or_a_single_file(tmp_path):
    parts = tmp_path / "durable" / "read.parquet"
    parts.mkdir(parents=True)
    for name in ("part_00000.parquet", "part_00001.parquet"):
        (parts / name).write_bytes(name.encode())
    single = tmp_path / "older" / "read.parquet"
    single.parent.mkdir()
    single.write_bytes(b"one file")
    register = tmp_path / "register"
    register.mkdir()
    read_staging.link_read_parts(parts, register, 7)
    read_staging.link_read_parts(single, register, 8)
    assert sorted(p.name for p in register.iterdir()) == [
        "7_part_00000.parquet",
        "7_part_00001.parquet",
        "8.parquet",
    ]
    assert os.stat(register / "8.parquet").st_ino == os.stat(single).st_ino


def test_hardlink_shares_inode(tmp_path):
    src = tmp_path / "durable.parquet"
    src.write_bytes(b"payload-bytes")
    dst = tmp_path / "register" / "1.parquet"
    dst.parent.mkdir()
    read_staging.hardlink(src, dst)
    assert dst.read_bytes() == b"payload-bytes"
    assert os.stat(src).st_ino == os.stat(dst).st_ino


def test_hardlink_replaces_existing_dst(tmp_path):
    src = tmp_path / "durable.parquet"
    src.write_bytes(b"new")
    dst = tmp_path / "1.parquet"
    dst.write_bytes(b"stale")
    read_staging.hardlink(src, dst)
    assert dst.read_bytes() == b"new"
    assert os.stat(src).st_ino == os.stat(dst).st_ino

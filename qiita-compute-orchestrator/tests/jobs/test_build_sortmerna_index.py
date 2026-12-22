"""Tests for `build_sortmerna_index.execute`.

The chunk stream (`open_reference_chunk_stream`) is stubbed with a local chunk Parquet
and the SortMeRNA build (`_run_sortmerna_build`) with one that writes index files;
`tests/integration/test_amplicon_e2e.py` builds a real one.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from qiita_common.duckdb_relation import registered
from qiita_common.models import (
    INDEX_BUILD_TICKET_PARAM,
    INDEX_TYPE_SORTMERNA,
    SHA256SUMS_SHA256_PARAM,
)
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_META_BINDING,
    SORTMERNA_INDEX_SUBDIR,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
)

from qiita_compute_orchestrator import node_cache
from qiita_compute_orchestrator.jobs import _sortmerna_index, build_sortmerna_index


def _chunks(path: Path, rows: list[tuple[int, int, str]]) -> Path:
    values = ", ".join("(?::BIGINT, ?::INTEGER, ?::VARCHAR)" for _ in rows)
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            f"COPY (SELECT * FROM (VALUES {values}) t(feature_idx, chunk_index, chunk_data))"
            f" TO '{path}' (FORMAT PARQUET)",
            [v for r in rows for v in r],
        )
    return path


@pytest.fixture
def stubbed(tmp_path, monkeypatch):
    """Features 2 (two chunks) and 1 stream out of order; the build writes two index
    files."""
    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    stream = _chunks(tmp_path / "stream.parquet", [(2, 1, "GGGG"), (1, 0, "TTTT"), (2, 0, "ACGT")])
    captured: dict = {}

    @asynccontextmanager
    async def fake_stream(conn, *, reference_idx, feature_idx, relation="reference_chunks"):
        captured["reference_idx"] = reference_idx
        captured["feature_idx"] = feature_idx
        with registered(conn, relation, pq.read_table(stream)):
            yield relation

    def fake_build(conn, fasta, index_dir):
        captured["fasta"] = Path(fasta).read_text()
        captured["builds"] = captured.get("builds", 0) + 1
        Path(index_dir).mkdir()
        for name in ("1234.bursttrie_0.dat", "1234.stats"):
            (Path(index_dir) / name).write_bytes(b"x")

    monkeypatch.setattr(build_sortmerna_index, "open_reference_chunk_stream", fake_stream)
    monkeypatch.setattr(build_sortmerna_index, "_run_sortmerna_build", fake_build)
    monkeypatch.setattr(_sortmerna_index, "linked_sortmerna_version", lambda conn: "v4.3.7")
    return captured


def _run(tmp_path, work_ticket_idx=42):
    inputs = build_sortmerna_index.Inputs(reference_idx=7, work_ticket_idx=work_ticket_idx)
    return asyncio.run(build_sortmerna_index.execute(inputs, tmp_path / "ws"))


def test_builds_a_sealed_index_folder_and_its_meta(stubbed, tmp_path):
    out = _run(tmp_path)
    relpath = "references/7/sortmerna/42"
    folder = tmp_path / "derived" / relpath
    assert stubbed["reference_idx"] == 7 and stubbed["feature_idx"] is None
    # The whole reference, one record per feature, chunks in order.
    assert stubbed["fasta"] == ">1\nTTTT\n>2\nACGTGGGG\n"
    assert {p.name for p in folder.iterdir()} == {
        SORTMERNA_INDEX_SUBDIR,
        node_cache.MANIFEST,
        node_cache.SHA256SUMS,
    }
    for f in folder.rglob("*"):
        if f.is_file():
            assert not f.stat().st_mode & 0o222, f"{f} is writable"

    meta = json.loads(out[SORTMERNA_INDEX_META_BINDING].read_text())
    fields = {
        SORTMERNA_SEED_WIN_LEN_PARAM: SORTMERNA_SEED_WIN_LEN,
        SORTMERNA_VERSION_PARAM: "v4.3.7",
    }
    sums = meta["params"][SHA256SUMS_SHA256_PARAM]
    assert meta == {
        "index_type": INDEX_TYPE_SORTMERNA,
        "fs_path": relpath,
        "params": {**fields, SHA256SUMS_SHA256_PARAM: sums, INDEX_BUILD_TICKET_PARAM: 42},
    }
    # The recorded hash names the folder, and its manifest carries what a job checks.
    manifest = node_cache.verify_sealed(folder, sums)
    assert {k: manifest[k] for k in fields} == fields


def test_a_retry_keeps_the_folder_an_earlier_attempt_sealed(stubbed, tmp_path):
    first = json.loads(_run(tmp_path)[SORTMERNA_INDEX_META_BINDING].read_text())
    again = json.loads(_run(tmp_path)[SORTMERNA_INDEX_META_BINDING].read_text())
    assert again == first
    assert stubbed["builds"] == 1
    _run(tmp_path, work_ticket_idx=43)
    sortmerna = tmp_path / "derived" / "references" / "7" / "sortmerna"
    assert sorted(p.name for p in sortmerna.iterdir()) == ["42", "43"]


def test_a_retry_refuses_a_folder_changed_since_it_was_sealed(stubbed, tmp_path):
    _run(tmp_path)
    stats = (
        tmp_path / "derived" / "references/7/sortmerna/42" / SORTMERNA_INDEX_SUBDIR / "1234.stats"
    )
    stats.chmod(0o640)
    stats.write_bytes(b"y")
    with pytest.raises(node_cache.SealedFolderInvalid):
        _run(tmp_path)


def test_a_retry_on_another_sortmerna_refuses_the_earlier_folder(stubbed, tmp_path, monkeypatch):
    _run(tmp_path)
    monkeypatch.setattr(_sortmerna_index, "linked_sortmerna_version", lambda conn: "v4.3.8")
    with pytest.raises(ValueError, match="Submit a new build-sortmerna-index ticket"):
        _run(tmp_path)


def test_a_failed_build_leaves_no_folder(stubbed, tmp_path, monkeypatch):
    def fail(*_):
        raise RuntimeError("save_sortmerna_index failed")

    monkeypatch.setattr(build_sortmerna_index, "_run_sortmerna_build", fail)
    with pytest.raises(RuntimeError, match="save_sortmerna_index failed"):
        _run(tmp_path)
    sortmerna = tmp_path / "derived" / "references" / "7" / "sortmerna"
    assert list(sortmerna.iterdir()) == []


def test_a_build_miint_does_not_report_as_succeeded_raises(tmp_path):
    """`_run_sortmerna_build` raises on any result but one `success` row, against a
    stand-in `save_sortmerna_index` (a table macro)."""
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE MACRO save_sortmerna_index(ref, dir, seed_win_len := 0) AS TABLE"
            " SELECT false AS success"
        )
        with pytest.raises(RuntimeError, match=r"save_sortmerna_index returned \[\(False,\)\]"):
            build_sortmerna_index._run_sortmerna_build(conn, tmp_path / "r.fasta", tmp_path / "i")


@pytest.mark.parametrize("n", [0, 2])
def test_the_linked_sortmerna_version_needs_exactly_one_row(n):
    """`linked_sortmerna_version` against a stand-in `miint_versions()` (a table macro)."""
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE MACRO miint_versions() AS TABLE"
            f" SELECT 'sortmerna' AS library, 'v' || i AS version FROM range({n}) t(i)"
        )
        with pytest.raises(RuntimeError, match=f"{n} sortmerna row"):
            _sortmerna_index.linked_sortmerna_version(conn)


def test_an_empty_reference_refuses(stubbed, tmp_path, monkeypatch):
    empty = tmp_path / "empty.parquet"
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "COPY (SELECT NULL::BIGINT AS feature_idx, NULL::INTEGER AS chunk_index,"
            f" NULL::VARCHAR AS chunk_data WHERE false) TO '{empty}' (FORMAT PARQUET)"
        )

    @asynccontextmanager
    async def empty_stream(conn, *, reference_idx, feature_idx, relation="reference_chunks"):
        with registered(conn, relation, pq.read_table(empty)):
            yield relation

    monkeypatch.setattr(build_sortmerna_index, "open_reference_chunk_stream", empty_stream)
    with pytest.raises(ValueError, match="no sequence chunks"):
        _run(tmp_path)

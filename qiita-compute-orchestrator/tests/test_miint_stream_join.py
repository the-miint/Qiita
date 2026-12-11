"""`stream_on_probe_side`: the hash joins of the two jobs that join a registered Arrow
stream build on the sized side while it is held, and on the stream without it (the
control). Plans are read from `EXPLAIN (FORMAT JSON)`, whose hash-join nodes list the
probe side first and the build side second."""

from __future__ import annotations

import json

import duckdb
import pyarrow as pa
import pytest
from qiita_common import analytic
from qiita_common.duckdb_relation import registered

from qiita_compute_orchestrator.jobs.reference_derive_chunks import chunks_select
from qiita_compute_orchestrator.miint import stream_on_probe_side

_STREAM = "streamed"
_ARROW_SCAN = "PYTHON_ARROW_SCAN"


def _setting(conn) -> str:
    return conn.execute("SELECT current_setting('disabled_optimizers')").fetchall()[0][0]


def _leaf(node: dict) -> str:
    while node.get("children"):
        node = node["children"][0]
    return node["name"]


def _build_sides(conn, sql: str, params: list) -> list[str]:
    """The leaf operator under the build side of each hash join in `sql`'s plan."""
    plan = json.loads(conn.execute(f"EXPLAIN (FORMAT JSON) {sql}", params).fetchall()[0][1])
    sides, todo = [], list(plan)
    while todo:
        node = todo.pop()
        if node["name"] == "HASH_JOIN":
            sides.append(_leaf(node["children"][1]))
        todo.extend(node.get("children", []))
    return sides


def _chunk_copy(conn, tmp_path):
    masked = tmp_path / "masked.parquet"
    conn.execute(
        "CREATE TABLE kept AS SELECT range AS feature_idx FROM range(100000);"
        "CREATE TABLE id_map AS SELECT 'h' AS sequence_hash, 1::BIGINT AS feature_idx;"
        f"COPY (SELECT 'h' AS sequence_hash, 0 AS chunk_index, 'ACGT' AS chunk_data)"
        f" TO '{masked}'"
    )
    stream = pa.table(
        {
            "feature_idx": pa.array([1, 2], pa.int64()),
            "chunk_index": pa.array([0, 0], pa.int64()),
            "chunk_data": pa.array(["ACGT", "TTTT"]),
        }
    )
    return stream, chunks_select(_STREAM), [str(masked)]


def _genome_lengths(conn, tmp_path):
    conn.execute(
        f"CREATE TABLE {analytic.MAP_TABLE} AS"
        " SELECT range AS contig_id, range // 10 AS genome_id FROM range(100000)"
    )
    stream = pa.table(
        {
            "feature_idx": pa.array([1, 2], pa.int64()),
            "sequence_length_bp": pa.array([10, 20], pa.int64()),
        }
    )
    sql = analytic.genome_lengths_table_sql(_STREAM)
    return stream, sql, []


@pytest.mark.parametrize("query", [_chunk_copy, _genome_lengths], ids=["chunk-copy", "lengths"])
@pytest.mark.parametrize("held", [True, False], ids=["held", "control"])
def test_the_stream_is_probed_while_held(tmp_path, query, held):
    with duckdb.connect() as conn:
        stream, sql, params = query(conn, tmp_path)
        with registered(conn, _STREAM, stream.to_reader()):
            if held:
                with stream_on_probe_side(conn):
                    sides = _build_sides(conn, sql, params)
            else:
                sides = _build_sides(conn, sql, params)
    assert sides
    assert (_ARROW_SCAN in sides) is not held


def test_the_optimizer_is_restored_on_a_normal_exit_only():
    with duckdb.connect() as conn:
        before = _setting(conn)
        with stream_on_probe_side(conn):
            assert _setting(conn) == "build_side_probe_side"
        assert _setting(conn) == before
        with pytest.raises(RuntimeError, match="the job's own"), stream_on_probe_side(conn):
            raise RuntimeError("the job's own")
        assert _setting(conn) == "build_side_probe_side"


def test_a_stream_written_as_the_right_input_is_still_hashed():
    """The hold keeps each join's written right input as its build side; it does not
    move a stream written there."""
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE kept AS SELECT range AS feature_idx FROM range(100000)")
        stream = pa.table({"feature_idx": pa.array([1, 2], pa.int64())})
        with registered(conn, _STREAM, stream.to_reader()), stream_on_probe_side(conn):
            sides = _build_sides(
                conn, f"SELECT * FROM kept SEMI JOIN {_STREAM} USING (feature_idx)", []
            )
    assert sides == [_ARROW_SCAN]

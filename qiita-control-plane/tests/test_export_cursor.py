"""`_export_query_to_parquet` reads through a `DECLARE`d cursor, and the plan that the
cursor gets for the de novo genome-map export returns rows before it has read the
table. `_export_cursor_statement` carries why and the live measurement."""

import asyncio
import json
import threading

import asyncpg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qiita_common.assembly_constants import KIND_LCG, KIND_MAG, KIND_UNBINNED

from qiita_control_plane.actions.library import (
    _CHUNK_SIZE,
    _export_cursor_statement,
    _export_query_to_parquet,
)
from qiita_control_plane.repositories.assembly import ASSEMBLY_MEMBER_GENOME_SQL

pytestmark = pytest.mark.db

# Shaped like the live table at a smaller scale: each prep_sample has rows of every
# kind, all with a minted genome_idx, under one of three runs; the cohort is a
# twentieth of the prep_samples, all under run 1. At this size the plain plan already
# ends in a HashAggregate (checked below, so a planner change that stops this from
# discriminating fails here rather than passing).
_PREP_SAMPLES = 300
_ROWS_PER_PREP_SAMPLE = 1_000
_SEED_SQL = (
    "INSERT INTO pg_temp.am"
    " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx, raw_name)"
    " SELECT ps, 1 + ps % 3,"
    "        CASE WHEN i % 5 = 0 THEN $3 WHEN i % 2 = 0 THEN $4 ELSE $5 END,"
    "        'bin.' || (i % 40), ps * 100000 + i, ps * 100 + i % 40,"
    "        repeat('x', 60) || i"
    " FROM generate_series(1, $1::int) ps, generate_series(1, $2::int) i"
)


async def _plan_root(conn, sql: str, *params) -> dict:
    plan = json.loads(await conn.fetchval("EXPLAIN (FORMAT JSON) " + sql, *params))
    return plan[0]["Plan"]


async def test_the_de_novo_export_cursor_starts_returning_rows_before_reading_the_table(
    postgres_pool,
):
    """The plain plan of the de novo export ends in a HashAggregate: its first row
    comes after the whole scan. The `DECLARE` that the export runs gets a plan whose
    first row costs a small fraction of the whole. Plain `EXPLAIN` stands in for
    asyncpg's protocol cursor, which gets the same plan (seen through `auto_explain`
    on this fixture). Planned against a temporary copy of qiita.assembly_membership
    with its indexes and CHECK constraints, so the seeded rows need no parents."""
    temp_sql = ASSEMBLY_MEMBER_GENOME_SQL.replace("qiita.assembly_membership", "pg_temp.am")
    assert temp_sql.count("pg_temp.am") == 1
    cohort = [ps for ps in range(1, _PREP_SAMPLES + 1) if 1 + ps % 3 == 1][: _PREP_SAMPLES // 20]

    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(
                "CREATE TEMP TABLE am (LIKE qiita.assembly_membership"
                " INCLUDING INDEXES INCLUDING CONSTRAINTS)"
                " ON COMMIT DROP"
            )
            await conn.execute(
                _SEED_SQL, _PREP_SAMPLES, _ROWS_PER_PREP_SAMPLE, KIND_UNBINNED, KIND_MAG, KIND_LCG
            )
            await conn.execute("ANALYZE pg_temp.am")

            plain = await _plan_root(conn, temp_sql, cohort, 1)
            declared = await _plan_root(conn, _export_cursor_statement(temp_sql), cohort, 1)
        finally:
            await tr.rollback()

    assert plain["Node Type"] == "Aggregate" and plain["Strategy"] == "Hashed", plain
    assert plain["Startup Cost"] > plain["Total Cost"] / 2, plain
    assert declared["Startup Cost"] < declared["Total Cost"] / 10, declared


async def test_an_export_of_several_fetches_returns_every_row_and_frees_the_cursor_name(
    postgres_pool, tmp_path
):
    """More rows than one `FETCH`, twice on one pool: the cursor closes with its
    transaction, so the next export can declare the same name."""
    n = 2 * _CHUNK_SIZE + 1
    schema = pa.schema([("n", pa.int64())])
    for attempt in range(2):
        out = tmp_path / f"export_{attempt}.parquet"
        await _export_query_to_parquet(
            postgres_pool,
            sql="SELECT g::bigint AS n FROM generate_series(1, $1::int) g",
            params=(n,),
            schema=schema,
            sink=out,
        )
        assert sorted(pq.read_table(out).column("n").to_pylist()) == list(range(1, n + 1))


async def test_an_empty_export_still_writes_a_typed_parquet(postgres_pool, tmp_path):
    out = tmp_path / "empty.parquet"
    schema = pa.schema([("n", pa.int64())])
    await _export_query_to_parquet(
        postgres_pool,
        sql="SELECT g::bigint AS n FROM generate_series(1, $1::int) g WHERE false",
        params=(1,),
        schema=schema,
        sink=out,
    )
    table = pq.read_table(out)
    assert table.num_rows == 0 and table.schema == schema


async def test_exports_of_different_columns_on_one_connection(postgres_url, tmp_path):
    """Every export's FETCH has the same text; a one-connection pool puts two
    exports of different column counts on the same connection."""
    pool = await asyncpg.create_pool(postgres_url, min_size=1, max_size=1)
    try:
        for columns in (("a", "b"), ("a", "b", "c"), ("a", "b")):
            out = tmp_path / f"export_{len(columns)}.parquet"
            schema = pa.schema([(c, pa.int64()) for c in columns])
            select = ", ".join(f"g::bigint AS {c}" for c in columns)
            await _export_query_to_parquet(
                pool,
                sql=f"SELECT {select} FROM generate_series(1, $1::int) g",
                params=(3,),
                schema=schema,
                sink=out,
            )
            assert pq.read_table(out).schema == schema
    finally:
        await pool.close()


async def test_the_batch_conversion_and_write_run_off_the_event_loop(
    postgres_pool, tmp_path, monkeypatch
):
    """Every Arrow conversion, Parquet write and the writer's close run in a thread
    other than the event loop's."""
    from qiita_control_plane.actions import library

    loop_thread = threading.get_ident()
    seen: list[int] = []
    real_table, real_write = library.pa.table, library.pq.ParquetWriter.write_table
    real_close = library.pq.ParquetWriter.close

    def table(*args, **kwargs):
        seen.append(threading.get_ident())
        return real_table(*args, **kwargs)

    def write_table(self, *args, **kwargs):
        seen.append(threading.get_ident())
        return real_write(self, *args, **kwargs)

    def close(self, *args, **kwargs):
        seen.append(threading.get_ident())
        return real_close(self, *args, **kwargs)

    monkeypatch.setattr(library.pa, "table", table)
    monkeypatch.setattr(library.pq.ParquetWriter, "close", close)
    monkeypatch.setattr(library.pq.ParquetWriter, "write_table", write_table)
    await _export_query_to_parquet(
        postgres_pool,
        sql="SELECT g::bigint AS n FROM generate_series(1, $1::int) g",
        params=(2 * _CHUNK_SIZE + 1,),
        schema=pa.schema([("n", pa.int64())]),
        sink=tmp_path / "threads.parquet",
    )

    # three batches converted, at least one row group written, the writer closed
    assert len(seen) >= 5
    assert loop_thread not in seen


async def test_a_cancelled_export_closes_the_writer_after_the_batch_in_flight(
    postgres_pool, tmp_path, monkeypatch
):
    """Cancelled while a batch is converting in the worker thread, the export closes
    the writer only once that batch has finished, never beside it. The first batch
    is held in the thread until after the cancel."""
    from qiita_control_plane.actions import library

    events: list[str] = []
    started, release = threading.Event(), threading.Event()
    real_table, real_close = library.pa.table, library.pq.ParquetWriter.close

    def held_table(*args, **kwargs):
        started.set()
        assert release.wait(10)
        events.append("table_end")
        return real_table(*args, **kwargs)

    def close(self, *args, **kwargs):
        events.append("close_start")
        return real_close(self, *args, **kwargs)

    monkeypatch.setattr(library.pa, "table", held_table)
    monkeypatch.setattr(library.pq.ParquetWriter, "close", close)
    task = asyncio.create_task(
        _export_query_to_parquet(
            postgres_pool,
            sql="SELECT g::bigint AS n FROM generate_series(1, $1::int) g",
            params=(2 * _CHUNK_SIZE + 1,),
            schema=pa.schema([("n", pa.int64())]),
            sink=tmp_path / "cancelled.parquet",
        )
    )
    assert await asyncio.to_thread(started.wait, 10), "the first batch never reached the thread"
    task.cancel()
    await asyncio.sleep(0.1)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == ["table_end", "close_start"]

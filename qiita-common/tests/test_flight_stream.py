"""Tests for qiita_common.flight_stream: the row-count check on a DoGet stream.

The check runs on a plain DuckDB connection over an in-memory stand-in for a Flight
stream: what is under test is the count of rows the consumer pulls against the count
the stream ends with, not the transport. The Flight half (`counted_doget`,
`read_all_counted`) runs against an in-process Flight server below.
"""

from __future__ import annotations

import json
from contextlib import contextmanager

import pytest

import qiita_common.flight_stream as fs
from qiita_common.duckdb_relation import registered
from qiita_common.testing.flight import DoGetServer, DoGetStream


@contextmanager
def _registered_counted(conn, relation, stream, **kwargs):
    """`counted_reader` registered on DuckDB, as the orchestrator's stream opener
    composes it."""
    with (
        fs.counted_reader(stream, name=relation, **kwargs) as counted,
        registered(conn, relation, counted),
    ):
        yield relation


_ROWS = object()


def _int_stream(n: int, *, sent: object = _ROWS, batch: int = 3) -> DoGetStream:
    """`n` rows in batches of `batch`, ending with the row count `sent` (by default
    `n`); `sent=None` leaves the count out, as a stream cut short does."""
    import pyarrow as pa  # noqa: PLC0415

    table = pa.table({"sequence_idx": pa.array(range(n), pa.int64())})
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches(batch))
    return DoGetStream(reader) if sent is _ROWS else DoGetStream(reader, sent=sent)


def test_counted_reader_passes_a_stream_drained_in_full():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with _registered_counted(conn, "r", _int_stream(7)) as rel:
            conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (7,)


def test_counted_reader_refuses_a_stream_that_ends_short():
    """Seven rows sent, five delivered, and the stream ends without an error."""
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(
            fs.StreamRowCountMismatch, match="delivered 5 rows, but the data plane sent 7"
        ):
            with _registered_counted(conn, "r", _int_stream(5, sent=7)) as rel:
                conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")


def test_counted_reader_refuses_a_stream_longer_than_sent():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(
            fs.StreamRowCountMismatch, match="delivered 8 rows, but the data plane sent 7"
        ):
            with _registered_counted(conn, "r", _int_stream(8, sent=7)) as rel:
                conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")


def test_counted_reader_counts_the_rows_a_body_left_unread():
    """A body need not read every row (a join whose other side is empty may stop
    scanning this one); the rest is drained and counted, so a whole stream passes."""
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with _registered_counted(conn, "r", _int_stream(30_000)) as rel:
            conn.execute(f"SELECT * FROM {rel} LIMIT 1").fetchall()


def test_counted_reader_still_refuses_a_short_stream_a_body_left_unread():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(fs.StreamRowCountMismatch, match="delivered 29999 rows"):
            with _registered_counted(conn, "r", _int_stream(29_999, sent=30_000)) as rel:
                conn.execute(f"SELECT * FROM {rel} LIMIT 1").fetchall()


def test_counted_reader_require_drained_refuses_a_body_that_left_rows():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(fs.StreamRowCountMismatch, match="must read every row"):
            with _registered_counted(conn, "r", _int_stream(30_000), require_drained=True) as rel:
                conn.execute(f"SELECT * FROM {rel} LIMIT 1").fetchall()


def test_counted_reader_lets_the_body_exception_through():
    """A body that raises is not checked: its own exception reaches the caller, not a
    count mismatch over the rows it never read."""
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(ValueError, match="from the body"):
            with _registered_counted(conn, "r", _int_stream(7)):
                raise ValueError("from the body")


def test_counted_reader_logs_how_long_the_body_left_the_stream_unread(caplog):
    """The numbers nginx's `send_timeout` has to cover, in the job's step log. The
    body here holds the stream 0.3 s before its first ask."""
    import time  # noqa: PLC0415

    import duckdb  # noqa: PLC0415

    with caplog.at_level("INFO", logger=fs.__name__), duckdb.connect() as conn:
        with _registered_counted(conn, "r", _int_stream(7)) as rel:
            time.sleep(0.3)
            conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")
    [line] = [r.getMessage() for r in caplog.records if r.name == fs.__name__]
    assert line.startswith("stream r: 7 rows read; first batch asked for 0.")
    assert float(line.split("asked for ")[1].split(" s")[0]) >= 0.3


def test_counted_reader_logs_the_timing_when_the_body_raises(caplog):
    """A cut stream raises in the body, which is the case the timing line is for."""
    import duckdb  # noqa: PLC0415

    with caplog.at_level("INFO", logger=fs.__name__), duckdb.connect() as conn:
        with pytest.raises(ValueError, match="cut"):
            with _registered_counted(conn, "r", _int_stream(7)) as rel:
                conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")
                raise ValueError("cut")
    [line] = [r.getMessage() for r in caplog.records if r.name == fs.__name__]
    assert line.startswith("stream r: 7 rows read; first batch asked for ")


def test_counted_reader_says_never_when_no_batch_was_asked_for(caplog):
    import duckdb  # noqa: PLC0415

    with caplog.at_level("INFO", logger=fs.__name__), duckdb.connect() as conn:
        with pytest.raises(ValueError):
            with _registered_counted(conn, "r", _int_stream(7)):
                raise ValueError("before any read")
    [line] = [r.getMessage() for r in caplog.records if r.name == fs.__name__]
    assert "first batch asked for never;" in line


def test_counted_reader_refuses_a_stream_cut_short_before_its_row_count():
    """The stream ends cleanly after five rows with no row count: a cut stream."""
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(fs.StreamRowCountMismatch, match="after 5 rows without the data"):
            with _registered_counted(conn, "r", _int_stream(5, sent=None)) as rel:
                conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")


def test_counted_reader_refuses_a_stream_cut_short_that_a_body_left_unread():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with pytest.raises(fs.StreamRowCountMismatch, match="it was cut short"):
            with _registered_counted(conn, "r", _int_stream(30_000, sent=None)) as rel:
                conn.execute(f"SELECT * FROM {rel} LIMIT 1").fetchall()


def test_counted_stream_refuses_data_after_the_row_count():
    stream = _int_stream(7)
    chunks = [stream.read_chunk() for _ in range(4)]  # three batches, then the count
    chunks.append(chunks[0])
    stream.read_chunk = iter(chunks).__next__
    with pytest.raises(fs.StreamRowCountMismatch, match="went on after"):
        with fs.counted_stream(stream, name="r") as counted:
            counted.reader.read_all()


def test_counted_reader_passes_an_empty_stream_with_its_row_count():
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as conn:
        with _registered_counted(conn, "r", _int_stream(0)) as rel:
            conn.execute(f"CREATE TABLE t AS SELECT * FROM {rel}")
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)


def test_read_all_counted_returns_a_whole_stream_without_a_second_query():
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=5000, sent=5000) as server:
        with flight.FlightClient(server.url) as client:
            table = fs.read_all_counted(client, b"signed", name="t")
        assert table.num_rows == 5000
        assert server.actions == []


def test_a_client_from_before_the_row_count_reads_it_as_no_more_rows():
    """A client installed before the row count reads a stream with `read_all()` and
    checks it against `count_doget`; the empty last batch adds no rows to either."""
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=5000, sent=5000) as server:
        with flight.FlightClient(server.url) as client:
            table = client.do_get(flight.Ticket(b"signed")).read_all()
            (counted,) = client.do_action(flight.Action("count_doget", b"signed"))
        assert table.num_rows == 5000
        assert json.loads(counted.body.to_pybytes())["count"] == table.num_rows


def test_read_all_counted_refuses_a_short_stream():
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=4000, sent=5000) as server:
        with flight.FlightClient(server.url) as client:
            with pytest.raises(fs.StreamRowCountMismatch, match="delivered 4000 rows"):
                fs.read_all_counted(client, b"signed", name="t")


def test_read_all_counted_refuses_a_stream_cut_before_its_row_count():
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=4000, sent=None) as server:
        with flight.FlightClient(server.url) as client:
            with pytest.raises(fs.StreamRowCountMismatch, match="it was cut short"):
                fs.read_all_counted(client, b"signed", name="t")


def test_counted_doget_checks_a_reader_a_python_writer_drains():
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=4000, sent=5000) as server:
        with flight.FlightClient(server.url) as client:
            with pytest.raises(fs.StreamRowCountMismatch, match="delivered 4000 rows"):
                with fs.counted_doget(client, b"signed", name="t") as reader:
                    for _ in reader:
                        pass


def test_count_doget_asks_the_data_plane_under_the_same_ticket():
    import pyarrow.flight as flight  # noqa: PLC0415

    with DoGetServer(rows=4000, sent=4000) as server:
        with flight.FlightClient(server.url) as client:
            assert fs.count_doget(client, b"signed") == 4000
        assert server.actions == [("count_doget", b"signed")]

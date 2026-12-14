"""A stand-in for a data-plane DoGet stream, for tests that fake the Flight client."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import TYPE_CHECKING

from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.flight_constants import DOGET_ROW_COUNT_KEY

if TYPE_CHECKING:
    import pyarrow as pa

_ROWS_STREAMED = object()


class DoGetStream:
    """Stands in for the `pyarrow.flight.FlightStreamReader` of a data-plane DoGet:
    the batches of `source`, then the empty batch that carries the row count
    (`DOGET_ROW_COUNT_KEY`). The count is the rows streamed unless `sent` names
    another; `sent=None` leaves the message out, as a stream cut short does. An error
    raised while reading `source` reaches the consumer from `read_chunk`, as a failed
    stream's does."""

    def __init__(self, source: pa.Table | pa.RecordBatchReader, *, sent: object = _ROWS_STREAMED):
        import pyarrow as pa  # noqa: PLC0415

        reader = source.to_reader() if isinstance(source, pa.Table) else source
        self.schema = reader.schema
        self._batches = iter(reader)
        self._sent = sent
        self._streamed = 0
        self._ended = False

    def read_chunk(self) -> SimpleNamespace:
        import pyarrow as pa  # noqa: PLC0415

        if self._ended:
            raise StopIteration
        batch = next(self._batches, None)
        if batch is not None:
            self._streamed += batch.num_rows
            return SimpleNamespace(data=batch, app_metadata=None)
        self._ended = True
        if self._sent is None:
            raise StopIteration
        rows = self._streamed if self._sent is _ROWS_STREAMED else self._sent
        count = json.dumps({DOGET_ROW_COUNT_KEY: rows}).encode()
        empty = pa.RecordBatch.from_pylist([], schema=self.schema)
        return SimpleNamespace(data=empty, app_metadata=pa.py_buffer(count))

    def read_all(self) -> pa.Table:
        import pyarrow as pa  # noqa: PLC0415

        return pa.Table.from_batches(list(self._batches), schema=self.schema)

    def to_reader(self) -> pa.RecordBatchReader:
        import pyarrow as pa  # noqa: PLC0415

        return pa.RecordBatchReader.from_batches(self.schema, self._batches)


class DoGetServer:
    """An in-process Flight server whose DoGet streams `rows` rows and then, unless
    `sent` is None, the row count `sent`, on an empty last batch as the data plane
    sends it. Its `count_doget` answers `rows`, and every DoAction is recorded in
    `actions` as `(type, body)`. A context manager; `url` is where it listens."""

    def __init__(self, *, rows: int, sent: int | None):
        import pyarrow as pa  # noqa: PLC0415
        import pyarrow.flight as flight  # noqa: PLC0415

        table = pa.table({"sequence_idx": pa.array(range(rows), pa.int64())})
        self.actions: list[tuple[str, bytes]] = []
        outer = self

        def messages():
            yield from table.to_batches(max_chunksize=1000)
            if sent is not None:
                count = json.dumps({DOGET_ROW_COUNT_KEY: sent}).encode()
                yield pa.RecordBatch.from_pylist([], schema=table.schema), pa.py_buffer(count)

        class _Server(flight.FlightServerBase):
            def do_get(self, context, ticket):
                return flight.GeneratorStream(table.schema, messages())

            def do_action(self, context, action):
                outer.actions.append((action.type, action.body.to_pybytes()))
                yield flight.Result(json.dumps({"count": rows}).encode())

        self.server = _Server(f"grpc://{LOOPBACK_HOST}:0")
        self.url = f"grpc://{LOOPBACK_HOST}:{self.server.port}"

    def __enter__(self) -> DoGetServer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.shutdown()

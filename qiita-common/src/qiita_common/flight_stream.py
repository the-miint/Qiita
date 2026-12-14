"""A data-plane DoGet stream checked against the row count the data plane sends with it.

A stream that ends early without an error looks to its consumer like a complete one.
So the data plane ends every DoGet with an empty batch whose `app_metadata` holds the
number of rows it streamed (`DOGET_ROW_COUNT_KEY`). A consumer
fails with `StreamRowCountMismatch` when that message never arrives, which is how a
cut stream looks, or when it names a different number of rows than were delivered.

`open_counted_stream` / `counted_doget` open a counted DoGet; `counted_stream` /
`counted_reader` wrap a stream already open; and `read_all_counted` is the counted form
of `do_get(...).read_all()`. The `*_stream` forms yield a `CountedStream`, whose
`verify()` a consumer that commits a file calls before the commit; the others yield
the reader and check when the block returns. `count_doget` asks the data plane how
many rows a ticket selects without streaming them.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from .flight_constants import DOGET_ROW_COUNT_KEY

if TYPE_CHECKING:
    import pyarrow as pa
    import pyarrow.flight as flight

_LOG = logging.getLogger(__name__)


class StreamRowCountMismatch(RuntimeError):
    """A DoGet stream delivered a different number of rows than the data plane said
    it sent, or ended without saying."""


def count_doget(client: flight.FlightClient, ticket_bytes: bytes) -> int:
    """How many rows a DoGet of `ticket_bytes` streams, from the data plane's
    `count_doget` DoAction, which takes the same signed ticket."""
    import pyarrow.flight as flight  # noqa: PLC0415

    results = list(client.do_action(flight.Action("count_doget", ticket_bytes)))
    if len(results) != 1:
        raise RuntimeError(f"count_doget returned {len(results)} results, expected 1")
    return int(json.loads(results[0].body.to_pybytes())["count"])


class CountedStream:
    """A DoGet stream's batches, counted as the consumer takes them, and the check of
    that count against the row count the stream ends with. `name` identifies the
    stream in the error and the log.

    `verify()` raises `StreamRowCountMismatch` when the stream ended without its row
    count or delivered a different number of rows. The rows counted are those the
    consumer took plus any it left, which `verify()` drains: a consumer need not read
    every row (a join whose other side is empty may stop scanning this one), and what
    is checked is that the stream was whole. `require_drained` also refuses a consumer
    that left rows unread, for one whose output depends on having seen every one. A
    consumer that commits a file calls `verify()` before the commit, so a short stream
    leaves no file in place.
    """

    def __init__(
        self, stream: flight.FlightStreamReader, *, name: str, require_drained: bool = False
    ):
        import pyarrow as pa  # noqa: PLC0415

        self._source = stream
        self._name = name
        self._require_drained = require_drained
        self._verified = False
        self._delivered = 0
        self._sent: int | None = None
        # How long the consumer left the stream unread: from opening to its first
        # ask, and from each batch handed over to its next ask. Waiting on the data
        # plane is not counted; see `send_timeout` in deploy/nginx/qiita.conf for why
        # it matters.
        self._opened = time.monotonic()
        self._first_ask: float | None = None
        self._longest_hold = 0.0
        self.reader = pa.RecordBatchReader.from_batches(stream.schema, self._batches())

    def _next_batch(self) -> pa.RecordBatch | None:
        """The stream's next batch, or None at its end. Takes the row count from the
        message that carries it, which must be the last."""
        while True:
            try:
                chunk = self._source.read_chunk()
            except StopIteration:
                return None
            if self._sent is not None:
                raise StreamRowCountMismatch(
                    f"the stream {self._name!r} went on after the data plane's row count"
                )
            if chunk.app_metadata is not None:
                self._sent = int(json.loads(chunk.app_metadata.to_pybytes())[DOGET_ROW_COUNT_KEY])
            if chunk.data is not None:
                return chunk.data

    def _batches(self) -> Iterator[pa.RecordBatch]:
        self._first_ask = time.monotonic() - self._opened
        while (batch := self._next_batch()) is not None:
            self._delivered += batch.num_rows
            handed = time.monotonic()
            yield batch
            self._longest_hold = max(self._longest_hold, time.monotonic() - handed)

    def log_timing(self) -> None:
        _LOG.info(
            "stream %s: %d rows read; first batch asked for %s; "
            "longest hold of a batch before asking for the next %.1f s",
            self._name,
            self._delivered,
            "never"
            if self._first_ask is None
            else f"{self._first_ask:.1f} s after the stream opened",
            self._longest_hold,
        )

    def verify(self) -> None:
        if self._verified:
            return
        self._verified = True
        unread = 0
        while (batch := self._next_batch()) is not None:
            unread += batch.num_rows
        delivered = self._delivered
        if self._sent is None:
            raise StreamRowCountMismatch(
                f"the stream {self._name!r} ended after {delivered + unread} rows without "
                "the data plane's row count: it was cut short, or the data plane predates the "
                "row count"
            )
        if delivered + unread != self._sent:
            raise StreamRowCountMismatch(
                f"the stream {self._name!r} delivered {delivered + unread} rows, but the "
                f"data plane sent {self._sent}"
            )
        if self._require_drained and unread:
            raise StreamRowCountMismatch(
                f"the consumer read {delivered} of the {self._sent} rows "
                f"streamed as {self._name!r}; it must read every row"
            )


@contextmanager
def counted_stream(
    stream: flight.FlightStreamReader, *, name: str, require_drained: bool = False
) -> Iterator[CountedStream]:
    """Yield a `CountedStream` over `stream`, and verify it when the body returns,
    if the body did not. An exception from the body propagates unchanged and is not
    followed by a check. The timing line is logged either way."""
    counted = CountedStream(stream, name=name, require_drained=require_drained)
    try:
        yield counted
    finally:
        counted.log_timing()
    counted.verify()


@contextmanager
def counted_reader(
    stream: flight.FlightStreamReader, *, name: str, require_drained: bool = False
) -> Iterator[pa.RecordBatchReader]:
    """`counted_stream`, yielding only the wrapped reader: for a consumer whose
    output is complete only when the body returns."""
    with counted_stream(stream, name=name, require_drained=require_drained) as counted:
        yield counted.reader


@contextmanager
def open_counted_stream(
    client: flight.FlightClient,
    ticket_bytes: bytes,
    *,
    name: str,
    options: flight.FlightCallOptions | None = None,
    require_drained: bool = False,
) -> Iterator[CountedStream]:
    """Open the ticket's DoGet and yield it as a `counted_stream`."""
    import pyarrow.flight as flight  # noqa: PLC0415

    ticket = flight.Ticket(ticket_bytes)
    response = client.do_get(ticket) if options is None else client.do_get(ticket, options)
    with counted_stream(response, name=name, require_drained=require_drained) as counted:
        yield counted


@contextmanager
def counted_doget(
    client: flight.FlightClient,
    ticket_bytes: bytes,
    *,
    name: str,
    options: flight.FlightCallOptions | None = None,
    require_drained: bool = False,
) -> Iterator[pa.RecordBatchReader]:
    """`open_counted_stream`, yielding only the wrapped reader."""
    with open_counted_stream(
        client, ticket_bytes, name=name, options=options, require_drained=require_drained
    ) as stream:
        yield stream.reader


def read_all_counted(client: flight.FlightClient, ticket_bytes: bytes, *, name: str) -> pa.Table:
    """`client.do_get(ticket).read_all()`, under `counted_doget`'s check."""
    with counted_doget(client, ticket_bytes, name=name) as reader:
        return reader.read_all()

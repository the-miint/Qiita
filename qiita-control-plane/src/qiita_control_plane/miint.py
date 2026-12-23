"""DuckDB + miint connection helpers for the control plane.

Two connect paths, because the control plane runs miint in two very different
places and they have opposite requirements:

* `connect_with_miint()` — CLIENT side (`qiita reference load`). Runs from
  **arbitrary client hosts** that have no deploy-staged extension_directory, so
  it can't be LOAD-only: it INSTALLs into its own cache (a plain `INSTALL`, a
  no-op once the cache is warm, once per process, thread-safe) then LOADs.
* `connect_with_miint_staged()` — SERVICE side (the CP runner, in-process under
  systemd). LOAD-only from the deploy-staged `MIINT_EXTENSION_DIRECTORY`,
  exactly like the cluster paths (CO service, native jobs, the probe).

`INSTALL` resolves DuckDB's extension directory, which defaults to
`$HOME/.duckdb/extensions` when `MIINT_EXTENSION_DIRECTORY` is unset — and the
service accounts have no usable `$HOME` (`qiita-api` / `qiita-orch` are
`/dev/null`), so a service-side INSTALL dies with `IO Error: Can't find the home
directory at '/dev/null'`. Service-side code must therefore never reach the
INSTALL path. This is a property of where the code RUNS, not of which CLI it
belongs to: `qiita-admin` subcommands are run as `qiita-api` on the deploy host
(see `deploy/verify.sh`), so an admin-CLI path that INSTALLs is only safe while it
stays off the service accounts. This mirrors the reasoning already spelled out in
`qiita_common.duckdb_miint.miint_load_sql`: cluster runtime LOADs from a
pre-staged directory so no node "depends on mirror reachability, or needs a
writable `$HOME`". The control plane is no different.

The connect-config + install/load statements are shared with the orchestrator
via `qiita_common.duckdb_miint` (single source for the `MIINT_EXTENSION_REPO` /
`MIINT_EXTENSION_DIRECTORY` env contract).

Beside them sit `duckdb_connect`, for service code that needs no miint, and two
helpers for any DuckDB connection the control plane uses, miint loaded or not:
`arrow_batches` streams a result as Arrow, `run_on_connection` runs a statement in
a worker thread so that a cancelled caller interrupts it, and `converted_batches` is
`arrow_batches` for async code, read through `run_on_connection`.
"""

from __future__ import annotations

import asyncio
import functools
import threading
from collections.abc import AsyncIterator, Callable, Sequence
from typing import TYPE_CHECKING

import duckdb
from qiita_common import krepp
from qiita_common.duckdb_miint import (
    linked_library_version,
    miint_connect_config,
    miint_install_sql,
    miint_load_sql,
    require_staged_extension_directory,
)

if TYPE_CHECKING:
    import pyarrow as pa

_install_lock = threading.Lock()
_installed = False


def duckdb_connect() -> duckdb.DuckDBPyConnection:
    """Bare in-memory DuckDB connection with miint-safe config.

    For CP-service code that does not need miint loaded but must remain safe
    if a future change adds INSTALL/LOAD (extension_directory is set when
    MIINT_EXTENSION_DIRECTORY is present, so $HOME never gets resolved).

    Note: we do not set `home_directory` here. Prod sets
    MIINT_EXTENSION_DIRECTORY (deploy bucket 1), and `make preflight` +
    `verify-deploy`'s cp-miint check enforce it, so the only unset
    environments are dev/CI, which have a writable $HOME and no /dev/null
    failure."""
    return duckdb.connect(":memory:", config=miint_connect_config())


def arrow_batches(
    con: duckdb.DuckDBPyConnection, sql: str, params: Sequence[object], rows_per_batch: int
) -> pa.RecordBatchReader:
    """Stream `sql`'s result as Arrow batches of `rows_per_batch` rows, one at a time.

    Through `con.sql(...)`, because it is the form that streams on DuckDB 2.0.
    `con.execute(...).to_arrow_reader()` reads the same but first copies the whole
    result (with a `UserWarning` the test suites turn into an error) — measured on
    3M rows of ~200 B: 132 MB peak RSS through `execute` on 1.5.5, 1.2 GB through
    `execute` on 2.0, 143 MB through `sql` on 2.0.

    Until the reader is exhausted or closed, nothing else can run on `con`, and the
    call itself is refused while a SELECT `execute`d on `con` is part-read
    (`qiita_common.duckdb_relation` says when that is); both raise
    `ResourceInUseException`. Closing `con` with a reader open is allowed; closing it
    while another thread runs a statement on it is not (`run_on_connection`)."""
    return con.sql(sql, params=list(params)).to_arrow_reader(rows_per_batch)


async def run_on_connection[T](
    con: duckdb.DuckDBPyConnection, fn: Callable[..., T], *args: object
) -> T:
    """Run `fn(*args)` in a worker thread, where `fn` uses `con`; on cancellation,
    interrupt `con` and wait for the thread to return before re-raising.

    `asyncio.to_thread` alone hands the cancellation back at once and leaves the
    thread running its statement, so a caller's `finally: con.close()` races it, and
    `close()` on a connection another thread is using raises
    `ResourceInUseException` ("connection is busy with another call"). That replaces
    the `CancelledError` and leaves the connection open. On DuckDB 2.0.0 the
    interrupt stopped a running COPY in about 30 ms.

    The wait is on the thread itself, since cancelling the awaited future does not
    stop the thread, and it outlasts a further cancellation, which `asyncio.run`
    sends every task at shutdown. DuckDB drops an interrupt that lands before the
    statement starts, so it is repeated until the thread returns. A cancellation
    that arrives before the call starts (the default executor is shared and
    bounded, so it can still be waiting for a worker) is settled under `gate`: `fn`
    never runs, and there is no thread to wait for. Not `asyncio.shield`: once its
    caller is cancelled, it logs the inner task's error (here, the interrupt) as an
    unhandled exception."""
    gate = threading.Lock()
    started = abandoned = False
    returned = threading.Event()

    def call() -> T:
        nonlocal started
        with gate:
            if abandoned:
                raise asyncio.CancelledError
            started = True
        try:
            return fn(*args)
        finally:
            returned.set()

    try:
        return await asyncio.to_thread(call)
    except asyncio.CancelledError:
        with gate:
            abandoned = True
            running = started
        while running and not returned.is_set():
            con.interrupt()
            try:
                await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                pass  # The cancellation being handled is re-raised below.
        raise


async def converted_batches[T](
    con: duckdb.DuckDBPyConnection,
    sql: str,
    params: Sequence[object],
    rows_per_batch: int,
    convert: Callable[[pa.RecordBatch], T],
) -> AsyncIterator[T]:
    """Yield `convert(batch)` for each non-empty batch of `arrow_batches(con, sql, ...)`.

    Opening the reader, reading each batch and `convert` all run in a worker thread
    through `run_on_connection`, so neither DuckDB nor the conversion to Python
    objects holds the event loop the control plane serves its API from. Put the
    per-row work of a batch (`to_pylist`, building models) in `convert`."""
    reader = await run_on_connection(con, arrow_batches, con, sql, params, rows_per_batch)
    done = object()

    def next_converted() -> T | object:
        for batch in reader:
            if batch.num_rows:
                return convert(batch)
        return done

    while (item := await run_on_connection(con, next_converted)) is not done:
        yield item


def _connect() -> duckdb.DuckDBPyConnection:
    # Private alias of duckdb_connect() for the miint-loaded helpers above.
    return duckdb_connect()


# Byte budget per `read_fastx` batch, for every CLI read of a local FASTA. It caps
# the read-side vector, so a run of multi-MB genome records cannot materialize as one
# giant batch before the query consumes it.
READ_FASTX_MAX_BATCH_BYTES = "64MB"


def connect_with_miint() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the miint extension loaded.

    Client-side: a plain `INSTALL` once per process (thread-safe, a no-op on a
    warm cache so it never re-downloads), then LOAD on the fresh connection. The
    caller owns the connection and must close it."""
    global _installed
    conn = _connect()
    if not _installed:
        with _install_lock:
            if not _installed:
                conn.execute(miint_install_sql())
                _installed = True
    conn.execute(miint_load_sql())
    return conn


@functools.cache
def linked_krepp_version() -> str:
    """krepp's own version string as the staged miint reports it
    (`qiita_common.krepp.linked_krepp_version`), read once per process: the staged
    directory is the one that the compute orchestrator's jobs load (`make preflight` compares
    the two), and it changes only with a deploy, which restarts the process."""
    with connect_with_miint_staged() as conn:
        return krepp.linked_krepp_version(conn)


@functools.cache
def staged_library_version(library: str) -> str:
    """The version of `library` linked into the staged miint
    (`qiita_common.duckdb_miint.linked_library_version`), read once per process and
    library for the reason `linked_krepp_version` gives."""
    with connect_with_miint_staged() as conn:
        return linked_library_version(conn, library)


def connect_with_miint_staged() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with miint LOADed from the
    deploy-staged extension directory. The SERVICE-side counterpart to
    `connect_with_miint()` — use this from anything running inside the CP
    service (the runner), never the INSTALL-based client helper.

    LOAD-only by design: no mirror round-trip on a request path, and no
    dependence on a writable `$HOME` the service account does not have (see the
    module docstring). Requires `MIINT_EXTENSION_DIRECTORY`, which must be the
    same staged directory the compute orchestrator and data plane use.

    The requirement check is shared with the orchestrator's `open_miint_conn()`
    (`require_staged_extension_directory`) so the rule and its wording live in
    one place; the alternative it replaces is DuckDB's `Can't find the home
    directory at '/dev/null'`, which names neither the variable nor the service.
    The caller owns the connection and must close it."""
    require_staged_extension_directory(service="control-plane service")
    conn = _connect()
    conn.execute(miint_load_sql())
    return conn

//! DoGet streaming: the IPC body codec a client asks for, the bounded producer that
//! streams a DuckLake query's batches coalesced to the Flight message size, and the
//! row count a stream ends with.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::FlightData;
use arrow_ipc::writer::IpcWriteOptions;
use arrow_ipc::CompressionType;
use duckdb::Connection;
use futures::stream::{self, Stream, StreamExt};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use crate::pool::PooledConnection;

/// gRPC metadata key by which a DoGet client asks for a compressed IPC body.
///
/// Lowercase because HTTP/2 requires it of header names. **Python twin:**
/// `qiita_common.flight_constants.IPC_COMPRESSION_HEADER` — the two are a wire
/// contract and must change together.
const IPC_COMPRESSION_HEADER: &str = "qiita-ipc-compression";

/// The only codec this server will apply, and the value clients send to get it.
const IPC_COMPRESSION_ZSTD: &str = "zstd";
/// Explicitly asking for no compression — the same as sending no header, but
/// lets a client be unambiguous.
const IPC_COMPRESSION_NONE: &str = "none";

/// The IPC body codec this DoGet should use, from the client's request metadata.
///
/// **The client chooses, not the server.** Whether compression pays depends on
/// the client's bandwidth, which the server cannot know — behind nginx it cannot
/// even see the client's address. So the default is off and the client opts in
/// per call. The break-even arithmetic is in `docs/architecture/flight.md`.
///
/// An unrecognized value is an **error, not a fallback**. A client that asked
/// for compression, silently did not get it, and measured the result would draw
/// the wrong conclusion about its own transfer. `lz4` is rejected along with
/// everything else rather than served as a quietly worse stream.
pub(super) fn requested_ipc_codec(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<Option<CompressionType>, Status> {
    // `get_all`, not `get`: HTTP/2 headers may repeat, and `get` returns only the
    // FIRST value — so `zstd` followed by `lz4` would apply zstd and silently
    // drop the value it does not support, which is exactly the quiet downgrade
    // this function exists to prevent. A repeated header is ambiguous about what
    // the client wanted, and ambiguity here is refused rather than resolved.
    let mut values = metadata.get_all(IPC_COMPRESSION_HEADER).iter();
    let Some(raw) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Status::invalid_argument(format!(
            "{IPC_COMPRESSION_HEADER} was sent more than once; send exactly one \
             value ({IPC_COMPRESSION_ZSTD:?} or {IPC_COMPRESSION_NONE:?})"
        )));
    }
    let value = raw.to_str().map_err(|_| {
        Status::invalid_argument(format!(
            "{IPC_COMPRESSION_HEADER} must be valid UTF-8; accepted values are \
             {IPC_COMPRESSION_ZSTD:?} and {IPC_COMPRESSION_NONE:?}"
        ))
    })?;
    match value {
        IPC_COMPRESSION_ZSTD => Ok(Some(CompressionType::ZSTD)),
        IPC_COMPRESSION_NONE => Ok(None),
        other => Err(Status::invalid_argument(format!(
            "unsupported {IPC_COMPRESSION_HEADER}: {other:?}; accepted values are \
             {IPC_COMPRESSION_ZSTD:?} and {IPC_COMPRESSION_NONE:?}"
        ))),
    }
}

/// The key of the row count in the `app_metadata` of a DoGet's last message.
///
/// **Python twin:** `qiita_common.flight_constants.DOGET_ROW_COUNT_KEY`; how a client
/// checks a stream against it is `qiita_common.flight_stream`.
const DOGET_ROW_COUNT_KEY: &str = "row_count";

/// Encode a DoGet's batches as Flight messages, then end the stream with an empty
/// batch whose `app_metadata` carries the number of rows the batches held
/// (`DOGET_ROW_COUNT_KEY`). A stream that failed sends no such message: its error
/// ends it.
///
/// The count rides on an empty batch, not on a message with no IPC header, which
/// arrow-rs's `FlightDataDecoder` refused when the Rust integration suite read one. A
/// client that predates the count reads the empty batch as zero more rows
/// (`test_a_client_from_before_the_row_count_reads_it_as_no_more_rows`).
pub(super) fn encode_with_row_count(
    batches: ReceiverStream<Result<RecordBatch, FlightError>>,
    write_options: IpcWriteOptions,
) -> impl Stream<Item = Result<FlightData, Status>> + Send + 'static {
    let rows = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicBool::new(false));
    let schema = Arc::new(std::sync::Mutex::new(None));
    let (counted_rows, batch_failed, encode_failed, seen_schema) =
        (rows.clone(), failed.clone(), failed.clone(), schema.clone());
    let counted = batches.inspect(move |item| match item {
        Ok(batch) => {
            counted_rows.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            seen_schema
                .lock()
                .expect("the schema slot is never poisoned")
                .get_or_insert_with(|| batch.schema());
        }
        Err(_) => batch_failed.store(true, Ordering::Relaxed),
    });
    let trailer_options = write_options.clone();
    let encoded = FlightDataEncoderBuilder::new()
        .with_options(write_options)
        .build(counted)
        .map(move |result| {
            result.map_err(|e| {
                encode_failed.store(true, Ordering::Relaxed);
                Status::internal(format!("data plane stream error: {e}"))
            })
        });
    // Polled only once `encoded` has ended, so the count is final. A stream that
    // succeeded sent at least one batch (an empty result sends its schema as one).
    let trailer = stream::once(async move {
        if failed.load(Ordering::Relaxed) {
            return None;
        }
        let schema = schema
            .lock()
            .expect("the schema slot is never poisoned")
            .clone()?;
        let count = serde_json::json!({ DOGET_ROW_COUNT_KEY: rows.load(Ordering::Relaxed) });
        Some(row_count_message(
            &schema,
            &trailer_options,
            count.to_string(),
        ))
    })
    .filter_map(std::future::ready);
    encoded.chain(trailer)
}

/// An empty batch of `schema` as a Flight message, encoded as the stream's batches are
/// (`write_options`, which carry its codec), and carrying `app_metadata`.
fn row_count_message(
    schema: &arrow_schema::SchemaRef,
    write_options: &IpcWriteOptions,
    app_metadata: String,
) -> Result<FlightData, Status> {
    let empty = RecordBatch::new_empty(schema.clone());
    let (_, encoded) = arrow_ipc::writer::IpcDataGenerator::default()
        .encode(
            &empty,
            &mut arrow_ipc::writer::DictionaryTracker::new(false),
            write_options,
            &mut arrow_ipc::writer::IpcWriteContext::default(),
        )
        .map_err(|e| Status::internal(format!("failed to encode the row count: {e}")))?;
    let mut message = FlightData::from(encoded);
    message.app_metadata = app_metadata.into();
    Ok(message)
}

/// Bounded depth of the DoGet batch channel. Backpressure: the blocking producer
/// parks on `blocking_send` when the channel is full until the async consumer
/// drains it, so peak memory is ~this many RecordBatches in flight rather than
/// the whole result set.
const DOGET_BATCH_CHANNEL_DEPTH: usize = 4;

/// Stream a DuckLake query's RecordBatches over a bounded channel.
///
/// Memory is bounded on BOTH sides of the handoff:
///
///   * DuckDB executes in STREAMING mode (`stream_arrow` →
///     `duckdb_execute_prepared_streaming`), fetching one data chunk at a time
///     rather than computing the whole result set into memory first. This is the
///     load-bearing half: the earlier materialized `query_arrow` buffered the
///     ENTIRE result inside DuckDB before the first batch was drainable, so a
///     whole-reference DoGet (the rype router streaming every genome's
///     `chunk_data`) OOM-killed the data plane at ~374 GB. A bounded channel
///     alone could never have caught that — the blow-up was upstream of it.
///   * The `Statement` borrows the `Connection`, and the `DoGetStream` we return
///     must be `'static`, so neither can be handed out directly. A blocking task
///     owns the borrowed instance for the query's lifetime and pushes each
///     `RecordBatch` into a bounded channel (`DOGET_BATCH_CHANNEL_DEPTH`); the
///     returned stream drains the receiver, applying backpressure to the
///     streaming producer. The instance goes back to the pool when that task
///     ends — including when it ends early because the client dropped the
///     stream, which closes the channel the producer sends into.
///
/// A zero-row result still emits one empty `RecordBatch` carrying the schema, so
/// the client always receives a valid (possibly empty) Arrow table. A DuckDB
/// error — prepare, execute, or a chunk fetch after batches have already gone
/// out — surfaces as a trailing `Err` item, so a client never reads a truncated
/// result as a whole one; so does a panic (see `run_producer`). The connection is
/// already borrowed when this is called, so a pool with nothing left to lend
/// never reaches here.
pub(super) fn stream_ducklake_batches(
    conn: PooledConnection,
    sql: String,
    table: String,
) -> ReceiverStream<Result<RecordBatch, FlightError>> {
    let (tx, rx) =
        tokio::sync::mpsc::channel::<Result<RecordBatch, FlightError>>(DOGET_BATCH_CHANNEL_DEPTH);
    // JoinHandle dropped intentionally: the blocking task runs to completion
    // independently, draining into `tx`. Don't `.await`/`.join()` it — the
    // result is delivered through the channel, not the handle.
    tokio::task::spawn_blocking(move || {
        run_producer(&tx, || send_query_batches(&conn, &sql, &table, &tx))
    });
    ReceiverStream::new(rx)
}

/// Run `produce`, and send its failure to `tx` as the stream's trailing `Err` item
/// (a failed send means the consumer is already gone, so it is ignored). A panic is
/// a failure too: left to unwind, it would drop `tx` and end the stream as though
/// the result were complete.
fn run_producer(
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, FlightError>>,
    produce: impl FnOnce() -> Result<(), Status>,
) {
    let message = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(produce)) {
        Ok(Ok(())) => return,
        Ok(Err(status)) => status.message().to_string(),
        Err(payload) => {
            let what = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("a non-string payload");
            format!("data plane producer panicked: {what}")
        }
    };
    eprintln!("error: DoGet stream failed: {message}");
    let _ = tx.blocking_send(Err(FlightError::ExternalError(Box::new(
        std::io::Error::other(message),
    ))));
}

/// Execute `sql` on `conn` in streaming mode and push each `RecordBatch` into
/// `tx` — the producer half of `stream_ducklake_batches`. Returns early, without
/// error, once the receiver is gone (the client hung up).
fn send_query_batches(
    conn: &Connection,
    sql: &str,
    table: &str,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, FlightError>>,
) -> Result<(), Status> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| Status::internal(format!("query preparation failed for {table}: {e}")))?;
    // Streaming execution, never the materializing `query_arrow`; see
    // `stream_ducklake_batches` for why.
    let schema = stmt
        .stream_arrow([])
        .map_err(|e| Status::internal(format!("query execution failed for {table}: {e}")))?
        .get_schema();
    let mut produced = false;
    let mut coalescer = Coalescer::new(schema.clone());
    // Fetch with the fallible `step`: a DuckDB error is an outcome to report to the
    // client, not a bug.
    while let Some(chunk) = stmt.step().map_err(|e| {
        let when = if produced {
            "mid-stream"
        } else {
            "before its first batch"
        };
        Status::internal(format!("query failed {when} for {table}: {e}"))
    })? {
        produced = true;
        for batch in coalescer.push(RecordBatch::from(chunk))? {
            // Receiver dropped (client hung up) — stop early, don't error.
            if tx.blocking_send(Ok(batch)).is_err() {
                return Ok(());
            }
        }
    }
    if let Some(batch) = coalescer.finish()? {
        let _ = tx.blocking_send(Ok(batch));
    } else if !produced {
        // Preserve the schema for a zero-row result.
        let _ = tx.blocking_send(Ok(RecordBatch::new_empty(schema)));
    }
    Ok(())
}

/// The size a DoGet batch is coalesced up to: the size above which the Flight
/// encoder splits a batch into several messages, so a coalesced batch goes out as
/// one. DuckDB yields one 2048-row chunk per `step`, a few hundred KB of alignment
/// rows, and sent as they came a stream was one message per chunk: measured on a
/// 3M-row alignment stream from a release build to a Python client over loopback on
/// one workstation (arrow-flight 60), 1,465 messages became
/// 147, and with zstd the stream took 23% less time (494 ms to 378 ms); uncompressed
/// it took about the same.
const DOGET_BATCH_TARGET_BYTES: usize = arrow_flight::encode::GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES;

/// A batch's size as the Flight encoder measures it when deciding to split: the sum of
/// its columns' buffer sizes. The encoder splits a batch only above
/// `DOGET_BATCH_TARGET_BYTES` (`the_encoder_sends_a_batch_at_the_target_as_one_message`).
fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| column.get_buffer_memory_size())
        .sum()
}

/// Joins consecutive DuckDB chunks, in order, into batches of up to
/// `DOGET_BATCH_TARGET_BYTES`. A chunk at or over the target goes out on its own.
struct Coalescer {
    schema: arrow_schema::SchemaRef,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
}

impl Coalescer {
    fn new(schema: arrow_schema::SchemaRef) -> Self {
        Self {
            schema,
            pending: Vec::new(),
            pending_bytes: 0,
        }
    }

    /// Take `batch`, returning the batches now ready to send, oldest first.
    fn push(&mut self, batch: RecordBatch) -> Result<Vec<RecordBatch>, Status> {
        let bytes = batch_bytes(&batch);
        let mut ready = Vec::new();
        if self.pending_bytes + bytes > DOGET_BATCH_TARGET_BYTES {
            ready.extend(self.finish()?);
        }
        self.pending.push(batch);
        self.pending_bytes += bytes;
        if self.pending_bytes >= DOGET_BATCH_TARGET_BYTES {
            ready.extend(self.finish()?);
        }
        Ok(ready)
    }

    /// The batch still held, if any.
    fn finish(&mut self) -> Result<Option<RecordBatch>, Status> {
        self.pending_bytes = 0;
        match self.pending.len() {
            0 => Ok(None),
            1 => Ok(self.pending.pop()),
            _ => arrow_select::concat::concat_batches(
                &self.schema,
                &std::mem::take(&mut self.pending),
            )
            .map(Some)
            .map_err(|e| Status::internal(format!("failed to coalesce DoGet batches: {e}"))),
        }
    }
}

#[cfg(test)]
#[path = "doget_tests.rs"]
mod tests;

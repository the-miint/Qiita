//! Unit tests for [`super`].

use std::sync::Arc;

use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_ipc::writer::IpcWriteOptions;
use futures::stream::{self, StreamExt};

use super::*;

#[cfg(feature = "integration")]
use arrow_flight::flight_service_server::FlightService;
#[cfg(feature = "integration")]
use arrow_flight::{FlightData, Ticket};
#[cfg(feature = "integration")]
use tonic::Request;

#[cfg(feature = "integration")]
use crate::flight_service::query::build_query;
#[cfg(feature = "integration")]
use crate::flight_service::test_support::{
    doget_fixture, future_expiry_secs, lake_service, pooled_conn, sign_raw, FEATURE_TABLE_COLUMNS,
    TEST_SEED,
};
#[cfg(feature = "integration")]
use crate::flight_service::QiitaFlightService;
#[cfg(feature = "integration")]
use crate::{auth, ducklake};

// --- requested_ipc_codec (pure; no DuckDB) ---

fn metadata_with(value: &[u8]) -> tonic::metadata::MetadataMap {
    let mut map = tonic::metadata::MetadataMap::new();
    map.insert(
        IPC_COMPRESSION_HEADER,
        tonic::metadata::MetadataValue::try_from(value).expect("valid metadata value"),
    );
    map
}

#[test]
fn absent_compression_header_means_no_codec() {
    let map = tonic::metadata::MetadataMap::new();
    assert_eq!(requested_ipc_codec(&map).expect("absent is valid"), None);
}

#[test]
fn zstd_compression_header_selects_zstd() {
    let map = metadata_with(b"zstd");
    assert_eq!(
        requested_ipc_codec(&map).expect("zstd is accepted"),
        Some(CompressionType::ZSTD)
    );
}

#[test]
fn explicit_none_compression_header_means_no_codec() {
    let map = metadata_with(b"none");
    assert_eq!(requested_ipc_codec(&map).expect("none is accepted"), None);
}

/// `lz4` is in this list on purpose: it is rejected by decision, not by
/// omission, so a future reader does not "fix" the gap by accepting it.
#[test]
fn unknown_compression_header_is_rejected() {
    for value in [b"lz4".as_slice(), b"gzip", b"ZSTD", b"", b"zstd,none"] {
        let err = requested_ipc_codec(&metadata_with(value))
            .expect_err("unknown codec must be rejected, not ignored");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("zstd") && err.message().contains("none"),
            "error should name the accepted values, got: {}",
            err.message()
        );
    }
}

/// A repeated header must be refused, not resolved to its first value.
///
/// `MetadataMap::get` returns only the first value of a repeated key, so
/// reading with it would apply `zstd` and silently ignore the `lz4` the client
/// also asked for — a client that requested an unsupported codec and got a
/// working stream anyway learns nothing. Both orders are exercised because
/// only one of them looks wrong under `get`.
#[test]
fn repeated_compression_header_is_rejected() {
    for pair in [["zstd", "lz4"], ["lz4", "zstd"], ["zstd", "zstd"]] {
        let mut map = tonic::metadata::MetadataMap::new();
        for value in pair {
            map.append(
                IPC_COMPRESSION_HEADER,
                tonic::metadata::MetadataValue::try_from(value).expect("valid value"),
            );
        }
        let err = requested_ipc_codec(&map)
            .expect_err("a repeated codec header is ambiguous and must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("more than once"),
            "error should say the header repeated, got: {}",
            err.message()
        );
    }
}

/// No codec must leave the encoder options structurally identical to the
/// default the uncompressed encoder used before this existed.
///
/// This is the mechanism behind "no header means today's behavior byte for
/// byte": `do_get` always routes through `try_with_compression`, so the claim
/// rests on that call being a no-op when the codec is `None`. Compared through
/// `Debug` because `IpcWriteOptions` implements neither `PartialEq` nor field
/// accessors — the derived formatting covers every field, which is the
/// property being pinned.
#[test]
fn no_codec_write_options_match_the_encoder_default() {
    let with_none = IpcWriteOptions::default()
        .try_with_compression(None)
        .expect("None is always a valid codec");
    assert_eq!(
        format!("{with_none:?}"),
        format!("{:?}", IpcWriteOptions::default()),
        "an unrequested codec changed the write options"
    );
}

/// A value the transport accepts but that is not UTF-8 must be an error
/// rather than a panic or a silent fall-through to uncompressed.
#[test]
fn non_utf8_compression_header_is_rejected() {
    let mut map = tonic::metadata::MetadataMap::new();
    map.insert(
        IPC_COMPRESSION_HEADER,
        tonic::metadata::MetadataValue::try_from(b"\xff\xfe".as_slice())
            .expect("bytes are valid as an ASCII metadata value"),
    );
    let err = requested_ipc_codec(&map).expect_err("non-UTF-8 must be rejected");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

// The streaming DoGet helper: runs the query in streaming mode inside a
// blocking task and hands batches back over a bounded channel (do_get's body).
// Pins that it streams every row, preserves the UTINYINT[] -> List<UInt8>
// shape, and emits one empty schema batch for a zero-row result.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn stream_ducklake_batches_streams_rows_and_empty_schema_branch() {
    use arrow_schema::DataType;

    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep: i64 = 921_000;
    let mask: i64 = 921_001;
    let (s0, s1, s2) = (prep + 1, prep + 2, prep + 3);
    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.read WHERE prep_sample_idx = {prep};
             DELETE FROM qiita_lake.read_mask WHERE prep_sample_idx = {prep};
             INSERT INTO qiita_lake.read \
                 (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
                 ({prep}, {s0}, 'r0', 'ACGT', [5,6,7,8]::UTINYINT[], NULL, NULL), \
                 ({prep}, {s1}, 'r1', 'TTGG', [9,9,9,9]::UTINYINT[], NULL, NULL), \
                 ({prep}, {s2}, 'r2', 'CCAA', [3,3,3,3]::UTINYINT[], NULL, NULL);
             INSERT INTO qiita_lake.read_mask \
                 (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1) VALUES \
                 ({mask}, {prep}, {s0}, 'pass', 0, 0), \
                 ({mask}, {prep}, {s1}, 'pass', 0, 0), \
                 ({mask}, {prep}, {s2}, 'pass', 0, 0);"
        ))
        .unwrap();
    }

    let mut filter = auth::TicketFilter::new();
    filter.insert("mask_idx".to_string(), vec![serde_json::Value::from(mask)]);
    filter.insert(
        "prep_sample_idx".to_string(),
        vec![serde_json::Value::from(prep)],
    );
    let (sql, table) = build_query("read_masked", &filter, &[], &[]).unwrap();
    let batches: Vec<arrow_array::RecordBatch> =
        stream_ducklake_batches(pooled_conn(&connstr, &data_path), sql, table)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("stream item should be Ok"))
            .collect();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3, "all three pass reads should stream through");
    let qual1 = batches[0]
        .schema()
        .field_with_name("qual1")
        .unwrap()
        .data_type()
        .clone();
    match qual1 {
        DataType::List(item) | DataType::LargeList(item) => {
            assert_eq!(
                item.data_type(),
                &DataType::UInt8,
                "qual1 must be List<UInt8>"
            )
        }
        other => panic!("qual1 should be an Arrow List, got: {other:?}"),
    }

    // Empty-result branch: one zero-row batch carrying the schema.
    let mut empty_filter = auth::TicketFilter::new();
    empty_filter.insert(
        "mask_idx".to_string(),
        vec![serde_json::Value::from(mask + 999_999)],
    );
    empty_filter.insert(
        "prep_sample_idx".to_string(),
        vec![serde_json::Value::from(prep)],
    );
    let (esql, etable) = build_query("read_masked", &empty_filter, &[], &[]).unwrap();
    let empty: Vec<arrow_array::RecordBatch> =
        stream_ducklake_batches(pooled_conn(&connstr, &data_path), esql, etable)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("empty stream item should be Ok"))
            .collect();
    assert_eq!(empty.len(), 1, "empty result still yields one schema batch");
    assert_eq!(empty[0].num_rows(), 0, "the schema batch has no rows");
    assert!(
        empty[0].schema().field_with_name("qual1").is_ok(),
        "empty batch carries the full read_masked schema"
    );

    // A projected ticket streams exactly the signed columns, in the signed
    // order, over the same pass rows.
    let projection = vec!["read_id".to_string(), "sequence_idx".to_string()];
    let (psql, ptable) = build_query("read_masked", &filter, &[], &projection).unwrap();
    let projected: Vec<arrow_array::RecordBatch> =
        stream_ducklake_batches(pooled_conn(&connstr, &data_path), psql, ptable)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("projected stream item should be Ok"))
            .collect();
    let names: Vec<String> = projected[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        names, projection,
        "a projected read_masked carries only the signed columns"
    );
    let projected_rows: usize = projected.iter().map(|b| b.num_rows()).sum();
    assert_eq!(projected_rows, 3, "projection narrows columns, never rows");

    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.read WHERE prep_sample_idx = {prep};
         DELETE FROM qiita_lake.read_mask WHERE prep_sample_idx = {prep};"
    ));
}

// A producer-side error (here, a query against a missing table) must surface
// as a single Err stream item — never a silently-truncated empty stream.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn stream_ducklake_batches_propagates_query_error() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let items: Vec<_> = stream_ducklake_batches(
        pooled_conn(&connstr, &data_path),
        "SELECT * FROM qiita_lake.does_not_exist_table".to_string(),
        "qiita_lake.does_not_exist_table".to_string(),
    )
    .collect::<Vec<_>>()
    .await;
    assert_eq!(items.len(), 1, "a producer error yields exactly one item");
    assert!(
        items[0].is_err(),
        "the item must be an Err, not a silent empty stream"
    );
}

/// Run `send_query_batches` on a fresh single-threaded in-memory connection,
/// draining its channel as a client would. Returns the batches received and the
/// helper's own result.
fn drain_send_query_batches(sql: &'static str) -> (Vec<RecordBatch>, Result<(), Status>) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(DOGET_BATCH_CHANNEL_DEPTH);
    let producer = std::thread::spawn(move || {
        let conn = Connection::open_in_memory().unwrap();
        // One thread, so chunks are produced in row order and a late row's
        // failure cannot surface before the earlier chunks are fetched.
        conn.execute_batch("SET threads = 1").unwrap();
        send_query_batches(&conn, sql, "probe", &tx)
    });
    let mut batches = Vec::new();
    while let Some(item) = rx.blocking_recv() {
        batches.push(item.expect("the helper sends only Ok items; errors are its return value"));
    }
    (
        batches,
        producer.join().expect("the producer must not panic"),
    )
}

// A chunk that fails to fetch after batches have gone out must come back as an
// error, so the client never mistakes a truncated result for a whole one. The
// failing row is the last of 2M: DuckDB buffers only ~1 MiB of a streaming
// result ahead of the consumer, so the earlier chunks are fetched first.
#[test]
fn send_query_batches_surfaces_a_mid_stream_failure() {
    let (batches, result) = drain_send_query_batches(
        "SELECT CASE WHEN i < 1999999 THEN i ELSE error('mid-stream boom') END AS v \
         FROM range(2000000) t(i)",
    );
    assert!(
        !batches.is_empty(),
        "the failure must come after some batches, or this does not test mid-stream"
    );
    let status = result.expect_err("a mid-stream failure must be an error, not a clean end");
    assert!(
        status.message().contains("mid-stream boom"),
        "the error names the cause: {}",
        status.message()
    );
    assert!(
        status.message().contains("query failed mid-stream"),
        "the error says the failure came after batches went out: {}",
        status.message()
    );
}

// A panic in the producer must not end the stream as if the result were whole:
// the batches already sent stay sent, and an error follows them.
#[test]
fn run_producer_turns_a_panic_into_a_trailing_error() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(DOGET_BATCH_CHANNEL_DEPTH);
    let batch = RecordBatch::try_from_iter([(
        "v",
        Arc::new(arrow_array::Int64Array::from(vec![1])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    run_producer(&tx, || {
        tx.blocking_send(Ok(batch)).unwrap();
        panic!("producer boom");
    });
    drop(tx);
    assert!(rx.blocking_recv().expect("the batch").is_ok());
    let err = rx
        .blocking_recv()
        .expect("a trailing item, not a clean end")
        .expect_err("the trailing item is an error");
    assert!(err.to_string().contains("producer boom"), "{err}");
    assert!(rx.blocking_recv().is_none());
}

// The trailing `Err` that `stream_ducklake_batches` sends after a mid-stream
// failure must reach the client after the batches before it, not be dropped by the
// Flight encoder, and not cost the client those batches either.
#[tokio::test]
async fn flight_encoder_delivers_batches_then_a_trailing_error() {
    let batch = RecordBatch::try_from_iter([(
        "v",
        Arc::new(arrow_array::Int64Array::from(vec![1, 2])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let items: Vec<Result<RecordBatch, FlightError>> = vec![
        Ok(batch),
        Err(FlightError::ExternalError(Box::new(std::io::Error::other(
            "mid-stream boom",
        )))),
    ];
    let mut decoded =
        FlightDataDecoder::new(FlightDataEncoderBuilder::new().build(stream::iter(items)));
    let mut rows = 0;
    let err = loop {
        match decoded.next().await {
            Some(Ok(msg)) => {
                if let DecodedPayload::RecordBatch(b) = msg.payload {
                    rows += b.num_rows();
                }
            }
            Some(Err(e)) => break e,
            None => panic!("the stream ended cleanly; the trailing error was lost"),
        }
    };
    assert_eq!(rows, 2, "the batches before the error reach the client");
    assert!(err.to_string().contains("mid-stream boom"), "{err}");
}

// A zero-row result still yields exactly one empty batch carrying the schema.
#[test]
fn send_query_batches_emits_one_schema_batch_for_an_empty_result() {
    let (batches, result) = drain_send_query_batches("SELECT 1::BIGINT AS a, 'x' AS b WHERE false");
    result.expect("an empty result is not an error");
    assert_eq!(batches.len(), 1, "one schema batch");
    assert_eq!(batches[0].num_rows(), 0);
    let names: Vec<_> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["a", "b"]);
}

// DuckDB's 2048-row chunks leave the producer joined into batches near the
// encoder's split size, in row order, with no row lost or repeated.
#[test]
fn send_query_batches_coalesces_chunks_in_order() {
    let (batches, result) =
        drain_send_query_batches("SELECT i AS v, repeat('x', 100) AS pad FROM range(1000000) t(i)");
    result.expect("the query succeeds");
    let sizes: Vec<usize> = batches.iter().map(batch_bytes).collect();
    assert!(
        batches.len() < 1_000_000 / 2048 / 4,
        "{} batches: the chunks were not coalesced",
        batches.len()
    );
    assert!(
        sizes.iter().all(|&s| s <= DOGET_BATCH_TARGET_BYTES),
        "a coalesced batch went over the target, so the encoder splits it: {sizes:?}"
    );
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, (0..1_000_000).collect::<Vec<i64>>());
}

// A chunk already over the target is sent as it is, not held or split.
#[test]
fn coalescer_passes_an_oversized_chunk_through_alone() {
    let column = |n: usize, width: usize| {
        RecordBatch::try_from_iter([(
            "v",
            Arc::new(arrow_array::StringArray::from(vec!["y".repeat(width); n]))
                as arrow_array::ArrayRef,
        )])
        .unwrap()
    };
    let small = column(10, 10);
    let big = column(2048, DOGET_BATCH_TARGET_BYTES / 1024);
    let mut coalescer = Coalescer::new(small.schema());
    assert!(coalescer.push(small).unwrap().is_empty());
    let ready = coalescer.push(big).unwrap();
    assert_eq!(
        ready.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
        [10, 2048],
        "the held rows go first, then the oversized chunk on its own"
    );
    assert!(coalescer.finish().unwrap().is_none());
}

/// The row count a DoGet stream ends with, read the way a client reads it: the
/// `app_metadata` of the last message, an empty batch.
async fn trailing_row_count(
    items: Vec<Result<RecordBatch, FlightError>>,
) -> (Vec<FlightData>, Option<Status>) {
    let (tx, rx) = tokio::sync::mpsc::channel(items.len().max(1));
    for item in items {
        tx.send(item).await.unwrap();
    }
    drop(tx);
    let mut messages = Vec::new();
    let mut error = None;
    let mut stream = Box::pin(encode_with_row_count(
        ReceiverStream::new(rx),
        IpcWriteOptions::default(),
    ));
    while let Some(item) = stream.next().await {
        match item {
            Ok(message) => messages.push(message),
            Err(status) => {
                error = Some(status);
                break;
            }
        }
    }
    (messages, error)
}

fn int_batch(values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "v",
        Arc::new(arrow_array::Int64Array::from(values)) as arrow_array::ArrayRef,
    )])
    .unwrap()
}

// A whole stream ends with an empty batch carrying the rows sent, which arrow-rs's
// own decoder reads as one more (zero-row) batch.
#[tokio::test]
async fn a_whole_stream_ends_with_its_row_count() {
    let (messages, error) = trailing_row_count(vec![
        Ok(int_batch(vec![1, 2, 3])),
        Ok(int_batch(vec![4, 5])),
    ])
    .await;
    assert!(error.is_none());
    let count: serde_json::Value =
        serde_json::from_slice(&messages.last().expect("messages").app_metadata).unwrap();
    assert_eq!(count, serde_json::json!({ DOGET_ROW_COUNT_KEY: 5 }));
    assert!(
        messages[..messages.len() - 1]
            .iter()
            .all(|m| m.app_metadata.is_empty()),
        "only the last message carries the count"
    );
    let decoded: Vec<_> = FlightDataDecoder::new(stream::iter(messages.into_iter().map(Ok)))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|m| m.expect("every message decodes"))
        .collect();
    let rows: Vec<usize> = decoded
        .iter()
        .filter_map(|m| match &m.payload {
            DecodedPayload::RecordBatch(b) => Some(b.num_rows()),
            _ => None,
        })
        .collect();
    assert_eq!(rows, [3, 2, 0], "the count rides on a zero-row batch");
}

// A stream that failed ends with its error and no row count, so a client that
// lost the error still sees a stream cut short.
#[tokio::test]
async fn a_failed_stream_sends_no_row_count() {
    let (messages, error) = trailing_row_count(vec![
        Ok(int_batch(vec![1, 2, 3])),
        Err(FlightError::ExternalError(Box::new(std::io::Error::other(
            "mid-stream boom",
        )))),
    ])
    .await;
    assert!(error
        .expect("the error")
        .message()
        .contains("mid-stream boom"));
    assert!(messages.iter().all(|m| m.app_metadata.is_empty()));
}

// A dictionary column goes out as its value type (the encoder hydrates it), and the
// row count's empty batch must be built from that sent schema: one built from the
// producer's schema needs a dictionary id the stream never registered.
#[tokio::test]
async fn a_dictionary_column_stream_ends_with_its_row_count() {
    let (batches, result) = tokio::task::spawn_blocking(|| {
        drain_send_query_batches("SELECT ('a'::ENUM('a','b')) AS e, i AS v FROM range(10) t(i)")
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(
        matches!(
            batches[0].schema().field(0).data_type(),
            arrow_schema::DataType::Dictionary(_, _)
        ),
        "the producer must hand the encoder a dictionary column for this to test anything"
    );
    let (messages, error) = trailing_row_count(batches.into_iter().map(Ok).collect()).await;
    assert!(error.is_none(), "{error:?}");
    let count: serde_json::Value =
        serde_json::from_slice(&messages.last().expect("messages").app_metadata).unwrap();
    assert_eq!(count, serde_json::json!({ DOGET_ROW_COUNT_KEY: 10 }));
    let decoded: Vec<_> = FlightDataDecoder::new(stream::iter(messages.into_iter().map(Ok)))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|m| m.expect("every message decodes"))
        .collect();
    let rows: usize = decoded
        .iter()
        .filter_map(|m| match &m.payload {
            DecodedPayload::RecordBatch(b) => Some(b.num_rows()),
            _ => None,
        })
        .sum();
    assert_eq!(rows, 10);
}

// Why the row count rides on an empty batch: arrow-rs's decoder refuses a message
// with no IPC header, so a header-less trailer would fail every Rust client.
#[tokio::test]
async fn the_decoder_refuses_a_header_less_row_count_message() {
    async fn decode(messages: Vec<FlightData>) -> Result<(), FlightError> {
        let mut decoder = FlightDataDecoder::new(stream::iter(messages.into_iter().map(Ok)));
        while let Some(item) = decoder.next().await {
            item?;
        }
        Ok(())
    }
    let sent: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .build(stream::iter([Ok(int_batch(vec![1, 2, 3]))]))
        .map(|m| m.unwrap())
        .collect()
        .await;
    decode(sent.clone()).await.expect("schema and batch decode");
    let mut with_bare_count = sent;
    with_bare_count.push(FlightData {
        app_metadata: serde_json::json!({ DOGET_ROW_COUNT_KEY: 3 })
            .to_string()
            .into(),
        ..Default::default()
    });
    decode(with_bare_count)
        .await
        .expect_err("a header-less message must not decode");
}

// ------------------------------------------------------------------
// DoGet IPC compression — the parser being right does not prove the encoder
// honored it, so these drive the real `do_get` end to end and assert on
// what the encoder stamped into each record-batch message.
// ------------------------------------------------------------------

/// Collect a DoGet response, returning the codec stamped into each
/// record-batch message and the total payload size.
///
/// Reads the codec back out of each message's IPC header rather than
/// trusting that the request was honored — a codec the encoder silently
/// declined to apply would otherwise pass every test below.
/// Returns the per-message codec stamps, the total body size, and every
/// message's bytes (header ‖ body, concatenated) so a caller can compare two
/// streams for real byte-identity rather than for matching stamps.
#[cfg(feature = "integration")]
async fn doget_codecs(
    service: &QiitaFlightService,
    ticket: Vec<u8>,
    header: Option<&str>,
) -> Result<(Vec<Option<CompressionType>>, usize, Vec<u8>), Status> {
    let mut request = Request::new(Ticket {
        ticket: ticket.into(),
    });
    if let Some(value) = header {
        request.metadata_mut().insert(
            IPC_COMPRESSION_HEADER,
            tonic::metadata::MetadataValue::try_from(value).unwrap(),
        );
    }
    let response = service.do_get(request).await?;
    let messages: Vec<FlightData> = response
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, Status>>()?;
    let bytes = messages.iter().map(|m| m.data_body.len()).sum();
    let codecs = messages
        .iter()
        .filter_map(|m| {
            Some(
                arrow_ipc::root_as_message(&m.data_header)
                    .ok()?
                    .header_as_record_batch()?
                    .compression()
                    .map(|c| c.codec()),
            )
        })
        .collect();
    let raw = messages
        .iter()
        .flat_map(|m| m.data_header.iter().chain(m.data_body.iter()).copied())
        .collect();
    Ok((codecs, bytes, raw))
}

#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn doget_with_zstd_header_stamps_the_codec_into_every_batch_message() {
    let (service, ticket, _tmp) = doget_fixture(977_000, 977_010, FEATURE_TABLE_COLUMNS);
    let (codecs, compressed, _) = doget_codecs(&service, ticket.clone(), Some("zstd"))
        .await
        .expect("zstd DoGet should succeed");

    assert!(!codecs.is_empty(), "no record-batch messages in the stream");
    assert!(
        codecs.iter().all(|c| *c == Some(CompressionType::ZSTD)),
        "a batch message shipped uncompressed despite the header: {codecs:?}"
    );

    // The codec stamp alone would be satisfied by a codec that ran and
    // achieved nothing; these rows are highly repetitive, so real
    // compression must show up in the body.
    let (_, raw, _) = doget_codecs(&service, ticket, None)
        .await
        .expect("uncompressed DoGet should succeed");
    assert!(
        compressed * 2 < raw,
        "expected zstd to at least halve the body, got {compressed} vs {raw} bytes"
    );
}

/// The regression guard for every existing client: neither way of asking for
/// no compression may change the stream.
///
/// Asserts two things the codec stamp alone does not. Every message comes back
/// unstamped, AND the two streams are byte-for-byte equal — an absent header
/// and an explicit `none` are the same stream, not merely two streams that
/// both claim to be uncompressed. What neither can observe is equality with
/// the encoder that preceded this change, which is not reachable from here;
/// `no_codec_write_options_match_the_encoder_default` pins that instead.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn doget_without_the_header_streams_exactly_what_an_explicit_none_does() {
    let (service, ticket, _tmp) = doget_fixture(977_100, 977_110, FEATURE_TABLE_COLUMNS);
    let mut streams = Vec::new();
    for header in [None, Some("none")] {
        let (codecs, _, raw) = doget_codecs(&service, ticket.clone(), header)
            .await
            .unwrap_or_else(|e| panic!("DoGet with header {header:?} failed: {e}"));
        assert!(!codecs.is_empty(), "{header:?}: no record-batch messages");
        assert!(
            codecs.iter().all(Option::is_none),
            "{header:?} must leave the body uncompressed, got {codecs:?}"
        );
        streams.push(raw);
    }
    assert_eq!(
        streams[0], streams[1],
        "an absent header and an explicit `none` produced different bytes"
    );
}

#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn doget_with_an_unsupported_codec_is_rejected_before_streaming() {
    let (service, ticket, _tmp) = doget_fixture(977_200, 977_210, FEATURE_TABLE_COLUMNS);
    let err = doget_codecs(&service, ticket, Some("lz4"))
        .await
        .expect_err("lz4 must be rejected, not silently ignored");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

/// A UUID column streams as its canonical hyphenated text (Arrow `Utf8`), not a
/// 128-bit integer or the 16-byte `arrow.uuid` extension: DuckDB's export with
/// `arrow_lossless_conversion` off, its default. The text is lossless for a UUID; a
/// consumer comparing the column to a UUID casts it back. The setting stays off
/// because it is connection-wide: it would also re-type every BOOLEAN
/// (`arrow.bool8`) and JSON column for every Flight client, to save bytes on small
/// per-feature tables (`lossless_conversion_would_re_type_boolean_and_json_columns`).
/// Pinned here, through the pooled connection that DoGet uses.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn a_uuid_column_streams_as_its_canonical_text() {
    use arrow_schema::DataType;

    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let batches: Vec<arrow_array::RecordBatch> = stream_ducklake_batches(
        pooled_conn(&connstr, &data_path),
        "SELECT CAST('0F8FAD5B-D9CB-469F-A165-70867728950E' AS UUID) AS sequence_hash".to_string(),
        "uuid_probe".to_string(),
    )
    .collect::<Vec<_>>()
    .await
    .into_iter()
    .map(|r| r.expect("stream item should be Ok"))
    .collect();
    let field = batches[0].schema().field(0).clone();
    assert_eq!(field.data_type(), &DataType::Utf8, "got: {field:?}");
    assert!(
        field.metadata().is_empty(),
        "no extension type rides the field: {field:?}"
    );
    let text = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .expect("a Utf8 column is a StringArray")
        .value(0)
        .to_string();
    assert_eq!(text, "0f8fad5b-d9cb-469f-a165-70867728950e");
}

/// The other half of why `arrow_lossless_conversion` stays off: turned on, it
/// re-types BOOLEAN and JSON columns into Arrow extension types, not only UUID.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn lossless_conversion_would_re_type_boolean_and_json_columns() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = pooled_conn(&connstr, &data_path);
    conn.execute_batch("SET arrow_lossless_conversion = true")
        .expect("set lossless conversion");
    let batches: Vec<arrow_array::RecordBatch> = stream_ducklake_batches(
        conn,
        "SELECT true AS b, '{}'::JSON AS j, uuid() AS u".to_string(),
        "lossless_probe".to_string(),
    )
    .collect::<Vec<_>>()
    .await
    .into_iter()
    .map(|r| r.expect("stream item should be Ok"))
    .collect();
    let schema = batches[0].schema();
    let extension = |name: &str| {
        schema
            .field_with_name(name)
            .unwrap()
            .metadata()
            .get("ARROW:extension:name")
            .cloned()
    };
    assert_eq!(extension("b").as_deref(), Some("arrow.bool8"), "{schema:?}");
    assert_eq!(extension("j").as_deref(), Some("arrow.json"), "{schema:?}");
    assert_eq!(extension("u").as_deref(), Some("arrow.uuid"), "{schema:?}");
}

/// `count_doget` answers with the number of rows a DoGet of the same ticket
/// streams. Counted from the stream itself rather than from the fixture's insert,
/// so the test fails if the two paths ever select different rows.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn count_doget_matches_the_rows_the_same_ticket_streams() {
    use arrow_flight::Action;

    let (service, ticket, _tmp) = doget_fixture(977_200, 977_210, FEATURE_TABLE_COLUMNS);
    let response = service
        .do_get(Request::new(Ticket {
            ticket: ticket.clone().into(),
        }))
        .await
        .expect("DoGet should succeed");
    let mut decoder = FlightDataDecoder::new(
        response
            .into_inner()
            .map(|r| r.map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e)))),
    );
    let mut streamed = 0usize;
    while let Some(message) = decoder.next().await {
        if let DecodedPayload::RecordBatch(batch) = message.expect("decode").payload {
            streamed += batch.num_rows();
        }
    }
    assert_eq!(streamed, 20_000, "the fixture streams its 20000 rows");

    let action = Action {
        r#type: "count_doget".to_string(),
        body: ticket.into(),
    };
    let results: Vec<_> = service
        .do_action(Request::new(action))
        .await
        .expect("count_doget should succeed")
        .into_inner()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 1);
    let body: serde_json::Value =
        serde_json::from_slice(&results[0].as_ref().expect("result").body).unwrap();
    assert_eq!(body["count"], streamed as i64);
}

/// `count_masked` counts the mask's `pass` rows; `count_doget` counts what the
/// `read_masked` DoGet streams, which joins those rows to `read`. A `pass` row whose
/// read is absent is where they part, so a consumer that checks a stream must use
/// `count_doget`.
#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "integration")]
async fn count_masked_and_count_doget_part_on_a_pass_row_with_no_read() {
    use arrow_flight::Action;

    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let prep: i64 = 921_100;
    let mask: i64 = 921_101;
    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.read WHERE prep_sample_idx = {prep};
             DELETE FROM qiita_lake.read_mask WHERE prep_sample_idx = {prep};
             INSERT INTO qiita_lake.read \
                 (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
                 ({prep}, {prep} + 1, 'r1', 'ACGT', NULL, NULL, NULL), \
                 ({prep}, {prep} + 2, 'r2', 'TTGG', NULL, NULL, NULL);
             INSERT INTO qiita_lake.read_mask \
                 (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1) VALUES \
                 ({mask}, {prep}, {prep} + 1, 'pass', 0, 0), \
                 ({mask}, {prep}, {prep} + 2, 'pass', 0, 0), \
                 ({mask}, {prep}, {prep} + 3, 'pass', 0, 0);"
        ))
        .unwrap();
    }
    let (service, _tmp) = lake_service();
    let payload = format!(
        r#"{{"table":"read_masked","filter":{{"mask_idx":[{mask}],"prep_sample_idx":[{prep}]}}}}"#
    );
    let ticket = sign_raw(payload.as_bytes(), &TEST_SEED, future_expiry_secs(300));
    let mut counts = Vec::new();
    for action in ["count_masked", "count_doget"] {
        let results: Vec<_> = service
            .do_action(Request::new(Action {
                r#type: action.to_string(),
                body: ticket.clone().into(),
            }))
            .await
            .unwrap_or_else(|e| panic!("{action} failed: {e}"))
            .into_inner()
            .collect::<Vec<_>>()
            .await;
        let body: serde_json::Value =
            serde_json::from_slice(&results[0].as_ref().expect("result").body).unwrap();
        counts.push(body["count"].as_i64().unwrap());
    }
    assert_eq!(counts, vec![3, 2], "count_masked, then count_doget");
}

// The encoder sends a batch whose `batch_bytes` is at the target as one message and
// splits one just over it, so a coalesced batch goes out whole.
#[tokio::test]
async fn the_encoder_sends_a_batch_at_the_target_as_one_message() {
    let messages = |rows: usize| async move {
        let values: arrow_array::ArrayRef =
            Arc::new(arrow_array::Int64Array::from(vec![0_i64; rows]));
        let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
        let bytes = batch_bytes(&batch);
        let encoded: Vec<FlightData> = FlightDataEncoderBuilder::new()
            .build(stream::iter([Ok(batch)]))
            .map(|m| m.expect("encode"))
            .collect()
            .await;
        // The first message is the schema.
        (bytes, encoded.len() - 1)
    };
    let at_target = DOGET_BATCH_TARGET_BYTES / 8;
    let (bytes, sent) = messages(at_target).await;
    assert_eq!(bytes, DOGET_BATCH_TARGET_BYTES);
    assert_eq!(sent, 1, "a batch at the target was split");
    let (bytes, sent) = messages(at_target + 8).await;
    assert!(bytes > DOGET_BATCH_TARGET_BYTES);
    assert_eq!(sent, 2, "a batch over the target went out whole");
}

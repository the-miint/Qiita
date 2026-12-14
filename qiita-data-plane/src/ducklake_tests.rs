use super::*;
use arrow_schema::DataType;
use serial_test::serial;
use std::sync::atomic::{AtomicU64, Ordering};

/// Atomic counter to generate unique test IDs across parallel tests.
static TEST_ID: AtomicU64 = AtomicU64::new(800_000);

fn next_test_id() -> i64 {
    TEST_ID.fetch_add(1, Ordering::Relaxed) as i64
}

#[cfg(feature = "integration")]
fn setup_conn() -> Connection {
    let conn = Connection::open_in_memory().expect("open in-memory DuckDB");
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    connect_ducklake(&conn, &connstr, &data_path)
        .expect("failed to connect DuckLake — check DUCKLAKE_CATALOG_CONNSTR");
    // This helper mirrors the production BOOT connection (main.rs): it creates
    // the tables AND sets the catalog-global Parquet options once, which
    // connect_ducklake does not. The options persist in the shared Postgres
    // catalog, so a pooled connection (flight_service, in tests as in
    // production) inherits them and correctly does NOT re-set them.
    set_catalog_options(&conn).expect("failed to set catalog options");
    conn
}

/// DuckLake's own writes (inserts, compaction) land in the lake as data at rest, so
/// the boot connection's catalog options carry the level the job-side writers use.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn catalog_options_set_the_at_rest_compression_level() {
    let conn = setup_conn();
    let value: String = conn
        .query_row(
            "SELECT value FROM qiita_lake.options() \
             WHERE option_name = 'parquet_compression_level' AND scope = 'GLOBAL'",
            [],
            |row| row.get(0),
        )
        .expect("parquet_compression_level is not set on the catalog");
    assert_eq!(value, PARQUET_COMPRESSION_LEVEL_AT_REST.to_string());
}

/// The integration recipe drops the test catalog before this suite, so its first
/// attach is the one that creates it: a catalog created without the version
/// asked for comes out at whatever the extension defaults to.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn the_catalog_is_created_at_the_pinned_ducklake_format() {
    let conn = setup_conn();
    let version: String = conn
        .query_row(
            "SELECT value FROM qiita_lake.options() WHERE option_name = 'version'",
            [],
            |row| row.get(0),
        )
        .expect("the catalog reports no format version");
    assert_eq!(version, DUCKLAKE_CATALOG_VERSION);
}

/// A catalog past the pinned format is refused at attach rather than used.
/// Built in a database of its own: the shared test catalog stays at the pin.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn a_catalog_past_the_pinned_format_is_refused_at_attach() {
    let with_dbname = |dbname: &str| {
        let mut parts: Vec<String> = crate::test_catalog::connstr()
            .split_whitespace()
            .filter(|kv| !kv.starts_with("dbname="))
            .map(str::to_string)
            .collect();
        parts.push(format!("dbname={dbname}"));
        parts.join(" ")
    };
    /// A Postgres database of its own, dropped however the test ends.
    struct Scratch {
        admin: Connection,
        name: String,
    }
    impl Scratch {
        // CREATE and DROP DATABASE cannot run inside a transaction.
        fn run(&self, sql: &str) -> duckdb::Result<()> {
            self.admin.execute_batch(&format!(
                "CALL postgres_execute('pg', '{sql}', use_transaction := false);"
            ))
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = self.run(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            ));
        }
    }
    let admin = Connection::open_in_memory().unwrap();
    admin
        .execute_batch(&format!(
            "LOAD postgres; ATTACH '{}' AS pg (TYPE postgres);",
            with_dbname("postgres")
        ))
        .unwrap();
    let scratch = Scratch {
        admin,
        name: format!("qiita_ducklake_newer_{}", std::process::id()),
    };
    scratch
        .run(&format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            scratch.name
        ))
        .unwrap();
    scratch
        .run(&format!("CREATE DATABASE {}", scratch.name))
        .unwrap();
    let connstr = with_dbname(&scratch.name);
    let data = tempfile::tempdir().unwrap();
    let data_path = data.path().to_str().unwrap();
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "LOAD ducklake; LOAD postgres; \
             ATTACH 'ducklake:postgres:{connstr}' AS newer \
             (DATA_PATH '{data_path}', DUCKLAKE_VERSION '1.1');"
        ))
        .unwrap();

    let refused = connect_ducklake(&Connection::open_in_memory().unwrap(), &connstr, data_path);

    let err = refused.expect_err("a catalog past the pinned format attached");
    assert!(err.to_string().contains("Cannot downgrade"), "{err}");
}

/// `(column_name, data_type, is_nullable)` for one `qiita_lake` table, in
/// declared order, for the schema-drift assertions below. `is_nullable` is
/// carried because NOT NULL is a property both alignment DDLs argue for
/// explicitly; without it, dropping every NOT NULL leaves these tests green.
#[cfg(feature = "integration")]
fn table_schema(conn: &Connection, table: &str) -> Vec<(String, String, String)> {
    let mut stmt = conn
        .prepare(
            "SELECT column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_name = ? ORDER BY ordinal_position",
        )
        .unwrap();
    stmt.query_map([table], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// Guard that cleans up test rows on drop, even if the test panics.
/// Uses format! for SQL — safe because table/column are &'static str from
/// compile-time constants in the test code, and id is an integer.
/// This pattern is test-only and must not be copied to production code.
#[cfg(feature = "integration")]
struct Cleanup<'a> {
    conn: &'a Connection,
    table: &'static str,
    column: &'static str,
    id: i64,
}

#[cfg(feature = "integration")]
impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = self.conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.{} WHERE {} = {};",
            self.table, self.column, self.id
        ));
    }
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn connect_and_verify_table_schemas() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).expect("failed to create tables");

    // Verify reference_sequences has the expected columns
    let mut stmt = conn
        .prepare(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_name = 'reference_sequences' \
             ORDER BY ordinal_position",
        )
        .unwrap();
    let cols: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(
        cols.contains(&"feature_idx".to_string()),
        "missing feature_idx column, got: {cols:?}"
    );
    assert!(
        cols.contains(&"sequence_hash".to_string()),
        "missing sequence_hash column, got: {cols:?}"
    );
    assert!(
        cols.contains(&"sequence_length_bp".to_string()),
        "missing sequence_length_bp column, got: {cols:?}"
    );
}

/// `reference_annotation` is the first `qiita_lake` table with a MAP column, and
/// the only one a producer writes as a ZERO-ROW file on the common path (every
/// reference ingested without a GFF3 emits one). Both properties are load-bearing
/// and neither is exercised anywhere else, so pin them here — against the real
/// DDL rather than a copy of it.
///
/// The zero-row half is not a formality: `register-files` moves EVERY staging
/// `*.parquet` into the lake, so a no-GFF reference-add registers an empty file on
/// every single run. If DuckLake rejected that, the annotation work would break
/// reference ingest for references that have nothing to do with annotations.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn reference_annotation_accepts_a_map_column_and_a_zero_row_file() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    let id = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "reference_annotation",
        column: "reference_idx",
        id,
    };

    // A populated row: the MAP round-trips, and the per-insert mass the cell-count
    // model needs is reachable by key. Columns are named rather than positional —
    // the row carries a minted annotation_idx now, and a positional VALUES list
    // silently shifts every column when one is added.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_annotation \
         (annotation_idx, reference_idx, feature_idx, parent_feature_idx, annotation_id, \
          source, annotation_type, position, stop_position, strand, score, phase, attributes) \
         VALUES \
         (9001, {id}, 7, 42, 'insert_01', 'syndna', 'insert', 2001, 3001, '+', NULL, NULL, \
          MAP{{'ID': 'insert_01', 'mass_ng': '0.5'}});"
    ))
    .unwrap();

    // A zero-row insert, the no-GFF shape: must be a clean no-op, not an error.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_annotation \
         SELECT * FROM qiita_lake.reference_annotation WHERE reference_idx = {id} AND false;"
    ))
    .unwrap();

    let mut stmt = conn
        .prepare(&format!(
            "SELECT annotation_idx, feature_idx, parent_feature_idx, position, stop_position, \
                    attributes['mass_ng'] \
             FROM qiita_lake.reference_annotation WHERE reference_idx = {id}"
        ))
        .unwrap();
    let (annotation_idx, feature_idx, parent, position, stop, mass): (
        i64,
        i64,
        i64,
        i64,
        i64,
        String,
    ) = stmt
        .query_row([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        })
        .unwrap();
    // The lake row's join back to its Postgres claim, and to the annotation's
    // semantic terms. Minted by the control plane; the data plane never derives it.
    assert_eq!(annotation_idx, 9001);
    assert_eq!(feature_idx, 7);
    assert_eq!(parent, 42);
    // Half-open: a 1000 bp insert starting at 2001 stops at 3001, not 3000.
    assert_eq!(position, 2001);
    assert_eq!(stop, 3001);
    assert_eq!(stop - position, 1000);
    assert_eq!(mass, "0.5");
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn insert_and_read_reference_sequence() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    let id = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "reference_sequences",
        column: "feature_idx",
        id,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_sequences VALUES \
         ({id}, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, 4);"
    ))
    .unwrap();

    let mut stmt = conn
        .prepare(&format!(
            "SELECT feature_idx, sequence_length_bp \
             FROM qiita_lake.reference_sequences WHERE feature_idx = {id}"
        ))
        .unwrap();
    let (idx, len): (i64, i64) = stmt
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    assert_eq!(idx, id);
    assert_eq!(len, 4);
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn insert_and_read_taxonomy() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    let id = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "reference_taxonomy",
        column: "reference_idx",
        id,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_taxonomy \
         (reference_idx, feature_idx, domain, phylum) \
         VALUES ({id}, {id}, 'd__Bacteria', 'p__Bacillota');"
    ))
    .unwrap();

    let mut stmt = conn
        .prepare(&format!(
            "SELECT domain, phylum FROM qiita_lake.reference_taxonomy \
             WHERE reference_idx = {id} AND feature_idx = {id}"
        ))
        .unwrap();
    let (domain, phylum): (String, String) = stmt
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap();
    assert_eq!(domain, "d__Bacteria");
    assert_eq!(phylum, "p__Bacillota");
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn insert_and_read_phylogeny() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    let id = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "reference_phylogeny",
        column: "reference_idx",
        id,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_phylogeny VALUES ({id}, 0, 'root', 0.0, NULL, NULL, false, NULL);
         INSERT INTO qiita_lake.reference_phylogeny VALUES ({id}, 1, 'tip1', 0.5, 0, 0, true, {id});"
    ))
    .unwrap();

    let mut stmt = conn
        .prepare(&format!(
            "SELECT count(*) FROM qiita_lake.reference_phylogeny WHERE reference_idx = {id}"
        ))
        .unwrap();
    let count: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
    assert_eq!(count, 2);
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_read_tables_is_idempotent() {
    // Re-running ensure_read_tables (as happens on every DP restart) must
    // not error — CREATE TABLE/VIEW IF NOT EXISTS. The view is catalog-stored
    // (Postgres catalog), so it persists across re-attach; re-ensuring is a
    // no-op rather than a failure.
    let conn = setup_conn();
    ensure_read_tables(&conn).expect("first ensure_read_tables");
    ensure_read_tables(&conn).expect("second ensure_read_tables (idempotent)");

    // The macro exists, and — the migration half — no view of that name is
    // left behind. A catalog that still carried the view would mean the DROP
    // silently no-op'd, and the next boot would fail on the name collision.
    let macros: i64 = conn
        .query_row(
            "SELECT count(*) FROM duckdb_functions() \
             WHERE function_name = 'read_masked' AND function_type = 'table_macro'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        macros, 1,
        "read_masked table macro should exist exactly once"
    );
    let views: i64 = conn
        .query_row(
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_name = 'read_masked'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        views, 0,
        "the superseded read_masked VIEW must be dropped — it can coexist with \
         the macro, and while it exists the unscoped call form still resolves"
    );
}

/// ensure_alignment_tables is idempotent (CREATE TABLE IF NOT EXISTS, run on
/// every DP restart) and lays down the alignment sink in the EXACT column
/// order + types align_sharded's COPY writes, so register-files'
/// ducklake_add_data_files schema-matches. The full column list is pinned
/// here so a drift from the align_sharded output or the miint SAM
/// schema is caught at unit time rather than at register-files runtime.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_alignment_tables_is_idempotent_and_matches_align_output() {
    let conn = setup_conn();
    ensure_alignment_tables(&conn).expect("first ensure_alignment_tables");
    ensure_alignment_tables(&conn).expect("second ensure_alignment_tables (idempotent)");

    let cols = table_schema(&conn, "alignment");
    // 5 CP identity columns + the miint SAM columns MINUS the raw subject ids
    // (a.* EXCLUDE (read_id, reference, mate_reference)), in align_sharded COPY
    // order.
    let expected: &[(&str, &str, &str)] = &[
        ("alignment_idx", "BIGINT", "NO"),
        ("prep_sample_idx", "BIGINT", "NO"),
        ("sequence_idx", "BIGINT", "NO"),
        ("feature_idx", "BIGINT", "NO"),
        ("mate_feature_idx", "BIGINT", "YES"),
        ("flags", "USMALLINT", "YES"),
        ("position", "BIGINT", "YES"),
        ("stop_position", "BIGINT", "YES"),
        ("mapq", "UTINYINT", "YES"),
        ("cigar", "VARCHAR", "YES"),
        ("mate_position", "BIGINT", "YES"),
        ("template_length", "BIGINT", "YES"),
        ("tag_as", "BIGINT", "YES"),
        ("tag_xs", "BIGINT", "YES"),
        ("tag_ys", "BIGINT", "YES"),
        ("tag_xn", "BIGINT", "YES"),
        ("tag_xm", "BIGINT", "YES"),
        ("tag_xo", "BIGINT", "YES"),
        ("tag_xg", "BIGINT", "YES"),
        ("tag_nm", "BIGINT", "YES"),
        ("tag_yt", "VARCHAR", "YES"),
        ("tag_md", "VARCHAR", "YES"),
        ("tag_sa", "VARCHAR", "YES"),
    ];
    let got: Vec<(&str, &str, &str)> = cols
        .iter()
        .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
        .collect();
    assert_eq!(got, expected, "alignment table schema/order drift");
}

/// `ensure_alignment_tables` also lays down the `alignment_origin_spanning`
/// side table, idempotently (it runs on every DP restart), with the column
/// order and types a producer's Parquet must carry to register without a cast.
/// The identity columns' types are `alignment`'s; the interval columns are on
/// `alignment.position` / `stop_position`'s axis and share their BIGINT.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_alignment_tables_lays_down_alignment_origin_spanning() {
    let conn = setup_conn();
    ensure_alignment_tables(&conn).expect("first ensure_alignment_tables");
    ensure_alignment_tables(&conn).expect("second ensure_alignment_tables (idempotent)");

    let cols = table_schema(&conn, "alignment_origin_spanning");
    let expected: &[(&str, &str, &str)] = &[
        ("alignment_idx", "BIGINT", "NO"),
        ("prep_sample_idx", "BIGINT", "NO"),
        ("sequence_idx", "BIGINT", "NO"),
        ("feature_idx", "BIGINT", "NO"),
        ("query_start", "BIGINT", "YES"),
        ("query_stop", "BIGINT", "YES"),
        ("feature_start", "BIGINT", "YES"),
        ("feature_stop", "BIGINT", "YES"),
        ("is_reverse", "BOOLEAN", "YES"),
        ("pooled_identity", "DOUBLE", "YES"),
        ("pooled_coverage", "DOUBLE", "YES"),
        ("fragment_count", "BIGINT", "YES"),
    ];
    let got: Vec<(&str, &str, &str)> = cols
        .iter()
        .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
        .collect();
    assert_eq!(
        got, expected,
        "alignment_origin_spanning schema/order drift"
    );
}

/// The join key the `alignment_origin_spanning` DDL states — (alignment_idx,
/// prep_sample_idx, sequence_idx, feature_idx) — attaches an evidence row to
/// its own feature's fragments and to nothing else.
///
/// The fixture is the case the key exists for: one read placed on two
/// features, origin-spanning on the first only. Under the four-column key the
/// feature-11 row is unmatched and a consumer judges it on its own per-row
/// coverage; drop feature_idx from the key and it is admitted on the pooled
/// coverage computed for feature 10, a different subject.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn origin_spanning_join_key_matches_only_its_own_feature() {
    let conn = setup_conn();
    ensure_alignment_tables(&conn).expect("ensure_alignment_tables");

    // Unique ids so leftover rows never collide with the other serial tests.
    let align: i64 = 970_000;
    let prep: i64 = 970_010;
    let _cleanup = Cleanup {
        conn: &conn,
        table: "alignment",
        column: "alignment_idx",
        id: align,
    };
    let _cleanup_os = Cleanup {
        conn: &conn,
        table: "alignment_origin_spanning",
        column: "alignment_idx",
        id: align,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.alignment \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx, cigar) VALUES \
             ({align}, {prep}, 1, 10, '3000=3000S'), \
             ({align}, {prep}, 1, 10, '3000H3000='), \
             ({align}, {prep}, 1, 11, '3000=3000S');
         INSERT INTO qiita_lake.alignment_origin_spanning \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx, pooled_coverage) \
             VALUES ({align}, {prep}, 1, 10, 1.0);"
    ))
    .unwrap();

    let matched: Vec<(i64, Option<f64>)> = conn
        .prepare(&format!(
            "SELECT a.feature_idx, os.pooled_coverage \
             FROM qiita_lake.alignment a \
             LEFT JOIN qiita_lake.alignment_origin_spanning os \
               ON os.alignment_idx = a.alignment_idx \
              AND os.prep_sample_idx = a.prep_sample_idx \
              AND os.sequence_idx = a.sequence_idx \
              AND os.feature_idx = a.feature_idx \
             WHERE a.alignment_idx = {align} \
             ORDER BY a.feature_idx, a.cigar"
        ))
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        matched,
        vec![(10, Some(1.0)), (10, Some(1.0)), (11, None)],
        "the four-column key must attach the evidence row to feature 10's two \
         fragments and leave feature 11 unmatched"
    );
}

/// ensure_exclusion_tables is idempotent (run on every DP restart) and lays
/// down the blocklist mirror table plus both `_visible` anti-join views.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_exclusion_tables_is_idempotent() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    ensure_alignment_tables(&conn).unwrap();
    ensure_amplicon_tables(&conn).unwrap();
    ensure_exclusion_tables(&conn).expect("first ensure_exclusion_tables");
    ensure_exclusion_tables(&conn).expect("second ensure_exclusion_tables (idempotent)");

    for name in [
        "reference_exclusion",
        "alignment_visible",
        "reference_taxonomy_visible",
        "amplicon_membership_visible",
    ] {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT count(*) FROM information_schema.tables WHERE table_name = '{name}'"
            ))
            .unwrap();
        let n: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
        assert_eq!(n, 1, "{name} should exist exactly once");
    }
}

/// The `_visible` views anti-join the blocklist: a blocked feature_idx is
/// absent from alignment_visible / reference_taxonomy_visible while the base
/// tables retain it (read-time exclusion), and an unblocked feature passes
/// through. Scoped to this test's own alignment_idx / reference_idx so it is
/// robust against rows other #[serial] tests leave in the shared catalog.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn visible_views_anti_join_the_blocklist() {
    let conn = setup_conn();
    ensure_reference_tables(&conn).unwrap();
    ensure_alignment_tables(&conn).unwrap();
    ensure_amplicon_tables(&conn).unwrap();
    ensure_exclusion_tables(&conn).unwrap();

    let alignment_idx = next_test_id();
    let reference_idx = next_test_id();
    let processing_idx = next_test_id();
    let feat_kept = next_test_id();
    let feat_blocked = next_test_id();

    let _c_align = Cleanup {
        conn: &conn,
        table: "alignment",
        column: "alignment_idx",
        id: alignment_idx,
    };
    let _c_tax = Cleanup {
        conn: &conn,
        table: "reference_taxonomy",
        column: "reference_idx",
        id: reference_idx,
    };
    let _c_excl = Cleanup {
        conn: &conn,
        table: "reference_exclusion",
        column: "feature_idx",
        id: feat_blocked,
    };
    let _c_amp = Cleanup {
        conn: &conn,
        table: "amplicon_membership",
        column: "processing_idx",
        id: processing_idx,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.alignment
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx)
           VALUES ({alignment_idx}, 1, 1, {feat_kept}),
                  ({alignment_idx}, 1, 2, {feat_blocked});
         INSERT INTO qiita_lake.reference_taxonomy (reference_idx, feature_idx)
           VALUES ({reference_idx}, {feat_kept}), ({reference_idx}, {feat_blocked});
         INSERT INTO qiita_lake.amplicon_membership
             (prep_sample_idx, processing_idx, feature_idx, count)
           VALUES (1, {processing_idx}, {feat_kept}, 5),
                  (1, {processing_idx}, {feat_blocked}, 7);
         INSERT INTO qiita_lake.reference_exclusion (feature_idx)
           VALUES ({feat_blocked});"
    ))
    .unwrap();

    // Base table keeps both rows — exclusion is read-time, not a delete.
    let base_align: i64 = conn
        .prepare(&format!(
            "SELECT count(*) FROM qiita_lake.alignment WHERE alignment_idx = {alignment_idx}"
        ))
        .unwrap()
        .query_row([], |r| r.get(0))
        .unwrap();
    assert_eq!(base_align, 2, "base alignment retains the blocked row");

    let vis_align: Vec<i64> = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT feature_idx FROM qiita_lake.alignment_visible \
                 WHERE alignment_idx = {alignment_idx} ORDER BY feature_idx"
            ))
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        vis_align,
        vec![feat_kept],
        "alignment_visible excludes the blocked feature"
    );

    let vis_tax: Vec<i64> = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT feature_idx FROM qiita_lake.reference_taxonomy_visible \
                 WHERE reference_idx = {reference_idx} ORDER BY feature_idx"
            ))
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        vis_tax,
        vec![feat_kept],
        "reference_taxonomy_visible excludes the blocked feature"
    );

    let vis_amp: Vec<i64> = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT feature_idx FROM qiita_lake.amplicon_membership_visible \
                 WHERE processing_idx = {processing_idx} ORDER BY feature_idx"
            ))
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        vis_amp,
        vec![feat_kept],
        "amplicon_membership_visible excludes the blocked ASV"
    );
}

/// The `_visible` views are catalog-stored, not session-local: a fresh ATTACH
/// (a real DP restart) sees them WITHOUT re-running ensure_exclusion_tables and
/// they still anti-join the mirror. Parity with
/// read_masked_macro_persists_across_reattach.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn visible_views_persist_across_reattach() {
    let alignment_idx = next_test_id();
    let feat_kept = next_test_id();
    let feat_blocked = next_test_id();

    // Connection 1: ensure tables + views, insert a base + blocklist row.
    {
        let conn1 = setup_conn();
        ensure_reference_tables(&conn1).unwrap();
        ensure_alignment_tables(&conn1).unwrap();
        ensure_amplicon_tables(&conn1).unwrap();
        ensure_exclusion_tables(&conn1).unwrap();
        conn1
            .execute_batch(&format!(
                "INSERT INTO qiita_lake.alignment
                     (alignment_idx, prep_sample_idx, sequence_idx, feature_idx)
                   VALUES ({alignment_idx}, 1, 1, {feat_kept}),
                          ({alignment_idx}, 1, 2, {feat_blocked});
                 INSERT INTO qiita_lake.reference_exclusion (feature_idx)
                   VALUES ({feat_blocked});"
            ))
            .unwrap();
    }

    // Connection 2: fresh ATTACH, NO ensure_* — the catalog-stored view must
    // already exist and still exclude the blocked feature.
    let conn2 = setup_conn();
    let _c_align = Cleanup {
        conn: &conn2,
        table: "alignment",
        column: "alignment_idx",
        id: alignment_idx,
    };
    let _c_excl = Cleanup {
        conn: &conn2,
        table: "reference_exclusion",
        column: "feature_idx",
        id: feat_blocked,
    };
    let vis: Vec<i64> = {
        let mut stmt = conn2
            .prepare(&format!(
                "SELECT feature_idx FROM qiita_lake.alignment_visible \
                 WHERE alignment_idx = {alignment_idx} ORDER BY feature_idx"
            ))
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        vis,
        vec![feat_kept],
        "alignment_visible persists + anti-joins after reattach"
    );
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_amplicon_tables_is_idempotent() {
    let conn = setup_conn();
    ensure_amplicon_tables(&conn).expect("first ensure_amplicon_tables");
    ensure_amplicon_tables(&conn).expect("second ensure_amplicon_tables (idempotent)");
    let mut stmt = conn
        .prepare(
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_name = 'amplicon_membership'",
        )
        .unwrap();
    let n: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
    assert_eq!(n, 1, "amplicon_membership table should exist exactly once");
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_sylph_tables_is_idempotent() {
    let conn = setup_conn();
    ensure_sylph_tables(&conn).expect("first ensure_sylph_tables");
    ensure_sylph_tables(&conn).expect("second ensure_sylph_tables (idempotent)");
    let mut stmt = conn
        .prepare(
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_name = 'sylph_profile'",
        )
        .unwrap();
    let n: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
    assert_eq!(n, 1, "sylph_profile table should exist exactly once");
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_amplicon_tables_widens_a_preexisting_sequence_table() {
    let conn = setup_conn();
    conn.execute_batch("DROP TABLE IF EXISTS qiita_lake.amplicon_sequence;")
        .unwrap();
    // The pre-inline shape, as a lake deployed before ASV bytes moved inline holds
    // it (the bytes were in amplicon_sequence_chunks, since removed).
    conn.execute_batch(
        "CREATE TABLE qiita_lake.amplicon_sequence (
            feature_idx BIGINT NOT NULL,
            sequence_hash UUID NOT NULL,
            sequence_length_bp BIGINT NOT NULL
        );",
    )
    .unwrap();
    assert_eq!(table_schema(&conn, "amplicon_sequence").len(), 3);

    ensure_amplicon_tables(&conn).expect("ensure_amplicon_tables over a narrow table");

    let names: Vec<String> = table_schema(&conn, "amplicon_sequence")
        .into_iter()
        .map(|(n, _, _)| n)
        .collect();
    assert_eq!(
        names,
        vec![
            "feature_idx",
            "sequence_hash",
            "sequence_length_bp",
            "sequence",
        ],
        "the inline sequence column must be appended to an existing table so \
         register-files does not fail on a widened Parquet"
    );
}

/// The live rows of `qiita_lake.{table}` held inline in the catalog's Postgres,
/// read from DuckLake's own catalog tables.
#[cfg(feature = "integration")]
fn inlined_rows(table: &str) -> i64 {
    let pg = Connection::open_in_memory().unwrap();
    pg.execute_batch(&format!(
        "LOAD postgres; ATTACH '{}' AS catalog_pg (TYPE postgres, READ_ONLY);",
        crate::test_catalog::connstr()
    ))
    .unwrap();
    let names: Vec<String> = pg
        .prepare(&format!(
            "SELECT table_name FROM postgres_query('catalog_pg', \
             'SELECT i.table_name FROM ducklake_inlined_data_tables i \
              JOIN ducklake_table t USING (table_id) \
              WHERE t.table_name = ''{table}'' AND t.end_snapshot IS NULL')"
        ))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    names
        .iter()
        .map(|name| {
            pg.query_row(
                &format!(
                    "SELECT n FROM postgres_query('catalog_pg', \
                     'SELECT count(*) AS n FROM {name} WHERE end_snapshot IS NULL')"
                ),
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
        })
        .sum()
}

/// The ledger's columns are the ones `register_files` writes and looks up by,
/// and a registration's rows are kept inline (`REGISTERED_FILE_INLINING_ROW_LIMIT`).
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_registered_file_table_is_idempotent_and_keeps_a_registration_inline() {
    let conn = setup_conn();
    ensure_registered_file_table(&conn).expect("first ensure_registered_file_table");
    ensure_registered_file_table(&conn).expect("second (idempotent)");

    let expected: Vec<(String, String, String)> = [
        ("data_file", "VARCHAR"),
        ("lake_table", "VARCHAR"),
        ("work_ticket_idx", "BIGINT"),
        ("registered_at", "TIMESTAMP WITH TIME ZONE"),
    ]
    .iter()
    .map(|(name, ty)| (name.to_string(), ty.to_string(), "NO".to_string()))
    .collect();
    assert_eq!(table_schema(&conn, "registered_file"), expected);

    let limit: String = conn
        .query_row(
            "SELECT value FROM qiita_lake.options() \
             WHERE option_name = 'data_inlining_row_limit' AND scope = 'TABLE' \
               AND scope_entry = 'main.registered_file'",
            [],
            |row| row.get(0),
        )
        .expect("registered_file has no inlining limit of its own");
    assert_eq!(limit, REGISTERED_FILE_INLINING_ROW_LIMIT.to_string());

    // One INSERT past the default limit of 10 stays inline.
    let ticket = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "registered_file",
        column: "work_ticket_idx",
        id: ticket,
    };
    let before = inlined_rows("registered_file");
    conn.execute(
        "INSERT INTO qiita_lake.registered_file \
         SELECT 'inline-' || range, 'read', ?, now() FROM range(50)",
        [ticket],
    )
    .unwrap();
    assert_eq!(inlined_rows("registered_file"), before + 50);
}

/// A boot leaves no ledger rows inline (`flush_registered_file`).
#[test]
#[serial]
#[cfg(feature = "integration")]
fn setup_catalog_flushes_the_inlined_ledger() {
    let conn = setup_conn();
    ensure_registered_file_table(&conn).unwrap();
    let ticket = next_test_id();
    let _cleanup = Cleanup {
        conn: &conn,
        table: "registered_file",
        column: "work_ticket_idx",
        id: ticket,
    };
    conn.execute(
        "INSERT INTO qiita_lake.registered_file \
         SELECT 'flush-' || range, 'read', ?, now() FROM range(3)",
        [ticket],
    )
    .unwrap();
    assert!(
        inlined_rows("registered_file") >= 3,
        "the rows were not inlined, so the flush below has nothing to show"
    );

    setup_catalog(
        &crate::test_catalog::connstr(),
        &crate::test_catalog::data_path(),
    )
    .expect("setup_catalog");

    assert_eq!(inlined_rows("registered_file"), 0);
    let kept: i64 = conn
        .query_row(
            "SELECT count(*) FROM qiita_lake.registered_file WHERE work_ticket_idx = ?",
            [ticket],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(kept, 3, "the flush lost ledger rows");
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_myloasm_tables_is_idempotent() {
    // Re-running on every DP restart must be a no-op, and every table must
    // exist afterwards, keyed on the assembly run.
    let conn = setup_conn();
    ensure_myloasm_tables(&conn).expect("first ensure_myloasm_tables");
    ensure_myloasm_tables(&conn).expect("second ensure_myloasm_tables (idempotent)");

    for table in MYLOASM_TABLES {
        let cols = table_schema(&conn, table);
        let lead: Vec<(&str, &str, &str)> = cols
            .iter()
            .take(2)
            .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
            .collect();
        assert_eq!(
            lead,
            [
                ("prep_sample_idx", "BIGINT", "NO"),
                ("processing_idx", "BIGINT", "NO")
            ],
            "{table} must lead with the run key"
        );
    }
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_placement_tables_is_idempotent() {
    // Re-running on every DP restart must be a no-op, and every table must exist
    // afterwards, led by the placement run key.
    let conn = setup_conn();
    ensure_placement_tables(&conn).expect("first ensure_placement_tables");
    ensure_placement_tables(&conn).expect("second ensure_placement_tables (idempotent)");

    for table in PLACEMENT_TABLES {
        let cols = table_schema(&conn, table);
        let lead: Vec<(&str, &str, &str)> = cols
            .iter()
            .take(2)
            .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
            .collect();
        assert_eq!(
            lead,
            [
                ("prep_sample_idx", "BIGINT", "NO"),
                ("processing_idx", "BIGINT", "NO"),
            ],
            "{table} must lead with the placement run key"
        );
    }
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_gene_call_tables_is_idempotent() {
    // Re-running on every DP restart must be a no-op, and both tables must exist
    // afterwards, keyed on the assembly run.
    let conn = setup_conn();
    ensure_gene_call_tables(&conn).expect("first ensure_gene_call_tables");
    ensure_gene_call_tables(&conn).expect("second ensure_gene_call_tables (idempotent)");

    for table in GENE_CALL_TABLES {
        let cols = table_schema(&conn, table);
        let lead: Vec<(&str, &str, &str)> = cols
            .iter()
            .take(2)
            .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
            .collect();
        assert_eq!(
            lead,
            [
                ("prep_sample_idx", "BIGINT", "NO"),
                ("processing_idx", "BIGINT", "NO")
            ],
            "{table} must lead with the run key"
        );
    }
}

#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_assembly_tables_is_idempotent() {
    // Re-running on every DP restart must be a no-op (CREATE TABLE IF NOT
    // EXISTS), and every table must exist and be queryable afterwards.
    let conn = setup_conn();
    ensure_assembly_tables(&conn).expect("first ensure_assembly_tables");
    ensure_assembly_tables(&conn).expect("second ensure_assembly_tables (idempotent)");

    for table in [
        "assembled_sequence",
        "assembled_sequence_chunks",
        "assembly_membership",
        "bin_quality",
    ] {
        // table is a &'static str literal, so the format! is injection-safe
        // (test-only pattern; see Cleanup above).
        let sql =
            format!("SELECT count(*) FROM information_schema.tables WHERE table_name = '{table}'");
        let mut stmt = conn.prepare(&sql).unwrap();
        let n: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
        assert_eq!(n, 1, "{table} table should exist exactly once");
    }

    // The shape assembly_load's COPY must match for ducklake_add_data_files
    // to register without a cast, in that COPY's column order.
    let cols = table_schema(&conn, "assembly_membership");
    let expected: &[(&str, &str, &str)] = &[
        ("prep_sample_idx", "BIGINT", "NO"),
        ("processing_idx", "BIGINT", "NO"),
        ("kind", "VARCHAR", "NO"),
        ("bin_id", "VARCHAR", "NO"),
        ("feature_idx", "BIGINT", "NO"),
        ("raw_name", "VARCHAR", "YES"),
        ("circularity", "VARCHAR", "YES"),
        ("depth", "DOUBLE", "YES"),
        ("mult", "DOUBLE", "YES"),
        ("genome_idx", "BIGINT", "YES"),
    ];
    let got: Vec<(&str, &str, &str)> = cols
        .iter()
        .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str()))
        .collect();
    assert_eq!(got, expected, "assembly_membership schema/order drift");
}

/// A lake created before the attribute columns existed gains them on the next
/// boot: `CREATE TABLE IF NOT EXISTS` alone would leave it at five columns and
/// `ducklake_add_data_files` would then reject every membership Parquet.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_assembly_tables_widens_a_preexisting_membership_table() {
    let conn = setup_conn();
    conn.execute_batch("DROP TABLE IF EXISTS qiita_lake.assembly_membership;")
        .unwrap();
    // The pre-attribute shape, as a lake deployed before this change holds it.
    conn.execute_batch(
        "CREATE TABLE qiita_lake.assembly_membership (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            kind VARCHAR NOT NULL,
            bin_id VARCHAR NOT NULL,
            feature_idx BIGINT NOT NULL
        );",
    )
    .unwrap();
    assert_eq!(table_schema(&conn, "assembly_membership").len(), 5);

    ensure_assembly_tables(&conn).expect("ensure_assembly_tables over a narrow table");

    let names: Vec<String> = table_schema(&conn, "assembly_membership")
        .into_iter()
        .map(|(n, _, _)| n)
        .collect();
    assert_eq!(
        names,
        vec![
            "prep_sample_idx",
            "processing_idx",
            "kind",
            "bin_id",
            "feature_idx",
            "raw_name",
            "circularity",
            "depth",
            "mult",
            "genome_idx",
        ],
        "the attribute columns and genome_idx must be appended to an existing table"
    );
}

/// A lake whose bin_quality predates `genome_idx` gains it on the next boot, as
/// assembly_membership does above.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ensure_assembly_tables_widens_a_preexisting_bin_quality_table() {
    let conn = setup_conn();
    conn.execute_batch("DROP TABLE IF EXISTS qiita_lake.bin_quality;")
        .unwrap();
    conn.execute_batch(
        "CREATE TABLE qiita_lake.bin_quality (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            kind VARCHAR NOT NULL,
            bin_id VARCHAR NOT NULL,
            marker_lineage VARCHAR,
            completeness DOUBLE,
            contamination DOUBLE,
            strain_heterogeneity DOUBLE,
            genome_size BIGINT,
            n_contigs BIGINT,
            das_tool_score DOUBLE,
            source_binner VARCHAR
        );",
    )
    .unwrap();

    ensure_assembly_tables(&conn).expect("ensure_assembly_tables over a narrow bin_quality");

    let cols = table_schema(&conn, "bin_quality");
    assert_eq!(cols.len(), 13);
    assert_eq!(
        cols.last()
            .map(|(n, t, null)| (n.as_str(), t.as_str(), null.as_str())),
        Some(("genome_idx", "BIGINT", "YES"))
    );
}

/// read_masked applies the recorded trims (substr on the sequence, list
/// slice on the UTINYINT[] qual) and excludes every non-'pass' row. A
/// paired-end pass row round-trips qual2; a host_rype row is excluded.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn read_masked_trims_and_excludes_non_pass() {
    let conn = setup_conn();
    ensure_read_tables(&conn).unwrap();

    let prep = next_test_id();
    let mask = next_test_id();
    // sequence_idx values, disjoint per the global-uniqueness invariant.
    let seq_se = next_test_id(); // single-end pass, non-zero trims
    let seq_pe = next_test_id(); // paired-end pass, qual2 present
    let seq_host = next_test_id(); // host hit, must be excluded

    let _c_read = Cleanup {
        conn: &conn,
        table: "read",
        column: "prep_sample_idx",
        id: prep,
    };
    let _c_mask = Cleanup {
        conn: &conn,
        table: "read_mask",
        column: "prep_sample_idx",
        id: prep,
    };

    // sequence1 = "AACGTACGTT" (len 10). left_trim1=2, right_trim1=3 →
    // substr(seq, 3, 10-2-3=5) = chars 3..7 = "CGTAC".
    // qual1 = [10,11,12,13,14,15,16,17,18,19]; slice [3 : 10-3=7] (1-based,
    // inclusive) = positions 3..7 = [12,13,14,15,16].
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_se}, 'r_se', 'AACGTACGTT', \
              [10,11,12,13,14,15,16,17,18,19]::UTINYINT[], NULL, NULL);
         INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_pe}, 'r_pe', 'GGGGTTTT', \
              [20,21,22,23,24,25,26,27]::UTINYINT[], \
              'CCCCAAAA', [30,31,32,33,34,35,36,37]::UTINYINT[]);
         INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_host}, 'r_host', 'TTTTTTTT', \
              [40,41,42,43,44,45,46,47]::UTINYINT[], NULL, NULL);"
    ))
    .unwrap();

    // Masks: SE pass (trims 2/3), PE pass (left_trim*=0, right_trim1=1,
    // right_trim2=2), host_rype (must be excluded regardless of trims).
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_se}, 'pass', 2, 3, NULL, NULL);
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_pe}, 'pass', 0, 1, 0, 2);
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_host}, 'host_rype', 0, 0, NULL, NULL);"
    ))
    .unwrap();

    // (b) non-'pass' rows excluded: exactly 2 rows for this (mask, prep).
    let total: i64 = conn
        .query_row(
            &format!("SELECT count(*) FROM qiita_lake.read_masked({mask}, [{prep}])"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        total, 2,
        "host_rype row must be excluded by WHERE reason='pass'"
    );

    // The duckdb FromSql path doesn't decode LIST columns into Vec<T>, so we
    // render the UTINYINT[] arrays to a comma-joined string in SQL and assert
    // on that — this still exercises the list-slice trim AND the round-trip
    // (a wrong element or count would change the string). A NULL array
    // (FASTA / single-end) renders as a SQL NULL → Option::None.

    // (a) SE trim math: sequence1 = "CGTAC", qual1 = [12,13,14,15,16].
    let mut stmt = conn
        .prepare(&format!(
            "SELECT sequence1, array_to_string(qual1, ','), sequence2, \
                    array_to_string(qual2, ',') \
             FROM qiita_lake.read_masked({mask}, [{prep}]) \
             WHERE sequence_idx = {seq_se}"
        ))
        .unwrap();
    let (seq1, qual1, seq2, qual2): (String, String, Option<String>, Option<String>) = stmt
        .query_row([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap();
    assert_eq!(seq1, "CGTAC", "SE substr trim");
    // (c) UTINYINT[] round-trip + list-slice trim.
    assert_eq!(qual1, "12,13,14,15,16", "SE qual list slice");
    assert_eq!(seq2, None, "single-end has no sequence2");
    assert_eq!(qual2, None, "single-end has no qual2");

    // PE trim math: sequence1 "GGGGTTTT" trim 0/1 → "GGGGTTT" (len 7);
    // qual1 slice [1 : 8-1=7] = first 7 = [20..26]. sequence2 "CCCCAAAA"
    // trim 0/2 → "CCCCAA" (len 6); qual2 slice [1 : 8-2=6] = [30..35].
    let mut stmt2 = conn
        .prepare(&format!(
            "SELECT sequence1, array_to_string(qual1, ','), sequence2, \
                    array_to_string(qual2, ',') \
             FROM qiita_lake.read_masked({mask}, [{prep}]) \
             WHERE sequence_idx = {seq_pe}"
        ))
        .unwrap();
    let (pseq1, pqual1, pseq2, pqual2): (String, String, Option<String>, Option<String>) = stmt2
        .query_row([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap();
    assert_eq!(pseq1, "GGGGTTT", "PE seq1 3' trim");
    assert_eq!(pqual1, "20,21,22,23,24,25,26", "PE qual1 slice");
    assert_eq!(pseq2.as_deref(), Some("CCCCAA"), "PE seq2 3' trim");
    assert_eq!(
        pqual2.as_deref(),
        Some("30,31,32,33,34,35"),
        "PE qual2 round-trip + slice"
    );
}

/// Trim boundaries the view relies on: exact full-trim
/// (left+right == length) yields '' and an EMPTY array (asserted via len, not
/// a joined string that would also be '' for a wrong result); zero-trim (0/0)
/// is identity. length() is signed, so the arithmetic clamps cleanly here.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn read_masked_trim_boundaries() {
    let conn = setup_conn();
    ensure_read_tables(&conn).unwrap();

    let prep = next_test_id();
    let mask = next_test_id();
    let seq_full = next_test_id(); // full-trim SE → '' + []
    let seq_full_pe = next_test_id(); // full-trim on both mates
    let seq_zero = next_test_id(); // zero-trim identity

    let _c_read = Cleanup {
        conn: &conn,
        table: "read",
        column: "prep_sample_idx",
        id: prep,
    };
    let _c_mask = Cleanup {
        conn: &conn,
        table: "read_mask",
        column: "prep_sample_idx",
        id: prep,
    };

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_full}, 'r_full', 'ACGTAC', [1,2,3,4,5,6]::UTINYINT[], NULL, NULL);
         INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_full_pe}, 'r_full_pe', 'AAAA', [1,2,3,4]::UTINYINT[], \
              'TTTT', [5,6,7,8]::UTINYINT[]);
         INSERT INTO qiita_lake.read \
             (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
             ({prep}, {seq_zero}, 'r_zero', 'GGGG', [9,9,9,9]::UTINYINT[], NULL, NULL);"
    ))
    .unwrap();

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_full}, 'pass', 4, 2, NULL, NULL);
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_full_pe}, 'pass', 1, 3, 2, 2);
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
             ({mask}, {prep}, {seq_zero}, 'pass', 0, 0, NULL, NULL);"
    ))
    .unwrap();

    // Full-trim SE: 4+2 == 6 == length → '' and an empty (not garbage) array.
    let (s_full, qlen_full): (String, i64) = conn
        .query_row(
            &format!(
                "SELECT sequence1, len(qual1) FROM qiita_lake.read_masked({mask}, [{prep}]) \
                 WHERE sequence_idx = {seq_full}"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(s_full, "", "full-trim sequence1 is empty");
    assert_eq!(
        qlen_full, 0,
        "full-trim qual1 is an empty array, not garbage"
    );

    // Full-trim PE: seq1 1/3 on len4 → ''; seq2 2/2 on len4 → ''. Both quals empty.
    let (pe_s1, pe_q1len, pe_s2, pe_q2len): (String, i64, Option<String>, Option<i64>) = conn
        .query_row(
            &format!(
                "SELECT sequence1, len(qual1), sequence2, len(qual2) \
                 FROM qiita_lake.read_masked({mask}, [{prep}]) \
                 WHERE sequence_idx = {seq_full_pe}"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(pe_s1, "", "PE full-trim seq1 empty");
    assert_eq!(pe_q1len, 0, "PE full-trim qual1 empty");
    assert_eq!(pe_s2.as_deref(), Some(""), "PE full-trim seq2 empty");
    assert_eq!(pe_q2len, Some(0), "PE full-trim qual2 empty");

    // Zero-trim: identity.
    let (s_zero, qlen_zero): (String, i64) = conn
        .query_row(
            &format!(
                "SELECT sequence1, len(qual1) FROM qiita_lake.read_masked({mask}, [{prep}]) \
                 WHERE sequence_idx = {seq_zero}"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(s_zero, "GGGG", "zero-trim is identity");
    assert_eq!(qlen_zero, 4, "zero-trim keeps all quals");
}

/// The read_masked MACRO is stored in the Postgres catalog, not the session: a
/// fresh ATTACH (a real DP restart) sees it WITHOUT re-running
/// ensure_read_tables. That is what makes a macro a drop-in for the view it
/// replaced — same lifecycle, created once at boot — so it is worth pinning on
/// the Postgres catalog the data plane actually uses.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn read_masked_macro_persists_across_reattach() {
    let prep = next_test_id();
    let mask = next_test_id();
    let seq = next_test_id();

    // Connection 1: ensure the view + tables, insert a pass row, then drop it.
    {
        let conn1 = setup_conn();
        ensure_read_tables(&conn1).unwrap();
        conn1
            .execute_batch(&format!(
                "INSERT INTO qiita_lake.read \
                     (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2) VALUES \
                     ({prep}, {seq}, 'r', 'ACGT', [1,2,3,4]::UTINYINT[], NULL, NULL);
                 INSERT INTO qiita_lake.read_mask \
                     (mask_idx, prep_sample_idx, sequence_idx, reason, left_trim1, right_trim1, left_trim2, right_trim2) VALUES \
                     ({mask}, {prep}, {seq}, 'pass', 0, 0, NULL, NULL);"
            ))
            .unwrap();
    }

    // Connection 2: fresh ATTACH, NO ensure_read_tables — the catalog-stored
    // view must already exist and be queryable.
    let conn2 = setup_conn();
    let _c_read = Cleanup {
        conn: &conn2,
        table: "read",
        column: "prep_sample_idx",
        id: prep,
    };
    let _c_mask = Cleanup {
        conn: &conn2,
        table: "read_mask",
        column: "prep_sample_idx",
        id: prep,
    };
    let s: String = conn2
        .query_row(
            &format!(
                "SELECT sequence1 FROM qiita_lake.read_masked({mask}, [{prep}]) \
                 WHERE sequence_idx = {seq}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        s, "ACGT",
        "macro persisted across re-attach (zero-trim identity)"
    );
}

#[test]
fn reject_connstr_with_quote() {
    let conn = Connection::open_in_memory().expect("open in-memory DuckDB");
    let result = connect_ducklake(&conn, "dbname=test'; DROP TABLE x;--", "/tmp/safe");
    assert!(result.is_err());
    assert!(
        result.unwrap_err().to_string().contains("disallowed"),
        "error should mention disallowed characters"
    );
}

#[test]
fn reject_data_path_with_quote() {
    let conn = Connection::open_in_memory().expect("open in-memory DuckDB");
    let result = connect_ducklake(&conn, "dbname=test", "/tmp/it's bad");
    assert!(result.is_err());
}

// --- The catalog connections' application_name ----------------------

#[test]
fn tagged_connstr_appends_the_instance_application_name() {
    let tagged = tag_catalog_connstr("dbname=lake host=db user=dp ", 50052, 6).unwrap();
    assert_eq!(
        tagged,
        "dbname=lake host=db user=dp application_name=qiita-data-plane:50052:pool=6"
    );
}

#[test]
fn tagged_connstr_refuses_a_connstr_that_sets_application_name() {
    for connstr in [
        "dbname=lake application_name=mine",
        "dbname=lake application_name = mine",
    ] {
        let err = tag_catalog_connstr(connstr, 50051, 8).unwrap_err();
        assert!(err.contains("sets application_name"), "{connstr}: {err}");
    }
}

#[test]
fn tagged_connstr_refuses_a_uri() {
    let err = tag_catalog_connstr("postgresql://dp@db/lake", 50051, 8).unwrap_err();
    assert!(err.contains("not a URI"), "{err}");
}

#[test]
fn tagged_connstr_refuses_sql_metacharacters() {
    let err = tag_catalog_connstr("dbname=lake'", 50051, 8).unwrap_err();
    assert!(err.contains("disallowed"), "{err}");
}

/// Both kinds of catalog connection — the setup lock's `TYPE postgres` attach
/// and the DuckLake attach — reach the catalog server under the tagged name.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn catalog_connections_carry_the_instance_application_name() {
    let base = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    // Each attach below uses its own pool size, so a session the other one
    // leaves closing is not counted.
    let observed = crate::test_catalog::CatalogSessions::new();
    let port = observed.port;
    let sessions = |pool_size: usize| observed.count(pool_size);

    assert_eq!(sessions(3), 0);
    let lock = Connection::open_in_memory().unwrap();
    lock.execute_batch(&format!(
        "LOAD postgres; ATTACH '{}' AS tagged_lock (TYPE postgres); BEGIN;",
        tag_catalog_connstr(&base, port, 3).unwrap()
    ))
    .unwrap();
    let _: bool = lock
        .query_row(
            "SELECT t FROM postgres_query('tagged_lock', 'SELECT true AS t')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(sessions(3), 1, "the TYPE postgres attach");
    lock.execute_batch("COMMIT;").unwrap();

    assert_eq!(sessions(4), 0);
    let lake = Connection::open_in_memory().unwrap();
    connect_ducklake(
        &lake,
        &tag_catalog_connstr(&base, port, 4).unwrap(),
        &data_path,
    )
    .unwrap();
    assert!(sessions(4) >= 1, "the DuckLake attach");
}

// --- What DuckDB hands the Flight encoder ---------------------------
//
// Structural facts, not measurements: they need a live DuckLake but no
// production fixtures, and the export path's encoding choices rest on them.

/// Everything about dictionary encoding follows from this: if the export
/// never emits one, `DictionaryHandling` is dead config for us and any
/// dictionary must be built data-plane-side.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ducklake_arrow_export_never_emits_dictionary_for_varchar() {
    let conn = setup_conn();
    let id = next_test_id();
    let table = format!("qiita_lake.dict_probe_{id}");
    conn.execute_batch(&format!(
        "CREATE OR REPLACE TABLE {table} AS
         SELECT i AS k, ['Bacteria', 'Archaea'][(i % 2) + 1] AS domain
         FROM range(50000) t(i);"
    ))
    .expect("create probe table");

    let schema = {
        let mut stmt = conn
            .prepare(&format!("SELECT k, domain FROM {table}"))
            .expect("prepare");
        stmt.query_arrow([]).expect("query_arrow").get_schema()
    };
    let _ = conn.execute_batch(&format!("DROP TABLE {table};"));

    let domain = schema.field_with_name("domain").expect("domain column");
    assert!(
        !matches!(domain.data_type(), DataType::Dictionary(..)),
        "DuckDB emitted a dictionary for a 2-distinct VARCHAR: {:?} — \
         dictionary encoding would need re-measuring",
        domain.data_type()
    );
}

/// The other half. DuckDB's ENUM is the one type that *should* map to an
/// Arrow dictionary. If even ENUM does not, the question is closed for good
/// and nothing we can store will ever arrive dictionary-encoded.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ducklake_arrow_export_emits_dictionary_for_enum() {
    let conn = setup_conn();
    let id = next_test_id();
    let enum_type = format!("enum_rank_{id}");
    conn.execute_batch(&format!(
        "CREATE TYPE {enum_type} AS ENUM ('Bacteria', 'Archaea');"
    ))
    .expect("create enum");

    let schema = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT 'Bacteria'::{enum_type} AS domain FROM range(10) t(i)"
            ))
            .expect("prepare");
        stmt.query_arrow([]).expect("query_arrow").get_schema()
    };
    let _ = conn.execute_batch(&format!("DROP TYPE {enum_type};"));

    // Recorded either way: this is a fact about DuckDB we are pinning, not a
    // behavior we require. A change here is a signal to re-measure, which is
    // why the failure message says so rather than just asserting.
    let domain = schema.field_with_name("domain").expect("domain column");
    assert!(
        matches!(domain.data_type(), DataType::Dictionary(..)),
        "DuckDB ENUM no longer maps to an Arrow dictionary (got {:?}) — \
         it did when this was measured; re-measure",
        domain.data_type()
    );
}

/// Run-end encoding and delta-style wins depend on rows arriving in the
/// identifier order the files are written in, and the DoGet applies no
/// `ORDER BY` — so a parallel scan over several files may interleave.
///
/// Both DoGet shapes are covered because they answer differently: a plain
/// scan is ordered by `preserve_insertion_order`, but `read_masked` is a
/// JOIN, and a hash join carries no such guarantee. Production fixtures came
/// through the join and showed 1-4 inversions; that is the distinction.
///
/// Uses `stream_arrow`, the streaming form `stream_ducklake_batches` uses in
/// production — the materializing `query_arrow` is a different execution mode
/// and could order differently.
///
/// This runs at DuckDB's default, `preserve_insertion_order=true`, which is
/// not what a production DoGet runs under: the pool turns it off
/// (`pool::LakePool::apply_settings`). An encoding that consumes scan order
/// has to set it on its own path, and this is the measurement of what it
/// would then get.
#[test]
#[serial]
#[cfg(feature = "integration")]
fn ducklake_parallel_scan_preserves_file_sort_order() {
    let conn = setup_conn();
    let id = next_test_id();
    let table = format!("qiita_lake.order_probe_{id}");
    let side = format!("qiita_lake.order_join_{id}");
    conn.execute_batch(&format!(
        "CREATE OR REPLACE TABLE {table} (grp BIGINT, seq BIGINT);
         CREATE OR REPLACE TABLE {side} (grp BIGINT, seq BIGINT);"
    ))
    .expect("create probe tables");
    // One INSERT per group, so each lands in its own DuckLake file — the
    // layout a partitioned writer produces, and the one a parallel scan can
    // interleave. Large enough that DuckDB actually parallelizes.
    const GROUPS: i64 = 16;
    const PER_GROUP: i64 = 100_000;
    for group in 0..GROUPS {
        conn.execute_batch(&format!(
            "INSERT INTO {table} SELECT {group}, i FROM range({}, {}) t(i);
             INSERT INTO {side} SELECT {group}, i FROM range({}, {}) t(i);",
            group * PER_GROUP,
            (group + 1) * PER_GROUP,
            group * PER_GROUP,
            (group + 1) * PER_GROUP,
        ))
        .expect("insert group");
    }

    let ordered = |sql: &str| -> (usize, usize, usize) {
        let mut stmt = conn.prepare(sql).expect("prepare");
        let stream = stmt.stream_arrow([]).expect("stream_arrow");
        let mut seen = Vec::new();
        let mut batches = 0usize;
        for batch in stream {
            let batch = batch.expect("fetch batch");
            batches += 1;
            let grp = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .expect("grp is Int64");
            let seq = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .expect("seq is Int64");
            for row in 0..batch.num_rows() {
                seen.push((grp.value(row), seq.value(row)));
            }
        }
        let inversions = seen.windows(2).filter(|w| w[1] < w[0]).count();
        (seen.len(), inversions, batches)
    };

    let scan = ordered(&format!("SELECT grp, seq FROM {table}"));
    let join = ordered(&format!(
        "SELECT l.grp, l.seq FROM {table} l JOIN {side} r
           ON l.grp = r.grp AND l.seq = r.seq"
    ));
    let _ = conn.execute_batch(&format!("DROP TABLE {table}; DROP TABLE {side};"));

    let expected = (GROUPS * PER_GROUP) as usize;
    assert_eq!(scan.0, expected, "scan lost rows");
    assert_eq!(join.0, expected, "join lost rows");
    println!(
        "scan order: scan {} rows / {} inversions / {} batches; \
         join {} rows / {} inversions / {} batches",
        scan.0, scan.1, scan.2, join.0, join.1, join.2
    );

    // Assert on *average run length*, not inversion count: the count scales
    // with row count (1 inversion at 160k rows became 1 at 1.6M for the scan
    // and 323 for the join), whereas run length is scale-free and is the
    // property run-end and delta encodings actually consume. Anything in the
    // thousands is coarse interleaving; row-level scatter would be single
    // digits.
    let run_len = |(rows, inversions, _): (usize, usize, usize)| rows / (inversions + 1);
    assert!(
        run_len(scan) >= 100_000,
        "a plain DuckLake scan is no longer near-ordered ({} rows/run) — check \
         preserve_insertion_order; the order-sensitive encodings depend on it",
        run_len(scan)
    );
    // The join carries no ordering guarantee at all — this is not a promise
    // DuckDB makes, so the bound is deliberately loose and exists to catch a
    // collapse to row-level scatter.
    assert!(
        run_len(join) >= 1_000,
        "the join produced {} rows/run — that is row-level interleaving, not \
         the coarse runs measured against production fixtures",
        run_len(join)
    );
}

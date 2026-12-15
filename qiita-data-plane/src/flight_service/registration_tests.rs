//! Unit tests for [`super`].

use duckdb::Connection;

use super::*;
use crate::flight_service::test_support::unattached_writer;

#[cfg(feature = "integration")]
use crate::ducklake;
#[cfg(feature = "integration")]
use crate::flight_service::test_support::{
    attached_conn, attached_writer, catalog_that_loses_a_commit_answer, setup_full_lake,
};

/// `register_files` on one writer for both of its phases, with this test's own
/// lake locks: the test catalog's, or none at all for a test whose payload stops
/// before it would take one.
fn register_files_with(
    conn: &LakeWriter,
    data_path: &str,
    scratch_root: &std::path::Path,
    payload: &auth::ActionPayload,
) -> Result<Registration, Status> {
    register_files(
        &|| Ok(conn),
        &test_locks(),
        data_path,
        scratch_root,
        payload,
    )
}

#[cfg(feature = "integration")]
fn test_locks() -> LakeLocks {
    LakeLocks::new(crate::test_catalog::connstr())
}

#[cfg(not(feature = "integration"))]
fn test_locks() -> LakeLocks {
    LakeLocks::new(String::new())
}

// Regression (data-plane lake-file placement): when `register_files`
// moves an externally-produced Parquet into managed lake storage, it must
// NEVER overwrite a file already present there. The reference-load job
// emits fixed basenames (`part_00000.parquet`, `reference_<table>.parquet`),
// so a second registration into the same table targeted the exact path of
// the first load's live, catalog-registered data file. Registered files are
// mode 0440, so on the live host the clobber surfaced as a cryptic EACCES
// ("cross-fs copy failed … Permission denied"); this pins the intended
// behavior independent of the dest's mode: refuse with AlreadyExists and
// leave the existing file byte-for-byte intact. The copy is the data
// plane's responsibility, so the guard lives at the copy primitive.
#[test]
fn move_file_refuses_to_overwrite_existing_dest() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src.parquet");
    let dest = tmp.path().join("dest.parquet");
    std::fs::write(&src, b"new load output").unwrap();
    std::fs::write(&dest, b"REGISTERED LAKE DATA").unwrap();

    let err = move_file(&src, &dest)
        .expect_err("move_file must refuse to overwrite an existing destination");
    assert_eq!(
        err.code(),
        tonic::Code::AlreadyExists,
        "clobber must surface as AlreadyExists, not a cryptic permission error"
    );

    // The existing (registered) lake file is untouched ...
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        b"REGISTERED LAKE DATA",
        "existing lake file must not be modified"
    );
    // ... and the source is preserved for diagnosis (the move is refused,
    // not half-applied).
    assert!(
        src.exists(),
        "source must be preserved when the move is refused"
    );
}

/// Why `move_file` cannot refuse by checking first: a plain rename replaces an
/// existing destination.
#[test]
fn rename_replaces_an_existing_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dest) = (tmp.path().join("src"), tmp.path().join("dest"));
    std::fs::write(&src, b"new").unwrap();
    std::fs::write(&dest, b"old").unwrap();
    std::fs::rename(&src, &dest).unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), b"new");
}

/// Each way `move_file` places a file is refused by the call itself when the
/// destination exists, on the filesystem the tests run on.
#[test]
fn every_placement_refuses_an_existing_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dest) = (tmp.path().join("src"), tmp.path().join("dest"));
    std::fs::write(&src, b"new").unwrap();
    std::fs::write(&dest, b"old").unwrap();

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    assert_eq!(
        rename_no_replace(&src, &dest).unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        std::fs::hard_link(&src, &dest).unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        copy_no_replace(&src, &dest).unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(std::fs::read(&dest).unwrap(), b"old");
    assert_eq!(std::fs::read(&src).unwrap(), b"new");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn rename_no_replace_moves_to_a_free_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dest) = (tmp.path().join("src"), tmp.path().join("dest"));
    std::fs::write(&src, b"new").unwrap();
    assert!(rename_no_replace(&src, &dest).unwrap());
    assert_eq!(std::fs::read(&dest).unwrap(), b"new");
    assert!(!src.exists());
}

/// A copy that fails partway leaves no destination: here the source is a
/// directory, which opens but cannot be read.
#[test]
fn copy_no_replace_removes_the_destination_of_a_failed_copy() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dest) = (tmp.path().join("src"), tmp.path().join("dest"));
    std::fs::create_dir(&src).unwrap();
    copy_no_replace(&src, &dest).expect_err("copying a directory succeeded");
    assert!(!dest.exists());
}

#[test]
fn copy_no_replace_keeps_the_source_mode() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let (src, dest) = (tmp.path().join("src"), tmp.path().join("dest"));
    std::fs::write(&src, b"new").unwrap();
    std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o440)).unwrap();
    copy_no_replace(&src, &dest).unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), b"new");
    assert_eq!(
        std::fs::metadata(&dest).unwrap().permissions().mode() & 0o777,
        0o440
    );
}

/// Calls racing to place one destination: exactly one succeeds, every other is
/// refused with AlreadyExists, and the destination holds the winner's bytes.
#[test]
fn move_file_lets_one_of_racing_placements_through() {
    const RACERS: usize = 16;
    for _ in 0..20 {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("dest");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(RACERS));
        let handles: Vec<_> = (0..RACERS)
            .map(|n| {
                let src = tmp.path().join(format!("src-{n}"));
                std::fs::write(&src, format!("racer {n}")).unwrap();
                let (dest, barrier) = (dest.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    (n, src.clone(), move_file(&src, &dest))
                })
            })
            .collect();
        let outcomes: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let winners: Vec<_> = outcomes.iter().filter(|(_, _, r)| r.is_ok()).collect();
        assert_eq!(winners.len(), 1, "{} placements succeeded", winners.len());
        for (n, src, result) in &outcomes {
            match result {
                Ok(()) => assert_eq!(
                    std::fs::read(&dest).unwrap(),
                    format!("racer {n}").as_bytes()
                ),
                Err(e) => {
                    assert_eq!(e.code(), tonic::Code::AlreadyExists, "{}", e.message());
                    assert!(src.exists(), "a refused move removed its source");
                }
            }
        }
    }
}

// The minted lake filename carries the work ticket (traceability) and is
// unique across loads: the same producer basename registered under two
// different tickets must land at distinct paths, so neither clobbers the
// other in the shared per-table lake dir.
#[test]
fn lake_dest_filename_is_traceable_and_unique_across_tickets() {
    let staging = "/scratch/ticket/27/assembly_load/attempt-0/output";
    let a = lake_dest_filename(27, staging, "part_00000.parquet");
    let b = lake_dest_filename(31, staging, "part_00000.parquet");
    assert!(a.starts_with("wt27-"), "name embeds the work ticket: {a}");
    assert!(
        a.ends_with("-part_00000.parquet"),
        "name preserves the producer basename: {a}"
    );
    assert_ne!(
        a, b,
        "same basename under different tickets must not collide"
    );
    // Deterministic — no randomness, so a resume/retry recomputes the same
    // name and the move_file guard can detect a true double-registration.
    assert_eq!(a, lake_dest_filename(27, staging, "part_00000.parquet"));
    // Distinct basenames within one registration stay distinct (multiple
    // parts and the flat per-table files share a ticket).
    assert_ne!(
        lake_dest_filename(27, staging, "part_00001.parquet"),
        lake_dest_filename(27, staging, "reference_membership.parquet")
    );
}

// Regression: ONE ticket can register twice. A redrive replays a ticket's
// storage tail, so the second load reaches register_files with the same
// work_ticket_idx and the same producer basenames as the first. Keyed on the
// ticket alone, that second load targeted the path the first had already
// registered and move_file refused it with AlreadyExists. The producer's
// re-run puts the second load under a different staging_dir, which is what
// separates them.
#[test]
fn lake_dest_filename_separates_redrives_of_one_ticket() {
    let first = lake_dest_filename(
        6939,
        "/scratch/ticket/6939/assembly_load/attempt-0/output",
        "part_00000.parquet",
    );
    let redrive = lake_dest_filename(
        6939,
        "/scratch/ticket/6939/assembly_load/attempt-1/output",
        "part_00000.parquet",
    );
    assert_ne!(
        first, redrive,
        "a redrive of one ticket must not target the first load's path"
    );
    for name in [&first, &redrive] {
        assert!(name.starts_with("wt6939-"), "still traceable: {name}");
    }
}

// `register_files` reads a lake file's ticket back out of the name
// `lake_dest_filename` gave it, so the two have to agree on the format — for the
// current name and for the pre-digest `wt<ticket>-<basename>` that files
// registered earlier still carry.
#[test]
fn lake_file_ticket_reads_back_the_ticket_lake_dest_filename_wrote() {
    let name = lake_dest_filename(
        6939,
        "ticket/6939/ingest/attempt-1/output",
        "part_00000.parquet",
    );
    assert_eq!(lake_file_ticket(&format!("/lake/read/{name}")), Some(6939));
    assert_eq!(
        lake_file_ticket("/lake/read/wt6939-part_00000.parquet"),
        Some(6939),
        "pre-digest name"
    );
    for unnamed in [
        "/lake/read/ducklake-0193a1.parquet",
        "/lake/read/wt-part_00000.parquet",
        "/lake/read/wtx1-part_00000.parquet",
        "/lake/read/part_00000.parquet",
    ] {
        assert_eq!(lake_file_ticket(unnamed), None, "{unnamed}");
    }
}

// PATH_SCRATCH is host configuration: a migration, a remount, or a
// differently laid-out replacement host changes it without changing which
// registration a staging dir denotes. Keying the digest on the absolute path
// would move the minted name with the mount point and break the determinism
// move_file's guard depends on.
#[test]
fn staging_scope_is_stable_across_a_moved_scratch_root() {
    let rel = "ticket/6939/assembly_load/attempt-1/output";
    let a = staging_scope(&format!("/scratch/{rel}"), std::path::Path::new("/scratch"));
    let b = staging_scope(
        &format!("/mnt/new-scratch/{rel}"),
        std::path::Path::new("/mnt/new-scratch"),
    );
    assert_eq!(a, rel, "the scope is the path relative to the scratch root");
    assert_eq!(a, b, "the scope must not carry the mount point");
    assert_eq!(
        lake_dest_filename(6939, &a, "part_00000.parquet"),
        lake_dest_filename(6939, &b, "part_00000.parquet"),
        "a moved scratch root must not change the minted name"
    );
    // Still separates attempts once the mount point is gone.
    let other_attempt = staging_scope(
        "/scratch/ticket/6939/assembly_load/attempt-0/output",
        std::path::Path::new("/scratch"),
    );
    assert_ne!(a, other_attempt);
    // A staging dir outside the root keeps the full path: distinct and
    // stable, just not portable across a move of whatever holds it.
    let outside = staging_scope("/elsewhere/staging", std::path::Path::new("/scratch"));
    assert_eq!(outside, "/elsewhere/staging");
    // config.rs takes PATH_SCRATCH through a bare PathBuf::from with no
    // normalization, so a host may hand us a trailing slash. strip_prefix
    // compares components, not bytes, so it must not change the answer.
    assert_eq!(
        staging_scope(
            &format!("/scratch/{rel}"),
            std::path::Path::new("/scratch/")
        ),
        rel,
        "a trailing slash on the scratch root must not change the scope"
    );
}

// --- register_files filename validation (pure; no DuckDB) ---

/// `register_files` rejects any filename that could escape the staging dir
/// before it touches the filesystem or the catalog. `payload.files` is
/// Ed25519-signed by the control plane, but this defense-in-depth check keeps
/// the data plane's filesystem contract independent of CP correctness. A
/// `..` (parent) or a rooted/absolute component must be refused; the check
/// runs first, so a bogus connstr/data_path is never reached.
#[test]
fn register_files_rejects_filename_traversal() {
    for bad in [
        "../escape.parquet",
        "/etc/passwd",
        "sub/../../escape.parquet",
    ] {
        let mut files = std::collections::HashMap::new();
        files.insert(bad.to_string(), "reference_membership".to_string());
        let payload = auth::ActionPayload {
            action: "register_files".to_string(),
            staging_dir: "/unused/staging".to_string(),
            files,
            work_ticket_idx: 1,
        };
        let err = register_files_with(
            &unattached_writer(),
            "unused-data-path",
            std::path::Path::new("/"),
            &payload,
        )
        .expect_err("a traversal filename must be rejected");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "filename {bad:?} must be rejected as invalid, not reach the catalog"
        );
    }
}

// --- replace-by-key (in-memory DuckDB; no DuckLake catalog) ---

/// Every `REPLACE_KEY_TABLES` table appears once, under a non-empty key that
/// names no column twice. A repeated table would build two delete statements
/// for it, and the second would mask a wrong key column in the first by
/// deleting the same rows again. An empty key list would produce
/// `WHERE () IN (SELECT DISTINCT FROM …)`; a repeated column would compare
/// one component of the row constructor against itself.
#[test]
fn replace_key_tables_names_each_table_once() {
    let mut seen = std::collections::HashSet::new();
    for entry in REPLACE_KEY_TABLES {
        let table = entry.table;
        assert!(seen.insert(table), "{table} listed twice");
        assert!(!entry.key.is_empty(), "{table} has no key column");
        let mut seen_keys = std::collections::HashSet::new();
        for key in entry.key {
            assert!(seen_keys.insert(*key), "{table} names {key} twice");
        }
    }
}

/// `read` is NOT replace-keyed, so a registration of a prep_sample's reads by a
/// different ticket APPENDS rather than superseding. (A ticket's own earlier
/// `read` rows are replaced, through `ticket_read_files_in_lake`, not through
/// this table; `register_files_leaves_reads_another_ticket_registered` pins the
/// end-to-end behavior against a real catalog.)
///
/// Pinned because `FORCE_RESUBMIT_EXPLANATION` (qiita-common
/// `work_ticket_constants.py`) tells users a forced re-run stores the pool's
/// reads a second time; adding `read` to `REPLACE_KEY_TABLES` would make that
/// text wrong.
#[test]
fn read_is_not_replace_keyed_so_a_forced_rerun_appends() {
    assert!(
        !REPLACE_KEY_TABLES
            .iter()
            .any(|entry| entry.table == "read" || entry.key_source == "read"),
        "`read` became replace-keyed — FORCE_RESUBMIT_EXPLANATION and the 409 that \
         carries it now overstate the damage; update them together"
    );
}

/// The six myloasm provenance tables are replaced per assembly run, and all six
/// read their delete keys from `myloasm_run`, the one that is never empty for a
/// myloasm run. A table keyed on its own file instead would leave a previous
/// run's rows behind whenever the re-run's copy of it is empty.
#[test]
fn myloasm_tables_are_replaced_per_run_on_the_run_tables_keys() {
    for table in crate::ducklake::MYLOASM_TABLES {
        let entry = REPLACE_KEY_TABLES
            .iter()
            .find(|entry| entry.table == *table)
            .unwrap_or_else(|| panic!("{table} is not replace-keyed"));
        assert_eq!(entry.key, &["prep_sample_idx", "processing_idx"], "{table}");
        assert_eq!(entry.key_source, "myloasm_run", "{table}");
    }
}

/// Both gene-call tables are replaced per assembly run, and both read their delete
/// keys from `assembly_membership` (why: `qiita_common.gene_call_constants.GENE_CALL_RUN_KEY`).
#[test]
fn gene_call_tables_are_replaced_per_run_on_assembly_membership_keys() {
    for table in crate::ducklake::GENE_CALL_TABLES {
        let entry = REPLACE_KEY_TABLES
            .iter()
            .find(|entry| entry.table == *table)
            .unwrap_or_else(|| panic!("{table} is not replace-keyed"));
        assert_eq!(entry.key, &["prep_sample_idx", "processing_idx"], "{table}");
        assert_eq!(entry.key_source, "assembly_membership", "{table}");
    }
}

/// Every placement table is replaced per placement run, and all but
/// `placement_run` read their delete keys from it (why: the placement entries of
/// `REPLACE_KEY_TABLES`).
#[test]
fn placement_tables_are_replaced_per_run_on_the_placement_run_keys() {
    for table in crate::ducklake::PLACEMENT_TABLES {
        let entry = REPLACE_KEY_TABLES
            .iter()
            .find(|entry| entry.table == *table)
            .unwrap_or_else(|| panic!("{table} is not replace-keyed"));
        assert_eq!(entry.key, &["prep_sample_idx", "processing_idx"], "{table}");
        assert_eq!(entry.key_source, "placement_run", "{table}");
    }
}

/// A table that borrows its replace keys is refused without its `key_source`
/// (an empty one would delete nothing), and passes with it; a table that is its
/// own source, or one not replace-keyed, needs nothing else.
#[test]
fn a_borrowing_table_is_refused_without_its_key_source() {
    for entry in REPLACE_KEY_TABLES {
        if entry.key_source == entry.table {
            assert!(refuse_borrow_without_key_source([entry.table].into_iter()).is_ok());
            continue;
        }
        let err =
            refuse_borrow_without_key_source([entry.table].into_iter()).expect_err(entry.table);
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{}", entry.table);
        assert!(
            err.message().contains(entry.key_source),
            "{}",
            err.message()
        );
        assert!(
            refuse_borrow_without_key_source([entry.table, entry.key_source].into_iter()).is_ok(),
            "{}",
            entry.table
        );
    }
    assert!(refuse_borrow_without_key_source(["read", "alignment"].into_iter()).is_ok());
}

/// Every `key_source` is itself a registered table carrying the same key.
/// The borrowing delete SELECTs this entry's key columns out of the source's
/// Parquet, so a source keyed on anything else would name a column that file
/// does not have and fail the whole registration.
#[test]
fn replace_key_tables_borrow_from_a_table_with_the_same_key() {
    for entry in REPLACE_KEY_TABLES {
        let (table, source) = (entry.table, entry.key_source);
        let found = REPLACE_KEY_TABLES
            .iter()
            .find(|candidate| candidate.table == source)
            .unwrap_or_else(|| panic!("{table} borrows keys from unregistered {source}"));
        assert_eq!(
            found.key, entry.key,
            "{table} borrows keys from {source}, which is keyed differently"
        );
    }
}

/// Write a `(feature_idx, chunk_index, chunk_data)` Parquet at `path`. The
/// COPY has no bound-parameter form, so it doubles any quote in the path to
/// escape it — precisely what the delete under test must NOT have to do.
#[cfg(test)]
fn seed_chunk_parquet(conn: &Connection, path: &std::path::Path, rows: &[(i64, i32, &str)]) {
    let values = rows
        .iter()
        .map(|(feature_idx, chunk_index, data)| {
            format!("({feature_idx}::BIGINT, {chunk_index}::INTEGER, '{data}')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let literal = path.to_str().unwrap().replace('\'', "''");
    conn.execute_batch(&format!(
        "COPY (SELECT * FROM (VALUES {values}) t(feature_idx, chunk_index, chunk_data)) \
         TO '{literal}' (FORMAT PARQUET)"
    ))
    .unwrap();
}

/// The replace-by-key DELETE removes exactly the rows whose key appears in
/// the incoming Parquets — the union across a multi-part table, not one part
/// — leaves every other key alone, and reads each file through a BOUND
/// parameter, so a lake path carrying a single quote is data, not SQL. Runs
/// against a plain in-memory DuckDB with a `qiita_lake` schema: the
/// statement's semantics are the thing under test, not DuckLake.
#[test]
fn replace_key_delete_removes_only_the_incoming_keys() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE SCHEMA qiita_lake;
         CREATE TABLE qiita_lake.assembled_sequence_chunks (
             feature_idx BIGINT NOT NULL,
             chunk_index INTEGER NOT NULL,
             chunk_data VARCHAR NOT NULL
         );
         -- Features 1 and 3 are contigs a second run also produces (1 has 2
         -- chunks); feature 2 belongs to an earlier run only and must survive.
         INSERT INTO qiita_lake.assembled_sequence_chunks VALUES
             (1, 0, 'AAAA'), (1, 1, 'CCCC'), (2, 0, 'GGGG'), (3, 0, 'TTTT');",
    )
    .unwrap();

    // Two parts, and a single quote in one of the names — register_files
    // mints each basename from the (signed, but CP-authored) staging
    // filename, so a path must never be interpolated into the SQL text.
    let dir = tempfile::tempdir().unwrap();
    let part_a = dir.path().join("part'00000.parquet");
    let part_b = dir.path().join("part_00001.parquet");
    seed_chunk_parquet(&conn, &part_a, &[(1, 0, "AAAA"), (1, 1, "CCCC")]);
    seed_chunk_parquet(&conn, &part_b, &[(3, 0, "TTTT")]);

    let sql = replace_key_delete_sql("assembled_sequence_chunks", &["feature_idx"], 2);
    let deleted = conn
        .execute(
            &sql,
            duckdb::params![part_a.to_str().unwrap(), part_b.to_str().unwrap()],
        )
        .expect("read_parquet(?) must accept each path as a bound parameter");
    assert_eq!(
        deleted, 3,
        "both of feature 1's chunk rows plus feature 3's"
    );

    let survivor_feature: i64 = conn
        .query_row(
            "SELECT feature_idx FROM qiita_lake.assembled_sequence_chunks",
            [],
            |r| r.get(0),
        )
        .expect("exactly one row must remain");
    assert_eq!(survivor_feature, 2, "the other run's feature is untouched");
}

/// The composite form matches on the WHOLE key: a lake row agreeing on one
/// component and differing on the other survives. Same in-memory DuckDB as
/// the single-key sibling above — this is the SQL text's semantics, not
/// DuckLake's.
#[test]
fn replace_key_delete_matches_the_whole_composite_key() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE SCHEMA qiita_lake;
         CREATE TABLE qiita_lake.assembly_membership (
             prep_sample_idx BIGINT NOT NULL,
             processing_idx BIGINT NOT NULL,
             kind VARCHAR NOT NULL,
             bin_id VARCHAR NOT NULL,
             feature_idx BIGINT NOT NULL
         );
         -- prep_sample 10 run 20 is the run being re-registered; prep_sample 11
         -- run 20 shares its processing_idx and prep_sample 10 run 21 shares its
         -- prep_sample_idx, so each agrees on one half and must survive.
         INSERT INTO qiita_lake.assembly_membership VALUES
             (10, 20, 'LCG', 'circular_1', 700),
             (10, 20, 'MAG', 'bin.1', 701),
             (11, 20, 'MAG', 'bin.1', 702),
             (10, 21, 'MAG', 'bin.1', 703);",
    )
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let incoming = dir.path().join("assembly_membership.parquet");
    conn.execute_batch(&format!(
        "COPY (SELECT * FROM (VALUES \
             (10::BIGINT, 20::BIGINT, 'UNBINNED', 'contig_9', 704::BIGINT)) \
             t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx)) \
         TO '{}' (FORMAT PARQUET)",
        incoming.to_str().unwrap()
    ))
    .unwrap();

    let sql = replace_key_delete_sql(
        "assembly_membership",
        &["prep_sample_idx", "processing_idx"],
        1,
    );
    let deleted = conn
        .execute(&sql, duckdb::params![incoming.to_str().unwrap()])
        .unwrap();
    assert_eq!(deleted, 2, "both of prep_sample 10 / run 20's rows");

    let mut stmt = conn
        .prepare(
            "SELECT prep_sample_idx, processing_idx FROM qiita_lake.assembly_membership \
             ORDER BY prep_sample_idx, processing_idx",
        )
        .unwrap();
    let survivors: Vec<(i64, i64)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        survivors,
        vec![(10, 21), (11, 20)],
        "a row agreeing on only one component of the key is not the same run"
    );
}

/// End-to-end `register_files`: seed a Parquet in a staging dir, register it
/// into DuckLake, and assert the file was moved to the lake path
/// and its rows are queryable through the catalog. Exercises the
/// move-then-register path and its wrapping transaction against a real
/// DuckLake catalog.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_moves_and_registers_end_to_end() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    // Unique ids so leftover rows never collide with other serial tests.
    let ref_idx: i64 = 970_000;
    let feat_a: i64 = 970_010;
    let feat_b: i64 = 970_011;
    // The dest name is minted by `lake_dest_filename`, which keys on this.
    // Derive it from the PID so a manual re-run against a persistent catalog
    // mints a fresh file name instead of colliding with the prior run's
    // still-registered lake file (move_file refuses to overwrite). CI resets
    // the catalog each run, so this only matters for local re-runs.
    let ticket: i64 = 970_000_000 + std::process::id() as i64;

    // Ensure the target table exists, and tombstone any rows a prior local
    // run left behind so the post-register count reflects only this run.
    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_reference_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx};"
        ))
        .unwrap();
    }

    // Seed a staging Parquet whose schema matches reference_membership
    // (two BIGINT columns) — written by DuckDB so the types match exactly.
    let staging = tempfile::tempdir().unwrap();
    let src = staging.path().join("reference_membership.parquet");
    let src_str = src.to_str().unwrap();
    {
        let writer = Connection::open_in_memory().unwrap();
        writer
            .execute_batch(&format!(
                "COPY (SELECT * FROM (VALUES \
                     ({ref_idx}::BIGINT, {feat_a}::BIGINT), \
                     ({ref_idx}::BIGINT, {feat_b}::BIGINT)) \
                     t(reference_idx, feature_idx)) \
                 TO '{src_str}' (FORMAT PARQUET)"
            ))
            .unwrap();
    }
    assert!(src.exists(), "staging parquet seeded");

    let mut files = std::collections::HashMap::new();
    files.insert(
        "reference_membership.parquet".to_string(),
        "reference_membership".to_string(),
    );
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files,
        work_ticket_idx: ticket,
    };

    let outcome = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("register_files failed");
    assert_eq!(outcome.registered.len(), 1, "one file registered");
    assert!(
        outcome.replaced.is_empty(),
        "reference_membership is not a REPLACE_KEY_TABLES target, so nothing is replaced"
    );
    // The dest carries the registration-unique minted name under the
    // per-table dir. Composed through the same `staging_scope` the caller
    // uses — recomputing the scope here by hand would be a second
    // implementation that drifts the moment the derivation changes.
    let dest = std::path::Path::new(&outcome.registered[0]);
    let scope = staging_scope(&payload.staging_dir, std::path::Path::new("/"));
    assert_eq!(
        dest.file_name().and_then(|f| f.to_str()).unwrap(),
        lake_dest_filename(ticket, &scope, "reference_membership.parquet")
    );
    assert!(dest.exists(), "registered lake file present on disk");
    assert!(
        !src.exists(),
        "staging source was moved out, not left behind"
    );
    assert_eq!(
        ledger_rows(&connstr, &data_path, ticket),
        vec![(
            outcome.registered[0].clone(),
            "reference_membership".to_string()
        )],
        "the registration is not in the ledger a replay reads"
    );

    // The rows are queryable through the catalog via a fresh connection.
    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let n: i64 = reader
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership \
                 WHERE reference_idx = {ref_idx}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 2, "both seeded membership rows registered");

    // Best-effort cleanup: tombstone the catalog rows only. Do NOT remove
    // the physical lake file — it stays registered in the DuckLake catalog
    // until compaction, and unlinking a still-registered data file breaks
    // any later full-table scan of reference_membership (e.g. the
    // delete_reference orphan subquery) with a missing-file IO error.
    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx};"
    ));
}

/// Seed one `reference_membership` staging Parquet for `register_files` replay
/// tests, returning (staging dir guard, payload).
#[cfg(feature = "integration")]
fn seed_membership_registration(
    ref_idx: i64,
    ticket: i64,
) -> (tempfile::TempDir, auth::ActionPayload) {
    let staging = tempfile::tempdir().unwrap();
    let src = staging.path().join("reference_membership.parquet");
    let src_str = src.to_str().unwrap();
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT * FROM (VALUES \
                 ({ref_idx}::BIGINT, 1::BIGINT), ({ref_idx}::BIGINT, 2::BIGINT)) \
                 t(reference_idx, feature_idx)) \
             TO '{src_str}' (FORMAT PARQUET)"
        ))
        .unwrap();
    let mut files = std::collections::HashMap::new();
    files.insert(
        "reference_membership.parquet".to_string(),
        "reference_membership".to_string(),
    );
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files,
        work_ticket_idx: ticket,
    };
    (staging, payload)
}

#[cfg(feature = "integration")]
fn membership_rows(connstr: &str, data_path: &str, ref_idx: i64) -> i64 {
    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, connstr, data_path).unwrap();
    reader
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership \
                 WHERE reference_idx = {ref_idx}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[cfg(feature = "integration")]
fn prepare_membership_table(connstr: &str, data_path: &str, ref_idx: i64) {
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, connstr, data_path).unwrap();
    ducklake::ensure_reference_tables(&conn).unwrap();
    ducklake::ensure_registered_file_table(&conn).unwrap();
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx};"
    ))
    .unwrap();
}

/// A registration replayed after it completed — the caller lost the reply, or
/// died before recording it — returns the files the first call registered and
/// registers nothing again. `reference_membership` is not replace-keyed, so a
/// second registration of its file would double its rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replayed_after_it_completed_registers_nothing_again() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 971_000;
    let ticket: i64 = 971_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (_staging, payload) = seed_membership_registration(ref_idx, ticket);

    let first = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("first register_files failed");
    let replay = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("replayed register_files failed");

    assert_eq!(replay.registered, first.registered);
    assert!(replay.replaced.is_empty());
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
}

/// A replay that finds the files moved but not registered fails closed: the
/// earlier call may still be registering them, and a second
/// `ducklake_add_data_files` of a path adds its rows again
/// (`ducklake_add_data_files_accepts_a_path_it_already_holds`).
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replayed_before_the_earlier_call_committed_fails_closed() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 972_000;
    let ticket: i64 = 972_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (staging, payload) = seed_membership_registration(ref_idx, ticket);

    // The move half of a registration, as `register_files` places the file.
    let scope = staging_scope(&payload.staging_dir, std::path::Path::new("/"));
    let dest_dir = std::path::Path::new(&data_path).join("reference_membership");
    std::fs::create_dir_all(&dest_dir).unwrap();
    let dest = dest_dir.join(lake_dest_filename(
        ticket,
        &scope,
        "reference_membership.parquet",
    ));
    move_file(&staging.path().join("reference_membership.parquet"), &dest).unwrap();

    let err = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect_err("a replay of an uncommitted registration is refused");

    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 0);
}

/// A replay that lands after the earlier registration's rows were deleted
/// returns that registration and registers nothing, with some rows left or none.
/// With none left DuckLake has dropped the file from its table, so only the
/// registration ledger says the earlier call committed.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replayed_after_its_rows_were_deleted_registers_nothing() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    for (ref_idx, filter, rows_left) in [
        (973_000_i64, "", 0_i64),
        (974_000_i64, " AND feature_idx = 1", 1_i64),
    ] {
        let ticket: i64 = ref_idx * 1000 + std::process::id() as i64;
        prepare_membership_table(&connstr, &data_path, ref_idx);
        let (_staging, payload) = seed_membership_registration(ref_idx, ticket);
        let first = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect("first register_files failed");
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx}{filter};"
        ))
        .unwrap();

        let replay = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect("replayed register_files failed");

        assert_eq!(replay.registered, first.registered);
        assert!(replay.replaced.is_empty());
        assert_eq!(membership_rows(&connstr, &data_path, ref_idx), rows_left);
    }
}

/// The `(data_file, lake_table)` rows the registration ledger holds for `ticket`.
#[cfg(feature = "integration")]
fn ledger_rows(connstr: &str, data_path: &str, ticket: i64) -> Vec<(String, String)> {
    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, connstr, data_path).unwrap();
    let mut stmt = reader
        .prepare(
            "SELECT data_file, lake_table FROM qiita_lake.registered_file \
             WHERE work_ticket_idx = ? ORDER BY data_file",
        )
        .unwrap();
    stmt.query_map([ticket], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// A replay that lands after lake GC removed the earlier registration's emptied
/// file returns that registration and registers nothing, with its staging file
/// gone or, where removing it failed, still there. Nothing is left at the
/// destination or in the catalog to show the earlier call committed. The test
/// removes the file itself, as `scripts/lake-gc.sh --reclaim` does once a DELETE
/// has emptied it and the snapshots holding it expire; running that GC here
/// would remove files under the other tests sharing the catalog.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replayed_after_lake_gc_removed_its_files_registers_nothing() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    for (ref_idx, staging_kept) in [(985_000_i64, false), (986_000_i64, true)] {
        let ticket: i64 = ref_idx * 1000 + std::process::id() as i64;
        prepare_membership_table(&connstr, &data_path, ref_idx);
        let (staging, payload) = seed_membership_registration(ref_idx, ticket);
        let staged = staging.path().join("reference_membership.parquet");
        let staged_bytes = std::fs::read(&staged).unwrap();
        let first = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect("first register_files failed");
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx};"
        ))
        .unwrap();
        let lake_file = std::path::Path::new(&first.registered[0]);
        std::fs::remove_file(lake_file).unwrap();
        if staging_kept {
            std::fs::write(&staged, &staged_bytes).unwrap();
        }

        let replay = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect("replayed register_files failed");

        assert_eq!(replay.registered, first.registered);
        assert!(replay.replaced.is_empty());
        assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 0);
        assert!(!lake_file.exists(), "the replay moved a file into the lake");
        assert_eq!(staged.exists(), staging_kept);
    }
}

/// A replay of a registration made before the ledger existed is recognized from
/// the catalog while its files are registered there. Deleting the registration's
/// ledger rows stands in for one made before it existed.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replayed_after_a_registration_the_ledger_never_recorded_registers_nothing() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 987_000;
    let ticket: i64 = 987_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (_staging, payload) = seed_membership_registration(ref_idx, ticket);
    let first = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("first register_files failed");
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    conn.execute(
        "DELETE FROM qiita_lake.registered_file WHERE work_ticket_idx = ?",
        [ticket],
    )
    .unwrap();

    let replay = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("replayed register_files failed");

    assert_eq!(replay.registered, first.registered);
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
    assert!(
        ledger_rows(&connstr, &data_path, ticket).is_empty(),
        "a replay wrote to the ledger"
    );
}

/// A ledger recording a payload's files other than each once fails the call
/// closed and leaves the files as they are (`Ledgered::Inconsistent` says why).
/// Here one of two files is missing, and then one is missing and the other
/// recorded twice, which a count of rows alone would read as complete.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_with_its_payload_partly_in_the_ledger_fails_closed() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    for (ref_idx, duplicated) in [(988_000_i64, false), (989_000_i64, true)] {
        let ticket: i64 = ref_idx * 1000 + std::process::id() as i64;
        prepare_membership_table(&connstr, &data_path, ref_idx);
        let (staging, mut payload) = seed_membership_registration(ref_idx, ticket);
        std::fs::copy(
            staging.path().join("reference_membership.parquet"),
            staging.path().join("second.parquet"),
        )
        .unwrap();
        payload.files.insert(
            "second.parquet".to_string(),
            "reference_membership".to_string(),
        );
        let first = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect("first register_files failed");
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        conn.execute(
            "DELETE FROM qiita_lake.registered_file WHERE data_file = ?",
            [&first.registered[0]],
        )
        .unwrap();
        if duplicated {
            conn.execute(
                "INSERT INTO qiita_lake.registered_file \
                 SELECT * FROM qiita_lake.registered_file WHERE data_file = ?",
                [&first.registered[1]],
            )
            .unwrap();
        }

        let err = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .expect_err("a replay with its payload partly in the ledger succeeded");

        assert_eq!(err.code(), tonic::Code::Internal, "{}", err.message());
        let rows = if duplicated { 2 } else { 1 };
        assert!(
            err.message().contains("records 1 of the 2 files"),
            "{}",
            err.message()
        );
        assert!(
            err.message().contains(&format!("in {rows} row(s)")),
            "{}",
            err.message()
        );
        for file in &first.registered {
            assert!(std::path::Path::new(file).exists(), "{file} was moved");
        }
        assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 4);
    }
}

/// Why `landed` can read the ledger after a failed COMMIT: the failure has ended
/// the transaction, so the attempt's own ledger row is gone rather than visible
/// to it, and the connection can BEGIN again. Two writers update the one row of a
/// table of this test's own and each record a row; the second to commit loses.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_failed_commit_ends_the_transaction() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let setup = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&setup, &connstr, &data_path).unwrap();
    setup
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS qiita_lake.failed_commit_test_row (epoch BIGINT);
             INSERT INTO qiita_lake.failed_commit_test_row
             SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM qiita_lake.failed_commit_test_row);",
        )
        .unwrap();
    ducklake::ensure_registered_file_table(&setup).unwrap();
    let loser_file = format!("failed-commit-{}", std::process::id());
    let record = |conn: &Connection, file: &str| {
        conn.execute_batch("BEGIN TRANSACTION").unwrap();
        conn.execute_batch("UPDATE qiita_lake.failed_commit_test_row SET epoch = epoch + 1")
            .unwrap();
        conn.execute(
            "INSERT INTO qiita_lake.registered_file VALUES (?, 'read', 0, now())",
            [file],
        )
        .unwrap();
    };
    let recorded = |conn: &Connection| -> i64 {
        conn.query_row(
            "SELECT count(*) FROM qiita_lake.registered_file WHERE data_file = ?",
            [&loser_file],
            |r| r.get(0),
        )
        .unwrap()
    };
    let loser = attached_conn(&connstr, &data_path);
    let winner = attached_conn(&connstr, &data_path);
    record(&loser, &loser_file);
    record(&winner, &format!("{loser_file}-winner"));
    assert_eq!(recorded(&loser), 1, "the open transaction sees its own row");
    winner.execute_batch("COMMIT").unwrap();

    loser
        .execute_batch("COMMIT")
        .expect_err("both writers of the row committed");

    assert_eq!(
        recorded(&loser),
        0,
        "the failed attempt's row is still visible"
    );
    loser.execute_batch("BEGIN TRANSACTION; ROLLBACK").unwrap();
    assert_eq!(recorded(&setup), 0);
    let _ = setup.execute(
        "DELETE FROM qiita_lake.registered_file WHERE data_file LIKE ?",
        [format!("{loser_file}%")],
    );
}

/// A registration that fails after its moves — here `ducklake_add_data_files`
/// refuses a file whose columns do not match the table — returns the files to
/// staging, so a call with the same payload starts over instead of failing
/// closed on files left at their lake paths unregistered.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_that_fails_after_its_moves_returns_the_files_to_staging() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 980_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (staging, payload) = seed_membership_registration(ref_idx, ref_idx);
    let good = staging.path().join("reference_membership.parquet");
    let good_bytes = std::fs::read(&good).unwrap();
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT 'not a number' AS reference_idx) TO '{}' (FORMAT PARQUET)",
            good.to_str().unwrap()
        ))
        .unwrap();

    let err = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect_err("a file that does not match its table registered");

    assert!(
        err.message().contains("moved back to staging"),
        "{}",
        err.message()
    );
    assert!(good.exists(), "the staged file was not returned");
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 0);
    assert!(
        ledger_rows(&connstr, &data_path, ref_idx).is_empty(),
        "a failed registration is in the ledger"
    );

    // The same payload, with the file fixed in staging, registers.
    std::fs::write(&good, good_bytes).unwrap();
    register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("the retried registration failed");
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
    assert_eq!(ledger_rows(&connstr, &data_path, ref_idx).len(), 1);
}

/// A destination already there when the call starts is read as an earlier call's
/// move, so the call fails closed before moving anything, and leaves that file
/// as it was. (A destination that appears between that check and the move is
/// refused by `move_file`, and `register_files` leaves it out of the move back.)
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_fails_closed_on_a_destination_there_before_it_moves() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 982_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (staging, mut payload) = seed_membership_registration(ref_idx, ref_idx);
    std::fs::copy(
        staging.path().join("reference_membership.parquet"),
        staging.path().join("second.parquet"),
    )
    .unwrap();
    payload.files.insert(
        "second.parquet".to_string(),
        "reference_membership".to_string(),
    );
    let scope = staging_scope(&payload.staging_dir, std::path::Path::new("/"));
    let taken = std::path::Path::new(&data_path)
        .join("reference_membership")
        .join(lake_dest_filename(ref_idx, &scope, "second.parquet"));
    std::fs::create_dir_all(taken.parent().unwrap()).unwrap();
    std::fs::write(&taken, b"not ours").unwrap();

    let err = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect_err("a registration whose destination was taken succeeded");

    assert_eq!(
        err.code(),
        tonic::Code::FailedPrecondition,
        "{}",
        err.message()
    );
    assert_eq!(std::fs::read(&taken).unwrap(), b"not ours");
    assert!(staging.path().join("reference_membership.parquet").exists());
    assert!(staging.path().join("second.parquet").exists());
    std::fs::remove_file(&taken).unwrap();
}

/// Why `transact_with_retry` reads the catalog before re-running: a DuckLake
/// COMMIT whose answer from the catalog is lost reports an error, and the rows
/// it added are there.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_commit_error_after_the_catalog_committed() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 983_000;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (staging, _payload) = seed_membership_registration(ref_idx, ref_idx);
    // In the lake's data path, where it outlives the test as a registered file must.
    let lake_file = std::path::Path::new(&data_path)
        .join("reference_membership")
        .join(format!("commit-answer-lost-{}.parquet", std::process::id()));
    std::fs::create_dir_all(lake_file.parent().unwrap()).unwrap();
    move_file(
        &staging.path().join("reference_membership.parquet"),
        &lake_file,
    )
    .unwrap();
    let (proxied, cut) = catalog_that_loses_a_commit_answer(&connstr);
    let conn = attached_conn(&proxied, &data_path);

    conn.execute_batch("BEGIN TRANSACTION").unwrap();
    conn.execute(
        "CALL ducklake_add_data_files('qiita_lake', 'reference_membership', ?)",
        [lake_file.to_str().unwrap()],
    )
    .unwrap();
    conn.execute_batch("COMMIT")
        .expect_err("a COMMIT whose answer was lost succeeded");

    assert!(cut.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
}

/// A registration whose COMMIT answer is lost succeeds and registers its file
/// once, rather than adding it again on a re-run.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_whose_commit_answer_is_lost_registers_once() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 984_000;
    let ticket: i64 = 984_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (_staging, payload) = seed_membership_registration(ref_idx, ticket);
    let (proxied, cut) = catalog_that_loses_a_commit_answer(&connstr);

    let registration = register_files_with(
        &attached_writer(&proxied, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("a registration whose COMMIT answer was lost failed");

    assert!(cut.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(registration.registered.len(), 1);
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
}

/// A registration whose transaction failed is answered as committed when the
/// ledger records every one of its files, and its files stay at their lake paths.
/// It stands in for a COMMIT that reported an error, landed, and whose landing
/// `landed` could not read: the registration here is a real one, and the failure
/// is made up.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_failed_registration_the_ledger_records_whole_is_answered_as_committed() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 990_000;
    let ticket: i64 = 990_000_000 + std::process::id() as i64;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (staging, payload) = seed_membership_registration(ref_idx, ticket);
    let writer = attached_writer(&connstr, &data_path);
    let committed = register_files_with(&writer, &data_path, std::path::Path::new("/"), &payload)
        .expect("register_files failed");
    let placed: Vec<PlacedFile> = committed
        .registered
        .iter()
        .map(|dest| PlacedFile {
            table: "reference_membership".to_string(),
            src: staging.path().join("reference_membership.parquet"),
            dest: std::path::PathBuf::from(dest),
            dest_str: dest.clone(),
        })
        .collect();

    let settled = settle_failed_registration(
        &writer,
        &placed,
        ticket,
        BTreeMap::from([("read", 2)]),
        Status::internal("whether the commit landed could not be read"),
    )
    .expect("a registration the ledger records whole was answered with an error");

    assert_eq!(settled.registered, committed.registered);
    assert_eq!(settled.replaced, BTreeMap::from([("read", 2)]));
    for file in &committed.registered {
        assert!(std::path::Path::new(file).exists(), "{file} was moved");
    }
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
}

/// The reason a replay must be recognized before registering: in the DuckLake
/// we ship, adding a path the table already holds succeeds and counts its rows
/// twice.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_add_data_files_accepts_a_path_it_already_holds() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    // Unique per run: rows a prior local run added twice outlive the DELETE in
    // `prepare_membership_table`, so a fixed reference_idx would not start at 0.
    let ref_idx: i64 = 975_000_000 + std::process::id() as i64;
    let ticket: i64 = ref_idx;
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (_staging, payload) = seed_membership_registration(ref_idx, ticket);
    let first = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("register_files failed");
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();

    conn.execute(
        "CALL ducklake_add_data_files('qiita_lake', ?, ?)",
        duckdb::params!["reference_membership", first.registered[0]],
    )
    .expect("a second add of the same path is accepted");

    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 4);
}

/// One `reference_idx`'s rows registered once, then a second registration of
/// the same rows from a new staging dir, for the overlapping-delete tests: the
/// shape of `delete-alignment-sample` followed by `register-files`.
#[cfg(feature = "integration")]
fn delete_then_reregister(
    connstr: &str,
    data_path: &str,
    ref_idx: i64,
    between: impl FnOnce(),
) -> Vec<tempfile::TempDir> {
    prepare_membership_table(connstr, data_path, ref_idx);
    let (first_dir, first) = seed_membership_registration(ref_idx, ref_idx * 10);
    register_files_with(
        &attached_writer(connstr, data_path),
        data_path,
        std::path::Path::new("/"),
        &first,
    )
    .unwrap();
    between();
    let rerun = attached_conn(connstr, data_path);
    rerun
        .execute(
            "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = ?",
            [ref_idx],
        )
        .unwrap();
    let (second_dir, second) = seed_membership_registration(ref_idx, ref_idx * 10 + 1);
    register_files_with(
        &attached_writer(connstr, data_path),
        data_path,
        std::path::Path::new("/"),
        &second,
    )
    .unwrap();
    assert_eq!(membership_rows(connstr, data_path, ref_idx), 2);
    vec![first_dir, second_dir]
}

/// A delete the caller abandoned, whose DELETE ran before the rerun's delete and
/// registration and whose COMMIT comes after them, fails to commit, and the
/// rerun's rows stay.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_abandoned_delete_that_read_first_fails_to_commit() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 976_000_000 + std::process::id() as i64;
    let abandoned = attached_conn(&connstr, &data_path);
    let _dirs = delete_then_reregister(&connstr, &data_path, ref_idx, || {
        abandoned.execute_batch("BEGIN TRANSACTION").unwrap();
        let n = abandoned
            .execute(
                "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = ?",
                [ref_idx],
            )
            .unwrap();
        assert_eq!(n, 2);
    });

    let err = abandoned
        .execute_batch("COMMIT")
        .expect_err("the abandoned delete committed over the rerun");
    assert!(err.to_string().contains("Transaction conflict"), "{err}");
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 2);
}

/// A DuckLake transaction reads the snapshot current at its first statement, not
/// at its BEGIN: a delete whose DELETE runs after the rerun's registration
/// commits, and deletes the rerun's rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_transaction_reads_the_snapshot_of_its_first_statement() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 977_000_000 + std::process::id() as i64;
    let late = attached_conn(&connstr, &data_path);
    let _dirs = delete_then_reregister(&connstr, &data_path, ref_idx, || {
        late.execute_batch("BEGIN TRANSACTION").unwrap();
    });

    let n = late
        .execute(
            "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = ?",
            [ref_idx],
        )
        .unwrap();
    late.execute_batch("COMMIT").unwrap();

    assert_eq!(n, 2);
    assert_eq!(membership_rows(&connstr, &data_path, ref_idx), 0);
}

/// What a read of the ledger after a failed COMMIT rests on (`landed`,
/// `settle_failed_registration`): after a COMMIT that fails, the connection is
/// out of its transaction, and a read on it sees the catalog as it now is —
/// here, a registration another connection committed meanwhile.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn ducklake_read_after_a_failed_commit_sees_the_current_catalog() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let ref_idx: i64 = 981_000_000 + std::process::id() as i64;
    let delete = "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = ?";
    prepare_membership_table(&connstr, &data_path, ref_idx);
    let (_first_dir, first) = seed_membership_registration(ref_idx, ref_idx * 10);
    register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &first,
    )
    .unwrap();

    let failed = attached_conn(&connstr, &data_path);
    failed.execute_batch("BEGIN TRANSACTION").unwrap();
    failed.execute(delete, [ref_idx]).unwrap();
    attached_conn(&connstr, &data_path)
        .execute(delete, [ref_idx])
        .unwrap();
    let (_second_dir, second) = seed_membership_registration(ref_idx, ref_idx * 10 + 1);
    let committed = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &second,
    )
    .unwrap();
    failed
        .execute_batch("COMMIT")
        .expect_err("the conflicting delete committed");

    assert!(failed.is_autocommit());
    let listed: Vec<String> = failed
        .prepare("SELECT data_file FROM ducklake_list_files('qiita_lake', 'reference_membership')")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        listed.contains(&committed.registered[0]),
        "the read after the failed commit missed the committed registration"
    );
}

// --- replace-by-key against a real DuckLake catalog ---

/// Seed one assembly run's staging dir in the shapes `ensure_assembly_tables`
/// declares: `assembled_sequence.parquet`, plus an
/// `assembled_sequence_chunks/` dir holding ONE PART PER CONTIG — the
/// multi-file form `write_feature_sequence_chunks` emits, so the registration
/// under test takes the grouped replace-by-key path rather than a
/// single-file shortcut.
///
/// `contigs` is `(feature_idx, uuid, [chunk_data...])` — chunk_index is the
/// position, and `sequence_length_bp` is the summed chunk length, so a
/// reassembly check against it is meaningful rather than tautological.
#[cfg(feature = "integration")]
fn seed_assembly_staging(contigs: &[(i64, &str, &[&str])]) -> tempfile::TempDir {
    let staging = tempfile::tempdir().unwrap();
    let chunks_dir = staging.path().join("assembled_sequence_chunks");
    std::fs::create_dir_all(&chunks_dir).unwrap();
    let writer = Connection::open_in_memory().unwrap();

    let sequence_rows: Vec<String> = contigs
        .iter()
        .map(|(feature_idx, uuid, chunks)| {
            let length: usize = chunks.iter().map(|c| c.len()).sum();
            format!("({feature_idx}::BIGINT, '{uuid}'::UUID, {length}::BIGINT)")
        })
        .collect();
    let sequences = staging.path().join("assembled_sequence.parquet");
    writer
        .execute_batch(&format!(
            "COPY (SELECT * FROM (VALUES {}) \
                 t(feature_idx, sequence_hash, sequence_length_bp)) \
             TO '{}' (FORMAT PARQUET)",
            sequence_rows.join(", "),
            sequences.to_str().unwrap()
        ))
        .unwrap();

    for (part_index, (feature_idx, _uuid, chunks)) in contigs.iter().enumerate() {
        let rows: Vec<(i64, i32, &str)> = chunks
            .iter()
            .enumerate()
            .map(|(i, data)| (*feature_idx, i as i32, *data))
            .collect();
        seed_chunk_parquet(
            &writer,
            &chunks_dir.join(format!("part_{part_index:05}.parquet")),
            &rows,
        );
    }

    staging
}

#[cfg(feature = "integration")]
fn assembly_register_payload(
    staging: &tempfile::TempDir,
    n_parts: usize,
    ticket: i64,
) -> auth::ActionPayload {
    let mut files = std::collections::HashMap::new();
    files.insert(
        "assembled_sequence.parquet".to_string(),
        "assembled_sequence".to_string(),
    );
    for part_index in 0..n_parts {
        files.insert(
            format!("assembled_sequence_chunks/part_{part_index:05}.parquet"),
            "assembled_sequence_chunks".to_string(),
        );
    }
    auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files,
        work_ticket_idx: ticket,
    }
}

/// One row per feature, whatever the lake already held: a contig two
/// assembly runs both produce collapses to ONE `feature_idx` (shared
/// canonical hash), and each run writes that feature's sequence + chunks in
/// full. Without replace-by-key the second load leaves two copies and
/// `string_agg(chunk_data, '' ORDER BY chunk_index)` returns the contig
/// concatenated with itself while `sequence_length_bp` still describes one.
///
/// Asserts the run-A-only feature survives run B untouched — the replace is
/// scoped to the keys the incoming file carries, not to "this run's rows".
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replaces_shared_contigs_across_assembly_runs() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let a_only: i64 = 971_010;
    let shared: i64 = 971_011;
    let b_only: i64 = 971_012;
    let ticket_a: i64 = 971_000_000 + std::process::id() as i64;
    let ticket_b: i64 = ticket_a + 1;

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.assembled_sequence \
               WHERE feature_idx IN ({a_only}, {shared}, {b_only});
             DELETE FROM qiita_lake.assembled_sequence_chunks \
               WHERE feature_idx IN ({a_only}, {shared}, {b_only});"
        ))
        .unwrap();
    }

    // Run A: its own contig plus the one run B will also assemble.
    let staging_a = seed_assembly_staging(&[
        (
            a_only,
            "00000000-0000-0000-0000-000000971010",
            &["ACGTACGT"],
        ),
        (
            shared,
            "00000000-0000-0000-0000-000000971011",
            &["ACGTACGT", "ACGT"],
        ),
    ]);
    let outcome_a = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &assembly_register_payload(&staging_a, 2, ticket_a),
    )
    .expect("run A register_files failed");
    assert!(
        outcome_a.replaced.is_empty(),
        "a fresh feature set replaces nothing, got {:?}",
        outcome_a.replaced
    );

    // Run B: the SAME contig (same feature_idx, same bytes) plus its own.
    let staging_b = seed_assembly_staging(&[
        (
            shared,
            "00000000-0000-0000-0000-000000971011",
            &["ACGTACGT", "ACGT"],
        ),
        (b_only, "00000000-0000-0000-0000-000000971012", &["ACGT"]),
    ]);
    let outcome_b = register_files_with(
        &attached_writer(&connstr, &data_path),
        &data_path,
        std::path::Path::new("/"),
        &assembly_register_payload(&staging_b, 2, ticket_b),
    )
    .expect("run B register_files failed");
    assert_eq!(
        outcome_b.replaced.get("assembled_sequence").copied(),
        Some(1),
        "run A's copy of the shared contig's sequence row is superseded"
    );
    assert_eq!(
        outcome_b.replaced.get("assembled_sequence_chunks").copied(),
        Some(2),
        "and both of its chunk rows"
    );

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    for (feature_idx, expected_length) in [(a_only, 8_i64), (shared, 12), (b_only, 4)] {
        let rows: i64 = reader
            .query_row(
                &format!(
                    "SELECT count(*) FROM qiita_lake.assembled_sequence \
                     WHERE feature_idx = {feature_idx}"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(rows, 1, "exactly one sequence row for {feature_idx}");

        // The acceptance check: the reassembled bytes are as long as the row
        // that describes them.
        let (declared, reassembled): (i64, i64) = reader
            .query_row(
                &format!(
                    "SELECT s.sequence_length_bp, \
                            length(string_agg(c.chunk_data, '' ORDER BY c.chunk_index)) \
                     FROM qiita_lake.assembled_sequence s \
                     JOIN qiita_lake.assembled_sequence_chunks c USING (feature_idx) \
                     WHERE s.feature_idx = {feature_idx} \
                     GROUP BY s.sequence_length_bp"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(declared, expected_length, "declared length {feature_idx}");
        assert_eq!(
            reassembled, declared,
            "reassembled bytes for {feature_idx} must match sequence_length_bp"
        );
    }

    // Tombstone the catalog rows only — the physical lake files stay
    // registered until compaction (see the sibling register test).
    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.assembled_sequence \
           WHERE feature_idx IN ({a_only}, {shared}, {b_only});
         DELETE FROM qiita_lake.assembled_sequence_chunks \
           WHERE feature_idx IN ({a_only}, {shared}, {b_only});"
    ));
}

/// Registering the same contigs again converges instead of accumulating —
/// the DoAction's own idempotency, under a fresh work ticket each time (so
/// the lake gets a distinct file carrying the same keys, which is what makes
/// it a real second registration rather than a no-op).
///
/// This is the primitive's property, not a workflow scenario: within one
/// ticket the runner fast-forwards a COMPLETED `register-files` on resume
/// rather than re-running it. Across tickets it is reachable — a fresh
/// submission over a COMPLETED prep_sample is admitted (`REPLACE_KEY_TABLES`
/// carries the submit path) — as is one contig produced by two DIFFERENT
/// runs, the sibling test above.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_re_registering_the_same_contigs_does_not_accumulate() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let feature: i64 = 971_020;
    let base_ticket: i64 = 971_100_000 + std::process::id() as i64;

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.assembled_sequence WHERE feature_idx = {feature};
             DELETE FROM qiita_lake.assembled_sequence_chunks WHERE feature_idx = {feature};"
        ))
        .unwrap();
    }

    let contigs: &[(i64, &str, &[&str])] = &[(
        feature,
        "00000000-0000-0000-0000-000000971020",
        &["ACGTACGT", "TTTT"],
    )];
    for attempt in 0..3 {
        let staging = seed_assembly_staging(contigs);
        register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &assembly_register_payload(&staging, 1, base_ticket + attempt),
        )
        .unwrap_or_else(|e| panic!("attempt {attempt} register_files failed: {e}"));
    }

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let sequence_rows: i64 = reader
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.assembled_sequence \
                 WHERE feature_idx = {feature}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(sequence_rows, 1, "three loads, one sequence row");
    let chunk_rows: i64 = reader
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.assembled_sequence_chunks \
                 WHERE feature_idx = {feature}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(chunk_rows, 2, "one chunk row per chunk_index, not six");
    let reassembled: i64 = reader
        .query_row(
            &format!(
                "SELECT length(string_agg(chunk_data, '' ORDER BY chunk_index)) \
                 FROM qiita_lake.assembled_sequence_chunks WHERE feature_idx = {feature}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(reassembled, 12, "the contig, not the contig three times");

    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.assembled_sequence WHERE feature_idx = {feature};
         DELETE FROM qiita_lake.assembled_sequence_chunks WHERE feature_idx = {feature};"
    ));
}

/// Register one staging Parquet per `(table, SELECT list)` the caller
/// supplies, as ONE registration under a caller-chosen ticket. Returns the
/// `Registration` so a test can read the replaced-row counts.
#[cfg(feature = "integration")]
fn register_parquets(
    connstr: &str,
    data_path: &str,
    tables: &[(&str, &str)],
    ticket: i64,
) -> Registration {
    let staging = tempfile::tempdir().unwrap();
    let writer = Connection::open_in_memory().unwrap();
    let mut files = std::collections::HashMap::new();
    for (table, values_sql) in tables {
        let src = staging.path().join(format!("{table}.parquet"));
        writer
            .execute_batch(&format!(
                "COPY ({values_sql}) TO '{}' (FORMAT PARQUET)",
                src.to_str().unwrap()
            ))
            .unwrap();
        files.insert(format!("{table}.parquet"), (*table).to_string());
    }

    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files,
        work_ticket_idx: ticket,
    };
    register_files_with(
        &attached_writer(connstr, data_path),
        data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .unwrap_or_else(|e| {
        let names: Vec<&str> = tables.iter().map(|(table, _)| *table).collect();
        panic!("register_files_with({names:?}) failed: {e}")
    })
}

#[cfg(feature = "integration")]
fn register_one_parquet(
    connstr: &str,
    data_path: &str,
    table: &str,
    values_sql: &str,
    ticket: i64,
) -> Registration {
    register_parquets(connstr, data_path, &[(table, values_sql)], ticket)
}

#[cfg(feature = "integration")]
fn lake_count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// One ticket registering the same reads twice, from two staging dirs, leaves
/// one copy in `read`: the second load replaces the first.
///
/// `register_one_parquet` stages into a fresh tempdir on every call, which is
/// what a ticket's re-run hands `register_files`: a different staging dir under
/// the same ticket.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_re_registering_a_tickets_reads_leaves_one_copy() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 972_556;
    let ticket: i64 = 972_100_000 + std::process::id() as i64;
    let clear = format!("DELETE FROM qiita_lake.read WHERE prep_sample_idx = {prep_sample}");
    let count =
        format!("SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = {prep_sample}");
    let live_files = format!(
        "SELECT count(DISTINCT filename) FROM qiita_lake.read WHERE prep_sample_idx = {prep_sample}"
    );

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&clear).unwrap();
    }

    let reads = read_rows_sql(prep_sample, 1000, 5);
    for load in 0..2 {
        let registration = register_one_parquet(&connstr, &data_path, "read", &reads, ticket);
        let reader = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
        assert_eq!(lake_count(&reader, &count), 5, "rows after load {load}");
        assert_eq!(
            lake_count(&reader, &live_files),
            1,
            "files holding the prep_sample after load {load}"
        );
        assert_eq!(
            registration.registered.len(),
            1,
            "load {load} registers its file"
        );
        assert_eq!(
            registration.replaced.get("read").copied(),
            if load == 0 { None } else { Some(5) },
            "rows load {load} replaced"
        );
    }

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let _ = reader.execute_batch(&clear);
}

/// `n` single-end reads for `prep_sample`, with contiguous `sequence_idx`
/// starting at `first`, in the `read` table's column order.
fn read_rows_sql(prep_sample: i64, first: i64, n: i64) -> String {
    format!(
        "SELECT {prep_sample}::BIGINT AS prep_sample_idx, i::BIGINT AS sequence_idx, \
         'read' || i AS read_id, 'ACGT' AS sequence1, [30, 30, 30, 30]::UTINYINT[] AS qual1, \
         NULL::VARCHAR AS sequence2, NULL::UTINYINT[] AS qual2 \
         FROM range({first}, {first} + {n}) t(i)"
    )
}

/// Stage each `(name, SELECT)` as `read/<name>.parquet`, the per-prep_sample layout
/// `ingest_reads` produces. Returns the staging dir and a payload's `files`.
fn stage_read_files(
    parts: &[(&str, String)],
) -> (tempfile::TempDir, std::collections::HashMap<String, String>) {
    let staging = tempfile::tempdir().unwrap();
    std::fs::create_dir(staging.path().join("read")).unwrap();
    let writer = Connection::open_in_memory().unwrap();
    let mut files = std::collections::HashMap::new();
    for (name, values_sql) in parts {
        let rel = format!("read/{name}.parquet");
        writer
            .execute_batch(&format!(
                "COPY ({values_sql}) TO '{}' (FORMAT PARQUET)",
                staging.path().join(&rel).to_str().unwrap()
            ))
            .unwrap();
        files.insert(rel, "read".to_string());
    }
    (staging, files)
}

#[test]
fn staged_read_prep_samples_collects_every_staged_read_prep_sample() {
    let spanning = format!(
        "{} UNION ALL {}",
        read_rows_sql(33, 300, 2),
        read_rows_sql(44, 400, 2)
    );
    let (staging, mut files) = stage_read_files(&[
        ("a", read_rows_sql(11, 100, 3)),
        ("b", read_rows_sql(22, 200, 2)),
        ("spanning", spanning),
        ("empty", read_rows_sql(55, 500, 0)),
    ]);
    // Other tables in the same registration are not read.
    files.insert("read_mask.parquet".to_string(), "read_mask".to_string());
    let conn = Connection::open_in_memory().unwrap();
    let prep_samples = staged_read_prep_samples(&conn, staging.path(), &files).unwrap();
    assert_eq!(
        prep_samples,
        std::collections::BTreeSet::from([11, 22, 33, 44])
    );
}

#[test]
fn staged_read_prep_samples_refuses_a_null_prep_sample_idx() {
    let null_row = read_rows_sql(0, 1, 1).replacen(
        "0::BIGINT AS prep_sample_idx",
        "NULL::BIGINT AS prep_sample_idx",
        1,
    );
    assert!(
        null_row.contains("NULL::BIGINT AS prep_sample_idx"),
        "{null_row}"
    );
    let (staging, files) = stage_read_files(&[("null", null_row)]);
    let conn = Connection::open_in_memory().unwrap();
    let err = staged_read_prep_samples(&conn, staging.path(), &files)
        .expect_err("a NULL prep_sample_idx is refused");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    assert!(err.message().contains("read/null.parquet"), "{err}");
}

/// Register `stage_read_files`' output as ONE call.
#[cfg(feature = "integration")]
fn register_read_files(
    connstr: &str,
    data_path: &str,
    parts: &[(&str, String)],
    ticket: i64,
) -> Result<Registration, Status> {
    let (staging, files) = stage_read_files(parts);
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files,
        work_ticket_idx: ticket,
    };
    register_files_with(
        &attached_writer(connstr, data_path),
        data_path,
        std::path::Path::new("/"),
        &payload,
    )
}

/// A registration carrying one prep_sample this ticket registered before and one
/// new prep_sample replaces the first and adds the second.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_decides_per_read_prep_sample() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let held: i64 = 972_557;
    let new: i64 = 972_558;
    let ticket: i64 = 972_200_000 + std::process::id() as i64;
    let clear = format!("DELETE FROM qiita_lake.read WHERE prep_sample_idx IN ({held}, {new})");
    let count = |prep_sample: i64| {
        format!("SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = {prep_sample}")
    };

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&clear).unwrap();
    }

    register_read_files(
        &connstr,
        &data_path,
        &[("held", read_rows_sql(held, 2000, 3))],
        ticket,
    )
    .unwrap();
    let registration = register_read_files(
        &connstr,
        &data_path,
        &[
            ("held", read_rows_sql(held, 2000, 3)),
            ("new", read_rows_sql(new, 3000, 4)),
        ],
        ticket,
    )
    .unwrap();

    assert_eq!(
        registration.registered.len(),
        2,
        "both files are registered"
    );
    assert_eq!(
        registration.replaced.get("read"),
        Some(&3),
        "the held prep_sample's rows are replaced"
    );
    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    assert_eq!(
        lake_count(&reader, &count(held)),
        3,
        "the held prep_sample keeps one copy"
    );
    assert_eq!(
        lake_count(&reader, &count(new)),
        4,
        "the new prep_sample is registered"
    );

    let _ = reader.execute_batch(&clear);
}

/// Reads another ticket registered are left as they are: a registration of the
/// same prep_sample by a different ticket adds its rows and replaces none.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_leaves_reads_another_ticket_registered() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let held: i64 = 972_561;
    let owner: i64 = 972_400_000 + std::process::id() as i64;
    let other = owner + 1;
    let clear = format!("DELETE FROM qiita_lake.read WHERE prep_sample_idx = {held}");
    let rows_of = |ticket: i64| {
        format!(
            "SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = {held} \
             AND filename LIKE '%{LAKE_FILE_TICKET_PREFIX}{ticket}-%'"
        )
    };

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&clear).unwrap();
    }

    register_read_files(
        &connstr,
        &data_path,
        &[("held", read_rows_sql(held, 6000, 3))],
        owner,
    )
    .unwrap();
    let registration = register_read_files(
        &connstr,
        &data_path,
        &[("held", read_rows_sql(held, 6000, 3))],
        other,
    )
    .unwrap();

    assert_eq!(
        registration.replaced.get("read"),
        None,
        "another ticket's rows are not replaced"
    );
    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    assert_eq!(
        lake_count(&reader, &rows_of(owner)),
        3,
        "the owner's rows are untouched"
    );
    assert_eq!(
        lake_count(&reader, &rows_of(other)),
        3,
        "the other ticket's rows are registered"
    );

    let _ = reader.execute_batch(&clear);
}

/// A `read` file may hold more than one prep_sample. The same ticket
/// re-registering it replaces the rows of each; re-registering one of them
/// replaces only that one's rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replaces_a_tickets_rows_from_a_file_spanning_prep_samples() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let first: i64 = 972_565;
    let second: i64 = 972_566;
    let ticket: i64 = 972_600_000 + std::process::id() as i64;
    let clear = format!("DELETE FROM qiita_lake.read WHERE prep_sample_idx IN ({first}, {second})");
    let count = |prep_sample: i64| {
        format!("SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = {prep_sample}")
    };
    let spanning = format!(
        "{} UNION ALL {}",
        read_rows_sql(first, 8000, 2),
        read_rows_sql(second, 9000, 3)
    );

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_read_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&clear).unwrap();
    }

    register_read_files(
        &connstr,
        &data_path,
        &[("spanning", spanning.clone())],
        ticket,
    )
    .unwrap();
    let registration =
        register_read_files(&connstr, &data_path, &[("spanning", spanning)], ticket).unwrap();
    assert_eq!(
        registration.replaced.get("read"),
        Some(&5),
        "both prep_samples' rows are replaced"
    );

    // Re-registering only the first leaves the second's rows in the file they share.
    let registration = register_read_files(
        &connstr,
        &data_path,
        &[("first", read_rows_sql(first, 8000, 2))],
        ticket,
    )
    .unwrap();
    assert_eq!(
        registration.replaced.get("read"),
        Some(&2),
        "only the first prep_sample's rows are replaced"
    );

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    assert_eq!(
        lake_count(&reader, &count(first)),
        2,
        "one copy of the first"
    );
    assert_eq!(
        lake_count(&reader, &count(second)),
        3,
        "the second keeps its rows"
    );

    let _ = reader.execute_batch(&clear);
}

/// A second registration of one `(prep_sample_idx, processing_idx)`
/// SUPERSEDES that run's `assembly_membership` / `bin_quality` rows, and
/// reaches no other key: neither another prep_sample's rows under the same
/// `processing_idx`, nor the same prep_sample's rows under a different one. Both
/// halves of the composite key have to be compared for that to hold.
///
/// `reference_sequences` is the control — same two-registration sequence,
/// same `register_files` entry point, replace-keyed on a single column. It
/// isolates the key as the one variable: a converging count on the
/// run-scoped tables alone would not distinguish the key from
/// `register_files` collapsing everything it registers.
///
/// What this pins is what a re-run of `long-read-assembly` over an
/// already-COMPLETED prep_sample does to the lake — `REPLACE_KEY_TABLES`
/// carries why such a re-run resolves to the same `processing_idx` and why
/// the submit path admits it.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replaces_run_scoped_tables_on_the_whole_key() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    // prep_sample A run P is the re-run under test; prep_sample B run P shares
    // its processing_idx and prep_sample A run Q shares its prep_sample_idx, so
    // each agrees on one half of the key and must survive.
    let prep_sample_a: i64 = 972_010;
    let prep_sample_b: i64 = 972_011;
    let run_p: i64 = 972_020;
    let run_q: i64 = 972_021;
    let feature_a: i64 = 972_030;
    let feature_b: i64 = 972_031;
    let control_feature: i64 = 972_040;
    let base_ticket: i64 = 972_000_000 + std::process::id() as i64;

    let scope = |prep_sample: i64, run: i64| {
        format!("prep_sample_idx = {prep_sample} AND processing_idx = {run}")
    };
    let a_p = scope(prep_sample_a, run_p);
    let b_p = scope(prep_sample_b, run_p);
    let a_q = scope(prep_sample_a, run_q);
    let control_where = format!("feature_idx = {control_feature}");

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_reference_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        for where_clause in [&a_p, &b_p, &a_q] {
            conn.execute_batch(&format!(
                "DELETE FROM qiita_lake.assembly_membership WHERE {where_clause};
                 DELETE FROM qiita_lake.bin_quality WHERE {where_clause};"
            ))
            .unwrap();
        }
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_sequences WHERE {control_where};"
        ))
        .unwrap();
    }

    // One run's rows, byte-identical across both of its registrations —
    // exactly what a re-run under the same processing_idx re-derives.
    // The full column list: `ducklake_add_data_files` refuses a Parquet missing a column
    // the target table has, just as it refuses an extra one, so these fixtures
    // carry every column `ensure_assembly_tables` adds, genome_idx included.
    let membership_values = |prep_sample: i64, run: i64| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 'LCG', 'circular_1', {feature_a}::BIGINT, \
                  'circular_1'::VARCHAR, 'yes'::VARCHAR, 30.5::DOUBLE, 1.02::DOUBLE, 9001::BIGINT), \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', {feature_b}::BIGINT, \
                  NULL::VARCHAR, NULL::VARCHAR, NULL::DOUBLE, NULL::DOUBLE, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx, \
                   raw_name, circularity, depth, mult, genome_idx)"
        )
    };
    let quality_values = |prep_sample: i64, run: i64| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', \
                  'k__Bacteria'::VARCHAR, 91.5::DOUBLE, 1.25::DOUBLE, 0.0::DOUBLE, \
                  4200000::BIGINT, 42::BIGINT, 0.87::DOUBLE, 'metabat2'::VARCHAR, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, marker_lineage, \
                   completeness, contamination, strain_heterogeneity, genome_size, \
                   n_contigs, das_tool_score, source_binner, genome_idx)"
        )
    };
    let control_values = format!(
        "SELECT * FROM (VALUES \
             ({control_feature}::BIGINT, \
              '00000000-0000-0000-0000-000000972040'::UUID, 8::BIGINT)) \
             t(feature_idx, sequence_hash, sequence_length_bp)"
    );

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let control_count =
        format!("SELECT count(*) FROM qiita_lake.reference_sequences WHERE {control_where}");
    let assert_run_rows = |where_clause: &str, membership: i64, quality: i64, label: &str| {
        assert_eq!(
            lake_count(
                &reader,
                &format!(
                    "SELECT count(*) FROM qiita_lake.assembly_membership WHERE {where_clause}"
                )
            ),
            membership,
            "assembly_membership {label}"
        );
        assert_eq!(
            lake_count(
                &reader,
                &format!("SELECT count(*) FROM qiita_lake.bin_quality WHERE {where_clause}")
            ),
            quality,
            "bin_quality {label}"
        );
    };

    assert_run_rows(&a_p, 0, 0, "before any load (A/P)");
    assert_run_rows(&b_p, 0, 0, "before any load (B/P)");
    assert_run_rows(&a_q, 0, 0, "before any load (A/Q)");
    assert_eq!(lake_count(&reader, &control_count), 0, "control empty");

    // A fresh ticket per registration: the lake gets a distinct file
    // carrying the same keys, which is what makes the second load a real
    // re-registration rather than a no-op.
    // A run's two tables are registered together, as assembly_load stages them:
    // bin_quality borrows assembly_membership's keys and is refused without it.
    let mut ticket = base_ticket;
    let mut register_run = |prep_sample: i64, run: i64| {
        ticket += 1;
        register_parquets(
            &connstr,
            &data_path,
            &[
                ("assembly_membership", &membership_values(prep_sample, run)),
                ("bin_quality", &quality_values(prep_sample, run)),
            ],
            ticket,
        )
    };

    let r1 = register_run(prep_sample_a, run_p);
    let c1 = register_one_parquet(
        &connstr,
        &data_path,
        "reference_sequences",
        &control_values,
        base_ticket + 100,
    );
    register_run(prep_sample_b, run_p);
    register_run(prep_sample_a, run_q);

    assert!(
        r1.replaced.is_empty() && c1.replaced.is_empty(),
        "a key the lake does not hold replaces nothing: run={:?} control={:?}",
        r1.replaced,
        c1.replaced,
    );
    assert_run_rows(&a_p, 2, 1, "after the first load");
    assert_run_rows(&b_p, 2, 1, "after the first load");
    assert_run_rows(&a_q, 2, 1, "after the first load");
    assert_eq!(
        lake_count(&reader, &control_count),
        1,
        "control loaded once"
    );

    let r2 = register_run(prep_sample_a, run_p);
    let c2 = register_one_parquet(
        &connstr,
        &data_path,
        "reference_sequences",
        &control_values,
        base_ticket + 101,
    );

    assert_eq!(
        r2.replaced.get("assembly_membership").copied(),
        Some(2),
        "the re-run supersedes A/P's two membership rows, and only those",
    );
    assert_eq!(
        r2.replaced.get("bin_quality").copied(),
        Some(1),
        "the re-run supersedes A/P's one bin_quality row, and only that",
    );
    assert_eq!(
        c2.replaced.get("reference_sequences").copied(),
        Some(1),
        "control: the second registration supersedes the first's row",
    );

    assert_run_rows(&a_p, 2, 1, "after the re-run (superseded, not appended)");
    assert_run_rows(&b_p, 2, 1, "after the re-run (same run, other prep_sample)");
    assert_run_rows(&a_q, 2, 1, "after the re-run (same prep_sample, other run)");
    assert_eq!(
        lake_count(&reader, &control_count),
        1,
        "control: one row per feature_idx after both registrations",
    );

    // Tombstone the catalog rows only — the physical lake files stay
    // registered until compaction (see the sibling register tests).
    for where_clause in [&a_p, &b_p, &a_q] {
        let _ = reader.execute_batch(&format!(
            "DELETE FROM qiita_lake.assembly_membership WHERE {where_clause};
             DELETE FROM qiita_lake.bin_quality WHERE {where_clause};"
        ));
    }
    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_sequences WHERE {control_where};"
    ));
}

/// A re-run that yields NO MAG still clears the previous run's `bin_quality`
/// rows, because `bin_quality`'s delete reads the keys `assembly_membership`
/// names in the same registration. `bin_quality` alone names none — CheckM
/// covers refined bins only, so `assembly_load` writes it empty-with-schema —
/// and a delete keyed on the incoming file alone removes nothing, leaving MAG
/// rows behind a membership set that was replaced out from under them.
///
/// The control is the second registration's membership rows: they are
/// superseded in the same call, which is what makes the surviving-or-not
/// `bin_quality` rows the one variable.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn an_empty_bin_quality_still_supersedes_the_runs_rows() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 974_010;
    let run: i64 = 974_020;
    let feature: i64 = 974_030;
    let base_ticket: i64 = 974_000_000 + std::process::id() as i64;
    let where_clause = format!("prep_sample_idx = {prep_sample} AND processing_idx = {run}");

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.assembly_membership WHERE {where_clause};
             DELETE FROM qiita_lake.bin_quality WHERE {where_clause};"
        ))
        .unwrap();
    }

    let membership_values = |kind: &str, bin_id: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, '{kind}', '{bin_id}', {feature}::BIGINT, \
                  NULL::VARCHAR, NULL::VARCHAR, NULL::DOUBLE, NULL::DOUBLE, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx, \
                   raw_name, circularity, depth, mult, genome_idx)"
        )
    };
    let quality_values = |suffix: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', \
                  'k__Bacteria'::VARCHAR, 91.5::DOUBLE, 1.25::DOUBLE, 0.0::DOUBLE, \
                  4200000::BIGINT, 42::BIGINT, 0.87::DOUBLE, 'metabat2'::VARCHAR, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, marker_lineage, \
                   completeness, contamination, strain_heterogeneity, genome_size, \
                   n_contigs, das_tool_score, source_binner, genome_idx){suffix}"
        )
    };

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let membership_count =
        format!("SELECT count(*) FROM qiita_lake.assembly_membership WHERE {where_clause}");
    let quality_count = format!("SELECT count(*) FROM qiita_lake.bin_quality WHERE {where_clause}");

    // The first run: one refined MAG, so both files carry a row.
    register_parquets(
        &connstr,
        &data_path,
        &[
            ("assembly_membership", &membership_values("MAG", "bin.1")),
            ("bin_quality", &quality_values("")),
        ],
        base_ticket,
    );
    assert_eq!(
        lake_count(&reader, &membership_count),
        1,
        "first run loaded"
    );
    assert_eq!(lake_count(&reader, &quality_count), 1, "first run loaded");

    // The re-run: contigs, but no refined bin. `assembly_load` writes
    // bin_quality empty-with-schema and register-files registers it anyway.
    let replaced = register_parquets(
        &connstr,
        &data_path,
        &[
            (
                "assembly_membership",
                &membership_values("UNBINNED", "contig_1"),
            ),
            ("bin_quality", &quality_values(" WHERE FALSE")),
        ],
        base_ticket + 1,
    )
    .replaced;

    assert_eq!(
        replaced.get("assembly_membership").copied(),
        Some(1),
        "control: the re-run supersedes the first run's membership row",
    );
    assert_eq!(
        replaced.get("bin_quality").copied(),
        Some(1),
        "the empty bin_quality supersedes the first run's MAG row",
    );
    assert_eq!(lake_count(&reader, &membership_count), 1, "one run's rows");
    assert_eq!(
        lake_count(&reader, &quality_count),
        0,
        "a run with no MAG leaves no bin_quality row behind",
    );

    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.assembly_membership WHERE {where_clause};
         DELETE FROM qiita_lake.bin_quality WHERE {where_clause};"
    ));
}

/// A re-run with no subject to call clears the previous run's gene-call rows:
/// both tables arrive empty, and their delete reads the keys the same
/// registration's `assembly_membership` names
/// (`qiita_common.gene_call_constants.GENE_CALL_RUN_KEY`).
///
/// The control is the second registration's membership row, superseded in the
/// same call.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn empty_gene_call_tables_still_supersede_the_runs_rows() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 976_010;
    let run: i64 = 976_020;
    let contig: i64 = 976_030;
    let gene: i64 = 976_040;
    let genome: i64 = 976_050;
    let base_ticket: i64 = 976_000_000 + std::process::id() as i64;
    let where_clause = format!("prep_sample_idx = {prep_sample} AND processing_idx = {run}");
    let cleanup = format!(
        "DELETE FROM qiita_lake.assembly_membership WHERE {where_clause};
         DELETE FROM qiita_lake.gene_call_contig WHERE {where_clause};
         DELETE FROM qiita_lake.gene_call WHERE {where_clause};"
    );

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_gene_call_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&cleanup).unwrap();
    }

    let membership_values = |kind: &str, bin_id: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, '{kind}', '{bin_id}', {contig}::BIGINT, \
                  NULL::VARCHAR, NULL::VARCHAR, NULL::DOUBLE, NULL::DOUBLE, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx, \
                   raw_name, circularity, depth, mult, genome_idx)"
        )
    };
    let contig_values = |suffix: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, {genome}::BIGINT, 'prodigal_checkm', \
                  {contig}::BIGINT, 1::INTEGER, FALSE, FALSE, TRUE, 'ok', 11::INTEGER, \
                  TRUE, NULL::INTEGER, NULL::VARCHAR, NULL::DOUBLE)) \
                 t(prep_sample_idx, processing_idx, genome_idx, call_set, \
                   feature_idx, contig_order, meta_mode, closed_ends, mask_regions, \
                   status, translation_table, uses_sd, meta_bin, model_desc, \
                   model_gc_content){suffix}"
        )
    };
    let gene_values = |suffix: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, {genome}::BIGINT, 'prodigal_checkm', \
                  {contig}::BIGINT, {gene}::BIGINT, 1::BIGINT, 301::BIGINT, '+', 10.5::DOUBLE, \
                  FALSE, FALSE, 'ATG', 99.9::DOUBLE, MAP {{'rbs_motif': 'None'}}, 'M*')) \
                 t(prep_sample_idx, processing_idx, genome_idx, call_set, \
                   parent_feature_idx, feature_idx, position, stop_position, strand, score, \
                   partial_left, partial_right, start_type, confidence, attributes, \
                   protein){suffix}"
        )
    };

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let count = |table: &str| {
        lake_count(
            &reader,
            &format!("SELECT count(*) FROM qiita_lake.{table} WHERE {where_clause}"),
        )
    };

    // The first run: one refined MAG with one gene.
    register_parquets(
        &connstr,
        &data_path,
        &[
            ("assembly_membership", &membership_values("MAG", "bin.1")),
            ("gene_call_contig", &contig_values("")),
            ("gene_call", &gene_values("")),
        ],
        base_ticket,
    );
    assert_eq!(count("gene_call_contig"), 1, "first run loaded");
    assert_eq!(count("gene_call"), 1, "first run loaded");

    // The re-run: contigs, but none called, so both gene-call files are empty.
    let replaced = register_parquets(
        &connstr,
        &data_path,
        &[
            (
                "assembly_membership",
                &membership_values("UNBINNED", "contig_1"),
            ),
            ("gene_call_contig", &contig_values(" WHERE FALSE")),
            ("gene_call", &gene_values(" WHERE FALSE")),
        ],
        base_ticket + 1,
    )
    .replaced;

    assert_eq!(
        replaced.get("assembly_membership").copied(),
        Some(1),
        "control: the re-run supersedes the first run's membership row",
    );
    assert_eq!(replaced.get("gene_call_contig").copied(), Some(1));
    assert_eq!(replaced.get("gene_call").copied(), Some(1));
    assert_eq!(count("gene_call_contig"), 0, "no contig row left behind");
    assert_eq!(count("gene_call"), 0, "no gene row left behind");

    let _ = reader.execute_batch(&cleanup);
}

/// A re-placement supersedes every placement table of the run, including one that
/// is empty this time: the delete keys come from `placement_run`. Another placement
/// of the same prep_sample (another processing: another build, placer version or cap
/// fraction) is a run of its own and keeps its rows.
///
/// The control for the empty table is `placement_run` itself, superseded in the
/// same call.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn an_empty_placement_table_still_supersedes_the_runs_rows() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 977_010;
    let assembly: i64 = 977_020;
    let contig: i64 = 977_030;
    let (placement_a, placement_b): (i64, i64) = (977_040, 977_041);
    let base_ticket: i64 = 977_000_000 + std::process::id() as i64;
    let cleanup = format!(
        "DELETE FROM qiita_lake.placement_run WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_contig WHERE prep_sample_idx = {prep_sample};"
    );

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_placement_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&cleanup).unwrap();
    }

    let run_values = |placement: i64| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {placement}::BIGINT, {assembly}::BIGINT, 18::BIGINT, \
                  MAP {{'batch_bases': '1000000'}}, 'fp', 1::BIGINT, now()::TIMESTAMPTZ)) \
                 t(prep_sample_idx, processing_idx, assembly_processing_idx, reference_idx, \
                   placer_batch_settings, membership_fingerprint, work_ticket_idx, placed_at)"
        )
    };
    let placement_values = |placement: i64, suffix: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {placement}::BIGINT, {contig}::BIGINT, 7::BIGINT, \
                  -1.0::DOUBLE, 1.0::DOUBLE, 0.1::DOUBLE, 0.2::DOUBLE, 0.3::DOUBLE)) \
                 t(prep_sample_idx, processing_idx, feature_idx, edge_num, likelihood, \
                   like_weight_ratio, distal_length, pendant_length, distance){suffix}"
        )
    };

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let count = |table: &str, placement: i64| {
        lake_count(
            &reader,
            &format!(
                "SELECT count(*) FROM qiita_lake.{table} \
                 WHERE prep_sample_idx = {prep_sample} AND processing_idx = {placement}"
            ),
        )
    };

    for (placement, ticket) in [(placement_a, base_ticket), (placement_b, base_ticket + 1)] {
        register_parquets(
            &connstr,
            &data_path,
            &[
                ("placement_run", &run_values(placement)),
                ("placement_contig", &placement_values(placement, "")),
            ],
            ticket,
        );
    }
    assert_eq!(
        count("placement_contig", placement_a),
        1,
        "placement A loaded"
    );
    assert_eq!(
        count("placement_contig", placement_b),
        1,
        "placement B loaded"
    );

    // Placement A again, with no contig placed this time.
    let replaced = register_parquets(
        &connstr,
        &data_path,
        &[
            ("placement_run", &run_values(placement_a)),
            (
                "placement_contig",
                &placement_values(placement_a, " WHERE FALSE"),
            ),
        ],
        base_ticket + 2,
    )
    .replaced;

    assert_eq!(
        replaced.get("placement_run").copied(),
        Some(1),
        "control: the re-placement supersedes placement A's run row only",
    );
    assert_eq!(replaced.get("placement_contig").copied(), Some(1));
    assert_eq!(
        count("placement_contig", placement_a),
        0,
        "no placement A row left behind"
    );
    assert_eq!(
        count("placement_contig", placement_b),
        1,
        "placement B's rows untouched"
    );
    assert_eq!(
        count("placement_run", placement_b),
        1,
        "placement B's run untouched"
    );

    let _ = reader.execute_batch(&cleanup);
}

/// `placement_run_current` and `placement_contig_current` hold the rows of the runs
/// of the placements asked for, and only while a run's recorded fingerprint is the
/// one the lake's membership of its assembly run gives now: a re-assembly (another
/// membership) leaves them out, and the rows stay in the tables.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn placement_current_macros_follow_membership_and_the_placements_asked_for() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 978_010;
    let assembly: i64 = 978_020;
    let contig: i64 = 978_030;
    // Two placements of the one assembly run (two cap fractions, say), and one that
    // placed nothing here.
    let (placement_a, placement_b, placement_none): (i64, i64, i64) = (978_040, 978_041, 978_042);
    let base_ticket: i64 = 978_000_000 + std::process::id() as i64;
    let cleanup = format!(
        "DELETE FROM qiita_lake.assembly_membership WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_run WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_contig WHERE prep_sample_idx = {prep_sample};"
    );
    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_lake_tables(&conn).unwrap();
        conn.execute_batch(&cleanup).unwrap();
    }

    let membership_values = |kind: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {assembly}::BIGINT, '{kind}', 'bin.1', {contig}::BIGINT, \
                  NULL::VARCHAR, NULL::VARCHAR, NULL::DOUBLE, NULL::DOUBLE, 9002::BIGINT)) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx, \
                   raw_name, circularity, depth, mult, genome_idx)"
        )
    };
    let fingerprint: String = Connection::open_in_memory()
        .unwrap()
        .query_row(
            &format!(
                "SELECT {} FROM (VALUES ({contig}::BIGINT, 'MAG', 'bin.1')) \
                 t(feature_idx, kind, bin_id)",
                ducklake::PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    let run_values = |placement: i64| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {placement}::BIGINT, {assembly}::BIGINT, 18::BIGINT, \
                  MAP {{'batch_bases': '1000000'}}, '{fingerprint}', 1::BIGINT, \
                  now()::TIMESTAMPTZ)) \
                 t(prep_sample_idx, processing_idx, assembly_processing_idx, reference_idx, \
                   placer_batch_settings, membership_fingerprint, work_ticket_idx, placed_at)"
        )
    };
    let placement_values = |placement: i64| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {placement}::BIGINT, {contig}::BIGINT, 7::BIGINT, \
                  -1.0::DOUBLE, 1.0::DOUBLE, 0.1::DOUBLE, 0.2::DOUBLE, 0.3::DOUBLE)) \
                 t(prep_sample_idx, processing_idx, feature_idx, edge_num, likelihood, \
                   like_weight_ratio, distal_length, pendant_length, distance)"
        )
    };

    register_parquets(
        &connstr,
        &data_path,
        &[("assembly_membership", &membership_values("MAG"))],
        base_ticket,
    );
    for (placement, ticket) in [
        (placement_a, base_ticket + 1),
        (placement_b, base_ticket + 3),
    ] {
        register_parquets(
            &connstr,
            &data_path,
            &[
                ("placement_run", &run_values(placement)),
                ("placement_contig", &placement_values(placement)),
            ],
            ticket,
        );
    }

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    assert_eq!(
        crate::flight_service::export::membership_fingerprint(&reader, prep_sample, assembly)
            .unwrap(),
        Some(fingerprint.clone()),
        "the DoAction's fingerprint of the lake membership is the job's"
    );
    assert_eq!(
        crate::flight_service::export::membership_fingerprint(&reader, prep_sample, assembly + 1)
            .unwrap(),
        None
    );
    let current = |table: &str, placements: &str| {
        lake_count(
            &reader,
            &format!(
                "SELECT count(*) FROM qiita_lake.{table}_current({placements}::BIGINT[]) \
                 WHERE prep_sample_idx = {prep_sample}"
            ),
        )
    };
    assert_eq!(
        lake_count(
            &reader,
            &format!(
                "SELECT count(*) FROM qiita_lake.placement_contig \
                 WHERE prep_sample_idx = {prep_sample}"
            ),
        ),
        2,
        "both placements' rows are in the table"
    );
    for placement in [placement_a, placement_b] {
        assert_eq!(
            current("placement_run", &format!("[{placement}]")),
            1,
            "current run of {placement}"
        );
        assert_eq!(
            current("placement_contig", &format!("[{placement}]")),
            1,
            "only the rows of {placement}"
        );
    }
    assert_eq!(
        current(
            "placement_contig",
            &format!("[{placement_a}, {placement_b}]")
        ),
        2
    );
    assert_eq!(
        current("placement_contig", &format!("[{placement_none}]")),
        0,
        "a placement with no run here"
    );
    assert_eq!(
        current("placement_contig", "[]"),
        0,
        "no placement asked for"
    );
    let runs = |placements: &[i64]| {
        crate::flight_service::export::current_placement_runs(&reader, placements)
            .unwrap()
            .into_iter()
            .filter(|r| r.prep_sample_idx == prep_sample)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        runs(&[placement_b, placement_none]),
        vec![crate::flight_service::export::PlacementRunKey {
            prep_sample_idx: prep_sample,
            processing_idx: placement_b,
            assembly_processing_idx: assembly,
        }]
    );
    assert!(runs(&[placement_none]).is_empty());

    // Re-assembly: the same contig is now in another subject.
    register_parquets(
        &connstr,
        &data_path,
        &[("assembly_membership", &membership_values("UNBINNED"))],
        base_ticket + 2,
    );
    assert_eq!(
        current(
            "placement_contig",
            &format!("[{placement_a}, {placement_b}]")
        ),
        0,
        "stale after re-assembly"
    );
    assert!(
        runs(&[placement_a, placement_b]).is_empty(),
        "the backfill sees the runs as stale"
    );
    assert_eq!(
        lake_count(
            &reader,
            &format!(
                "SELECT count(*) FROM qiita_lake.placement_contig \
                 WHERE prep_sample_idx = {prep_sample}"
            ),
        ),
        2,
        "the stale rows stay in the table"
    );

    let _ = reader.execute_batch(&cleanup);
}

/// `placement_genome_candidate_current` serves, from the current runs, every candidate
/// of each MAG and LCG once, a MAG of two contigs included, and nothing of an UNBINNED
/// subject or of a placement not asked for. After a re-assembly the run has one `stale`
/// row and no candidate; a cohort prep_sample with no run has one `unplaced` row, before
/// and after.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn placement_genome_candidate_serves_every_candidate_and_marks_runs_without_one() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 979_010;
    let assembly: i64 = 979_020;
    let placement: i64 = 979_040;
    // A placement of the same run that is not asked for: none of its rows is served.
    let unasked: i64 = 979_041;
    let base_ticket: i64 = 979_000_000 + std::process::id() as i64;
    let cleanup = format!(
        "DELETE FROM qiita_lake.assembly_membership WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_run WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_contig_status WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_genome_status WHERE prep_sample_idx = {prep_sample};
         DELETE FROM qiita_lake.placement_genome WHERE prep_sample_idx = {prep_sample};"
    );
    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_lake_tables(&conn).unwrap();
        conn.execute_batch(&cleanup).unwrap();
    }

    // (feature_idx, kind, bin_id, genome_idx): MAG on its consensus (901, two contigs),
    // MAG whose consensus is none of its candidates (902), LCG (903), UNBINNED (904), MAG
    // with no consensus (905).
    let subjects: [(i64, &str, &str, i64); 6] = [
        (979_101, "MAG", "bin.1", 901),
        (979_106, "MAG", "bin.1", 901),
        (979_102, "MAG", "bin.2", 902),
        (979_103, "LCG", "lcg.1", 903),
        (979_104, "UNBINNED", "c4", 904),
        (979_105, "MAG", "bin.3", 905),
    ];
    let membership_values = |kinds: &[(i64, &str, &str, i64)]| {
        let rows = kinds
            .iter()
            .map(|(f, k, b, g)| {
                format!(
                    "({prep_sample}::BIGINT, {assembly}::BIGINT, '{k}', '{b}', {f}::BIGINT, \
                     NULL::VARCHAR, NULL::VARCHAR, NULL::DOUBLE, NULL::DOUBLE, {g}::BIGINT)"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "SELECT * FROM (VALUES {rows}) \
                 t(prep_sample_idx, processing_idx, kind, bin_id, feature_idx, \
                   raw_name, circularity, depth, mult, genome_idx)"
        )
    };
    let fingerprint: String = Connection::open_in_memory()
        .unwrap()
        .query_row(
            &format!(
                "SELECT {} FROM (VALUES {}) t(feature_idx, kind, bin_id)",
                ducklake::PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL,
                subjects
                    .iter()
                    .map(|(f, k, b, _)| format!("({f}::BIGINT, '{k}', '{b}')"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    let run_values = format!(
        "SELECT * FROM (VALUES \
             ({prep_sample}::BIGINT, {placement}::BIGINT, {assembly}::BIGINT, 18::BIGINT, \
              MAP {{'batch_bases': '1000000'}}, '{fingerprint}', 1::BIGINT, \
              now()::TIMESTAMPTZ), \
             ({prep_sample}::BIGINT, {unasked}::BIGINT, {assembly}::BIGINT, 18::BIGINT, \
              MAP {{'batch_bases': '1000000'}}, '{fingerprint}', 1::BIGINT, \
              now()::TIMESTAMPTZ)) \
             t(prep_sample_idx, processing_idx, assembly_processing_idx, reference_idx, \
               placer_batch_settings, membership_fingerprint, work_ticket_idx, placed_at)"
    );
    let contig_status_values = format!(
        "SELECT * FROM (VALUES {}) \
             t(prep_sample_idx, processing_idx, feature_idx, genome_idx, kind, placed, \
               n_candidates)",
        [placement, unasked]
            .iter()
            .flat_map(|p| {
                subjects.iter().map(move |(f, k, _, g)| {
                    format!(
                        "({prep_sample}::BIGINT, {p}::BIGINT, {f}::BIGINT, {g}::BIGINT, \
                         '{k}', true, 1::INTEGER)"
                    )
                })
            })
            .collect::<Vec<_>>()
            .join(", ")
    );
    // (genome_idx, jest_consensus_edge): the macro does not read them; the registration
    // carries the table with the run's others.
    let consensus: [(i64, &str); 5] = [
        (901, "7"),
        (902, "9"),
        (903, "NULL"),
        (904, "NULL"),
        (905, "NULL"),
    ];
    let genome_status_values = format!(
        "SELECT * FROM (VALUES {}) \
             t(prep_sample_idx, processing_idx, genome_idx, placed, cap_applied, \
               jest_consensus_edge)",
        consensus
            .iter()
            .map(|(g, e)| {
                format!(
                    "({prep_sample}::BIGINT, {placement}::BIGINT, {g}::BIGINT, true, \
                     NULL::BOOLEAN, {e}::BIGINT)"
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    );
    // (processing_idx, genome_idx, edge_num)
    let candidates: [(i64, i64, i64); 10] = [
        (placement, 901, 7),
        (placement, 901, 8),
        (placement, 902, 5),
        (placement, 902, 6),
        (placement, 903, 1),
        (placement, 903, 2),
        (placement, 903, 3),
        (placement, 904, 4),
        (placement, 905, 10),
        (unasked, 903, 99),
    ];
    let genome_values = format!(
        "SELECT * FROM (VALUES {}) \
             t(prep_sample_idx, processing_idx, genome_idx, edge_num, likelihood, \
               like_weight_ratio, distal_length, pendant_length, distance)",
        candidates
            .iter()
            .map(|(p, g, e)| {
                format!(
                    "({prep_sample}::BIGINT, {p}::BIGINT, {g}::BIGINT, {e}::BIGINT, \
                     -1.0::DOUBLE, 0.5::DOUBLE, 0.1::DOUBLE, 0.2::DOUBLE, 0.3::DOUBLE)"
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    );

    register_parquets(
        &connstr,
        &data_path,
        &[("assembly_membership", &membership_values(&subjects))],
        base_ticket,
    );
    register_parquets(
        &connstr,
        &data_path,
        &[
            ("placement_run", &run_values),
            ("placement_contig_status", &contig_status_values),
            ("placement_genome_status", &genome_status_values),
            ("placement_genome", &genome_values),
        ],
        base_ticket + 1,
    );

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    // (prep_sample_idx, processing_idx, genome_idx, edge_num, run_status) of each row.
    let candidates_for = |cohort: &[i64]| {
        let cohort = cohort
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let mut stmt = reader
            .prepare(&format!(
                "SELECT prep_sample_idx, processing_idx, genome_idx, edge_num, run_status \
                 FROM qiita_lake.placement_genome_candidate_current([{placement}]::BIGINT[], \
                 [{cohort}]::BIGINT[]) ORDER BY ALL"
            ))
            .unwrap();
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    };
    let unplaced = prep_sample + 1;
    let cohort = [prep_sample, unplaced];
    // The types the control plane's answer schema reads, the NULL branches included.
    let types = reader
        .prepare(&format!(
            "SELECT column_type FROM (DESCRIBE SELECT * FROM \
             qiita_lake.placement_genome_candidate_current([{placement}]::BIGINT[], \
             [{prep_sample}]::BIGINT[]))"
        ))
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        types,
        ["BIGINT", "BIGINT", "BIGINT", "BIGINT", "DOUBLE", "DOUBLE", "DOUBLE", "VARCHAR"]
    );
    let current = |g: i64, e: i64| {
        (
            prep_sample,
            Some(placement),
            Some(g),
            Some(e),
            ducklake::PLACEMENT_RUN_CURRENT.to_string(),
        )
    };
    let unplaced_row = (
        unplaced,
        None,
        None,
        None,
        ducklake::PLACEMENT_RUN_UNPLACED.to_string(),
    );
    assert_eq!(
        candidates_for(&cohort),
        vec![
            current(901, 7),
            current(901, 8),
            current(902, 5),
            current(902, 6),
            current(903, 1),
            current(903, 2),
            current(903, 3),
            current(905, 10),
            unplaced_row.clone(),
        ]
    );

    // Re-assembly: another membership, so the run is no longer current.
    register_parquets(
        &connstr,
        &data_path,
        &[(
            "assembly_membership",
            &membership_values(&[(979_101, "UNBINNED", "c1", 901)]),
        )],
        base_ticket + 2,
    );
    assert_eq!(
        candidates_for(&cohort),
        vec![
            (
                prep_sample,
                Some(placement),
                None,
                None,
                ducklake::PLACEMENT_RUN_STALE.to_string(),
            ),
            unplaced_row,
        ],
        "a stale run has its one row and no candidate"
    );
    assert_eq!(
        candidates_for(&[prep_sample + 2]),
        vec![(
            prep_sample + 2,
            None,
            None,
            None,
            ducklake::PLACEMENT_RUN_UNPLACED.to_string()
        )],
        "only the cohort asked, with no run of the placement"
    );

    let _ = reader.execute_batch(&cleanup);
}

/// A re-registered myloasm run supersedes every one of its tables, including one
/// that is empty this time: the delete keys come from `myloasm_run`, so an empty
/// `myloasm_mapping` still removes the earlier run's mapping rows.
///
/// The control is `myloasm_run` itself, superseded in the same call.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn an_empty_myloasm_table_still_supersedes_the_runs_rows() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let prep_sample: i64 = 975_010;
    let run: i64 = 975_020;
    let base_ticket: i64 = 975_000_000 + std::process::id() as i64;
    let where_clause = format!("prep_sample_idx = {prep_sample} AND processing_idx = {run}");

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_myloasm_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.myloasm_run WHERE {where_clause};
             DELETE FROM qiita_lake.myloasm_mapping WHERE {where_clause};"
        ))
        .unwrap();
    }

    let run_values = |version: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 'myloasm_x.log'::VARCHAR, \
                  TIMESTAMP '2026-10-29 10:00:00', '{version}'::VARCHAR, \
                  'myloasm reads.fq --hifi'::VARCHAR, 21::INTEGER, 11::INTEGER, TRUE)) \
                 t(prep_sample_idx, processing_idx, log_name, started_at, myloasm_version, \
                   command, kmer_size, compression, hifi)"
        )
    };
    let mapping_values = |suffix: &str| {
        format!(
            "SELECT * FROM (VALUES \
                 ({prep_sample}::BIGINT, {run}::BIGINT, 9000000001::BIGINT, NULL::VARCHAR, \
                  0::BIGINT, 15000::BIGINT, 0::BIGINT, 15000::BIGINT, '+'::VARCHAR, \
                  491::BIGINT, 1::BIGINT, 15001::BIGINT, 14990::BIGINT, 14990::BIGINT, \
                  1300::BIGINT, 12::BIGINT, 0::BIGINT)) \
                 t(prep_sample_idx, processing_idx, sequence_idx, split_suffix, piece_offset, \
                   piece_length, query_start, query_stop, strand, contig_num, position, \
                   stop_position, query_anchor_span, contig_anchor_span, shared_minimizers, \
                   shared_snpmers, differing_snpmers){suffix}"
        )
    };

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let run_count = format!("SELECT count(*) FROM qiita_lake.myloasm_run WHERE {where_clause}");
    let mapping_count =
        format!("SELECT count(*) FROM qiita_lake.myloasm_mapping WHERE {where_clause}");

    register_parquets(
        &connstr,
        &data_path,
        &[
            ("myloasm_run", &run_values("0.6.0")),
            ("myloasm_mapping", &mapping_values("")),
        ],
        base_ticket,
    );
    assert_eq!(lake_count(&reader, &run_count), 1, "first run loaded");
    assert_eq!(lake_count(&reader, &mapping_count), 1, "first run loaded");

    let replaced = register_parquets(
        &connstr,
        &data_path,
        &[
            ("myloasm_run", &run_values("0.7.0")),
            ("myloasm_mapping", &mapping_values(" WHERE FALSE")),
        ],
        base_ticket + 1,
    )
    .replaced;

    assert_eq!(
        replaced.get("myloasm_run").copied(),
        Some(1),
        "control: the re-run supersedes the first run's run row",
    );
    assert_eq!(
        replaced.get("myloasm_mapping").copied(),
        Some(1),
        "the empty mapping file supersedes the first run's mapping row",
    );
    assert_eq!(lake_count(&reader, &run_count), 1, "one run's rows");
    assert_eq!(
        lake_count(&reader, &mapping_count),
        0,
        "no stale mapping row"
    );

    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.myloasm_run WHERE {where_clause};
         DELETE FROM qiita_lake.myloasm_mapping WHERE {where_clause};"
    ));
}

/// Every `REPLACE_KEY_TABLES` entry names a real lake table with that key
/// column. The delete interpolates both names into SQL, so a typo or a
/// renamed column would otherwise surface as a failed load in production
/// rather than here.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn replace_key_tables_match_the_lake_schema() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);

    for entry in REPLACE_KEY_TABLES {
        let table = entry.table;
        for key in entry.key {
            let found: i64 = conn
                .query_row(
                    "SELECT count(*) FROM duckdb_columns() \
                     WHERE database_name = 'qiita_lake' AND table_name = ? AND column_name = ?",
                    duckdb::params![table, key],
                    |r| r.get(0),
                )
                .unwrap_or_else(|e| panic!("column lookup for {table}.{key} failed: {e}"));
            assert_eq!(found, 1, "qiita_lake.{table} has no {key} column");
        }
    }
}

/// The inverse direction: every lake table shaped like a content-addressed
/// sequence store IS registered. `replace_key_tables_match_the_lake_schema`
/// only catches a wrong column in an existing entry; this catches a fifth table
/// added later with the same shape and no entry, which would duplicate
/// silently.
///
/// The shape is the column set, not the name: `(feature_idx, sequence_hash,
/// sequence_length_bp)` or `(feature_idx, chunk_index, chunk_data)`. A table
/// carrying a run-scoping column has a different set and is not matched.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn every_content_addressed_lake_table_is_registered() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);

    // Content-addressed shape: keyed by feature_idx, carrying sequence bytes or
    // their hash, and scoped by nothing else. Matching the shape rather than an
    // exact column set means a fifth table with one extra column is still
    // caught; the scope-column exclusion is what keeps reference_taxonomy and
    // the alignment tables out.
    let mut stmt = conn
        .prepare(
            "SELECT table_name, list(column_name) AS cols \
             FROM duckdb_columns() WHERE database_name = 'qiita_lake' \
             GROUP BY table_name \
             HAVING list_contains(cols, 'feature_idx') \
                AND (list_contains(cols, 'chunk_data') \
                     OR list_contains(cols, 'sequence_hash')) \
                AND NOT list_has_any(cols, ['reference_idx', 'prep_sample_idx', \
                                            'processing_idx', 'mask_idx', \
                                            'alignment_idx']) \
             ORDER BY table_name",
        )
        .unwrap();
    let shaped: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

    assert!(
        !shaped.is_empty(),
        "the shape query matched nothing — it can no longer catch an omission"
    );
    for table in &shaped {
        assert!(
            table == KEEP_STORED_TABLE
                || REPLACE_KEY_TABLES.iter().any(|entry| entry.table == table),
            "qiita_lake.{table} is content-addressed but in neither REPLACE_KEY_TABLES nor KEEP_STORED_TABLE, \
             so a second load carrying its keys would duplicate them; found shaped tables: \
             {shaped:?}"
        );
    }
}

/// Concurrent registrations of one feature leave ONE row, and every writer
/// succeeds.
///
/// Runs without the global lake lock, which would otherwise keep the writers from
/// overlapping at all, so what keeps one row here is DuckLake's conflict
/// detection: each writer's replace-by-key DELETE conflicts with the others'
/// inserts into the table (`crate::lake_locks`), so all but one lose their
/// COMMIT, re-run, and replace the row that committed. Runs against a lake that
/// does not already hold the feature, so every writer's first DELETE removes
/// nothing.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn concurrent_registrations_of_one_feature_leave_one_row() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let shared: i64 = 973_010;
    let base_ticket: i64 = 973_000_000 + std::process::id() as i64;
    const WRITERS: i64 = 4;

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_assembly_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.assembled_sequence WHERE feature_idx = {shared};
             DELETE FROM qiita_lake.assembled_sequence_chunks WHERE feature_idx = {shared};"
        ))
        .unwrap();
    }

    // Stage every writer's Parquet BEFORE spawning, and release them from a
    // barrier, so the only work between the threads starting and their
    // transactions is `register_files` itself. Seeding inside the threads
    // staggers them past each other, so they would not overlap.
    let payloads: Vec<(tempfile::TempDir, auth::ActionPayload)> = (0..WRITERS)
        .map(|i| {
            let staging = seed_assembly_staging(&[(
                shared,
                "00000000-0000-0000-0000-000000973010",
                &["ACGTACGT", "ACGT"],
            )]);
            let payload = assembly_register_payload(&staging, 1, base_ticket + i);
            (staging, payload)
        })
        .collect();

    let start = std::sync::Barrier::new(WRITERS as usize);
    let outcomes: Vec<Result<Registration, Status>> = std::thread::scope(|scope| {
        let handles: Vec<_> = payloads
            .iter()
            .map(|(_staging, payload)| {
                let connstr = &connstr;
                let data_path = &data_path;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    // Each writer attaches for itself, as each concurrent
                    // request borrows its own instance in production.
                    let conn = attached_writer(connstr, data_path);
                    register_files(
                        &|| Ok(&conn),
                        &LakeLocks::without_global_lock(connstr.clone()),
                        data_path,
                        std::path::Path::new("/"),
                        payload,
                    )
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    for (i, outcome) in outcomes.iter().enumerate() {
        assert!(
            outcome.is_ok(),
            "writer {i} failed instead of retrying its conflicted commit: {:?}",
            outcome.as_ref().err()
        );
    }

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    let (sequences, chunks): (i64, i64) = reader
        .query_row(
            &format!(
                "SELECT (SELECT count(*) FROM qiita_lake.assembled_sequence \
                          WHERE feature_idx = {shared}), \
                        (SELECT count(*) FROM qiita_lake.assembled_sequence_chunks \
                          WHERE feature_idx = {shared})"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(sequences, 1, "{WRITERS} concurrent loads, one sequence row");
    assert_eq!(chunks, 2, "one chunk row per chunk_index, not {WRITERS}x");
    // Writers here lose commits and retry, and a retry registers the same paths,
    // so each file recorded exactly once shows a conflicted attempt left no rows
    // behind, and that `landed` did not read one as committed.
    for (i, outcome) in outcomes.iter().enumerate() {
        for file in &outcome.as_ref().unwrap().registered {
            let recorded: i64 = reader
                .query_row(
                    "SELECT count(*) FROM qiita_lake.registered_file WHERE data_file = ?",
                    [file],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(recorded, 1, "writer {i}'s {file}");
        }
    }

    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.assembled_sequence WHERE feature_idx = {shared};
         DELETE FROM qiita_lake.assembled_sequence_chunks WHERE feature_idx = {shared};"
    ));
}

/// The reference pair takes the same path as the assembly pair. Two
/// references sharing a sequence each ship that feature's rows; after both
/// loads there is one of each.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_files_replaces_sequences_shared_across_references() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let shared: i64 = 972_010;
    let b_only: i64 = 972_011;
    let ticket_a: i64 = 972_000_000 + std::process::id() as i64;

    {
        let conn = Connection::open_in_memory().unwrap();
        ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
        ducklake::ensure_reference_tables(&conn).unwrap();
        ducklake::ensure_registered_file_table(&conn).unwrap();
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_sequences \
               WHERE feature_idx IN ({shared}, {b_only});
             DELETE FROM qiita_lake.reference_sequence_chunks \
               WHERE feature_idx IN ({shared}, {b_only});"
        ))
        .unwrap();
    }

    let seed = |contigs: &[(i64, &str, &[&str])], ticket: i64| {
        let staging = seed_assembly_staging(contigs);
        // Same two shapes, registered into the reference tables.
        std::fs::rename(
            staging.path().join("assembled_sequence.parquet"),
            staging.path().join("reference_sequences.parquet"),
        )
        .unwrap();
        std::fs::rename(
            staging.path().join("assembled_sequence_chunks"),
            staging.path().join("reference_sequence_chunks"),
        )
        .unwrap();
        let mut files = std::collections::HashMap::new();
        files.insert(
            "reference_sequences.parquet".to_string(),
            "reference_sequences".to_string(),
        );
        for part_index in 0..contigs.len() {
            files.insert(
                format!("reference_sequence_chunks/part_{part_index:05}.parquet"),
                "reference_sequence_chunks".to_string(),
            );
        }
        let payload = auth::ActionPayload {
            action: "register_files".to_string(),
            staging_dir: staging.path().to_str().unwrap().to_string(),
            files,
            work_ticket_idx: ticket,
        };
        let outcome = register_files_with(
            &attached_writer(&connstr, &data_path),
            &data_path,
            std::path::Path::new("/"),
            &payload,
        )
        .unwrap_or_else(|e| panic!("register_files failed: {e}"));
        // Keep `staging` alive until after the call.
        drop(staging);
        outcome
    };

    // Reference A: one sequence, which reference B also carries.
    seed(
        &[(shared, "00000000-0000-0000-0000-000000972010", &["ACGT"])],
        ticket_a,
    );
    let outcome_b = seed(
        &[
            (shared, "00000000-0000-0000-0000-000000972010", &["ACGT"]),
            (b_only, "00000000-0000-0000-0000-000000972011", &["TTTT"]),
        ],
        ticket_a + 1,
    );
    assert_eq!(
        outcome_b.replaced.get("reference_sequences").copied(),
        Some(1),
        "reference A's copy of the shared sequence is superseded"
    );
    assert_eq!(
        outcome_b.replaced.get("reference_sequence_chunks").copied(),
        Some(1)
    );

    let reader = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&reader, &connstr, &data_path).unwrap();
    for feature_idx in [shared, b_only] {
        let (sequences, chunks): (i64, i64) = reader
            .query_row(
                &format!(
                    "SELECT (SELECT count(*) FROM qiita_lake.reference_sequences \
                              WHERE feature_idx = {feature_idx}), \
                            (SELECT count(*) FROM qiita_lake.reference_sequence_chunks \
                              WHERE feature_idx = {feature_idx})"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(sequences, 1, "one sequence row for {feature_idx}");
        assert_eq!(chunks, 1, "one chunk row for {feature_idx}");
    }

    let _ = reader.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_sequences WHERE feature_idx IN ({shared}, {b_only});
         DELETE FROM qiita_lake.reference_sequence_chunks \
           WHERE feature_idx IN ({shared}, {b_only});"
    ));
}

/// Pins the DuckLake-transaction semantics `register_files` relies on: a
/// `ducklake_add_data_files` performed inside a transaction that is then
/// ROLLBACK'd leaves ZERO rows registered — visible within the open
/// transaction, gone after the rollback. If DuckLake auto-committed catalog
/// mutations (ignoring the enclosing DuckDB transaction), `register_files`'
/// BEGIN/ROLLBACK wrap would be a no-op and a mid-loop failure would leak a
/// half-registered reference; this asserts it is not.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn register_ducklake_add_data_files_rolls_back_within_transaction() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();

    let ref_idx: i64 = 972_000;
    let feat: i64 = 972_010;

    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_reference_tables(&conn).unwrap();
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx};"
    ))
    .unwrap();

    // A valid reference_membership Parquet to register (types match exactly).
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("m.parquet");
    let src_str = src.to_str().unwrap();
    conn.execute_batch(&format!(
        "COPY (SELECT {ref_idx}::BIGINT AS reference_idx, {feat}::BIGINT AS feature_idx) \
         TO '{src_str}' (FORMAT PARQUET)"
    ))
    .unwrap();

    let count = |c: &Connection| -> i64 {
        c.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership \
                 WHERE reference_idx = {ref_idx}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };

    conn.execute_batch("BEGIN TRANSACTION").unwrap();
    conn.execute(
        "CALL ducklake_add_data_files('qiita_lake', ?, ?)",
        duckdb::params!["reference_membership", src_str],
    )
    .unwrap();
    assert_eq!(count(&conn), 1, "registration is visible inside the txn");
    conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        count(&conn),
        0,
        "ROLLBACK must unwind the registration — the wrap in register_files \
         is only atomic if DuckLake honors the enclosing transaction"
    );
}

/// An amplicon run's `amplicon_membership` alone, staged for registration: the
/// one run-keyed table with no feature-keyed table beside it in the payload.
#[cfg(feature = "integration")]
fn amplicon_membership_payload(
    prep_sample_idx: i64,
    processing_idx: i64,
    ticket: i64,
) -> (tempfile::TempDir, auth::ActionPayload) {
    let staging = tempfile::tempdir().unwrap();
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT {prep_sample_idx}::BIGINT AS prep_sample_idx, \
                    {processing_idx}::BIGINT AS processing_idx, \
                    range::BIGINT AS feature_idx, 1::BIGINT AS count FROM range(3)) \
             TO '{}' (FORMAT PARQUET)",
            staging.path().join("amplicon_membership.parquet").display()
        ))
        .unwrap();
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files: [(
            "amplicon_membership.parquet".to_string(),
            "amplicon_membership".to_string(),
        )]
        .into_iter()
        .collect(),
        work_ticket_idx: ticket,
    };
    (staging, payload)
}

/// One `LakeLocks` per writer, as writers in separate processes have.
#[cfg(feature = "integration")]
fn locks_per_writer(writers: usize, make: impl Fn(String) -> LakeLocks) -> Vec<LakeLocks> {
    (0..writers)
        .map(|_| make(crate::test_catalog::connstr()))
        .collect()
}

/// Register every payload at once, each writer on its own connection, writer `i`
/// with `locks[i % locks.len()]`, released together from a barrier.
#[cfg(feature = "integration")]
fn register_together(
    payloads: &[(tempfile::TempDir, auth::ActionPayload)],
    locks: &[LakeLocks],
) -> Vec<Result<Registration, Status>> {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let start = std::sync::Barrier::new(payloads.len());
    std::thread::scope(|scope| {
        let handles: Vec<_> = payloads
            .iter()
            .enumerate()
            .map(|(i, (_staging, payload))| {
                let (connstr, data_path, start) = (&connstr, &data_path, &start);
                let locks = &locks[i % locks.len()];
                scope.spawn(move || {
                    let conn = attached_writer(connstr, data_path);
                    start.wait();
                    register_files(
                        &|| Ok(&conn),
                        locks,
                        data_path,
                        std::path::Path::new("/"),
                        payload,
                    )
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

#[cfg(feature = "integration")]
fn prepare_amplicon_and_assembly_tables() {
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(
        &conn,
        &crate::test_catalog::connstr(),
        &crate::test_catalog::data_path(),
    )
    .unwrap();
    ducklake::ensure_assembly_tables(&conn).unwrap();
    ducklake::ensure_amplicon_tables(&conn).unwrap();
    ducklake::ensure_registered_file_table(&conn).unwrap();
}

/// Writers that delete from a replace-keyed table hold the global lake lock, so
/// none loses a COMMIT to another; without it, the same writers do.
///
/// Each loads a feature of its own that the lake does not hold: what they share
/// is only the table, which is where DuckLake detects the conflict.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn writers_that_delete_commit_at_the_first_attempt_under_the_global_lock() {
    prepare_amplicon_and_assembly_tables();
    let base_ticket: i64 = 974_000_000 + std::process::id() as i64 * 100;
    let payloads =
        |base_feature: i64, ticket: i64| -> Vec<(tempfile::TempDir, auth::ActionPayload)> {
            (0..8)
                .map(|i| {
                    let feature = base_feature + i;
                    let staging = seed_assembly_staging(&[(
                        feature,
                        &format!("00000000-0000-0000-0000-{feature:012}"),
                        &["ACGTACGT", "ACGT"],
                    )]);
                    let payload = assembly_register_payload(&staging, 1, ticket + i);
                    (staging, payload)
                })
                .collect()
        };
    let feature_base = 974_100_000 + (std::process::id() as i64 % 1000) * 100;

    let locked = register_together(
        &payloads(feature_base, base_ticket),
        &locks_per_writer(8, LakeLocks::new),
    );
    let lost: u32 = locked
        .iter()
        .map(|r| {
            r.as_ref()
                .expect("a writer under the global lock failed")
                .attempt
        })
        .sum();
    assert_eq!(
        lost, 0,
        "writers holding the global lock lost {lost} COMMITs"
    );

    let unlocked = register_together(
        &payloads(feature_base + 50, base_ticket + 50),
        &locks_per_writer(8, LakeLocks::without_global_lock),
    );
    let lost: u32 = unlocked
        .iter()
        .map(|r| {
            r.as_ref()
                .expect("a writer without the global lock failed")
                .attempt
        })
        .sum();
    assert!(lost > 0, "8 overlapping writers that delete lost no COMMIT");
}

/// Concurrent registrations of the same new run all succeed and leave one copy of
/// it. One copy is also what DuckLake's conflict detection leaves without the lock
/// (each loser re-runs and replaces the run); this pins that the locked path keeps
/// it.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn concurrent_registrations_of_one_new_run_leave_one_copy() {
    prepare_amplicon_and_assembly_tables();
    let connstr = crate::test_catalog::connstr();
    let prep = 976_000_000 + std::process::id() as i64;
    let payloads: Vec<_> = (0..4)
        .map(|i| amplicon_membership_payload(prep, 7, prep * 10 + i))
        .collect();

    let outcomes = register_together(&payloads, &locks_per_writer(4, LakeLocks::new));
    for (i, outcome) in outcomes.iter().enumerate() {
        assert!(outcome.is_ok(), "writer {i}: {:?}", outcome.as_ref().err());
    }
    let reader = attached_conn(&connstr, &crate::test_catalog::data_path());
    let rows: i64 = reader
        .query_row(
            "SELECT count(*) FROM qiita_lake.amplicon_membership \
             WHERE prep_sample_idx = ? AND processing_idx = 7",
            [prep],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        rows, 3,
        "4 concurrent loads of one run, one copy of its 3 rows"
    );
}

/// A registration waiting for the lake lock holds no pooled connection: the writer
/// that ran its checks and moves is returned before the wait, and the one that
/// commits is checked out after it.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_registration_waiting_for_the_lock_holds_no_pooled_writer() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Counted<'a> {
        writer: &'a LakeWriter,
        out: &'a AtomicUsize,
    }
    impl std::borrow::Borrow<LakeWriter> for Counted<'_> {
        fn borrow(&self) -> &LakeWriter {
            self.writer
        }
    }
    impl Drop for Counted<'_> {
        fn drop(&mut self) {
            self.out.fetch_sub(1, Ordering::SeqCst);
        }
    }

    prepare_amplicon_and_assembly_tables();
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let feature = 978_000_000 + std::process::id() as i64;
    let staging = seed_assembly_staging(&[(
        feature,
        &format!("00000000-0000-0000-0000-{feature:012}"),
        &["ACGTACGT", "ACGT"],
    )]);
    let payload = assembly_register_payload(&staging, 1, feature);

    let holder = LakeLocks::new(connstr.clone());
    let mut held = holder.session("the test holder").unwrap();
    held.lock_global().unwrap();
    let out = AtomicUsize::new(0);
    let checkouts = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let registering = scope.spawn(|| {
            let conn = attached_writer(&connstr, &data_path);
            let checkout = || {
                out.fetch_add(1, Ordering::SeqCst);
                checkouts.fetch_add(1, Ordering::SeqCst);
                Ok(Counted {
                    writer: &conn,
                    out: &out,
                })
            };
            register_files(
                &checkout,
                &LakeLocks::new(connstr.clone()),
                &data_path,
                std::path::Path::new("/"),
                &payload,
            )
            .map(|registration| registration.registered.len())
        });
        // Until the registration's lock session waits on the global lock.
        let watcher =
            crate::lake_locks::open_lock_connection(&connstr, std::time::Duration::from_secs(5))
                .unwrap();
        let waiting = || -> i64 {
            watcher
                .query_row(
                    "SELECT n FROM postgres_query('lock_session', \
                     'SELECT count(*) AS n FROM pg_locks \
                      WHERE locktype = ''advisory'' AND NOT granted \
                      AND database = (SELECT oid FROM pg_database \
                                      WHERE datname = current_database())')",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
        };
        let began_by = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while waiting() == 0 && std::time::Instant::now() < began_by {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(waiting() > 0, "the registration did not wait for the lock");
        assert_eq!(
            out.load(Ordering::SeqCst),
            0,
            "a pooled writer is held during the lock wait"
        );
        drop(held);
        let registered = registering.join().unwrap().expect("the registration");
        assert_eq!(registered, payload.files.len());
    });
    assert_eq!(checkouts.load(Ordering::SeqCst), 2, "one writer per phase");
}

/// A registration that gives up waiting for its lake lock puts its moved files
/// back in staging, so the step can be run again once the lock is free.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_lock_wait_that_times_out_returns_the_files_to_staging() {
    prepare_amplicon_and_assembly_tables();
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let feature = 977_000_000 + std::process::id() as i64;
    let staging = seed_assembly_staging(&[(
        feature,
        &format!("00000000-0000-0000-0000-{feature:012}"),
        &["ACGTACGT", "ACGT"],
    )]);
    let payload = assembly_register_payload(&staging, 1, feature);
    let conn = attached_writer(&connstr, &data_path);

    let holder = LakeLocks::new(connstr.clone());
    let mut held = holder.session("the test holder").unwrap();
    held.lock_global().unwrap();
    let refused = register_files(
        &|| Ok(&conn),
        &LakeLocks::with_budget(connstr.clone(), std::time::Duration::from_millis(500)),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect_err("a registration got the global lock while it was held");
    assert_eq!(
        refused.code(),
        tonic::Code::Unavailable,
        "{}",
        refused.message()
    );
    assert!(
        refused.message().contains("moved back to staging"),
        "{}",
        refused.message()
    );
    for filename in payload.files.keys() {
        assert!(
            staging.path().join(filename).exists(),
            "{filename} is not back in staging"
        );
    }

    drop(held);
    let registration = register_files(
        &|| Ok(&conn),
        &LakeLocks::new(connstr.clone()),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect("the run again once the lock is free");
    assert_eq!(registration.registered.len(), payload.files.len());
}

/// A second session waiting for the global lock gets it once the first is
/// released.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_session_waiting_for_the_global_lock_gets_it_when_released() {
    use std::time::{Duration, Instant};
    let connstr = crate::test_catalog::connstr();
    let first = LakeLocks::new(connstr.clone());
    let mut held = first.session("the first holder").unwrap();
    held.lock_global().unwrap();

    let queued_connstr = connstr.clone();
    let queued = std::thread::spawn(move || {
        let second = LakeLocks::new(queued_connstr);
        let started = Instant::now();
        let mut session = second.session("the queued taker").unwrap();
        session.lock_global().map(|()| started.elapsed())
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(!queued.is_finished(), "the queued taker got a held lock");
    drop(held);
    let waited = queued.join().unwrap().unwrap();
    assert!(waited >= Duration::from_millis(300), "waited {waited:?}");
}

/// Register `prep_sample_idx`'s amplicon run 1 once, so a later registration of
/// it replaces.
#[cfg(feature = "integration")]
fn seed_amplicon_run(prep_sample_idx: i64, ticket: i64) {
    let (_staging, payload) = amplicon_membership_payload(prep_sample_idx, 1, ticket);
    let data_path = crate::test_catalog::data_path();
    let conn = attached_writer(&crate::test_catalog::connstr(), &data_path);
    register_files(
        &|| Ok(&conn),
        &test_locks(),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .unwrap();
}

/// Writer 0 replaces a run the lake holds while 8 others insert new runs into
/// the same table, released together, `rounds` times; the COMMITs they lost in all.
#[cfg(feature = "integration")]
fn lost_beside_new_runs(base: i64, rounds: i64, locks: &[LakeLocks]) -> u32 {
    seed_amplicon_run(base, base);
    let mut lost = 0;
    for round in 0..rounds {
        let first = base + 1 + round * 10;
        let mut payloads = vec![amplicon_membership_payload(base, 1, first)];
        payloads.extend((1..9).map(|i| amplicon_membership_payload(first + i, 1, first + i)));
        let outcomes = register_together(&payloads, locks);
        for (i, outcome) in outcomes.iter().enumerate() {
            let registration = outcome
                .as_ref()
                .unwrap_or_else(|e| panic!("round {round} writer {i}: {e:?}"));
            assert_eq!(
                registration.replaced.is_empty(),
                i != 0,
                "round {round} writer {i}: replaced {:?}",
                registration.replaced
            );
            lost += registration.attempt;
        }
    }
    lost
}

/// A registration that replaces a run and those inserting new runs into its table
/// all hold the global lock, so none loses a COMMIT; without it, they do.
///
/// Measured locally (10 cores, Postgres 17 in Docker): every one of 24 rounds
/// without the lock lost 12 to 26 COMMITs, and none of 40 rounds with it lost one,
/// so one locked round and two unlocked rounds tell the locked writers
/// from the unlocked ones.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_replace_beside_new_runs_of_its_table_loses_no_commit() {
    prepare_amplicon_and_assembly_tables();
    let base = 978_000_000 + (std::process::id() as i64 % 1000) * 1000;

    let lost = lost_beside_new_runs(base, 1, &locks_per_writer(9, LakeLocks::new));
    assert_eq!(lost, 0, "writers under the global lock lost {lost} COMMITs");

    let lost = lost_beside_new_runs(
        base + 500,
        2,
        &locks_per_writer(9, LakeLocks::without_global_lock),
    );
    assert!(lost > 0, "a replace beside 8 new runs lost no COMMIT");
}

/// Writers in one process share its two lock sessions: replaces and
/// new runs, more of them than there are sessions, all register.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn writers_sharing_one_process_lake_locks_all_register() {
    prepare_amplicon_and_assembly_tables();
    let base = 980_000_000 + (std::process::id() as i64 % 1000) * 1000;
    seed_amplicon_run(base, base);
    seed_amplicon_run(base + 1, base + 1);
    // Two replaces, of the two seeded runs, and four new runs.
    let payloads: Vec<_> = (0..6)
        .map(|i| amplicon_membership_payload(base + i, 1, base + 10 + i))
        .collect();
    let shared = [LakeLocks::new(crate::test_catalog::connstr())];
    let outcomes = register_together(&payloads, &shared);
    for (i, outcome) in outcomes.iter().enumerate() {
        let registration = outcome
            .as_ref()
            .unwrap_or_else(|e| panic!("writer {i}: {e:?}"));
        assert_eq!(registration.attempt, 0, "writer {i} lost a COMMIT");
        assert_eq!(registration.replaced.is_empty(), i >= 2, "writer {i}");
    }
}

/// A session's waits share one budget: time spent waiting for a lock session
/// leaves less for the global lock.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_sessions_waits_end_at_one_budget() {
    use std::time::{Duration, Instant};
    let connstr = crate::test_catalog::connstr();
    let global_holder = LakeLocks::new(connstr.clone());
    let mut holding_global = global_holder.session("the global holder").unwrap();
    holding_global.lock_global().unwrap();

    let budget = Duration::from_millis(800);
    let release_sessions_after = Duration::from_millis(500);
    let waiter = LakeLocks::with_budget(connstr, budget);
    // Every lock session of the waiter's process is taken.
    let taken: Vec<_> = (0..crate::lake_locks::LOCK_SESSIONS)
        .map(|_| waiter.session("a session holder").unwrap())
        .collect();
    let started = Instant::now();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(release_sessions_after);
            drop(taken);
        });
        let mut session = waiter.session("the waiter").unwrap();
        assert!(started.elapsed() >= release_sessions_after);
        let refused = session
            .lock_global()
            .expect_err("got the global lock while it was held");
        assert_eq!(refused.code(), tonic::Code::Unavailable);
    });
    // The global wait used the rest of the budget, and no more.
    let elapsed = started.elapsed();
    assert!(
        elapsed >= budget - Duration::from_millis(100)
            && elapsed < budget + Duration::from_millis(400),
        "the waits took {elapsed:?} on a budget of {budget:?}"
    );
    drop(holding_global);
}

/// Postgres releases the lock when the session's backend ends: another session
/// takes it at once.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_lock_is_released_when_its_session_backend_ends() {
    let connstr = crate::test_catalog::connstr();
    let locks = LakeLocks::new(connstr.clone());
    let mut session = locks.session("the test session").unwrap();
    session.lock_global().unwrap();

    let pid = session.backend_pid();
    let killer =
        crate::lake_locks::open_lock_connection(&connstr, std::time::Duration::from_secs(5))
            .unwrap();
    let ended: bool = killer
        .query_row(
            &format!(
                "SELECT ended FROM postgres_query('lock_session', \
                 'SELECT pg_terminate_backend({pid}) AS ended')"
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(ended, "the session's backend was not ended");

    let next = LakeLocks::with_budget(connstr, std::time::Duration::from_millis(500));
    let mut taker = next.session("the next taker").unwrap();
    taker.lock_global().expect("the lock was not released");
}

/// A lock session asks the catalog server for the keepalives that end it when
/// its data plane can no longer be reached.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_lock_session_sets_its_server_keepalives() {
    let conn = crate::lake_locks::open_lock_connection(
        &crate::test_catalog::connstr(),
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    let setting = |name: &str| -> String {
        conn.query_row(
            &format!(
                "SELECT v FROM postgres_query('lock_session', \
                 'SELECT current_setting(''{name}'') AS v')"
            ),
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert_eq!(setting("tcp_keepalives_idle"), "30");
    assert_eq!(setting("tcp_keepalives_interval"), "10");
    assert_eq!(setting("tcp_keepalives_count"), "3");
}

/// A lock session keeps the lock past an `idle_in_transaction_session_timeout`
/// set on the catalog's database, while it sits idle in its transaction.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_lock_session_outlasts_an_idle_in_transaction_timeout() {
    let connstr = crate::test_catalog::connstr();
    let admin = duckdb::Connection::open_in_memory().unwrap();
    admin
        .execute_batch(&format!(
            "LOAD postgres; ATTACH '{connstr}' AS admin (TYPE postgres);"
        ))
        .unwrap();
    let database: String = admin
        .query_row(
            "SELECT db FROM postgres_query('admin', 'SELECT current_database() AS db')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let alter = |value: &str| {
        admin.execute_batch(&format!(
            "CALL postgres_execute('admin', \
             'ALTER DATABASE \"{database}\" {value}');"
        ))
    };
    struct Reset<F: Fn(&str) -> duckdb::Result<()>>(F);
    impl<F: Fn(&str) -> duckdb::Result<()>> Drop for Reset<F> {
        fn drop(&mut self) {
            if let Err(e) = (self.0)("RESET idle_in_transaction_session_timeout") {
                eprintln!("could not reset idle_in_transaction_session_timeout: {e}");
            }
        }
    }
    alter("SET idle_in_transaction_session_timeout = ''500ms''").unwrap();
    let _reset = Reset(alter);

    let locks = LakeLocks::new(connstr.clone());
    let mut session = locks.session("the idle holder").unwrap();
    session.lock_global().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let other = LakeLocks::with_budget(connstr, std::time::Duration::from_millis(300));
    let mut taker = other.session("another writer").unwrap();
    taker
        .lock_global()
        .expect_err("the idle-in-transaction timeout ended the holder's session");
    drop(session);
}

/// A staged `amplicon_sequence` file holding `rows` as `(feature_idx, sequence)`.
/// The hash is a function of the feature, as the producer's canonical hash is.
#[cfg(feature = "integration")]
fn amplicon_sequence_payload(
    rows: &[(i64, &str)],
    ticket: i64,
) -> (tempfile::TempDir, auth::ActionPayload) {
    let staging = tempfile::tempdir().unwrap();
    let values = rows
        .iter()
        .map(|(feature_idx, sequence)| format!("({feature_idx}, '{sequence}')"))
        .collect::<Vec<_>>()
        .join(", ");
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT f::BIGINT AS feature_idx, md5(f::VARCHAR)::UUID AS sequence_hash, \
                    length(s)::BIGINT AS sequence_length_bp, s AS sequence \
                   FROM (VALUES {values}) AS t(f, s)) \
             TO '{}' (FORMAT PARQUET)",
            staging.path().join("amplicon_sequence.parquet").display()
        ))
        .unwrap();
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files: [(
            "amplicon_sequence.parquet".to_string(),
            "amplicon_sequence".to_string(),
        )]
        .into_iter()
        .collect(),
        work_ticket_idx: ticket,
    };
    (staging, payload)
}

/// `features`' `amplicon_sequence` rows, ordered.
#[cfg(feature = "integration")]
fn amplicon_sequences(conn: &Connection, features: &[i64]) -> Vec<(i64, Option<String>)> {
    conn.prepare(&format!(
        "SELECT feature_idx, sequence FROM qiita_lake.amplicon_sequence \
         WHERE feature_idx IN ({}) ORDER BY ALL",
        sql_i64_list(features)
    ))
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

/// A later load of a stored ASV, on the other strand, keeps the stored sequence
/// and adds only the ASVs the lake does not hold; a replay of that registration
/// writes nothing more. The copied file does not stay in the lake.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_later_load_of_a_stored_asv_keeps_the_stored_strand() {
    prepare_amplicon_and_assembly_tables();
    let (stored, added): (i64, i64) = (975_001, 975_002);
    let ticket: i64 = 975_000_000 + std::process::id() as i64 * 10;
    let data_path = crate::test_catalog::data_path();
    let conn = attached_writer(&crate::test_catalog::connstr(), &data_path);
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.amplicon_sequence WHERE feature_idx IN ({stored}, {added})"
    ))
    .unwrap();
    let register = |payload: &auth::ActionPayload| {
        register_files_with(&conn, &data_path, std::path::Path::new("/"), payload)
            .expect("register_files failed")
    };
    let (_first, payload) = amplicon_sequence_payload(&[(stored, "AAAC")], ticket);
    register(&payload);

    let data_files = || -> i64 {
        conn.query_row(
            "SELECT count(*) FROM ducklake_list_files('qiita_lake', 'amplicon_sequence')",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let files_before = data_files();
    let (_later, payload) =
        amplicon_sequence_payload(&[(stored, "GTTT"), (added, "CCCC")], ticket + 1);
    let later = register(&payload);
    // The one new row is written to a data file, not inlined in the catalog.
    assert_eq!(data_files(), files_before + 1);
    let replay = register(&payload);

    assert!(later.replaced.is_empty(), "{:?}", later.replaced);
    assert_eq!(replay.registered, later.registered);
    assert!(!std::path::Path::new(&later.registered[0]).exists());
    assert_eq!(
        amplicon_sequences(&conn, &[stored, added]),
        vec![
            (stored, Some("AAAC".to_string())),
            (added, Some("CCCC".to_string()))
        ]
    );
}

/// A stored ASV with no sequence, as an amplicon run from before sequences were
/// stored inline left it, is replaced by a later load that carries it.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_later_load_replaces_a_stored_asv_without_a_sequence() {
    prepare_amplicon_and_assembly_tables();
    let (repaired, untouched): (i64, i64) = (976_001, 976_002);
    let ticket: i64 = 976_000_000 + std::process::id() as i64 * 10;
    let data_path = crate::test_catalog::data_path();
    let conn = attached_writer(&crate::test_catalog::connstr(), &data_path);
    // The table as an older lake holds it: created without `sequence`, which the
    // data plane then adds at boot.
    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS qiita_lake.amplicon_sequence; \
         CREATE TABLE qiita_lake.amplicon_sequence ( \
             feature_idx BIGINT NOT NULL, sequence_hash UUID NOT NULL, \
             sequence_length_bp BIGINT NOT NULL); \
         INSERT INTO qiita_lake.amplicon_sequence \
         SELECT f, md5(f::VARCHAR)::UUID, 4 FROM (VALUES ({repaired}), ({untouched})) AS t(f);"
    ))
    .unwrap();
    ducklake::ensure_amplicon_tables(&conn).unwrap();
    let (_staging, payload) = amplicon_sequence_payload(&[(repaired, "GTTT")], ticket);

    let registration = register_files_with(&conn, &data_path, std::path::Path::new("/"), &payload)
        .expect("register_files failed");

    assert_eq!(
        registration.replaced,
        BTreeMap::from([("amplicon_sequence", 1)])
    );
    assert_eq!(
        amplicon_sequences(&conn, &[repaired, untouched]),
        vec![(repaired, Some("GTTT".to_string())), (untouched, None)]
    );
}

/// A registration that only copies `amplicon_sequence` rows in takes the lake lock:
/// while another session holds it, the registration times out and its file goes
/// back to staging, with no row written.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn an_amplicon_sequence_registration_waits_for_the_lake_lock() {
    prepare_amplicon_and_assembly_tables();
    let feature: i64 = 978_001;
    let ticket: i64 = 978_000_000 + std::process::id() as i64 * 10;
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = attached_writer(&connstr, &data_path);
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.amplicon_sequence WHERE feature_idx = {feature}"
    ))
    .unwrap();
    let (staging, payload) = amplicon_sequence_payload(&[(feature, "AAAC")], ticket);

    let holder = LakeLocks::new(connstr.clone());
    let mut held = holder.session("the test holder").unwrap();
    held.lock_global().unwrap();
    let refused = register_files(
        &|| Ok(&conn),
        &LakeLocks::with_budget(connstr, std::time::Duration::from_millis(500)),
        &data_path,
        std::path::Path::new("/"),
        &payload,
    )
    .expect_err("an amplicon_sequence registration ran without the lake lock");
    drop(held);

    assert_eq!(
        refused.code(),
        tonic::Code::Unavailable,
        "{}",
        refused.message()
    );
    assert!(
        refused.message().contains("moved back to staging"),
        "{}",
        refused.message()
    );
    assert!(staging.path().join("amplicon_sequence.parquet").exists());
    assert_eq!(amplicon_sequences(&conn, &[feature]), vec![]);
}

/// A sylph profile staged for registration: one row per genome in `genomes`, for
/// one `(prep_sample_idx, processing_idx)` run.
#[cfg(feature = "integration")]
fn sylph_profile_payload(
    prep_sample_idx: i64,
    processing_idx: i64,
    genomes: &[i64],
    ticket: i64,
) -> (tempfile::TempDir, auth::ActionPayload) {
    let staging = tempfile::tempdir().unwrap();
    let values = genomes
        .iter()
        .map(|g| format!("({g}::BIGINT)"))
        .collect::<Vec<_>>()
        .join(", ");
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT {prep_sample_idx}::BIGINT AS prep_sample_idx, \
                    {processing_idx}::BIGINT AS processing_idx, g AS genome_idx, \
                    50.0::DOUBLE AS sequence_abundance, 50.0::DOUBLE AS taxonomic_abundance, \
                    0.99::DOUBLE AS adjusted_ani, 0.98::DOUBLE AS naive_ani, \
                    3.0::DOUBLE AS eff_cov, NULL::BIGINT AS kmers_reassigned \
                    FROM (VALUES {values}) t(g)) \
             TO '{}' (FORMAT PARQUET)",
            staging.path().join("sylph_profile.parquet").display()
        ))
        .unwrap();
    let payload = auth::ActionPayload {
        action: "register_files".to_string(),
        staging_dir: staging.path().to_str().unwrap().to_string(),
        files: [(
            "sylph_profile.parquet".to_string(),
            "sylph_profile".to_string(),
        )]
        .into_iter()
        .collect(),
        work_ticket_idx: ticket,
    };
    (staging, payload)
}

/// A sylph run registered again replaces its own rows, keyed on
/// `(prep_sample_idx, processing_idx)`: the second registration's genomes stand
/// in for the first's, and another run of the same prep_sample keeps its rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_sylph_profile_re_registration_replaces_its_run() {
    let data_path = crate::test_catalog::data_path();
    let conn = attached_writer(&crate::test_catalog::connstr(), &data_path);
    ducklake::ensure_sylph_tables(&conn).unwrap();
    ducklake::ensure_registered_file_table(&conn).unwrap();
    let prep = 979_000_000 + (std::process::id() as i64 % 1000) * 10;
    let register = |payload: &auth::ActionPayload| {
        register_files(
            &|| Ok(&conn),
            &test_locks(),
            &data_path,
            std::path::Path::new("/"),
            payload,
        )
        .unwrap()
    };
    let (_a, first) = sylph_profile_payload(prep, 1, &[10, 20, 30], prep);
    let (_b, other_run) = sylph_profile_payload(prep, 2, &[10], prep + 1);
    let (_c, again) = sylph_profile_payload(prep, 1, &[20, 40], prep + 2);
    register(&first);
    register(&other_run);
    register(&again);
    let genomes = |processing_idx: i64| -> Vec<i64> {
        let mut stmt = conn
            .prepare(
                "SELECT genome_idx FROM qiita_lake.sylph_profile \
                 WHERE prep_sample_idx = ? AND processing_idx = ? ORDER BY genome_idx",
            )
            .unwrap();
        stmt.query_map(duckdb::params![prep, processing_idx], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    assert_eq!(genomes(1), vec![20, 40]);
    assert_eq!(genomes(2), vec![10]);
}

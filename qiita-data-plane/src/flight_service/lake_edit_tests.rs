//! Unit tests for [`super`].

use super::*;
use crate::flight_service::test_support::unattached_writer;

#[cfg(feature = "integration")]
use duckdb::Connection;

#[cfg(feature = "integration")]
use crate::ducklake;
#[cfg(feature = "integration")]
use crate::flight_service::test_support::{
    attached_writer, catalog_that_loses_a_commit_answer, setup_full_lake,
};

/// Orphan-only sequence deletion: a feature owned by another reference
/// keeps its sequence; a feature owned only by the deleted reference loses
/// it. Reference-scoped tables (membership, taxonomy) drop fully.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_reference_drops_orphans_keeps_shared() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);

    // Unique ids so leftover rows never collide with other tests.
    let ref_a: i64 = 910_000;
    let ref_b: i64 = 910_001;
    let shared: i64 = 910_010; // claimed by ref_a AND ref_b
    let orphan: i64 = 910_011; // claimed by ref_a only

    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_membership VALUES \
             ({ref_a}, {shared}), ({ref_a}, {orphan}), ({ref_b}, {shared});
         INSERT INTO qiita_lake.reference_sequences VALUES \
             ({shared}, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, 4), \
             ({orphan}, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a22'::UUID, 5);
         INSERT INTO qiita_lake.reference_taxonomy (reference_idx, feature_idx, domain) VALUES \
             ({ref_a}, {shared}, 'd__Bacteria'), ({ref_a}, {orphan}, 'd__Bacteria');"
    ))
    .unwrap();

    let counts = delete_reference(&attached_writer(&connstr, &data_path), ref_a)
        .expect("delete_reference failed");
    assert_eq!(counts["sequences_deleted"], 1, "only the orphan sequence");
    assert_eq!(counts["membership_deleted"], 2, "both ref_a memberships");
    assert_eq!(counts["taxonomy_deleted"], 2);

    let remaining_seq = |feature: i64| -> i64 {
        conn.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_sequences WHERE feature_idx = {feature}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(
        remaining_seq(shared),
        1,
        "shared feature keeps its sequence"
    );
    assert_eq!(remaining_seq(orphan), 0, "orphan feature sequence deleted");

    let ref_a_membership: i64 = conn
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership WHERE reference_idx = {ref_a}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ref_a_membership, 0);
    let ref_b_membership: i64 = conn
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership WHERE reference_idx = {ref_b}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ref_b_membership, 1, "ref_b membership untouched");

    // Best-effort cleanup of the surviving shared rows.
    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {ref_b};
         DELETE FROM qiita_lake.reference_sequences WHERE feature_idx = {shared};"
    ));
}

/// A reference delete deletes the placement runs on its builds, in every placement
/// table, and leaves another reference's placement of the same assembly run alone.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_reference_deletes_its_placements_only() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);

    let (ref_a, ref_b): (i64, i64) = (912_000, 912_001);
    let prep_sample: i64 = 912_010;
    let assembly: i64 = 912_020;
    // One placement processing per reference, of the same assembly run.
    let (placement_a, placement_b): (i64, i64) = (912_030, 912_031);
    for (reference, placement) in [(ref_a, placement_a), (ref_b, placement_b)] {
        conn.execute_batch(&format!(
            "INSERT INTO qiita_lake.placement_run VALUES \
                 ({prep_sample}, {placement}, {assembly}, {reference}, MAP {{}}, 'fp', 1, now());
             INSERT INTO qiita_lake.placement_contig_status VALUES \
                 ({prep_sample}, {placement}, 1, 9, 'MAG', true, 1);
             INSERT INTO qiita_lake.placement_contig VALUES \
                 ({prep_sample}, {placement}, 1, 7, -1.0, 1.0, 0.1, 0.2, 0.3);
             INSERT INTO qiita_lake.placement_genome_filter VALUES \
                 ({prep_sample}, {placement}, 9, 1, 0.5, 0.5, true);
             INSERT INTO qiita_lake.placement_genome_status VALUES \
                 ({prep_sample}, {placement}, 9, true, false, 7);
             INSERT INTO qiita_lake.placement_genome VALUES \
                 ({prep_sample}, {placement}, 9, 7, -1.0, 1.0, 0.1, 0.2, 0.3);"
        ))
        .unwrap();
    }

    let counts = delete_reference(&attached_writer(&connstr, &data_path), ref_a)
        .expect("delete_reference failed");
    assert_eq!(
        counts["subject_placements_deleted"],
        ducklake::PLACEMENT_TABLES.len(),
        "one row of each placement table"
    );
    for table in ducklake::PLACEMENT_TABLES {
        let left = |placement: i64| -> i64 {
            conn.query_row(
                &format!(
                    "SELECT count(*) FROM qiita_lake.{table} \
                     WHERE prep_sample_idx = {prep_sample} AND processing_idx = {placement}"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(
            left(placement_a),
            0,
            "{table}: reference A's placement deleted"
        );
        assert_eq!(
            left(placement_b),
            1,
            "{table}: reference B's placement kept"
        );
    }

    let cleanup: String = ducklake::PLACEMENT_TABLES
        .iter()
        .map(|t| format!("DELETE FROM qiita_lake.{t} WHERE prep_sample_idx = {prep_sample};"))
        .collect();
    let _ = conn.execute_batch(&cleanup);
}

/// A reference delete whose COMMIT answer is lost succeeds and reports the rows
/// it deleted, rather than the zeros a re-run of the deletes would count.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_reference_whose_commit_answer_is_lost_reports_what_it_deleted() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);
    let ref_idx: i64 = 911_000;
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_membership VALUES ({ref_idx}, 911010), ({ref_idx}, 911011);"
    ))
    .unwrap();
    let (proxied, cut) = catalog_that_loses_a_commit_answer(&connstr);

    let counts = delete_reference(&attached_writer(&proxied, &data_path), ref_idx)
        .expect("a reference delete whose COMMIT answer was lost failed");

    assert!(cut.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(counts["membership_deleted"], 2);
    let left: i64 = conn
        .query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership WHERE reference_idx = {ref_idx}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
}

/// `delete_read_mask_block` deletes EXACTLY one block's footprint: the
/// per-member residual keeps a split prep_sample's sibling-block sub-range, the
/// `mask_idx` scope keeps a different mask's rows for the same prep_sample, and a
/// re-delete is an idempotent 0-row noop (the self-cleaning re-run guarantee).
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_read_mask_block_deletes_footprint_only() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_read_tables(&conn).unwrap();

    // Unique ids so leftover rows never collide with other serial tests.
    let mask_a: i64 = 940_000;
    let mask_b: i64 = 940_001;
    let prep_a: i64 = 940_010;
    let prep_b: i64 = 940_011;

    // mask_a/prep_a is a SPLIT prep_sample: block 1 owns seq 100-101, block 2 owns
    // seq 102-103. mask_a/prep_b (seq 200-201) is whole in block 1. mask_b's
    // row for prep_a (seq 100) is a different filtering identity.
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.read_mask WHERE mask_idx IN ({mask_a}, {mask_b});
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason) VALUES \
             ({mask_a}, {prep_a}, 100, 'pass'), \
             ({mask_a}, {prep_a}, 101, 'pass'), \
             ({mask_a}, {prep_a}, 102, 'pass'), \
             ({mask_a}, {prep_a}, 103, 'pass'), \
             ({mask_a}, {prep_b}, 200, 'pass'), \
             ({mask_a}, {prep_b}, 201, 'pass'), \
             ({mask_b}, {prep_a}, 100, 'pass');"
    ))
    .unwrap();

    // Block 1's footprint: prep_a[100,101] (its half of the split) + prep_b
    // whole. block_min=100, block_max=201 spans prep_a's 102-103 too, so the
    // per-member residual is what keeps block 2's sub-range intact.
    let members = vec![
        auth::BlockReadMember {
            prep_sample_idx: prep_a,
            sequence_idx_start: 100,
            sequence_idx_stop: 101,
        },
        auth::BlockReadMember {
            prep_sample_idx: prep_b,
            sequence_idx_start: 200,
            sequence_idx_stop: 201,
        },
    ];

    let first = delete_read_mask_block(&attached_writer(&connstr, &data_path), mask_a, &members)
        .expect("delete_read_mask_block failed");
    assert_eq!(
        first["rows_deleted"], 4,
        "block 1's 4 footprint rows deleted"
    );
    assert_eq!(first["mask_idx"], mask_a);

    let count = |mask: i64, prep: i64| -> i64 {
        conn.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.read_mask \
                 WHERE mask_idx = {mask} AND prep_sample_idx = {prep}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    // Block 2's sub-range of the split prep_sample survives (the per-member residual).
    assert_eq!(
        count(mask_a, prep_a),
        2,
        "prep_a 102-103 (block 2) untouched"
    );
    // prep_b's whole prep_sample was in block 1 — fully deleted.
    assert_eq!(count(mask_a, prep_b), 0, "prep_b fully deleted");
    // The different mask's row for the same prep_sample is out of scope.
    assert_eq!(count(mask_b, prep_a), 1, "mask_b untouched");

    // Idempotency: re-deleting the same footprint removes nothing.
    let second = delete_read_mask_block(&attached_writer(&connstr, &data_path), mask_a, &members)
        .expect("idempotent re-delete failed");
    assert_eq!(second["rows_deleted"], 0, "second delete removes nothing");

    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.read_mask WHERE mask_idx IN ({mask_a}, {mask_b});"
    ));
}

/// `delete_alignment_block` deletes EXACTLY one block's footprint from every
/// `ALIGNMENT_DELETE_TABLES` table: the per-member residual keeps a split
/// prep_sample's sibling-block sub-range, the `alignment_idx` scope keeps a
/// different alignment's rows for the same prep_sample, ALL of a read's rows go
/// (multiplicity — a read with two feature_idx rows loses both), and a
/// re-delete is an idempotent 0-row noop. The alignment twin of
/// `delete_read_mask_block_deletes_footprint_only`.
///
/// The side table gets a row in each of the four regions the footprint
/// distinguishes — inside block 1, inside block 2 (still within the coarse
/// `BETWEEN` span), a second prep_sample inside block 1, and a different
/// alignment_idx — so the one clause is shown to select the same reads there
/// as in `alignment`.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_alignment_block_deletes_footprint_only() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_alignment_tables(&conn).unwrap();

    // Unique ids so leftover rows never collide with other serial tests.
    let align_a: i64 = 960_200;
    let align_b: i64 = 960_201;
    let prep_a: i64 = 960_210;
    let prep_b: i64 = 960_211;

    // align_a/prep_a is a SPLIT prep_sample: block 1 owns seq 100-101, block 2 owns
    // seq 102-103. seq 100 has TWO rows (feature 10 + 11 — a read aligned to
    // two shards' features), exercising the feature_idx-agnostic multiplicity
    // delete. align_a/prep_b (seq 200-201) is whole in block 1. align_b's row
    // for prep_a (seq 100) is a different align-config identity.
    //
    // The side table is one row per origin-spanning READ, so it has no
    // multiplicity twin for seq 100. Identity columns only, as in
    // `delete_alignment_drops_target_idempotently`.
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.alignment WHERE alignment_idx IN ({align_a}, {align_b});
         DELETE FROM qiita_lake.alignment_origin_spanning \
             WHERE alignment_idx IN ({align_a}, {align_b});
         INSERT INTO qiita_lake.alignment \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx) VALUES \
             ({align_a}, {prep_a}, 100, 10), \
             ({align_a}, {prep_a}, 100, 11), \
             ({align_a}, {prep_a}, 101, 10), \
             ({align_a}, {prep_a}, 102, 10), \
             ({align_a}, {prep_a}, 103, 10), \
             ({align_a}, {prep_b}, 200, 10), \
             ({align_a}, {prep_b}, 201, 10), \
             ({align_b}, {prep_a}, 100, 10);
         INSERT INTO qiita_lake.alignment_origin_spanning \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx) VALUES \
             ({align_a}, {prep_a}, 100, 10), \
             ({align_a}, {prep_a}, 103, 10), \
             ({align_a}, {prep_b}, 200, 10), \
             ({align_b}, {prep_a}, 100, 10);"
    ))
    .unwrap();

    // Block 1's footprint: prep_a[100,101] (its half of the split) + prep_b
    // whole. block_min=100, block_max=201 spans prep_a's 102-103 too, so the
    // per-member residual is what keeps block 2's sub-range intact.
    let members = vec![
        auth::BlockReadMember {
            prep_sample_idx: prep_a,
            sequence_idx_start: 100,
            sequence_idx_stop: 101,
        },
        auth::BlockReadMember {
            prep_sample_idx: prep_b,
            sequence_idx_start: 200,
            sequence_idx_stop: 201,
        },
    ];

    let first = delete_alignment_block(&attached_writer(&connstr, &data_path), align_a, &members)
        .expect("delete_alignment_block failed");
    // 3 rows for prep_a[100,101] (two at seq 100 + one at 101) + 2 for prep_b.
    assert_eq!(
        first["rows_deleted"], 5,
        "block 1's 5 footprint rows deleted"
    );
    assert_eq!(first["alignment_idx"], align_a);

    let count = |table: &str, align: i64, prep: i64| -> i64 {
        conn.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.{table} \
                 WHERE alignment_idx = {align} AND prep_sample_idx = {prep}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    // Block 2's sub-range of the split prep_sample survives (the per-member residual).
    assert_eq!(
        count("alignment", align_a, prep_a),
        2,
        "prep_a 102-103 (block 2) untouched"
    );
    // prep_b's whole prep_sample was in block 1 — fully deleted.
    assert_eq!(
        count("alignment", align_a, prep_b),
        0,
        "prep_b fully deleted"
    );
    // The different alignment's row for the same prep_sample is out of scope.
    assert_eq!(count("alignment", align_b, prep_a), 1, "align_b untouched");

    // The same three properties on the side table. prep_a's surviving row is
    // seq 103 — inside the coarse BETWEEN 100 AND 201 span, so only the
    // per-member residual keeps it.
    assert_eq!(
        count("alignment_origin_spanning", align_a, prep_a),
        1,
        "prep_a 103 (block 2) evidence untouched"
    );
    assert_eq!(
        count("alignment_origin_spanning", align_a, prep_b),
        0,
        "prep_b evidence fully deleted"
    );
    assert_eq!(
        count("alignment_origin_spanning", align_b, prep_a),
        1,
        "align_b evidence untouched"
    );

    // Idempotency: re-deleting the same footprint removes nothing.
    let second = delete_alignment_block(&attached_writer(&connstr, &data_path), align_a, &members)
        .expect("idempotent re-delete failed");
    assert_eq!(second["rows_deleted"], 0, "second delete removes nothing");

    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.alignment WHERE alignment_idx IN ({align_a}, {align_b});
         DELETE FROM qiita_lake.alignment_origin_spanning \
             WHERE alignment_idx IN ({align_a}, {align_b});"
    ));
}

/// `delete_alignment_sample` deletes EXACTLY one `(alignment_idx,
/// prep_sample_idx)` pair's rows from every `ALIGNMENT_DELETE_TABLES` table.
/// Both halves of the pair are pinned: a sibling prep_sample under the SAME
/// alignment_idx survives (so the delete is not keyed on alignment_idx alone), and the
/// target prep_sample's rows under a DIFFERENT alignment_idx survive (so it is not
/// keyed on prep_sample_idx alone). All of a read's rows go regardless of
/// feature_idx, and a prep_sample with no rows deletes an idempotent 0.
///
/// Every one of those regions is seeded in the side table too, so the one
/// clause is shown to select the same rows there as in `alignment`.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_alignment_sample_deletes_the_pair_only() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_alignment_tables(&conn).unwrap();

    // Unique ids so leftover rows never collide with other serial tests.
    let align_a: i64 = 960_300;
    let align_b: i64 = 960_301;
    let prep_a: i64 = 960_310;
    let prep_b: i64 = 960_311;
    // A prep_sample that never registered rows — the idempotent-zero case.
    let prep_empty: i64 = 960_312;

    // align_a/prep_a is the target: seq 100 has TWO rows (feature 10 + 11 — a
    // read aligned to two shards' features), exercising the feature_idx-agnostic
    // multiplicity delete. align_a/prep_b is a sibling prep_sample under the same
    // align-config identity; align_b/prep_a is the same prep_sample under a different
    // one. Identity columns only, as in the other `delete_alignment_*` tests.
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.alignment WHERE alignment_idx IN ({align_a}, {align_b});
         DELETE FROM qiita_lake.alignment_origin_spanning \
             WHERE alignment_idx IN ({align_a}, {align_b});
         INSERT INTO qiita_lake.alignment \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx) VALUES \
             ({align_a}, {prep_a}, 100, 10), \
             ({align_a}, {prep_a}, 100, 11), \
             ({align_a}, {prep_a}, 101, 10), \
             ({align_a}, {prep_b}, 200, 10), \
             ({align_a}, {prep_b}, 201, 10), \
             ({align_b}, {prep_a}, 100, 10);
         INSERT INTO qiita_lake.alignment_origin_spanning \
             (alignment_idx, prep_sample_idx, sequence_idx, feature_idx) VALUES \
             ({align_a}, {prep_a}, 100, 10), \
             ({align_a}, {prep_b}, 200, 10), \
             ({align_b}, {prep_a}, 100, 10);"
    ))
    .unwrap();

    let first = delete_alignment_sample(&attached_writer(&connstr, &data_path), align_a, prep_a)
        .expect("delete_alignment_sample failed");
    // Three rows: two at seq 100 (multiplicity) + one at 101.
    assert_eq!(first["rows_deleted"], 3, "the pair's 3 rows deleted");
    assert_eq!(first["alignment_idx"], align_a);

    let count = |table: &str, align: i64, prep: i64| -> i64 {
        conn.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.{table} \
                 WHERE alignment_idx = {align} AND prep_sample_idx = {prep}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(count("alignment", align_a, prep_a), 0, "the pair is gone");
    assert_eq!(
        count("alignment", align_a, prep_b),
        2,
        "a sibling prep_sample under the SAME alignment survives"
    );
    assert_eq!(
        count("alignment", align_b, prep_a),
        1,
        "the SAME prep_sample under a different alignment survives"
    );

    // The same three properties on the side table.
    assert_eq!(
        count("alignment_origin_spanning", align_a, prep_a),
        0,
        "the pair's evidence is gone"
    );
    assert_eq!(
        count("alignment_origin_spanning", align_a, prep_b),
        1,
        "the sibling prep_sample's evidence survives"
    );
    assert_eq!(
        count("alignment_origin_spanning", align_b, prep_a),
        1,
        "the other alignment's evidence survives"
    );

    // Idempotency: re-deleting the now-empty pair is success with 0 rows.
    let second = delete_alignment_sample(&attached_writer(&connstr, &data_path), align_a, prep_a)
        .expect("idempotent re-delete failed");
    assert_eq!(second["rows_deleted"], 0, "second delete removes nothing");

    // A prep_sample that never registered rows is the same 0-row success.
    let never =
        delete_alignment_sample(&attached_writer(&connstr, &data_path), align_a, prep_empty)
            .expect("delete of a prep_sample with no rows failed");
    assert_eq!(
        never["rows_deleted"], 0,
        "a prep_sample with no rows deletes 0"
    );

    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.alignment WHERE alignment_idx IN ({align_a}, {align_b});
         DELETE FROM qiita_lake.alignment_origin_spanning \
             WHERE alignment_idx IN ({align_a}, {align_b});"
    ));
}

/// An empty prep_sample set short-circuits: zero counts, no catalog touched
/// (so this needs no DuckLake — runs in the pure-unit tier). Guards against
/// emitting an invalid `IN ()` clause.
#[test]
fn delete_pool_reads_empty_set_is_zero_count_noop() {
    let counts = delete_pool_reads(&unattached_writer(), &[])
        .expect("empty-set delete should succeed without touching the catalog");
    assert_eq!(counts["prep_sample_count"], 0);
    assert_eq!(counts["read_rows_deleted"], 0);
    assert_eq!(counts["read_mask_rows_deleted"], 0);
}

/// `delete_pool_reads` drops exactly the target prep_samples' `read` and
/// `read_mask` rows, leaves another pool's prep_sample untouched, and is
/// idempotent: a second delete of the same set succeeds and reports 0 rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn delete_pool_reads_drops_target_idempotently() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_read_tables(&conn).unwrap();

    // Unique ids so leftover rows never collide with other serial tests.
    // prep_a / prep_b belong to the deleted pool; prep_other to another.
    let prep_a: i64 = 940_000;
    let prep_b: i64 = 940_001;
    let prep_other: i64 = 940_002;
    let mask: i64 = 940_010;

    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.read WHERE prep_sample_idx IN ({prep_a}, {prep_b}, {prep_other});
         DELETE FROM qiita_lake.read_mask WHERE prep_sample_idx IN ({prep_a}, {prep_b}, {prep_other});
         INSERT INTO qiita_lake.read (prep_sample_idx, sequence_idx, read_id, sequence1) VALUES \
             ({prep_a}, 1, 'r1', 'ACGT'), \
             ({prep_a}, 2, 'r2', 'TTTT'), \
             ({prep_b}, 3, 'r3', 'GGGG'), \
             ({prep_other}, 4, 'r4', 'CCCC');
         INSERT INTO qiita_lake.read_mask \
             (mask_idx, prep_sample_idx, sequence_idx, reason) VALUES \
             ({mask}, {prep_a}, 1, 'pass'), \
             ({mask}, {prep_b}, 3, 'pass'), \
             ({mask}, {prep_other}, 4, 'pass');"
    ))
    .unwrap();

    let first = delete_pool_reads(&attached_writer(&connstr, &data_path), &[prep_a, prep_b])
        .expect("delete_pool_reads failed");
    assert_eq!(first["prep_sample_count"], 2);
    assert_eq!(first["read_rows_deleted"], 3, "prep_a (2) + prep_b (1)");
    assert_eq!(first["read_mask_rows_deleted"], 2, "prep_a + prep_b masks");

    let read_count = |prep: i64| -> i64 {
        conn.query_row(
            &format!("SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = {prep}"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let mask_count = |prep: i64| -> i64 {
        conn.query_row(
            &format!("SELECT count(*) FROM qiita_lake.read_mask WHERE prep_sample_idx = {prep}"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(read_count(prep_a), 0);
    assert_eq!(read_count(prep_b), 0);
    assert_eq!(read_count(prep_other), 1, "other pool's read untouched");
    assert_eq!(mask_count(prep_other), 1, "other pool's mask untouched");

    // Idempotency: re-deleting the now-empty set is success with 0 rows.
    let second = delete_pool_reads(&attached_writer(&connstr, &data_path), &[prep_a, prep_b])
        .expect("idempotent re-delete failed");
    assert_eq!(second["read_rows_deleted"], 0);
    assert_eq!(second["read_mask_rows_deleted"], 0);

    // Best-effort cleanup of the surviving other-pool rows.
    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.read WHERE prep_sample_idx = {prep_other};
         DELETE FROM qiita_lake.read_mask WHERE prep_sample_idx = {prep_other};"
    ));
}

/// Membership runs both ways. Every `qiita_lake` BASE TABLE scoped by
/// `alignment_idx` is in `ALIGNMENT_DELETE_TABLES`, and every table in the
/// list carries every column a `delete_alignment_*` clause keys on.
///
/// The first direction is the shape query, as in
/// `every_content_addressed_lake_table_is_registered`: an `alignment_idx`
/// column means the rows belong to one align-config identity, so a table added
/// later carrying that column and left off the list would survive the
/// `delete_alignment_block` / `delete_alignment_sample` that clear a
/// prep_sample's rows before a re-run — and the re-run would then write over
/// rows that are still there.
///
/// The second is the columns. `delete_lake_rows` applies ONE clause to every
/// listed table, so a table joining the list without `prep_sample_idx` or
/// `sequence_idx` makes the narrower deletes unrunnable. That is loud rather
/// than silent — DuckDB raises a Binder Error on the missing column and
/// `delete_lake_rows` ROLLBACKs, leaving the leading table's rows intact — so
/// this catches it in CI instead of at the first ticket.
///
/// Views are excluded: `alignment_visible` carries `alignment_idx` from the
/// base table it selects and has no rows of its own.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn alignment_delete_covers_every_alignment_scoped_lake_table() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);

    let mut stmt = conn
        .prepare(
            "SELECT DISTINCT c.table_name FROM duckdb_columns() c \
             JOIN duckdb_tables() t \
               ON t.database_name = c.database_name AND t.table_name = c.table_name \
             WHERE c.database_name = 'qiita_lake' AND c.column_name = 'alignment_idx' \
             ORDER BY c.table_name",
        )
        .unwrap();
    let scoped: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

    assert!(
        !scoped.is_empty(),
        "the shape query matched nothing — it can no longer catch an omission"
    );
    for table in &scoped {
        assert!(
            ALIGNMENT_DELETE_TABLES.contains(&table.as_str()),
            "qiita_lake.{table} is scoped by alignment_idx but absent from \
             ALIGNMENT_DELETE_TABLES, so the delete_alignment_* handlers leave its \
             rows behind; found scoped tables: {scoped:?}"
        );
    }
    assert_eq!(
        ALIGNMENT_DELETE_TABLES.first(),
        Some(&"alignment"),
        "the delete_alignment_* handlers report counts[0] as rows_deleted"
    );

    // The columns the two clauses key on: `delete_alignment_sample` on
    // alignment_idx and prep_sample_idx, `delete_alignment_block` on those plus
    // `block_read_where_clause`'s sequence_idx.
    for table in ALIGNMENT_DELETE_TABLES {
        let mut stmt = conn
            .prepare(
                "SELECT column_name FROM duckdb_columns() \
                 WHERE database_name = 'qiita_lake' AND table_name = ?",
            )
            .unwrap();
        let columns: Vec<String> = stmt
            .query_map([table], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            !columns.is_empty(),
            "qiita_lake.{table} is in ALIGNMENT_DELETE_TABLES but the catalog \
             holds no such table"
        );
        for key in ["alignment_idx", "prep_sample_idx", "sequence_idx"] {
            assert!(
                columns.iter().any(|c| c == key),
                "qiita_lake.{table} is in ALIGNMENT_DELETE_TABLES but carries no \
                 {key}, which a delete_alignment_* clause keys on — every delete \
                 using it would bind-error and roll back; found columns: {columns:?}"
            );
        }
    }
}

/// `sync_reference_exclusion` REPLACES the mirror wholesale from the CP's
/// blocklist Parquet: stale rows are dropped, the file's rows become the
/// entire table, a re-run with the same file is idempotent, and an empty
/// Parquet clears the table (re-enabling everything). Full-replace ⇒
/// replay-safe. Also asserts symlink containment: a dest that lexically sits
/// under the scratch root but resolves outside it is rejected before any read.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn sync_reference_exclusion_full_replace_is_idempotent() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    // ensure_exclusion_tables also (re)creates the _visible views, which
    // reference reference_taxonomy + alignment — so create those first.
    ducklake::ensure_reference_tables(&conn).unwrap();
    ducklake::ensure_alignment_tables(&conn).unwrap();
    ducklake::ensure_exclusion_tables(&conn).unwrap();

    // Unique feature ids so leftover rows never collide with other serial
    // tests, and a full-table clean slate (the mirror is a global set with
    // no scoping column to filter on).
    let feat_a: i64 = 974_010;
    let feat_b: i64 = 974_011;
    let stale: i64 = 974_099;
    conn.execute_batch("DELETE FROM qiita_lake.reference_exclusion;")
        .unwrap();

    // Seed a stale row the wholesale replace must drop.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_exclusion (feature_idx) VALUES ({stale});"
    ))
    .unwrap();

    // The CP's blocklist Parquet: a single BIGINT `feature_idx` column,
    // written by DuckDB so the type matches the table exactly.
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("reference_exclusion.parquet");
    let src_str = src.to_str().unwrap();
    {
        let writer = Connection::open_in_memory().unwrap();
        writer
            .execute_batch(&format!(
                "COPY (SELECT * FROM (VALUES ({feat_a}::BIGINT), ({feat_b}::BIGINT)) \
                     t(feature_idx)) \
                 TO '{src_str}' (FORMAT PARQUET)"
            ))
            .unwrap();
    }

    let contents = || -> Vec<i64> {
        let mut stmt = conn
            .prepare("SELECT feature_idx FROM qiita_lake.reference_exclusion ORDER BY feature_idx")
            .unwrap();
        let rows = stmt
            .query_map([], |r| r.get::<_, i64>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };

    // The tempdir is the scratch root the handler contains reads to.
    let root = dir.path();

    let first = sync_reference_exclusion(&attached_writer(&connstr, &data_path), &src, root)
        .expect("sync failed");
    assert_eq!(
        first["feature_count"], 2,
        "two rows loaded from the parquet"
    );
    assert_eq!(
        contents(),
        vec![feat_a, feat_b],
        "mirror is exactly the parquet's rows — the stale row was dropped"
    );

    // Idempotency: re-running with the same file converges to the same table.
    let second = sync_reference_exclusion(&attached_writer(&connstr, &data_path), &src, root)
        .expect("re-sync failed");
    assert_eq!(second["feature_count"], 2, "same load on replay");
    assert_eq!(
        contents(),
        vec![feat_a, feat_b],
        "table unchanged on replay"
    );

    // An empty blocklist Parquet clears the mirror (re-enables everything).
    let empty = dir.path().join("empty.parquet");
    let empty_str = empty.to_str().unwrap();
    {
        let writer = Connection::open_in_memory().unwrap();
        writer
            .execute_batch(&format!(
                "COPY (SELECT 0::BIGINT AS feature_idx WHERE false) \
                 TO '{empty_str}' (FORMAT PARQUET)"
            ))
            .unwrap();
    }
    let cleared = sync_reference_exclusion(&attached_writer(&connstr, &data_path), &empty, root)
        .expect("clear sync failed");
    assert_eq!(cleared["feature_count"], 0, "empty parquet loads zero rows");
    assert!(contents().is_empty(), "mirror cleared by the empty replace");

    // Symlink containment: a dest UNDER the scratch root that resolves
    // OUTSIDE it (a planted symlink) is rejected before any read — the
    // lexical `starts_with` check would have passed it. Guards the global
    // mirror against a redirected read of an attacker-planted Parquet.
    let outside = tempfile::tempdir().unwrap();
    let outside_pq = outside.path().join("evil.parquet");
    {
        let writer = Connection::open_in_memory().unwrap();
        writer
            .execute_batch(&format!(
                "COPY (SELECT 999999::BIGINT AS feature_idx) TO '{}' (FORMAT PARQUET)",
                outside_pq.to_str().unwrap()
            ))
            .unwrap();
    }
    let planted = dir.path().join("planted.parquet");
    std::os::unix::fs::symlink(&outside_pq, &planted).unwrap();
    let escaped = sync_reference_exclusion(&attached_writer(&connstr, &data_path), &planted, root);
    assert_eq!(
        escaped.unwrap_err().code(),
        tonic::Code::PermissionDenied,
        "a dest resolving outside the scratch root must be rejected"
    );
    // And the mirror is untouched by the rejected attempt.
    assert!(
        contents().is_empty(),
        "rejected escape left the mirror empty"
    );
}

/// `fill_lake_genome_idx` against a real DuckLake catalog, with the statement form
/// it runs (`WITH ... UPDATE ... FROM staged`) pinned here so a DuckDB or ducklake
/// bump re-runs it. In `assembly_membership` and `bin_quality` alike: NULL rows are
/// filled from their subject, a set row keeps its value, a staged subject the lake no
/// longer holds (Postgres keeps superseded rows) adds nothing, a run not planned is
/// untouched even with a staged subject, and a NULL row of a planned run with no
/// staged subject, in either table, refuses the whole fill and names the run (a run
/// with no staged subject at all included). A staged subject with a NULL column
/// refuses, and a rerun fills nothing.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn fill_lake_genome_idx_fills_only_nulls_and_refuses_a_gap() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_lake_tables(&conn).unwrap();

    let (ps, other_ps, run): (i64, i64, i64) = (975_010, 975_011, 975_020);
    let cleanup = format!(
        "DELETE FROM qiita_lake.assembly_membership \
         WHERE prep_sample_idx IN ({ps}, {other_ps}); \
         DELETE FROM qiita_lake.bin_quality WHERE prep_sample_idx IN ({ps}, {other_ps});"
    );
    conn.execute_batch(&cleanup).unwrap();
    // (prep_sample, kind, bin_id, feature_idx, genome_idx): a two-contig MAG and an
    // LCG unstamped, an LCG already stamped, and another run's unstamped LCG.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.assembly_membership \
             (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx) VALUES \
         ({ps}, {run}, 'MAG', 'bin.1', 975_101, NULL), \
         ({ps}, {run}, 'MAG', 'bin.1', 975_102, NULL), \
         ({ps}, {run}, 'LCG', 'c1', 975_103, NULL), \
         ({ps}, {run}, 'LCG', 'c2', 975_104, 7), \
         ({other_ps}, {run}, 'LCG', 'c1', 975_105, NULL);"
    ))
    .unwrap();
    // (prep_sample, kind, bin_id, genome_idx): the MAG's score unstamped, the stamped
    // LCG's kept, a score whose subject has no membership row, and the other run's.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.bin_quality \
             (prep_sample_idx, processing_idx, kind, bin_id, genome_idx) VALUES \
         ({ps}, {run}, 'MAG', 'bin.1', NULL), \
         ({ps}, {run}, 'LCG', 'c2', 7), \
         ({ps}, {run}, 'LCG', 'c3', NULL), \
         ({other_ps}, {run}, 'LCG', 'c1', NULL);"
    ))
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, rows: &str| -> std::path::PathBuf {
        let path = dir.path().join(name);
        Connection::open_in_memory()
            .unwrap()
            .execute_batch(&format!(
                "COPY (SELECT * FROM (VALUES {rows}) \
                     t(prep_sample_idx, processing_idx, kind, bin_id, genome_idx)) \
                 TO '{}' (FORMAT PARQUET)",
                path.to_str().unwrap()
            ))
            .unwrap();
        path
    };
    let genomes = || -> Vec<(i64, Option<i64>)> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT feature_idx, genome_idx FROM qiita_lake.assembly_membership \
                 WHERE prep_sample_idx IN ({ps}, {other_ps}) ORDER BY feature_idx"
            ))
            .unwrap();
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };
    let scores = || -> Vec<(String, Option<i64>)> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT prep_sample_idx || ':' || bin_id, genome_idx FROM qiita_lake.bin_quality \
                 WHERE prep_sample_idx IN ({ps}, {other_ps}) ORDER BY prep_sample_idx, bin_id"
            ))
            .unwrap();
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };
    let root = dir.path();
    let plan = |runs: &[(i64, i64)]| -> Vec<PlannedRun> {
        runs.iter()
            .map(|&(prep_sample_idx, processing_idx)| PlannedRun {
                prep_sample_idx,
                processing_idx,
            })
            .collect()
    };
    let this_run = plan(&[(ps, run)]);

    // The listing counts the c3 score, which matches no membership subject of its run,
    // so the control plane can leave that run out; the other run's score has one.
    let listed = lake_genome_unfilled(&conn).unwrap();
    let without_subject = |ps_idx: i64| {
        listed
            .iter()
            .find(|u| u.rows.prep_sample_idx == ps_idx && u.rows.processing_idx == run)
            .map(|u| u.bin_quality_without_subject)
    };
    assert_eq!(without_subject(ps), Some(1));
    assert_eq!(without_subject(other_ps), Some(0));

    // The MAG's subject alone: the LCG c1 membership row and the c3 score of the same
    // run have none, so nothing fills, and the refusal counts both and names the run.
    let gap = write(
        "gap.parquet",
        &format!("({ps}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', 901::BIGINT)"),
    );
    let refused = fill_lake_genome_idx(
        &attached_writer(&connstr, &data_path),
        &gap,
        root,
        &this_run,
    );
    let err = refused.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        err.message()
            .contains("1 lake assembly_membership row(s) and 1 lake bin_quality row(s)"),
        "{}",
        err.message()
    );
    assert!(
        err.message().contains(&format!("({ps}, {run})")),
        "{}",
        err.message()
    );
    assert_eq!(
        genomes()[0],
        (975_101, None),
        "a refused fill writes nothing"
    );
    // Every membership row covered, the c3 score not: refused on bin_quality alone.
    let scores_gap = write(
        "scores_gap.parquet",
        &format!(
            "({ps}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', 901::BIGINT), \
             ({ps}, {run}, 'LCG', 'c1', 902)"
        ),
    );
    let err = fill_lake_genome_idx(
        &attached_writer(&connstr, &data_path),
        &scores_gap,
        root,
        &this_run,
    )
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        err.message()
            .contains("0 lake assembly_membership row(s) and 1 lake bin_quality row(s)"),
        "{}",
        err.message()
    );
    assert_eq!(
        (genomes()[0], scores()[0].clone()),
        ((975_101, None), (format!("{ps}:bin.1"), None)),
        "a fill refused on bin_quality writes neither table"
    );

    // Every subject of the run, the set LCG's under another genome_idx, a
    // superseded subject the lake no longer holds, and a subject of the run not
    // planned, whose NULL row must stay NULL.
    let full = write(
        "full.parquet",
        &format!(
            "({ps}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', 901::BIGINT), \
             ({ps}, {run}, 'LCG', 'c1', 902), \
             ({ps}, {run}, 'LCG', 'c2', 999), \
             ({ps}, {run}, 'LCG', 'c3', 905), \
             ({ps}, {run}, 'MAG', 'bin.9', 903), \
             ({other_ps}, {run}, 'LCG', 'c1', 904)"
        ),
    );
    // A staged subject with a NULL column refuses before any write.
    let incomplete = write(
        "incomplete.parquet",
        &format!(
            "({ps}::BIGINT, {run}::BIGINT, 'MAG', 'bin.1', 901::BIGINT), \
             ({ps}, {run}, 'LCG', NULL, 902)"
        ),
    );
    assert_eq!(
        fill_lake_genome_idx(
            &attached_writer(&connstr, &data_path),
            &incomplete,
            root,
            &this_run
        )
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    // A planned run with no staged subject at all (no stamped Postgres row) refuses.
    let unstamped = fill_lake_genome_idx(
        &attached_writer(&connstr, &data_path),
        &gap,
        root,
        &plan(&[(other_ps, run)]),
    )
    .unwrap_err();
    assert_eq!(unstamped.code(), tonic::Code::FailedPrecondition);
    assert!(unstamped
        .message()
        .contains("1 lake assembly_membership row(s) and 1 lake bin_quality row(s)"));
    // No planned run refuses.
    assert_eq!(
        fill_lake_genome_idx(&attached_writer(&connstr, &data_path), &gap, root, &[])
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        genomes()[0],
        (975_101, None),
        "the refused fills wrote nothing"
    );

    let filled = fill_lake_genome_idx(
        &attached_writer(&connstr, &data_path),
        &full,
        root,
        &this_run,
    )
    .expect("fill failed");
    assert_eq!(filled["membership_rows"], 3);
    assert_eq!(filled["bin_quality_rows"], 2);
    assert_eq!(
        filled["filled"],
        serde_json::json!([{
            "prep_sample_idx": ps,
            "processing_idx": run,
            "membership_rows": 3,
            "bin_quality_rows": 2,
        }])
    );
    assert_eq!(
        genomes(),
        vec![
            (975_101, Some(901)),
            (975_102, Some(901)),
            (975_103, Some(902)),
            (975_104, Some(7)),
            (975_105, None),
        ],
        "NULLs filled, the set row kept, no row added, the other run untouched"
    );
    assert_eq!(
        scores(),
        vec![
            (format!("{ps}:bin.1"), Some(901)),
            (format!("{ps}:c2"), Some(7)),
            (format!("{ps}:c3"), Some(905)),
            (format!("{other_ps}:c1"), None),
        ],
        "bin_quality: NULLs filled, the set row kept, the other run untouched"
    );

    let rerun = fill_lake_genome_idx(
        &attached_writer(&connstr, &data_path),
        &full,
        root,
        &this_run,
    )
    .expect("rerun failed");
    assert_eq!(rerun["membership_rows"], 0, "a rerun fills nothing");
    assert_eq!(rerun["bin_quality_rows"], 0, "a rerun fills nothing");

    let ambiguous = write(
        "ambiguous.parquet",
        &format!(
            "({other_ps}::BIGINT, {run}::BIGINT, 'LCG', 'c1', 904::BIGINT), \
             ({other_ps}, {run}, 'LCG', 'c1', 905)"
        ),
    );
    assert_eq!(
        fill_lake_genome_idx(
            &attached_writer(&connstr, &data_path),
            &ambiguous,
            root,
            &plan(&[(other_ps, run)])
        )
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    let unfilled = lake_genome_unfilled(&conn).unwrap();
    assert!(unfilled.contains(&UnfilledRun {
        rows: RunRows {
            prep_sample_idx: other_ps,
            processing_idx: run,
            membership_rows: 1,
            bin_quality_rows: 1,
        },
        bin_quality_without_subject: 0,
    }));
    assert!(!unfilled.iter().any(|r| r.rows.prep_sample_idx == ps));

    conn.execute_batch(&cleanup).unwrap();
}

/// The mint against a real DuckLake catalog: what `execute` reports as
/// `minted_rows`, the all-or-nothing gate, replay, and isolation between
/// references. Pinned here so a DuckDB or ducklake bump re-runs them.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn mint_phylogeny_edge_id_is_all_or_nothing_and_replay_safe() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_reference_tables(&conn).unwrap();

    // Unique ids so leftover rows never collide with other serial tests.
    let all_null: i64 = 974_210;
    let partial: i64 = 974_211;
    let neighbor: i64 = 974_212;
    // Never inserted under: the "reference exists but has no tree" case.
    let no_rows: i64 = 974_213;

    for id in [all_null, partial, neighbor] {
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_phylogeny WHERE reference_idx = {id};"
        ))
        .unwrap();
    }

    // Three nodes, no numbering at all — the shape the mint exists for.
    // Columns named rather than positional: `edge_id` precedes `parent_index` in
    // the table, and a positional VALUES list silently swaps them.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_phylogeny
           (reference_idx, node_index, name, branch_length, edge_id, parent_index, is_tip)
         VALUES
           ({all_null}, 11, 'root', 0.0, NULL, NULL, false),
           ({all_null}, 4, 'tipA', 0.5, NULL, 11, true),
           ({all_null}, 7, 'tipB', 0.5, NULL, 11, true);"
    ))
    .unwrap();

    // Three nodes where one already carries a number the mint must not join.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_phylogeny
           (reference_idx, node_index, name, branch_length, edge_id, parent_index, is_tip)
         VALUES
           ({partial}, 0, 'root', 0.0, 77, NULL, false),
           ({partial}, 1, 'tipA', 0.5, NULL, 0, true),
           ({partial}, 2, 'tipB', 0.5, NULL, 0, true);"
    ))
    .unwrap();

    // A second all-NULL reference that must be left alone throughout.
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_phylogeny
           (reference_idx, node_index, name, branch_length, edge_id, parent_index, is_tip)
         VALUES ({neighbor}, 0, 'root', 0.0, NULL, NULL, false);"
    ))
    .unwrap();

    let edge_ids = |id: i64| -> Vec<Option<i64>> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT edge_id FROM qiita_lake.reference_phylogeny \
                 WHERE reference_idx = {id} ORDER BY node_index"
            ))
            .unwrap();
        let rows = stmt
            .query_map([], |r| r.get::<_, Option<i64>>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };

    // An entirely NULL tree is numbered, and `execute` reports the true count —
    // which is what the operator reads back as `minted_rows`.
    let first = mint_phylogeny_edge_id(&attached_writer(&connstr, &data_path), all_null)
        .expect("mint failed");
    assert_eq!(first["phylogeny_rows"], 3);
    assert_eq!(first["already_numbered_rows"], 0);
    assert_eq!(
        first["minted_rows"], 3,
        "execute must report rows changed, not 0 or a file count"
    );
    assert_eq!(
        first["reference_idx"], all_null,
        "the body echoes the reference asked for"
    );
    // node_index is deliberately non-contiguous and out of insertion order, so this
    // fails any dense renumbering (a row_number()) that a contiguous 0,1,2 fixture
    // would accept as indistinguishable from node_index.
    assert_eq!(edge_ids(all_null), vec![Some(4), Some(7), Some(11)]);

    // Replay: the counts are re-read, the tree is already numbered, nothing moves.
    let replay = mint_phylogeny_edge_id(&attached_writer(&connstr, &data_path), all_null)
        .expect("replay failed");
    assert_eq!(replay["already_numbered_rows"], 3);
    assert_eq!(replay["minted_rows"], 0, "a replay writes nothing");
    assert_eq!(edge_ids(all_null), vec![Some(4), Some(7), Some(11)]);

    // The all-or-nothing gate: one numbered node is enough to stop the whole tree,
    // so the two NULLs stay NULL rather than being filled with a second numbering.
    let mixed = mint_phylogeny_edge_id(&attached_writer(&connstr, &data_path), partial)
        .expect("gate call failed");
    assert_eq!(mixed["phylogeny_rows"], 3);
    assert_eq!(mixed["already_numbered_rows"], 1);
    assert_eq!(
        mixed["minted_rows"], 0,
        "a partly numbered tree is not completed"
    );
    assert_eq!(
        edge_ids(partial),
        vec![Some(77), None, None],
        "the carried number survives and no node beside it was minted"
    );

    // Scoping: none of the above touched another reference.
    assert_eq!(edge_ids(neighbor), vec![None]);

    // A reference with no rows at all is reported, not mistaken for a done tree.
    let empty = mint_phylogeny_edge_id(&attached_writer(&connstr, &data_path), no_rows)
        .expect("empty call failed");
    assert_eq!(empty["phylogeny_rows"], 0);
    assert_eq!(empty["minted_rows"], 0);

    for id in [all_null, partial, neighbor] {
        conn.execute_batch(&format!(
            "DELETE FROM qiita_lake.reference_phylogeny WHERE reference_idx = {id};"
        ))
        .unwrap();
    }
}

/// A reference delete waits for the global lake lock: while another session
/// holds it the delete gives up UNAVAILABLE, deleting nothing, and once it is
/// released the delete runs.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn a_reference_delete_waits_for_the_lake_lock() {
    use crate::lake_locks::LakeLocks;
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    setup_full_lake(&conn);
    let ref_idx: i64 = 912_000 + (std::process::id() as i64 % 1000);
    conn.execute_batch(&format!(
        "INSERT INTO qiita_lake.reference_membership VALUES ({ref_idx}, {ref_idx});"
    ))
    .unwrap();
    let members = || -> i64 {
        conn.query_row(
            &format!(
                "SELECT count(*) FROM qiita_lake.reference_membership \
                 WHERE reference_idx = {ref_idx}"
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let checkout = || Ok(attached_writer(&connstr, &data_path));

    let holder = LakeLocks::new(connstr.clone());
    let mut held = holder.session("the test holder").unwrap();
    held.lock_global().unwrap();
    let refused = locked_delete_reference(
        &LakeLocks::with_budget(connstr.clone(), std::time::Duration::from_millis(500)),
        &checkout,
        ref_idx,
    )
    .expect_err("a reference delete ran while the lake lock was held");
    assert_eq!(
        refused.code(),
        tonic::Code::Unavailable,
        "{}",
        refused.message()
    );
    assert_eq!(members(), 1, "the refused delete removed rows");

    drop(held);
    let counts = locked_delete_reference(&LakeLocks::new(connstr.clone()), &checkout, ref_idx)
        .expect("the delete once the lock is free");
    assert_eq!(counts["membership_deleted"], 1);
    assert_eq!(members(), 0);
}

/// `sync_feature_genome` replaces the `feature_genome` mirror wholesale, a rerun
/// converges, and the `reference_genome_map` surface reads one reference's members
/// joined to it: a member with no genome has no row, a pair whose feature is not a
/// member of the reference is not served, and a feature of two genomes gives two rows.
#[test]
#[serial_test::serial]
#[cfg(feature = "integration")]
fn sync_feature_genome_replaces_the_mirror_and_the_map_reads_it() {
    let connstr = crate::test_catalog::connstr();
    let data_path = crate::test_catalog::data_path();
    let conn = Connection::open_in_memory().unwrap();
    ducklake::connect_ducklake(&conn, &connstr, &data_path).unwrap();
    ducklake::ensure_reference_tables(&conn).unwrap();
    ducklake::ensure_feature_genome_table(&conn).unwrap();

    let reference: i64 = 975_000;
    let (f1, f2, f3, other) = (975_001_i64, 975_002_i64, 975_003_i64, 975_004_i64);
    let stale: i64 = 975_099;
    conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {reference};
         INSERT INTO qiita_lake.reference_membership (reference_idx, feature_idx)
         VALUES ({reference}, {f1}), ({reference}, {f2}), ({reference}, {f3});
         DELETE FROM qiita_lake.feature_genome;
         INSERT INTO qiita_lake.feature_genome VALUES ({stale}, 1);"
    ))
    .unwrap();

    // f1 in genome 10, f2 in genomes 20 and 21, f3 in none; `other` is not a member.
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("feature_genome.parquet");
    Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "COPY (SELECT * FROM (VALUES ({f1}::BIGINT, 10::BIGINT), ({f2}, 20), ({f2}, 21), \
                 ({other}, 30)) t(feature_idx, genome_idx)) TO '{}' (FORMAT PARQUET)",
            src.to_str().unwrap()
        ))
        .unwrap();

    let map = || -> Vec<(i64, i64)> {
        let (sql, _) = crate::flight_service::query::build_query(
            "reference_genome_map",
            &crate::flight_service::test_support::filter_of(&[(
                "reference_idx",
                vec![serde_json::json!(reference)],
            )]),
            &[],
            &[],
        )
        .unwrap();
        let mut stmt = conn.prepare(&format!("{sql} ORDER BY ALL")).unwrap();
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };
    let mirror_rows = || -> i64 {
        conn.query_row("SELECT count(*) FROM qiita_lake.feature_genome", [], |r| {
            r.get(0)
        })
        .unwrap()
    };

    for attempt in ["first", "rerun"] {
        let out = sync_feature_genome(&attached_writer(&connstr, &data_path), &src, dir.path())
            .expect("sync");
        assert_eq!(out["row_count"], 4, "{attempt}");
        assert_eq!(mirror_rows(), 4, "{attempt}: the stale row is gone");
        assert_eq!(map(), vec![(f1, 10), (f2, 20), (f2, 21)], "{attempt}");
    }

    let _ = conn.execute_batch(&format!(
        "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = {reference};
         DELETE FROM qiita_lake.feature_genome;"
    ));
}

/// `replace_mirror` formats its table and columns into SQL, so a pair outside
/// `MIRROR_TABLES` is refused before anything runs.
#[test]
fn replace_mirror_refuses_a_table_outside_the_allowlist() {
    let dir = tempfile::tempdir().unwrap();
    let err = replace_mirror(
        &unattached_writer(),
        "alignment",
        "feature_idx",
        &dir.path().join("x.parquet"),
        dir.path(),
    )
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        err.message().contains("is not one of MIRROR_TABLES"),
        "{}",
        err.message()
    );
}

/// `delete_lake_rows` formats each table into a DELETE, so a table outside
/// `ALIGNMENT_DELETE_TABLES` is refused before anything runs.
#[test]
fn delete_lake_rows_refuses_a_table_outside_the_allowlist() {
    let err =
        delete_lake_rows(&unattached_writer(), &["alignment", "read"], "true", &[]).unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        err.message()
            .contains("read is not one of ALIGNMENT_DELETE_TABLES"),
        "{}",
        err.message()
    );
}

//! The DoActions that change the lake other than registration: the `delete_*`
//! actions, the `sync_*` mirror replaces and `mint_phylogeny_edge_id`.

use std::path::Path;

use arrow_flight::flight_service_server::FlightService;
use arrow_flight::Action;
use tonic::{Response, Status};

use crate::auth;
use crate::auth::PlannedRun;
use crate::lake_locks::LakeLocks;
use crate::pool::LakeWriter;

use super::export::validate_export_dest;
use super::query::{block_read_where_clause, member_of};
use super::registration::transact_with_retry;
use super::QiitaFlightService;

impl QiitaFlightService {
    pub(super) async fn delete_reference_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload = self
            .verify_action_payload(action, auth::verify_delete_reference, |p| p.action.as_str())?;

        let reference_idx = payload.reference_idx;
        let pool = std::sync::Arc::clone(&self.pool);
        let locks = std::sync::Arc::clone(&self.lake_locks);
        let deleted = tokio::task::spawn_blocking(move || {
            locked_delete_reference(&locks, &|| pool.checkout_for_write(), reference_idx)
        })
        .await
        .map_err(|e| Status::internal(format!("delete_reference task join failed: {e}")))??;

        Self::action_response(&deleted)
    }

    pub(super) async fn delete_pool_reads_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload = self.verify_action_payload(action, auth::verify_delete_pool_reads, |p| {
            p.action.as_str()
        })?;

        let prep_sample_idxs = payload.prep_sample_idxs;
        let deleted = self
            .blocking_lake_write("delete_pool_reads", move |conn| {
                delete_pool_reads(conn, &prep_sample_idxs)
            })
            .await?;

        Self::action_response(&deleted)
    }

    pub(super) async fn delete_read_mask_block_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_delete_read_mask_block, |p| {
                p.action.as_str()
            })?;

        // An empty block is a control-plane bug, not a valid ask —
        // reject it loudly rather than deleting nothing silently.
        if payload.members.is_empty() {
            return Err(Status::invalid_argument(
                "delete_read_mask_block requires a non-empty members list",
            ));
        }

        let mask_idx = payload.mask_idx;
        let members = payload.members;
        let deleted = self
            .blocking_lake_write("delete_read_mask_block", move |conn| {
                delete_read_mask_block(conn, mask_idx, &members)
            })
            .await?;

        Self::action_response(&deleted)
    }

    pub(super) async fn delete_alignment_block_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_delete_alignment_block, |p| {
                p.action.as_str()
            })?;

        // An empty block is a control-plane bug, not a valid ask —
        // reject it loudly rather than deleting nothing silently.
        if payload.members.is_empty() {
            return Err(Status::invalid_argument(
                "delete_alignment_block requires a non-empty members list",
            ));
        }

        let alignment_idx = payload.alignment_idx;
        let members = payload.members;
        let deleted = self
            .blocking_lake_write("delete_alignment_block", move |conn| {
                delete_alignment_block(conn, alignment_idx, &members)
            })
            .await?;

        Self::action_response(&deleted)
    }

    pub(super) async fn delete_alignment_sample_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_delete_alignment_sample, |p| {
                p.action.as_str()
            })?;

        let alignment_idx = payload.alignment_idx;
        let prep_sample_idx = payload.prep_sample_idx;
        let deleted = self
            .blocking_lake_write("delete_alignment_sample", move |conn| {
                delete_alignment_sample(conn, alignment_idx, prep_sample_idx)
            })
            .await?;

        Self::action_response(&deleted)
    }

    pub(super) async fn sync_reference_exclusion_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_sync_reference_exclusion, |p| {
                p.action.as_str()
            })?;

        // Defense in depth on the signature-trusted destination before it
        // is inlined into a DuckDB `read_parquet(...)` literal and read.
        let dest = validate_export_dest(&payload.dest, &self.scratch_root)?;

        // A full replace, plus a blocking `canonicalize` in the handler.
        let scratch_root = self.scratch_root.clone();
        let result = self
            .blocking_lake_write("sync_reference_exclusion", move |conn| {
                sync_reference_exclusion(conn, &dest, &scratch_root)
            })
            .await?;

        Self::action_response(&result)
    }

    pub(super) async fn sync_feature_genome_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_sync_feature_genome, |p| {
                p.action.as_str()
            })?;
        let dest = validate_export_dest(&payload.dest, &self.scratch_root)?;
        let scratch_root = self.scratch_root.clone();
        let result = self
            .blocking_lake_write("sync_feature_genome", move |conn| {
                sync_feature_genome(conn, &dest, &scratch_root)
            })
            .await?;
        Self::action_response(&result)
    }

    pub(super) async fn lake_genome_unfilled_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        self.verify_action_payload(action, auth::verify_lake_genome_unfilled, |p| {
            p.action.as_str()
        })?;
        let runs = self
            .blocking_lake("lake_genome_unfilled", lake_genome_unfilled)
            .await?;
        Self::action_response(&serde_json::json!({ "runs": runs }))
    }

    pub(super) async fn fill_lake_genome_idx_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_fill_lake_genome_idx, |p| {
                p.action.as_str()
            })?;
        let dest = validate_export_dest(&payload.dest, &self.scratch_root)?;
        let scratch_root = self.scratch_root.clone();
        let pool = std::sync::Arc::clone(&self.pool);
        let locks = std::sync::Arc::clone(&self.lake_locks);
        let runs = payload.runs;
        let filled = tokio::task::spawn_blocking(move || {
            locked_fill_lake_genome_idx(
                &locks,
                &|| pool.checkout_for_write(),
                &dest,
                &scratch_root,
                &runs,
            )
        })
        .await
        .map_err(|e| Status::internal(format!("fill_lake_genome_idx task join failed: {e}")))??;
        Self::action_response(&filled)
    }

    pub(super) async fn mint_phylogeny_edge_id_action(
        &self,
        action: &Action,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let payload =
            self.verify_action_payload(action, auth::verify_mint_phylogeny_edge_id, |p| {
                p.action.as_str()
            })?;

        let reference_idx = payload.reference_idx;
        let result = self
            .blocking_lake_write("mint_phylogeny_edge_id", move |conn| {
                mint_phylogeny_edge_id(conn, reference_idx)
            })
            .await?;

        Self::action_response(&result)
    }
}

/// `delete_reference` as a writer of replace-keyed tables: it holds the global
/// lake lock exclusively (`crate::lake_locks`), taken before it checks out a
/// writer, so the wait holds no pooled connection.
pub(super) fn locked_delete_reference<W: std::borrow::Borrow<LakeWriter>>(
    locks: &LakeLocks,
    checkout: &dyn Fn() -> Result<W, Status>,
    reference_idx: i64,
) -> Result<serde_json::Value, Status> {
    let mut session = locks.session(&format!(
        "the reference delete reference_idx={reference_idx}"
    ))?;
    session.lock_global()?;
    // `session` holds the lock until it is dropped, after the delete returns.
    delete_reference(checkout()?.borrow(), reference_idx)
}

/// Delete every DuckLake row belonging to a reference.
///
/// Scoping rules mirror the identifier hierarchy:
/// - `reference_taxonomy`, `reference_phylogeny`, `reference_placements`,
///   `reference_annotation`, `reference_membership`, and `placement_run` carry
///   `reference_idx` directly → deleted by a plain `WHERE reference_idx = ?`.
/// - The other placement tables (`ducklake::ensure_placement_tables`: assembly
///   subjects placed on one of the reference's krepp builds) are keyed by the
///   placement's `processing_idx`, which names one build and so one reference →
///   deleted by the `processing_idx` of the reference's `placement_run` rows, before
///   those rows.
/// - `reference_sequences` / `reference_sequence_chunks` are keyed by
///   `feature_idx` and **shared across references** (a feature deduplicates by
///   sequence hash). Only *orphan* features — owned by this reference and no
///   other — are removed; a feature another reference still claims keeps its
///   sequence. Orphans are computed from this data plane's own
///   `reference_membership`, so the action ticket needs only `reference_idx`.
///
/// Order matters: the sequence deletes run *before* the membership delete so
/// the orphan subquery can still see this reference's rows. Idempotent — a
/// reference with no loaded data deletes zero rows and still succeeds.
fn delete_reference(conn: &LakeWriter, reference_idx: i64) -> Result<serde_json::Value, Status> {
    let exec = |sql: &str, params: &[i64]| -> Result<usize, Status> {
        // duckdb's params! wants &dyn ToSql; i64 implements it. Build the
        // slice explicitly so the same helper serves the 1- and 2-param calls.
        let boxed: Vec<&dyn duckdb::ToSql> =
            params.iter().map(|p| p as &dyn duckdb::ToSql).collect();
        conn.delete_at_pool_threads(sql, boxed.as_slice())
            .map_err(|e| Status::internal(format!("delete failed ({sql}): {}", e.message())))
    };

    // All the deletes are one DuckLake transaction so the action is
    // all-or-nothing: a mid-delete failure rolls every table back rather than
    // leaving a half-purged reference. That atomicity is what lets the control
    // plane safely retry — a failed call leaves DuckLake membership fully
    // intact, so the orphan recomputation on the next attempt is unchanged.
    //
    // It runs under the same lock and retry as `register_files`, because it
    // writes two of the same content-addressed tables. Without the lock a
    // registration could add a feature between this transaction's snapshot and
    // its commit, and the orphan filter — which reads `reference_membership` —
    // would not see the claim; with it, the two serialize. Without the retry a
    // registration's DELETE would newly conflict this one out, which the bare
    // COMMIT here predates.
    //
    // Orphan features: this reference's features minus every other reference's.
    //
    // A reference claims a feature in TWO ways and both count: as a MEMBER (a whole
    // sequence, indexed and aligned against) or as an annotated INTERVAL (a SynDNA
    // insert on its plasmid — minted its own feature_idx, deliberately kept out of
    // membership). Omitting reference_annotation on the left would leak annotated
    // features; omitting it on the right would delete a sequence another reference
    // still annotates.
    //
    // These two claim sets MUST match the Postgres-side orphan computation in
    // qiita_control_plane.actions.reference.delete_reference_cascade — the two
    // stores GC the same features independently, so a change to one query must
    // change the other or sequences/features desync across stores. That query
    // carries one further term this filter omits (`qiita.assembly_membership`);
    // its comment holds the rationale for the asymmetry.
    let orphan_filter = "feature_idx IN (
            (SELECT feature_idx FROM qiita_lake.reference_membership WHERE reference_idx = ?
             UNION
             SELECT feature_idx FROM qiita_lake.reference_annotation WHERE reference_idx = ?)
            EXCEPT
            (SELECT feature_idx FROM qiita_lake.reference_membership WHERE reference_idx <> ?
             UNION
             SELECT feature_idx FROM qiita_lake.reference_annotation WHERE reference_idx <> ?)
        )";

    // Sequence/chunk deletes run BEFORE the membership AND annotation deletes: the
    // orphan subquery reads both of this reference's claim tables, so both must
    // still be present.
    let counts = transact_with_retry(
        conn,
        "the reference delete",
        &format!("reference_idx={reference_idx}"),
        reference_idx,
        |_attempt| {
            let sequences_deleted = exec(
                &format!("DELETE FROM qiita_lake.reference_sequences WHERE {orphan_filter}"),
                &[reference_idx, reference_idx, reference_idx, reference_idx],
            )?;
            let chunks_deleted = exec(
                &format!("DELETE FROM qiita_lake.reference_sequence_chunks WHERE {orphan_filter}"),
                &[reference_idx, reference_idx, reference_idx, reference_idx],
            )?;
            let membership_deleted = exec(
                "DELETE FROM qiita_lake.reference_membership WHERE reference_idx = ?",
                &[reference_idx],
            )?;
            let taxonomy_deleted = exec(
                "DELETE FROM qiita_lake.reference_taxonomy WHERE reference_idx = ?",
                &[reference_idx],
            )?;
            let phylogeny_deleted = exec(
                "DELETE FROM qiita_lake.reference_phylogeny WHERE reference_idx = ?",
                &[reference_idx],
            )?;
            let placements_deleted = exec(
                "DELETE FROM qiita_lake.reference_placements WHERE reference_idx = ?",
                &[reference_idx],
            )?;
            // Annotation ROWS delete by reference_idx (they carry it directly), not by
            // the orphan filter — but they must go AFTER the sequence/chunk deletes
            // above, which read this table as one of the two claim sets in
            // `orphan_filter`. The annotated FEATURES themselves are GC'd through that
            // filter, like any other orphan.
            let annotations_deleted = exec(
                "DELETE FROM qiita_lake.reference_annotation WHERE reference_idx = ?",
                &[reference_idx],
            )?;
            let (run_table, run_children) = crate::ducklake::PLACEMENT_TABLES
                .split_first()
                .expect("PLACEMENT_TABLES leads with placement_run");
            let mut subject_placements_deleted = 0usize;
            for table in run_children {
                subject_placements_deleted += exec(
                    &format!(
                        "DELETE FROM qiita_lake.{table} \
                         USING (SELECT processing_idx FROM qiita_lake.{run_table} \
                                WHERE reference_idx = ?) r \
                         WHERE {table}.processing_idx = r.processing_idx"
                    ),
                    &[reference_idx],
                )?;
            }
            subject_placements_deleted += exec(
                &format!("DELETE FROM qiita_lake.{run_table} WHERE reference_idx = ?"),
                &[reference_idx],
            )?;
            Ok((
                serde_json::json!({
                    "sequences_deleted": sequences_deleted,
                    "chunks_deleted": chunks_deleted,
                    "membership_deleted": membership_deleted,
                    "taxonomy_deleted": taxonomy_deleted,
                    "phylogeny_deleted": phylogeny_deleted,
                    "placements_deleted": placements_deleted,
                    "annotations_deleted": annotations_deleted,
                    "subject_placements_deleted": subject_placements_deleted,
                }),
                String::new(),
            ))
        },
        |_| {
            // The deletes commit together, so none of the reference's rows left in
            // the tables keyed by it means the reference is deleted: by this
            // attempt, or by a delete of the same reference that committed first,
            // whose counts this one then reports. The placement tables other than
            // `placement_run` are keyed by it, so its rows stand for theirs.
            let mut remaining = 0i64;
            for table in [
                "reference_membership",
                "reference_taxonomy",
                "reference_phylogeny",
                "reference_placements",
                "reference_annotation",
            ]
            .into_iter()
            .chain(crate::ducklake::PLACEMENT_TABLES.first().copied())
            {
                remaining += conn
                    .query_row(
                        &format!("SELECT count(*) FROM qiita_lake.{table} WHERE reference_idx = ?"),
                        [reference_idx],
                        |r| r.get::<_, i64>(0),
                    )
                    .map_err(|e| Status::internal(format!("failed to count {table} rows: {e}")))?;
            }
            Ok(remaining == 0)
        },
    )?;

    let mut out = counts;
    out["reference_idx"] = serde_json::json!(reference_idx);
    Ok(out)
}

/// Replace the DuckLake `reference_exclusion` mirror wholesale from the control
/// plane's resolved-blocklist Parquet.
///
/// The control plane owns the authoritative blocklist (`qiita.reference_exclusion`),
/// resolves it to the excluded `feature_idx` set (direct feature blocks plus every
/// feature of a blocked genome), and writes that set to `dest` — a single-column
/// (`feature_idx`) Parquet on the shared scratch tree. This handler clears the
/// mirror and reloads it from that file in ONE transaction, so the two-statement
/// swap is all-or-nothing: a failure leaves the previous mirror intact and the
/// control plane can safely retry.
///
/// Full-replace makes it idempotent / replay-safe: re-running with the same
/// Parquet converges to the same table, and a replay of a stale-but-valid token
/// reloads whatever the (authoritative) file holds. An empty blocklist ships a
/// valid zero-row Parquet, so the DELETE + zero-row INSERT simply clears the
/// mirror (re-enabling everything). Takes a borrowed instance so the caller can
/// run it on the blocking pool (mirrors `delete_reference` / `register_files`).
/// Returns the loaded row count.
///
/// `dest` arrives lexically validated (`validate_export_dest`: absolute, under
/// the scratch root, no `..`, no single quote), but that check is a string test
/// done before any I/O — insufficient on the shared scratch tree, where another
/// job could plant a symlink that redirects this read outside the controlled
/// workspace. That matters MORE here than for the read-export sibling: this
/// feeds the GLOBAL `reference_exclusion` mirror both `_visible` views enforce
/// against, so a redirected read of an attacker-planted Parquet's `feature_idx`
/// column would mass-exclude arbitrary features system-wide. So — the read-path
/// analog of `export_select_to_parquet`'s parent-canonicalize on write — we
/// canonicalize `dest` ITSELF (the file already exists; the CP wrote it before
/// signing) and re-assert it resolves under the canonicalized scratch root
/// before reading, then inline the CANONICALIZED path (re-checked for a single
/// quote a resolved symlink target could introduce) into `read_parquet`.
fn sync_reference_exclusion(
    conn: &LakeWriter,
    dest: &Path,
    scratch_root: &Path,
) -> Result<serde_json::Value, Status> {
    let loaded = replace_mirror(
        conn,
        "reference_exclusion",
        "feature_idx",
        dest,
        scratch_root,
    )?;
    Ok(serde_json::json!({
        "feature_count": loaded,
    }))
}

/// Replace the DuckLake `feature_genome` mirror wholesale from the control plane's
/// `(feature_idx, genome_idx)` Parquet at `dest`, as `sync_reference_exclusion`
/// replaces the blocklist, with the same containment on `dest`. Returns the loaded
/// row count.
fn sync_feature_genome(
    conn: &LakeWriter,
    dest: &Path,
    scratch_root: &Path,
) -> Result<serde_json::Value, Status> {
    let loaded = replace_mirror(
        conn,
        "feature_genome",
        "feature_idx, genome_idx",
        dest,
        scratch_root,
    )?;
    Ok(serde_json::json!({ "row_count": loaded }))
}

/// The lake mirrors `replace_mirror` may replace, each with the columns it loads:
/// the only identifiers it formats into SQL.
const MIRROR_TABLES: &[(&str, &str)] = &[
    ("reference_exclusion", "feature_idx"),
    ("feature_genome", "feature_idx, genome_idx"),
];

/// Replace every row of `qiita_lake.<table>` with `columns` of the Parquet at `dest`,
/// in one transaction, and return the loaded row count. `(table, columns)` must be
/// one of `MIRROR_TABLES`. `dest` is resolved by `canonical_scratch_file`, whose
/// containment `sync_reference_exclusion` explains.
fn replace_mirror(
    conn: &LakeWriter,
    table: &str,
    columns: &str,
    dest: &Path,
    scratch_root: &Path,
) -> Result<i64, Status> {
    if !MIRROR_TABLES.contains(&(table, columns)) {
        return Err(Status::internal(format!(
            "replace_mirror: ({table}, {columns}) is not one of MIRROR_TABLES"
        )));
    }
    let dest_str = canonical_scratch_file(dest, scratch_root)?;

    // Clear-then-reload in one transaction so the swap is atomic and retryable:
    // a failure leaves the previous mirror intact.
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;

    let loaded = (|| -> Result<i64, Status> {
        conn.execute(
            &format!("DELETE FROM qiita_lake.{table}"),
            duckdb::params![],
        )
        .map_err(|e| Status::internal(format!("failed to clear {table}: {e}")))?;
        // `dest_str` is the canonicalized path, verified above to resolve under
        // the scratch root and to carry no single quote, so inlining it into the
        // read_parquet literal is safe. The columns are projected by name so the
        // load is insensitive to any extra column the producer might add later.
        let inserted = conn
            .execute(
                &format!(
                    "INSERT INTO qiita_lake.{table} ({columns}) \
                     SELECT {columns} FROM read_parquet('{dest_str}')"
                ),
                duckdb::params![],
            )
            .map_err(|e| {
                Status::internal(format!("failed to load {table} from {dest_str}: {e}"))
            })?;
        Ok(inserted as i64)
    })();

    let loaded = match loaded {
        Ok(n) => n,
        Err(e) => {
            // Best-effort rollback; surface the original error.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| Status::internal(format!("failed to commit sync transaction: {e}")))?;

    Ok(loaded)
}

/// `dest` resolved through any symlink, as a string safe to inline into a
/// `read_parquet('...')` literal: it must resolve under the real `scratch_root`, and
/// the resolved string must carry no single quote (a symlink can land on a directory
/// whose name has one, past the lexical check `validate_export_dest` made). The
/// containment is why: `sync_reference_exclusion` says what a redirected read costs.
fn canonical_scratch_file(dest: &Path, scratch_root: &Path) -> Result<String, Status> {
    let real_dest = std::fs::canonicalize(dest)
        .map_err(|e| Status::internal(format!("failed to resolve {}: {e}", dest.display())))?;
    let real_root = std::fs::canonicalize(scratch_root).map_err(|e| {
        Status::internal(format!(
            "failed to resolve scratch root {}: {e}",
            scratch_root.display()
        ))
    })?;
    if !real_dest.starts_with(&real_root) {
        return Err(Status::permission_denied(format!(
            "dest {} resolves outside the scratch root {}",
            real_dest.display(),
            real_root.display()
        )));
    }
    let dest_str = real_dest
        .to_str()
        .ok_or_else(|| Status::internal(format!("non-UTF-8 path: {}", real_dest.display())))?;
    if dest_str.contains('\'') {
        return Err(Status::invalid_argument(format!(
            "resolved dest must not contain a single quote: {dest_str:?}"
        )));
    }
    Ok(dest_str.to_string())
}

/// One assembly run's lake rows with a NULL `genome_idx`, per table, as
/// `lake_genome_unfilled` and `fill_lake_genome_idx` answer it.
#[derive(Debug, PartialEq, serde::Serialize)]
pub(super) struct RunRows {
    pub prep_sample_idx: i64,
    pub processing_idx: i64,
    pub membership_rows: i64,
    pub bin_quality_rows: i64,
}

/// `sql`'s rows, each mapped by `map`, with every failure an internal status naming
/// `what`.
fn query_rows<T>(
    conn: &duckdb::Connection,
    sql: &str,
    what: &str,
    map: impl FnMut(&duckdb::Row<'_>) -> duckdb::Result<T>,
) -> Result<Vec<T>, Status> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| Status::internal(format!("{what}: prepare failed: {e}")))?;
    let rows = stmt
        .query_map([], map)
        .map_err(|e| Status::internal(format!("{what}: query failed: {e}")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| Status::internal(format!("{what}: row read failed: {e}")))?;
    Ok(rows)
}

/// A `RunRows` from the first four columns of `r`.
fn run_rows_of(r: &duckdb::Row<'_>) -> duckdb::Result<RunRows> {
    Ok(RunRows {
        prep_sample_idx: r.get(0)?,
        processing_idx: r.get(1)?,
        membership_rows: r.get(2)?,
        bin_quality_rows: r.get(3)?,
    })
}

fn run_rows(conn: &duckdb::Connection, sql: &str, what: &str) -> Result<Vec<RunRows>, Status> {
    query_rows(conn, sql, what, run_rows_of)
}

/// Per run, the NULL-`genome_idx` rows of `membership` and of `bin_quality` (two
/// relations or CTEs with `prep_sample_idx, processing_idx`), as `run_rows` reads
/// them: a run with rows in either table, the other's count 0.
fn per_run_counts_sql(membership: &str, bin_quality: &str) -> String {
    format!(
        "SELECT prep_sample_idx, processing_idx, \
                coalesce(sum(membership_rows), 0)::BIGINT AS membership_rows, \
                coalesce(sum(bin_quality_rows), 0)::BIGINT AS bin_quality_rows \
         FROM (SELECT prep_sample_idx, processing_idx, count(*) AS membership_rows \
               FROM {membership} GROUP BY prep_sample_idx, processing_idx \
               UNION ALL BY NAME \
               SELECT prep_sample_idx, processing_idx, count(*) AS bin_quality_rows \
               FROM {bin_quality} GROUP BY prep_sample_idx, processing_idx) \
         GROUP BY prep_sample_idx, processing_idx"
    )
}

/// How many runs a refusal of `fill_lake_genome_idx` names.
const FILL_REFUSAL_RUNS_NAMED: usize = 5;

/// One run `lake_genome_unfilled` lists: its NULL-`genome_idx` rows per table, and
/// how many of its `bin_quality` ones match no `assembly_membership` subject of the
/// run on `(kind, bin_id)`. The fill keys a `bin_quality` row by its subject, so such
/// a row has no staged subject to fill it and the fill refuses its run; counting it
/// here lets the control plane leave the run out instead. It checks against the lake's
/// membership as a stand-in for the staged Postgres subjects, which holds because
/// registration writes a run's membership to both (on the deploy, 2026-12-07,
/// 29,833,283 rows in each); for a run where they differ, the fill's whole-call
/// refusal, which names the runs, still holds.
#[derive(Debug, PartialEq, serde::Serialize)]
pub(super) struct UnfilledRun {
    #[serde(flatten)]
    pub rows: RunRows,
    pub bin_quality_without_subject: i64,
}

/// The assembly runs whose lake `assembly_membership` or `bin_quality` has rows with
/// a NULL `genome_idx`, with how many each. Postgres stamps `genome_idx` inline for a
/// new run, and `backfill/assembly_genome.py` stamps the runs that predate that in
/// Postgres only; this names the lake rows that `fill_lake_genome_idx` fills.
pub(super) fn lake_genome_unfilled(conn: &duckdb::Connection) -> Result<Vec<UnfilledRun>, Status> {
    let counts = per_run_counts_sql(
        "(SELECT * FROM qiita_lake.assembly_membership WHERE genome_idx IS NULL)",
        "(SELECT * FROM qiita_lake.bin_quality WHERE genome_idx IS NULL)",
    );
    let sql = format!(
        "WITH counts AS ({counts}), \
              without_subject AS ( \
                SELECT prep_sample_idx, processing_idx, count(*) AS n \
                FROM qiita_lake.bin_quality b \
                ANTI JOIN qiita_lake.assembly_membership m \
                  USING (prep_sample_idx, processing_idx, kind, bin_id) \
                WHERE b.genome_idx IS NULL \
                GROUP BY prep_sample_idx, processing_idx) \
         SELECT c.prep_sample_idx, c.processing_idx, c.membership_rows, \
                c.bin_quality_rows, coalesce(w.n, 0) \
         FROM counts c LEFT JOIN without_subject w USING (prep_sample_idx, processing_idx)"
    );
    query_rows(conn, &sql, "lake_genome_unfilled", |r| {
        Ok(UnfilledRun {
            rows: run_rows_of(r)?,
            bin_quality_without_subject: r.get(4)?,
        })
    })
}

/// Fill `genome_idx` where it is NULL in the planned `runs`, in
/// `qiita_lake.assembly_membership` and in `qiita_lake.bin_quality`, from the
/// Postgres subjects the control plane staged at `dest` (`prep_sample_idx,
/// processing_idx, kind, bin_id, genome_idx`), matched on the subject's four key
/// columns. A staged subject outside `runs`, one with a NULL run key included, is
/// dropped before any check.
///
/// `bin_quality` is filled here because the client joins a run's CheckM scores to
/// its genomes on `bin_quality.genome_idx` (`qiita_common.analytic.reconcile`), and
/// the genome backfill that stamped the runs' Postgres subjects wrote no lake row:
/// a run left NULL in `bin_quality` keeps every genome unscored. A `bin_quality` row
/// is one subject's score, keyed like the subject.
///
/// It only fills: a row whose `genome_idx` is set keeps it, and no row is added or
/// removed. So a subject Postgres still holds and the lake has replaced (Postgres
/// keeps superseded membership rows, the lake replaces a run's rows) matches no lake
/// row and writes nothing. In one transaction, refused before any write:
/// - no planned run;
/// - a staged subject of a planned run with a NULL `kind`, `bin_id` or `genome_idx`,
///   or one key staged with two genome_idx;
/// - a NULL row of a planned run, in either table, with no staged subject, a run with
///   no stamped Postgres row included: the refusal counts them per table and names
///   the first runs, since the fill would leave those runs with NULL rows.
///
/// Answers the rows filled per run and per table. A rerun finds no NULL row to fill
/// and answers none.
pub(super) fn fill_lake_genome_idx(
    conn: &LakeWriter,
    dest: &Path,
    scratch_root: &Path,
    runs: &[PlannedRun],
) -> Result<serde_json::Value, Status> {
    if runs.is_empty() {
        return Err(Status::invalid_argument(
            "fill_lake_genome_idx: the payload names no run",
        ));
    }
    let dest_str = canonical_scratch_file(dest, scratch_root)?;
    // The run keys are i64s from the signed payload, so inlining them is safe.
    let planned = runs
        .iter()
        .map(|r| format!("({}, {})", r.prep_sample_idx, r.processing_idx))
        .collect::<Vec<_>>()
        .join(", ");
    // DISTINCT: Postgres stages one row per subject, and a subject's contigs share it.
    let ctes = format!(
        "planned AS (SELECT * FROM (VALUES {planned}) t(prep_sample_idx, processing_idx)), \
         staged AS (SELECT DISTINCT prep_sample_idx, processing_idx, kind, bin_id, genome_idx \
         FROM read_parquet('{dest_str}') \
         SEMI JOIN planned USING (prep_sample_idx, processing_idx))"
    );
    let count = |sql: &str, what: &str| -> Result<i64, Status> {
        conn.query_row(sql, [], |r| r.get::<_, i64>(0))
            .map_err(|e| Status::internal(format!("fill_lake_genome_idx: {what}: {e}")))
    };

    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;
    let result = (|| -> Result<serde_json::Value, Status> {
        let incomplete = count(
            &format!(
                "WITH {ctes} SELECT count(*) FROM staged \
                 WHERE kind IS NULL OR bin_id IS NULL OR genome_idx IS NULL"
            ),
            "staged NULL check",
        )?;
        if incomplete > 0 {
            return Err(Status::invalid_argument(format!(
                "fill_lake_genome_idx: {incomplete} staged subject(s) in {dest_str} have a NULL column"
            )));
        }
        let ambiguous = count(
            &format!(
                "WITH {ctes} SELECT count(*) FROM (SELECT 1 FROM staged \
                 GROUP BY prep_sample_idx, processing_idx, kind, bin_id \
                 HAVING count(*) > 1)"
            ),
            "staged ambiguity check",
        )?;
        if ambiguous > 0 {
            return Err(Status::invalid_argument(format!(
                "fill_lake_genome_idx: {ambiguous} staged subject(s) in {dest_str} carry two genome_idx"
            )));
        }
        // The NULL rows of the planned runs, per table, that no staged subject fills.
        let unmatched_of = |table: &str| {
            format!(
                "(SELECT t.prep_sample_idx, t.processing_idx FROM qiita_lake.{table} t \
                 SEMI JOIN planned USING (prep_sample_idx, processing_idx) \
                 ANTI JOIN staged USING (prep_sample_idx, processing_idx, kind, bin_id) \
                 WHERE t.genome_idx IS NULL)"
            )
        };
        let unmatched = run_rows(
            conn,
            &format!(
                "WITH {ctes} {}",
                per_run_counts_sql(
                    &unmatched_of("assembly_membership"),
                    &unmatched_of("bin_quality")
                )
            ),
            "unmatched check",
        )?;
        if !unmatched.is_empty() {
            let membership: i64 = unmatched.iter().map(|r| r.membership_rows).sum();
            let bin_quality: i64 = unmatched.iter().map(|r| r.bin_quality_rows).sum();
            let mut keys: Vec<(i64, i64)> = unmatched
                .iter()
                .map(|r| (r.prep_sample_idx, r.processing_idx))
                .collect();
            // Sorted so a refusal names the same runs on every attempt.
            keys.sort_unstable();
            let named = keys
                .iter()
                .take(FILL_REFUSAL_RUNS_NAMED)
                .map(|(ps, proc)| format!("({ps}, {proc})"))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Status::failed_precondition(format!(
                "fill_lake_genome_idx: {membership} lake assembly_membership row(s) and \
                 {bin_quality} lake bin_quality row(s) with a NULL genome_idx, in {} planned \
                 run(s), have no staged subject; nothing was filled. \
                 (prep_sample_idx, processing_idx) of the first {}: {named}",
                keys.len(),
                keys.len().min(FILL_REFUSAL_RUNS_NAMED),
            )));
        }
        let to_fill_of = |table: &str| {
            format!(
                "(SELECT t.prep_sample_idx, t.processing_idx FROM qiita_lake.{table} t \
                 SEMI JOIN staged USING (prep_sample_idx, processing_idx, kind, bin_id) \
                 WHERE t.genome_idx IS NULL)"
            )
        };
        let filled = run_rows(
            conn,
            &format!(
                "WITH {ctes} {}",
                per_run_counts_sql(
                    &to_fill_of("assembly_membership"),
                    &to_fill_of("bin_quality")
                )
            ),
            "fill_lake_genome_idx per-run count",
        )?;
        let update = |table: &str, expected: i64| -> Result<(), Status> {
            let updated = conn
                .execute(
                    &format!(
                        "WITH {ctes} \
                         UPDATE qiita_lake.{table} SET genome_idx = s.genome_idx \
                         FROM staged s \
                         WHERE {table}.genome_idx IS NULL \
                           AND {table}.prep_sample_idx = s.prep_sample_idx \
                           AND {table}.processing_idx = s.processing_idx \
                           AND {table}.kind = s.kind \
                           AND {table}.bin_id = s.bin_id"
                    ),
                    duckdb::params![],
                )
                .map_err(|e| {
                    Status::internal(format!("fill_lake_genome_idx: {table} update failed: {e}"))
                })?;
            if updated as i64 != expected {
                return Err(Status::internal(format!(
                    "fill_lake_genome_idx: updated {updated} {table} row(s), counted \
                     {expected} to fill"
                )));
            }
            Ok(())
        };
        let membership_rows: i64 = filled.iter().map(|r| r.membership_rows).sum();
        let bin_quality_rows: i64 = filled.iter().map(|r| r.bin_quality_rows).sum();
        update("assembly_membership", membership_rows)?;
        update("bin_quality", bin_quality_rows)?;
        Ok(serde_json::json!({
            "filled": filled,
            "membership_rows": membership_rows,
            "bin_quality_rows": bin_quality_rows,
        }))
    })();
    match result {
        Ok(v) => {
            conn.execute_batch("COMMIT").map_err(|e| {
                Status::internal(format!("failed to commit fill_lake_genome_idx: {e}"))
            })?;
            Ok(v)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// `fill_lake_genome_idx` under the global lake lock, so it is ordered against a
/// `register_files` that replaces the same runs' membership.
pub(super) fn locked_fill_lake_genome_idx<W: std::borrow::Borrow<LakeWriter>>(
    locks: &LakeLocks,
    checkout: &dyn Fn() -> Result<W, Status>,
    dest: &Path,
    scratch_root: &Path,
    runs: &[PlannedRun],
) -> Result<serde_json::Value, Status> {
    let mut session = locks.session("the lake genome_idx fill")?;
    session.lock_global()?;
    fill_lake_genome_idx(checkout()?.borrow(), dest, scratch_root, runs)
}

/// Give one reference's phylogeny rows the edge numbering krepp placement joins on.
///
/// Why the numbering has to be minted, and what an all-NULL column costs: "Edge
/// numbering (`edge_id`)" in `docs/architecture/reference-data.md`, and
/// duckdb-miint#272. `reference_load._write_phylogeny` does this at load; this
/// action does it for a reference already in the lake.
///
/// All-or-nothing per tree, the rule `reference_load._write_phylogeny` applies at
/// load: a tree that numbers any node keeps the numbering it arrived with. Minting
/// only the NULL rows of a partly numbered tree would leave two numberings in one
/// column with nothing to tell them apart, so this counts first and mints only when
/// the whole tree is NULL. `reference_idx` is an `i64` from the Ed25519-signed
/// payload, bound as a parameter rather than inlined.
///
/// Reports `phylogeny_rows` (0 means the reference has no tree), the pre-mint
/// `already_numbered_rows`, and `minted_rows`. The caller decides what each state
/// means: a partly numbered tree comes back with `minted_rows` 0 rather than a
/// partial write.
fn mint_phylogeny_edge_id(
    conn: &LakeWriter,
    reference_idx: i64,
) -> Result<serde_json::Value, Status> {
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;

    let counted = (|| -> Result<(i64, i64, i64), Status> {
        let (total, already_numbered) = conn
            .query_row(
                "SELECT count(*), count(edge_id) FROM qiita_lake.reference_phylogeny \
                 WHERE reference_idx = ?",
                duckdb::params![reference_idx],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .map_err(|e| {
                Status::internal(format!(
                    "failed to count phylogeny rows for reference {reference_idx}: {e}"
                ))
            })?;
        if already_numbered != 0 {
            return Ok((total, already_numbered, 0));
        }
        let minted = conn
            .execute(
                "UPDATE qiita_lake.reference_phylogeny SET edge_id = node_index \
                 WHERE reference_idx = ? AND edge_id IS NULL",
                duckdb::params![reference_idx],
            )
            .map_err(|e| {
                Status::internal(format!(
                    "failed to mint edge_id for reference {reference_idx}: {e}"
                ))
            })?;
        Ok((total, already_numbered, minted as i64))
    })();

    let (total, already_numbered, minted) = match counted {
        Ok(v) => v,
        Err(e) => {
            // Best-effort rollback; surface the original error.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| Status::internal(format!("failed to commit mint transaction: {e}")))?;

    Ok(serde_json::json!({
        "reference_idx": reference_idx,
        "phylogeny_rows": total,
        "already_numbered_rows": already_numbered,
        "minted_rows": minted,
    }))
}

/// Logically delete every `read` and `read_mask` row owned by a set of
/// prep_samples from DuckLake.
///
/// Called when the control plane purges a sequenced_pool: the pool's
/// prep_samples are exclusive to it, so their reads (written once by
/// `ingest_reads`) and any masks over them are orphaned once the pool's Postgres
/// rows are gone. Both tables are keyed by `prep_sample_idx`.
///
/// Mirrors `delete_reference`: one DuckLake transaction
/// (all-or-nothing, so a failure leaves both tables intact and the control plane
/// can safely retry), logical `DELETE` only — no raw parquet `unlink` (DuckLake
/// owns file lifecycle; orphan parquets are reclaimed by a future maintenance
/// pass). Idempotent: an empty set, or a set whose rows are already gone,
/// returns zero counts. The `prep_sample_idxs` are `i64` parsed from the
/// Ed25519-signed payload and inlined through `member_of`.
fn delete_pool_reads(
    conn: &LakeWriter,
    prep_sample_idxs: &[i64],
) -> Result<serde_json::Value, Status> {
    // Empty set: nothing to do, and `member_of` needs a value. Return the
    // zero-count shape without touching the catalog.
    if prep_sample_idxs.is_empty() {
        return Ok(serde_json::json!({
            "prep_sample_count": 0,
            "read_rows_deleted": 0,
            "read_mask_rows_deleted": 0,
        }));
    }

    let preps = member_of("prep_sample_idx", prep_sample_idxs);

    // Both deletes run in one transaction so the action is all-or-nothing and
    // retriable: a mid-delete failure rolls both tables back rather than
    // leaving reads gone but masks behind (or vice versa).
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;

    let deletes = (|| -> Result<(usize, usize), Status> {
        let read_rows_deleted = conn
            .delete_at_pool_threads(&format!("DELETE FROM qiita_lake.read WHERE {preps}"), &[])
            .map_err(|e| Status::internal(format!("delete from read failed: {}", e.message())))?;
        let read_mask_rows_deleted = conn
            .delete_at_pool_threads(
                &format!("DELETE FROM qiita_lake.read_mask WHERE {preps}"),
                &[],
            )
            .map_err(|e| {
                Status::internal(format!("delete from read_mask failed: {}", e.message()))
            })?;
        Ok((read_rows_deleted, read_mask_rows_deleted))
    })();

    let (read_rows_deleted, read_mask_rows_deleted) = match deletes {
        Ok(counts) => counts,
        Err(e) => {
            // Best-effort rollback; surface the original delete error.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| Status::internal(format!("failed to commit delete transaction: {e}")))?;

    Ok(serde_json::json!({
        "prep_sample_count": prep_sample_idxs.len(),
        "read_rows_deleted": read_rows_deleted,
        "read_mask_rows_deleted": read_mask_rows_deleted,
    }))
}

/// Delete exactly one block's footprint from the DuckLake `read_mask` table:
/// the rows for `mask_idx` whose `(prep_sample_idx, sequence_idx)` fall in the
/// members' sub-ranges. This is the idempotent-block-replace primitive — the
/// block workflow runs it immediately before `register-files`, so a re-run
/// deletes the prior run's rows before writing fresh ones and never double-counts
/// (the reconcile count-assertion would otherwise trip on a 2× row count).
///
/// The WHERE clause is the SAME exact-by-construction footprint selector
/// the `read_block` selector emits (`block_read_where_clause`), scoped further by
/// `mask_idx = ?`: `mask_idx = {m} AND <the members' prep_samples> AND sequence_idx
/// BETWEEN block_min AND block_max AND (per-member OR)`. The per-member OR
/// residual makes it exact — a split member deletes ONLY its own sub-range, so a
/// sibling block's rows for a shared prep_sample survive (independent of tiling
/// order). The coarse `IN + BETWEEN` pair is a pushdown hint (see
/// `block_read_where_clause`).
///
/// Mirrors `delete_pool_reads`: one DuckLake transaction
/// (all-or-nothing, retriable — a failed call leaves the block's rows intact so a
/// retry sees the same set), logical `DELETE` only (no raw parquet unlink —
/// DuckLake owns file lifecycle). Idempotent: a fresh block (no rows yet) deletes
/// 0. Empty `members` is a control-plane bug (the DoAction arm rejects it before
/// this); guarded here too, returning a zero-count noop. All integers are
/// signature-verified i64s, safe to inline.
fn delete_read_mask_block(
    conn: &LakeWriter,
    mask_idx: i64,
    members: &[auth::BlockReadMember],
) -> Result<serde_json::Value, Status> {
    if members.is_empty() {
        return Ok(serde_json::json!({
            "mask_idx": mask_idx,
            "rows_deleted": 0,
        }));
    }

    // Scope the shared footprint selector to this filtering identity. The
    // `read` export needs no mask column; `read_mask` is keyed by mask_idx too.
    let where_clause = format!(
        "mask_idx = {mask_idx} AND {}",
        block_read_where_clause(members)
    );

    // Single-statement delete wrapped in an explicit transaction so the action
    // is all-or-nothing and the control plane can safely retry: a failed call
    // leaves the block's rows fully intact, so a retry sees the same row set.
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;

    let deleted = conn.delete_at_pool_threads(
        &format!("DELETE FROM qiita_lake.read_mask WHERE {where_clause}"),
        &[],
    );

    let rows_deleted = match deleted {
        Ok(n) => n,
        Err(e) => {
            // Best-effort rollback; surface the original delete error.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(Status::internal(format!(
                "delete failed (DELETE FROM qiita_lake.read_mask WHERE {where_clause}): {}",
                e.message()
            )));
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| Status::internal(format!("failed to commit delete transaction: {e}")))?;

    Ok(serde_json::json!({
        "mask_idx": mask_idx,
        "rows_deleted": rows_deleted,
    }))
}

/// Every `qiita_lake` table the `delete_alignment_*` handlers clear, in delete order.
/// `alignment` leads: both `delete_alignment_*` handlers report its count as
/// `rows_deleted`.
///
/// `alignment_delete_covers_every_alignment_scoped_lake_table` pins the set
/// against the catalog, so a third table keyed by `alignment_idx` cannot be added
/// without joining this list.
const ALIGNMENT_DELETE_TABLES: &[&str] = &["alignment", "alignment_origin_spanning"];

/// Every delete reads the leading count as `counts[0]`, which panics on an empty
/// list. Emptying the list is a build failure instead.
const _: () = assert!(!ALIGNMENT_DELETE_TABLES.is_empty());

/// Delete `where_clause`'s rows from each of `tables`, in order, returning one
/// count per table positionally. The shared body of the `delete_alignment_*`
/// handlers; each builds its own clause and shapes its own response.
///
/// The tables go in lockstep because they describe each other:
/// `alignment_origin_spanning` names the `alignment` rows that make up one
/// origin-spanning read, so dropping the fragments while keeping the evidence
/// leaves a read described by rows that are gone.
///
/// One DuckLake transaction, so the action is all-or-nothing and the control
/// plane can safely retry: a failed call leaves every table's rows fully intact,
/// so a retry sees the same row set. Logical `DELETE` only. No raw parquet
/// `unlink` — DuckLake owns file lifecycle and a manual unlink would corrupt the
/// catalog; orphan parquets are tolerated until a future maintenance pass
/// (matches `delete_reference`).
///
/// `tables` and `where_clause` are interpolated and `params` binds any `?` the
/// clause carries. Each table must be one of `ALIGNMENT_DELETE_TABLES`, checked here
/// before any is formatted into SQL; the caller owns the injection argument for the
/// clause — as `replace_key_delete_sql`'s does at its own site — and every caller
/// passes one whose values are either bound `?`s or inlined Ed25519-verified i64s.
fn delete_lake_rows(
    conn: &LakeWriter,
    tables: &[&str],
    where_clause: &str,
    params: &[&dyn duckdb::ToSql],
) -> Result<Vec<usize>, Status> {
    if let Some(table) = tables.iter().find(|t| !ALIGNMENT_DELETE_TABLES.contains(t)) {
        return Err(Status::internal(format!(
            "delete_lake_rows: {table} is not one of ALIGNMENT_DELETE_TABLES"
        )));
    }
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| Status::internal(format!("failed to begin transaction: {e}")))?;

    let deletes = tables
        .iter()
        .map(|table| {
            let sql = format!("DELETE FROM qiita_lake.{table} WHERE {where_clause}");
            conn.delete_at_pool_threads(&sql, params)
                .map_err(|e| Status::internal(format!("delete failed ({sql}): {}", e.message())))
        })
        .collect::<Result<Vec<usize>, Status>>();

    let counts = match deletes {
        Ok(counts) => counts,
        Err(e) => {
            // Best-effort rollback; surface the original delete error.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| Status::internal(format!("failed to commit delete transaction: {e}")))?;
    Ok(counts)
}

/// Delete exactly one block's footprint from every `ALIGNMENT_DELETE_TABLES`
/// table: the rows for `alignment_idx` whose `(prep_sample_idx, sequence_idx)`
/// fall in the members' sub-ranges. This is the idempotent-block-replace
/// primitive — the `align` workflow runs it immediately before `register-files`,
/// so a re-run deletes the prior run's rows before writing fresh ones and never
/// double-counts.
///
/// The alignment twin of `delete_read_mask_block`: same exact-by-construction
/// footprint selector (`block_read_where_clause`) scoped further by
/// `alignment_idx = ?`. The per-member OR residual makes it exact — a split member
/// deletes ONLY its own sub-range, so a sibling block's rows for a shared prep_sample
/// survive (independent of tiling order). The selector is on `(prep_sample_idx,
/// sequence_idx)` and is feature_idx-agnostic, so it clears ALL of a read's
/// alignment rows (a read produces multiple rows via cross-shard + PE
/// multiplicity) — exactly what a re-run must replace.
///
/// Mirrors `delete_read_mask_block`; transaction, lockstep and parquet lifecycle
/// are `delete_lake_rows`'. `rows_deleted` is the `alignment` count alone; the side
/// table's count is not reported, since nothing consumes it. Idempotent:
/// a fresh block (no rows yet) deletes 0. Empty `members` is a control-plane bug
/// (the DoAction arm rejects it before this); guarded here too, returning a
/// zero-count noop. All integers are Ed25519-verified i64s, safe to inline.
fn delete_alignment_block(
    conn: &LakeWriter,
    alignment_idx: i64,
    members: &[auth::BlockReadMember],
) -> Result<serde_json::Value, Status> {
    if members.is_empty() {
        return Ok(serde_json::json!({
            "alignment_idx": alignment_idx,
            "rows_deleted": 0,
        }));
    }

    // Scope the shared footprint selector to this align-config identity. The
    // `read`/`read_mask` blocks key on sequence_idx; every
    // `ALIGNMENT_DELETE_TABLES` table also carries `prep_sample_idx` and
    // `sequence_idx`, so the one clause applies to each. The side table holds one
    // row per read against `alignment`'s one per SAM record, and a member's
    // sub-range selects the same reads either way.
    let where_clause = format!(
        "alignment_idx = {alignment_idx} AND {}",
        block_read_where_clause(members)
    );

    let counts = delete_lake_rows(conn, ALIGNMENT_DELETE_TABLES, &where_clause, &[])?;

    Ok(serde_json::json!({
        "alignment_idx": alignment_idx,
        "rows_deleted": counts[0],
    }))
}

/// Delete one `(alignment_idx, prep_sample_idx)` pair's rows from every
/// `ALIGNMENT_DELETE_TABLES` table — the idempotent-prep_sample-replace primitive: run
/// immediately before `register-files` and a re-run deletes the prior run's rows
/// before writing fresh ones, so it never double-counts.
///
/// The pair is the unit because neither mechanism already here selects it:
///
/// * `delete_alignment_block` needs a `block_member` cover-map, which a caller
///   holding one prep_sample has none of.
/// * `REPLACE_KEY_TABLES` is matched on the destination TABLE name alone (see
///   `register_files`), so an `alignment` entry keyed on this pair would fire on
///   the block-scoped `align` workflow's registrations too. `tile_partition`
///   splits a straddling prep_sample across consecutive blocks and
///   `replace_key_delete_sql` deletes every lake row whose key tuple appears in
///   the incoming Parquet, so the second block's registration would delete the
///   first's rows for the shared prep_sample — `REPLACE_KEY_TABLES`' condition 1 (the
///   incoming files carry the complete row set for every key they mention)
///   failing.
///
/// Both key columns are in the DDL of both tables
/// (`ducklake::ensure_alignment_tables`), so the one clause applies to each. The
/// predicate carries no `sequence_idx` bound — the prep_sample is the unit — and is
/// feature_idx-agnostic, so ALL of a read's alignment rows go.
///
/// Transaction, lockstep and parquet lifecycle are `delete_lake_rows`', count
/// reporting is `delete_alignment_block`'s. Idempotent: a prep_sample with no rows yet
/// deletes 0 and still succeeds.
fn delete_alignment_sample(
    conn: &LakeWriter,
    alignment_idx: i64,
    prep_sample_idx: i64,
) -> Result<serde_json::Value, Status> {
    let counts = delete_lake_rows(
        conn,
        ALIGNMENT_DELETE_TABLES,
        "alignment_idx = ? AND prep_sample_idx = ?",
        &[
            &alignment_idx as &dyn duckdb::ToSql,
            &prep_sample_idx as &dyn duckdb::ToSql,
        ],
    )?;

    Ok(serde_json::json!({
        "alignment_idx": alignment_idx,
        "rows_deleted": counts[0],
    }))
}

#[cfg(test)]
#[path = "lake_edit_tests.rs"]
mod tests;

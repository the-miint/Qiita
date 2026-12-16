//! DuckLake connection management and reference table setup.
//!
//! DuckLake uses a Postgres catalog database for metadata and stores
//! Parquet data on the shared filesystem. Each data plane instance
//! holds an independent DuckDB+DuckLake connection.
//!
//! ATTACH syntax: `ducklake:postgres:<libpq connection string>`
//! with DATA_PATH as a separate option specifying Parquet storage location,
//! and DUCKLAKE_VERSION naming the catalog format (`DUCKLAKE_CATALOG_VERSION`).
//! Requires both `ducklake` and `postgres` extensions.
//!
//! DuckLake does not support UNIQUE or FK constraints, so data integrity
//! (no duplicate feature_idx, valid reference_idx) is enforced programmatically.
//! Mostly before insertion — the control plane owns dedup, the orchestrator
//! verifies before loading — but not entirely: a feature is shared across
//! producers, so no producer can know whether the lake already holds it. That
//! part is enforced AT insertion, by the data plane
//! (`flight_service::registration::REPLACE_KEY_TABLES`).

use duckdb::Connection;

/// Characters disallowed in any value interpolated into a DuckDB SQL literal —
/// connection strings and data paths for ATTACH, and the pool's resource
/// settings for SET. Neither statement takes parameters, so inputs are validated
/// before interpolation. This is input validation, not sanitization.
///
/// These three are sufficient for that one job: without a quote or a semicolon a
/// value cannot close the literal and start a statement. Probed on DuckDB 2.0.0 —
/// a value ending in a backslash is taken literally, so it does not escape the
/// closing quote the way it would in a backslash-escaping dialect. What the
/// values must otherwise look like is DuckDB's business: a `memory_limit` it
/// cannot parse fails the pool's first instance build, which fails boot.
pub(crate) fn validate_sql_literal(value: &str, field: &str) -> Result<(), String> {
    if value.contains('\'') || value.contains(';') || value.contains('\0') {
        return Err(format!(
            "{field} contains disallowed characters (single quote, semicolon, or null byte)"
        ));
    }
    Ok(())
}

/// Parquet row-group size (rows) DuckLake uses when it rewrites the chunked sequence
/// tables: `qiita_common.chunking.CHUNK_ROW_GROUP_SIZE`, ~1 GB of dense 64 KB chunks. The
/// chunk files the orchestrator registers into those tables do not use it; the byte cap
/// in `qiita_common.parquet.PARQUET_OPTS_AT_REST` bounds their row groups. A qiita-common
/// test parses this line and pins it to the Python constant.
const CHUNK_ROW_GROUP_SIZE: u64 = 16384;

/// Key of the Postgres advisory lock a data plane holds while it sets up the
/// catalog (`setup_catalog`).
const CATALOG_SETUP_LOCK_KEY: i64 = 0x7169_6974_615f_6470;

/// How long boot waits for another data plane's catalog setup to release
/// `CATALOG_SETUP_LOCK_KEY`. A backstop for a setup that holds the lock and does
/// not finish: measured with the debug build against Postgres 17 on localhost, 10
/// instances booting together were all listening within 5.8 s on an empty catalog
/// and 4.4 s on an existing one, and 20 within 6.8 s.
const BOOT_SETUP_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);

/// Attach the catalog, create its tables, and flush the registration ledger
/// (`flush_registered_file`), once, at boot. A failure in any of it stops the
/// data plane from starting.
///
/// Every data plane runs this when it starts, and a deploy or a reboot starts all
/// of a host's instances together. Two setups running at once conflict on the
/// catalog (measured with 4 processes, DuckDB 1.5.4, ducklake d318a545, Postgres
/// 17: a serialization failure on `ducklake_metadata`, a duplicate `pg_type` key
/// during the first ATTACH, and DuckLake commit conflicts on the `ensure_*`
/// statements), so each takes `CATALOG_SETUP_LOCK_KEY` first and the setups run
/// one after another.
///
/// The lock is a transaction-scoped advisory lock on a connection of its own
/// (`crate::lake_locks::open_lock_connection` says how it is held and released).
/// A session lock would not do: measured with DuckDB 1.5.5, the postgres extension
/// sends `DISCARD ALL`, which drops session advisory locks, when a pooled
/// connection is returned, so a session lock taken through it is released at once.
pub fn setup_catalog(
    catalog_connstr: &str,
    data_path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let lock = crate::lake_locks::open_lock_connection(catalog_connstr, BOOT_SETUP_BUDGET)?;
    crate::lake_locks::advisory_lock(&lock, CATALOG_SETUP_LOCK_KEY).map_err(|e| {
        format!(
            "waited up to {} s for another data plane's catalog setup lock: {e}",
            BOOT_SETUP_BUDGET.as_secs()
        )
    })?;
    setup_catalog_once(catalog_connstr, data_path)?;
    lock.execute_batch("COMMIT;")?;
    Ok(())
}

/// The catalog setup `setup_catalog` runs under its lock, on its own connection.
fn setup_catalog_once(
    catalog_connstr: &str,
    data_path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open_in_memory()?;
    connect_ducklake(&conn, catalog_connstr, data_path)?;
    // Catalog-global Parquet defaults: set once here, never per attach (see
    // set_catalog_options).
    set_catalog_options(&conn)?;
    ensure_lake_tables(&conn)?;
    flush_registered_file(&conn)?;
    Ok(())
}

/// The DuckLake catalog format every attach asks for. The catalog is held at 1.0
/// until it is migrated on purpose: the ducklake extension DuckDB 2.0 ships writes
/// format 1.1, and a migrated catalog cannot be downgraded.
///
/// Named on the ATTACH because the default is not what we run. Against an empty
/// catalog the 2.0 extension creates 1.1 unless told otherwise, so every catalog
/// the tests create, and a fresh deploy's, would quietly differ from production's.
/// Against an existing 1.0 catalog the option changes nothing; against a newer one
/// the ATTACH fails (`Cannot downgrade a DuckLake catalog`), so the attach is also
/// the check that the catalog is still 1.0. Never pass `AUTOMATIC_MIGRATION`: it
/// is the migration
/// (<https://ducklake.select/docs/stable/duckdb/migrations/upgrading_to_ducklake_1_1>).
///
/// The lake scripts (`QIITA_DUCKLAKE_VERSION` in `deploy/_common.sh`) and the
/// integration tests (`tests/integration/_pg_env.py`) name the same version, held
/// equal to this one by qiita-common/tests/test_duckdb_version_sync.py.
pub(crate) const DUCKLAKE_CATALOG_VERSION: &str = "1.0";

/// Connect to DuckLake backed by a Postgres catalog.
///
/// Attaches the DuckLake catalog as `qiita_lake` in the DuckDB session, at
/// `DUCKLAKE_CATALOG_VERSION`.
/// `catalog_connstr` is a libpq-style connection string (e.g., "dbname=qiita_ducklake host=localhost").
/// `data_path` is the directory where DuckLake stores Parquet files.
pub fn connect_ducklake(
    conn: &Connection,
    catalog_connstr: &str,
    data_path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    validate_sql_literal(catalog_connstr, "catalog_connstr")?;
    validate_sql_literal(data_path, "data_path")?;
    conn.execute_batch("LOAD ducklake; LOAD postgres;")?;
    conn.execute_batch(&format!(
        "ATTACH 'ducklake:postgres:{catalog_connstr}' AS qiita_lake \
         (DATA_PATH '{data_path}', DUCKLAKE_VERSION '{DUCKLAKE_CATALOG_VERSION}');"
    ))?;
    Ok(())
}

/// The libpq `application_name` an instance gives every connection it opens to the
/// catalog, read back by `qiita_catalog_connection_budget` in `deploy/_common.sh`.
/// Unquoted with no spaces: a quoted value closes the ATTACH string literal.
pub(crate) fn catalog_application_name(port: u16, pool_size: usize) -> String {
    format!("qiita-data-plane:{port}:pool={pool_size}")
}

/// `catalog_connstr` with this instance's `catalog_application_name` appended, for
/// every catalog connection the process opens (`setup_catalog` and the pool).
///
/// The connection string must be libpq's `keyword=value` form, which preflight
/// already requires of it (a URI cannot take the appended setting), and must not
/// contain `application_name`, with or without spaces around the `=` (libpq accepts
/// both, and the substring also catches `fallback_application_name`): the
/// instance's own name is what the connection budget check reads, so a connection
/// string that names the session otherwise fails boot rather than leaving libpq to
/// pick one of the two.
pub(crate) fn tag_catalog_connstr(
    catalog_connstr: &str,
    port: u16,
    pool_size: usize,
) -> Result<String, String> {
    validate_sql_literal(catalog_connstr, "DUCKLAKE_CATALOG_CONNSTR")?;
    if catalog_connstr.starts_with("postgres://") || catalog_connstr.starts_with("postgresql://") {
        return Err(
            "DUCKLAKE_CATALOG_CONNSTR must be a libpq keyword=value string, not a URI".to_string(),
        );
    }
    if catalog_connstr.contains("application_name") {
        return Err(format!(
            "DUCKLAKE_CATALOG_CONNSTR sets application_name; remove it — the data plane \
             names its catalog connections {}",
            catalog_application_name(port, pool_size)
        ));
    }
    Ok(format!(
        "{} application_name={}",
        catalog_connstr.trim_end(),
        catalog_application_name(port, pool_size)
    ))
}

/// The zstd level for data at rest: a copy of
/// `qiita_common.parquet.PARQUET_COMPRESSION_LEVEL_AT_REST`, which carries the
/// measurements behind it. Rust cannot import the Python, so a qiita-common test parses
/// this line and pins the two equal.
const PARQUET_COMPRESSION_LEVEL_AT_REST: u8 = 16;

/// Set the catalog-global Parquet options DuckLake uses for its OWN writes
/// (compaction, merge, direct inserts), aligning them with how register_files
/// writes our files: `qiita_common.parquet.PARQUET_OPTS_AT_REST` is zstd at
/// PARQUET_COMPRESSION_LEVEL_AT_REST + Parquet v2, whereas DuckLake defaults to
/// snappy + v1. Without this, DuckLake's maintenance rewrites would drift from the
/// register-time format.
///
/// These options are PERSISTED in `ducklake_metadata` (catalog-global), so they
/// only need to be set ONCE per catalog. Call this on the PROCESS-START
/// connection only — NEVER where an attach happens per request or per pooled
/// connection. Setting it on every attach made
/// each concurrent Flight request UPDATE the same `ducklake_metadata` row, which
/// serialized and failed under load with Postgres SQLSTATE 40001
/// (`could not serialize access due to concurrent update`). A qiita-common test
/// parses the three values below and pins them to PARQUET_OPTS_AT_REST.
pub fn set_catalog_options(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        "CALL qiita_lake.set_option('parquet_compression', 'zstd');
         CALL qiita_lake.set_option('parquet_compression_level', {PARQUET_COMPRESSION_LEVEL_AT_REST});
         CALL qiita_lake.set_option('parquet_version', 2);"
    ))?;
    Ok(())
}

/// Create the reference data tables in DuckLake if they don't already exist.
///
/// Note on DuckLake constraints: DuckLake does not support UNIQUE, PK, or FK
/// constraints. Data integrity is enforced upstream, plus one rule at register
/// time that no upstream producer is in a position to enforce:
/// - The control plane deduplicates features by sequence_hash before minting feature_idx
/// - The orchestrator verifies data before loading
/// - The data plane validates identifier sets programmatically on DoAction
/// - `reference_sequences` / `reference_sequence_chunks` are additionally
///   REPLACED on `feature_idx` at register time —
///   `flight_service::registration::REPLACE_KEY_TABLES`
///
/// Per-table storage tuning (compression, row group size) is deferred to a
/// separate configuration pass — see DuckLake configuration docs.
pub fn ensure_reference_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "-- Sequence metadata: one row per feature (hash, length).
        -- Actual sequence data lives in reference_sequence_chunks.
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_sequences (
            feature_idx BIGINT NOT NULL,
            sequence_hash UUID NOT NULL,
            sequence_length_bp BIGINT NOT NULL
        );

        -- Chunked sequence data: sequences split into fixed-size chunks
        -- (default 64 KB) for efficient Parquet storage. Short sequences
        -- (e.g., 16S at 1.5 kb) are a single chunk. Reassemble with:
        --   string_agg(chunk_data, '' ORDER BY chunk_index)
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_sequence_chunks (
            feature_idx BIGINT NOT NULL,
            chunk_index INTEGER NOT NULL,
            chunk_data VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.reference_taxonomy (
            reference_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            domain VARCHAR,
            phylum VARCHAR,
            class VARCHAR,
            \"order\" VARCHAR,
            family VARCHAR,
            genus VARCHAR,
            species VARCHAR,
            strain VARCHAR,
            ncbi_taxon_id BIGINT
        );

        -- Phylogeny nodes. feature_idx is populated for tip nodes (links
        -- directly to sequences), NULL for internal nodes.
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_phylogeny (
            reference_idx BIGINT NOT NULL,
            node_index BIGINT NOT NULL,
            name VARCHAR,
            branch_length DOUBLE,
            edge_id BIGINT,
            parent_index BIGINT,
            is_tip BOOLEAN NOT NULL,
            feature_idx BIGINT
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.reference_membership (
            reference_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL
        );

        -- Phylogenetic placements: maps placed sequences (by feature_idx)
        -- to edges in the backbone tree.
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_placements (
            reference_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            edge_num INTEGER NOT NULL,
            likelihood DOUBLE,
            like_weight_ratio DOUBLE,
            distal_length DOUBLE,
            pendant_length DOUBLE
        );

        -- Annotations: a feature that is a REGION OF another feature — a SynDNA
        -- insert on its plasmid, a gene on a chromosome. Every other reference table
        -- treats feature_idx as a WHOLE sequence; this is the one place it is a
        -- sub-interval, which is what lets a quantification be keyed by the thing
        -- measured (the insert) while reads align to the thing sequenced (the plasmid).
        --
        --   annotation_idx     -- the OCCURRENCE's identity, minted by the control
        --                        plane. This is the join back to the Postgres claim
        --                        (qiita.reference_annotation) and to the semantic terms
        --                        (qiita.annotation_term via qiita.annotation_to_term).
        --   feature_idx        -- the annotated interval's BYTES (minted from the
        --                        canonical hash of the EXTRACTED sub-sequence).
        --   parent_feature_idx -- the sequence it sits on, and what reads align to.
        --   annotation_id      -- the GFF3 `ID`. PROVENANCE ONLY — nullable, and NOT
        --                        unique: GFF3 lets a discontinuous feature repeat one ID
        --                        across N lines (NCBI's E. coli RefSeq has 20 such).
        --
        -- feature_idx is NOT the occurrence's identity either: identical bases share one
        -- feature_idx (a bacterial 16S occurs in 5-7 byte-identical copies), so a feature
        -- is a SEQUENCE and an annotation is an OCCURRENCE of it at a place. A consumer
        -- aggregating coverage over a feature sums across its occurrences.
        --
        -- Annotated features are deliberately absent from reference_membership (which
        -- is what gets INDEXED and aligned against) and from reference_sequences /
        -- _chunks (the bytes are recoverable from parent + interval). Rationale in
        -- full: qiita-control-plane/db/migrations/20260713020000_reference_annotation.sql
        --
        -- Coordinates are 1-based HALF-OPEN [position, stop_position) — matching
        -- read_alignments / alignment_slice / qiita_lake.alignment, NOT the closed
        -- convention GFF3 arrives in. Converted once, at ingest, in hash_sequences.
        --
        -- `attributes` is kept RAW and lossless (it is what the GFF3 said). The
        -- normalized cross-references parsed out of it live in Postgres as
        -- qiita.annotation_term — the MAP stays so that a system we do not yet parse is
        -- still recoverable without a re-ingest.
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_annotation (
            annotation_idx BIGINT NOT NULL,
            reference_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            parent_feature_idx BIGINT NOT NULL,
            annotation_id VARCHAR,
            source VARCHAR,
            annotation_type VARCHAR NOT NULL,
            position BIGINT NOT NULL,
            stop_position BIGINT NOT NULL,
            strand VARCHAR NOT NULL,
            score DOUBLE,
            phase SMALLINT,
            attributes MAP(VARCHAR, VARCHAR)
        );",
    )?;
    // Pin DuckLake's own rewrites of the chunk table (see CHUNK_ROW_GROUP_SIZE).
    conn.execute_batch(&format!(
        "CALL qiita_lake.set_option('parquet_row_group_size', {CHUNK_ROW_GROUP_SIZE}, \
         table_name => 'reference_sequence_chunks');"
    ))?;
    Ok(())
}

/// Create the read + read_mask tables and the read_masked macro in DuckLake.
///
/// These hold per-prep_sample sequencing reads and the downstream masks that record,
/// per read, whether it survives QC/host filtering and how it should be trimmed.
/// The full reads are stored ONCE and never physically filtered; masks are
/// downstream state keyed by the CP-minted `mask_idx` (filtering-config identity).
/// Multiple masks coexist over the same reads (e.g. host-filter vXXX and vYYY).
///
/// Same DuckLake constraint story as the reference tables: no PK/UNIQUE/FK.
/// Integrity is enforced upstream (CP mints `mask_idx`/`sequence_idx`, the
/// orchestrator verifies before loading).
///
/// PRIVACY: `read` and `read_mask` are deliberately NOT exposed via Flight
/// (they are absent from `flight_service::query::ALLOWED_TABLES`). The only
/// Flight-reachable read surface is the `read_masked` MACRO, which joins read to
/// read_mask, applies the recorded trims, and excludes every non-`pass` row
/// (host/human hits + QC failures) via an unconditional `reason = 'pass'`. Human
/// reads are therefore unreachable by construction, not by a scope check. What
/// its required (mask, prep_samples) parameters foreclose is on the macro itself,
/// below.
pub fn ensure_read_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "-- Full reads, written ONCE per `sequenced_sample`, the 1:1
        -- processing_kind = 'sequenced' subtype of prep_sample. Independent of
        -- any mask.
        -- Keyed by prep_sample_idx + the globally-unique sequence_idx (the read
        -- join key). qual1/qual2 are PHRED scores as UTINYINT arrays; NULL for
        -- FASTA (qual1) or single-end (sequence2/qual2). The producer writes the
        -- Parquet sorted by (prep_sample_idx, sequence_idx) — the view's join
        -- key — for row-group pruning.
        CREATE TABLE IF NOT EXISTS qiita_lake.read (
            prep_sample_idx BIGINT NOT NULL,
            sequence_idx BIGINT NOT NULL,
            read_id VARCHAR NOT NULL,
            sequence1 VARCHAR NOT NULL,
            qual1 UTINYINT[],
            sequence2 VARCHAR,
            qual2 UTINYINT[]
        );

        -- One row per (mask, read). mask_idx is the CP-minted filtering-config
        -- discriminator; reason is a ReadMaskReason value ('pass' survives, all
        -- others — qc_* and host_* — are excluded from read_masked). Trims are
        -- the cumulative bases removed from each end, recorded even for failing
        -- reads so an admin reading raw `read` can reconstruct. PE never
        -- populates the left pair (3'-only trimming); left_trim2/right_trim2 are
        -- NULL for single-end.
        CREATE TABLE IF NOT EXISTS qiita_lake.read_mask (
            mask_idx BIGINT NOT NULL,
            prep_sample_idx BIGINT NOT NULL,
            sequence_idx BIGINT NOT NULL,
            reason VARCHAR NOT NULL,
            left_trim1 UINTEGER NOT NULL DEFAULT 0,
            right_trim1 UINTEGER NOT NULL DEFAULT 0,
            left_trim2 UINTEGER,
            right_trim2 UINTEGER
        );

        -- The masking + access boundary: join read to read_mask, apply trims,
        -- and exclude every non-'pass' row. This is the ONLY Flight-reachable
        -- read surface.
        --
        -- A MACRO, not a view, and the parameters are the point. DuckDB derives a
        -- transitive predicate across a join equality for `col = const` but NOT for
        -- `col IN (list)`, so a view can only ever receive a multi-prep_sample scope on
        -- ONE side of this join: the `read` scan got no filter at all, DuckLake
        -- pruned nothing, and every file in the lake was read. Taking the scope as
        -- a parameter puts it on BOTH inputs explicitly instead of hoping the
        -- optimizer propagates it.
        --
        -- Upstream cause, traced 2026-08-03 and NOT reported as of that date (no
        -- issue number to cite yet — file it against duckdb/duckdb, not ducklake:
        -- the reproducer needs no DuckLake). DuckDB's filter pull-up
        -- (`src/optimizer/filter_combiner.cpp`) mirrors only comparison
        -- expressions: `FilterCombiner::AddFilter` returns UNSUPPORTED for
        -- anything that is not a comparison/BETWEEN, and `SupportedFilterComparison`
        -- omits COMPARE_IN, so an IN or an OR-of-equalities lands in
        -- `remaining_filters` and is emitted verbatim, never entering the
        -- equivalence-set maps that do the mirroring. Still present on main after
        -- the join-filter-mirroring work (duckdb PR #23009), so this is not a
        -- version we can wait out. Note a CONTIGUOUS integer IN list is rewritten
        -- to a range and DOES mirror — any reproducer must use a SPARSE list.
        --
        -- Measured on DuckDB 1.5.4 against a local DuckLake of 1,000,000 `read`
        -- rows over 200 prep_samples, one file per prep_sample (the layout fastq_to_parquet
        -- writes), 10% of rows non-'pass'. Query is a realistic block — one partial
        -- head prep_sample, 18 complete, one partial tail — selecting 84,600 rows.
        -- Figures are rows the scans actually produced (EXPLAIN ANALYZE):
        --
        --     view    948,999 read +  84,600 read_mask = 1,033,599
        --     macro    93,999 read +  84,600 read_mask =   178,599
        --     floor    84,600 read +  84,600 read_mask =   169,200
        --
        -- The macro's `read` figure is 84,600/0.9 to the row, i.e. its entire
        -- residual is the non-'pass' rate and the two partial end prep_samples cost
        -- nothing. In production this shape fully scanned a ~20.7-billion-row
        -- `read`; a single-prep_sample equality scoped the same query to 5,356 rows in
        -- 0.147 s — which is why this went unnoticed. A one-element IN is rewritten
        -- to `=`, so single-prep_sample blocks (every long-read tile) were always fine.
        --
        -- Two rejected alternatives, both measured, so they are not re-proposed:
        -- passing the block's sequence_idx range as further parameters is identical
        -- to the row (once the prep_sample scope prunes to the right per-prep_sample
        -- files the block's global range spans them anyway), and pushing per-member
        -- (prep_sample, range) pairs down as an EXISTS is far WORSE than the view —
        -- 1,900,000 rows, because it defeats file pruning entirely. Hence ONE macro,
        -- with `read_masked_block` reusing it and leaving its member terms an outer
        -- filter.
        --
        -- Required parameters also make an unscoped fleet-wide masked read
        -- UNREPRESENTABLE rather than merely refused — there is no argument list
        -- that means `every prep_sample`, so the macro has no whole-table form to
        -- construct. THIS IS THE ONE SITE THAT ENFORCES THAT, and every other
        -- comment on the subject points here. The control plane's mandatory-filter
        -- invariant (`sign_read_masked_ticket`, routes/_helpers.py) stays as defense
        -- in depth but is no longer the only thing between a mis-signed ticket and
        -- every study's reads.
        --
        -- Needs DuckDB >= 1.5: on 1.4 this CREATE fails
        -- outright with `DuckLake does not support functions`, so the parameterized
        -- form is not available on an older engine at all.
        --
        -- substr() takes a 1-based start and a LENGTH; list slicing is 1-based and
        -- inclusive on both ends. The qual arrays are guarded for NULL (FASTA /
        -- single-end) symmetrically with their sequence columns.
        --
        -- Trim arithmetic: length() is signed BIGINT, so `length - left - right`
        -- promotes the UINTEGER trims to signed — no unsigned underflow even when
        -- the result is negative. At the exact full-trim boundary
        -- (left+right == length) substr length is 0 -> '' and the slice end < start
        -- -> [], consistently. This ASSUMES the upstream invariant
        -- left_trim+right_trim <= length (enforced upstream at mask-emit time: a
        -- read trimmed below min_length is reason='qc_too_short', never 'pass').
        -- An out-of-contract over-trim row would yield inconsistent bytes; it is
        -- a producer bug, not handled here.
        --
        -- CREATE OR REPLACE (not IF NOT EXISTS): the macro is pure metadata, so a
        -- definition change here is reconciled on every DP startup. IF NOT EXISTS
        -- would silently keep a stale definition on an already-attached catalog —
        -- a privacy-surface footgun (the reason='pass' predicate lives here).
        -- Tables stay IF NOT EXISTS — they hold data.
        --
        -- The DROP VIEW migrates an already-deployed catalog off the view this
        -- macro replaces, and it is NOT what keeps the CREATE below working:
        -- DuckLake keeps views and macros in separate catalog tables, so the two
        -- coexist under one name and BOTH call forms resolve (probed on 1.5.4
        -- against a real DuckLake catalog, either creation order; a table-vs-view
        -- collision does error, so the probe could have failed). That coexistence
        -- is precisely the problem: without the DROP, the old unparameterized view
        -- survives the upgrade and `SELECT * FROM qiita_lake.read_masked` keeps
        -- working unscoped on every catalog that already has one — the exact form
        -- the arguments exist to remove. With it, that call is a Catalog Error and
        -- only the parameterized form remains.
        DROP VIEW IF EXISTS qiita_lake.read_masked;

        CREATE OR REPLACE MACRO qiita_lake.read_masked(p_mask_idx, p_preps) AS TABLE
        SELECT
            m.mask_idx,
            m.prep_sample_idx,
            r.sequence_idx,
            r.read_id,
            substr(r.sequence1, m.left_trim1 + 1,
                   length(r.sequence1) - m.left_trim1 - m.right_trim1) AS sequence1,
            CASE WHEN r.qual1 IS NULL THEN NULL ELSE
                r.qual1[m.left_trim1 + 1 : len(r.qual1) - m.right_trim1] END AS qual1,
            CASE WHEN r.sequence2 IS NULL THEN NULL ELSE
                substr(r.sequence2, m.left_trim2 + 1,
                       length(r.sequence2) - m.left_trim2 - m.right_trim2) END AS sequence2,
            CASE WHEN r.qual2 IS NULL THEN NULL ELSE
                r.qual2[m.left_trim2 + 1 : len(r.qual2) - m.right_trim2] END AS qual2
        FROM (SELECT * FROM qiita_lake.read
              WHERE prep_sample_idx IN (SELECT unnest(p_preps))) r
        JOIN (SELECT * FROM qiita_lake.read_mask
              WHERE mask_idx = p_mask_idx
                AND reason = 'pass'
                AND prep_sample_idx IN (SELECT unnest(p_preps))) m
          ON r.prep_sample_idx = m.prep_sample_idx
         AND r.sequence_idx = m.sequence_idx;",
    )?;
    Ok(())
}

/// Create the DuckLake `alignment` table — the sink for the sharded-alignment
/// consumer.
///
/// One row per emitted alignment: the `align_sharded` native job aligns a block
/// of a prep_sample's HOST-DEPLETED reads against a sharded reference and register-files
/// lands its `alignment.parquet` here. The table is keyed by the CP-minted
/// `alignment_idx` (the align config's params-hash identity: reference, aligner,
/// mask, and shard-set), NOT by the deferred processing_idx / processed_prep_sample
/// hierarchy. It carries `feature_idx` (the aligned subject) but NOT
/// `reference_idx`: reference scoping is a query-time join against
/// `reference_membership`, and a feature's shard is likewise derivable via
/// `reference_membership.shard_id`, so there is no per-row `shard_id` column either
/// (the identifier-ownership design in CLAUDE.md).
///
/// Column order = the exact order `align_sharded`'s COPY writes (so register-files'
/// `ducklake_add_data_files` schema-matches for free): the five CP identity columns
/// (`alignment_idx`, `prep_sample_idx`, `sequence_idx`, `feature_idx`,
/// `mate_feature_idx`) followed by the miint aligner output
/// `a.* EXCLUDE (read_id, reference, mate_reference)` — the SAM columns MINUS the raw
/// VARCHAR subject ids, which are dropped because `feature_idx` / `mate_feature_idx`
/// (cast from them) already carry that identity. That miint output was qiita-verified
/// against the team-mirror v1.5.4 build for BOTH `align_minimap2_sharded` and
/// `align_bowtie2_sharded` (identical schema; see docs/duckdb-miint.md). The types
/// match miint exactly (`flags` USMALLINT, `mapq` UTINYINT, positions/lengths BIGINT)
/// so the parquet registers without a cast; a miint SAM-schema change would need a
/// matching migration here (coupled to the pinned DuckDB/miint version, per the
/// version-lockstep discipline).
///
/// Same DuckLake constraint story as the read/reference tables: no PK/UNIQUE/FK
/// (integrity is enforced upstream — the CP mints alignment_idx; align_sharded
/// stamps feature_idx). Exposed via Flight DoGet (in flight_service::query::ALLOWED_TABLES)
/// for the feature-table (OGU) consumer: reads are always scoped to a single
/// alignment_idx + an explicit prep_sample_idx set, and projected to the columns
/// the ticket signed — required on this surface, and drawn from the allowlist
/// `flight_service::query::ALIGNMENT_PROJECTION_COLUMNS`, which mirrors the column list
/// below. An unscoped or unprojected read is refused. This is host-depleted
/// derived data, not raw human reads.
///
/// The second table, `alignment_origin_spanning`, records which `alignment` rows
/// are one read that crossed a circular contig's origin; its contract is on its
/// DDL below. It is created here rather than by its own `ensure_*` because every
/// `flight_service::lake_edit::ALIGNMENT_DELETE_TABLES` delete drops from both, so a catalog
/// holding one without the other fails those deletes.
pub fn ensure_alignment_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.alignment (
            -- CP identity columns (align_sharded prepends these to the aligner output).
            alignment_idx    BIGINT NOT NULL,
            prep_sample_idx  BIGINT NOT NULL,
            sequence_idx     BIGINT NOT NULL,
            feature_idx      BIGINT NOT NULL,
            mate_feature_idx BIGINT,
            -- miint aligner output minus the raw VARCHAR subject ids
            -- (reference / mate_reference): their identity is already carried by
            -- feature_idx / mate_feature_idx (cast from them in align_sharded), so
            -- persisting the strings too would be redundant.
            flags            USMALLINT,
            position         BIGINT,
            stop_position    BIGINT,
            mapq             UTINYINT,
            cigar            VARCHAR,
            mate_position    BIGINT,
            template_length  BIGINT,
            tag_as           BIGINT,
            tag_xs           BIGINT,
            tag_ys           BIGINT,
            tag_xn           BIGINT,
            tag_xm           BIGINT,
            tag_xo           BIGINT,
            tag_xg           BIGINT,
            tag_nm           BIGINT,
            tag_yt           VARCHAR,
            tag_md           VARCHAR,
            tag_sa           VARCHAR
        );

        -- Evidence that a set of `alignment` rows is one read crossing the origin
        -- of a circular contig. An aligner treats a circular contig as a linear
        -- one, so a read that crosses the origin emits one SAM record per side of
        -- it — more when the read is longer than the contig and wraps past the
        -- origin more than once. Identity and mapq do not separate those records
        -- from any other good alignment; query coverage does, because each covers
        -- only its own share of the read. Upstream documents the behavior and
        -- ships the aggregate that pools it —
        -- https://the-miint.github.io/duckdb-miint/alignment_analysis/#circular-query-coverage
        -- — and `test_origin_spanning_read_splits_into_one_record_per_side` pins
        -- the per-record numbers our own gate turns on. The fragment rows stay in
        -- `alignment` unchanged, one per SAM record with its CIGAR; only the
        -- merged read is recorded here, and only where the evidence exists.
        --
        -- Scope: this describes rows written by a producer that scores a read the
        -- way miint's `circular_query_coverage` does — pooling the fragments'
        -- QUERY INTERVALS, i.e. the union of the query bases they align over the
        -- read length — because that is what admits the fragments to `alignment`
        -- in the first place. Pooling a CONCATENATED CIGAR is a different number
        -- and does not admit them: each fragment clips the other's share of the
        -- read and that clip re-enters `cigar_query_coverage`'s denominator, so
        -- `string_agg(cigar, '')` over an origin-spanning pair scores what one
        -- fragment alone scores. The concatenating form is the only pooled
        -- query-coverage gate in the repo (`align_sharded`'s phase-2 QUALIFY), so
        -- extending that gate to the single-end arm admits nothing and leaves this
        -- table empty. Identity is unaffected by the same concatenation — a clip
        -- is not an aligned column, so it never enters the denominator.
        --
        -- The sharded reference aligner is not a producer as it stands, either.
        -- `align_sharded`'s phase-1 COPY applies
        -- `_MIN_QUERY_COVERAGE_MINIMAP2` per SAM record on the way into the
        -- staging Parquet, and minimap2 serves only the single-end long-read arm
        -- there (`align_planner._ALIGNER_BY_PLATFORM`), so an origin-spanning
        -- read's fragments are filtered out before they are persisted; the pooled
        -- QUALIFY in its phase 2 runs on the paired-end arm alone.
        --
        -- The producer is `qiita_compute_orchestrator.jobs.align_denovo`, which
        -- aligns a prep_sample's masked reads against its OWN assembled contigs (where a
        -- circular contig is a real, assembler-called thing rather than a claim about
        -- a reference). `register_files` loads its staging
        -- `alignment_origin_spanning.parquet` — the control plane derives the table
        -- name from the file stem. That job records a group only where the
        -- coordinates show a single origin crossing: one fragment reaching the contig
        -- end and one starting at its beginning, and no fragment spanning it end to
        -- end. A read the gate cleared but that split across two loci, or that lapped
        -- the contig, keeps its `alignment` rows and gets no row here — for those the
        -- pair below is not a covering interval.
        --
        -- CONTRACT for such a producer's rows: one row per (read, feature), and a
        -- consumer applying a query-coverage predicate to `alignment` MUST LEFT
        -- JOIN this table on (alignment_idx, prep_sample_idx, sequence_idx,
        -- feature_idx) and judge a matched read on `pooled_coverage` instead —
        -- `alignment` alone shows the read as one row per fragment, each of
        -- partial query coverage, so a per-row floor drops it. feature_idx is in
        -- the key because a read's placements on different features are different
        -- subjects, scored separately; the same reason
        -- `qiita_common.feature_table.PAIRED_PLACEMENT_PARTITION` carries it.
        -- Dropping it pools a fragment onto another feature's score.
        --
        -- That key does NOT separate a secondary from the read's primary placement
        -- on the same feature, and the producer now collects secondaries. A
        -- consumer joining on it would judge such a secondary on the primary's
        -- `pooled_coverage`, which was never computed over it — the macro excludes
        -- secondary records. Exclude them (`alignment_is_secondary(flags)`) before
        -- the join: they are alternative placements of the whole read, scored on
        -- their own CIGAR, and no row here describes one.
        --
        -- Superseded by delete-then-register, like `alignment` itself, not by
        -- `flight_service::registration::REPLACE_KEY_TABLES`: a replace-by-key delete reads the
        -- keys out of the incoming file, and a re-run that no longer finds a read
        -- origin-spanning writes no row for it, so it would name no key and the
        -- stale row would survive its own fragments. `delete_alignment_block`
        -- deletes by footprint instead and so covers reads the new run omits.
        CREATE TABLE IF NOT EXISTS qiita_lake.alignment_origin_spanning (
            -- `alignment`'s leading four, same names, types and order.
            -- alignment_idx / prep_sample_idx / sequence_idx are NOT NULL because
            -- a `flight_service::lake_edit::delete_alignment_*` predicate keys on each, and a
            -- NULL is a row no delete can reach. feature_idx is NOT NULL because
            -- it is the contig whose origin the interval below wraps, and because
            -- it completes the join key above.
            alignment_idx   BIGINT NOT NULL,
            prep_sample_idx BIGINT NOT NULL,
            sequence_idx    BIGINT NOT NULL,
            feature_idx     BIGINT NOT NULL,
            -- The merged QUERY interval. A read that wraps the origin still covers
            -- the query contiguously, so one pair describes it.
            query_start     BIGINT,
            query_stop      BIGINT,
            -- The circular REFERENCE interval, on `alignment.position` /
            -- `stop_position`'s axis. feature_start > feature_stop means the
            -- interval wraps the origin. Resolving a wrapped interval to bases
            -- needs the subject's length, which is not duplicated here: join
            -- `sequence_length_bp` on feature_idx in whichever table holds this
            -- producer's subjects — `reference_sequences` when they are reference
            -- features, `assembled_sequence` when they are a prep_sample's own contigs.
            feature_start   BIGINT,
            feature_stop    BIGINT,
            -- Strand of the read relative to the contig — miint's
            -- `alignment_is_reverse` over the fragments' `flags`. Derivable from a
            -- join back to those rows; carried here so this table stands alone,
            -- since reverse is where the interval interpretation flips.
            is_reverse      BOOLEAN,
            -- The pooled scores that admitted the read. Defined as miint's
            -- `circular_query_coverage` defines them, so two producers cannot fill
            -- these columns with different numbers: `pooled_coverage` is its
            -- `coverage` (the fragments' query intervals unioned, over the read
            -- length) and `pooled_identity` is its `identity`, which it takes from
            -- `cigar_pooled_identity` — matching bases over aligned bases across
            -- the fragments, not a mean of their per-fragment identities. The
            -- upstream link in the table note above carries both. Recorded nowhere
            -- else: `alignment` carries the per-fragment CIGARs these are pooled
            -- from, not the pooled result.
            pooled_identity DOUBLE,
            pooled_coverage DOUBLE,
            -- SAM records merged into this row. BIGINT so a producer's count(*)
            -- registers without a cast.
            fragment_count  BIGINT
        );",
    )?;
    Ok(())
}

/// Create the reference-exclusion table and the exclusion-aware `_visible` views.
///
/// `reference_exclusion` is the data-plane mirror of the control-plane blocklist
/// (`qiita.reference_exclusion`): the RESOLVED set of `feature_idx` to exclude
/// (direct feature blocks plus every feature of a blocked genome). The control
/// plane recomputes and ships it WHOLESALE via the `sync_reference_exclusion`
/// DoAction; here it is just a one-column table the views anti-join against.
///
/// `alignment_visible` / `reference_taxonomy_visible` / `amplicon_membership_visible`
/// are the ONLY exclusion-aware read surfaces: each is its base table minus every
/// row whose `feature_idx` is blocked (an `ANTI JOIN` — cheap in DuckDB; the build
/// side is a tiny curated list). An ASV shares the one `feature_idx` space, so a
/// direct ASV block (or a reference-intersected ASV of a blocked genome) is anti-joined
/// by the same list. A blocked genome/feature therefore never reaches an OGU or
/// amplicon feature table or a taxonomy lineage, even though it stays in the base table:
/// exclusion is read-time only, so no aligner index is rebuilt. Phylogeny is
/// deliberately NOT viewed here — `reference_phylogeny` is not row-independent
/// (a node carries parent/child structure; `feature_idx` is on tips only), so a
/// row-wise anti-join would orphan internal parents and malform the tree. The
/// contract instead is that a tree consumer shears the tree to the keep-set
/// (`tips WHERE feature_idx NOT IN reference_exclusion`) with miint's
/// `shear_tree`, so no phylogeny view is built. The consumer today is the
/// client-side `qiita feature-table build --tree`, which honors that keep-set by
/// reading the blocklist over REST — this being the one read surface that cannot
/// hand it an exclusion-aware view — and intersects it with the genomes its table
/// publishes. Neither set implies the other: a curator can block one contig of a
/// genome that still publishes on a sibling's alignments.
///
/// `CREATE OR REPLACE VIEW` (not `IF NOT EXISTS`), for the same reason the
/// `read_masked` macro is `CREATE OR REPLACE`: the
/// anti-join predicate IS the enforcement surface, so a definition change must
/// reconcile on every DP startup rather than silently keep a stale view on an
/// already-attached catalog. Must run AFTER `ensure_reference_tables` +
/// `ensure_alignment_tables` + `ensure_amplicon_tables` (the views reference
/// `reference_taxonomy`, `alignment` and `amplicon_membership`).
pub fn ensure_exclusion_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "-- Resolved excluded feature_idx set, mirrored wholesale from the CP
        -- blocklist. Same DuckLake constraint story as the sibling tables: no
        -- PK/UNIQUE/FK (the CP owns integrity; a replayed sync is a full replace).
        CREATE TABLE IF NOT EXISTS qiita_lake.reference_exclusion (
            feature_idx BIGINT NOT NULL
        );

        CREATE OR REPLACE VIEW qiita_lake.alignment_visible AS
        SELECT a.*
        FROM qiita_lake.alignment a
        ANTI JOIN qiita_lake.reference_exclusion x USING (feature_idx);

        CREATE OR REPLACE VIEW qiita_lake.reference_taxonomy_visible AS
        SELECT t.*
        FROM qiita_lake.reference_taxonomy t
        ANTI JOIN qiita_lake.reference_exclusion x USING (feature_idx);

        CREATE OR REPLACE VIEW qiita_lake.amplicon_membership_visible AS
        SELECT m.*
        FROM qiita_lake.amplicon_membership m
        ANTI JOIN qiita_lake.reference_exclusion x USING (feature_idx);",
    )?;
    Ok(())
}

/// Create the assembly-result tables in DuckLake — the assembly analog of the
/// reference-sequence tables, following the SAME chunked + content-hashed model.
///
/// A contig is stored ONCE, deduped by content hash and keyed by the CP-minted
/// `feature_idx` (the shared `qiita.feature` space, minted via `mint-features`),
/// exactly like a reference sequence. The bytes are 64 KB chunks (reassemble via
/// `string_agg(chunk_data, '' ORDER BY chunk_index)`), never a bulk VARCHAR cell.
/// `assembly_membership` records which features a prep_sample's assembly contains
/// and in which bin — the DuckLake copy of `qiita.assembly_membership`, for bulk
/// joins against the sequences.
/// `bin_quality` is per-subject CheckM — one row per refined bin, per circular
/// contig, and per unbinned contig above the residue length cut. The DDL below
/// carries its join key and column provenance.
///
/// Same DuckLake constraint story as the read/reference tables: no PK/UNIQUE/FK
/// (the CP mints feature_idx/dedups on sequence_hash, the orchestrator verifies
/// before load, and the data plane replaces on the key at register time).
/// All four are additionally REPLACED at register time — `assembled_sequence` /
/// `assembled_sequence_chunks` on `feature_idx`, `assembly_membership` /
/// `bin_quality` on `(prep_sample_idx, processing_idx)`. The keys and what
/// admits each table are in `flight_service::registration::REPLACE_KEY_TABLES`.
///
/// `assembled_sequence` / `assembled_sequence_chunks` are Flight-readable, and so
/// is `bin_quality` — all three are in `flight_service::query::ALLOWED_TABLES`, scoped to
/// one `(prep_sample_idx, processing_idx)` run. `assembly_membership` is not: it is
/// a register_files write target, SQL-queryable in the catalog, off the external
/// read-back path, and additionally what resolves the two sequence surfaces' run
/// scope — read by `flight_service::query::build_assembly_run_query` as a semi join,
/// never streamed.
pub fn ensure_assembly_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "-- One row per UNIQUE contig (content-hash deduped), keyed by the minted
        -- feature_idx. Mirrors reference_sequences: sequence_length_bp lives here
        -- (kept for coverage), the bytes live in the chunks table.
        CREATE TABLE IF NOT EXISTS qiita_lake.assembled_sequence (
            feature_idx BIGINT NOT NULL,
            sequence_hash UUID NOT NULL,
            sequence_length_bp BIGINT NOT NULL
        );

        -- The contig bytes in 64 KB chunks (reassemble with
        -- string_agg(chunk_data, '' ORDER BY chunk_index)). Mirrors
        -- reference_sequence_chunks; loaded multi-file (a <table>/ subdir of parts)
        -- so a large assembly never OOMs a single-file sort+write.
        CREATE TABLE IF NOT EXISTS qiita_lake.assembled_sequence_chunks (
            feature_idx BIGINT NOT NULL,
            chunk_index INTEGER NOT NULL,
            chunk_data VARCHAR NOT NULL
        );

        -- Which features a (prep_sample, processing) assembly run contains, and in
        -- which bin. processing_idx disambiguates runs (bin_id reused across
        -- prep_samples AND runs); the `kind` value set is enumerated in
        -- qiita_common.assembly_constants. The DuckLake copy of
        -- qiita.assembly_membership for bulk joins with the sequences.
        --
        -- raw_name, circularity, depth and mult are the assembler's own per-contig
        -- report, nullable and NULL for every row written before they existed. Their
        -- meaning is stated once, as COMMENT ON COLUMN on the Postgres twin
        -- qiita.assembly_membership; do not restate it here. The assembler
        -- itself is NOT among them -- it is captured in qiita.processing via
        -- processing_idx, as bin_quality's comment below says of the same field.
        -- genome_idx is the subject's qiita.genome, as on the Postgres twin; NULL on
        -- rows registered before it was written.
        CREATE TABLE IF NOT EXISTS qiita_lake.assembly_membership (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            kind VARCHAR NOT NULL,
            bin_id VARCHAR NOT NULL,
            feature_idx BIGINT NOT NULL,
            raw_name VARCHAR,
            circularity VARCHAR,
            depth DOUBLE,
            mult DOUBLE,
            genome_idx BIGINT
        );

        -- Per-subject CheckM quality: one row per refined bin (kind MAG), per
        -- circular contig (kind LCG), and per unbinned contig above the length cut
        -- (kind UNBINNED), from the three runs checkm.sh scores separately. The
        -- UNBINNED rows are a SUBSET of the UNBINNED memberships — a contig under
        -- the cut has a membership row and no row here, so the two join LEFT.
        -- Joins to its contigs via assembly_membership on
        -- (prep_sample_idx, processing_idx, kind, bin_id). completeness /
        -- contamination / strain_heterogeneity + marker_lineage from `checkm
        -- lineage_wf --tab_table`; genome_size / n_contigs from `checkm qa -o 2`;
        -- das_tool_score / source_binner are DAS_Tool provenance. The assembler is
        -- captured in qiita.processing (processing_idx), not repeated here.
        -- genome_idx is the subject's qiita.genome (NULL on rows registered before
        -- it was written), the key the gene-call tables name the subject by.
        CREATE TABLE IF NOT EXISTS qiita_lake.bin_quality (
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
            source_binner VARCHAR,
            genome_idx BIGINT
        );",
    )?;
    // `CREATE TABLE IF NOT EXISTS` leaves a lake that already holds
    // assembly_membership at its earlier five columns untouched, and
    // `ducklake_add_data_files` refuses a Parquet carrying a column the target
    // lacks ("Column ... exists in file ... but was not found in table"), so
    // without this every assembly registration into an existing lake fails.
    // Evolving here rather than in a one-shot operator step keeps the boot path
    // the only place the lake schema is defined. The column list is stated twice
    // inside this function -- once in the CREATE for a fresh lake, once here for
    // an existing one -- and a column added to only one of them leaves a deployed
    // lake narrow, which surfaces at the next registration rather than at boot.
    // ensure_assembly_tables_is_idempotent asserts assembly_membership's full shape,
    // so it fails on the CREATE half; the widening tests cover the ALTER half.
    conn.execute_batch(
        "ALTER TABLE qiita_lake.assembly_membership ADD COLUMN IF NOT EXISTS raw_name VARCHAR;
         ALTER TABLE qiita_lake.assembly_membership ADD COLUMN IF NOT EXISTS circularity VARCHAR;
         ALTER TABLE qiita_lake.assembly_membership ADD COLUMN IF NOT EXISTS depth DOUBLE;
         ALTER TABLE qiita_lake.assembly_membership ADD COLUMN IF NOT EXISTS mult DOUBLE;
         ALTER TABLE qiita_lake.assembly_membership ADD COLUMN IF NOT EXISTS genome_idx BIGINT;
         ALTER TABLE qiita_lake.bin_quality ADD COLUMN IF NOT EXISTS genome_idx BIGINT;",
    )?;
    // Pin DuckLake's own rewrites of the chunk table (see CHUNK_ROW_GROUP_SIZE).
    conn.execute_batch(&format!(
        "CALL qiita_lake.set_option('parquet_row_group_size', {CHUNK_ROW_GROUP_SIZE}, \
         table_name => 'assembled_sequence_chunks');"
    ))?;
    Ok(())
}

/// The myloasm provenance tables, in the order `ensure_myloasm_tables` creates them.
/// Test-only: the tests that walk all six read it, and nothing at runtime does.
#[cfg(test)]
pub(crate) const MYLOASM_TABLES: &[&str] = &[
    "myloasm_contig",
    "myloasm_layout",
    "myloasm_mapping",
    "myloasm_link",
    "myloasm_split",
    "myloasm_run",
];

/// Create the myloasm provenance tables: per assembly run, which reads myloasm
/// built each contig from and placed on it, how its contigs connect, where it
/// split chimeric reads, and how it was invoked. No sequence bytes; a read is a
/// `sequence_idx` and a contig a `contig_num` (plus `feature_idx` for a primary
/// contig). What each column means, and why `contig_num` identifies a contig
/// within a run, is stated once in `qiita_common.myloasm_constants`, which also
/// holds the column lists the writer uses; a qiita-common test pins those, and
/// this table list, against the DDL below.
///
/// Every table is replaced per run at register time, keyed on
/// `(prep_sample_idx, processing_idx)` read from `myloasm_run`
/// (`flight_service::registration::REPLACE_KEY_TABLES`). None is Flight-readable.
pub fn ensure_myloasm_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_contig (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            contig_num BIGINT NOT NULL,
            feature_idx BIGINT,
            dereplication_status VARCHAR NOT NULL,
            polished_length BIGINT,
            unpolished_length BIGINT NOT NULL,
            circularity VARCHAR,
            depth_identity_99 DOUBLE,
            depth_identity_99_75 DOUBLE,
            depth_identity_100 DOUBLE,
            median_depth_identity_100 DOUBLE,
            kmer_multiplicity DOUBLE,
            kmer_multiplicity_flag VARCHAR,
            secondary_to_contig_num BIGINT,
            secondary_aligned_percent DOUBLE,
            secondary_ani_percent DOUBLE
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_layout (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            contig_num BIGINT NOT NULL,
            layout_order BIGINT NOT NULL,
            position BIGINT NOT NULL,
            stop_position BIGINT NOT NULL,
            sequence_idx BIGINT NOT NULL,
            split_suffix VARCHAR,
            piece_offset BIGINT NOT NULL,
            piece_length BIGINT NOT NULL,
            query_start BIGINT NOT NULL,
            query_stop BIGINT NOT NULL,
            strand VARCHAR NOT NULL,
            read_depth_identity_99 DOUBLE,
            read_depth_identity_99_75 DOUBLE,
            read_depth_identity_100 DOUBLE,
            next_overlap_length BIGINT,
            next_shared_snpmers BIGINT,
            next_differing_snpmers BIGINT
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_mapping (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            sequence_idx BIGINT NOT NULL,
            split_suffix VARCHAR,
            piece_offset BIGINT NOT NULL,
            piece_length BIGINT NOT NULL,
            query_start BIGINT NOT NULL,
            query_stop BIGINT NOT NULL,
            strand VARCHAR NOT NULL,
            contig_num BIGINT NOT NULL,
            position BIGINT NOT NULL,
            stop_position BIGINT NOT NULL,
            query_anchor_span BIGINT,
            contig_anchor_span BIGINT,
            shared_minimizers BIGINT,
            shared_snpmers BIGINT,
            differing_snpmers BIGINT
        );

        -- The overlap evidence and the two end reads are nullable: see the
        -- `read_myloasm_*` entry in docs/duckdb-miint.md.
        CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_link (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            from_contig_num BIGINT NOT NULL,
            from_orientation VARCHAR NOT NULL,
            to_contig_num BIGINT NOT NULL,
            to_orientation VARCHAR NOT NULL,
            overlap_length BIGINT,
            shared_snpmers BIGINT,
            differing_snpmers BIGINT,
            shared_minimizers BIGINT,
            snpmer_identity_percent DOUBLE,
            from_sequence_idx BIGINT,
            from_split_suffix VARCHAR,
            to_sequence_idx BIGINT,
            to_split_suffix VARCHAR
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_split (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            sequence_idx BIGINT NOT NULL,
            parent_split_suffix VARCHAR,
            cleaning_round INTEGER NOT NULL,
            breakpoint_order BIGINT NOT NULL,
            query_start BIGINT NOT NULL,
            query_stop BIGINT NOT NULL,
            split_condition INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.myloasm_run (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            log_name VARCHAR NOT NULL,
            started_at TIMESTAMP,
            myloasm_version VARCHAR NOT NULL,
            command VARCHAR NOT NULL,
            kmer_size INTEGER NOT NULL,
            compression INTEGER NOT NULL,
            hifi BOOLEAN NOT NULL
        );",
    )?;
    Ok(())
}

/// The gene-call tables, in the order `ensure_gene_call_tables` creates them.
/// Test-only, as `MYLOASM_TABLES`.
#[cfg(test)]
pub(crate) const GENE_CALL_TABLES: &[&str] = &["gene_call", "gene_call_contig"];

/// Create the gene-call tables: Prodigal's genes for each assembly subject CheckM
/// scores, once per call set, with one row per contig of each called subject for its
/// settings, outcome and model. What each column means, the call sets, and why the
/// coordinates are on the contig's canonical strand are stated once in
/// `qiita_common.gene_call_constants`, which also holds the column lists the writer
/// uses; a qiita-common test pins those, and this table list, against the DDL below.
///
/// Both tables are replaced per run at register time, keyed on
/// `(prep_sample_idx, processing_idx)` read from the same registration's
/// `assembly_membership` (`flight_service::registration::REPLACE_KEY_TABLES`).
/// Neither is Flight-readable.
pub fn ensure_gene_call_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.gene_call (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            call_set VARCHAR NOT NULL,
            parent_feature_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            position BIGINT NOT NULL,
            stop_position BIGINT NOT NULL,
            strand VARCHAR NOT NULL,
            score DOUBLE NOT NULL,
            partial_left BOOLEAN NOT NULL,
            partial_right BOOLEAN NOT NULL,
            start_type VARCHAR NOT NULL,
            confidence DOUBLE NOT NULL,
            attributes MAP(VARCHAR, VARCHAR) NOT NULL,
            protein VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.gene_call_contig (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            call_set VARCHAR NOT NULL,
            feature_idx BIGINT NOT NULL,
            contig_order INTEGER NOT NULL,
            meta_mode BOOLEAN NOT NULL,
            closed_ends BOOLEAN NOT NULL,
            mask_regions BOOLEAN NOT NULL,
            status VARCHAR NOT NULL,
            translation_table INTEGER,
            uses_sd BOOLEAN,
            meta_bin INTEGER,
            model_desc VARCHAR,
            model_gc_content DOUBLE
        );",
    )?;
    Ok(())
}

/// The placement tables, in the order `ensure_placement_tables` creates them;
/// `placement_run` first. A reference delete empties each of the reference's rows
/// (`flight_service::lake_edit`).
pub(crate) const PLACEMENT_TABLES: &[&str] = &[
    "placement_run",
    "placement_contig_status",
    "placement_contig",
    "placement_genome_filter",
    "placement_genome_status",
    "placement_genome",
];

/// Create the placement tables: where each subject of an assembly run sits on a
/// reference's tree. What each table and column means, and how the columns a row does
/// not carry are read from the assembly run, is stated once in
/// `qiita_common.placement_constants`, which also holds the column lists the writer
/// uses; a qiita-common test pins those, and this table list, against the DDL below.
///
/// Every table is keyed on the placement run, `(prep_sample_idx, processing_idx)`,
/// where `processing_idx` is the placement's own `qiita.processing` row (its params are
/// listed once, on `qiita_control_plane.runner._placement.placement_processing_params`).
/// `placement_run` also records the assembly processing it placed, which the macros
/// read, and the reference, which a reference delete reads.
///
/// Each table has a `<table>_current(processing_idxs)` table macro
/// (`ensure_placement_current_macros`) holding the rows of the runs of those
/// placements that are current: placed over the membership the lake holds now for
/// the assembly run (the run's fingerprint, `PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL`,
/// equals the one computed over `assembly_membership`). A run placed before a
/// re-assembly keeps its rows and is left out.
///
/// All six are replaced per placement run at register time, on the keys read from
/// the same registration's `placement_run`
/// (`flight_service::registration::REPLACE_KEY_TABLES`). A reference delete deletes
/// the runs whose `placement_run.reference_idx` is the reference
/// (`flight_service::lake_edit`). None is Flight-readable; the Flight surface
/// `placement_genome_candidate` reads their candidates (`ensure_placement_current_macros`).
pub fn ensure_placement_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.placement_run (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            assembly_processing_idx BIGINT NOT NULL,
            reference_idx BIGINT NOT NULL,
            placer_batch_settings MAP(VARCHAR, VARCHAR) NOT NULL,
            membership_fingerprint VARCHAR NOT NULL,
            work_ticket_idx BIGINT NOT NULL,
            placed_at TIMESTAMP WITH TIME ZONE NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.placement_contig_status (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            kind VARCHAR NOT NULL,
            placed BOOLEAN NOT NULL,
            n_candidates INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.placement_contig (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            edge_num BIGINT NOT NULL,
            likelihood DOUBLE NOT NULL,
            like_weight_ratio DOUBLE NOT NULL,
            distal_length DOUBLE NOT NULL,
            pendant_length DOUBLE NOT NULL,
            distance DOUBLE NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.placement_genome_filter (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            pre_p DOUBLE NOT NULL,
            post_p DOUBLE,
            jest_pass BOOLEAN NOT NULL
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.placement_genome_status (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            placed BOOLEAN NOT NULL,
            cap_applied BOOLEAN,
            jest_consensus_edge BIGINT
        );

        CREATE TABLE IF NOT EXISTS qiita_lake.placement_genome (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            edge_num BIGINT NOT NULL,
            likelihood DOUBLE NOT NULL,
            like_weight_ratio DOUBLE NOT NULL,
            distal_length DOUBLE NOT NULL,
            pendant_length DOUBLE NOT NULL,
            distance DOUBLE NOT NULL
        );",
    )?;
    Ok(())
}

/// The membership fingerprint of an assembly run, over `assembly_membership`
/// rows grouped by run: `qiita_common.placement_constants.MEMBERSHIP_FINGERPRINT_SQL`,
/// which a qiita-common test pins equal to this text.
pub(crate) const PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL: &str = "sha256(string_agg(feature_idx::VARCHAR || chr(9) || kind || chr(9) || bin_id, chr(10) ORDER BY feature_idx, kind, bin_id))";

/// The CTEs that name the runs of the placements that `processing_idxs` names:
/// `asked_run`, every run of them, current or not, and `current_run(prep_sample_idx,
/// processing_idx)`, the ones placed over the membership the lake holds now. Shared by
/// every macro below, so one placement and one membership decide "current" for all of
/// them. With `cohort`, the macro also takes `prep_sample_idxs` (a `BIGINT[]`) and asks
/// only for their runs, so no fingerprint is computed outside them.
fn placement_current_run_ctes(cohort: bool) -> String {
    let cohort_join = if cohort {
        "SEMI JOIN (SELECT unnest(prep_sample_idxs) AS prep_sample_idx) c \
           USING (prep_sample_idx)"
    } else {
        ""
    };
    format!(
        "asked_run AS ( \
             SELECT r.prep_sample_idx, r.processing_idx, r.assembly_processing_idx, \
                    r.membership_fingerprint \
             FROM qiita_lake.placement_run r \
             SEMI JOIN (SELECT unnest(processing_idxs) AS processing_idx) p \
               USING (processing_idx) \
             {cohort_join}), \
         lake_membership AS ( \
             SELECT m.prep_sample_idx, m.processing_idx AS assembly_processing_idx, \
                    {PLACEMENT_MEMBERSHIP_FINGERPRINT_SQL} AS membership_fingerprint \
             FROM qiita_lake.assembly_membership m \
             SEMI JOIN asked_run a \
               ON m.prep_sample_idx = a.prep_sample_idx \
              AND m.processing_idx = a.assembly_processing_idx \
             GROUP BY m.prep_sample_idx, m.processing_idx), \
         current_run AS ( \
             SELECT a.prep_sample_idx, a.processing_idx FROM asked_run a \
             SEMI JOIN lake_membership \
               USING (prep_sample_idx, assembly_processing_idx, membership_fingerprint))"
    )
}

/// A subject's kind, as `placement_contig_status.kind` records it:
/// `qiita_common.assembly_constants.KIND_MAG` / `KIND_LCG`, which a qiita-common test
/// pins equal to these.
pub(crate) const PLACEMENT_KIND_MAG: &str = "MAG";
pub(crate) const PLACEMENT_KIND_LCG: &str = "LCG";

/// The macro behind the Flight surface `placement_genome_candidate`
/// (`flight_service::query`).
pub(crate) const PLACEMENT_GENOME_CANDIDATE_MACRO: &str =
    "qiita_lake.placement_genome_candidate_current";

/// The columns of `placement_genome_candidate_current`, in its order: the run key, the
/// subject, what miint's `tree_resolve_placement` reads of a placement
/// (https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements), and
/// `run_status`, one of the three below.
pub(crate) const PLACEMENT_GENOME_CANDIDATE_COLUMNS: &str = "prep_sample_idx, processing_idx, \
     genome_idx, edge_num, like_weight_ratio, distal_length, pendant_length, run_status";

/// `placement_genome_candidate_current`'s `run_status`: a candidate of a current run; the
/// one row of a run placed over a membership that the lake no longer holds; the one row
/// of a cohort prep_sample with no run of the asked placements.
/// `qiita_common.placement_constants.PLACEMENT_RUN_STATUS_*`, which a qiita-common test
/// pins equal to these.
pub(crate) const PLACEMENT_RUN_CURRENT: &str = "current";
pub(crate) const PLACEMENT_RUN_STALE: &str = "stale";
pub(crate) const PLACEMENT_RUN_UNPLACED: &str = "unplaced";

/// Create the placement tables' `<table>_current(processing_idxs)` macros
/// (`ensure_placement_tables` says what they hold) and
/// `placement_genome_candidate_current(processing_idxs, prep_sample_idxs)`.
/// `processing_idxs` is a `BIGINT[]` of placement processings, the ones that the caller
/// counts as current for the settings it asks about; the lake does not hold those
/// params. CREATE OR REPLACE, as `read_masked`: a macro holds no data, so a definition
/// change is reconciled on every start.
///
/// `placement_genome_candidate_current` answers, in one statement, about the prep_samples
/// of `prep_sample_idxs`:
/// - from each current run, every candidate edge of each MAG and LCG (a subject's kind
///   is its contigs' `placement_contig_status.kind`; an UNBINNED subject has no row);
/// - one row for each run that is not current, and one for each prep_sample with no run
///   of the asked placements, with NULL in every column but `prep_sample_idx`,
///   `processing_idx` (NULL too for a prep_sample with no run) and `run_status`.
pub fn ensure_placement_current_macros(
    conn: &Connection,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctes = placement_current_run_ctes(false);
    for table in PLACEMENT_TABLES {
        conn.execute_batch(&format!(
            "CREATE OR REPLACE MACRO qiita_lake.{table}_current(processing_idxs) AS TABLE \
             WITH {ctes} \
             SELECT t.* FROM qiita_lake.{table} t \
             SEMI JOIN current_run USING (prep_sample_idx, processing_idx);"
        ))?;
    }
    let cohort_ctes = placement_current_run_ctes(true);
    conn.execute_batch(&format!(
        "CREATE OR REPLACE MACRO \
         {PLACEMENT_GENOME_CANDIDATE_MACRO}(processing_idxs, prep_sample_idxs) AS TABLE \
         WITH {cohort_ctes}, \
         subject AS ( \
             SELECT c.prep_sample_idx, c.processing_idx, c.genome_idx \
             FROM qiita_lake.placement_contig_status c \
             SEMI JOIN current_run USING (prep_sample_idx, processing_idx) \
             WHERE c.kind IN ('{PLACEMENT_KIND_MAG}', '{PLACEMENT_KIND_LCG}')) \
         SELECT {PLACEMENT_GENOME_CANDIDATE_COLUMNS} FROM ( \
         SELECT g.prep_sample_idx, g.processing_idx, g.genome_idx, g.edge_num, \
                g.like_weight_ratio, g.distal_length, g.pendant_length, \
                '{PLACEMENT_RUN_CURRENT}' AS run_status \
         FROM qiita_lake.placement_genome g \
         SEMI JOIN subject USING (prep_sample_idx, processing_idx, genome_idx) \
         UNION ALL BY NAME \
         SELECT a.prep_sample_idx, a.processing_idx, '{PLACEMENT_RUN_STALE}' AS run_status \
         FROM asked_run a ANTI JOIN current_run USING (prep_sample_idx, processing_idx) \
         UNION ALL BY NAME \
         SELECT c.prep_sample_idx, '{PLACEMENT_RUN_UNPLACED}' AS run_status \
         FROM (SELECT DISTINCT unnest(prep_sample_idxs) AS prep_sample_idx) c \
         ANTI JOIN asked_run USING (prep_sample_idx));"
    ))?;
    Ok(())
}

/// per-sample ASV feature counts from a deblur run: feature membership plus
/// abundance, keyed by `processing_idx` (the run) and `feature_idx` (the ASV);
/// plus the ASV sequences themselves (`amplicon_sequence`, keyed by feature_idx)
/// so an ASV never has to be recomputed to read back. An ASV is short (a single
/// 64 KB chunk at most), so its bytes are stored INLINE in `amplicon_sequence`
/// rather than in a chunk table — unlike the assembly tables, whose genome
/// contigs are chunked. the derived closed-reference feature table aggregates
/// membership; it is never itself stored. How a re-load of either table converges is
/// in `flight_service::registration` (`REPLACE_KEY_TABLES`, `KEEP_STORED_TABLE`).
pub fn ensure_amplicon_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.amplicon_membership (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            feature_idx BIGINT NOT NULL,
            count BIGINT NOT NULL
        );

        -- One row per UNIQUE ASV (content-hash deduped), keyed by feature_idx,
        -- with its bytes stored inline. An ASV is short, so there is no separate
        -- chunk table (the chunking the reference/assembly tails need for genomes
        -- is pure overhead here).
        CREATE TABLE IF NOT EXISTS qiita_lake.amplicon_sequence (
            feature_idx BIGINT NOT NULL,
            sequence_hash UUID NOT NULL,
            sequence_length_bp BIGINT NOT NULL,
            sequence VARCHAR NOT NULL
        );",
    )?;
    // `CREATE TABLE IF NOT EXISTS` leaves a lake that already holds the earlier
    // three-column `amplicon_sequence` (its bytes lived in the now-removed
    // `amplicon_sequence_chunks`) untouched, and `ducklake_add_data_files` refuses a
    // Parquet carrying a column the target lacks ("Column ... exists in file ... but
    // was not found in table"), so without this every amplicon registration into an
    // existing lake fails once the loader writes the inline `sequence`. Added nullable
    // -- the CREATE states NOT NULL for a fresh lake, but a widen cannot retro-fill
    // existing rows -- and the loader always provides it. Same evolve-at-boot pattern,
    // and reasons, as ensure_assembly_tables.
    // `register_files` copies this table's new rows in with an INSERT, which DuckLake
    // may inline (`REGISTERED_FILE_INLINING_ROW_LIMIT`), and inlined rows slow a
    // filtered read (`flush_registered_file`). Nothing flushes this table, so it
    // inlines nothing.
    conn.execute_batch(
        "ALTER TABLE qiita_lake.amplicon_sequence ADD COLUMN IF NOT EXISTS sequence VARCHAR;
         CALL qiita_lake.set_option('data_inlining_row_limit', 0, \
          table_name => 'amplicon_sequence');",
    )?;
    Ok(())
}

/// sylph profiles: one row per genome sylph reported for one prep_sample, keyed by
/// `processing_idx` (the run) and `genome_idx` (the genome, which a
/// `build-sylph-index` database names it by). Values are as miint returns them
/// (their scales: duckdb-miint#565 under Open upstream gaps in docs/duckdb-miint.md).
/// Replace-keyed in `flight_service::registration::REPLACE_KEY_TABLES`. Written by
/// the `sylph_profile` job (`qiita_common.sylph_constants.SYLPH_PROFILE_TABLE`).
/// The columns are miint's
/// (<https://the-miint.github.io/duckdb-miint/profiling/#sylph_profile>). Which of
/// them can be NULL is not documented there; the `NOT NULL`s are this table's choice
/// until duckdb-miint#575 documents it. `kmers_reassigned` stays nullable.
pub fn ensure_sylph_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.sylph_profile (
            prep_sample_idx BIGINT NOT NULL,
            processing_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL,
            sequence_abundance DOUBLE NOT NULL,
            taxonomic_abundance DOUBLE NOT NULL,
            adjusted_ani DOUBLE NOT NULL,
            naive_ani DOUBLE NOT NULL,
            eff_cov DOUBLE NOT NULL,
            kmers_reassigned BIGINT
        );",
    )?;
    Ok(())
}

/// The most rows one INSERT into `registered_file` keeps inline in the catalog
/// rather than writing to a Parquet file of its own. DuckLake applies
/// `data_inlining_row_limit` per statement, with a default of 10. An INSERT per
/// file would stay under the default, at a statement per file; `register_files`
/// records a registration in one INSERT instead, so the limit sits above the
/// most files one registration carries. A producer stages one file, a file per
/// prep_sample of a pool, or a part per gigabyte or more of a large load, so
/// 10,000 files is a pool of 10,000 prep_samples or terabytes of one load. A
/// registration past the limit is still recorded, in a small file of its own.
const REGISTERED_FILE_INLINING_ROW_LIMIT: u32 = 10_000;

/// Create the ledger of completed registrations: a row per file
/// `register_files` registered, written in the transaction that registered it,
/// and never deleted. What reads it, and why it is a lake table, is at its
/// replay check (`flight_service::registration::register_files`), which keys on
/// `data_file` alone; `lake_table`, `work_ticket_idx` and `registered_at` are for
/// an operator reading the table. Its rows stay inline in the catalog until
/// `flush_registered_file` writes them out.
pub fn ensure_registered_file_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS qiita_lake.registered_file (
            -- The lake path, as `ducklake_add_data_files` was given it.
            data_file VARCHAR NOT NULL,
            lake_table VARCHAR NOT NULL,
            work_ticket_idx BIGINT NOT NULL,
            -- When the registration's transaction began.
            registered_at TIMESTAMPTZ NOT NULL
        );
        CALL qiita_lake.set_option('data_inlining_row_limit', \
         {REGISTERED_FILE_INLINING_ROW_LIMIT}, table_name => 'registered_file');"
    ))?;
    Ok(())
}

/// Move the ledger's inlined rows out of the catalog's Postgres into a Parquet
/// file.
///
/// DuckLake reads a table's inlined rows without pushing a filter down, so the
/// ledger lookup `register_files` makes on every call costs in proportion to the
/// rows still inlined: 25 ms at 100,000 rows, against 5 ms once the same rows
/// were flushed to one file. `setup_catalog_once` flushes at each start, which
/// bounds the inlined rows by the registrations made since.
///
/// Each flush with rows to move writes one more file, and nothing merges them.
/// The lookup over 100,000 rows took 4 ms in one file, 4 ms spread over 50 and
/// 9 ms over 200: two hundred starts about double it, still well under the cost
/// of the same rows left inline.
///
/// A flush never failed beside registrations committing, so it is safe while
/// other data planes serve. Registrations that only inserted lost no COMMIT to it
/// (DuckDB 2.0.0, ducklake 417a9117); one that loses a COMMIT to it retries, and
/// a boot flushes once.
fn flush_registered_file(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CALL ducklake_flush_inlined_data('qiita_lake', table_name => 'registered_file');",
    )?;
    Ok(())
}

/// Create every lake table the data plane relies on. This is the one list of
/// them: a caller that needs a catalog shaped like a deploy's calls this rather
/// than combining the `ensure_*` functions itself.
pub fn ensure_lake_tables(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    ensure_reference_tables(conn)?;
    ensure_read_tables(conn)?;
    ensure_alignment_tables(conn)?;
    ensure_assembly_tables(conn)?;
    ensure_myloasm_tables(conn)?;
    ensure_gene_call_tables(conn)?;
    ensure_placement_tables(conn)?;
    // After the assembly and placement tables, which the macros read.
    ensure_placement_current_macros(conn)?;
    ensure_amplicon_tables(conn)?;
    ensure_sylph_tables(conn)?;
    ensure_registered_file_table(conn)?;
    // Must run after reference + alignment tables — the `_visible` views join them.
    ensure_exclusion_tables(conn)?;
    ensure_feature_genome_table(conn)?;
    Ok(())
}

/// Create `feature_genome`, the lake mirror of the control plane's
/// `qiita.feature_genome`: which genome each reference feature belongs to. The
/// control plane owns the table and ships it whole through the `sync_feature_genome`
/// DoAction (`flight_service::lake_edit`), as it ships `reference_exclusion`; the
/// lake holds it so the `reference_genome_map` Flight surface can join it to
/// `reference_membership`. No PK/UNIQUE/FK, as the sibling tables: Postgres owns its
/// integrity and a sync is a full replace.
pub fn ensure_feature_genome_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS qiita_lake.feature_genome (
            feature_idx BIGINT NOT NULL,
            genome_idx BIGINT NOT NULL
        );",
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "ducklake_tests.rs"]
mod tests;

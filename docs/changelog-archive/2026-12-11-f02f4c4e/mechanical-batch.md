### Changed

- **The CLI exits through `sys.exit` everywhere (#1021).** Six `raise SystemExit(1)` sites in
  `cli/_bootstrap.py` and `cli/user/pool.py` call `sys.exit(1)`; status and messages are
  unchanged.
- **`submit-bcl-convert`, `submit-pacbio-ingest` and `submit-golay-demux` read
  `--preflight-blob` once (#1021).** The bytes they upload are the bytes they validate: the
  pre-flight readers take those bytes and load them with `load_db_bytes`, as the server's
  reader does. `submit-golay-demux` therefore refuses a legacy CSV sheet up front; the
  runner never accepted one, since it loads the stored blob as SQLite.
- **A missing or unreadable input file says so (#1021).** The three submit commands'
  `--preflight-blob`, `sequenced-pool create --run-preflight-blob` and `submit-reads`'
  local files answer "does not exist" for a missing path and quote the OS error (such as
  "Permission denied") for one they cannot reach, where they said "is not a regular file".
  `sequenced-pool create` reads its file through the same helper as the submit commands.
- **`bcl_convert_prep` loads the pool's pre-flight in memory (#1021).** It no longer writes
  `preflight.db` into the step workspace (and so into its manifest), and the connection
  that it hands to `save_bclconvert_v1_csv` now has the shipped schema patches applied and
  foreign keys on; the samplesheet is unchanged.
- **`qiita study get`, `study patch` and `study access list|grant|set-tier|revoke` accept
  `--study-export-id` (#1021),** as the other study-scoped subcommands do; `--study-idx`
  still works. The getting-started runbook names the study by its export id in its
  access examples and shows `qiita study patch`.
- **`build-sif.sh`'s VERIFY gates read all of `VERIFY_CMD`'s output (#1021).** Both gates
  capture the output and grep it as a here-string, so a long output can no longer make a
  match read as a miss under `pipefail` (a spurious rebuild at the idempotency gate, an
  aborted deploy after the build).
- **Biosample responses are built from the row (#1021),** as the study responses already
  are: `_biosample_core_row_dict` passes the row's columns through instead of naming each
  one. Response bodies are unchanged.
- **One `IncompleteMintError` and one mint gap helper (#1021).** The identifier and feature
  mints share `repositories.IncompleteMintError`, whose `missing` maps each idx column to
  the requested values left without an identifier, and `missing_by_column`. The mint
  routes' status codes and details are unchanged.
- **The analytic empty-tree and empty-OGU projections are built by `cast_projection`
  (#1021),** not by hand, and tests run each and pin its column names and types.
- **The data plane refuses an empty DoGet filter on any table outside an allowlist
  (#1021).** `UNFILTERED_READ_TABLES` names the six `reference_*` tables that may be read
  whole; every other table on the generic path, including one added to `ALLOWED_TABLES`
  later, needs a filter. No table Flight serves today changes behavior.
- **`qiita.metadata_field_tier`'s comment says "field exception" (#1021),** the term that
  the `*_field_exception` tables, routes and docs use, through a new comment-only migration.

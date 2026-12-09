### Changed

- **The CLI exits through `sys.exit` everywhere (#TBD).** Six `raise SystemExit(1)` sites in
  `cli/_bootstrap.py` and `cli/user/pool.py` call `sys.exit(1)`; status and messages are
  unchanged.
- **`submit-bcl-convert` and `submit-pacbio-ingest` read `--preflight-blob` once (#TBD).**
  The bytes they upload are the bytes they validate: the pre-flight readers take those
  bytes and load them with `load_db_bytes`, as the server's reader does.
- **`bcl_convert_prep` loads the pool's pre-flight in memory (#TBD).** It no longer writes
  `preflight.db` into the step workspace (and so into its manifest), and the connection
  it hands to `save_bclconvert_v1_csv` now has the shipped schema patches applied and
  foreign keys on; the samplesheet is unchanged.

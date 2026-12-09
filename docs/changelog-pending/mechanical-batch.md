### Changed

- **The CLI exits through `sys.exit` everywhere (#TBD).** Six `raise SystemExit(1)` sites in
  `cli/_bootstrap.py` and `cli/user/pool.py` call `sys.exit(1)`; status and messages are
  unchanged.
- **`submit-bcl-convert` and `submit-pacbio-ingest` read `--preflight-blob` once (#TBD).**
  The bytes they upload are the bytes they validate: the pre-flight readers take those
  bytes and load them with `load_db_bytes`, as the server's reader does.

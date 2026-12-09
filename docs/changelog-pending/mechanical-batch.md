### Changed

- **The CLI exits through `sys.exit` everywhere (#TBD).** Six `raise SystemExit(1)` sites in
  `cli/_bootstrap.py` and `cli/user/pool.py` call `sys.exit(1)`; status and messages are
  unchanged.

### Changed

- **The Golay demux builds its decode table about 9× faster (#997).** Same rows in the same
  order; measured locally, the radius-3 table (9.5M rows) dropped from 11.0 s to 1.2 s and
  the default radius-1 table from 0.12 s to 0.02 s.
- **macOS CI runs five jobs instead of eight (#997).** GitHub runs at most five macOS jobs
  of this repository at once, so the other three queued. `lint-python` and `rust` now run on
  Ubuntu only (on macOS, the Rust lint and unit tests run in the second Python integration
  shard), and the macOS Rust integration tests run in one job.

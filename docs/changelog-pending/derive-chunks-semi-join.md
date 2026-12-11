### Fixed

- **`reference_derive_chunks` no longer hashes the whole source reference (#TBD).**
  DuckDB estimates a streamed Arrow relation at about one row, so it built the copy's
  SEMI JOIN hash table on the source stream instead of on the kept-feature roster.
  Copying a 1.40 Tbp source, the step wrote no output, spilled 909 GB, and ran out of
  memory at its 85.6 GiB limit in a 96 GB allocation. The job now disables DuckDB's
  `build_side_probe_side` optimizer on its connection, so the roster is hashed and the
  source streams past it.

### Fixed

- **A join against a streamed relation no longer hashes the stream (#TBD).** DuckDB
  estimates a registered Arrow stream at about one row, so its build-side optimizer
  built a join's hash table on the stream. `reference_derive_chunks` did that with the
  whole source reference: copying a 1.40 Tbp source, it wrote no output, spilled
  909 GB, and ran out of memory at its 85.6 GiB limit in a 96 GB allocation.
  `estimate_feature_table`'s genome-lengths join did the same with the reference's
  per-feature lengths. Both now run that one statement inside
  `miint.stream_on_probe_side`, which turns the optimizer off and restores it after,
  so the sized side is hashed and the stream is read past it.

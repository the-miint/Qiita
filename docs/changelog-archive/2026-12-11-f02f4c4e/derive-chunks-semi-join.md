### Fixed

- **A join against a streamed relation no longer hashes the stream (#1061).** DuckDB
  estimates a registered Arrow stream at about one row, so its build-side optimizer
  built a join's hash table on the stream. `reference_derive_chunks` did that with the
  whole source reference: copying a 1.40 Tbp source, it wrote no output, spilled
  909 GB, and ran out of memory at its 85.6 GiB limit in a 96 GB allocation.
  `estimate_feature_table`'s genome-lengths join is planned the same way, hashing the
  stream of the reference's per-feature lengths. Both now run that one statement
  inside `miint.stream_on_probe_side`, which turns the optimizer off for it, so each
  join hashes its written right input, the sized table, and reads the stream past it.

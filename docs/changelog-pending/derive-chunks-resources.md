### Fixed

- **`host-reference-derive` 1.1.0 is sized for a pangenome source (#1046).**
  `reference_derive_chunks` held DuckDB to 8 GB and ran out of memory copying a
  1.40 Tbp source's chunks; its DuckDB now takes the step's allocation. The step asks
  for 64 GB and 24 h (was 12 GB and 2 h), `build_rype_index` for 8 CPUs and 24 h (was
  4 and 2 h), and the action ceiling's walltime is 48 h (was 4 h), matching what
  `local-host-reference-add` gave the steps that loaded that source.

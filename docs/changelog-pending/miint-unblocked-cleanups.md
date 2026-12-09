### Changed

- **`download-ena-study` reads SRA runs by accession with miint's `read_ncbi_sra_sequences`
  (#TBD).** It used to call `read_sra` on an object URL the job built for each run. The
  rows are the same: one run, DRR274142, gave identical rows from both readers. A run
  that SRA cannot supply still falls back to ENA.
- **The data plane's `ducklake.rs` tests are in `ducklake_tests.rs` (#TBD).** No test
  changed.

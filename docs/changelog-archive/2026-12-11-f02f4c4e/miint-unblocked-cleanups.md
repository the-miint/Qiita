### Changed

- **`download-ena-study` reads SRA runs by accession with miint's `read_ncbi_sra_sequences`
  (#1016).** It used to call `read_sra` on an object URL the job built for each run. The
  rows are the same: one run, DRR274142, gave identical rows from both readers. A run
  that SRA cannot supply still falls back to ENA.
  The compute-readiness check has a new row, `miint-sra-reader-fn`, which fails the
  deploy when the staged miint lacks `read_ncbi_sra_sequences`.
- **The data plane's `ducklake.rs` tests are in `ducklake_tests.rs` (#1016).** No test
  changed.

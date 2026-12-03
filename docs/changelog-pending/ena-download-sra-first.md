### Changed

- **ENA import downloads each run's reads from NCBI's SRA first, and from ENA when SRA
  cannot supply it (#TBD).** `ingest_ena_reads` reads the run's public `.sra` object
  with miint's `read_sra` and falls back to ENA's FASTQs per run: no object, a kind
  `read_sra` refuses (cSRA, SRA Lite, consensus databases), damage, no reads, counts
  that disagree with the ENA Portal's, or a transient error that outlasts DuckDB's
  retries. `download-ena-study` gains an optional `download_source` (`sra,ena` by
  default; `ena` keeps the old path), and SRA is skipped when
  `MIINT_ENA_PORTAL_URL_BASE` points miint at a stand-in. Runs ENA lacks, such as
  PRJNA1222153's SRR32306058 and SRR32306112, now land. Two `read_sra` gaps are carried
  until upstream closes them: `read_sra` takes a path, not a run accession, so the job
  builds each run's object URL in NCBI's bucket, and runs read at sequential-request
  speed until duckdb-miint#510 closes; and the HTTP status of a fetch failure is read
  out of its text: duckdb-miint#511 is closed by duckdb-miint#512 (`9acdaee`), and the
  text is read until a staged build contains it (Qiita#963). Every spot of a paired run is stored from either
  source, an unpaired one with `sequence2` NULL as SRA's `split_3` gives it:
  `read_ena_sequences` skips ENA's third FASTQ, which holds those spots
  (duckdb-miint#529; its removal is Qiita#988), so the job
  downloads it, checks it against its `fastq_md5` and merges its reads in spot order
  (DRR274142: 42,008 rows from either source, where the ENA path stored 41,775 before).
  A run from ENA is now also checked against the Portal's `read_count` / `base_count`.

### Added

- **Each stored ENA-import run records where its reads came from (#TBD).** New
  `sequenced_sample.reads_source` (`sra` / `ena`) and `download_integrity_check`
  (`fastq_md5`, `portal_counts` or `sra_checksums`), shown per run in
  `GET /ena-import-batch/{idx}` and as a count per source on the download ticket's
  digest row (`stored runs: 3 from SRA, 1 from ENA`). A run from either source is checked
  by its spot and base counts against the Portal's `read_count` / `base_count`, or by
  its spot count alone where the Portal's `base_count` is 0 or missing.
- **A `probe/sra-from-compute` row in `make verify-deploy` (#TBD)**: a compute node's
  HEAD of NCBI's SRA bucket.

### Changed

- **`download-ena-study` reads SRA runs by accession with miint's `read_ncbi_sra_sequences`
  (#TBD).** It used to call `read_sra` on an object URL the job built for each run. The
  rows are the same: one run, DRR274142, gave identical rows from both readers. A run
  that SRA cannot supply still falls back to ENA.
- **Empty sequence files are read through miint's `read_fastx(allow_empty := true)`
  (#TBD).** The Python check that opened each file before the read
  (`is_empty_sequence_file`) is gone. `stage_local_fasta`, `assembly_hash`,
  `residue_split` and `lima_mask` read an empty file as no records. `ingest_reads`,
  `fastq_to_parquet` and `qiita reference load` ask miint whether a file holds a
  record before reading it, so a well with one empty mate is still an empty well. The
  long-read-assembly checkm image no longer carries qiita-common's `duckdb_miint.py`.
- **The data plane's `ducklake.rs` tests are in `ducklake_tests.rs` (#TBD).** No test
  changed.

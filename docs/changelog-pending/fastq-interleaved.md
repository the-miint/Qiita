### Added

- **fastq-to-parquet reads one FASTQ that holds both mates (#TBD).** A ticket's
  action_context can set `interleaved: true` when the forward file (`fastq_path` or
  `fastq_upload_idx`) holds R1 and R2, read ids ending in `/1` and `/2`, in any order.
  Each pair is stored as one paired read. A read whose mate is not in the file is
  dropped, and the `fastq` step prints how many to its stderr; a file with no pairs
  fails the ticket. A context that sets `interleaved: true` and names a reverse file is
  refused at submit. It reads through miint's `read_fastx(interleaved_shuffled)`, added
  by duckdb-miint#602.

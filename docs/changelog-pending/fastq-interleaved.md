### Added

- **fastq-to-parquet reads one FASTQ that holds both mates (#1140).** A ticket's
  action_context can set `interleaved: true` when the forward file (`fastq_path` or
  `fastq_upload_idx`) holds R1 and R2, read ids ending in `/1` and `/2`, in any order.
  Each pair is stored as one paired read. A read whose mate is not in the file is
  dropped, and the `fastq` step prints how many to its stderr; a file with no pairs
  fails the ticket. A context that sets `interleaved: true` and names a reverse file is
  refused at submit. It reads through miint's `read_fastx(interleaved_shuffled)`, added
  by duckdb-miint#602.
- **A compute-readiness row checks that the staged miint reads interleaved FASTQ
  (#1140).** `probe/miint-read-fastx-interleaved` fails when the staged `read_fastx` has
  no `interleaved_shuffled` parameter.

### Changed

- **fastq-to-parquet 1.3.0 refuses an undeclared context key (#1140).** A ticket whose
  action_context names a key that the schema does not declare, such as a misspelled
  `interleave`, is refused at submit (422) instead of the key being ignored.
- **`make redeploy` stages miint from the repo that `compute-orchestrator.env` names
  (#1140).** The miint stage and its `--check` now get that env's `MIINT_EXTENSION_REPO`,
  as `.env.compute-orchestrator.example` says; before, they always used the team mirror.
- **One FASTQ staging function, and a minted-count check in the read writer (#1140).**
  fastq_to_parquet and ingest_reads stage FASTQ through
  `read_staging.stage_fastq_intermediate`. `write_read_parts` takes the number of
  `sequence_idx` that its caller minted, and refuses to write when it would keep a
  different number of reads.

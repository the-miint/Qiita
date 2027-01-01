### Added

- **fastq-to-parquet reads one FASTQ that holds both mates (#1140).** A ticket's
  action_context can set `interleaved: true` when the forward file (`fastq_path` or
  `fastq_upload_idx`) holds R1 and R2, read ids ending in `/1` and `/2`, in any order.
  Each pair is stored as one paired read. A read whose mate is not in the file is
  dropped: the `fastq` step logs a WARNING with the count, and records it in its summary
  and as `unpaired_reads_dropped` in its `read_count.json`. The step's summary also
  counts the rows it stored (`read_rows`), for every input. The ticket fails (BAD_INPUT)
  for a file with no pairs, a read id that does not end in `/1` or `/2`, and a read id
  that repeats. An id without `/1` or `/2`, and one repeated while its first copy waits
  for its mate, are refused by miint, which raises them as `duckdb.Error` itself
  (duckdb-miint#604). A context that sets `interleaved: true` and names a reverse file is
  refused at submit. It reads through miint's `read_fastx(interleaved_shuffled)`, added
  by duckdb-miint#602; under SLURM, 4 GB of the step's allocation is held back from
  DuckDB for the reads waiting for their mate.
- **A compute-readiness row checks that the staged miint reads interleaved FASTQ
  (#1140).** `probe/miint-read-fastx-interleaved` fails when the staged `read_fastx` has
  no `interleaved_shuffled` parameter.

### Changed

- **fastq-to-parquet 1.3.0 refuses an undeclared context key (#1140).** A ticket whose
  action_context names a key that the schema does not declare, such as a misspelled
  `interleave`, is refused at submit (422) instead of the key being ignored. A ticket
  queued before the deploy still runs, but `qiita ticket run` validates its stored
  context against the new schema and refuses such a ticket with a 422.
- **fastq-to-parquet fails FASTQ that miint refuses as BAD_INPUT (#1140).** R1 and R2
  files whose read ids differ, a record with no `+` line or with a quality line of another
  length, a file that ends inside a record, and a truncated gzip failed the step's SLURM
  job with a non-zero exit (EXIT_NONZERO), its stderr tail as the reason; they now fail as
  BAD_INPUT with miint's message; miint raises them as `duckdb.Error` itself
  (duckdb-miint#604).
- **golay-demux-fastq fails FASTQ that miint refuses as BAD_INPUT (#1140).** Index,
  forward and reverse files that a golay-demux-fastq ticket names and that miint refuses,
  such as R1 and R2 files whose read ids differ, failed the step with a non-zero exit
  (EXIT_NONZERO); they now fail as BAD_INPUT with miint's message (duckdb-miint#604).
  golay-demux, which reads bcl-convert's output, is unchanged.
- **A refused redrive of a ticket that holds read numbering names the pool removal
  (#1140).** A ticket refused because its workflow was edited after its steps ran (the
  409 from `qiita ticket run`, or the failure reason when the runner resumes it) was told
  to submit a new ticket, whose mint then sent the user back to `qiita ticket run`. When
  the refused ticket still holds read numbering it minted, the refusal now says that a
  new ticket would stop at it and that loading the reads again means removing the pool.
- **`make redeploy` stages miint from the repo that `compute-orchestrator.env` names
  (#1140).** The miint stage and its `--check` now get that env's `MIINT_EXTENSION_REPO`,
  as `.env.compute-orchestrator.example` says; before, they always used the team mirror.
- **One FASTQ staging function, and a minted-count check in the read writer (#1140).**
  fastq_to_parquet and ingest_reads stage FASTQ through
  `read_staging.stage_fastq_intermediate`. `write_read_parts` takes the number of
  `sequence_idx` that its caller minted, and refuses to write when it would keep a
  different number of reads.

### Fixed

- **fastq-to-parquet 1.3.0 registers the reads after the steps that read them (#1140).**
  It moved the reads into the lake right after the `fastq` step, so `qc_report_raw` found
  no files, and every 1.3.0 ticket that stored reads failed there ("No files found"). The
  reads are now registered after `host_filter`. A ticket that already failed this way
  cannot be finished: `qiita ticket run` refuses it, since its completed steps no longer
  match 1.3.0's, and a new ticket for its prep_sample stops at the mint, which the failed
  ticket holds. Loading those reads again means removing the pool
  (`qiita delete-sequenced-pool --force`, which takes all its prep_samples, stored reads
  and study links) and registering it again.

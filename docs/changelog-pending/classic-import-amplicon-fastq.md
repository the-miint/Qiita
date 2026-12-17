### Added

- **A sequenced_pool can be created at an explicit idx in the legacy band (#1096).**
  `POST /sequencing-run/{sequencing_run_idx}/sequenced-pool` accepts `sequenced_pool_idx`
  below 25,000 from a system_admin (403 otherwise), so a prep carried over from legacy
  Qiita keeps its id as the pool's. An idx already in use is a 409, and so is resubmitting
  a pool's pre-flight at an idx other than the one it already sits at.
- **`golay-demux-fastq` 1.0.0: Golay demux of a run that has its multiplexed FASTQs and no
  BCL folder (#1096).** The same demux as `golay-demux` without its two bcl-convert steps:
  it reads the index, forward and optional reverse FASTQs (gzip or plain) named in its
  action_context, which are checked against `PATH_INGEST_ROOTS` like any host path.
  Submitted by `qiita submit-golay-demux` in its new FASTQ mode: `--index-reads`,
  `--forward-reads` and `--instrument-model`, plus `--reverse-reads` when the run has one,
  with `--instrument-run-id` recorded as given. The command's new `--sequenced-pool-idx`
  sends the explicit pool idx, in either mode, and is refused before anything is created
  when the caller is not a system_admin.

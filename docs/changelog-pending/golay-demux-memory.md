### Fixed

- **`golay-demux` and `golay-demux-fastq` no longer sort the whole lane to demultiplex
  it (#1120).** `golay_demux` wrote every matched read of a lane to one intermediate
  Parquet under `ORDER BY prep_sample_idx`; on DuckDB 2.0.0 that sort's memory grows
  with the read count, and work ticket 21340 (sequenced pool 6055, one HiSeq 4000 lane
  with a 30.8 GB R2) was killed at the 56 GB ceiling. The demux now streams the matched
  reads and appends each prep_sample's reads to its own intermediate file; 4 GB of the
  step's memory is held back from DuckDB for that (0.5 GB of buffered rows; sampled
  `pa.total_allocated_bytes()` peaked at 1.9-2.4 GiB in the new demux's runs of
  the first set below, one each, and `pa.default_memory_pool().max_memory()` was
  1.31 GiB in two runs at 2M pairs on macOS). The per-prep_sample write that follows
  reads only that prep_sample's file, and the step logs the reads demultiplexed and each
  prep_sample as it writes it. A step that succeeds but cannot
  remove the intermediate now fails, rather than leave it where register-files would
  register it.

  Measured on synthetic lanes (DuckDB 2.0.0, `memory_limit` 2 GB, 8 threads, 150-nt
  read pairs, 476 prep_samples, one run each): the old demux ran out of memory at 32M
  pairs on Linux and on macOS, and the new one finished (4.4 GiB peak RSS on Linux,
  5.8 GiB on macOS). At 16M pairs, new against old: 3.9 against 5.2 GiB on Linux, 5.5
  against 6.1 GiB on macOS. A second set of macOS runs (same limit and threads; the 8M
  lane had 476 prep_samples and 30% of its reads in one) measured 4.2 against 5.7 GiB
  at 2M pairs, 5.8 against 6.0 at 8M, and 6.3 against 5.7 at 16M, where the new demux
  peaked higher. The new demux's peak grows with the lane (6.6 GiB at 64M pairs on
  Linux). Nothing was measured above 64M pairs, at the live step's memory, or on the
  live lane.

### Changed

- **`build_sylph_index`'s split of a reference's chunks into buckets is the shared
  `key_split.split_by_key` (#1120),** which the golay demux also uses. The split writes
  the same files; the open-file limit is now raised once the chunk stream is open
  rather than before, and its refusal reads "the split needs N open files" (it named
  the sylph source).

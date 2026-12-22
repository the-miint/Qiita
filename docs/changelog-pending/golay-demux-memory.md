### Fixed

- **`golay-demux` and `golay-demux-fastq` no longer need memory that grows with the lane
  to demultiplex it (#TBD).** `golay_demux` wrote the whole lane's matched reads to one
  intermediate Parquet under `ORDER BY prep_sample_idx`; on DuckDB 2.0.0 that sort's
  memory grows with the read count, and work ticket 21340 (sequenced pool 6055, one
  HiSeq 4000 lane with a 30.8 GB R2) was killed at the 56 GB ceiling. The demux now
  streams the matched reads and appends each prep_sample's reads to its own
  intermediate file, buffering at most 0.5 GB of rows; 4 GB of the step's memory is
  held back from DuckDB for it during the demux. On synthetic lanes at DuckDB's 2 GB
  limit the old demux ran out of memory at 32M read pairs, and the new one finished
  32M pairs at 4.4 GiB resident on Linux. The per-prep_sample write that follows reads
  only that prep_sample's file. The step also logs the reads demultiplexed and each
  prep_sample as it writes it.

### Changed

- **`build_sylph_index`'s split of a reference's chunks into buckets is the shared
  `key_split.split_by_key` (#TBD),** which the golay demux also uses. Its behavior is
  unchanged.

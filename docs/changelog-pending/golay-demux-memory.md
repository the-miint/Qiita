### Fixed

- **`golay-demux` and `golay-demux-fastq` no longer sort the whole lane to demultiplex
  it (#1120).** `golay_demux` wrote every matched read of a lane to one intermediate
  Parquet under `ORDER BY prep_sample_idx`; on DuckDB 2.0.0 that sort's memory grows
  with the read count, and work ticket 21340 (sequenced pool 6055, one HiSeq 4000 lane
  with a 30.8 GB R2) was killed at the 56 GB ceiling. The demux now streams the matched
  reads and appends each prep_sample's reads to its own intermediate file; 4 GB of the
  step's memory is held back from DuckDB for that (0.5 GB of buffered rows, and a
  pyarrow pool that peaked at 1.9-2.4 GiB in the measurements below). On synthetic lanes
  at DuckDB's 2 GB limit on Linux the old demux peaked at 5.2 GiB resident at 16M read
  pairs and ran out of memory at 32M; the new one peaked at 3.9, 4.4 and 6.6 GiB at
  16M, 32M and 64M pairs, so its peak still grows with the lane, more slowly. The
  per-prep_sample write that follows reads only that prep_sample's file. The step also
  logs the reads demultiplexed and each prep_sample as it writes it.

### Changed

- **`build_sylph_index`'s split of a reference's chunks into buckets is the shared
  `key_split.split_by_key` (#1120),** which the golay demux also uses. The split writes the same
  files; the open-file limit is now raised once the chunk stream is open rather than
  before, and its refusal reads "the split needs N open files" (it named the sylph
  source).

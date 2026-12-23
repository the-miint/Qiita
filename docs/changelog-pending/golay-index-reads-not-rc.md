### Added

- **The golay demux can match index reads that are the Golay codeword itself (#1123).**
  `qiita submit-golay-demux --index-reads-not-rc` sets the ticket's new
  `index_reads_are_rc` to false, for `golay-demux` and `golay-demux-fastq` alike, and the
  `golay_demux` job then matches each index read as read instead of reverse-complementing
  it first. Some legacy Qiita runs read the index in that orientation, and the
  pre-flight's `barcodes_are_rc` cannot express it, because the barcode the demux matches
  has to be a codeword. A ticket without the field runs as before. The CLI's answer now
  carries `index_reads_are_rc`.

### Changed

- **A golay demux whose index reads match the roster in the other orientation fails
  (#1123).** `golay-demux` and `golay-demux-fastq` count, on up to 1,000,000 index
  reads, exact matches to the roster's barcodes in the orientation the ticket uses and
  in the other one, and fail the ticket (bad input) when the other one has more and at
  least 100, saying whether to resubmit with or without `--index-reads-not-rc`. Before,
  such a ticket completed with a few reads assigned to the wrong prep_samples (5,208 of
  the first 200,000 reads of one legacy AGP run, at the default `golay_error_threshold`
  of 3.5) or ended `no_data`.

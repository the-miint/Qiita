### Added

- **`golay-demux-fastq` can match index reads that are the Golay codeword itself (#TBD).**
  `qiita submit-golay-demux --index-reads-not-rc` (FASTQ mode) sets the ticket's new
  `index_reads_are_rc` to false, and the `golay_demux` job then matches each index read as
  read instead of reverse-complementing it first. Some legacy Qiita runs read the index in
  that orientation, and the pre-flight's `barcodes_are_rc` cannot express it, because the
  barcode the demux matches has to be a codeword. A ticket without the field runs as
  before. The CLI's answer now carries `index_reads_are_rc`.

### Changed

- **A golay demux whose index reads match the roster in the other orientation fails
  (#TBD).** `golay-demux` and `golay-demux-fastq` count, on up to 1,000,000 index
  reads, exact matches to the roster's barcodes in the orientation the ticket uses and
  in the other one, and fail the ticket when the other one matches more, naming the
  `index_reads_are_rc` value to resubmit with. Before, such a ticket completed with a
  few reads assigned to the wrong prep_samples (5,208 of 200,000 on one legacy AGP
  run) or ended `no_data`.

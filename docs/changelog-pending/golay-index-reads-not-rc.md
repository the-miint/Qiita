### Added

- **`golay-demux-fastq` can match index reads that are the Golay codeword itself (#TBD).**
  `qiita submit-golay-demux --index-reads-not-rc` (FASTQ mode) sets the ticket's new
  `index_reads_are_rc` to false, and the `golay_demux` job then matches each index read as
  read instead of reverse-complementing it first. Some legacy Qiita runs read the index in
  that orientation, and the pre-flight's `barcodes_are_rc` cannot express it, because the
  barcode the demux matches has to be a codeword. A ticket without the field runs as
  before. The CLI's answer now carries `index_reads_are_rc`.

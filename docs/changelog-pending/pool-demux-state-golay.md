### Fixed

- **A pool demultiplexed by golay-demux reports its demux state (#TBD).** `GET
  .../sequenced-pool/{P}/completion` and `qiita pool-completion` counted only bcl-convert
  tickets, so an amplicon pool read `demux_state: not_submitted`, and `fully_processed`
  stayed false, however far its demux had got. Its golay-demux tickets now count as its
  demux.

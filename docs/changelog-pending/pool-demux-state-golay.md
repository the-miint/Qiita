### Fixed

- **A pool demultiplexed by golay-demux reports its demux state (#1070).** `GET
  .../sequenced-pool/{P}/completion` and `qiita pool-completion` counted only bcl-convert
  tickets, so an amplicon pool read `demux_state: not_submitted` whatever its golay-demux
  ticket's state. Its golay-demux tickets now count as its demux.

### Added

- **`qiita submit-bcl-convert --sequenced-pool-idx` creates the pool at a legacy prep's
  id (#1129).** `submit-golay-demux` already has this flag. A system_admin carrying a prep
  over from legacy Qiita puts its pool at the prep's id, in the band below 25,000. The CLI
  checks the role with whoami before it creates the run, so a refused submission creates
  nothing; an id outside the band is a usage error before any call. Without the flag the
  pool's id is minted, as before.

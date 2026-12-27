### Added

- **`qiita submit-bcl-convert --sequenced-pool-idx` creates the pool at a legacy prep's
  id (#TBD).** The flag `submit-golay-demux` already had: a system_admin carrying a prep
  over from legacy Qiita puts its pool at the prep's id, in the band below 25,000. The CLI
  checks the role with whoami before its first call that writes, so a refused submission
  creates nothing; an id outside the band is a usage error before any call. Without the
  flag the pool's id is minted, as before.

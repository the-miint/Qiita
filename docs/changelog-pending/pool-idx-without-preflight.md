### Changed

- **A system_admin can create a pool with no pre-flight at a legacy prep's id (#TBD).**
  `POST /sequencing-run/{R}/sequenced-pool` took `sequenced_pool_idx` only together with
  a pre-flight (422 otherwise), so an already-demultiplexed legacy Qiita prep, which has
  none, could not keep its prep id. Without a pre-flight the idx is now the key a resent
  body is matched on: the same run, no pre-flight and matching `extra_metadata` reuse the
  pool (200); a pool at that idx on another run, or with a pre-flight, or with different
  `extra_metadata`, is a 409. `qiita sequenced-pool create` gains `--sequenced-pool-idx`.

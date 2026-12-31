### Changed

- **A system_admin can create a pool with no pre-flight at a legacy prep's id (#1130).**
  `POST /sequencing-run/{R}/sequenced-pool` took `sequenced_pool_idx` only together with
  a pre-flight (422 otherwise), so an already-demultiplexed legacy Qiita prep, which has
  none, could not keep its prep id. Without a pre-flight the idx is now the key a resent
  body is matched on: a pool at that idx on the same run with no pre-flight is reused
  (200), unless the body's `extra_metadata` differs from the stored one (a body without
  `extra_metadata` is not compared). A pool at that idx on another run, with a
  pre-flight, or with different `extra_metadata` is a 409. `qiita sequenced-pool create`
  gains `--sequenced-pool-idx`.
- **A create whose colliding pool is deleted before it is read back answers 503, not
  500 (#1130).** When the row that a `POST /sequencing-run/{R}/sequenced-pool` collided with
  is deleted before it is read back, with or without a pre-flight, the route answers 503
  with `Retry-After` (the slot is free again; resend the same body) instead of an
  unmapped 500. `POST /sequencing-run` answers the same way when the run that its
  create collided with is deleted before it is read back.

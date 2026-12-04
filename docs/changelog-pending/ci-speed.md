### Changed

- **CI runs its test jobs side by side, and the integration tests in shards (#994).** No
  test job waits on a lint job or on another test job. The integration tests run as two
  Python shards (`QIITA_INTEGRATION_SHARD=<i>/<n>`) and two Rust shards (the registration
  tests, and the rest), each with its own Postgres, through the new
  `make test-integration-python` and `make test-integration-rust`; `make test-integration`
  still runs both. CI's control-plane DB job runs only the `db`-marked tests
  (`CP_WITH_DB_ARGS="-m db"`), since `test-python` runs the rest. The orchestrator's unit
  tests run under pytest-xdist. Two Rust integration tests do less work: the
  parallel-insert order probe inserts 1M rows instead of 4M, and the replace-beside-new-runs
  test runs one locked and two unlocked rounds instead of three and five.

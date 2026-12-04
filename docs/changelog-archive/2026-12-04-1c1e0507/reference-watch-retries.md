### Fixed

- **`qiita reference load` and `qiita submit-reads` keep watching through a
  control-plane restart.** A dropped connection, a 5xx, a 408 or a 429 while
  polling the ticket is retried until the watch's timeout, with one stderr line
  per retry, as `qiita submit-ena-import` now does too; any other 4xx still ends
  the watch. Their
  `--poll-interval[-seconds]` and `--timeout[-seconds]` flags now refuse `nan`,
  infinite and negative values (and a zero interval), where a `nan` timeout
  used to make the watch run forever (#996).

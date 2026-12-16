### Fixed

- **A native job no longer fails when another job holds a lock on the staged miint
  extension as it loads (#TBD).** Jobs on different nodes load miint from one extension
  directory on the shared filesystem, and DuckDB fails a load at once when the filesystem
  reports a lock on the extension's `.info` file ("Could not set lock on file …
  Conflicting lock is held in PID 0"). The job ended `unknown_permanent` and its ticket
  was not retried. The load now waits the conflict out, for up to 15.5 s, and a lock
  that is still held after that fails the job with DuckDB's error as before.

### Fixed

- **A native job no longer fails when another job holds a lock on a staged extension
  (miint or httpfs) as it loads (#1091).** Jobs on different nodes load miint and httpfs
  from one extension directory on the shared filesystem, and DuckDB fails a load at once
  when the filesystem reports a lock on the extension's `.info` file ("Could not set lock
  on file … Conflicting lock is held in PID 0"). The job ended `unknown_permanent` and its
  ticket was not retried. The load now retries after a few short waits. A lock that is
  still held after the last wait fails the job with DuckDB's error, as before.

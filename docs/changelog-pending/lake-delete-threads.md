### Changed

- **A registration's replace-by-key delete runs at the data plane's DuckDB threads instead of one.** It writes no rows, so one thread (which a lake INSERT needs to keep row order) bought nothing, and the delete runs while the lake-wide lock is held. 200,000 keys spread over a 50M-row table now delete in about 120 ms instead of 420 ms.

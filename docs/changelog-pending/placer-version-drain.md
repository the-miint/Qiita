### Fixed

- **`contig_place` and `njoin_place` no longer fail before placing anything (#991).** Each
  step read the linked krepp version with `fetchone()` and then registered the run's
  contig stream on the same DuckDB connection. DuckDB 2.0.0 refuses a register while a
  result is part-read, and `fetchone()` leaves even a one-row result part-read, so every
  placement ticket failed in `contig_place` with `ResourceInUseException` ("connection
  has an unfinished result from execute()"). The version is now read with `fetchall()`.
  The job tests' stand-in for the contig stream now registers on the connection as the
  real one does, so they fail the same way when a result is left part-read.

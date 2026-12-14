### Changed

- **A DoGet filtered by a long list of identifiers reads faster.** The data plane turns a ticket's value list into a range when it has no gaps and an unnested array otherwise, instead of a literal `IN` list. A 30,000-feature roster spread over a reference now streams `reference_sequence_chunks` end to end in about 0.8 s instead of 1.1 s, and the matching taxonomy in 0.37 s instead of 0.67 s.
- **A registration's replace-by-key delete runs at the data plane's DuckDB threads instead of one.** It writes no rows, so one thread (which a lake INSERT needs to keep row order) bought nothing, and the delete runs while the lake-wide lock is held. 200,000 keys spread over a 50M-row table now delete in about 120 ms instead of 420 ms.

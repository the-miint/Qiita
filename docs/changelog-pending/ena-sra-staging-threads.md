### Fixed

- **An ENA import reads a large run from SRA in minutes, not hours (#1065).** The
  `download-ena-study` step now reads each run from NCBI's SRA with 4 DuckDB threads
  instead of 2. At 2, miint's SRA reader fetched the same blocks of a large WGS run over
  and over ([duckdb-miint#567](https://github.com/the-miint/duckdb-miint/issues/567)), and
  two pools of ~2-4 GB runs hit the 24 h walltime having started only 19 of 71 and 31 of
  59 runs.
  Reading from ENA and sorting still use 2 threads per run; each run's memory share is
  smaller by the extra threads' headroom (11 GB instead of 12 at the default 4 runs at
  once). This is interim until a miint with the upstream fix is staged; the follow-up is
  [#1064](https://github.com/the-miint/Qiita/issues/1064).

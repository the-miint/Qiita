### Fixed

- **`build-sylph-index` sorts its source one bucket of genomes at a time (#1074).** The step
  sorted every chunk of the reference by `genome_idx` in one `ORDER BY`, which ran out of
  memory on web-of-life 3-rc4 in 64 GB and 128 GB allocations. It now splits the chunks
  into up to 1024 files of consecutive genomes, sorts each file on its own, and builds
  from them, with 256-row row groups. On a local 3000-genome, 6.73 Gbp reference at a 2 GB
  DuckDB memory limit, the old sort ran out of memory and the new one finished. A build
  on web-of-life 3-rc4 has not been run with it. The database is unchanged: the step's
  test builds it byte-identical to one built from whole contigs, from a bucket per genome
  and from two buckets, so `build-sylph-index` stays at 1.0.0.

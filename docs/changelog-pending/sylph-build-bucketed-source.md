### Fixed

- **`build-sylph-index` no longer runs out of memory sorting a large reference's chunks
  (#TBD).** The step sorted every chunk of the reference by `genome_idx` in one `ORDER BY`,
  which ran out of memory on web-of-life 3-rc4 at 64 GB and at 128 GB. It now splits the
  chunks into up to 1024 buckets of consecutive genomes, sorts each bucket on its own, and
  builds from the bucket files, written with 256-row row groups. The database it writes is
  the same: the step's test builds it byte-identical to one built from whole contigs, from
  one bucket per genome and from two buckets. `build-sylph-index` stays at 1.0.0.

### Added

- **A reference can be derived from another holding only some of its genomes (#1074).**
  `POST /reference/{idx}/derive-genome-subset` (`qiita reference derive-genome-subset
  --genome-list FILE`) creates a reference from an active one (not a host reference) that
  keeps the named genomes, each as `(genome_source, id)` and each held whole by the source
  (every feature linked to it a member), and the new
  `reference-genome-subset-derive` 1.0.0 workflow fills it in from the source, with no FASTA
  read: the source's members linked to a kept genome, with their taxonomy when the source has one. It builds no
  index. This is how a species-level sylph database is built: web-of-life 3-rc4's 95% ANI
  set (95,255 representatives) derived from the whole release, which the WoL3 README
  recommends for profiling. `GET /reference/{idx}/derivation` answers a genome subset's
  `kept_genome_count`. A new migration adds the `genome_subset` method and the
  `qiita.reference_derivation_to_genome` snapshot.
- **`build-sylph-index` builds a genome-subset derived reference from its own genomes only
  (#1074).** The control plane stages the subset's genomes beside the exclusion set, and the
  step keeps only their pairs of the genome map: a feature a kept genome shares with a
  dropped one is a member of the derived reference, and without this its pair with the
  dropped genome would put that genome in the database. Any other reference builds as before.

### Fixed

- **`build-sylph-index` sorts its source one bucket of genomes at a time (#1074).** The step
  sorted every chunk of the reference by `genome_idx` in one `ORDER BY`, which ran out of
  memory on web-of-life 3-rc4 in 64 GB and 128 GB allocations. It now splits the chunks
  into up to 1024 files of consecutive genomes, sorts each file on its own, and builds
  from them, with 256-row row groups; duckdb-miint#581 asks for `sylph_index_create` to read its
  source once, grouped by genome, which would remove the split. On a local 3000-genome, 6.73 Gbp reference at a 2 GB
  DuckDB memory limit, the old sort ran out of memory and the new one finished. A build
  on web-of-life 3-rc4 has not been run with it. The database is unchanged: the step's
  test builds it byte-identical to one built from whole contigs, from a bucket per genome
  and from two buckets, so `build-sylph-index` stays at 1.0.0.

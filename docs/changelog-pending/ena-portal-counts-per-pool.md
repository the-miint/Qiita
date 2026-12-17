### Fixed

- **An ENA download reads the Portal's run counts for all of a ticket's runs together,
  not in one search per run (#1087).** `ingest_ena_reads` asked the ENA Portal for each
  run's `read_count` and `base_count` in a search of its own, and any one search timing
  out failed its run, which retried the whole ticket: a 65-run PRJNA1050903 download
  failed four attempts in a row on one run's Portal timeout. Each attempt now reads the
  counts for every run of the ticket still to fetch in one miint `read_ena` call before
  it fetches any run (none when an earlier attempt stored them all), which miint searches in batches
  ([insdc_ena](https://the-miint.github.io/duckdb-miint/insdc_ena/)). Each run is still
  checked against its own counts, and a run the Portal has no record of is still
  refused by every source. If that read fails, every run still to fetch in the attempt
  fails with it (retriable when ENA was unavailable), where before only the run it was
  for did; runs stored by an earlier attempt still land on the last one.

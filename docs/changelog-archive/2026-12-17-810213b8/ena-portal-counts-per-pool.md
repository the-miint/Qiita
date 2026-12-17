### Fixed

- **An ENA download reads the Portal's run counts in one read for a ticket's runs still
  to fetch, not in one search per run (#1087).** `ingest_ena_reads` asked the ENA Portal
  for each run's `read_count` and `base_count` in a search of its own, and any one
  search timing out failed its run, which retried the whole ticket: a 65-run
  PRJNA1050903 download failed four attempts in a row on one run's Portal timeout. Each
  attempt now reads the counts for the ticket's runs still to fetch in one miint
  `read_ena` call, which miint searches in batches
  ([insdc_ena](https://the-miint.github.io/duckdb-miint/insdc_ena/)), before it fetches
  any run; a retry of a ticket whose runs were all stored by an earlier attempt does not
  search the Portal. Each run is still checked against its own counts, and a run that
  the Portal has no record of is still refused by every source, as is now a run for
  which it answers with rows whose counts disagree (before, the first row was taken). A
  batched answer holding a row whose run was not searched for is retried, as ENA's
  incomplete answer is. If the read fails, every run still to fetch in the attempt fails
  with it (retriable when ENA was unavailable), where before only the run that it
  searched for did.

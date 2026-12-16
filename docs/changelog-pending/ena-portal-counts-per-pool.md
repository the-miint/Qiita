### Fixed

- **An ENA download reads the Portal's run counts for all of a ticket's runs together,
  not in one search per run (#N).** `ingest_ena_reads` asked the ENA Portal for each
  run's `read_count` and `base_count` in a search of its own, and any one search timing
  out failed its run, which retried the whole ticket: a 65-run PRJNA1050903 download
  failed four attempts in a row on one run's Portal timeout. Each attempt now reads the
  counts for every run of the ticket in one `read_ena` call before it fetches any run,
  which miint searches in batches (2 searches for 65 runs). Each run is still checked
  against its own counts, and a run the Portal has no record of is still refused by
  both sources. If the read fails, each run still to fetch fails as before (retriable
  when ENA was unavailable).

### Fixed

- **An ENA download reads the Portal's run counts once per pool, not once per run
  (#N).** `ingest_ena_reads` asked the ENA Portal for each run's `read_count` and
  `base_count` in a request of its own, and any one of those requests timing out failed
  its run, which retried the whole ticket. A 65-run PRJNA1050903 download failed four
  attempts in a row on one run's Portal timeout. The step now reads the counts for the
  ticket's study (`ena_study_accession`) in one request before it fetches any run. Each
  run is still checked against its own counts, and a run missing from the answer is
  refused by both sources, as one the Portal has no record of was before. If the request
  fails, each run still to fetch fails as before (retriable when ENA was unavailable),
  and the `download-ena-study` 1.0.0 step now takes `ena_study_accession` from the
  ticket's context.

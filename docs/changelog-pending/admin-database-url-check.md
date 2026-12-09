### Changed

- **Nine `qiita-admin` subcommands check DATABASE_URL through one decorator, and every
  direct-DB opener reports a connect failure through one wrapper (#1015).** `actions sync`,
  `ticket force-fail`, `set-system-role` and the host-taxon, mask-adapter-hash,
  assembly-genome, syndna-read-count, assembly-gene-call and assembly-placement backfills
  print the same `error: DATABASE_URL not set` and exit 2 as before. A connect failure reports the same `could not connect to DATABASE_URL: …`
  message as before.
- **The getting-started runbook's `qiita biosample create` example names the study by
  `--study-export-id` (#1015),** like the other biosample examples there.

### Added

- **A prep_sample's masked reads can be profiled with sylph (#1067).** The `sylph-profile`
  workflow (users and admins, like `long-read-assembly`) profiles one prep_sample's
  QC'd, host-filtered reads under a completed mask (`sylph_mask_idx`) against the current
  sylph database of a reference (`sylph_reference_idx`; the database its newest
  `build-sylph-index` ticket made), with
  miint's `sylph_profile` at its documented default settings except `estimate_unknown`,
  which is on: `sequence_abundance` is each genome's share of all the reads, so 100 minus
  its sum is the share sylph could not explain. It writes one row per genome
  sylph reports to the new lake table `sylph_profile`, keyed by the run's `processing_idx`,
  the prep_sample and the `genome_idx`. The run's processing identity names the mask, the
  reference, the database and the settings, so profiling against a rebuilt database is a new
  run. The new `qiita.sylph_sample` gate records each prep_sample as `pending`, `completed`,
  or `no_data` when the mask passed no read or sylph reported no genome. A database built
  below c=200 or at a k other than 31 is refused before dispatch, because `sylph_profile`
  sketches reads at k=31, c=200 and such a database ends the process (duckdb-miint#566).
  A reference that has been profiled against cannot be deleted. Abundances are stored in percent
  and ANI as a fraction, as miint returns them; its docs say the reverse (duckdb-miint#565).
  Nothing serves the table yet. The compute-readiness check has a new row,
  `miint-sylph-profile-fn`, which fails the deploy when the staged miint lacks
  `sylph_profile`.

### Changed

- **Fixes to the sylph database build, before it is first deployed (#1067).**
  `build-sylph-index` streams the reference's genome map from the data plane and checks it
  against the pair count and checksum Postgres holds, instead of reading a map the control
  plane staged; the exclusion set stays staged. The database is written under a `.partial`
  name and renamed once whole, so a killed build leaves nothing at the database's path. Each
  database records the ticket that built it, and a profile reads the one the newest build
  ticket made, so a redriven older build that registers later does not become the one read.
  `qiita-admin sylph-index remove` (`DELETE /reference/{idx}/sylph-database/{reference_index_idx}`)
  deletes a database that is not current, and its file, and is refused while an unfinished
  ticket reads it, or with a 503 when no orchestrator is configured. `POST /reference/{idx}/genome-map/doget`
  also accepts `ticket:doget`, which the build job streams with. A genome-level exclusion
  also leaves out a contig the genome shares with another genome; `reference-data.md` and the
  staging docstring say so.

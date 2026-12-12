### Added

- **A prep_sample's masked reads can be profiled with sylph (#TBD).** The `sylph-profile`
  workflow (users and admins, like `long-read-assembly`) profiles one prep_sample's
  QC'd, host-filtered reads under a completed mask (`sylph_mask_idx`) against the newest
  sylph database of a reference (`sylph_reference_idx`, built by `build-sylph-index`), with
  miint's `sylph_profile` at its documented default settings. It writes one row per genome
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

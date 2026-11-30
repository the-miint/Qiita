### Added

- **A feature table of stored values over REST.** `POST /feature-table` takes a method
  whose values the lake stores per (processed sample, feature) (the methods in
  `SOURCES`), its parameters, and a study or a list of biosamples, named by any
  identifier kind the study and biosample lookups take (an export id by default). It
  draws on the method's active runs over that cohort whose settings match; runs that
  disagree on what makes features comparable are refused with the settings found. It
  answers one Arrow IPC stream: a row per value, sparse COO `(sample, feature, value)`
  carrying the feature's `sequence`, `length` and `md5`, with the table's columns (each
  processed sample under its QM, with the runs' shared settings) and the row count in the
  schema's metadata. Every refusal comes before the first byte, and a reader checks its
  rows against the stated count. This serves the table from the control plane until the
  data plane serves it under signed, paged tickets. Features are named through
  `exported_feature` the same way a genome is (a feature Qiita observed itself, such as
  a de-novo ASV, gets a minted `QF`), and the relabel is the one `feature-table build`
  uses. Access is all-or-nothing over the cohort, checked before the data plane is read.
  `qiita feature-table select --method M [--parameter KEY=VALUE]
  (--study V | --biosample V …) [--key K]` writes it as a bundle (Parquet or BIOM,
  through duckdb-miint) with the map needed to read it.
- **Exclusion-aware amplicon read surfaces on the data plane.** The counts are served
  through a new `amplicon_membership_visible` view (`amplicon_membership` anti-joined
  with the resolved blocklist on `feature_idx`), and the ASV sequences resolve the
  cohort through that same view — so a blocked ASV reaches neither a feature table nor
  a published sequence, mirroring `alignment_visible` / `reference_taxonomy_visible`.
  The raw `amplicon_membership` stays off the Flight allowlist.

### Fixed

- **A request body holding NaN or Infinity is refused with a 422, not a 500.** The 422
  handler drops an echoed `input` that strict JSON cannot carry, as it already dropped an
  oversized one.

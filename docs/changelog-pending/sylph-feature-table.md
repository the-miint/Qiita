### Added

- **Sylph profiles can be read as a feature table (#1097).** `POST /feature-table` and
  `qiita feature-table select` take the method `sylph-profile`. A request names which of
  sylph's two values it wants with the new `value` field (`--value` on the CLI):
  `taxonomic_abundance` or `sequence_abundance`, both in percent, which the bundle's
  manifest records as its new `value_unit` (`count` for amplicon). A method that stores
  one value, such as `amplicon` with its `count`, needs none. The table's rows are reference genomes, named
  by their exported-feature handle (the genome's accession where it has one, else a
  `QF`), and carry no sequence, so the bundle has no `<stem>.sequences.parquet`. With
  `taxonomy`, a genome's lineage is its member features' in the named reference, as in
  `feature-table build`. Runs merge into one table only when they profiled against the
  same reference. A request names that reference by its public `{"name", "version"}` in
  the method's one parameter, `sylph_reference` (`--parameter
  sylph_reference='{"name": …, "version": …}'` on the CLI), as amplicon's
  `sortmerna_reference`; the answer and the bundle's manifest name it the same way. Runs
  against different references are refused (409, naming each) until the request names
  one; a name and version that no reference carries is `404`.
- **`sylph-profile` 1.1.0 mints a public identifier for each profiled prep_sample
  (#1097).** After the gate closes, the new `mint-sylph-identifiers` step gives the
  processed sample its QM, which is what makes the profile servable by
  `/feature-table`. The action sync disables 1.0.0 when 1.1.0 syncs.

### Changed

- **`/processing` reads every kind of run's per-sample gate (#1097).** The run list's
  tallies and `GET /processing/{processing_idx}/prep-sample` count and list a sylph or
  amplicon run's prep_samples from `qiita.sylph_sample` / `qiita.amplicon_sample`, where
  they read only `qiita.assembly_sample` before. Each roster entry gains `gate_state`,
  the prep_sample's state in its run's gate; `assembly_state` is now null for a run that
  is not an assembly. `GET /assembly/{processing_idx}/prep-sample` still lists only an
  assembly run's prep_samples, and its entries gain `gate_state` too. A workflow that
  declares more than one per-sample gate action is now refused when it is loaded.
- **`feature-table select` refuses an answer for a method other than the one it asked
  for (#1097),** and one whose sequence columns do not match the method, writing nothing.

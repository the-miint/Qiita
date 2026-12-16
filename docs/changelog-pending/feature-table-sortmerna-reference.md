### Fixed

- **`POST /feature-table` no longer merges amplicon runs filtered against different
  SortMeRNA references into one table (#1039).** A SortMeRNA reference is a positive filter
  for one target gene, so such runs may hold different genes; they are refused (`409`),
  naming each reference by its name and version.

### Added

- **`POST /feature-table` takes and reports the SortMeRNA reference (#1039).** The
  `sortmerna_reference` parameter names a reference as `{"name", "version"}` and draws only
  on runs filtered against it (`404` for one no reference carries); the answer's
  `parameters` reports the runs' reference the same way, or `null` where they record none.
  `qiita feature-table select` passes it through
  (`--parameter 'sortmerna_reference={"name": …, "version": …}'`) and records it in the
  manifest.

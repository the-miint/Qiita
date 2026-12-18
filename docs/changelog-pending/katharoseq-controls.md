### Added

- **Presubmit creates KatharoSeq positive controls, as it does extraction blanks (#1105).**
  A preflight input sample of type `katharoseq_cells_positive_control` no longer fails
  presubmit for want of a template: one that no identifier resolves gets a new biosample
  with `qiita_sample_type` `control_katharoseq`, checklist ERC000011 and `taxon_id`
  256318, linked to its plate's studies, and one that names an existing biosample is
  linked to them. Its cell count and rack id stay in the preflight, which is kept with
  the pool.
  `submit-host-filter-pool --dry-run` now counts such pools' "control(s)" where it said
  "blank(s)".

### Changed

- **`amplicon_load` and `assembly_load` check every input path through `require_inputs`
  (#TBD).** Each job had its own hand-written list; `assembly_load`'s left out
  `checkm_dir` and `refined_bins_dir`, so a missing one was stored without error as no
  `bin_quality` rows and no DAS provenance. Both now refuse a missing path before any
  work, with the same `"<field> not found: <path>"` message.

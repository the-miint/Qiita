### Fixed

- **`host-reference-derive` accepts a source whose taxonomy repeats identical rows
  (#1027).** A reference loaded before each feature got one taxonomy row can hold a
  feature's lineage once per FASTA header that collapsed onto it, which the
  `reference_derive` step refused. It now keeps identical rows once, with a warning in
  its step log, and still refuses a feature with two different lineages.

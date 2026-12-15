### Fixed

- **A block with thousands of members no longer crashes the data plane (#1081).** A
  block's read and delete selector carried one `OR` term per member, and an `OR` of
  3000 terms overflowed the stack inside DuckDB on the data plane's query thread,
  aborting the process. The planner caps a block by reads, not by members, so a pool of
  small samples could reach that size. The selector now matches members through a
  `VALUES` list, which holds 20000 members on the same stack and keeps file pruning
  unchanged. It covers the `read_block` and `read_masked_block` DoGet selectors and the
  `delete_read_mask_block` and `delete_alignment_block` actions.

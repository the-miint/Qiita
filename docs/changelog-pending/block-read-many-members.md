### Fixed

- **A block with thousands of members no longer crashes the data plane (#1081).** A
  block's read and delete selector carried one `OR` term per member. An `OR` of a few
  thousand terms overflowed a thread's stack inside DuckDB and aborted the data plane
  process (from 2000 members in measurements on macOS; on Linux it did not overflow at
  5000 but took minutes). The planner caps a block by reads, not by members, so a pool of
  small samples could reach that size; the largest block on the live deploy had 9
  members on 2026-12-15. The selector now matches members through a `VALUES` list, which
  held 100000 members in measurements and keeps file pruning unchanged. It covers the
  `read_block` and `read_masked_block` DoGet selectors and the `delete_read_mask_block`
  and `delete_alignment_block` actions.

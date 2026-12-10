### Fixed

- **A reference that a processing run or read mask names in its settings can no longer
  be deleted (#1039).** `DELETE /reference/{reference_idx}` answers `409`, with or without
  `force`, when a run's settings (`sortmerna_reference_idx`) or a mask's
  (`host_rype_reference_idx`, `host_minimap2_reference_idx`,
  `resolved_syndna.reference_idx`) name it. Before, the delete went through, leaving the
  run naming nothing and a re-run of its settings refused. A run or mask being minted
  holds the references it names, so a delete waits for it and then refuses, and a mint
  naming a reference already deleted fails as bad input.

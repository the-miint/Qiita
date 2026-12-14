### Fixed

- **A reference that an active processing run or read mask names in its settings can no
  longer be deleted (#1039).** `DELETE /reference/{reference_idx}` answers `409`, with or
  without `force`, when an active run's settings (`sortmerna_reference_idx`) or an active
  mask's (`host_rype_reference_idx`, `host_minimap2_reference_idx`) name it. Deprecating
  the run or mask lifts the block, except for a deprecated run with an unfinished ticket
  and for a mask's `resolved_syndna.reference_idx`, which blocks whatever the mask's
  status because the SynDNA export still reads it; the `409` counts those masks apart.
  A stored value counts when it reads as a number equal to the reference_idx (`"17"`,
  `" 17"`, `"0x11"`, `17.0`); the check needs Postgres 16 or later.
  Returning a run or mask to active is refused (`409`) if a reference it names is gone,
  and so is a settings edit (`PATCH /admin/definition-settings/{kind}/{idx}`, reason
  `reference_missing`) of a run, mask or alignment that adds one; an edit naming a
  reference by anything but a reference_idx is refused `422`. Before, the delete went through,
  leaving the run naming nothing. A run or mask being minted holds the references it
  names, so a delete waits for it and then refuses, and a mint naming a reference
  already deleted fails as bad input; `POST /mask-definition` answers `409` for one and
  `400` for a reference named by anything but a reference_idx.

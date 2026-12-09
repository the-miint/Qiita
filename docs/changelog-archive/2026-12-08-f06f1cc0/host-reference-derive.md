### Added

- **Contigs of a host reference can be flagged as not-host (#985).** `qiita-admin reference
  host-contig-flag add|remove` (POST `/reference/{idx}/host-contig-flag` and `.../unflag`,
  system_admin, `reference:exclusion:write`) flags contigs of an active host reference by
  accession or `feature_idx`, with a reason; all-or-nothing, soft-unflagged, audited.
  `qiita reference host-contig-flag list` reads them. A flag changes no index or mask by
  itself.
- **A host reference can be derived from another, minus its flagged contigs (#985).**
  `qiita reference derive-host --source-reference-idx S --name … --version …` creates the
  reference (POST `/reference/{idx}/derive`), snapshots the flags it excludes, and runs
  the new `host-reference-derive` workflow, which builds its rype (and minimap2) indexes
  from the source's own lake data: no FASTA is read and nothing is re-hashed. By default it
  rebuilds each index type the source has, with the source's parameters. `qiita reference
  derivation` (GET `/reference/{idx}/derivation`) shows what a reference was derived from
  and what it excludes.
- **A host-filter profile can be repointed through the API (#985).** `qiita-admin
  host-filter-profile repoint` (PATCH `/host-filter-profile/{idx}`, system_admin,
  `mask_definition:lifecycle`) moves a profile to other rype/minimap2 builds, refusing one
  that is not an active host reference with that stage's index built, and records who
  changed it and why. `qiita host-filter-profile list|history` (GET `/host-filter-profile`
  and `.../{idx}/change`) read the profiles and their history. Later submissions mint new
  masks; masks already minted are unchanged.
- **A mask can be given its successor on a repointed profile's builds (#985).**
  `qiita-admin host-filter-profile mask-successor` (POST
  `/mask-definition/{idx}/successor`, system_admin, `mask_definition:lifecycle`) mints,
  without a submission, the mask that a submission through the profile would now mint
  for an existing mask's config, so a later submission lands on it. A mask minted with
  explicit host references takes explicit ones instead, each its own build or one
  derived from it. Each build must be able to
  filter, as for a repoint. It refuses a mask whose builds the profile was never
  repointed away from or another profile also names, and one whose params the
  submission's builder no longer reproduces.
- **Runbook for rebuilding a host index without contaminated contigs (#985):**
  [`docs/runbooks/host-index-rebuild.md`](../../runbooks/host-index-rebuild.md), from
  flagging to the successor masks and their `similar` output equivalences, written for the Epstein–Barr virus contigs (`chrEBV`,
  `HG02738#2#JBJXQK010000057.1`) in `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0.

### Changed

- **A reference is not deletable while something built on it names it (#985).**
  `DELETE /reference/{idx}` now refuses (`409`, with or without `force`, before anything is
  removed) a reference that a reference was derived from, that a host-filter profile
  points at, or that a profile's change history names.
- **A reference delete holds the reference from its check to its teardown (#985).**
  `DELETE /reference/{idx}` now holds the reference row in one Postgres transaction from
  its check, across the removal of the lake data and index files, to the Postgres
  teardown. A derive, repoint, flag, unflag or new work ticket naming the reference
  waits for the delete instead of landing after the check on a reference whose data is
  being removed; the first four answer `409` (retry) when the wait passes 5 s. A late
  refusal after the removal now says the data is gone.

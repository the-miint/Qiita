### Fixed

- **`DELETE /reference/{reference_idx}` no longer deletes `qiita.feature` rows (#1039).**
  An amplicon ASV byte-identical to a reference sequence shares its `feature_idx`, and
  deleting the reference deleted that feature too. That retired the ASV's published QF
  handle and left feature-table requests over it failing. The delete now keeps every
  feature row; it still removes the reference's membership, its lake sequences and the
  genome links of the features that no other reference and no assembly claims.
  `orphan_feature_count` counts the same features as before, which now lose their genome
  links instead of being deleted.
- **A refused observed- or exported-feature mint leaves no handles behind (#1039).** The
  `IncompleteMintError` was raised after the mint's transaction committed, so the
  entities it did name kept their new handles. It is now raised inside the
  transaction, which rolls the whole mint back.

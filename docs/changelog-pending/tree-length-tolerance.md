### Fixed

- **A krepp build's tree is compared with the reference's within a relative tolerance on
  branch lengths (#961).** miint writes a krepp index's tree with 15 significant digits
  (duckdb-miint#508), so a length that needs more reads back one ulp away, and
  `reference-index-register` refused a build of the Web of Life reference whose tree differed from
  the reference's only so, on 19 of 392,123 branches. Lengths now count as equal within
  1e-12 of the larger; edge numbers, parent edges and tip names are still compared
  exactly. The reference load's check that a tree is its jplace's own tree uses the
  same comparison.

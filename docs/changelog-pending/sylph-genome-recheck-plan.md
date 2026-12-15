### Fixed

- **`build-sylph-index` on a genome-subset reference no longer times out before it runs
  (#1080).** The check that each kept genome is still held whole ran for 423 s on
  web-of-life 3-rc4's 95% ANI subset, past the control plane's 10 s statement limit, so the
  ticket failed at submission. Rewritten to check each kept genome with one EXISTS
  subquery, it took 103 ms there.

### Changed

- **A jplace whose tree numbers its edges `[N]` now loads (#1080).** `reference_load` refused
  one, because miint's `read_newick` read `[N]` as a comment; it now reads it as an edge
  number (duckdb-miint#419). A tree with an unnumbered edge is still refused.

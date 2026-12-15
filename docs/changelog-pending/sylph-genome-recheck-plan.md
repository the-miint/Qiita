### Fixed

- **`build-sylph-index` on a genome-subset reference no longer times out before it runs
  (#1080).** The check that each kept genome is still held whole ran for 423 s on
  web-of-life 3-rc4's 95% ANI subset, past the control plane's 10 s statement limit, so the
  ticket failed at submission. Rewritten to check each kept genome with one EXISTS
  subquery, it took 103 ms there.

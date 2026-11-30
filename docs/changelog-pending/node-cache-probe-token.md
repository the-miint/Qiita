### Fixed

- **compute-readiness's `node-cache` row no longer fails on every deploy (#TBD).** The
  probe read `PATH_NODE_LOCAL` through the orchestrator's full settings, which demand a
  CO→CP token the probe job is not given, so the row failed whether or not
  `PATH_NODE_LOCAL` was set. It now reads `PATH_NODE_LOCAL` alone.

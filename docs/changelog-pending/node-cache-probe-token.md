### Fixed

- **compute-readiness's `node-cache` row no longer fails on every deploy (#958).** The
  probe read `PATH_NODE_LOCAL` through the orchestrator's full settings, which accept a
  CO→CP token from the environment only when `QIITA_ALLOW_TOKEN_ENV` is set, and the
  probe job does not set it; so the row failed whether or not `PATH_NODE_LOCAL` was set.
  It now reads `PATH_NODE_LOCAL` alone.

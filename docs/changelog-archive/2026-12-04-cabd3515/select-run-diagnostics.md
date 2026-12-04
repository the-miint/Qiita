### Fixed

- **The `qiita` CLI imports on `main` again (#990).** `qiita feature-table select`
  (#858) imported a helper that #983 replaced with the shared `run_diagnostics`; with
  both merged, every `qiita` command failed to import. No deploy shipped the break.

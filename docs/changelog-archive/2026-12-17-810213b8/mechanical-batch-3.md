### Changed

- **`update_sequenced_sample` writes through the shared `update_row` composer (#1072),** as the
  biosample, study and study-field repositories do, instead of building its own `SET`
  clause; `qiita.sequenced_sample` joins `UpdatableTable`. PATCH
  `/sequenced-sample/{idx}` answers as before.
- **`cli.user` exports only `main` (#1072).** The package `__init__` no longer re-exports the
  underscore names its submodules define; code that imported one through
  `qiita_control_plane.cli.user` imports it from its submodule.
- **The pre-flight record renames and the biosample and study natural-key lookup tables
  name the identifier kind through `EXPORT_ENTITY_ID` (#1072),** as do the tests that pass it as
  a lookup key or column header.
- **The CLI and integration tests name the token variable through `QIITA_TOKEN_ENV` (#1072),** and
  `test_user_cli.py` names its base URL through `_BASE`.

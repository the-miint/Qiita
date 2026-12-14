### Changed

- **`update_sequenced_sample` writes through the shared `update_row` composer,** as the
  biosample, study and study-field repositories do, instead of building its own `SET`
  clause; `qiita.sequenced_sample` joins `UpdatableTable`. PATCH
  `/sequenced-sample/{idx}` answers as before.
- **`cli.user` exports only `main`.** The package `__init__` no longer re-exports the
  underscore names its submodules define; code that imported one through
  `qiita_control_plane.cli.user` imports it from its submodule.
- **The older code that names the `export_entity_id` identifier kind uses
  `EXPORT_ENTITY_ID`:** the pre-flight record renames and the biosample and study
  natural-key lookup tables, with the tests that pass it as a lookup key or column
  header.
- **The CLI tests name the token variable through `QIITA_TOKEN_ENV`,** and
  `test_user_cli.py` names its base URL through `_BASE`.

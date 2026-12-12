### Changed

- **Tests name the biosample taxon fields through `qiita_common`'s constants (#1019).**
  The remaining test copies of `host_taxon_id` / "host taxon id" and `taxon_id` / "taxon
  id" use `BIOSAMPLE_FIELD_*` / `BIOSAMPLE_DISPLAY_*`; SQL that named them binds the
  constant.
- **Tests share their lock waits, reapers, loopback servers and teardowns (#1019).** Waits
  on a held lock go through `testing.postgres`'s `until_blocked_by` and
  `until_advisory_lock_awaited` (the latter filters `pg_locks` by the current database),
  failed concurrency tests reap through `cancel_unfinished`, and `testing/locks.py` is
  gone. The JWKS harness and the login-callback fixture serve through
  `serve_on_loopback`, and `bind_loopback` has tests of its own.
  `test_assembly_genome_mint`'s teardown no longer leaks the biosample and principal
  when a test deleted its prep_sample. ENA import batches are torn down by the new
  `db_teardown.teardown_ena_import_batch`, and the run-lock waits in `test_registration`
  use the masked run key.

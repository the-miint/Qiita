### Changed

- **Tests name the biosample taxon fields through `qiita_common`'s constants (#TBD).**
  The remaining test copies of `host_taxon_id` / "host taxon id" and `taxon_id` / "taxon
  id" use `BIOSAMPLE_FIELD_*` / `BIOSAMPLE_DISPLAY_*`; SQL that named them binds the
  constant.
- **DB tests share their lock waits, reapers, servers and teardowns (#TBD).** Waits on a
  held lock go through `testing.postgres`'s `until_blocked_by` and
  `until_advisory_lock_awaited` (the latter filters `pg_locks` by the current database),
  failed concurrency tests reap through `cancel_unfinished`, and `testing/locks.py` is
  gone. The JWKS harness and the login-callback fixture serve through
  `serve_on_loopback`. `test_assembly_genome_mint`'s teardown no longer leaks the
  biosample and principal when a test deleted its prep_sample. ENA import batches are
  torn down by the new `db_teardown.teardown_ena_import_batch`, which also removes an
  item that never registered a study.

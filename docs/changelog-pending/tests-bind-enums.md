### Fixed

- **The integration test Postgres reports healthy only once its final server is up
  (#TBD).** Its compose healthcheck connects over TCP. The postgres image applies
  `initdb/` through a temporary server that listens on the Unix socket only, and a
  socket check could pass against it, so the next `psql` met the restart ("the database
  system is starting up").

### Changed

- **Tests name enum members and shared constants instead of typing their values
  (#TBD).** Control-plane tests use `Tier`, `FieldDataType`, `SystemRole`,
  `WorkTicketState`, `BatchItemState`, `ScopeTargetKind`, `ETAG_HEADER` /
  `IF_MATCH_HEADER` and the host-taxon field names. `db_seeds.seed_study_access` seeds
  every test's `qiita.study_access` row, and `seed_global_field_for_spec` is the one
  spec-dispatched global-field seeder.
- **The fan-out pump builds its ticket-state SQL from the shared constants (#TBD).**
  `fanout_dispatch` renders `NON_TERMINAL_WORK_TICKET_STATES` and
  `WorkTicketState.FAILED` into the same SQL it typed before. The ENA resolver builds
  `EnaStudyHeader` and `EnaRunRecord` with `model_validate`.

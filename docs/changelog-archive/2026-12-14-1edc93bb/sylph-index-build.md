### Added

- **A sylph database can be built for a reference (#1063).** The `build-sylph-index`
  workflow (system_admin, `reference:write`) builds a two-stage `.syl2db` for an active reference,
  one genome per `genome_idx`, from the reference's sequences in the lake, leaving out
  features with no genome and every feature excluded when the ticket first runs. It is
  recorded in `reference_index` as the new index type `sylph`, written to
  `PATH_DERIVED/references/{reference_idx}/sylph/{work_ticket_idx}.syl2db`. An exclusion
  added later is in no database until the workflow runs again. This is the reference half of
  assembly-free taxonomic profiling with miint's `sylph_profile`; nothing reads the
  database yet. The compute-readiness check has a new row, `miint-sylph-build-fn`, which fails
  the deploy when the staged miint lacks `sylph_index_create`.

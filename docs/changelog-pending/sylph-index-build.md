### Added

- **A sylph database can be built for a reference (#TBD).** The `build-sylph-index`
  workflow (system_admin, `reference:write`) builds a `.syldb` for an active reference,
  one genome per `genome_idx`, from the reference's sequences in the lake, leaving out
  features with no genome and every feature excluded at submit. It is recorded in
  `reference_index` as the new index type `sylph`, written to
  `PATH_DERIVED/references/{reference_idx}/sylph/{work_ticket_idx}.syldb`. An exclusion
  added later reaches the database only through a rebuild. This is the reference half of
  assembly-free taxonomic profiling with miint's `sylph_profile`; nothing reads the
  database yet.

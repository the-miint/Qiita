### Added

- **`qiita biosample list-terms` prints every value that `qiita sample type` accepts
  (#TBD).** It takes no arguments and reads
  `GET /biosample-global-field/qiita_sample_type/term`, which returns each term as its
  `term_id` (the value as written in a metadata file), `label` and `is_obsolete`, in byte
  order of `term_id`. Obsolete terms are listed, since an import accepts them.
- **The term route is generic over terminology-typed global fields (#TBD).**
  `qiita biosample list-terms --field <internal_name>` reads another biosample global
  field, and `qiita prep-sample list-terms --field <internal_name>` with
  `GET /prep-sample-global-field/{internal_name}/term` does the same for prep_sample
  global fields. An unknown field is a 404. A field whose terms cannot be listed is a 409
  whose `detail.reason` says why: `no_terminology`, or `too_many_terms` for a terminology
  over 20,000 terms, such as a full NCBI Taxonomy load. Each route needs the entity's
  read scope and no study access.
- **`qiita missing-value-reason list` prints the missing-value reasons (#TBD).** A
  metadata file may write one, such as `not provided`, in place of a global field's value.
  It reads `GET /missing-value-reason`, which returns each reason's `name`,
  `description` and `is_obsolete`, and needs no login.

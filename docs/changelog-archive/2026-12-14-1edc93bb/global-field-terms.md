### Added

- **`qiita biosample list-terms` prints every value that `qiita sample type` accepts
  (#1043).** It takes no arguments and reads
  `GET /biosample-global-field/qiita_sample_type/term`, which returns each term as its
  `term_id` (the value as written in a metadata file), `label`, `alternate_label` (a
  second display name, or null) and `is_obsolete`, in byte order of `term_id`. Obsolete
  terms are listed, since an import accepts them.
- **The term route is generic over terminology-typed global fields (#1043).**
  `qiita biosample list-terms --field <internal_name>` reads another biosample global
  field, and `qiita prep-sample list-terms --field <internal_name>` with
  `GET /prep-sample-global-field/{internal_name}/term` does the same for prep_sample
  global fields. Neither needs a login. A field that does not exist or is not
  terminology-typed is a 404, the same for both. A terminology over 20,000 terms, such as
  a full NCBI Taxonomy load, is a 409 with `detail.reason` `too_many_terms`.
- **`qiita missing-value-reason list` prints the missing-value reasons (#1043).** A
  metadata file may write one, such as `not provided`, in place of a field's value.
  It reads `GET /missing-value-reason`, which returns each reason's `name`,
  `description` and `is_obsolete`, in byte order of `name`.

### Changed

- **User-facing text says "missing-value reason", not "missing-value term" (#1043),**
  including the blank-cells note that `qiita biosample bulk-create` prints.

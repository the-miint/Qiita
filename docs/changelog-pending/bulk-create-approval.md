### Added

- **`qiita biosample bulk-create` shows how each column of a file would be used, and
  creates nothing until that report is approved (#1003).** A run without
  `--approval-code` prints the report — the columns that would fill a global or
  existing study field, those that would become new fields (with near-matching field
  names), the owner's biosample name field when it would be created, blank cells, and
  columns blank in every row — and exits 1. Rerunning with the printed code creates
  the biosamples; a column that names no field becomes a new study-local `text` field
  in the same transaction.
- **Biosample and prep-sample CLI subcommands can name a study by
  `--study-export-id`, and `create-field` can name the global field to link by its
  internal name (#1003).** `--study-export-id` is an alternative to `--study-idx`, and
  `--biosample-global-field-internal-name` / `--prep-sample-global-field-internal-name`
  are alternatives to the matching `--…-global-field-idx` flag.

### Changed

- **The bulk biosample import (`POST /api/v1/study/{study_idx}/biosample/bulk`)
  requires `columns` and an approval code (#1003).** A request lists its file's columns.
  Unless its `approval_code` matches the file's report, the route answers 409 with
  that report as `detail` and creates nothing; a file whose report is empty imports
  without one. A request is limited to 200 columns, and every row must share one
  `global_internal_names` setting. A column that the rows use both as an attribute
  and as a metadata key is refused. Under internal names, so is a new column named
  like a global field's display name. A new owner_biosample_id field is named in the
  report, so creating it needs the code, and one named like a global field's display
  name is refused.
- **A metadata write whose key fills a global field is refused before any row is
  written when the study already has a field of that global's display name that is
  not linked to the global, under either naming setting (#1003).** Under internal names
  the same 422 used to come only from the write. The 422's detail changed for every
  metadata write route: it now reads "metadata field '<key>' fills global field
  '<display name>', but this study already has …", naming the key that was sent.

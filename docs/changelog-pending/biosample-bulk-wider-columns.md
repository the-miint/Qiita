### Changed

- **A bulk biosample import accepts up to 2,000 columns (#1103).**
  `POST /api/v1/study/{study_idx}/biosample/bulk` and `qiita biosample bulk-create` take
  a file of up to 2,000 columns besides the owner's biosample name. A legacy Qiita sample
  template (the widest public one has 1,731 columns) was refused by the 200-column limit,
  and a bulk import creates the biosamples it names, so its columns could not be sent as
  separate files. The row and metadata-value limits (2,000 rows, 25,000 values) are
  unchanged, so a file over those limits is still split by rows into several files. The
  CLI checks the limit before sending, so a `qiita` CLI installed before this change
  still refuses a file over 200 columns until it is updated.
- **A bulk biosample import's report offers at most 5 near matches for a new column
  (#1103).** It listed every field name a new column resembled, so a file of thousands of
  similarly named columns against a study of similarly named fields got a report naming
  every field under every column: for 2,000 such columns against 2,000 such fields, the
  near-match lists alone came to 317 MB of JSON, measured offline; it now keeps the 5
  closest, 1 MB for the same names.

### Fixed

- **A bulk biosample import of up to 4 MiB is no longer refused by nginx with a 413
  (#1103).** nginx took at most 1 MiB of request body on the route, its default, while a
  file within the row and value limits can be larger: each value carries its column
  name, and the American Gut Project's legacy template comes to 56-59 bytes per value,
  ~1.41 MiB at the 25,000-value limit. A 30-row file of that template (1.16 MB) was
  refused before it reached Qiita. Any file over 1 MiB was refused the same way, under
  the 200-column limit too. The route now takes up to 4 MiB.
- **`qiita biosample bulk-create` says a file is too large when the server answers 413
  (#1103).** It printed the proxy's response through the generic HTTP error; it now says
  the file is larger than the server accepts and to split it by rows, and exits 1.
- **`qiita biosample bulk-create` waits as long as the gateway for the import to answer
  (#1103).** It gave up after the CLI's 10 s default, while the server went on and
  committed the batch: a 2,000-row file of 12 new columns took 17.9 s to approve on a
  laptop, so the CLI exited with a timeout, wrote no output TSV, and a rerun was refused
  because the biosamples already existed.

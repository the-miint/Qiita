### Changed

- **A bulk biosample import accepts up to 2,000 columns (#TBD).**
  `POST /api/v1/study/{study_idx}/biosample/bulk` and `qiita biosample bulk-create` take
  a file of up to 2,000 columns besides the owner's biosample name, so a legacy Qiita
  sample template (the widest public one has 1,731 columns) no longer has to be split by
  columns, which the limit made impossible. The row and metadata-value limits (2,000
  rows, 25,000 values) are unchanged, so a wide file is still split by rows into several
  files, as before. The CLI checks the limit before sending, so a `qiita` CLI installed
  before this change still refuses a file over 200 columns until it is updated.

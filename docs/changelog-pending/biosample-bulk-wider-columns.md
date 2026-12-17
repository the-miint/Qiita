### Changed

- **A bulk biosample import accepts up to 2,000 columns (#TBD).**
  `POST /api/v1/study/{study_idx}/biosample/bulk` and `qiita biosample bulk-create` take
  a file of up to 2,000 columns besides the owner's biosample name. A legacy Qiita sample
  template (the widest public one has 1,731 columns) was refused by the 200-column limit,
  and a bulk import creates the biosamples it names, so its columns could not be sent as
  separate files. The row and metadata-value limits (2,000 rows, 25,000 values) are
  unchanged, so a file over those limits is still split by rows into several files. The
  CLI checks the limit before sending, so a `qiita` CLI installed before this change
  still refuses a file over 200 columns until it is updated.

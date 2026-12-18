### Changed

- **A bulk biosample import accepts up to 2,000 columns (#1103).**
  `POST /api/v1/study/{study_idx}/biosample/bulk` and `qiita biosample bulk-create` take
  a file of up to 2,000 columns besides the owner's biosample name. A legacy Qiita sample
  template (the widest public one has 1,731 columns) was refused by the 200-column limit,
  and a bulk import creates the biosamples it names, so its columns could not be sent as
  separate files. The row limit (2,000 rows) is unchanged, so a file over it is still
  split by rows into several files. The CLI checks the limit before sending, so a
  `qiita` CLI installed before this change still refuses a file over 200 columns until
  it is updated.
- **A bulk biosample import accepts up to 50,000 metadata values (#1103).** The limit
  was 25,000, which a file of a few dozen rows of a legacy Qiita template reaches. At
  the new limit, a 2,000-row file of 25 columns took 0.69 s to report and 16.3 s to
  approve through the CLI, and 18.3 s to be refused at its last row (M1 Max, Postgres
  17 in Docker, the CLI calling the control plane directly), inside the gateway's 60 s.
  A `qiita` CLI installed before this change still refuses a file over 25,000 values
  until it is updated.
- **A bulk biosample import's report offers at most 5 near matches for a new column
  (#1103).** It listed every field name a new column resembled, so a file of thousands of
  similarly named columns against a study of similarly named fields got a report naming
  every field under every column: for 2,000 such columns against 2,000 such fields, the
  near-match lists alone came to 317 MB of JSON, measured offline; it now keeps the 5
  closest, 1 MB for the same names. The comparison also skips a pair that cannot beat
  the matches already kept and analyzes each field name once, with the same result.
  Offline (M1 Max, Python 3.14.4), 2,000 columns named `legacy_survey_question_NNNNx`
  against 2,000 fields named `legacy_survey_question_NNNN` went from 55 s to 10 s, and
  693 of the American Gut Project template's column names against the other 692 from
  1.8 s to 0.4 s.

### Fixed

- **A bulk biosample import of up to 4 MiB is no longer refused by nginx with a 413
  (#1103).** nginx took at most 1 MiB of request body on the route, its default, while a
  file within the row and value limits can be larger: each value carries its column
  name, and the American Gut Project's legacy template comes to 56-59 bytes per value,
  ~2.81 MiB at the 50,000-value limit. A 30-row file of that template (1.16 MB) was
  refused before it reached Qiita. Any file over 1 MiB was refused the same way, under
  the 200-column limit too. The route now takes up to 4 MiB.
- **`qiita biosample bulk-create` says a file is too large when the server answers 413
  (#1103).** It printed the proxy's response through the generic HTTP error; it now says
  the file is larger than the server accepts and to split it by rows, or, for a file of
  one row, to ask the Qiita operator, and exits 1.
- **`qiita biosample bulk-create` waits as long as the gateway for the import to answer
  (#1103).** It gave up after the CLI's 10 s default, while the server went on and
  committed the batch: a 2,000-row file of 12 new columns took 17.9 s to approve on a
  laptop, so the CLI exited with a timeout, wrote no output TSV, and a rerun was refused
  because the biosamples already existed.
- **A bulk biosample import that fails on a row's metadata answers sooner (#1103).** When
  the batched metadata write was refused, every row was written again value by value to
  find the row to name; the rows before it are now found by halving and written in
  batches, and only that row goes value by value. A 2,000-row, 12-column file
  refused at its last row took 37.5 s to report and approve before, and 10.8 s after
  (route test against Postgres 17 in Docker, M1 Max).
- **A bulk or single biosample import that times out on a lock no longer blames another
  import (#1103).** The single import's lock-wait 503 said another import for the same
  owner held the lock, and the bulk import's 503 said it waited on another import or edit
  for this owner, but imports for one owner share that lock. The single import's now says
  a concurrent change held a lock; the bulk import's says that a concurrent change
  interrupted the batch. That bulk 503 now answers every transient failure in the bulk
  import: a deadlock or lock wait in the batched metadata write, which carried the single
  import's wording; a write that lost a race with a concurrent delete while creating the
  new fields or writing the metadata, which said "a concurrent delete raced your …
  write"; and a deadlock or lock wait raised by a row's other steps outside the import's
  error mapping, which was a 500.

### Fixed

- **Creating a sequenced pool or presubmitting a preflight is no longer refused by nginx
  with a 413 when the preflight file is over about 768 KiB (#1114).**
  `POST /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool` (`qiita
  submit-bcl-convert`, `submit-golay-demux`, `submit-pacbio-ingest` and `sequenced-pool
  create`) and `POST /api/v1/biosample/presubmit-preflight` (`qiita run-preflight
  presubmit`) send the preflight SQLite base64-encoded in the JSON body, and nginx took
  at most 1 MiB of body on those routes, its default. A legacy amplicon preflight
  converted for an American Gut 16S prep of 559 prep_samples (816 KB, 1,088 KB encoded)
  was refused before it reached Qiita; over 63 such preps the largest preflight was
  909,312 bytes (630 prep_samples). The two routes now take up to 4 MiB.
- **The pool-creating `qiita` commands say a request is too large when the server
  answers 413 (#1114).** `submit-bcl-convert`, `submit-golay-demux` and
  `submit-pacbio-ingest` say the preflight is larger than the server accepts, and
  `sequenced-pool create` says the request (the preflight and `--extra-metadata`) is,
  and each exits 1, as `run-preflight presubmit` already did; they printed the proxy's
  page through the generic HTTP error. A submit command has created the sequencing run
  by then.

### Changed

- **A run preflight is limited to 3,000,000 bytes (#1114).** Both routes refuse a larger
  preflight with a 422 naming the field (`run_preflight_blob`, `preflight`), of type
  `too_long`. Presubmit's 422 for an empty preflight is now of type `too_short`, as pool
  create's already was (it was `bytes_too_short`). The five
  commands above refuse such a file before sending anything, naming its size and the
  limit, and exit 2. At the limit the request fits nginx's 4 MiB with room for the file
  name and a pool's `extra_metadata`.

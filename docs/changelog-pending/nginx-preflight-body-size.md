### Fixed

- **Creating a sequenced pool or presubmitting a preflight is no longer refused by nginx
  with a 413 when the preflight file is over about 768 KiB (#TBD).**
  `POST /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool` (`qiita
  submit-bcl-convert`, `submit-golay-demux`, `submit-pacbio-ingest` and `sequenced-pool
  create`) and `POST /api/v1/biosample/presubmit-preflight` (`qiita run-preflight
  presubmit`) send the preflight SQLite base64-encoded in the JSON body, and nginx took
  at most 1 MiB of body on those routes, its default. A legacy amplicon preflight
  converted for a 559-sample American Gut 16S prep (816 KB, 1,088 KB encoded) was
  refused before it reached Qiita; over 63 such preps the encoded preflight ran up to
  1.21 MB (630 samples). The two routes now take up to 4 MiB, a preflight file of about
  3 MiB.

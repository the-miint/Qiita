### Changed

- **`qiita-admin scratch reclaim` gzips the step logs it keeps.** A reclaimed attempt's
  `logs/stdout` and `logs/stderr` each become `<name>.gz`, with its last 256 KiB kept beside it as
  `<name>.tail`, so `qiita ticket logs` and the step-logs route return the same text and
  truncation flags as before reclaim. Both take the plain log's group, mode and times. The dry
  run reports how many log bytes a run would compress. A run stopped part-way is finished by the
  next one. Kept logs were most of the scratch reclaim left behind: 18,708 GiB on production,
  mostly long-read-assembly `binning` stderr, which is highly repetitive. (#999)

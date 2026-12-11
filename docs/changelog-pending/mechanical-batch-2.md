### Changed

- **`amplicon_load` and `assembly_load` check every input path through `require_inputs`
  (#1062).** Each job had its own hand-written list; `assembly_load`'s left out
  `checkm_dir` and `refined_bins_dir`, so a missing one was stored without error as no
  `bin_quality` rows and no DAS provenance. Both now refuse a missing path before any
  work, with the same `"<field> not found: <path>"` message.
- **The myloasm provenance transform resolves read names itself (#1062).** `assembly_load`
  no longer builds the read-name table; `write_myloasm_staging` does, from the
  `sequence_idx` names the assembler's input carries, and `read_names_from_sequence_idx`
  and `READ_NAME_TABLE` become private. The two checks for a read name with more than one
  `sequence_idx` or with none are gone: a table built this way cannot fail them, and only
  the `myloasm-provenance-recover` job, since removed, built it another way.
- **One row-group buffer for the three Arrow-to-Parquet writers (#1062).**
  `qiita_common.parquet.RowGroupBuffer` holds the buffer-to-`ROW_GROUP_SIZE_BYTES` loop
  that the masked-read export, the reference genome export and the control plane's cursor
  export each carried; the files they write are unchanged.
- **The study lookup models live in `qiita_common.models.study` (#1062).**
  `StudyAccessionField`, `StudyLookupKey`, `StudyLookupRequest` and
  `StudyLookupByAccessionRequest`, with the deprecated `StudyLookupByAccessionResponse`
  alias, moved there from `models/biosample.py`. Imports through
  `qiita_common.models` are unchanged, and so is the OpenAPI schema; code importing them
  from `qiita_common.models.biosample` directly has to import from `models.study`.
- **A sequenced sample's `ena_run_accession` must be a run accession (#1062).** Create
  (`POST /sequencing-run/{R}/sequenced-pool/{P}/sequenced-sample`) and
  `PATCH /sequenced-sample/{idx}` answer `422` to an experiment, sample or study accession,
  or text of no accession form, instead of storing it for a later download to expand to
  every run under it.
- **`scripts/lake-gc.sh` attaches the catalog `READ_ONLY` for a report (#1062).** Only
  `--reclaim` and `--reclaim-orphans` attach it writable, so a report cannot change the
  catalog even if a `dry_run` argument were wrong. A new integration test runs the report
  with the real `duckdb` 2.0.0 CLI against a catalog whose data path the account cannot
  write; CI's `setup-libduckdb` action installs that CLI (`cli: "true"`) from the same
  release as libduckdb.

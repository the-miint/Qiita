### Added

- **A system_admin can delete a whole study (#1118).** `DELETE /api/v1/study/{study_idx}` (scope
  `study:delete`) and `qiita study delete (--study-export-id X | --study-idx S) [--force]` remove every
  sequenced pool holding a prep_sample of the study's biosamples (as `qiita delete-sequenced-pool`
  does, including the DuckLake `read` and `read_mask` rows of its prep_samples and their staged read
  copies), every biosample linked to the study, and the study's own rows. Other DuckLake tables keep
  their rows for the deleted prep_samples, as after a pool delete. The study's `QS<n>` handle and its biosamples' `QB<n>` handles are deleted
  with them and listed in the answer; a `QM<n>` naming one of the prep_samples is retired, as a
  pool delete retires it. The sequencing runs stay. It is refused, `--force` or not, when a biosample
  is also linked to another study, a pool also holds prep_samples of biosamples not linked to it, a
  prep_sample of its
  biosamples is in no pool, a child study names it, a submission attempt is recorded for the
  study or one of its biosamples, an ENA import naming it is still pending, resolving or registered,
  a work ticket on it or its pools is in flight, or a reference claims a genome assembled from
  one of its prep_samples. Terminal work tickets, accessions on the study
  or its biosamples, and a pool's own soft blocks refuse it unless `--force` is passed. An ENA import
  item that named the deleted study is left `failed`, naming no study, with the reason. A refusal
  found only after the reads were purged (a block written meanwhile, a changed set of biosamples,
  prep_samples or pools, or a teardown deadlock or RESTRICT) is a 409 saying so: the study's `read`
  and `read_mask` rows are gone and nothing else is. A re-issued delete retries it, and finishes it
  once nothing refuses it.

### Changed

- **The pool delete's ENA refusal counts sequenced_samples (#1118).** `qiita delete-sequenced-pool`
  without `--force` now says "N sequenced_sample(s) carry an ENA experiment/run accession" where it
  said "N sample(s)". Its help no longer says it fully purges a pool: it deletes the DuckLake `read`
  and `read_mask` rows of the pool's prep_samples, and other DuckLake tables keep theirs.

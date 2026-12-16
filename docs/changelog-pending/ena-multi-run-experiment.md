### Fixed

- **An ENA import registers every run of an experiment that has several runs (#1045).**
  ENA records one library sequenced on several lanes as one experiment with one run per
  lane. The import registers each run as its own sequenced_sample, and every run after
  the first failed with a duplicate-key error on `ena_experiment_accession`, so the
  study landed without those runs. The runs of one experiment now share its accession;
  the run accession is still unique to one sequenced_sample.

### Changed

- **Two sequenced_samples of one biosample may carry the same ENA experiment accession
  (#1045).** POST `/sequencing-run/{idx}/sequenced-pool/{idx}/sequenced-sample` and PATCH
  `/sequenced-sample/{idx}` accept an `ena_experiment_accession` that another
  sequenced_sample of the same biosample holds, where they answered `409
  ena_experiment_accession already in use` before. One held by a sequenced_sample of
  another biosample still answers `409`, as ENA ties an experiment to one biosample; its
  detail now says why: `ena_experiment_accession is held by a sequenced_sample of another
  biosample`.
- **A prep_sample's biosample is fixed once it is created (#1045).** An UPDATE that
  changes `prep_sample.biosample_idx` is refused; no Qiita code path wrote it. A
  prep_sample recorded under the wrong biosample is retired and a new one created
  under the right biosample.

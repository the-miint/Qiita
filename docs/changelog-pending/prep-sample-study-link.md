### Added

- **Existing prep_samples can be linked into another study (#1106).**
  `POST /api/v1/study/{study_idx}/prep-sample/bulk-link`, and `qiita prep-sample
  bulk-link --study-idx S (--tsv-file F | --sequenced-pool-idx P)`, link prep_samples
  that are already loaded, named by a TSV file's `prep_sample_idx` column or as the
  prep_samples of a pool. A pool link takes the pool's non-retired prep_samples whose
  biosample is linked to the study and lists the others under `not_in_study`; it is
  refused with a 403, and links nothing, when the pool holds a non-retired
  prep_sample the caller may not link. A named list is linked all or nothing, and a
  prep_sample the caller may not link is refused with the same message whether it
  exists or not; a refusal of one the caller may link names its biosample's `QB`
  handle, and its accession when it has one, if the caller may read that biosample.
  The caller needs `admin` on the study and on every
  study each prep_sample is already linked to; `wet_lab_admin` and above need
  neither. Link the biosamples first, with `qiita biosample bulk-link`.

### Changed

- **A prep_sample is readable through any study it is linked to (#1106).** The
  pool alignment listings, alignment, assembly, feature-table, QC-check, sequence-range, SynDNA-count and
  definition-group reads, and the `QM`/`QP` handle mints, used to admit a prep_sample
  only when the caller could read every study it was linked to. They now admit it
  when the caller can read any one of them, a study's `public` default included. A
  prep_sample linked to a public study and to a private one is therefore readable by
  every signed-in user; one linked only to private studies stays readable only by
  their readers. Submitting work on a prep_sample still needs `admin` on every study
  it is linked to.
- **A pool alignment cohort's `left_out` entries name only a biosample the caller
  may read (#1106).** `GET .../sequenced-pool/{pool}/alignment/{alignment_idx}/cohort`
  used to give every left-out prep_sample's biosample accession and `QB` handle; both
  are now `null` when the caller may not read that biosample. `qiita feature-table
  build` records such an entry in its manifest's `left_out` with both handles `null`.

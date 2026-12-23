### Added

- **amplicon 1.2.0: a new denoise step with the same steps around it (#1122).** The
  `denoise` step names each dereplicated sequence by its canonical `sequence_hash`,
  16S-filters each distinct sequence of the pool once rather than once per prep_sample,
  loads the filter reference's SortMeRNA index, and deblurs without MAFFT: deblur aligns
  pairs of the equal-length trimmed reads itself. The context and the outputs are
  1.1.0's. 1.2.0 runs are new processing identities, and the action sync leaves 1.1.0
  disabled once 1.2.0 loads. A ticket whose reference has no SortMeRNA index, or whose
  index another SortMeRNA version or seed length built, is refused before any step runs,
  and the step checks the index again when it loads it; each refusal says to ask a
  system_admin to run `build-sortmerna-index`. For now, a prep_sample holding a
  sequence and its reverse complement fails the step, which names the prep_samples,
  since the canonical hash would count them as one feature; how such reads should be
  counted is open for maintainer input.
  The step asks for 12 GB rather than 1.1.0's 64 GB (ceiling 48 GB rather than 128 GB):
  on a pool of 16.2M reads it ran in 19 s and peaked at 1.4 GB, against 342 s and 2.3 GB
  for 1.1.0's denoise.
- **A SortMeRNA index can be built for a 16S reference (#1122).** The
  `build-sortmerna-index` workflow (system_admin, reference-scoped) builds the
  reference's SortMeRNA index into one sealed folder,
  `references/{reference_idx}/sortmerna/{work_ticket_idx}/` under `PATH_DERIVED`, and
  registers it as a `reference_index` row of the new index_type `sortmerna`, recording
  the SortMeRNA version and seed length it was built with. amplicon 1.2.0 reads the one
  that the newest build ticket made, through the node cache.

### Changed

- **amplicon's denoise step runs DuckDB on every CPU it is allocated (#1122)**, rather
  than 4 of its 8.

### Added

- **Assembly subjects are placed on a reference's krepp build (#977).** Each MAG, LCG and
  unbinned contig of at least 300,000 bp is placed with miint's `place_krepp`: every
  contig on its own, then each MAG once more as its contigs joined with 100 N, after
  JEST drops the contigs whose placements disagree with the MAG's consensus (pre-consensus
  alpha 0.001, post-consensus 1e-5; none is dropped when the dropped contigs would hold
  more than 0.33 of the MAG's bases, unplaced contigs included). Six new lake tables hold
  the result, keyed by the run, the build, the placing krepp and the cap fraction: `placement_run`, `contig_placement_status`,
  `contig_placement`, `genome_placement_filter`, `genome_placement_status`,
  `genome_placement`. The cap fraction is a recorded parameter: a ticket input
  (`cap_fraction`, in (0, 1], default 0.33), so placements at different fractions
  are kept side by side. Each has a `<table>_current(placer_krepp_version, cap_fraction)` lake macro that
  leaves out placements made before a re-assembly, by another krepp or at another
  cap fraction. Placements on
  several builds and krepp versions are kept side by side. A placement is refused when
  the run's membership in Postgres and in the lake disagree (the data plane's new
  `membership_fingerprint` DoAction answers the lake's side).
- **`assembly-placement` 1.0.0 (#977)** places one completed long-read-assembly run, of
  any version, on the active krepp build of `placement_reference_idx` (required). Its
  JEST step runs in a new image, `assembly-placement-jest-0.3.2.sif` (jest-phylo 0.3.2
  with JEST.py from the JEST repository's commit 139e3541b3).
- **`qiita-admin backfill assembly-placement` (#977)** submits an `assembly-placement`
  ticket for each completed run whose placement on the reference's active build, by the
  krepp the control plane links, at 0.33 unless `--cap-fraction` names another, is not
  current; reference 18 unless `--reference-idx` names another. It plans from the new `GET /reference/{reference_idx}/placement-run/current`
  (`reference:write`).

### Changed

- **long-read-assembly 1.0.3 places the run before completing it (#977).** It requires
  `placement_reference_idx`; a run is `completed` only once it is placed. Syncing it
  disables 1.0.2.
- **A ticket that places is fixed to its reference's active krepp build (#977)**
  (`work_ticket.reference_index_idx`) before its first step, and keeps it on every later
  dispatch. A submission naming a reference without an active build is refused (422), and
  a placement is refused while an older unfinished ticket places the same prep_sample.
- **A reference delete also deletes the placement rows of its builds (#977).**

### Added

- **Assembly subjects are placed on a reference's krepp build (#977).** Each MAG, LCG and
  unbinned contig of at least 300,000 bp is placed with miint's `place_krepp`: every
  contig on its own, then each MAG once more as its contigs joined with 100 N, after
  JEST drops the contigs whose placements disagree with the MAG's consensus (pre-consensus
  alpha 0.001, post-consensus 1e-5; none is dropped when the dropped contigs would hold
  more than the cap fraction of the MAG's bases, unplaced contigs included). A placement
  is a `qiita.processing` row of its own (`workflow` `placement`), minted from the assembly
  processing it places, the build, the placer and its version, the cap fraction and the
  JEST and N-join settings; the same placement from either placing workflow is one
  processing. The runner binds the settings the placement was minted with to its steps; the first
  step records them, and the later steps refuse a record that differs from their own,
  so a redrive after one changed fails rather than loading rows made with the old ones. The cap fraction is a ticket input (`cap_fraction`, in (0, 1], default
  0.33). Six new lake tables hold the result, keyed `(prep_sample_idx, processing_idx)`
  by the placement's processing: `placement_run`, `placement_contig_status`,
  `placement_contig`, `placement_genome_filter`, `placement_genome_status`,
  `placement_genome`. Placements on other builds, by other krepp versions or at other cap
  fractions are other processings and are kept side by side. Each table has a
  `<table>_current(processing_idxs)` lake macro that leaves out the runs of the named
  placements made before a re-assembly. A placement is refused when the run's membership
  in Postgres and in the lake disagree (the data plane's new `membership_fingerprint`
  DoAction answers the lake's side), and a placement step fails when `place_krepp`
  returns an edge number that is not an edge of the build's tree, whichever tool built
  the index (duckdb-miint#522 documents when krepp returns one).
- **`assembly-placement` 1.0.0 (#977)** places one completed long-read-assembly run, of
  any version, on the active krepp build of `placement_reference_idx` (required). Its
  JEST step runs in a new image, `assembly-placement-jest-0.3.2.sif` (jest-phylo 0.3.2
  with JEST.py from the JEST repository's commit 139e3541b3).
- **`qiita-admin backfill assembly-placement` (#977)** submits an `assembly-placement`
  ticket for each completed run whose placement on the reference's active build, by the
  krepp the control plane links, at 0.33 unless `--cap-fraction` names another, is not
  current; reference 18 unless `--reference-idx` names another. A run whose placement
  processing under those settings is deprecated is reported apart and not submitted,
  since the mint refuses it. It plans from the new
  `GET /reference/{reference_idx}/placement-run/current` (`reference:write`), which looks
  up the active placements minted with those settings and asks the data plane's new
  `current_placement_runs` DoAction which of their runs are current.

### Changed

- **long-read-assembly 1.0.3 places the run before completing it (#977).** It requires
  `placement_reference_idx`; a run is `completed` only once it is placed. Syncing it
  disables 1.0.2.
- **A ticket that places is fixed to its reference's active krepp build (#977)**
  (`work_ticket.reference_index_idx`) before its first step, and keeps it on every later
  dispatch. A submission naming a reference without an active build is refused (422), and
  a placement is refused while an older unfinished ticket places the same prep_sample.
- **A reference delete also deletes the placement rows of its builds (#977).**
- **`GET /processing` leaves placements out (#977)**, and `GET /processing/{processing_idx}/prep-sample`
  and `PATCH /processing/{processing_idx}/sample-status` refuse a placement (422): it has
  no per-sample gate, as does `GET /assembly/{processing_idx}/prep-sample`.
  `GET /processing/{processing_idx}` reads one. Opening or deciding an output
  equivalence that names a placement, editing a placement's settings, and an edit that
  would make a processing's workflow `placement`, are refused (422): placements are not grouped by output equivalence. The table comment on
  `qiita.processing` names its three kinds of row.

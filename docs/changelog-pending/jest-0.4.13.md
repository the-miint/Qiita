### Changed

- **The `jest_filter` image runs JEST 0.4.13, at pre-consensus alpha 0.01 (#TBD).** JEST 0.4
  replaces 0.3's filters with indexed ones calibrated against two nulls made once per tree
  (`random-placement-uncertainty` for the pre-consensus filter, `random-placement-dispersion`
  for the post-consensus one), and the driver now runs `JEST subgenome-consensus` with them,
  contig-length weights and `--post-filter`. The post-consensus alpha stays 1e-5 and the 33%
  cap stays as it was. On a simulation of 17,893 assemblies (240 complete genomes cut to real
  MAGs' contig lengths, with and without contigs from other genomes), against JEST 0.3.2 at
  0.3.3's alphas with the cap, the final edge changed for 1.5–3.5% of assemblies without a
  mid or far donor and for 9.2% with one; the exact-edge rate changed by −0.011 to +0.001 in
  the groups without a mid or far donor, and by +0.067 with one. JEST took about 90 s on 4
  CPUs per simulation shard (about 150 assemblies). The image is now
  `assembly-placement-jest-0.4.13.sif`, which `assembly-placement` 1.0.0 and
  `long-read-assembly` 1.0.3 use at the same versions.
- **A krepp build holds JEST's two nulls, `jest/pre_null.json` and `jest/post_null.json`, in
  place of `jest/null.txt` (#TBD).** Registration refuses a build without them, or with nulls
  that are not JEST's or disagree on their trial count, and records the count in the build's
  manifest; `contig_place` refuses, before placing, a build registered without it.
  `docs/runbooks/krepp-index.md` says how to make them.
- **`placement_genome_filter.pre_p` and `post_p` hold JEST 0.4's null percentiles (#TBD)**: the
  fraction of the filter's null below the contig's score; JEST flags a contig whose
  percentile is above the alpha. Rows of placements made with JEST 0.3 keep 0.3's p-values;
  the placement's `jest_version` says which. `jest_version` and the alpha are part of a
  placement's processing, so placements made with 0.3.3 are no longer current: the placement
  backfill counts their runs as writable again.

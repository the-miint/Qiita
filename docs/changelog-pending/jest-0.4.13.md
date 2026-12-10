### Changed

- **The `jest_filter` image runs JEST 0.4.13, at pre-consensus alpha 0.01 (#1047).** JEST 0.4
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
- **`reference-index-register` makes JEST's two filter nulls for the build's tree (#1047).** A
  krepp build is placed with `index/` and `jest/labelled.nwk` only; the workflow checks it
  (`krepp_index_check`), makes `jest/pre_null.json` and `jest/post_null.json` at 10^7 trials
  in the JEST image (the new `jest_nulls` step), and seals it with them, recording their trial
  count and the JEST version that made them (`jest_version`) in the manifest and in
  `reference_index.params`. They replace `jest/null.txt`. `contig_place` refuses, before
  placing, a build whose nulls were made by another JEST version, or registered without
  them. A new context key, `from_build_label`, makes the build folder from another build of
  the reference (the index hard-linked, `labelled.nwk` copied), so a build for a new JEST
  is no longer placed by hand. `contig_place` hands the build's JEST files to the JEST image
  as hard links into its workspace, not copies, so `PATH_SCRATCH` and `PATH_DERIVED` must be
  one filesystem. Registration makes a build's files read-only (`0440`, the mode a step's
  outputs get), so a placement leaves the build's modes as they are.
- **`placement_genome_filter.pre_p` and `post_p` hold JEST 0.4's null percentiles (#1047)**: the
  fraction of the filter's null below the contig's score; JEST flags a contig whose
  percentile is above the alpha. Rows of placements made with JEST 0.3 keep 0.3's p-values;
  the placement's `jest_version` says which. `jest_version` and the alpha are part of a
  placement's processing, so placements made with 0.3.3 are no longer current: the placement
  backfill counts their runs as writable again.

### Changed

- **The `jest_filter` image runs JEST 0.3.3 (#995).** It was jest-phylo 0.3.2 with the
  JEST.py of commit 139e3541b3 laid over it; 0.3.3 includes that commit. On synthetic trees
  with 4 threads and the same driver, 0.3.3 took 24.3 s where 0.3.2 took 47.0 s (100,000
  tips, 100 MAGs × 30 contigs) and 2.4 s where it took 4.7 s (20,000 tips), with the same
  consensus and filter output. The image is now `assembly-placement-jest-0.3.3.sif`, and
  `assembly-placement` 1.0.0 and `long-read-assembly` 1.0.3 use it at the same versions.
  `jest_version` is part of a placement's processing, so placements made with 0.3.2 are no
  longer current: the placement backfill counts their runs as writable again.

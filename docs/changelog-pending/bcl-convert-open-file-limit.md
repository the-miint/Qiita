### Fixed

- **A bcl-convert step no longer turns files it cannot open into no-calls (#TBD).** The
  step now raises its open-file soft limit to the hard limit before running bcl-convert,
  and runs it with `--strict-mode true`. On one tile of a 318-cycle HiSeq 2500 run,
  bcl-convert 4.5.4 under a 1024-file soft limit (what an `srun` job on a compute node
  starts with) could not open cycles 299 onward, wrote no-calls for them and exited 0;
  with the limit raised it converted the tile with no file missing. Strict mode fails the
  step on any file still unreadable. Runs converted before this deploy from a run folder
  with one `.bcl` file per cycle per tile (HiSeq 2500/4000) may carry such no-calls.

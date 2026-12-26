### Fixed

- **The `bcl_convert` step no longer turns BCL files it cannot open into no-calls (#TBD).**
  In `bcl-convert` and `golay-demux` alike, the step now raises its open-file soft limit
  to the hard limit before running bcl-convert, and runs it with `--strict-mode true`. On
  the first tile of a 318-cycle HiSeq 2500 run, with one parallel tile, bcl-convert 4.5.4
  under a 1024-file soft limit (what an `srun` job on a compute node starts with) could
  not open cycles 299 onward, wrote no-calls for them and exited 0; a HiSeq 4000 run did
  the same from cycle 239. With the limit raised the tile converted with no file
  missing. Strict mode fails the step on a BCL file still unreadable; it changed nothing
  on a MiSeq run with the amplicon dummy sheet or on a NovaSeq 6000 run. Runs converted
  before this deploy from a run folder with one `.bcl` file per cycle per tile
  (HiSeq 2500/4000) may carry such no-calls.

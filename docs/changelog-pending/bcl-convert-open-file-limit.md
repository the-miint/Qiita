### Fixed

- **The `bcl_convert` step no longer turns BCL files it cannot open into no-calls (#TBD).**
  In `bcl-convert` and `golay-demux` alike, the step now raises its open-file soft limit
  to the hard limit before running bcl-convert, and runs it with `--strict-mode true`. On
  the first tile of a 318-cycle HiSeq 2500 run, with one parallel tile, bcl-convert 4.5.4
  under a 1024-file soft limit (what an interactive `srun` on one compute node started
  with) could not open cycles 299 onward, wrote no-calls for them and exited 0; with the
  limit raised that tile converted with no file missing. A HiSeq 4000 tile under the same
  limit failed the same way from cycle 239. Strict mode fails the step on a BCL file
  still unreadable; with the limit raised and four parallel tiles it changed nothing on
  the first tile of a MiSeq amplicon run with golay-demux's sample sheet, or of lane 2 of
  a NovaSeq 6000 run. Runs converted before this deploy from a run folder with one `.bcl`
  file per cycle per tile (HiSeq 2500/4000) may carry such no-calls.

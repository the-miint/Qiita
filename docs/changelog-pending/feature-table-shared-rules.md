### Added

- **`GET /assembly/{prep_sample_idx}/{processing_idx}/genome-quality/parquet` (#983).**
  One assembly run's MAG and LCG genomes with their CheckM `completeness` and
  `contamination`, keyed by `genome_idx`. It runs the genome map's gates (access,
  a `completed` run, every membership genome-minted), answers 422 when a genome has
  no usable score and 502 when the data-plane read fails. Needs `assembly:doget`.
- **`qiita feature-table build --min-completeness` / `--max-contamination` (#983).**
  The de novo arm's CheckM bounds, defaulting to the server build's (50 and 10). They
  are refused without `--denovo-alignment-idx`, and the manifest's `table.denovo`
  block records them as `quality_gate`.

### Fixed

- **A client-built combined feature table gates the de novo arm on CheckM, as a
  server-built one does (#983).** `qiita feature-table build --denovo-alignment-idx`
  used to keep every assembled genome. It now reads each run's scores from the route
  above and counts a read on a genome below the bounds against the reference instead,
  with the same rows and statements the server's `estimate-feature-table` job uses. A
  run with an unscored genome now stops the client build, as it already refused the
  server one.

### Changed

- **The two comments on a de novo genome-map 404 in `qiita feature-table build` say
  what happens to the prep_sample (#983).** The feature-table recipe and `align_denovo` call
  one shared `qiita_common.analytic.run_diagnostics`, which passes a diagnostics row to
  its check by column name.
- **Both feature-table builds match a de novo genome to its CheckM scores on
  `bin_quality.genome_idx` (#983),** in place of the `(prep_sample_idx, kind, bin_id)`
  subject joined through `qiita.assembly_membership`. A run whose `bin_quality` rows were
  loaded before that column existed is refused as unscored, and the message points to
  the operator's `qiita-admin backfill assembly-gene-call`, which rewrites them for a
  run that is neither deprecated nor invalidated and whose step outputs remain.

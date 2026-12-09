### Added

- **A `data_type` QC check carries its measurements in `prep_sample_data_type_metric`
  (#912).** One typed row per check: `n_sampled`, the number of those reads in each marker
  class and unclassified (the counts the verdict is computed on, summing exactly to
  `n_sampled`), and the `rfam_release` and `model_sha256` of the models the reads were
  classified with. A re-run upserts the check and its row; the row is deleted with its check
  only when the check is deleted. The database refuses a row on a check that is not
  `data_type`, and counts that are negative or do not sum to `n_sampled`.
  `persist-qc-checks` takes the metrics from `qc_checks.json` (the `DataTypeMetrics` model in
  `qiita_common.qc_metrics`) and writes the row in the verdict's transaction: a `data_type`
  entry without metrics, metrics on any other check, or metrics failing the model reject the
  whole file and write nothing, and `upsert_qc_checks` refuses the first two itself.
  `GET /qc-check/{prep_sample_idx}` returns the row as `data_type_metric` (null on the other
  checks). `data_type` gains the reasons `insufficient_reads` and `no_rrna_marker`.
- **`verify-data-type` 1.0.0 checks a prep_sample's reads against its protocol (#912).** It
  subsamples raw reads (10,000 short, 1,000 long), scans them with nhmmer against the Rfam 15.1
  rRNA models (16S, 18S, 23S/28S, 5S/5.8S) in the `hmmer-3.4-rfam-15.1-rrna.sif` image, and
  writes one `data_type` row: the read count per class, the model used, and a verdict from
  the prep_sample's protocol. It is prep_sample-scoped and admin-only and takes no context
  (`docs/runbooks/verify-data-type.md`, which also says why it scans HMMs rather than
  aligning with SortMeRNA). The nhmmer scan is a container step because miint
  has no HMMER search yet (duckdb-miint#56, `docs/duckdb-miint.md`).
- **The runner can bind the prep_sample's protocol (#912).** A step whose `params:` names
  `prep_protocol` gets the prep_sample's protocol name, which a submitted value cannot
  override.

### Changed

- **A prep_sample whose protocol has no data-type threshold is refused at submission as
  `BAD_INPUT` (#912).**

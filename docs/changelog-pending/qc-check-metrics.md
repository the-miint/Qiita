### Added

- **A `data_type` QC check carries its measurements in `prep_sample_data_type_metric`
  (#912).** One typed row per check: `n_sampled`, the share of reads per marker class and
  unclassified (each in [0, 1], summing to 1), `dominant_class`, and the four marker references
  as FKs to `qiita.reference` (`ON DELETE RESTRICT`). A re-run upserts the check and its row;
  the row is deleted with its check only when the check is deleted. The database refuses a row
  on a check that is not `data_type`, and a `dominant_class` that is not the largest fraction
  (null only when every class fraction is 0). `persist-qc-checks` takes the metrics from `qc_checks.json` (the
  `DataTypeMetrics` model in `qiita_common.qc_metrics`) and writes the row in the verdict's
  transaction: a `data_type` entry without metrics, metrics on any other check, metrics
  failing the model, or a marker reference that does not exist reject the whole file and write nothing. `GET /qc-check/{prep_sample_idx}`
  returns the row as `data_type_metric` (null on the other checks). `data_type` gains the
  reasons `insufficient_reads` and `no_rrna_marker`.
- **`verify-data-type` 1.0.0 checks a prep_sample's reads against its protocol (#912).** It
  samples up to 10,000 raw reads, classifies them with SortMeRNA against one reference per
  rRNA class (16S, 18S, 23S/28S, 5S/5.8S) and writes one `data_type` row: the share of reads
  per class, the references used, and a verdict from the prep_sample's protocol. It is
  prep_sample-scoped and admin-only; the four reference idx values go in the submit context
  (`docs/runbooks/verify-data-type.md`).
- **The runner can bind several SortMeRNA references and the prep_sample's protocol (#912).** A
  step that declares `marker_16s_ref`, `marker_18s_ref`, `marker_23s_28s_ref` or
  `marker_5s_5_8s_ref` gets one FASTA per class from the matching `marker_*_reference_idx`
  context key; a step whose `params:` names `prep_protocol` gets the prep_sample's protocol
  name, which a submitted value cannot override.

### Changed

- **A reference named by a `data_type` metric, or by an in-flight `verify-data-type` ticket,
  cannot be deleted (#912).** Both block even with `force`: the metric keeps the reference as
  the evidence of what the check classified against. A prep_sample whose protocol has no
  data-type threshold is refused at submission as `BAD_INPUT`.

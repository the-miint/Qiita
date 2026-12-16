### Changed

- **Accession validation is held to miint's `insdc_accession_kind` (#1037).** miint now
  classifies an accession by the whole string (duckdb-miint#288, fixed in
  duckdb-miint#536), so the check Qiita runs before an ENA import is no longer a
  workaround: it stays, because the CLI and the control plane validate a request
  without miint, and a test now fails if it and `insdc_accession_kind` disagree on any
  prefix, a bare prefix, a non-digit body, two accessions in one string, surrounding
  whitespace or a versioned `SRR123.1`. The module is now
  `qiita_common.insdc_accession`, with `InsdcAccessionKind` and
  `InvalidInsdcAccessionError`; the unused re-exports from
  `qiita_control_plane.ena_import` are gone. Accepted and refused accessions are
  unchanged, apart from an empty accession's message now saying "INSDC accession".
- **The compute-readiness egress probe is one host-agnostic module (#1037).**
  `qiita_compute_orchestrator.egress_reachability_check <row>` backs both
  `ena-from-compute` and `sra-from-compute`, replacing `ena_reachability_check` and its
  `sra_reachability_check` wrapper. The rows, their hosts and `make verify-deploy`'s
  report are unchanged.

### Fixed

- **A run-list import item that fails on an exception with no message names it (#1037).**
  Its `failure_reason` was empty; it now reads like a study item's, e.g.
  `TimeoutError (no message)`, both for a run list and for a run list that a whole-study item in
  the same batch absorbed.

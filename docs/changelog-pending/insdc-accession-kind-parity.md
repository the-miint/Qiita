### Changed

- **Accession validation is held to miint's `insdc_accession_kind` (#TBD).** miint now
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

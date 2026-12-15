### Changed

- **Pool completion reports the ingest stage, and `fully_processed` no longer needs a
  demux (#1070).** `GET .../sequenced-pool/{P}/completion` and `qiita pool-completion`
  add `ingest_*` counts from each sequenced_sample's newest ingest ticket (fastq-to-parquet,
  bam-to-parquet, bcl-convert, golay-demux, download-ena-study), `ingest_complete`,
  and `samples_processed`. `fully_processed` is now every sequenced_sample ingested and done with
  its last stage: ingest for an amplicon protocol, host-masking for any other. A
  PacBio, ENA or per-sample-loaded pool can now reach it; an ENA run whose download
  failed holds it back. A newer ingest that has not finished (a force re-demux, a
  re-import or another ENA download) puts the sequenced_samples it reads back in
  `ingest_in_flight`, so `fully_processed` goes false until it ends, though the reads
  already stored stay. `demux_state` reads `not_applicable` for a pool loaded without
  a bcl-convert or golay-demux ticket.

### Fixed

- **A pool demultiplexed by golay-demux reports its demux state (#1070).** `GET
  .../sequenced-pool/{P}/completion` and `qiita pool-completion` counted only bcl-convert
  tickets, so an amplicon pool read `demux_state: not_submitted` whatever its golay-demux
  ticket's state. Its golay-demux tickets now count as its demux.
- **golay-demux and ENA downloads count in the empty-ingest proof (#1070).** A finished
  golay-demux whose barcode roster lists a prep_sample with no reads shows it empty, as
  bcl-convert does, so its read-mask ends `no_data` instead of failing. A newer
  golay-demux that failed, was cancelled or has not finished, or a newer
  download-ena-study for its pool in any state, now overrides an older `no_data`, as a
  newer per-sample or bcl-convert ingest already did: the prep_sample is no longer
  proven empty, and unless it is an expected-empty control its read-mask fails
  `bad_input` rather than ending `no_data`.
- **The pool completion route's docstring names its real read gate (#1070).** The run's
  creator or a wet_lab_admin+ may read it, and the response holds counts, not rows.

### Added

- **`GET /reference` filters by `name` and `version` (#1088).** An exact match on each; the two
  together select at most one reference.
- **`qiita-admin reference list` (#1088).** Lists references with their `reference_idx`,
  filtered by `--host`, `--active`, `--name` and `--version`, for the operator commands that
  take the idx.

### Changed

- **Messages an ordinary user can read name a reference by name and version (#1088).** A
  refusal or failure reason of a workflow open to the `user` role (amplicon, fastq-to-parquet,
  long-read-assembly, sylph-profile), and an error from a route the role reaches (the
  reference read routes, `POST /exported-feature`, the SynDNA read-count read, the redrive of
  a placement ticket) say `reference <name> <version>` where they said
  `reference <reference_idx>`. The sylph-profile and long-read-assembly refusals that named a
  sylph database or krepp build by its `reference_index_idx` name the build's reference instead.
- **The `qiita` CLI names a reference by its name and version, never its `reference_idx`
  (#1088).** Each flag that took a `reference_idx` now takes `NAME VERSION`:
  `--reference` (`reference export`, `reference derivation`, `reference exclusion list`,
  `reference host-contig-flag list`, `submit-align-pool`), `--source-reference`
  (`reference derive-host`, `reference derive-genome-subset`), `--host-rype-reference`,
  `--host-minimap2-reference` (`submit-host-filter-pool`, `submit-block-mask-pool`) and
  `--syndna-reference` (`submit-host-filter-pool`). `qiita reference load` always takes
  `--name` and `--version`; `--resume` loads into the existing reference of that name and
  version, replacing `--reference-idx`. Answers print each `reference_idx` or
  `*_reference_idx` key without its `_idx`, holding `{name, version}` (`null` for a deleted
  reference), and a
  reference row printed by `reference list` drops its `reference_idx`. `reference export`
  names its files `<name>_<version>.<genome_idx>.{fasta.gz|parquet}`, with `%` and `_` in the
  name written `%25` and `%5F` so that two references never share a file name (on a
  case-insensitive filesystem, names differing only in case still do).
  `ticket submit --context-json` and `--then-context-json` take a reference as
  `"<key>_reference": {"name": …, "version": …}`, the form `ticket status` prints, and send
  `<key>_reference_idx`; `--scope-target-json` takes
  `{"kind": "reference", "reference": {"name": …, "version": …}}` and sends `reference_idx`.
  An error body prints the same way, and a reference whose name cannot be looked up prints as
  "(could not look up the reference's name)". `qiita-admin` and the REST routes keep `reference_idx`.

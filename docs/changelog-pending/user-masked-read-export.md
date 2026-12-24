### Added

- **`qiita mask export`: any signed-in user exports the masked reads they may read
  (#1095).** The prep_samples are named by public handles: `--study QS<n>`,
  `--biosample QB<n>` (repeatable) and `--run <instrument_run_id>`, which covers every
  pool on the run. Several names intersect, and at least one is required. Each processed
  prep_sample whose biosample accession can name a file is written to its own
  `<biosample_accession>.<QM…>` file set, in parquet or fastq, and the output
  directory's manifest records each file's `QM`, `QL`, accession and mask handle; one
  whose accession cannot is left out (`no_usable_accession`). Access follows the read rule at `viewer`:
  a grant or a public default admits the caller, a prep_sample is kept when a study
  that it links to admits them, and a name that is unknown, or that the caller may
  not read, is reported as not found, the two alike, as is a run with no prep_sample
  that the caller may read other than retired or ENA-flagged ones. Two routes serve
  it, both under the `read_masked:export` scope: `GET /read-masked/export` returns the
  roster, naming each prep_sample by its `QL` and its biosample's `QB` and accession, and
  each one that it lists for export also by its `QM` and its mask's `QP`, which it mints on
  read, all or none. A roster read publishes them, so each mask that it resolves such a
  prep_sample to can no longer have its settings edited. The roster's size limit counts only the
  prep_samples the caller may read.
  `POST /read-masked/export/ticket` signs a DoGet ticket for one `QM`, and answers 404
  for a `QM` that the caller may not read, as for an unknown one. When its masking has
  not finished or was withdrawn, the 409 says which. Messages name a prep_sample
  as `QL<n> (QB<n>, <accession>)`, never by its idx. An output directory holding a
  file that its manifest does not record is refused before anything is minted.
- **A public handle for every prep_sample, `QL<n>` (#1095).** A biosample's `QB` cannot
  tell its prep_samples apart. `qiita.exported_prep_sample` mints a `QL` when a
  prep_sample is created, and the migration backfills one for each existing prep_sample.
  Deleting a prep_sample retires its handle, which keeps the biosample's `QB` and
  accession, so a published `QL` still says what it named. A soft-retired prep_sample
  keeps its live handle. The masked-read export's roster, messages and manifest carry
  it.
- **The `read_masked:export` scope (#1095),** on every human role and on no service
  account. A token minted before a role carried it is refused with the stale-token
  marker; log in again or mint a new token.

### Removed

- **`qiita-admin masked-read-export` and its routes (#1095).** System and wet-lab admins
  use `qiita mask export`; the read rule admits them on every study. Gone with it:
  `GET /admin/sequenced-pool/{idx}/masked-read-export`,
  `POST /admin/masked-read-export/ticket`, `POST /exported-identifier/mask`,
  `POST /exported-processing/mask` (the roster mints those handles now), and the
  `admin:masked_read_export` scope. A token that still carries the scope keeps working;
  the scope is ignored. The `--sequenced-pool-idx` option is gone: name the run instead.
  Files of the earlier `<accession>.<run>.<pool>.<prep_sample>` naming are no longer
  recognized or replaced; an export leaves them in place. An exported parquet no longer
  carries `mask_idx`, `prep_sample_idx` or `sequence_idx`: only `read_id` and the
  sequences and qualities.

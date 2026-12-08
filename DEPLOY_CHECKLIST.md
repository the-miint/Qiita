# Deploy checklist

Operator-facing deploy instructions — **not** a "what changed" log (that's the changelog, see [`CHANGELOG.md`](CHANGELOG.md); the git log is the authoritative record). `## Pending deploy` is the single consolidated checklist for the next deploy; past deploys are archived one file each under [`docs/deploy-archive/`](docs/deploy-archive/).

- **Deploying?** Follow [`docs/runbooks/redeploy.md`](docs/runbooks/redeploy.md) — it is the source of truth for the procedure (bucket order, `[admin]`/`[operator]` labels, the migration guard, archiving).
- **Adding to a PR?** Fold your operator steps into the `## Pending deploy` buckets with `/deploy-note`; don't add a standalone entry. The authoring rules are in CLAUDE.md ("Operator-facing changes").

Substitute your host's FQDN for the `qiita-miint.ucsd.edu` examples and `<scratch>` for the scratch root chosen at first deploy.

---

## Pending deploy

Everything merged but not yet deployed, folded in by each PR as it merges. Run buckets 1→6 in order; buckets 1–3 must precede the bucket-4 restart, and bucket 6 (irreversible cleanup — anything that burns the rollback path) must not run until bucket 5 is green. Each step carries its source `(#N)` tag.

### 1. Env vars — set BEFORE the deploy (most are `from_env()` fail-fast; a missing one keeps the unit down)

_None yet._

### 2. One-time host setup

- `[operator]` **Before `make migrate`, record the studies the bucket-3 migration deletes:** the
  empty studies that failed ENA imports left, which have been `public` since the last deploy.
  This runs the migration's own definition of them, read-only. Keep the output: their `QS`
  handles stop resolving. (#930)
  ```bash
  # [operator] in the pulled checkout; DATABASE_URL set as in docs/runbooks/redeploy.md (migrate step)
  cd ~/qiita-miint/qiita-control-plane
  sed -n '/^CREATE OR REPLACE VIEW qiita.empty_ena_imported_study AS$/,/;$/p' db/migrations/20261207000000_delete_empty_ena_imported_studies.sql | sed 1d | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
  ```

### 3. Migrations

- `20261207000000_delete_empty_ena_imported_studies` adds the view `qiita.empty_ena_imported_study`
  and deletes every study it lists: one an ENA import created, with no biosample or prep_sample
  link, work ticket, tag or child study, and no import of it still running. Each goes with its `QS` handle, grants and
  study-local fields; the import items that named it keep their state, lose the `study_idx`, and
  say so in their reason. It restates `qiita.exported_entity`'s table comment, which said no
  handle is ever deleted. Deleting is irreversible; its down step drops the view and puts the
  old comment back.
  `dbmate` applies it. (#930)
- `20261207000001_principal_must_be_user_shared_lock` replaces `qiita.tg_principal_must_be_user`
  so it takes its per-principal advisory lock shared: two writes naming the same user as a
  study or biosample owner or PI no longer wait on each other, and a `qiita.user` delete still
  waits on both. No row changes. `dbmate` applies it. (#930)
- `20261207000002_prep_sample_data_type_metric` adds `qiita.prep_sample_data_type_metric`, empty,
  one row per `data_type` QC check. `dbmate` applies it; there is nothing to backfill. (#912)
- `20261207000003_sequenced_sample_reads_source.sql`: two nullable columns on `qiita.sequenced_sample`; plain `make migrate`, no setup. (#966)
- `[operator]` (#985) Run `make migrate` — adds `20261207000004_host_contig_flag`, `20261207000005_reference_derivation` and `20261207000006_host_filter_profile_change`: three new, empty tables (contig flags, reference derivations with their flag snapshot, and the host-filter profile change history). No out-of-band setup; applies with the standard migrate step.
- `20261208000000_control_source_field.sql` — plain `make migrate`, no out-of-band
  setup. Inserts the `control_source` global biosample field (text, admin tier, not
  required); it fails if a `control_source` field already exists. (#N)

### 4. Deploy

- The new `verify-data-type` 1.0.0 workflow reaches `qiita.action` through `qiita-admin actions
  sync` in `activate.sh`, and `deploy/build-sifs.sh` in `activate.sh` builds its
  `hmmer-3.4-rfam-15.1-rrna.sif`. (#912)

### 5. Verify

- `[operator]` (#985) `make verify-deploy`'s action list shows `host-reference-derive` 1.0.0.
- `make verify-deploy` prints a new `probe/sra-from-compute` row: a compute node's HEAD of `https://sra-pub-run-odp.s3.amazonaws.com`. Red means every ENA-import run is downloaded from ENA instead of SRA (imports still land); open outbound HTTPS from the compute nodes to that host. (#966)
- `verify-data-type` is registered and enabled (expect one row, `1.0.0`, `t`):
  ```bash
  psql "$DATABASE_URL" -tAc "SELECT version, enabled FROM qiita.action WHERE action_id = 'verify-data-type'"
  ```
  (#912)

### 6. After the deploy verifies green

- `[operator]` **Re-run the empty-ENA-study migration's idempotent `migrate:up` block** right after
  the restart, for a study that an import on the old build left empty between `make migrate` and
  the restart, or that an import still running at `make migrate` (which the migration skips)
  left empty when it failed. Then expect 0. (#930)
  ```bash
  # [operator] in the pulled checkout; DATABASE_URL set as in docs/runbooks/redeploy.md (migrate step)
  cd ~/qiita-miint/qiita-control-plane
  sed -n '/^-- migrate:up/,/^-- migrate:down/p' db/migrations/20261207000000_delete_empty_ena_imported_studies.sql | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
  psql "$DATABASE_URL" -tAc "SELECT count(*) FROM qiita.empty_ena_imported_study"
  ```
- `[operator]` (#985) EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0, by `docs/runbooks/host-index-rebuild.md`: flag `chrEBV` and `HG02738#2#JBJXQK010000057.1` (step 2), `qiita reference derive-host` v1.1 (step 3), and verify it (step 4).
- `[operator]` (#985) Once the derived reference is `active`: repoint the human illumina profile at it (step 5); for each active mask naming the old builds, `qiita-admin host-filter-profile mask-successor` (step 6); then `qiita-admin output-equivalence open mask <old> <successor>` and `decide … --verdict similar`, citing the data check that found no stored reads affected (step 7). No re-mask and no deprecation.

- `[operator]` **Fill the lake's `genome_idx` in `assembly_membership` and `bin_quality` from
  Postgres** after the restart (the data plane must serve the new `lake_genome_unfilled` /
  `fill_lake_genome_idx` DoActions). The de novo genome map and genome quality now stream from
  the lake and refuse a NULL `genome_idx`; on 2026-12-07 the lake held 182,885 such
  `assembly_membership` MAG/LCG rows and 5,328 such `bin_quality` rows, all in the same 52 runs.
  Dry run first: the `runs Postgres cannot fill whole` line should read 0 (a run listed there
  is left out, with its reason: `unstamped`, which `backfill assembly-genome` stamps before a
  rerun; `unstamped, ENA-flagged`, which that backfill skips; `absent from Postgres`; or
  `scores without a subject`, which needs the run's lake rows changed). Then `--execute`: the `runs
  with NULL genome_idx left in the lake` line, which it prints from a fresh read after the fill,
  should read 0. Run as the control plane's service user, whose writes under
  `PATH_SCRATCH/staging` the data plane already reads. (#1007)
  ```bash
  # [operator] in the pulled checkout
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
    /home/qiita/qiita-miint/qiita-control-plane/.venv/bin/qiita-admin backfill lake-genome'
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
    /home/qiita/qiita-miint/qiita-control-plane/.venv/bin/qiita-admin backfill lake-genome --execute'
  ```

- `[operator]` **Fill the lake's new `feature_genome` mirror from Postgres** after the restart
  (the data plane must serve the new `sync_feature_genome` DoAction). The reference genome map
  now streams from the lake and the client refuses it unless it holds the pair count and
  checksum Postgres holds, so until this has run every `qiita feature-table build` that reads a
  reference genome map with at least one pair is refused (the server-side build job reads
  Postgres, so it is not refused); on 2026-12-07 `qiita.feature_genome` held 298,423 rows. Dry
  run first, then `--execute`, then expect the `mirror rows after replace` line to equal the
  `qiita.feature_genome rows` line. Each later reference load ends by replacing it (the new
  `sync-feature-genome` workflow step). (#1007)
  ```bash
  # [operator] in the pulled checkout
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
    /home/qiita/qiita-miint/qiita-control-plane/.venv/bin/qiita-admin reference feature-genome-sync'
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
    /home/qiita/qiita-miint/qiita-control-plane/.venv/bin/qiita-admin reference feature-genome-sync --execute'
  ```

### Notes (no host action)

- New route `POST /api/v1/biosample/presubmit-preflight` (wet_lab_admin, with
  `biosample:write`, `study:read` and `study:write`) and its CLI command
  `qiita run-preflight presubmit`: they link control biosamples to studies, create
  biosamples for controls that have none, and return the preflight with their export
  ids written in. The JSON body carries the preflight base64-encoded, so nginx's
  default 1 MiB request limit on REST locations applies (the largest of the 51
  preflights stored on 2026-12-04 was 520,192 bytes, about 694 KB once
  encoded). (#N)
- The bulk biosample import route now requires `columns` and answers 409 with a pre-approval report until the request carries the report's `approval_code`. `qiita biosample bulk-create` handles this; any other API client must send the file again with that code, unless the report is empty, in which case the file imports on the first request. A request is also limited to 200 columns, and every row must share one `global_internal_names` setting (#1003).
- (#985) Host references: contigs can be flagged not-host (`qiita-admin reference host-contig-flag`), a host reference derived without them (`qiita reference derive-host`, the new `host-reference-derive` workflow, synced by the usual `qiita-admin actions sync`), a host-filter profile repointed through `qiita-admin host-filter-profile repoint` (PATCH `/host-filter-profile/{idx}`, `mask_definition:lifecycle`) rather than a SQL `UPDATE`, and an existing mask given its successor on the repointed builds without a submission (`qiita-admin host-filter-profile mask-successor`, POST `/mask-definition/{idx}/successor`, `mask_definition:lifecycle`). Procedure, including the EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0: `docs/runbooks/host-index-rebuild.md`. No new scopes; the PAT that runs it needs `reference:read`, `reference:write`, `reference:exclusion:write` and `mask_definition:lifecycle`.
- (#985) `DELETE /reference/{idx}` now also refuses (`409`, even with `force`) a reference that a reference was derived from, that a host-filter profile points at, or that a profile's change history names.
- (#966) `download-ena-study` 1.0.0 gains an optional `download_source` (edited in place) through the normal `qiita-admin actions sync`: each run now downloads from NCBI's SRA first and ENA second, and its source shows in `GET /ena-import-batch/{idx}` (`reads_source`, `download_integrity_check` per run) and on the digest row. A ticket's `action_context` can set `download_source` to `ena` to keep the old path. The staged miint needs `read_sra` raising a fetch failure's status in `status_code` (duckdb-miint `9acdaee` or later; `9f4d6cd774`, the build staged on the deploy host, has it). Setting `MIINT_ENA_PORTAL_URL_BASE` in `compute-orchestrator.env` does not make jobs skip SRA: nothing forwards it into a SLURM job's environment, which is where `ingest_ena_reads` reads it, so on the cluster every run still tries SRA first.
- (#930) `POST /api/v1/study` and `PATCH /api/v1/study/{study_idx}` answer 409 when the accession
  or `study_idx` they name is held by a study another transaction has not committed, most often
  an ENA import creating it, and the wait passes 3 s; they used to wait and fail with a 500 after
  10 s. The detail says another transaction holds it; if that import rolls back, the same request
  then succeeds.
- (#1007) **The control plane and data plane go out together.** The new
  `POST /api/v1/assembly/{processing_idx}/placement/doget` signs a
  `placement_genome_candidate` DoGet ticket, and that surface joins the data plane's
  `ALLOWED_TABLES` in the same change. A data plane that predates it refuses the ticket
  (`unknown table`), so `qiita feature-table build --denovo-alignment-idx … --tree`
  fails; every other route, `placement-run/current`
  included, is unaffected. The standard `redeploy.md` restarts both, so this is an ordering
  fact rather than a step.
- (#1007) `GET /api/v1/reference/{reference_idx}/genome-map/parquet` is removed: a
  `qiita feature-table build` from an older client fails on it until the client is upgraded.
  The four reference-load workflows (`reference-add`, `local-reference-add`,
  `host-reference-add`, `local-host-reference-add`) gain a last `sync-feature-genome` step,
  which the deploy's `qiita-admin actions sync` (`redeploy.md`) picks up; a load whose sync
  fails still succeeds, and `qiita-admin reference feature-genome-sync --execute` reconciles the
  mirror.
- (#1007) `GET /api/v1/assembly/{prep_sample_idx}/{processing_idx}/membership/parquet` is
  removed: a `qiita assembly export` from an older client fails on it until the client is
  upgraded. The new client streams the rows as the `assembly_membership` DoGet, which, like
  `placement_genome_candidate`, a data plane that predates it refuses.
- (#1007) `GET /api/v1/assembly/{prep_sample_idx}/{processing_idx}/genome-map/parquet` and
  `.../genome-quality/parquet` are removed: a `qiita feature-table build --denovo-alignment-idx`
  from an older client fails on them until the client is upgraded. The new client streams the
  `assembly_genome_map` and `bin_quality` DoGets that `POST .../genome-map/doget` signs; a data
  plane that predates `assembly_genome_map` refuses its ticket. A run whose lake rows still
  carry a NULL `genome_idx` is refused by the new client until the bucket-6 `backfill
  lake-genome` step has run.


## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

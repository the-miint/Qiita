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

- [admin] (#1039) Confirm the control-plane database runs Postgres 16 or later: `SHOW server_version_num` must be ≥ `160000`. On an older server every `DELETE /reference/{reference_idx}` fails (`pg_input_is_valid` does not exist).

### 3. Migrations

- `20261214120000_reference_derivation_genome_subset.sql`: `reference_derivation.method` admits
  `genome_subset`, and `qiita.reference_derivation_to_genome` holds a genome-subset derivation's
  genomes. Plain `make migrate`. (#1074)
- `20261216000000_add_qiita_sample_type_terms.sql`: adds terms to the `Qiita Sample Type`
  terminology and sets its version to `2026-12-14`; it aborts if one of the terms already
  exists or the version is not `2026-08-27`. Plain `make migrate`. (#1079)
- `[operator]` (#1037) Run `make migrate` — adds `20261216120000_sequenced_sample_fastq_md5_skipped`: `download_integrity_check` may hold `fastq_md5_skipped` (ENA runs only); replaces two CHECKs, no row changes, no out-of-band setup.
- `[operator]` (#feat/user-masked-read-export) Run `make migrate` — adds `20261216200000_exported_prep_sample`: the `QL<n>` prep_sample handle table and its mint trigger, plus a backfill of one row per existing prep_sample in the same transaction. Inserts into `prep_sample` wait until it commits, and it rolls back whole if any prep_sample is left without a handle. No out-of-band setup.

### 4. Deploy

- `deploy/build-sifs.sh` in `activate.sh` builds `assembly-placement-jest-0.4.13.sif`, which
  `assembly-placement` 1.0.0, `long-read-assembly` 1.0.3 and `reference-index-register` 1.0.0
  now name. From the restart until bucket 5's build is active, `contig_place` refuses the
  active `w43_r0-25` (registered without JEST 0.4's nulls), so a placement in that window
  fails before it places. A ticket is fixed to its reference's active build before its first
  step, and every redrive reads that build back
  ([reference-data](docs/architecture/reference-data.md#krepp-placement-index-builds)), so a
  long-read-assembly 1.0.3 ticket started before bucket 5's activation fails at
  `contig_place` however long it runs: start the deploy with none running, and submit none
  until the new build is active. (#1047)
- `[admin]` (#1076) **Every data plane runs this build before jobs resume.** Native jobs, the control plane and the CLIs now fail a DoGet stream that does not end with the data plane's row count, which a data plane on the previous build does not send. If `QIITA_DATA_PLANE_PEERS` in `/etc/qiita/data-plane.env` names other hosts, deploy this build to them in the same window, since `activate.sh` does not restart peers. A ticket that runs between the checkout update (step 1 of `make redeploy`) and the deploy's verify can fail the same way, in a native job or in the control plane, which `activate.sh` restarts before the data plane. In that window an `estimate_feature_table` job on this build can also get a 422 from the reference DoGet ticket route of a control plane still on the previous build, which refuses the request's new `columns` field. After the deploy verifies, list failed tickets with `qiita ticket list --state failed --all --limit 500`. The listing is newest ticket first, not ordered by `updated_at`, so if its `truncated` field is true, narrow it (`--action-id`, `--sequenced-pool-idx`) until it is not. Re-run each listed ticket whose `updated_at` falls between the pull and the verify with `qiita ticket run <work_ticket_idx>`. A `qiita` or `qiita-admin` installed after this merges fails against a deploy still on the previous build: its exports and builds fail on the missing row count, and `qiita feature-table` gets the same 422 from the reference ticket route. One installed before keeps working after the deploy (an old client reads the row-count batch as zero more rows).

### 5. Verify

- `[admin]` (#1037) The compute-readiness rows that verify-deploy prints (run by `sudo make redeploy`, or on its own as `sudo make verify-deploy QIITA_HOSTNAME=<fqdn>`) include `miint-ena-md5-skip-warning=ok`: the staged miint has duckdb-miint#536, whose md5-skip warning `ingest_ena_reads` reads to record a run `fastq_md5_skipped`. The staged build must also descend from duckdb-miint#556's merge commit `75fdf23f91` (a `PAIRED` run whose second FASTQ is empty is read as single-end, and its skipped md5 now warns); no readiness row checks that. Print the staged build: `sudo -u qiita-orch bash -c 'set -a; source /etc/qiita/compute-orchestrator.env; set +a; exec /opt/qiita/compute-orchestrator/.venv/bin/python -c "import duckdb; from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql; c = duckdb.connect(config=miint_connect_config()); c.execute(miint_load_sql()); print(c.execute(\"SELECT miint_version()\").fetchone()[0])"'`, then, from any machine with `gh`, `gh api repos/the-miint/duckdb-miint/compare/75fdf23f91...<that sha> --jq .status` must print `ahead` or `identical` (the mirror build `e05509280f` prints `ahead`; `6f8c746c48` prints `behind`). If it prints `behind` or `diverged`, run the redeploy again with `FORCE_STAGE_MIINT=1` ([redeploy.md](docs/runbooks/redeploy.md)).
- `[operator]` (#1047) **Register the new build, then activate it**
  (`docs/runbooks/krepp-index.md` §2–3). Registration now runs three steps: the checks, the
  `jest_nulls` step in the JEST image (two nulls; `jest_nulls.sh` has the time measured for this tree),
  and the sealing. `from_build_label` makes the new folder from `w43_r0-25` (index
  hard-linked, `labelled.nwk` copied):
  ```bash
  qiita ticket submit --action-id reference-index-register --action-version 1.0.0 \
    --scope-target-json '{"kind": "reference", "reference_idx": 18}' --context-json '{"build_label": "w43_r0-25-j0413", "from_build_label": "w43_r0-25"}'
  # then reference-index-activate with the new row's reference_index_idx; w43_r0-25 becomes retired
  ```
  Its row's `params.jest_null_trials` is `10000000` and `params.jest_version` is `0.4.13`.
  Sealing makes the new build's files `0440`; its index files are `w43_r0-25`'s (hard links),
  so theirs become `0440` too. The image check:
  `cd /tmp && sudo -u qiita-orch apptainer exec --no-home "$PATH_DERIVED/images/assembly-placement-jest-0.4.13.sif" cat /opt/qiita/jest.pins`
  prints `Version: 0.4.13`.
- `[operator]` (#1074) `make verify-deploy`'s action list shows `reference-genome-subset-derive`
  1.0.0.
- `[admin]` (#1074) **Derive web-of-life 3-rc4's 95% ANI reference from reference 18 and build its
  sylph database.** The genome list is the first column of the release's 95% ANI taxonomy file,
  less the `.fna.gz` suffix (95,255 genomes):
  ```bash
  curl -fsS https://ftp.microbio.me/wol3/wol3_rc4_ftp/databases/sylph/wol3_rc4_95ani/wol3_rc4_ani95_taxonomy.tsv \
    | cut -f1 | sed 's/\.fna\.gz$//' > ani95.txt
  qiita reference derive-genome-subset --source-reference-idx 18 --name web-of-life \
    --version 3-rc4-ani95 --genome-source genbank --genome-list ani95.txt
  # once the derived reference is active, with its reference_idx:
  qiita ticket submit --action-id build-sylph-index --action-version 1.0.0 \
    --scope-target-json '{"kind": "reference", "reference_idx": <derived>}'
  ```
  `qiita reference derivation --reference-idx <derived>` reports 95255 kept genomes. Once its
  sylph database is registered, profile prep_sample 30438 under mask 11 against it:
  ```bash
  qiita ticket submit --action-id sylph-profile --action-version 1.0.0 --prep-sample-idx 30438 \
    --context-json '{"sylph_mask_idx": 11, "sylph_reference_idx": <derived>}'
  ```
  The ticket ends `completed` with rows in the lake `sylph_profile` table, or `no_data` when
  sylph reports no genome. To compare its genomes with the public database's, profile the same
  reads against `wol3_rc4_ani95.syl2db` in DuckDB with miint loaded
  ([`sylph_profile`](https://the-miint.github.io/duckdb-miint/profiling/#sylph_profile)), at
  the ticket's `estimate_unknown`:
  ```bash
  curl -fsSO https://ftp.microbio.me/wol3/wol3_rc4_ftp/databases/sylph/wol3_rc4_95ani/wol3_rc4_ani95.syl2db
  # 30438's public handles, in psql:
  #   SELECT ee.export_entity_id AS qb, eps.export_prep_sample_id AS ql
  #     FROM qiita.prep_sample ps
  #     JOIN qiita.exported_entity ee ON ee.biosample_idx = ps.biosample_idx
  #     JOIN qiita.exported_prep_sample eps
  #       ON eps.prep_sample_idx = ps.idx AND NOT eps.retired
  #    WHERE ps.idx = 30438;
  # Then, as a wet_lab_admin or system_admin after a fresh `qiita login`, export that
  # biosample's prep_samples processed in mask 11's group. The export publishes a QP
  # for each group member that one of them resolves to, which locks that member's
  # settings.
  qiita mask export --biosample <qb> --mask-idx 11 \
    --format parquet --output-dir ani95-compare --data-plane-url <url> --allow-partial
  # 30438's file is the manifest entry carrying its QL; that entry's
  # export_processing_id should be mask 11's QP.
  jq -r --arg ql <ql> '.files | to_entries[]
    | select(.value.export_prep_sample_id == $ql) | .key' \
    ani95-compare/masked-read-export.manifest.json
  duckdb -c "LOAD miint; CREATE TABLE reads AS SELECT read_id, sequence1, sequence2
    FROM 'ani95-compare/<the file name jq printed>';
    SELECT genome_name FROM sylph_profile('reads', 'wol3_rc4_ani95.syl2db',
    estimate_unknown := true) ORDER BY 1"
  ```
  The ticket's genomes are its `qiita_lake.sylph_profile` rows (`make lake-shell`:
  `SELECT genome_idx FROM qiita_lake.sylph_profile WHERE prep_sample_idx = 30438 AND
  processing_idx = <the ticket's>`). Each is named in the public database by its
  `qiita.genome.source_id`, perhaps with the `.fna.gz` the release's file names carry. The two
  sets should match.
- `[operator]` (#feat/user-masked-read-export) After a fresh `qiita login` as a wet_lab_admin or system_admin (a token minted before this deploy lacks `read_masked:export`, and a run is `missing` to an account that can read none of its prep_samples), `qiita mask export --run <a recent instrument_run_id> --mask-idx <M> --allow-partial --output-dir /tmp/mask-export-check --data-plane-url grpc+tls://<fqdn>:443` writes at least one `<accession>.QM<n>` file: the new roster and ticket routes, end to end. Pick `<M>` from the masks already published (`SELECT DISTINCT mask_idx FROM qiita.exported_processing WHERE mask_idx IS NOT NULL AND NOT retired`): the export publishes a `QP` for each mask of `<M>`'s group that the run's prep_samples resolve to, which locks that mask's settings. Remove `/tmp/mask-export-check` after.

### 6. After the deploy verifies green

- `[operator]` (#1047) **Re-place every assembly run with JEST 0.4.13 on `w43_r0-25-j0413`**:
  `qiita-admin backfill assembly-placement`, then `--execute`, re-run until nothing is writable
  (`docs/runbooks/krepp-index.md` §4). Each node copies the new build (186 GB) on its first
  placement, since it is another folder. Remove `w43_r0-25` (§5) once no ticket fixed to it
  is running.
- `[admin]` (#1077) **Only on a rollback past this deploy, not a step of it: remove the
  durable staged reads written as parts first.** The earlier code's retry skip, `golay_demux`
  rewrite and staged-read reap fail on a parts directory. With no read-storage or read-mask
  ticket in flight, on a cluster node that mounts `<scratch>`, remove them as the SLURM job
  user (`qiita-job`), which wrote them; a mask falls back to the lake for a removed copy:
  ```bash
  sudo -u qiita-job find <scratch>/staging/reads -mindepth 2 -maxdepth 2 -type d -name 'read.parquet*' -exec rm -rf {} +
  ```

### Notes (no host action)

- (#1039) `DELETE /reference/{reference_idx}` answers `409`, even with `force`, for a reference that an active processing run's or read mask's settings name (an amplicon run's SortMeRNA reference, a mask's host reference), that a deprecated run with an unfinished ticket names, or that a mask of any status names as its SynDNA reference. Deprecating an active run or mask lifts its block; returning one to active, or a settings edit adding a deleted reference, is then refused (`409`). Such a reference was deletable before.
- (#1039) `POST /feature-table` refuses (`409`) amplicon runs over different SortMeRNA references, which it used to merge; a client names one with the `sortmerna_reference` parameter (`{"name", "version"}`). The answer's `parameters` gains a `sortmerna_reference` key (a `{name, version}` object, or `null`), so a client that reads it as flat scalars needs updating.
- (#1070) `GET /sequencing-run/{R}/sequenced-pool/{P}/completion` (and `qiita pool-completion`) counts golay-demux tickets as the pool's demux, and adds ingest counts (`ingest_completed` / `_in_flight` / `_no_data` / `_cancelled` / `_failed` / `_not_submitted`), `ingest_complete` and `samples_processed`. `fully_processed` now means every sequenced_sample ingested and done with its last stage (ingest for an amplicon protocol, host-masking otherwise), no longer demux completed plus masking: it can now be `true` for PacBio, ENA, per-sample-loaded and amplicon pools, and is `false` for a pool where ingest found every sequenced_sample empty. An empty golay-demux barcode is now recorded as masked like an empty bcl-convert well (gate `completed`, zero read counts, a zero per SynDNA insert), and a block-mask plan takes it in, so an empty barcode with an unresolved host refuses the plan, and one with another decision or protocol gets a second mask. A newer ingest that has not finished (a force re-demux, a re-import or another ENA download) turns `fully_processed` off until it ends. A newer download-ena-study for the pool, in any state, voids an older per-sample `no_data`: that prep_sample's read-mask fails `bad_input` instead of ending `no_data`, unless it is an expected-empty control. `demux_state` gains `not_applicable` for a pool loaded without a demux ticket. The golay-demux 1.0.0 description changes in place at the deploy's action sync; no version bump.
- (#1074) `build-sylph-index` 1.0.0's step takes a second staged input, `sylph_genome_path`
  (the genomes a genome-subset derived reference holds; no rows for any other reference),
  synced by the usual `qiita-admin actions sync`. A build of any other reference is unchanged,
  and a ticket dispatched before the deploy gets the file on its redrive.
- (#1074) The rendered nginx config gives `POST /api/v1/reference/{idx}/derive-genome-subset`
  its own body limit, for a genome list larger than nginx's default.
- (#1037) `download_integrity_check` (per run in `GET /ena-import-batch/{idx}`) has a new value, `fastq_md5_skipped`: a run from ENA with a FASTQ miint read without checking its md5, most often because ENA lists no `fastq_md5` for it. Such runs used to read `fastq_md5`; a client that treats that value as "md5-checked" should treat the new one as not. The job reads it from the warning duckdb-miint#536 added, so a staged miint before that build keeps recording `fastq_md5` for them.
- (#1047) `contig_place` hard-links the active krepp build's JEST files from `PATH_DERIVED`
  into its ticket workspace under `PATH_SCRATCH` instead of copying them, so the two must be
  one filesystem (`os.link` fails otherwise). On the deploy host they are (both under
  `/qmounts/qiita_data/working_dir`, one Lustre device).
- (#1047) `reference-index-register` 1.0.0 gains two steps ahead of its sealing step
  (`krepp_index_check`, `jest_nulls`), synced by the usual `qiita-admin actions sync`; a
  registration ticket that ran before the deploy cannot be redriven (its step rows no longer
  match) and is submitted again.
- (#1047) Placements made with JEST 0.3.3 stop being current (`jest_version` and the pre alpha,
  now 0.01, are part of the placement's processing); their rows stay. In those made with
  0.4.13, `placement_genome_filter.pre_p`/`post_p` hold JEST's null percentiles, not p-values.
- (#1077) A prep_sample's durable staged reads (`<scratch>/staging/reads/<prep_sample_idx>/read.parquet`) are now written as a directory of parts. A copy already there as one file still registers, and a pool purge removes either.
- (#feat/user-masked-read-export) `qiita mask export` replaces `qiita-admin masked-read-export`: any signed-in user exports the masked reads of the prep_samples they may read, named by `--study QS<n>`, `--biosample QB<n>` or `--run <instrument_run_id>` (`--sequenced-pool-idx` is gone). Its scope, `read_masked:export`, is on every human role; a token minted before this deploy lacks it, so users `qiita login` again (or mint a new PAT) before their first export, as the stale-token 403 tells them. Removed: `GET /admin/sequenced-pool/{idx}/masked-read-export`, `POST /admin/masked-read-export/ticket`, `POST /exported-identifier/mask`, `POST /exported-processing/mask` and the `admin:masked_read_export` scope; a token still carrying that scope keeps working. New: `GET /read-masked/export`, `POST /read-masked/export/ticket`.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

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

_None yet._

### 3. Migrations

- `[operator]` (#1012) Run `make migrate` — adds `20261209000000_host_contig_flag_mask`: columns on `host_contig_flag` for a flag made by sequence, and a new, empty `host_contig_flag_mask_interval` table. No out-of-band setup.
- `[operator]` (#1021) The same `make migrate` adds `20261210000000_metadata_field_tier_comment`: a new COMMENT on `qiita.metadata_field_tier`, no schema change.
- `[operator]` (#N) The same `make migrate` adds `20261211000000_control_source_field`: inserts the `control_source` global biosample field (text, admin tier, not required); it fails if a `control_source` field already exists. No out-of-band setup.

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

### 5. Verify

- `[operator]` (#1012) `make verify-deploy`'s action list shows `host-reference-derive` 1.1.0. Its sync disables 1.0.0, whose YAML this PR deletes (no ticket ran it).
- `[admin]` (#1016) The compute-readiness rows that verify-deploy prints (run by `sudo make redeploy`, or on its own as `sudo make verify-deploy QIITA_HOSTNAME=<fqdn>`) include `miint-sra-reader-fn=ok`: the staged miint has `read_ncbi_sra_sequences` (mirror build `6f8c746c48` or later), which `download-ena-study` reads SRA runs with.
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

### 6. After the deploy verifies green

- `[operator]` (#1047) **Re-place every assembly run with JEST 0.4.13 on `w43_r0-25-j0413`**:
  `qiita-admin backfill assembly-placement`, then `--execute`, re-run until nothing is writable
  (`docs/runbooks/krepp-index.md` §4). Each node copies the new build (186 GB) on its first
  placement, since it is another folder. Remove `w43_r0-25` (§5) once no ticket fixed to it
  is running.
- `[operator]` (#985) EBV clean-up of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0, by `docs/runbooks/host-index-rebuild.md`: flag `GRCh38#0#chrEBV` and `HG02738#2#JBJXQK010000057.1` by sequence from the source FASTA, with a BED masking HG02738 over `0 25828` (step 2; the members have no accession, so `--accession` cannot name them) (#1012), `qiita reference derive-host` v1.1 (step 3), and verify it, including that HG02738's unmasked part is still host (step 4).
  - (#1026) Step 2's flags were written on reference 6 on 2026-12-10. That day's derive, reference 21 (v1.1), failed in `derive-host-membership` on the 10 s statement timeout and is `failed`. After this deploy, redrive its ticket, `qiita ticket run 18126`: the redrive resets reference 21 from `failed` to `pending` and resumes at `derive-host-membership`, which moves it to `loading`. If `qiita ticket run` answers with an error, or the ticket fails again at the same step, run step 3 again as `--version 1.2` (the name and version are unique, so 1.1 needs reference 21 deleted first, which only `DELETE /api/v1/reference/21` does).
  - (#1027) That redrive, on 2026-12-10 after the #1026 deploy, got past `derive-host-membership`, `reference_mask`, `mint-features` and `write-membership`, then failed in `reference_derive`: reference 6's lake taxonomy repeats identical rows for 11,801 features. After this deploy, redrive it again, `qiita ticket run 18126`; it resumes at `reference_derive`, and that job's step log warns "11801 feature(s) have repeated taxonomy rows in reference 6".
  - (#1046) That redrive, after the #1027 deploy, got past `reference_derive` and failed in `reference_derive_chunks`: DuckDB, capped at 8 GB, ran out of memory three times. This deploy's `actions sync` updates `host-reference-derive` 1.1.0 in place (that step 64 GB and 24 h, `build_rype_index` 8 CPUs and 24 h, the ceiling 48 h). Then redrive it again, `qiita ticket run 18126`; it resumes at `reference_derive_chunks`. The step writes a copy of the kept chunks, 1.40 Tbp of sequence (about 1.4 TB before compression), under the ticket's workspace on `/qmounts/qiita_data/working_dir`, which had 585 TB free on 2026-12-10 (`df -h`).
  - (#1061) That redrive, after the #1046 deploy, failed the same way at 96 GB after 169 minutes, and its 128 GB retry had written no output and spilled 909 GB when it was cancelled: DuckDB was hashing the whole source stream. This deploy needs no step of its own. After it, redrive again, `qiita ticket run 18126` (the ticket is `cancelled`; `run` restarts it). It resumes at `reference_derive_chunks`. Watch its `attempt-<N>/output/` under the path below: a `reference_sequence_chunks.parquet` that stays at 0 bytes while `.duckdb_tmp` grows means the source is being hashed again. The failed and cancelled attempts left their spill under `/qmounts/qiita_data/working_dir/qiita-miint-scratch/ticket/18126/reference_derive_chunks/` (`du -sh`, 2026-12-10: `attempt-0` 211 GB, `attempt-5` 941 GB); remove those two directories once the step completes.
- `[operator]` (#985) Once the derived reference is `active`: repoint the human illumina profile at it (step 5); for each active mask naming the old builds, `qiita-admin host-filter-profile mask-successor` (step 6); then `qiita-admin output-equivalence open mask <old> <successor>` and `decide … --verdict similar`, citing the data check that found no stored reads affected (step 7). No re-mask and no deprecation.

### Notes (no host action)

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
- (#1012) Host contig flags can name a contig by its sequence (`host-contig-flag add --sequence-file F (--contig … | --all-records) [--mask-bed B]`) and mask regions of it with Ns instead of leaving it out; `host-reference-derive` 1.1.0 builds the masked copy as a new feature. POST `/reference/{idx}/host-contig-flag` takes `sequences`, and answers `409` to a re-flag that asks for other masking than the active flag's.
- (#1016) `download-ena-study` 1.0.0 reads SRA runs by accession (`read_ncbi_sra_sequences`) instead of `read_sra` over a built URL; its YAML changed only in the description, and `actions sync` picks that up.
- (#1020) `GET /qc-check/{prep_sample_idx}`'s 404 detail for a missing prep_sample reads `prep_sample N not found` (was `prep_sample_idx N not found`), matching `PATCH /prep-sample/{prep_sample_idx}/retired`.
- New route `POST /api/v1/biosample/presubmit-preflight` (wet_lab_admin, with
  `biosample:write`, `study:read` and `study:write`) and its CLI command
  `qiita run-preflight presubmit`: they link control biosamples to studies, create
  biosamples for controls that have none, and return the preflight with their export
  ids written in. The JSON body carries the preflight base64-encoded, so nginx's
  default 1 MiB request limit on REST locations applies (the largest of the 51
  preflights stored on 2026-12-04 was 520,192 bytes, about 694 KB once
  encoded). (#N)

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

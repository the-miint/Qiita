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

- `[operator]` (#1063) Run `make migrate` — adds `20261212000000_reference_index_sylph_type`: admits `sylph` in the `reference_index.index_type` CHECK. No out-of-band setup.
- `[operator]` (#feat/user-masked-read-export) Run `make migrate` — adds `20261214000000_exported_prep_sample`: the `QL<n>` prep_sample handle table and its mint trigger, plus a backfill of one row per existing prep_sample in the same transaction. Inserts into `prep_sample` wait until it commits, and it rolls back whole if any prep_sample is left without a handle. No out-of-band setup.

### 4. Deploy

_None yet._

### 5. Verify

- `[admin]` (#1063) The compute-readiness rows that verify-deploy prints (run by `sudo make redeploy`, or on its own as `sudo make verify-deploy QIITA_HOSTNAME=<fqdn>`) include `miint-sylph-build-fn=ok`: the staged miint has `sylph_index_create`, which `build-sylph-index` builds with. A `fail` there means restaging a miint build that has it; which mirror build first carries it has not been checked (a local `445de8fa0e` build has it).
- `[operator]` (#1063) `make verify-deploy`'s action list shows `build-sylph-index` 1.0.0.
- `[operator]` (#feat/user-masked-read-export) After a fresh `qiita login` as a wet_lab_admin or system_admin (a token minted before this deploy lacks `read_masked:export`, and a run is `missing` to an account that can read none of its prep_samples), `qiita mask export --run <a recent instrument_run_id> --mask-idx <M> --allow-partial --output-dir /tmp/mask-export-check --data-plane-url grpc+tls://<fqdn>:443` writes at least one `<accession>.QM<n>` file: the new roster and ticket routes, end to end. Remove `/tmp/mask-export-check` after.

### 6. After the deploy verifies green

- `[admin]` (#1063) Build WoL3's sylph database: `qiita ticket submit --action-id build-sylph-index --action-version 1.0.0 --scope-target-json '{"kind": "reference", "reference_idx": <WoL3>}'` (system_admin). It writes `PATH_DERIVED/references/<WoL3>/sylph/<work_ticket_idx>.syl2db` and a `reference_index` row of type `sylph`. Its memory and runtime on WoL3 are not measured; the step asks for 64 GB and 24 h, ceiling 256 GB and 48 h.

### Notes (no host action)

- (#1062) `POST /sequencing-run/{R}/sequenced-pool/{P}/sequenced-sample` and `PATCH /sequenced-sample/{idx}` answer `422` to an `ena_run_accession` that is not a run accession (`SRR`/`ERR`/`DRR` followed by digits). Rows already stored are not touched.
- (#feat/user-masked-read-export) `qiita mask export` replaces `qiita-admin masked-read-export`: any signed-in user exports the masked reads of the prep_samples they may read, named by `--study QS<n>`, `--biosample QB<n>` or `--run <instrument_run_id>` (`--sequenced-pool-idx` is gone). Its scope, `read_masked:export`, is on every human role; a token minted before this deploy lacks it, so users `qiita login` again (or mint a new PAT) before their first export, as the stale-token 403 tells them. Removed: `GET /admin/sequenced-pool/{idx}/masked-read-export`, `POST /admin/masked-read-export/ticket`, `POST /exported-identifier/mask`, `POST /exported-processing/mask` and the `admin:masked_read_export` scope; a token still carrying that scope keeps working. New: `GET /read-masked/export`, `POST /read-masked/export/ticket`.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

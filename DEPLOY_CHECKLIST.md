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

- `[admin]` Optional, not needed for this deploy: once the cluster admins have created
  `/scratch/qiita-miint` on every compute node, writable by the SLURM job user, set
  `PATH_NODE_LOCAL` in `/etc/qiita/compute-orchestrator.env` (absolute; the orchestrator refuses a
  relative one at boot) and restart the orchestrator. It turns on the node cache; no workflow
  reads through it in this deploy. (#937)
  ```bash
  sudo bash -c 'grep -q "^PATH_NODE_LOCAL=" /etc/qiita/compute-orchestrator.env || echo "PATH_NODE_LOCAL=/scratch/qiita-miint" >> /etc/qiita/compute-orchestrator.env'
  ```

### 3. Migrations

- `20261123000000_krepp_index_lifecycle` adds `state` (existing rows `active`) to `qiita.reference_index`, admits `krepp` in its `index_type` CHECK with a one-active-krepp-build-per-reference unique index and CHECKs that keep every non-krepp row `active` and every krepp row's `fs_path` relative (no existing row can fail them), and adds a nullable `reference_index_idx` to `qiita.work_ticket`; no other row changes. `dbmate` applies it. (#937)
- `20261118000100_prep_sample_data_type_metric` adds `qiita.prep_sample_data_type_metric`, empty,
  one row per `data_type` QC check with FKs to `qiita.reference`. `dbmate` applies it; there is
  nothing to backfill. (#912)

### 4. Deploy

- The new `verify-data-type` 1.0.0 workflow reaches `qiita.action` through `qiita-admin actions
  sync` in `activate.sh`. It is native-only, so no SIF is built. (#912)

### 5. Verify

- `[operator]` (#937) `make verify-deploy`'s action list shows `reference-index-register` 1.0.0 and `reference-index-activate` 1.0.0, and its compute-readiness report has a `probe/node-cache` row reading `skip` (`PATH_NODE_LOCAL` unset) or `pass`.
- `verify-data-type` is registered and enabled (expect one row, `1.0.0`, `t`):
  ```bash
  psql "$DATABASE_URL" -tAc "SELECT version, enabled FROM qiita.action WHERE action_id = 'verify-data-type'"
  ```
  (#912)

### 6. After the deploy verifies green

- `[operator]` **Load the four rRNA marker references `verify-data-type` classifies against**, and
  keep their `reference_idx` values for the submit context. Files, versions and commands are in
  [`docs/runbooks/verify-data-type.md`](docs/runbooks/verify-data-type.md). The deploy does not
  depend on this; no ticket is chained to the workflow. (#912)

### Notes (no host action)

- (#937) krepp index builds: `reference-index-register` and `reference-index-activate` 1.0.0 arrive through the usual `qiita-admin actions sync`; `qiita-admin krepp-index remove`; procedure in `docs/runbooks/krepp-index.md`. No workflow places contigs with a build. New route `POST /api/v1/reference/{idx}/index/{reference_index_idx}/remove` (`reference:delete`); `GET /api/v1/reference/{idx}/index` rows gain `state`; `DELETE /api/v1/reference/{idx}` returns 409 while the reference has a krepp build not yet removed, even with `force`; `POST /api/v1/work-ticket/{idx}/run` returns 409 for a ticket whose krepp build was removed. compute-readiness gains a `node-cache` row, which fails when `PATH_NODE_LOCAL` is set but not a writable directory on the probe's node and skips when it is unset.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

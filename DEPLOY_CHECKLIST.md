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

- `[operator]` **Before `make migrate`, record the studies the bucket-3 migration deletes:** the
  empty studies that failed ENA imports left, which have been `public` since the last deploy.
  This runs the migration's own definition of them, read-only. Keep the output: their `QS`
  handles stop resolving. (#930)
  ```bash
  # [operator] in the pulled checkout; DATABASE_URL set as in docs/runbooks/redeploy.md (migrate step)
  cd ~/qiita-miint/qiita-control-plane
  sed -n '/^CREATE OR REPLACE VIEW qiita.empty_ena_imported_study AS$/,/;$/p' db/migrations/20261130000000_delete_empty_ena_imported_studies.sql | sed 1d | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
  ```

### 3. Migrations

- `20261123000000_krepp_index_lifecycle` adds `state` (existing rows `active`) to `qiita.reference_index`, admits `krepp` in its `index_type` CHECK with a one-active-krepp-build-per-reference unique index and CHECKs that keep every non-krepp row `active` and every krepp row's `fs_path` relative (no existing row can fail them), and adds a nullable `reference_index_idx` to `qiita.work_ticket`; no other row changes. `dbmate` applies it. (#937)
- `20261130000000_delete_empty_ena_imported_studies` adds the view `qiita.empty_ena_imported_study`
  and deletes every study it lists: one an ENA import created, with no biosample or prep_sample
  link, work ticket, tag or child study, and no import of it still running. Each goes with its `QS` handle, grants and
  study-local fields; the import items that named it keep their state, lose the `study_idx`, and
  say so in their reason. It restates `qiita.exported_entity`'s table comment, which said no
  handle is ever deleted. Deleting is irreversible; its down step drops the view and puts the
  old comment back.
  `dbmate` applies it. (#930)
- `20261130000001_principal_must_be_user_shared_lock` replaces `qiita.tg_principal_must_be_user`
  so it takes its per-principal advisory lock shared: two writes naming the same user as a
  study or biosample owner or PI no longer wait on each other, and a `qiita.user` delete still
  waits on both. No row changes. `dbmate` applies it. (#930)

### 4. Deploy

_None yet._

### 5. Verify

- `[operator]` (#937) `make verify-deploy`'s action list shows `reference-index-register` 1.0.0 and `reference-index-activate` 1.0.0, and its compute-readiness report has a `probe/node-cache` row reading `skip` (`PATH_NODE_LOCAL` unset) or `pass`.

### 6. After the deploy verifies green

- `[operator]` **Re-run the empty-ENA-study migration's idempotent `migrate:up` block** right after
  the restart, for a study that an import on the old build left empty between `make migrate` and
  the restart, or that an import still running at `make migrate` (which the migration skips)
  left empty when it failed. Then expect 0. (#930)
  ```bash
  # [operator] in the pulled checkout; DATABASE_URL set as in docs/runbooks/redeploy.md (migrate step)
  cd ~/qiita-miint/qiita-control-plane
  sed -n '/^-- migrate:up/,/^-- migrate:down/p' db/migrations/20261130000000_delete_empty_ena_imported_studies.sql | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
  psql "$DATABASE_URL" -tAc "SELECT count(*) FROM qiita.empty_ena_imported_study"
  ```

### Notes (no host action)

- (#930) `POST /api/v1/study` and `PATCH /api/v1/study/{study_idx}` answer 409 when the accession
  or `study_idx` they name is held by a study another transaction has not committed, most often
  an ENA import creating it, and the wait passes 3 s; they used to wait and fail with a 500 after
  10 s. The detail says another transaction holds it; if that import rolls back, the same request
  then succeeds.

- (#937) krepp index builds: `reference-index-register` and `reference-index-activate` 1.0.0 arrive through the usual `qiita-admin actions sync`; `qiita-admin krepp-index remove`; procedure in `docs/runbooks/krepp-index.md`. No workflow places contigs with a build. New route `POST /api/v1/reference/{idx}/index/{reference_index_idx}/remove` (`reference:delete`); `GET /api/v1/reference/{idx}/index` rows gain `state`; `DELETE /api/v1/reference/{idx}` returns 409 while the reference has a krepp build not yet removed, even with `force`; `POST /api/v1/work-ticket/{idx}/run` returns 409 for a ticket whose krepp build was removed. compute-readiness gains a `node-cache` row, which fails when `PATH_NODE_LOCAL` is set but not a writable directory on the probe's node and skips when it is unset.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

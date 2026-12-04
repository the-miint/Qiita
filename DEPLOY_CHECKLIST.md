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

- **[operator] Before the restart, review the `public` studies that no ENA import created (#972).** This deploy opens every `public`-default study's data (reads, alignments, assemblies, data tickets) to every signed-in user; until now `public` published only the study's record. ENA-created studies hold only ENA data (`20261120000000_ena_imported_studies_public.sql` checked that). For each study listed, confirm with its owner that its data may be open; if not, stop the deploy (no route lowers a study's `default_tier`).
  ```bash
  set -a; . /etc/qiita/control-plane.env; set +a
  psql "$DATABASE_URL" -c "SELECT s.idx, s.title, s.owner_idx, s.created_at FROM qiita.study s WHERE s.default_tier = 'public' AND NOT EXISTS (SELECT 1 FROM qiita.ena_import_batch_item i WHERE i.study_idx = s.idx AND i.study_created) ORDER BY s.idx"
  ```

### 3. Migrations

- `20261205000000_work_ticket_transient_comment.sql` — plain `make migrate`, no
  out-of-band setup. Comment only, no schema change: the `qiita.work_ticket.transient_reason`
  and `transient_since` column comments now name the data plane gate wait on a pending ticket
  beside the runner's in-place retry. (#1000)

### 4. Deploy

- **Before the restart: no `assembly-placement` or `long-read-assembly` ticket unfinished** (#995).
  Each dispatch mints the ticket's placement processing with the restarted control plane's
  `JEST_VERSION`, and `njoin_place` and `placement_load` refuse what an earlier step recorded
  under 0.3.2, so a ticket past `contig_place` that is dispatched again after the restart fails.
  A `long-read-assembly` run that fails there is not `completed`, so the backfill does not pick
  it up. Must print 0; wait for them to finish:
  ```
  set -a; . /etc/qiita/control-plane.env; set +a
  psql "$DATABASE_URL" -tAc "SELECT count(*) FROM qiita.work_ticket WHERE action_id IN ('assembly-placement', 'long-read-assembly') AND state IN ('pending', 'queued', 'processing')"
  ```

### 5. Verify

- The JEST 0.3.3 image was built and holds 0.3.3 (#995):
  ```
  set -a; . /etc/qiita/compute-orchestrator.env; set +a
  cd /tmp && sudo -u qiita-orch apptainer exec --no-home "$PATH_DERIVED/images/assembly-placement-jest-0.3.3.sif" cat /opt/qiita/jest.pins   # Version: 0.3.3
  ```

### 6. After the deploy verifies green

- Placements made with JEST 0.3.2 are no longer current, since `jest_version` is part of the
  placement processing; the dry run counts them as writable again. Re-run the placement backfill
  ([krepp-index runbook](docs/runbooks/krepp-index.md) §4) (#995):
  ```
  qiita-admin backfill assembly-placement             # dry run
  qiita-admin backfill assembly-placement --execute
  ```
- `[admin]` (#999) **Optional, not a step of this deploy: a warning for whenever
  `qiita-admin scratch reclaim --execute` next runs.** That run compresses every kept step log,
  and a rollback past it loses `qiita ticket logs` for those tickets: reclaim removes the plain
  log once it is compressed, and a build before this one reads only the plain log. The run
  covers every eligible ticket, including those that earlier runs reclaimed; on production, the
  2026-11-13 dry run counted 18,708 GiB of kept logs, so read the dry run's `logs to compress`
  column first. A stopped run is safe to rerun: the next run finishes any log it left half done.
  When you do run it, run both as the SLURM job user (`qiita-job`), with `DATABASE_URL` and an
  absolute `PATH_SCRATCH` in its environment:
  ```
  qiita-admin scratch reclaim --older-than DAYS             # dry run
  qiita-admin scratch reclaim --older-than DAYS --execute
  ```

### Notes (no host action)

- `assembly-placement-jest-0.3.3.sif` is new and builds automatically at the deploy from the
  jest-phylo 0.3.3 wheel (PyPI, checked by sha256); `assembly-placement` 1.0.0 and
  `long-read-assembly` 1.0.3 change to it in place, at the same versions (#995).
- A study whose `default_tier` is `public` now admits every signed-in caller to every read gated at `viewer` and to the data-ticket and `QM`/`QP` handle mints; writes keep their floor. Rule: `docs/architecture/data-model.md`, "Who reads a study's data" (#972).

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

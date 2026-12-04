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

- `20261202000001_processing_comment` replaces the table comment on `qiita.processing`;
  no row or schema change. `dbmate` applies it. (#977)

### 4. Deploy

- **Before the restart: no `long-read-assembly` ticket unfinished** (#977). The sync enables
  1.0.3 and disables 1.0.2, and an unfinished 1.0.2 ticket cannot be resumed or redriven once
  its version is disabled. Must print 0 (wait, or cancel and resubmit after the deploy):
  ```
  set -a; . /etc/qiita/control-plane.env; set +a
  psql "$DATABASE_URL" -tAc "SELECT count(*) FROM qiita.work_ticket WHERE action_id = 'long-read-assembly' AND state IN ('pending', 'queued', 'processing')"
  ```

### 5. Verify

- `assembly-placement` 1.0.0 and `long-read-assembly` 1.0.3 enabled, 1.0.2 disabled (#977):
  ```
  psql "$DATABASE_URL" -c "SELECT action_id, version, enabled FROM qiita.action WHERE action_id IN ('assembly-placement', 'long-read-assembly') ORDER BY 1, 2"
  ```
- The JEST image was built (#977): `ls -l "$PATH_DERIVED/images/assembly-placement-jest-0.3.2.sif"`.
- The control plane reads reference 18's current placements (#977); a 200 with `reference_index_idx`
  and `placer_version` (the staged miint's `krepp-version`), `runs` empty before the backfill:
  ```
  curl -sf -H "Authorization: Bearer $(cat ~/.qiita/token)" 'https://<fqdn>/api/v1/reference/18/placement-run/current?cap_fraction=0.33'
  ```

### 6. After the deploy verifies green

- Place the completed assembly runs on reference 18's active build (#977), with `DATABASE_URL`
  sourced as above and a system_admin PAT; re-run `--execute` until nothing is writable
  ([krepp-index runbook](docs/runbooks/krepp-index.md) §4):
  ```
  qiita-admin backfill assembly-placement             # dry run
  qiita-admin backfill assembly-placement --execute
  ```

### Notes (no host action)

- `assembly-placement-jest-0.3.2.sif` is new and builds automatically at the deploy; its `%post`
  fetches the jest-phylo 0.3.2 wheel (PyPI) and JEST.py at the JEST repository's commit 139e3541b3 (GitHub), each
  checked by sha256 (#977).
- `assembly-placement-jest-0.3.2.sif` rebuilds automatically at the deploy, under the same name, to
  pick up `jest_filter.py` turning off JEST's consensus placement error (#992).
- The six placement lake tables and their `_current` macros are created at data-plane start (#977).
  A placement mints a `qiita.processing` row with `workflow` `placement`; `GET /processing`
  leaves it out, and the processing roster and sample-status routes refuse it (422) (#977).
- A submission whose `placement_reference_idx` names a reference with no active krepp build is
  refused 422, and long-read-assembly 1.0.3 requires `placement_reference_idx` (pass 18);
  both placing workflows take an optional `cap_fraction` in (0, 1], default 0.33 (#977).
- (#984) The four reference-add workflows (`reference-add`, `local-reference-add`, `host-reference-add`, `local-host-reference-add`, all 1.0.0) accept an optional `allow_genome_conflicts` context key; `actions sync` in the deploy picks up the YAML. A reference load whose genome map names an already-linked sequence only under genome names it is not linked to is now refused before any link is written, listing the sequences; whoever loads references passes `qiita reference load --allow-genome-conflicts` when the new names are intended.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

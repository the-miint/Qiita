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

- `[operator]` (#1122) Run `make migrate` — adds `20261222000000_reference_index_sortmerna_type`: admits `sortmerna` in the `reference_index.index_type` CHECK, with its `fs_path` relative to `PATH_DERIVED`. No out-of-band setup.

### 4. Deploy

- `[operator]` (#1122) **Before starting `sudo make redeploy`, let amplicon 1.1.0 tickets finish.** The redeploy runs the migration, the deploy and the restart in one go, so the wait comes before it. The restart's action sync disables 1.1.0, and a 1.1.0 ticket still pending, queued or processing then, or one that fails, cannot be redriven. New 1.1.0 tickets can still be submitted while you wait, so run this right before starting the redeploy, and start it only when it prints 0:
  ```
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -Atc \
      "SELECT count(*) FROM qiita.work_ticket WHERE action_id = 'amplicon' AND action_version = '1.1.0' AND state IN ('pending', 'queued', 'processing')"
  ```
- `[admin]` (#1122) **The staged miint must be a build with the-miint/duckdb-miint#599 merged** (which links the SortMeRNA of the-miint/sortmerna#2): it exposes `save_sortmerna_index` (copying the FASTA into the index directory), `align_sortmerna_rrna(…, index := …)` and `deblur(…, alignment := …)`. The redeploy stages miint from the team mirror, so the mirror must carry such a build; the Verify section's `miint-amplicon-1-2-fns` readiness row confirms it. The action sync enables `amplicon` 1.2.0 and disables 1.1.0, and neither `build-sortmerna-index` nor a 1.2.0 denoise step runs on a miint without them.
- `[operator]` (#1122) **Right after the restart, build the SortMeRNA index of each reference that amplicon tickets name.** 1.1.0 is disabled from the restart, and 1.2.0 refuses a ticket whose reference has no index, so amplicon runs are refused until the builds complete (the build step's resources in `workflows/build-sortmerna-index/1.0.0.yaml` give a measured build time). With `DATABASE_URL` in the shell (see `docs/runbooks/redeploy.md`), submit one build per reference:
  ```
  for idx in $(psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -Atc \
      "SELECT DISTINCT action_context->>'sortmerna_reference_idx' FROM qiita.work_ticket WHERE action_id = 'amplicon'"); do
    qiita ticket submit --action-id build-sortmerna-index --action-version 1.0.0 \
      --scope-target-json "{\"kind\": \"reference\", \"reference_idx\": $idx}"
  done
  ```
  Then confirm one `sortmerna` row per reference (`GET /api/v1/reference/{reference_idx}/index`). Build them again after any miint update that changes SortMeRNA's version: amplicon 1.2.0 refuses a ticket whose index another SortMeRNA built.

### 5. Verify

- `[admin]` (#1122) The compute-readiness rows that verify-deploy prints include `miint-amplicon-1-2-fns=ok`: the staged miint registers `save_sortmerna_index`, `align_sortmerna_rrna` with an `index` parameter, and `deblur` with an `alignment` parameter. A `fail` names what is missing; run the redeploy again with `FORCE_STAGE_MIINT=1` once the mirror carries a build that has it.

### 6. After the deploy verifies green

- `[operator]` (#1073) **Re-import the pools the 2026-12-19 deploy's admin query listed** (495
  prep_samples in 21 pools, ENA imports holding both paired and single-end reads; carried over
  from [the 2026-12-19 archive](docs/deploy-archive/2026-12-19-c465be72.md), bucket 6, once the
  importer confirms). Remove each pool with `qiita delete-sequenced-pool --force`, which takes
  every prep_sample in the pool, and import it again.
- `[operator]` (#1061) **Remove ticket 18126's spill** under
  `/qmounts/qiita_data/working_dir/qiita-miint-scratch/ticket/18126/reference_derive_chunks/`:
  `attempt-0` and `attempt-5` (211 GB and 941 GB on 2026-12-10; still present on 2026-12-21; carried
  over from [the 2026-12-11 archive](docs/deploy-archive/2026-12-11-f02f4c4e.md), bucket 6). The
  ticket completed on 2026-12-11.

### Notes (no host action)

- (#1122) New workflows `build-sortmerna-index` 1.0.0 (system_admin) and `amplicon` 1.2.0, which leaves 1.1.0 disabled; a follow-on chained as `amplicon` 1.1.0 (`--then-action-version 1.1.0`) is refused, so clients pass 1.2.0. amplicon 1.2.0's context and outputs are 1.1.0's; its runs are new processing identities.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

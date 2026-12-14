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

_None yet._

### 4. Deploy

_None yet._

### 5. Verify

_None yet._

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#1039) `DELETE /reference/{reference_idx}` answers `409`, even with `force`, for a reference that an active processing run's or read mask's settings name (an amplicon run's SortMeRNA reference, a mask's host reference), that a deprecated run with an unfinished ticket names, or that a mask of any status names as its SynDNA reference. Deprecating an active run or mask lifts its block; returning one to active, or a settings edit adding a deleted reference, is then refused (`409`). Such a reference was deletable before.
- (#1039) `POST /feature-table` refuses (`409`) amplicon runs over different SortMeRNA references, which it used to merge; a client names one with the `sortmerna_reference` parameter (`{"name", "version"}`). The answer's `parameters` gains a `sortmerna_reference` key (a `{name, version}` object, or `null`), so a client that reads it as flat scalars needs updating.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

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

_None yet._

### 4. Deploy

_None yet._

### 5. Verify

- `[operator]` (#1097) `make verify-deploy`'s action list shows `sylph-profile` 1.1.0 enabled; the sync disables 1.0.0.
- `[admin]` (#1097) Profile one prep_sample under `sylph-profile` 1.1.0 (`--action-version 1.1.0`, the same context as 1.0.0). Once it is `completed`, `qiita feature-table select --method sylph-profile --value taxonomic_abundance --biosample <its biosample's QB> --output t.biom --format biom` writes a table with one column, its rows genome handles.

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#1097) `POST /feature-table` serves `sylph-profile`, with a new optional request field `value`; the data plane serves the lake table `sylph_profile` to the control plane's cohort-scoped tickets.
- (#1097) The `/processing` roster and `/assembly/{idx}/prep-sample` entries gain `gate_state`; `assembly_state` is null for a run that is not an assembly. A client reading `assembly_state` from `/processing/{idx}/prep-sample` for any run should read `gate_state`.
- (#1097) A `sylph-profile` 1.0.0 profile has no public identifier for its prep_sample, so `/feature-table` does not serve it.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

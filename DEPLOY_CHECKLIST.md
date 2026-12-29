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

- `[admin]` (#TBD) fastq-to-parquet's `interleaved` reads through miint's `read_fastx(interleaved_shuffled)`, so the staged miint must descend from duckdb-miint#602's merge commit `6eadd0f2d3`; no readiness row checks that. Print the staged build: `sudo -u qiita-orch bash -c 'set -a; source /etc/qiita/compute-orchestrator.env; set +a; exec /opt/qiita/compute-orchestrator/.venv/bin/python -c "import duckdb; from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql; c = duckdb.connect(config=miint_connect_config()); c.execute(miint_load_sql()); print(c.execute(\"SELECT miint_version()\").fetchone()[0])"'`, then, from any machine with `gh`, `gh api repos/the-miint/duckdb-miint/compare/6eadd0f2d3...<that sha> --jq .status` must print `ahead` or `identical`. If it prints `behind` or `diverged`, print the build a restage would install, from the repo the CO env names, into a throwaway directory: `sudo -u qiita-orch bash -c 'cd /tmp; set -a; source /etc/qiita/compute-orchestrator.env; set +a; exec /opt/qiita/compute-orchestrator/.venv/bin/python -c "import duckdb, tempfile; from qiita_common.duckdb_miint import miint_install_sql, miint_load_sql; d = tempfile.TemporaryDirectory(); c = duckdb.connect(config={\"extension_directory\": d.name, \"allow_unsigned_extensions\": \"true\"}); c.execute(miint_install_sql()); c.execute(miint_load_sql()); print(c.execute(\"SELECT miint_version()\").fetchone()[0])"'`, and run the same compare on that sha. Once it prints `ahead` or `identical`, restage with `sudo make redeploy QIITA_HOSTNAME=<fqdn> FORCE_STAGE_MIINT=1` ([redeploy.md](docs/runbooks/redeploy.md)). Until then a ticket with `interleaved: true` fails at its `fastq` step with `Invalid named parameter "interleaved_shuffled"`; other tickets do not depend on it, so this check does not hold bucket 6.

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#TBD) fastq-to-parquet 1.3.0 gains an optional `interleaved` context key, edited into the YAML in place; the deploy's `actions sync` loads it. Tickets without the key run as before. Do not submit `interleaved: true` before that sync: the 1.3.0 YAML it replaces accepts the key and does not pass it to the step, which then stores each mate as a single-end read.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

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

- `20261204000000_sequenced_sample_reads_source.sql`: two nullable columns on `qiita.sequenced_sample`; plain `make migrate`, no setup. (#TBD)

### 4. Deploy

_None yet._

### 5. Verify

- `make verify-deploy` prints a new `probe/sra-from-compute` row: a compute node's HEAD of `https://sra-pub-run-odp.s3.amazonaws.com`. Red means every ENA-import run is downloaded from ENA instead of SRA (imports still land); open outbound HTTPS from the compute nodes to that host. (#TBD)

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#TBD) `download-ena-study` 1.0.0 gains an optional `download_source` (edited in place) through the normal `qiita-admin actions sync`: each run now downloads from NCBI's SRA first and ENA second, and its source shows in `GET /ena-import-batch/{idx}` (`reads_source`, `download_integrity_check` per run) and on the digest row. A ticket's `action_context` can set `download_source` to `ena` to keep the old path. The staged miint needs `read_sra` (duckdb-miint `d20b7846` or later; `1c84e95`, the build the 2026-12-01 deploy staged, has it). Setting `MIINT_ENA_PORTAL_URL_BASE` in `compute-orchestrator.env` does not make jobs skip SRA: nothing forwards it into a SLURM job's environment, which is where `ingest_ena_reads` reads it, so on the cluster every run still tries SRA first.
- (#984) The four reference-add workflows (`reference-add`, `local-reference-add`, `host-reference-add`, `local-host-reference-add`, all 1.0.0) accept an optional `allow_genome_conflicts` context key; `actions sync` in the deploy picks up the YAML. A reference load whose genome map names an already-linked sequence only under genome names it is not linked to is now refused before any link is written, listing the sequences; whoever loads references passes `qiita reference load --allow-genome-conflicts` when the new names are intended.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

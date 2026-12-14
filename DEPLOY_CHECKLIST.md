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

- `[operator]` (#1037) Run `make migrate` — adds `20261214000000_sequenced_sample_fastq_md5_skipped`: `download_integrity_check` may hold `fastq_md5_skipped` (ENA runs only); replaces two CHECKs, no row changes, no out-of-band setup.

### 4. Deploy

_None yet._

### 5. Verify

- `[admin]` (#1037) The compute-readiness rows that verify-deploy prints (run by `sudo make redeploy`, or on its own as `sudo make verify-deploy QIITA_HOSTNAME=<fqdn>`) include `miint-ena-md5-skip-warning=ok`: the staged miint has duckdb-miint#536, whose md5-skip warning `ingest_ena_reads` reads to record a run `fastq_md5_skipped`. Mirror build `6f8c746c48` has it. No row checks for duckdb-miint#556.

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#1037) `download_integrity_check` (per run in `GET /ena-import-batch/{idx}`) has a new value, `fastq_md5_skipped`: a run from ENA with a FASTQ miint read without checking its md5, most often because ENA lists no `fastq_md5` for it. Such runs used to read `fastq_md5`; a client that treats that value as "md5-checked" should treat the new one as not. The job reads it from the warning duckdb-miint#536 added, so a staged miint before that build keeps recording `fastq_md5` for them, and one before duckdb-miint#556 does so for a `PAIRED` run whose second FASTQ is empty.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

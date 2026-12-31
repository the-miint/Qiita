# Deploy checklist

Operator-facing deploy instructions — **not** a "what changed" log (that's the changelog, see [`CHANGELOG.md`](CHANGELOG.md); the git log is the authoritative record). `## Pending deploy` is the single consolidated checklist for the next deploy; past deploys are archived one file each under [`docs/deploy-archive/`](docs/deploy-archive/).

- **Deploying?** Follow [`docs/runbooks/redeploy.md`](docs/runbooks/redeploy.md) — it is the source of truth for the procedure (bucket order, `[admin]`/`[operator]` labels, the migration guard, archiving).
- **Adding to a PR?** Fold your operator steps into the `## Pending deploy` buckets with `/deploy-note`; don't add a standalone entry. The authoring rules are in CLAUDE.md ("Operator-facing changes").

Substitute your host's FQDN for the `qiita-miint.ucsd.edu` examples and `<scratch>` for the scratch root chosen at first deploy.

---

## Pending deploy

Everything merged but not yet deployed, folded in by each PR as it merges. Run buckets 1→6 in order; buckets 1–3 must precede the bucket-4 restart, and bucket 6 (irreversible cleanup — anything that burns the rollback path) must not run until bucket 5 is green. Each step carries its source `(#N)` tag.

### 1. Env vars — set BEFORE the deploy (most are `from_env()` fail-fast; a missing one keeps the unit down)

- `[admin]` (#1140) `sudo make redeploy` now passes `MIINT_EXTENSION_REPO` from `compute-orchestrator.env` to the miint stage, which then installs from that repo instead of the team mirror. Print the value that the redeploy will read, the way that it reads the file: `sudo env -u MIINT_EXTENSION_REPO bash -c 'set -a; . /etc/qiita/compute-orchestrator.env >/dev/null 2>&1; printf "[%s]\n" "${MIINT_EXTENSION_REPO:-}"'`. `[]` means the team mirror. If it prints a repo that the stage should not install from, remove that assignment from the file before the deploy.

### 2. One-time host setup

_None yet._

### 3. Migrations

_None yet._

### 4. Deploy

_None yet._

### 5. Verify

- `[admin]` (#1140) The compute-readiness rows that verify-deploy prints include `probe/miint-read-fastx-interleaved=ok`: the staged miint's `read_fastx` takes `interleaved_shuffled` (duckdb-miint#602), which fastq-to-parquet's `interleaved` reads with. A `fail` means the staged build predates #602. A redeploy restages miint when the mirror's build has changed: its stage check compares the staged build with the mirror's, and `sudo make -C /home/qiita/qiita-miint redeploy QIITA_HOSTNAME=qiita-miint.ucsd.edu FORCE_STAGE_MIINT=1` restages regardless ([redeploy.md](docs/runbooks/redeploy.md)). So the first redeploy after the mirror serves a build with #602 stages it, and its verify-deploy prints this row again. Until that restage, a ticket with `interleaved: true` fails at its `fastq` step with `Invalid named parameter "interleaved_shuffled"`; other tickets do not depend on it, so this row does not hold bucket 6.

### 6. After the deploy verifies green

_None yet._

### Notes (no host action)

- (#1140) fastq-to-parquet 1.3.0 gains an optional `interleaved` context key, edited into the YAML in place; the deploy's `actions sync` loads it. Tickets without the key run as before. Do not submit `interleaved: true` before that sync: the 1.3.0 YAML it replaces accepts the key and does not pass it to the step, which then stores each mate as a single-end read. After that sync, 1.3.0 refuses (422 at submit) a context that names a key its schema does not declare, such as a misspelled `interleave`. A ticket queued before the sync still runs, but `qiita ticket run` validates its stored context against the new schema and refuses such a ticket with a 422.
- (#1140) The same sync also moves 1.3.0's reads `register-files` from right after the `fastq` step to after `host_filter`: in the old order every 1.3.0 ticket that stored reads failed at `qc_report_raw` ("No files found"). Such a ticket cannot be finished: `qiita ticket run` refuses it, since its completed steps no longer match 1.3.0's, and a new ticket for the same prep_sample stops at the `fastq` step's mint, which the failed ticket holds. Loading those reads again means removing the pool with `qiita delete-sequenced-pool --force` (system_admin), which takes every prep_sample in it with their stored reads and study links, and then registering the pool and its prep_samples again.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

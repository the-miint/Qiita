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

_None yet._

### 6. After the deploy verifies green

- `[admin]` (#1073) **List the prep_samples stored with both paired and unpaired reads.**
  An earlier build stored a run's unpaired spots beside its pairs (`sequence2` NULL), and
  a sharded alignment refuses such a prep_sample. Run the query in
  `docs/runbooks/ena-import.md` ("A run is stored all paired or all single-end") in
  `make lake-shell`, and hand the list to the operator.
- `[operator]` (#1073) **Re-import the pools of the prep_samples the admin listed.** Remove
  each one's pool with `qiita delete-sequenced-pool --force`, which takes every
  prep_sample in the pool, and import it again. Do the same for the pool of a download
  ticket that numbered a run before the deploy and, re-driven after it, fails with
  "already has read numbering for N reads … but the input now has M" (the run's stored
  read count changed with this deploy).

### Notes (no host action)

- (#1073) The ENA import stores each run all paired or all single-end
  (`docs/runbooks/ena-import.md`, "A run is stored all paired or all single-end"), so a
  run with unpaired spots stored paired holds fewer reads than its Portal `read_count`,
  and a run the Portal calls `PAIRED` with no pairs at any source is refused. A FASTQ URL
  serving something other than gzip fails the run `permanent` once the staged miint is
  mirror build `e05509280f` or later.
- (#1102) The `golay_demux` job's default `golay_error_threshold` goes from 1.5 to 3.5, and the `golay-demux` 1.0.0 and `golay-demux-fastq` 1.0.0 schema defaults follow it in place at the deploy's action sync, with a one-word wording change to `golay-demux`'s description; no version bump. The job applies its default when it runs, so in every ticket without its own threshold that runs after the deploy, a read whose index read carries a barcode up to 3 bit-errors from a prep_sample's barcode is assigned to that prep_sample (before: up to 1). The changelog entry says what that means per substituted base.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

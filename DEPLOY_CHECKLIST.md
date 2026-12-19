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

```bash
# (#1106) [admin] BEFORE the deploy: count the prep_samples linked to more than one
# study. From this deploy on, a prep_sample is readable through any one study it is
# linked to, instead of only by callers who read all of them. `public_and_private`
# become readable by every signed-in user; `private_only` by the readers of each of
# their studies. If either is not 0, decide with those studies' owners before deploying.
set -a; . /etc/qiita/control-plane.env; set +a
psql "$DATABASE_URL" -c "SELECT count(*) FILTER (WHERE any_public) AS public_and_private, count(*) FILTER (WHERE NOT any_public) AS private_only FROM (SELECT pts.prep_sample_idx, bool_or(s.default_tier = 'public') AS any_public, bool_and(s.default_tier = 'public') AS all_public FROM qiita.prep_sample_to_study pts JOIN qiita.study s ON s.idx = pts.study_idx WHERE NOT pts.retired GROUP BY pts.prep_sample_idx HAVING count(*) > 1) AS shared WHERE NOT all_public"   # (#1106)
```

### 3. Migrations

- `[operator]` (#1111) Run `make migrate` — adds `20261218000000_add_qiita_sample_type_hair_mouth_mucus_tears`:
  the `hair`, `mouth`, `mucus` and `tears` terms of the `Qiita Sample Type` terminology, whose
  version it moves from `2026-12-14` to `2026-12-18`. It aborts, writing nothing, if one of the
  terms already exists or the version is not `2026-12-14`. No out-of-band setup.

### 4. Deploy

_None yet._

### 5. Verify

- (#1109) The landing page announces open sign-up; expect `1`:
  ```
  curl -s https://qiita-miint.ucsd.edu/ | grep -c 'open sign-up'
  ```
- The bulk biosample route takes a body over nginx's 1m default (the deploy renders and reloads the new `qiita.conf` location). Expect `422`, the control plane refusing a body that is not JSON; `413` means nginx refused it (#1103):
  ```
  head -c 1500000 /dev/zero | tr '\0' a | curl -s -o /dev/null -w '%{http_code}\n' -X POST -H 'Content-Type: application/json' --data-binary @- https://qiita-miint.ucsd.edu/api/v1/study/1/biosample/bulk
  ```
- (#1109) Open sign-up, once every check above passes (this deploy ships the landing page that announces it and the pool-job gate). In the AuthRocket dashboard, on the qiita-miint realm, enable self-signup, keeping email verification required (`docs/runbooks/authrocket-realm-setup.md`). Then, from a browser signed out of AuthRocket, run `qiita login`, create a new account, verify its email, and confirm that `qiita login` (run again if the first does not finish) writes `~/.qiita/token` and that `qiita whoami` answers with the new account. If this deploy is rolled back, disable self-signup again first: the build rolled back to has no pool-job gate.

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
- (#1106) Reads of a prep_sample (alignment, assembly, feature-table, QC-check, sequence-range, SynDNA-count, definition-group, the `QM`/`QP` mints and the pool alignment listings) admit a caller who can read any one study it is linked to; before, every linked study had to admit them. A cohort that used to `403` because one sample was also linked to an unreadable study now succeeds. New route `POST /api/v1/study/{idx}/prep-sample/bulk-link` (`qiita prep-sample bulk-link`) links already-loaded prep_samples into another study.
- (#1109) `POST /api/v1/work-ticket` on a `sequenced_pool` scope target now answers `403` to a caller below wet_lab_admin who neither created the pool nor is `admin` on every study that its prep_samples in use (not retired, not flagged unavailable at ENA) are linked to (a pool with no prep_sample in use, or with one that is linked to no study: everyone but its creator), and `404` for an unknown pool. `amplicon` is the one pool-scoped action a `user` may submit. A redrive re-runs the same gate, so a pool ticket such a caller submitted before the deploy is refused when that caller redrives it.
- (#1102) The `golay_demux` job's default `golay_error_threshold` goes from 1.5 to 3.5, and the `golay-demux` 1.0.0 and `golay-demux-fastq` 1.0.0 schema defaults follow it in place at the deploy's action sync, with a one-word wording change to `golay-demux`'s description; no version bump. The job applies its default when it runs, so in every ticket without its own threshold that runs after the deploy, a read whose index read carries a barcode up to 3 bit-errors from a prep_sample's barcode is assigned to that prep_sample (before: up to 1). The changelog entry says what that means per substituted base.
- (#1103) A bulk biosample import (`POST /api/v1/study/{study_idx}/biosample/bulk`, `qiita biosample bulk-create`) accepts up to 2,000 columns and 50,000 metadata values, and nginx takes a body up to 4m on that route (it was nginx's 1m default, which a file with legacy Qiita column names exceeds before reaching the value cap). The CLI checks the column and value limits before sending, so users need an updated `qiita` CLI to send a file over 200 columns or 25,000 values.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

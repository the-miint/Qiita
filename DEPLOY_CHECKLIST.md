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

- `[operator]` (#1123) `golay-demux` and `golay-demux-fastq` are edited in place at 1.0.0, so the generic `qiita.action` list cannot tell a fresh sync from a stale row. Assert the new context key in both:

  ```bash
  set -a; . /etc/qiita/control-plane.env; set +a
  psql "$DATABASE_URL" -tAc "SELECT action_id, context_schema->'properties' ? 'index_reads_are_rc' FROM qiita.action WHERE action_id IN ('golay-demux','golay-demux-fastq') AND version='1.0.0' ORDER BY action_id"
  ```

  Expect `golay-demux|t` and `golay-demux-fastq|t`. An `f` means `qiita-admin actions sync` did not pick the edited YAML up, and a ticket carrying `index_reads_are_rc: false` still runs with its index reads reverse-complemented.

- `[operator]` (#1123) **No golay demux ticket ran with `index_reads_are_rc: false` ignored.** Until this deploy's action sync, the running 1.0.0s accepted the field and mapped it to nothing, so such a ticket ran with its index reads reverse-complemented. Lists the tickets carrying it created before the sync (`qiita.action.updated_at`, which every sync sets), with their submitter; run it once, right after the deploy, and expect no rows:

  ```bash
  set -a; . /etc/qiita/control-plane.env; set +a
  psql "$DATABASE_URL" -tAc "SELECT t.work_ticket_idx, t.action_id, t.state, p.sequencing_run_idx, t.sequenced_pool_idx, o.display_name FROM qiita.work_ticket t JOIN qiita.action a ON a.action_id = t.action_id AND a.version = t.action_version LEFT JOIN qiita.sequenced_pool p ON p.idx = t.sequenced_pool_idx JOIN qiita.principal o ON o.idx = t.originator_principal_idx WHERE t.action_id IN ('golay-demux','golay-demux-fastq') AND t.action_context->>'index_reads_are_rc' = 'false' AND t.created_at < a.updated_at ORDER BY t.work_ticket_idx"
  ```

  Each row printed is one to act on, and the list does not shrink as they are handled: a later run still lists the `failed`, `no_data` and `cancelled` ones. For each row, by state, tell the submitter (`display_name`) to resubmit with `qiita submit-golay-demux`, the same arguments and `--index-reads-not-rc`:
  - `pending`, `queued` or `processing`: first `qiita-admin ticket cancel <work_ticket_idx>`.
  - `failed`, `no_data` or `cancelled`: resubmit only.
  - `completed`: the pool's reads were demuxed in the wrong orientation. First a system_admin runs `qiita delete-sequenced-pool --sequencing-run-idx <sequencing_run_idx> --sequenced-pool-idx <sequenced_pool_idx> --force`; the resubmit's `--preflight-blob` creates the pool again.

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

- (#1123) `golay-demux` 1.0.0 and `golay-demux-fastq` 1.0.0 each gain an optional `index_reads_are_rc` context field (boolean, default `true`) in place at the deploy's action sync; no version bump. A ticket that omits it runs as before: the `golay_demux` job reverse-complements each index read. `false` matches each index read as read, for a run whose index reads are the Golay codeword itself; `qiita submit-golay-demux --index-reads-not-rc` sets it, so users need an updated `qiita` CLI to use it. Before the deploy's action sync, the running 1.0.0s accept the field and map it to nothing, so a ticket carrying it runs with index reads reverse-complemented (bucket 5 finds any). Both workflows' `golay_demux` step now fails a ticket (bad input) when, on up to `_ORIENTATION_CHECK_READS` index reads, more decode through the Golay cloud to a roster barcode in the other orientation than in the one the ticket uses, and at least `_ORIENTATION_REFUSAL_MIN_MATCHES` do (both in `jobs/golay_demux.py`); both 1.0.0 descriptions say so, synced in place; a ticket redriven after the deploy runs the check too.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

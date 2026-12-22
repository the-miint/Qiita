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

- `[operator]` (#1118) Run `make migrate` — adds `20261221000000_exported_entity_study_delete_comment`: a new
  COMMENT on `qiita.exported_entity` naming the study delete as a path that deletes QS/QB handles; no
  schema or row change.

### 4. Deploy

_None yet._

### 5. Verify

- `[operator]` The sequenced-pool create and presubmit-preflight routes take a body over nginx's 1m default (the deploy renders and reloads the new `qiita.conf` location). Expect `422` from each, the control plane refusing a body that is not JSON; `413` means nginx refused it (#1114):
  ```
  for p in sequencing-run/1/sequenced-pool biosample/presubmit-preflight; do head -c 1500000 /dev/zero | tr '\0' a | curl -s -o /dev/null -w "$p %{http_code}\n" -X POST -H 'Content-Type: application/json' --data-binary @- "https://qiita-miint.ucsd.edu/api/v1/$p"; done
  ```

### 6. After the deploy verifies green

- `[operator]` (#1118) **Delete live study 25159 (QS9800)**, the ENA-import copy of PRJEB67895 that legacy
  study 14770 will replace, before 14770 is loaded. As a system_admin, `qiita login` again after this
  deploy: a PAT minted before it does not carry `study:delete`, and the stale-scope 403 says so. Run
  `qiita study delete --study-idx 25159 > study-25159-delete.json`, without `--force`. If nothing blocks
  the delete, it deletes the study then and there. Otherwise its 409 lists every block, and nothing is
  removed. The blocks expected (not checked on live) are the soft ones: the accessions on the study
  and its biosamples, and pool 25208's terminal tickets and its sequenced_samples' ENA accessions.
  If the 409 names any other reason (prep_samples of other biosamples in pool 25208, a biosample
  linked elsewhere, a recorded submission attempt, a running import or ticket, a reference claiming a
  genome), stop and ask. If it names only soft ones, run
  `qiita study delete --study-idx 25159 --force > study-25159-delete.json`. Copy the JSON of
  whichever call deleted the study into this step in the deploy's archive file under
  `docs/deploy-archive/`: nothing else records which QS/QB handles were deleted.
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

- `[operator]` (#1120) **Redrive golay-demux-fastq ticket 21340 (sequenced pool 6055)**, which
  was killed at its 56 GB memory ceiling on 2026-12-21 after 207 of its 476 prep_samples
  had sequence ranges (`pool-completion`'s 207 ingested). A redrive takes a failed or
  cancelled ticket, and starts the step at the memory floor the failed run escalated it to,
  not at the 32 GB baseline: it keeps the ticket's `escalated_resource_floor`. Read both
  first (read-only):
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
      psql "$DATABASE_URL" -c "SELECT state, escalated_resource_floor FROM qiita.work_ticket WHERE work_ticket_idx = 21340;"'
  ```
  - `state` other than `failed` or `cancelled`: do not redrive; find out what moved it first.
  - `escalated_resource_floor` NULL, or without a `golay_demux` key: the step starts at
    32 GB and can escalate once to the 56 GB ceiling.
  - `{"golay_demux": {"mem_gb": 56, …}}` (the ceiling): the operator's choice. Leave it, and
    the step gets one attempt at 56 GB; another OOM fails the ticket at once
    (`resource_ceiling_exhausted`) with no retry. Or set the column to SQL `NULL` (the
    migration's comment: never `'null'::jsonb`, which its CHECK refuses) to put the step
    back on the 32 GB baseline, with one escalation to 56 GB after it, then re-run the
    SELECT to see it NULL:
    ```
    sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
        psql "$DATABASE_URL" -c "UPDATE qiita.work_ticket SET escalated_resource_floor = NULL WHERE work_ticket_idx = 21340 AND state IN ('"'"'failed'"'"', '"'"'cancelled'"'"');"'
    ```

  `qiita ticket run 21340` re-runs it: the ranges minted for this ticket are reused and a
  durable copy it wrote is linked, not rewritten. A new `submit-golay-demux` would be a new ticket, whose mint is
  refused for those 207. Once the redrive has completed, remove the intermediates the killed
  attempts left (the kernel's kill skips the job's cleanup; an attempt that ends removes its
  own, so whatever is still there is from a killed one). Look, then remove what `find` lists:
  ```
  du -sh <scratch>/ticket/21340/golay_demux/attempt-*/
  find <scratch>/ticket/21340/golay_demux -maxdepth 3 \( -name _demuxed.parquet -o -name _demuxed -o -name .duckdb_tmp \)
  find <scratch>/ticket/21340/golay_demux -maxdepth 3 \( -name _demuxed.parquet -o -name _demuxed -o -name .duckdb_tmp \) -prune -exec rm -rf {} +
  ```

### Notes (no host action)

- (#1114) nginx takes a body up to 4m on `POST /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool` and `POST /api/v1/biosample/presubmit-preflight` (it was nginx's 1m default, which a preflight file over about 768 KiB exceeds once base64-encoded), and the control plane refuses a preflight over 3,000,000 bytes on both routes with a 422 rather than nginx's 413 (the largest preflight stored on the live deploy on 2026-12-21 was 745,472 bytes, so a resend of any stored pool's preflight is under the cap). A `qiita` CLI installed before this change still sends such a file, and gets the 422, or nginx's 413 for one over about 3.1 MB; an updated CLI refuses it before sending.
- (#1118) New `study:delete` scope + `DELETE /api/v1/study/{study_idx}` and `qiita study delete`
  (whole-study purge). Auto-granted to system_admin through `ROLE_IMPLIED_SCOPES`, so no grant step;
  a PAT minted before this deploy does not carry it; `qiita login` mints one that does.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

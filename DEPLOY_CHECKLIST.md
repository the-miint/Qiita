# Deploy checklist

Operator-facing deploy instructions — **not** a "what changed" log (that's the changelog, see [`CHANGELOG.md`](CHANGELOG.md); the git log is the authoritative record). `## Pending deploy` is the single consolidated checklist for the next deploy; past deploys are archived one file each under [`docs/deploy-archive/`](docs/deploy-archive/).

- **Deploying?** Follow [`docs/runbooks/redeploy.md`](docs/runbooks/redeploy.md) — it is the source of truth for the procedure (bucket order, `[admin]`/`[operator]` labels, the migration guard, archiving).
- **Adding to a PR?** Fold your operator steps into the `## Pending deploy` buckets with `/deploy-note`; don't add a standalone entry. The authoring rules are in CLAUDE.md ("Operator-facing changes").

Substitute your host's FQDN for the `qiita-miint.ucsd.edu` examples and `<scratch>` for the scratch root chosen at first deploy.

---

## Pending deploy

Everything merged but not yet deployed, folded in by each PR as it merges. Run buckets 1→6 in order; buckets 1–3 must precede the bucket-4 restart, and bucket 6 (irreversible cleanup — anything that burns the rollback path) must not run until bucket 5 is green. Each step carries its source `(#N)` tag.

### 1. Env vars — set BEFORE the deploy (most are `from_env()` fail-fast; a missing one keeps the unit down)

- `[admin]` (#1125) **`QIITA_ENDPOINT_URL` set in `control-plane.env`.** First-deploy step 1 sets it, and `/auth/login` already answers 503 without it; now `GET /api/v1/terms` does too, so no user can accept the terms with the CLI and every export that writes the data-user notice fails, and `make preflight`'s `endpoint-url` row fails. The control plane still starts without it. Check it prints `https://<fqdn>`, and add it if it prints nothing:
  ```
  sudo grep '^QIITA_ENDPOINT_URL=' /etc/qiita/control-plane.env
  sudo bash -c 'grep -q "^QIITA_ENDPOINT_URL=" /etc/qiita/control-plane.env || echo "QIITA_ENDPOINT_URL=https://qiita-miint.ucsd.edu" >> /etc/qiita/control-plane.env'
  ```

### 2. One-time host setup

- `[admin]` (#1125) **Before the migration gate: no API token may belong to a principal that is neither a user nor a service account.** `20261223000000_api_token_origin` backfills `api_token.origin` from the token's principal and raises on such a token, so the migration does not apply. Must print 0 (it printed 0 on 2026-12-23, per the owner):
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
      psql "$DATABASE_URL" -tAc "SELECT count(*) FROM qiita.api_token t WHERE NOT EXISTS (SELECT 1 FROM qiita.user u WHERE u.principal_idx = t.principal_idx) AND NOT EXISTS (SELECT 1 FROM qiita.service_account s WHERE s.principal_idx = t.principal_idx);"'
  ```
- `[operator]` (#1125) **Before the restart: LoginRocket keeps the return address's `n`.** After the restart every sign-in carries `n` in its return address, and the handoff refuses one whose `n` is missing. Run the [smoke test in authrocket-realm-setup.md](docs/runbooks/authrocket-realm-setup.md#smoke-test) (`redirect_uri` `https://httpbin.org/get?n=probe123`) and sign in as the dedicated test user only, never a real account (the runbook says why): httpbin's `args` must hold `n` = `probe123` and `token`. If `n` is missing, every sign-in after the restart fails with a 401 (`refusal=missing_n`); do not restart until it holds.

- `[admin]` (#TBD) **Before the deploy: every study below 25000 is a classic import.** The web pages open a study by its classic id when the number is below 25000 (`/study/<id>`) and show that id on its page, which holds only while every study there came from legacy Qiita. Lists the studies below 25000 created before the first study at or above it; must print no rows (it printed none on 2026-12-23, per the owner). A row is a study minted here before the bump to 25000: tell the owner before the deploy.
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
      psql "$DATABASE_URL" -tAc "SELECT idx, title, created_at FROM qiita.study WHERE idx < 25000 AND created_at < (SELECT min(created_at) FROM qiita.study WHERE idx >= 25000)"'
  ```

### 3. Migrations

- `[operator]` Run `make migrate` — adds:
  - (#1095) `20261221120000_exported_prep_sample`: the `QL<n>` prep_sample handle table and its mint trigger, plus a backfill of one row per existing prep_sample in the same transaction. Inserts into `prep_sample` wait until it commits, and it rolls back whole if any prep_sample is left without a handle. No out-of-band setup.
  - (#1125) `20261223000000_api_token_origin`: `api_token.origin`, backfilled and then `NOT NULL`, and a trigger that fills it for a token the old code mints before the restart. Needs bucket 2's count of 0 first. `20261224000000_terms_acceptance`, `20261224000001_study_traditional_knowledge`, `20261225000000_work_ticket_started_at`, `20261225000001_work_ticket_dismissal`, `20261225000002_user_ui_preferences`: a new table each for terms acceptances and ticket dismissals, and new columns on `study`, `work_ticket` and `user`, each with a default or nullable; no out-of-band setup. Each of these six sets `lock_timeout` to 3 s for the locks it takes on `api_token`, `user`, `study`, `principal` or `work_ticket`: behind a long transaction on one of those tables, it fails with `canceling statement due to lock timeout`, and nothing of that file is applied. Without the bound, the API would wait behind the migration's own wait: its reads and writes on `api_token`, `work_ticket`, `study` and `user` queue behind an ACCESS EXCLUSIVE wait (each of those tables' `ALTER TABLE`), and its writes on `user`, `work_ticket` and `principal` behind a SHARE ROW EXCLUSIVE wait (the new foreign keys).
  - (#TBD) `20261227000000_api_token_csrf_value`: `api_token.csrf_value`, set only on a browser session's token, and its CHECK; no existing row gets a value. `20261228000000_user_ui_preferences_merged_at`: the nullable `user.ui_preferences_merged_at`. No out-of-band setup. Each sets `lock_timeout` to 3 s for its lock on `api_token` or `user`, as the six above do, and the step below applies to them too.
- `[admin]` (#1125, #TBD) **If `make migrate` fails with a lock timeout:** the first query below prints the newest migration recorded as applied; it is earlier than the one that failed, which shows that the failed file left nothing behind (the files before it in the same run stay applied). The second lists the sessions in this database that hold a lock on those tables or are waiting for one, oldest transaction first. `holds` is `t` for a session that holds a lock on one of them and `f` for one that only waits. A row whose `state` and `open_for` are empty and whose `query` reads `<insufficient privilege>` belongs to another database role, whose session details this role cannot read without `pg_read_all_stats`; those rows sort first. To see them in full, whoever administers the Postgres server runs the same query there as the superuser (a DBA step, as [first-deploy.md](docs/runbooks/first-deploy.md) §0.2 frames such steps); the command is below the first block. The migration's own wait has already ended, so `pg_blocking_pids` has nothing to report. The running API takes short-lived locks on these tables, so its sessions appear as holders with a short `open_for`; they are not what timed the migration out. The first query's `max(version)` is what counts as applied, not dbmate's output: dbmate (2.32.0 when checked; `make migrate` installs the latest release when `~/.local/bin/dbmate` is absent) printed `Applied: 20261225000000_work_ticket_started_at.sql` for a file that then failed on the lock timeout and was not applied. Rerun `make migrate` once no holder (`holds` = `t`) has an `open_for` near or over the 3 s bound:
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; psql "$DATABASE_URL" -tAc "SELECT max(version) FROM public.schema_migrations"'
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; psql "$DATABASE_URL"' <<'SQL'
  SELECT a.pid, a.usename, a.application_name, l.holds, a.state, now() - a.xact_start AS open_for, left(a.query, 80) AS query
    FROM pg_stat_activity a
    JOIN (SELECT pid, bool_or(granted) AS holds FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN ('qiita.api_token'::regclass, 'qiita.user'::regclass, 'qiita.study'::regclass, 'qiita.principal'::regclass, 'qiita.work_ticket'::regclass) GROUP BY pid) l ON l.pid = a.pid
   WHERE a.pid <> pg_backend_pid()
   ORDER BY a.xact_start NULLS FIRST;
  SQL
  ```
  On the Postgres server, as its administrator:
  ```
  sudo -u postgres psql -d qiita_miint <<'SQL'
  SELECT a.pid, a.usename, a.application_name, l.holds, a.state, now() - a.xact_start AS open_for, left(a.query, 80) AS query
    FROM pg_stat_activity a
    JOIN (SELECT pid, bool_or(granted) AS holds FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN ('qiita.api_token'::regclass, 'qiita.user'::regclass, 'qiita.study'::regclass, 'qiita.principal'::regclass, 'qiita.work_ticket'::regclass) GROUP BY pid) l ON l.pid = a.pid
   WHERE a.pid <> pg_backend_pid()
   ORDER BY a.xact_start NULLS FIRST;
  SQL
  ```

### 4. Deploy

- `[operator]` (#TBD) **Before the deploy: the accessibility statement's date is the deploy date.** The About page dates its WCAG 2.2 conformance claim with `ACCESSIBILITY_CLAIM_DATE`, a constant in the code. On the `main` the deploy pulls, it must name the day of this deploy; if it names another day, a PR that sets it is merged first. `<checkout>` is the deploy's clone:
  ```
  sudo -u qiita git -C <checkout> fetch --quiet origin
  sudo -u qiita git -C <checkout> show origin/main:qiita-control-plane/src/qiita_control_plane/pages/about.py | grep -n '^ACCESSIBILITY_CLAIM_DATE'
  ```
- `[operator]` (#1125) **Before the restart, tell the users:** a sign-in in progress at the restart does not complete (the login cookie is renamed; the browser goes back to `/auth/login`, and a waiting `qiita login` times out), so sign in again; after the restart the API refuses every human, operators and admins included, with a 403 naming `qiita terms accept`, until they accept the terms of use (version `2027-01-01`) with `qiita terms accept` or at the prompt after `qiita login`; and upgrade `qiita` / `qiita-admin` with the deploy, because an older CLI has no `qiita terms accept` (until then it can accept with the two `curl` calls in [first-deploy.md](docs/runbooks/first-deploy.md) §6).
- `[operator]` (#1125) **Upgrade every shared install of `qiita` / `qiita-admin` with the deploy.** `redeploy.sh` refreshes the CLI venv of the checkout it pulls ([redeploy.md](docs/runbooks/redeploy.md) §6); upgrade any other shared install by hand. An older `qiita-admin alignment rerun-blocks` reports `unknown_decide_after_s` 40 against this server's 44 s bound. The upgraded `qiita-admin token revoke-all` requires `--origin O` or `--all`: a script or runbook step that runs it with neither is refused with exit 2, so add `--all` to keep revoking every token.
- `[operator]` (#1125) **Right after the restart, before any other HTTP step in buckets 4–5: each person who runs one accepts the terms with their own token.** Acceptance is per person: one operator's acceptance does not cover another operator, or an admin running `qiita-admin` over HTTP. With the upgraded CLI, run `qiita terms accept` with your existing token, or `qiita login` and answer `y` at the prompt; `qiita whoami` then shows `"terms_acceptance": "accepted"`. Every HTTP step after this one, another PR's `qiita ticket submit` or `qiita-admin` call over HTTP and bucket 5's checks included, answers 403 naming `qiita terms accept` to a person who has not accepted.

### 5. Verify

- `[operator]` (#1125) **Sign in.** `qiita login` with the upgraded CLI must complete, which confirms bucket 2's check that LoginRocket keeps the return address's `n` ([authrocket-realm-setup.md](docs/runbooks/authrocket-realm-setup.md), "App or login URL"). If every sign-in fails with a 401 and `[admin]` `sudo journalctl -u qiita-control-plane` shows `login handoff refused: refusal=missing_n`, it does not.
- `[operator]` (#TBD) **Sign in to the web pages from a browser**, once in Firefox or Safari and once in Chrome, as yourself: open `https://qiita-miint.ucsd.edu/auth/login?next=/settings` and sign in. It must land on Settings signed in ("Sign out" in the header, and the "Show the matching qiita command" setting, which only a signed-in user gets), or on the terms prompt first and on Settings after accepting. Then "Sign out" must land on `/` with "Sign in" in the header. The browser tier checks this against a stand-in for AuthRocket, not against AuthRocket itself. A sign-in that comes back to the page signed out in one browser only is the browser dropping the session cookie: tell the owner, with the browser and its version.
- `[admin]` (#1125, #TBD) In `make verify-deploy`'s output: the `terms` row passes and prints version `2027-01-01` (red: [redeploy.md](docs/runbooks/redeploy.md) §7; `SKIP_TERMS` skips it), and the preflight rows `terms-file` (version `2027-01-01`; a `skip` that names the interpreter means it predates the terms module, so set `CP_PY` as §7 says) and `endpoint-url` pass. (#TBD) So do `about`, `es-mx`, `nginx-static`, `page-headers` and `hsts`; the last three need `QIITA_HOSTNAME` set, and skip without it. Each red one's cause and fix are in redeploy.md §7; a 403 or 404 on `nginx-static` means nginx's worker user cannot read `/opt/qiita/control-plane/src/qiita_control_plane/static/`, and nginx's error log names the path.
- `[operator]` (#1095) After a fresh `qiita login` as a wet_lab_admin or system_admin (a token minted before this deploy lacks `read_masked:export`, and a run is `missing` to an account that can read none of its prep_samples, and to every account when all of the run's prep_samples are retired or ENA-flagged), `qiita mask export --run <a recent instrument_run_id> --mask-idx <M> --allow-partial --output-dir /tmp/mask-export-check --data-plane-url grpc+tls://<fqdn>:443` writes at least one `<accession>.QM<n>` file: the new roster and ticket routes, end to end. Pick `<M>` from the masks already published (`SELECT DISTINCT mask_idx FROM qiita.exported_processing WHERE mask_idx IS NOT NULL AND NOT retired`): the export publishes a `QP` for each mask of `<M>`'s group that the run's exported prep_samples resolve to, which locks that mask's settings. Remove `/tmp/mask-export-check` after.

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

  Save the output before acting on it: a later run lists different rows, since deleting a pool removes all of its tickets and the other rows stay. For each row, by state, tell the submitter (`display_name`) to resubmit with `qiita submit-golay-demux`, the same arguments and `--index-reads-not-rc`:
  - `pending`, `queued` or `processing`: first `qiita-admin ticket cancel <work_ticket_idx>`.
  - `failed`, `no_data` or `cancelled`: resubmit only.
  - `completed`: the pool's reads were demuxed in the wrong orientation. First a system_admin runs `qiita delete-sequenced-pool --sequencing-run-idx <sequencing_run_idx> --sequenced-pool-idx <sequenced_pool_idx> --force`; the resubmit's `--preflight-blob` creates the pool again.

- `[operator]` (#1128) The rebuilt `bcl-convert-4.5.4.sif` (used by `bcl-convert` and `golay-demux`) carries the new entrypoint, with `<derived>` the `PATH_DERIVED` in `/etc/qiita/compute-orchestrator.env`:

  ```bash
  cd /tmp && sudo -u qiita-orch apptainer exec --no-home <derived>/images/bcl-convert-4.5.4.sif grep -c -e '--strict-mode true' -e 'ulimit -Sn' /opt/qiita/entrypoint.sh
  ```

  Expect `3` (the comment line naming strict mode, the `ulimit` line and the flag). `0` means the deploy's auto-build did not rebuild it: build it by hand as [`docs/container-images.md`](docs/container-images.md) shows (`sudo env PATH_DERIVED=<derived> bash scripts/build-sif.sh bcl-convert`, then the `chown` of the SIF and its `.buildhash` to `qiita-orch`).

### 6. After the deploy verifies green

- `[admin]` (#TBD) **Point AuthRocket's "Terms of service" link at the terms this deploy serves.** In the AuthRocket realm's settings, change the "Terms of service" URL from `https://qiita.ucsd.edu/static/qiita_data_terms_of_use.html` to `https://qiita-miint.ucsd.edu/terms`, then open the sign-up page's terms link: it must show the page with version `2027-01-01`.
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

### If this deploy is rolled back

- `[admin]` (#1125) **A code-only rollback needs no down migration:** the old code mints tokens without `api_token.origin` and the fill trigger sets it, and the other new columns and tables have defaults, are nullable, or are not read by the old code. **Note the time before the rollback's redeploy starts**: run `date -Iseconds` right before starting it (`make redeploy` does not pause right before its restart) and keep its output with the deploy log; rolling forward again needs it. A time earlier than the restart counts more tickets as changed after it; a dismissal made or a run started between the noted time and the restart is then left in place.
- `[operator]` (#1125) **Roll back every shared install of `qiita` / `qiita-admin` with the server:** a new CLI's five notice-writing exports stop against the old server, which has no `GET /api/v1/terms`.
- `[admin]` (#1125) **When rolling forward again, right after the roll-forward restart: clear what the old code's reruns left.** A ticket that the old code reran (`qiita ticket run`, `qiita ticket redrive`, `qiita-admin alignment rerun-blocks`) keeps the dismissal of its earlier failure, which hides a new failure from "needs your attention", and the `started_at` of its earlier run. `<rollback>` is the time noted right before the rollback's redeploy started, ISO-8601 with its UTC offset (e.g. `2027-01-05T14:03:12-08:00`). If none was noted, this lists the control plane's recent starts and stops; take the timestamp of the `Started` line that matches when the rollback deploy ran. If no line matches either (the journal has rotated past it), use the earliest time the rollback's redeploy could have started (from the shell history or the redeploy log), or accept that the clean-up cannot be bounded: a ticket the old code reran then keeps the dismissal that hides its later failure, and the `started_at` of its earlier run. The lines carry no build SHA (`build.env` and the landing footer show only the build running now), so match by time. A crash restart (`Scheduled restart`) or a reboot adds lines of its own:
  ```
  sudo journalctl -u qiita-control-plane -o short-iso | grep -E '(Started|Stopped).*Qiita Control Plane|Scheduled restart' | tail -n 20
  ```
  Then run both statements in one transaction, with `<rollback>` substituted:
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; psql "$DATABASE_URL" -v ON_ERROR_STOP=1' <<'SQL'
  BEGIN;
  DELETE FROM qiita.work_ticket_dismissal d USING qiita.work_ticket t WHERE t.work_ticket_idx = d.work_ticket_idx AND d.dismissed_state = 'failed' AND d.dismissed_at < '<rollback>' AND t.updated_at >= '<rollback>';
  UPDATE qiita.work_ticket SET started_at = NULL WHERE started_at < '<rollback>' AND updated_at >= '<rollback>';
  COMMIT;
  SQL
  ```
  Both also match a ticket that changed after `<rollback>` without a rerun, and the later they run after the roll-forward, the more such tickets there are. The DELETE then puts the ticket back on its originator's list, to dismiss again. The UPDATE clears `started_at`, shown as unknown, on each ticket that was running at the rollback and finished or otherwise changed after it, as well as on the tickets the old code reran, and the `work_ticket_set_updated_at` trigger sets each such ticket's `updated_at` to the time of the UPDATE.

### Notes (no host action)

- (#1095) `qiita mask export` replaces `qiita-admin masked-read-export`: any signed-in user exports the masked reads of the prep_samples they may read, named by `--study QS<n>`, `--biosample QB<n>` or `--run <instrument_run_id>` (`--sequenced-pool-idx` is gone). Its scope, `read_masked:export`, is on every human role; a token minted before this deploy lacks it, so users `qiita login` again (or mint a new PAT) before their first export, as the stale-token 403 tells them. Removed: `GET /admin/sequenced-pool/{idx}/masked-read-export`, `POST /admin/masked-read-export/ticket`, `POST /exported-identifier/mask`, `POST /exported-processing/mask` and the `admin:masked_read_export` scope; a token still carrying that scope keeps working. New: `GET /read-masked/export`, `POST /read-masked/export/ticket`.
- (#1125, #TBD) The client-facing changes are in [`docs/changelog-pending/web-ui-api.md`](docs/changelog-pending/web-ui-api.md) and [`docs/changelog-pending/web-ui.md`](docs/changelog-pending/web-ui.md). What an operator relays to users: every human, admins included, accepts the terms of use (version `2027-01-01`) before the API answers them (bucket 4's notice; `qiita terms show` prints the full text); `qiita` / `qiita-admin` are upgraded with the deploy, since an older CLI has no `qiita terms`; against an older server a new CLI's new filters are ignored, its new profile fields are dropped without an error, and its five exports that write the data-user notice (`qiita assembly export`, `qiita feature-table build`, `qiita feature-table select`, `qiita mask export`, `qiita mask syndna-read-count`) stop, because the older server has no `GET /api/v1/terms`; (#TBD) the web pages are at `https://qiita-miint.ucsd.edu/`, where anyone can browse the public studies and references and a signed-in user sees their studies and work tickets; the browser sign-in no longer shows a token to copy, so a user who needs one for `qiita` installs it and runs `qiita login`; the work-ticket digest email's subject prefix changes from `[qiita-miint]` to `[Qiita]`, so a mail filter on the old prefix stops matching.
- (#1123) `golay-demux` 1.0.0 and `golay-demux-fastq` 1.0.0 each gain an optional `index_reads_are_rc` context field (boolean, default `true`) in place at the deploy's action sync; no version bump. A ticket that omits it runs as before: the `golay_demux` job reverse-complements each index read. `false` matches each index read as read, for a run whose index reads are the Golay codeword itself; `qiita submit-golay-demux --index-reads-not-rc` sets it, so users need an updated `qiita` CLI to use it. Before the deploy's action sync, the running 1.0.0s accept the field and map it to nothing, so a ticket carrying it runs with index reads reverse-complemented (bucket 5 finds any). Both workflows' `golay_demux` step now fails a ticket (bad input) when, on up to `_ORIENTATION_CHECK_READS` index reads, more decode through the Golay cloud to a roster barcode in the other orientation than in the one the ticket uses, and at least `_ORIENTATION_REFUSAL_MIN_MATCHES` do (both in `jobs/golay_demux.py`); both 1.0.0 descriptions say so, synced in place; a ticket redriven after the deploy runs the check too.

- (#1128) The `bcl-convert-4.5.4.sif` image rebuilds on deploy (its `entrypoint.sh` changed). It runs the `bcl_convert` step of both `bcl-convert` and `golay-demux`: the step raises its open-file soft limit to the hard limit and runs bcl-convert with `--strict-mode true`, so a BCL file it cannot open fails the ticket instead of becoming no-calls.

- (#TBD) nginx now serves the control plane's static files from disk and sends `Strict-Transport-Security: max-age=86400` (this host name only) on every answer of the 443 server; `activate.sh` renders the config as before, so there is no host step. A browser that has seen it refuses plain http to this host for a day. A longer `max-age` comes in a later PR, once this deploy has shown no problem.
- (#TBD) New scope `admin:translation_read` on the wet_lab_admin and system_admin roles, for `qiita-admin translation list` and the pages' `/admin/translation`; a token minted before this deploy lacks it, so `qiita-admin translation list` answers 403 to that token, and works after `qiita-admin login`. A browser session started after the deploy carries it.
- (#TBD) `CONTENT_LANGUAGE` in `control-plane.env` is optional: the language of user-entered text (study titles, abstracts), `en-US` when unset. Any value other than `en-US` or `es-MX` keeps the control plane down at boot.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

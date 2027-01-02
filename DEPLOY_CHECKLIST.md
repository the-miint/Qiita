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

- `[admin]` (#1143) **Before the deploy: every study below 25000 is a classic import.** The web pages open a study by its classic id when the number is below 25000 (`/study/<id>`) and show that id on its page, which holds only while every study there came from legacy Qiita. Lists the studies below 25000 created before the first study at or above it; must print no rows (it printed none on 2026-12-23, per the owner). A row is a study minted here before the bump to 25000: tell the owner before the deploy.
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; \
      psql "$DATABASE_URL" -tAc "SELECT idx, title, created_at FROM qiita.study WHERE idx < 25000 AND created_at < (SELECT min(created_at) FROM qiita.study WHERE idx >= 25000)"'
  ```

### 3. Migrations

- `[operator]` Run `make migrate` — adds:
  - (#1143) `20261227000000_api_token_csrf_value`: `api_token.csrf_value`, set only on a browser session's token, and its CHECK; no existing row gets a value. `20261228000000_user_ui_preferences_settled_at`: the nullable `user.ui_preferences_settled_at`, set for every user whose `ui_language`, `ui_color_scheme` or `ui_density` is not `''` (the host had no such user on 2026-12-29, per the owner) and NULL for the others. No out-of-band setup. Each sets `lock_timeout` to 3 s for its ACCESS EXCLUSIVE lock on `api_token` or `user`: behind a long transaction on that table, it fails with `canceling statement due to lock timeout`, and nothing of that file is applied (the next step says what to do then). Without the bound, the API's reads and writes on that table would queue behind the migration's own wait.
- `[admin]` (#1143) **If `make migrate` fails with a lock timeout on `20261227000000_api_token_csrf_value` or `20261228000000_user_ui_preferences_settled_at`:** the first query below prints the newest migration recorded as applied; it is earlier than the one that failed, which shows that the failed file left nothing behind (the files before it in the same run stay applied). The second lists the sessions in this database that hold a lock on `qiita.api_token` or `qiita.user` or are waiting for one, oldest transaction first. `holds` is `t` for a session that holds a lock on one of them and `f` for one that only waits. A row whose `state` and `open_for` are empty and whose `query` reads `<insufficient privilege>` belongs to another database role, whose session details this role cannot read without `pg_read_all_stats`; those rows sort first. To see them in full, whoever administers the Postgres server runs the same query there as the superuser (a DBA step, as [first-deploy.md](docs/runbooks/first-deploy.md) §0.2 frames such steps); the command is below the first block. The migration's own wait has already ended, so `pg_blocking_pids` has nothing to report. The running API takes short-lived locks on these tables, so its sessions appear as holders with a short `open_for`; they are not what timed the migration out. The first query's `max(version)` is what counts as applied, not dbmate's output: dbmate (2.32.0 when checked; `make migrate` installs the latest release when `~/.local/bin/dbmate` is absent) printed `Applied:` and the file's name for a file that then failed on the lock timeout and was not applied. Rerun `make migrate` once no holder (`holds` = `t`) has an `open_for` near or over the 3 s bound:
  ```
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; psql "$DATABASE_URL" -tAc "SELECT max(version) FROM public.schema_migrations"'
  sudo -u qiita-api bash -c 'set -a; source /etc/qiita/control-plane.env; set +a; psql "$DATABASE_URL"' <<'SQL'
  SELECT a.pid, a.usename, a.application_name, l.holds, a.state, now() - a.xact_start AS open_for, left(a.query, 80) AS query
    FROM pg_stat_activity a
    JOIN (SELECT pid, bool_or(granted) AS holds FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN ('qiita.api_token'::regclass, 'qiita.user'::regclass) GROUP BY pid) l ON l.pid = a.pid
   WHERE a.pid <> pg_backend_pid()
   ORDER BY a.xact_start NULLS FIRST;
  SQL
  ```
  On the Postgres server, as its administrator:
  ```
  sudo -u postgres psql -d qiita_miint <<'SQL'
  SELECT a.pid, a.usename, a.application_name, l.holds, a.state, now() - a.xact_start AS open_for, left(a.query, 80) AS query
    FROM pg_stat_activity a
    JOIN (SELECT pid, bool_or(granted) AS holds FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN ('qiita.api_token'::regclass, 'qiita.user'::regclass) GROUP BY pid) l ON l.pid = a.pid
   WHERE a.pid <> pg_backend_pid()
   ORDER BY a.xact_start NULLS FIRST;
  SQL
  ```

### 4. Deploy

- (#1143) **From `activate.sh`'s file sync until the control plane's restart, `GET /` and `GET /terms` answer 500.** The running control plane renders both pages from `templates/landing.html` and `templates/terms.html`, which this deploy moves into `templates/pages/`, and the sync (`rsync --delete` into `/opt/qiita/control-plane/`) removes the old files while that process still serves. Between the sync and the restart, `activate.sh` runs, among its other steps, `uv sync`, the catalog compile, the actions sync and the SIF builds, and then waits for the data plane to go idle, for up to `QIITA_DP_IDLE_WAIT_S` seconds in the deploy's environment (3900 when unset; `0` skips the wait). The 500s end at the restart.

### 5. Verify

- `[operator]` (#1143) **Sign in to the web pages from a browser**, once in Firefox or Safari and once in Chrome, as yourself: open `https://qiita-miint.ucsd.edu/api/v1/auth/login?next=/settings` and sign in. It must land on Settings signed in ("Sign out" in the header, and the "Show the matching qiita command" setting, which only a signed-in user gets), or on the terms prompt first and on Settings after accepting. Then "Sign out" must land on `/` with "Sign in" in the header. The browser tier checks this against a stand-in for AuthRocket, not against AuthRocket itself. A sign-in that comes back to the page signed out in one browser only is the browser dropping the session cookie: tell the owner, with the browser and its version.
- `[admin]` (#1143) In `make verify-deploy`'s output, the rows `about`, `es-mx`, `nginx-static`, `page-headers` and `hsts` pass; the last three need `QIITA_HOSTNAME` set, and skip without it. Each red one's cause and fix are in [redeploy.md](docs/runbooks/redeploy.md) §7; a 403 or 404 on `nginx-static` means nginx's worker user cannot read `/opt/qiita/control-plane/src/qiita_control_plane/static/`, and nginx's error log names the path.

### 6. After the deploy verifies green

_None yet._

### If this deploy is rolled back

_None yet._

### Notes (no host action)

- (#1143) The client-facing changes are in [`docs/changelog-pending/web-ui.md`](docs/changelog-pending/web-ui.md). What an operator relays to users: the web pages are at `https://qiita-miint.ucsd.edu/`, where anyone can browse the public studies and references and a signed-in user sees their studies and work tickets; the browser sign-in no longer shows a token to copy, so a user who needs one for `qiita` installs it and runs `qiita login`; the work-ticket digest email's subject prefix changes from `[qiita-miint]` to `[Qiita]`, so a mail filter on the old prefix stops matching; a `qiita` installed from main between this PR's merge and this deploy answers 404 to `qiita study get --study-export-id` until the deploy, and an older `qiita` keeps working after it.
- (#1143) nginx now serves the control plane's static files from disk and sends `Strict-Transport-Security: max-age=86400` (this host name only) on every answer of the 443 server; `activate.sh` renders the config as before, so there is no host step. A browser that has seen it refuses plain http to this host for a day.
- (#1143) New scope `admin:translation_read` on the wet_lab_admin and system_admin roles, for `qiita-admin translation list` and the pages' `/admin/translation`; a token minted before this deploy lacks it, so `qiita-admin translation list` answers 403 to that token, and works after `qiita-admin login`. A browser session started after the deploy carries it.
- (#1143) `CONTENT_LANGUAGE` in `control-plane.env` is optional: the language of user-entered text (study titles, abstracts), `en-US` when unset. Any value other than `en-US` or `es-MX` keeps the control plane down at boot.

## Deployed history

Past deploys live one file each in [`docs/deploy-archive/`](docs/deploy-archive/) — newest
first in its [index](docs/deploy-archive/README.md). `/deploy-archive` writes the next one
there when a deploy closes out.

(This heading has no content under it by design, and is not dead weight: it terminates the
`sed` range that prints `## Pending deploy` for the operator and for `/deploy-note`. See
`test_deployed_history_heading_pins_the_live_section_boundary`.)

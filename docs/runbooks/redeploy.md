# Redeploy (incremental) runbook

**Purpose.** Operator runbook for deploying changes onto an
**already-running** host — the incremental counterpart to
[`first-deploy.md`](first-deploy.md). Use this when `main` (plus any
just-merged PRs) is ahead of what the host is running and you want to
roll all of it out in one go. This runbook is the **single source of
truth for the deploy procedure**; `DEPLOY_CHECKLIST.md` and `CLAUDE.md` point
here rather than restating the lifecycle.

**The model in one line** (the *why* lives in CLAUDE.md "Deployments"):
you do **not** assemble the deploy yourself — the `## Pending deploy`
section of `DEPLOY_CHECKLIST.md` is already the consolidated, ordered,
deduplicated checklist of everything merged but not yet deployed, folded
in by each PR as it merged. Your job is to run that checklist, then
archive it.

This runbook is the *fixed skeleton* (the order and the invariants); the
*variable* per-deploy steps live in `## Pending deploy`.

Account labels (`[operator]`, `[admin]`) mean exactly what they mean in
[`first-deploy.md`](first-deploy.md#account-model); see there for the
privilege model. Substitute your host's FQDN for `QIITA_HOSTNAME`
throughout (the live deploy is `qiita-miint.ucsd.edu`).

---

## 0. Fast path: one command (recommended)

On an established host the whole skeleton below runs from a **single command
on your `[admin]` account**:

```bash
# [admin] root-run; sudo -u's into the operator (qiita) for pull/migrate and
#         into qiita-api/qiita-orch for the verify checks. Substitute the clone
#         path + FQDN for your host.
sudo make -C /home/qiita/qiita-miint redeploy QIITA_HOSTNAME=qiita-miint.ucsd.edu
```

The data-plane instances, peers and bind address come from
`/etc/qiita/data-plane.env`, so this command carries no scaling variables; see
[`data-plane-scaling.md`](data-plane-scaling.md). The one exception is a deploy after
removing a port: it stops before installing anything while that instance's unit is
running or enabled, unless run with `QIITA_DP_DISABLE_REMOVED=1`
([Fewer instances on this host](data-plane-scaling.md#fewer-instances-on-this-host)).

`deploy/redeploy.sh` drives steps 2–8 in order: pull (as the operator) →
print buckets 1 & 2 and pause for you to apply them (only when they hold real
steps — see below) → `preflight` → migration gate → `local-deploy.sh` → native
venv refresh → miint stage → checkout CLI-venv refresh → `verify`, then prints
the deployed commit for the §8 archive hand-off. Key behaviors:

- It **reads `DATABASE_URL` from `control-plane.env` itself** (it is root) and
  hands it to the operator's `make migrate`, so the operator's shell needn't
  have it and you migrate exactly the DB `activate.sh`'s guard checks.
- The migration gate stays **out-of-band**: it *refuses* if anything is
  pending unless you pass `RUN_MIGRATE=1` (which applies after a typed
  confirm — never silently). `activate.sh`'s guard is the backstop.
- **It only stops to ask when there is real work or a real decision** — it does
  not pause on no-ops, and it does not prompt to do work it has already proven is
  needed. The buckets 1 & 2 acknowledgment is skipped when both are empty in
  `DEPLOY_CHECKLIST.md` (nothing to apply out-of-band → nothing to confirm). The
  two venv refreshes (§6, steps 5 and 6) are **not** skippable — they run every
  deploy, prompting only for a *separate* native checkout the script didn't pull;
  §6 carries why "already current" is not something a deploy can establish. miint
  staging is gated on a real check: a
  `stage-miint --check` probe skips it when the staged build still matches the
  mirror and stages automatically otherwise — so the two prompts that used to
  fire on every deploy are gone.
- `ASSUME_YES=1` skips the interactive acks (automation); `SKIP_STAGE_MIINT=1`
  skips the miint stage; `FORCE_STAGE_MIINT=1` forces it even when `--check` says
  it is current (use after a mirror bump the `HEAD` can't see, or to recover a
  partial stage); `SKIP_NATIVE_REFRESH=1` / `SKIP_CLI_REFRESH=1` skip the step-5 /
  step-6 venv refreshes, which otherwise run every deploy and abort it on failure.
  `FORCE_NATIVE_REFRESH=1` / `FORCE_CLI_REFRESH=1` no longer do anything — they
  overrode a skip that no longer exists. Where the refresh runs, the script says so
  and refreshes regardless; where it is skipped they are silent.

This **root-run, drop-into-each-account** model is why it works where the
operator account has **no sudo** (the documented default — see
[`first-deploy.md`](first-deploy.md#account-model)); it mirrors how
`local-deploy.sh` already runs as root and `sudo -u qiita` for the build. The
manual steps below remain the source of truth for *what* each step does and
are your fallback when you want to drive one by hand (e.g. resolving a
migration pre-check that the gate surfaces).

---

## 1. Read the Pending-deploy checklist

```bash
# [operator]
git -C ~/qiita-miint fetch origin
sed -n '/^## Pending deploy/,/^## Deployed history/p' ~/qiita-miint/DEPLOY_CHECKLIST.md
```

That section is your deploy, in six ordered buckets: **1. Env vars**,
**2. One-time host setup**, **3. Migrations**, **4. Deploy**,
**5. Verify**, **6. After the deploy verifies green**, plus **If this
deploy is rolled back** (what to do on a rollback, and on rolling forward
again after one) and **Notes** (no host action). The bucket order *is*
the dependency order — buckets 1–3 must complete before the bucket-4
restart, and bucket 6 must not run until bucket 5 is green. Steps 2–6
below are those buckets with the surrounding mechanics; if the checklist
and this runbook ever disagree on order, the runbook's order wins (it
encodes the invariants).

Bucket 6 is for the irreversible cleanup a deploy earns only by
succeeding — today, retiring the now-unread `HMAC_SECRET_KEY`. Anything
that destroys your ability to roll back belongs here, never in bucket 1:
until verification passes, the *old* build's secrets are the rollback
path, and the new build ignores what it doesn't read.

## 2. Pull source onto the host

```bash
# [operator] fast-forward the clone so migration files + workflows exist locally
git -C ~/qiita-miint pull --ff-only
```

We pull here (not via `local-deploy.sh`'s own pull) so the migration
files are present for the migrate step *before* the deploy script runs.
The deploy step therefore runs with `SKIP_PULL=1`.

`sudo make redeploy` does this same pull as its step 1. When that pull
changes `deploy/redeploy.sh` or `deploy/_common.sh`, the script re-execs
the pulled copy, so the log shows the banner and step 1 twice — expected,
and the second pull is a no-op. It aborts if that happens twice over.

## 3. Apply env-var (bucket 1) and one-time host setup (bucket 2)

Run buckets 1 and 2 of the Pending-deploy checklist verbatim. Env vars
first; everything `from_env()` requires must be in place before the
deploy-time restart, or the affected unit won't come back up. The actual
commands (and which `<scratch>`/FQDN values to substitute) are in the
checklist — copy/paste from there.

Then confirm the config/secret files are mutually consistent **before** the
restart — this catches the silent runtime failures (`PATH_SCRATCH` drift across
the three env files, a Flight signing keypair mismatch between CP and DP, a
missing or mis-permed token file) up front rather than at first request:

```bash
# [admin] read-only; prints non-secret fingerprints, never the values
sudo make -C ~/qiita-miint preflight
```

## 4. Apply migrations

> Doing the §0 fast path? Skip this — `redeploy.sh` runs the gate for you,
> reading `DATABASE_URL` from `control-plane.env` (it is root) and handing it to
> the operator's `make migrate`, so you need neither the ACL nor `DATABASE_URL`
> in your shell. The manual route below is for driving the step by hand.

```bash
# [operator] DATABASE_URL must be in your shell, pointing at the SAME DB as
#            control-plane.env (the guard, running as root, checks that one).
#            With the operator config-read ACL in place (first-deploy.md §0.1),
#            just source it:  set -a; . /etc/qiita/control-plane.env; set +a
#            Otherwise use the value from your provisioning / first deploy
#            (first-deploy.md step 1). A DATABASE_URL pointing elsewhere migrates
#            one DB while the guard checks another — the guard's "wrong-DB" hint
#            flags it.
make -C ~/qiita-miint migrate
```

**Any later step that needs `DATABASE_URL` in the shell — a `qiita-admin backfill`, a
`psql` check in a `DEPLOY_CHECKLIST.md` verify bucket — uses the same
`set -a; . /etc/qiita/control-plane.env; set +a` above.** Do not reach for
`grep -oP '^DATABASE_URL=\K.*'`: the value is quoted in the file, so a line grep
captures the quotes and the DSN parser refuses it with `scheme is expected to be
either "postgresql" or "postgres", got ''`. Sourcing lets the shell strip them.

`make migrate` runs `dbmate up` and is idempotent — already-applied
migrations are skipped. **This is a separate step on purpose:**
`local-deploy.sh` / `activate.sh` do not apply migrations (auto-applying
is unsafe for expand/contract changes). The deploy's migration guard
*does* refuse to restart services if any shipped migration is unapplied,
so forgetting this step fails the deploy loudly instead of producing
runtime 500s — but run it here anyway.

That guard queries the DB with `psql` (sourcing `DATABASE_URL` from
`control-plane.env` as root). On the rare host that has `dbmate` but no
`psql` client it refuses to proceed; install the postgres client, or —
having confirmed migrations are applied — re-run the deploy with
`SKIP_MIGRATION_GUARD=1`.

Verify nothing is pending (this is a manual pre-check; `activate.sh` runs the
same `public.schema_migrations` assertion automatically and aborts the deploy
before any restart if a migration is missing):

```bash
# [operator]
cd ~/qiita-miint/qiita-control-plane && \
  ~/.local/bin/dbmate --migrations-table public.schema_migrations status
```

## 5. Expand/contract migrations: mind the ordering

If the checklist contains a rename / drop / type-change split across two
migrations (expand then contract — see CLAUDE.md "Database migrations"),
only the **expand** half should be deployed alongside code that still
reads the old shape. Do not deploy a contract migration in the same
round as the code that stops using the old column unless every running
instance is already on the new code. For the single-host deploy this is
usually fine in one round; call it out if in doubt.

## 6. Run the deploy

```bash
# [admin]
sudo SKIP_PULL=1 QIITA_HOSTNAME=qiita-miint.ucsd.edu \
  /home/qiita/qiita-miint/deploy/local-deploy.sh
```

This builds the data-plane binary, rsyncs all four components +
`workflows/`, `deploy/`, `scripts/` and `docs/web-ui-bibliography.md` into
`/opt/qiita/incoming/`, then exec's `activate.sh`, which: stages into `/opt/qiita/`
(the bibliography into `/opt/qiita/docs/`, where the control plane reads it at
startup for the About page), `uv sync`s the Python venvs
(`--reinstall-package qiita-common` to defeat cross-package staleness),
**asserts every shipped migration is applied and aborts if not**, runs
`qiita-admin actions sync` (picks up new/changed workflow YAML),
renders `/etc/nginx/conf.d/qiita.conf` from the data-plane topology in
`/etc/qiita/data-plane.env` and runs `nginx -t` on it, installs systemd
units + dropins, waits for every local data-plane instance to have no
request in flight (up to `QIITA_DP_IDLE_WAIT_S`, default 3900 s, printing
`waiting for qiita-data-plane@50051 to go idle …` once a minute), restarts
the services whose env files are present (all data-plane instances in one
`systemctl restart`, each enabled so it starts at boot), and reloads nginx. The data plane's own
restart lets requests still running finish, for up to its unit's
`TimeoutStopSec`. See [`docs/deployments.md`](../deployments.md).

If the migration guard aborts here, you skipped or under-ran the migrate
step above — run `make migrate` and re-run this command.

> **The SLURM native compute env is refreshed separately from the service
> venvs — but `redeploy.sh` step 5 now does it for you.** `local-deploy.sh`
> only `uv sync`s the `/opt/qiita` *service* venvs. Native SLURM jobs run from
> the venv `SLURM_NATIVE_PYTHON` points at — a separate clone on the shared
> filesystem the compute nodes mount (e.g.
> `/home/qiita/qiita-miint/qiita-compute-orchestrator`). On every deploy that
> changes `qiita-common` or `qiita-compute-orchestrator`, that venv must be
> refreshed too, or a native job imports stale code (and can keep a stale cached
> miint extension) — issue #106.
>
> `sudo make redeploy` automates this (step 5, before the miint stage): it
> derives the checkout from `SLURM_NATIVE_PYTHON`, runs `uv sync
> --reinstall-package qiita-common` **as the checkout owner `qiita`** (never
> root — a root-owned `.venv` is the #80 footgun), and fails loud if the synced
> venv can't import. It skips cleanly when `SLURM_NATIVE_PYTHON` is unset (local
> backend), and `SKIP_NATIVE_REFRESH=1` opts out.
>
> **The refresh is otherwise unconditional**, and a confirm appears only for a
> *separate* native checkout the script didn't pull — on the same clone there is
> nothing for you to decide. **Do not reason from "nothing changed in this pull"**:
> pulling before you run the deploy makes every pull a no-op, and neither that nor
> an import of `qiita_common` can tell you the venv is current. Two production
> deploys shipped a stale venv on that reasoning.
>
> After the sync the script verifies by importing every dispatchable job module, so
> a job's own `from qiita_common.x import Y` is what fails — that catches a missing
> module and a missing NAME alike, which is what the two incidents were. The
> compute-node side (`probe/native-import`) runs the same check as the same module,
> and reports the failing module in its `err=` field.
>
> **miint staging is gated the same way.** Before staging, `redeploy.sh` runs
> `stage-miint --check` (as `qiita-orch`, same interpreter + env): it compares the
> staged build's fingerprint marker against what the mirror serves now (DuckDB
> version + platform locally; a `HEAD` on the extension URL for a same-version
> mirror bump) and **skips staging when they match, stages automatically when they
> don't** — no prompt either way. When `compute-orchestrator.env` sets
> `MIINT_EXTENSION_REPO`, the check compares against that repo instead, and the
> stage installs from it. Any uncertainty (no marker, network failure, a
> mirror that returns no `ETag`/`Last-Modified`) re-stages, never skips on doubt.
> `FORCE_STAGE_MIINT=1` stages unconditionally — use it after a mirror bump the
> `HEAD` can't see, or to recover a partial stage; `SKIP_STAGE_MIINT=1` skips
> entirely.
>
> If you run `local-deploy.sh` directly (not via `redeploy.sh`), or skipped the
> step, refresh it by hand:
> ```bash
> # [operator] in the SLURM_NATIVE_PYTHON checkout, on the shared FS.
> # Absolute uv + login shell are both required: sudo's secure_path excludes
> # /usr/local/bin, so bare `uv` reports "command not found".
> sudo -u qiita bash -lc 'cd <native-checkout>/qiita-compute-orchestrator && /usr/local/bin/uv sync --reinstall-package qiita-common'
> ```
> The next native job FORCE-installs miint from the mirror, overwriting any
> stale cached extension. Bucket-5 `compute-readiness` confirms both
> (`probe/native-import=ok`, `probe/miint-read-fastx=ok`).
>
> **The operator's checkout CLI venv is refreshed too (step 6).** `uv run qiita` /
> `qiita-admin` run from the checkout's `qiita-control-plane` venv, which is a
> THIRD tree — neither the `/opt/qiita` service venvs (refreshed by `activate.sh`)
> nor the SLURM native venv (step 5) cover it. A pull that bumps `qiita-common`
> without a version change leaves a plain `uv sync` skipping the unchanged-version
> path-dep, so the CLI ImportErrors on a newly-added symbol. `redeploy.sh` step 6
> runs `uv sync --reinstall-package qiita-common` in
> `$QIITA_CLONE/qiita-control-plane` **as the checkout owner `qiita`** (never
> root), every deploy — unconditional for the same reason step 5 is, with
> `SKIP_CLI_REFRESH=1` as the opt-out. If you run
> `local-deploy.sh` directly and hit the ImportError, refresh by hand:
> ```bash
> # [operator] in the checkout where you run `uv run qiita` / `qiita-admin`
> # (same absolute-uv + login-shell requirement as above)
> sudo -u qiita bash -lc 'cd <checkout>/qiita-control-plane && /usr/local/bin/uv sync --reinstall-package qiita-common'
> ```

## 7. Verify

```bash
# [admin] one command runs the generic post-deploy checks with the correct
#         run-as baked in for each — health aggregate, workflow actions list,
#         compute-readiness, the CP miint LOAD, and ENA reachability. Use this;
#         do NOT hand-copy the individual invocations (that is how the
#         compute-readiness run-as bug recurred every deploy — see below).
sudo make -C ~/qiita-miint verify-deploy QIITA_HOSTNAME=qiita-miint.ucsd.edu
```

`make verify-deploy` (via `deploy/verify.sh`) runs, each with the account +
env file it actually needs:

- **health** — `curl -fsS https://$QIITA_HOSTNAME/health` (CP+CO+DP aggregate
  + per-service pills), falling back to the localhost checks if TLS isn't up;
- **workflow actions** — as `qiita-api` sourcing `control-plane.env`,
  `SELECT action_id, version, enabled FROM qiita.action ORDER BY action_id;`;
- **compute-readiness** — as **`qiita-orch`** sourcing
  **`compute-orchestrator.env`** (NOT `qiita-api`/`control-plane.env`): the
  command subprocesses into the orchestrator venv, reads `COMPUTE_BACKEND` /
  `SLURM*` from that env, and reads the `0400 qiita-orch` `co-to-cp.token` —
  none of which `qiita-api` can reach. Its SLURM probe job contributes the
  `probe/*` rows, run on a compute node rather than the head node;
- **cp-miint** — as `qiita-api` sourcing `control-plane.env`, LOADs miint +
  httpfs from the staged `MIINT_EXTENSION_DIRECTORY`. Red means
  `long-read-assembly` fails at submission and ENA import at resolve;
- **ena-reachability** — as `qiita-api` sourcing `control-plane.env` when it is
  readable, HEADs `https://www.ebi.ac.uk`. Red means outbound HTTPS from this
  host to the ENA archives is blocked, so **every** ENA import fails at
  metadata resolve. Its compute-node counterpart is the
  `probe/ena-from-compute` row above, which HEADs `www.ebi.ac.uk` and
  `ftp.sra.ebi.ac.uk` from a compute node and, red, means every import's
  download step fails. Beside it, `probe/sra-from-compute` HEADs NCBI's SRA
  bucket (`sra-pub-run-odp.s3.amazonaws.com`); red, it means every run is
  downloaded from ENA instead, so imports still land, more slowly. All answer
  for egress only — the fetch itself runs through DuckDB httpfs, so a proxy or
  CA problem confined to httpfs still surfaces first at the import;
- **terms** — `GET http://localhost:8080/api/v1/terms` on the running control
  plane; green prints the version it serves. Red prints the answer's detail: a
  503 means the control plane could not use its terms file at startup (its
  journal names the cause and the path) or `QIITA_ENDPOINT_URL` is unset (what
  that breaks: its entry under *Configuration* in [`auth.md`](../auth.md)). Fix
  it and restart the service;
- **about** — `GET http://localhost:8080/about` on the running control plane;
  green when the page carries the design references the control plane rendered
  from `/opt/qiita/docs/web-ui-bibliography.md` at startup. Red when that file
  could not be read (the journal names the cause and the path): put the file
  back (re-run the deploy) and restart the service;
- **es-mx** — the same page with `Accept-Language: es-MX`; green when it renders
  in es-MX, from the catalog the deploy compiled. A 500 means the control plane
  could not read that catalog (the journal names the path): re-run the deploy,
  which compiles the catalogs, and restart the service;
- **nginx-static**, **page-headers**, **hsts** — through
  `https://$QIITA_HOSTNAME`, so through the nginx config the deploy rendered
  (skipped when `QIITA_HOSTNAME` is unset). `nginx-static`: nginx serves
  `/static/pages/app.css` from disk (`/opt/qiita/control-plane/src/qiita_control_plane/static/`)
  as `text/css` with `X-Content-Type-Options: nosniff`; a 403 or 404 means nginx's
  user cannot read that directory, and a 200 without the header means the request
  reached the control plane instead (is `/etc/nginx/conf.d/qiita.conf` the rendered
  one, and was nginx reloaded?). `page-headers`: `/about` carries the control
  plane's `Content-Security-Policy`, `X-Content-Type-Options` and
  `Referrer-Policy` once each. `hsts`: both answers carry the same
  `Strict-Transport-Security` with a `max-age` above 0.

Then the `deploy/preflight.sh` fingerprint summary, as its own row. Preflight's
`terms-file` row loads the checkout's copy of the terms file with the control
plane's own loader, in the first control-plane interpreter it finds (`CP_PY`,
then the checkout's venv, then the deployed one). It passes with the version the
loader read, fails with the loader's cause and path, and skips, naming the
interpreter, when that interpreter has no `qiita_control_plane.terms`; set
`CP_PY` to one built from this checkout to run it. Its `endpoint-url` row fails
when `control-plane.env` does not set `QIITA_ENDPOINT_URL`.

A preflight or verify row that reads an env file directly skips when the caller
cannot read it, saying which of three holds: the file is absent (a first
deploy), it exists but cannot be read, or it sits behind a directory the caller
cannot search.

**Escape hatches.** Each row has one, set in the environment of the
`make verify-deploy` call; use them only to get past a check you have already
diagnosed, never to make a red deploy read green. `SKIP_HEALTH`, `SKIP_ACTIONS`,
`SKIP_COMPUTE_READINESS`, `SKIP_CP_MIINT`, `SKIP_ENA_REACHABILITY`,
`SKIP_TERMS`, `SKIP_ABOUT`, `SKIP_ES_MX`, `SKIP_NGINX_HEADERS` (the three nginx
rows), `SKIP_PREFLIGHT` (passed through to `preflight.sh`), and `SKIP_SLURM_PROBE`,
which drops the whole SLURM probe job — every `probe/*` row, including
`ena-from-compute`, `sra-from-compute`, `native-import`, the miint probes and shared-fs. There is no
per-row hatch on the compute side: `SKIP_ENA_REACHABILITY` skips the
control-plane row only. A skipped row prints as `skip`, not `pass`, and
`verify.sh` exits non-zero only on an *attempted* check that failed.

If you need to run compute-readiness by hand (e.g. `make` is unavailable), the
**correct** form is — matching [`first-deploy.md`](first-deploy.md) §10d:

```bash
# [admin] primary: qiita-admin on PATH for qiita-orch
sudo -u qiita-orch bash -c 'set -a; source /etc/qiita/compute-orchestrator.env; set +a; \
  /home/qiita/.local/bin/qiita-admin compute-readiness'

# [admin] PATH-independent fallback: the module the wrapper subprocesses into
sudo -u qiita-orch bash -c 'set -a; source /etc/qiita/compute-orchestrator.env; set +a; \
  /opt/qiita/compute-orchestrator/.venv/bin/python -m qiita_compute_orchestrator.cli.compute_readiness'
```

Run every check in the Pending-deploy bucket-5 list (those are the
deploy-*specific* asserts on top of `make verify-deploy`), plus anything the
Notes bucket flags for downstream clients. When it passes, capture the
deployed commit and hand it off for archiving:

```bash
# [operator] the commit now running on the host — report this for step 8
git -C ~/qiita-miint rev-parse HEAD
```

## 8. Archive the deploy (maintainer, off-host)

The deploy host has no Claude and the operator doesn't edit the repo, so
archiving is **not** an on-host step — it's a repo edit done by a
maintainer on their own machine *after* the operator confirms success.
The operator reports two things: (a) verification passed, (b) the
deployed commit from step 7.

A maintainer then, in a local checkout, runs `/deploy-archive <sha>`
(passing the operator-reported commit — not the maintainer's local
`HEAD`, which may have moved on). It moves the just-deployed `## Pending
deploy` block out of `DEPLOY_CHECKLIST.md` into its own file under
[`docs/deploy-archive/`](../deploy-archive/), empties Pending for the next
cycle, and moves the changelog entry files the deploy shipped from
`docs/changelog-pending/` into a folder with the same stamp under
[`docs/changelog-archive/`](../changelog-archive/); the maintainer commits + pushes.
No Claude? Do the same two moves by hand, copying the shape of the newest file in
`docs/deploy-archive/` and running the `git mv` loop in
`.claude/commands/deploy-archive.md`. Either way, also record the deployed commit somewhere
durable (deploy log, ops channel).

Once a deploy is archived, its **If this deploy is rolled back** steps are in
that deploy's `docs/deploy-archive/<date>-<sha>.md`, not in Pending. A rollback
of that deploy, and a roll-forward after one, run them from there.

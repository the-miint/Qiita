#!/usr/bin/env bash
# Stages /opt/qiita/incoming/ into /opt/qiita/, then reloads services.
# Safe on first deploy: skips restarts when env files / TLS files are absent.
# Invoked under sudo — the install half a deploy exec's after staging
# $INCOMING; deploy/local-deploy.sh is the normal caller.
# See docs/runbooks/first-deploy.md for the surrounding flow.

set -euo pipefail

# shellcheck source=deploy/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"  # require_root, read_env_var, CP_ENV, RSYNC_EXCLUDES

require_root "deploy/activate.sh must be run as root (sudo)."
: "${QIITA_HOSTNAME:?QIITA_HOSTNAME must be set (e.g. qiita.example.org)}"

INCOMING=/opt/qiita/incoming
# Direct invocation guard: $INCOMING is normally populated by deploy/local-deploy.sh
# (or another stage-then-activate rsync). If empty, the rsync below would fail with
# a confusing "source missing" — fail fast with a useful message instead.
[ -d "$INCOMING/qiita-control-plane" ] || {
    echo "ERROR: $INCOMING is empty — run deploy/local-deploy.sh or rsync artifacts to $INCOMING first" >&2
    exit 1
}

# Data-plane topology (see "Data-plane topology" in _common.sh) and build commit.
# Checked before the migration guard and before anything is installed, so a
# malformed or unresolvable or public entry, or a short QIITA_BUILD_SHA, aborts
# with the running deploy untouched.
DP_PORTS=$(qiita_data_plane_ports)
DP_PEERS=$(qiita_data_plane_peers)
DP_BIND_HOST=$(qiita_data_plane_bind_host)
DP_BUILD_COMMIT=$(qiita_data_plane_build_commit)
# Per-instance limits (see "Per-instance limits" in _common.sh), written into each
# instance's drop-in below.
DP_MEMORY_MAX=$(qiita_data_plane_instance_memory_max)
qiita_assert_pool_memory_fits "$DP_MEMORY_MAX"
qiita_assert_instance_memory_fits "$DP_PORTS" "$DP_MEMORY_MAX"
qiita_dp_env_omits_local_instances
echo "data plane instances: $DP_PORTS on $DP_BIND_HOST"
if [ -n "$DP_MEMORY_MAX" ]; then
    echo "data plane instance MemoryMax: $DP_MEMORY_MAX each"
fi
if [ -n "$DP_PEERS" ]; then
    echo "data plane peers (other hosts, not restarted by this deploy): $DP_PEERS"
    for peer in $DP_PEERS; do
        qiita_assert_peer_private "$peer"
    done
fi
# Instances whose port left the list: stopped and disabled below when the deploy
# is asked to, otherwise the deploy stops here.
DP_DISABLE_UNITS=$(qiita_data_plane_units_to_disable "$DP_PORTS")
if [ -n "$DP_DISABLE_UNITS" ]; then
    echo "data plane instances to stop and disable (QIITA_DP_DISABLE_REMOVED=1): $DP_DISABLE_UNITS"
fi
# Migration-pending guard. The code we're about to deploy assumes the schema
# produced by every file in db/migrations/; restarting services against a DB
# missing any of them surfaces as runtime 500s, not a boot failure. Applying
# migrations (`make migrate`) is a separate manual operator step that this
# script intentionally does NOT run — auto-applying is unsafe for
# expand/contract changes — so we only REFUSE to deploy onto a stale schema and
# point the operator at the runbook. Skipped on first deploy (no env file yet),
# the same gate as the actions sync / restarts below.
assert_migrations_applied() {
    # Explicit, logged escape hatch (same SKIP_* convention as local-deploy.sh)
    # for the rare host that has dbmate but no psql client, or any case where the
    # operator has verified migrations out-of-band. Bypassing is a deliberate,
    # visible act — never a silent fall-through.
    [ -n "${SKIP_MIGRATION_GUARD:-}" ] && { echo "migration guard: skipped via SKIP_MIGRATION_GUARD=1" >&2; return 0; }

    # We run as root (asserted at the top of this script), so the 0440
    # root:qiita-api env file is readable here. Absent only on first deploy —
    # the same gate as the actions sync / restarts below, where the DB is
    # bootstrapped out-of-band by the runbook's `make migrate`.
    local env_file="$CP_ENV"
    [ -r "$env_file" ] || { echo "skipping migration guard — $env_file not present (first deploy)" >&2; return 0; }

    # The states below are anomalous on an established host (env file present).
    # The guard's whole purpose is to fail loudly rather than restart onto a
    # stale schema, so each one REFUSES the deploy instead of waving it through.
    command -v psql >/dev/null 2>&1 || {
        echo "ERROR: psql not found — cannot verify migrations are applied; refusing to deploy blind." >&2
        echo "       Install the postgres client, or re-run with SKIP_MIGRATION_GUARD=1 after confirming 'make migrate' ran." >&2
        exit 1
    }

    # read_env_var (deploy/_common.sh) reads DATABASE_URL in a +eu subshell so a
    # value referencing another var can't abort and silently blank it (which would
    # misreport as "DATABASE_URL unset" instead of the real cause).
    local db_url
    db_url=$(read_env_var "$env_file" DATABASE_URL)
    [ -n "$db_url" ] || {
        echo "ERROR: DATABASE_URL unset in $env_file — cannot verify migrations; refusing to deploy blind." >&2
        exit 1
    }

    # dbmate records each migration's version (the numeric filename prefix
    # before the first '_') in this table.
    local applied
    applied=$(psql "$db_url" -Atc 'SELECT version FROM public.schema_migrations' 2>/dev/null) || {
        echo "ERROR: could not query public.schema_migrations on the target DB — refusing to deploy blind." >&2
        exit 1
    }

    local f base version pending=()
    for f in "$INCOMING"/qiita-control-plane/db/migrations/*.sql; do
        [ -e "$f" ] || continue
        base=$(basename "$f"); version=${base%%_*}
        # Every dbmate migration is `<numeric-version>_name.sql`. A file whose
        # prefix isn't numeric isn't a tracked migration — it would never match
        # an applied version and so falsely read as "pending". Warn and skip
        # rather than abort the deploy over a stray .sql.
        [[ "$version" =~ ^[0-9]+$ ]] || { echo "migration guard: skipping non-migration file $base" >&2; continue; }
        grep -qxF "$version" <<<"$applied" || pending+=("$base")
    done

    if [ "${#pending[@]}" -gt 0 ]; then
        echo "ERROR: ${#pending[@]} migration(s) not applied to the target DB:" >&2
        printf '         %s\n' "${pending[@]}" >&2
        # A totally empty result on an established host (env file present) almost
        # never means "you missed every migration" — it means we queried the
        # wrong or un-migrated DB. Point there instead of at `make migrate`.
        if [ -z "$applied" ]; then
            echo "(public.schema_migrations returned 0 rows — DATABASE_URL likely points at the wrong or un-migrated database, not a single missed migration.)" >&2
        fi
        echo "Run 'make migrate' (see docs/runbooks/redeploy.md) before deploying — aborting before any service restart." >&2
        exit 1
    fi
    echo "migration guard: no pending migrations." >&2
}
assert_migrations_applied

# sudo's secure_path excludes /usr/local/bin on RHEL-family. Always invoke
# uv via $UV, never bare `uv` — bare lookup fails under sudo/systemd.
UV=/usr/local/bin/uv

# Without UV_PYTHON_INSTALL_DIR, uv writes Python into $HOME/.local/share/uv/python/.
# Under sudo $HOME is /root (mode 0700), unreachable by non-root service users at
# runtime — venv symlinks resolve to a file qiita-api etc. can't execute.
export UV_PYTHON_INSTALL_DIR=/opt/uv-python
install -d -o root -g root -m 0755 "$UV_PYTHON_INSTALL_DIR"

rsync -a --delete "${RSYNC_EXCLUDES[@]}" "$INCOMING/qiita-common/"              /opt/qiita/qiita-common/
rsync -a --delete "${RSYNC_EXCLUDES[@]}" "$INCOMING/qiita-control-plane/"       /opt/qiita/control-plane/
rsync -a --delete "${RSYNC_EXCLUDES[@]}" "$INCOMING/qiita-compute-orchestrator/" /opt/qiita/compute-orchestrator/
# workflows/ is YAML the CP runner reads at request time (qiita-admin
# actions sync below upserts the YAML-authoritative columns into
# qiita.action). Out-of-tree from the three Python packages above so
# it ships independently of qiita-control-plane source.
rsync -a --delete "${RSYNC_EXCLUDES[@]}" "$INCOMING/workflows/"                 /opt/qiita/workflows/
# The About page's design references (local-deploy.sh stages them), read by the
# control plane at startup from this fixed path
# (qiita_control_plane.bibliography.BIBLIOGRAPHY_PATH). A missing file does not stop
# the control plane; verify-deploy's `about` row fails until it is there.
install -d -o root -g root -m 0755 /opt/qiita/docs
rsync -a --chmod=F0644 "$INCOMING/docs/web-ui-bibliography.md" /opt/qiita/docs/web-ui-bibliography.md

# Build stamp for the CP landing footer. QIITA_BUILD_SHA is the FULL
# deployed commit SHA, set by deploy/local-deploy.sh (from the git clone);
# this is the single site that truncates it to the 7-char short form, so the
# footer SHA is consistently shaped.
# build.env is in RSYNC_EXCLUDES (deploy/_common.sh), so the control-plane
# rsync --delete above never wipes it and this write needn't be ordered
# after the rsync; recreated every deploy, so it can never go stale.
# Optional: when unset, write an empty file so the unit's
# `EnvironmentFile=-` finds nothing and the footer stays version-only —
# never fail the deploy over a missing stamp. Mode 0644: read by the
# qiita-api service user via systemd; no secrets here.
build_sha=${QIITA_BUILD_SHA:-}
build_sha=${build_sha:0:7}
build_version=${QIITA_BUILD_VERSION:-}
{
    [ -n "$build_sha" ] && printf 'BUILD_SHA=%s\n' "$build_sha"
    [ -n "$build_version" ] && printf 'BUILD_VERSION=%s\n' "$build_version"
} > /opt/qiita/control-plane/build.env
if [ -z "$build_sha" ] && [ -z "$build_version" ]; then
    echo "build stamp: QIITA_BUILD_SHA and QIITA_BUILD_VERSION unset — landing footer will show static package version" >&2
fi
chmod 0644 /opt/qiita/control-plane/build.env

# --reinstall-package qiita-common forces uv to rebuild the path-dep when
# qiita-common's source changes without a version bump; without this,
# redeploys leave stale qiita-common in dependents' site-packages
# (see CLAUDE.md "Cross-package staleness").
( cd /opt/qiita/control-plane        && "$UV" sync --no-dev --reinstall-package qiita-common )
( cd /opt/qiita/compute-orchestrator && "$UV" sync --no-dev --reinstall-package qiita-common )

# The web pages' gettext catalogs are compiled here, with the control plane's own
# environment, before any restart: the `.mo` files are not committed, and the
# control plane is installed editable, so it reads them from its source tree.
# `compile_catalogs` says which outcomes fail (its module docstring); a failure
# aborts the deploy here (set -e). The rsyncs exclude `*.mo` (RSYNC_EXCLUDES), so
# INCOMING carries no `.mo` and the rsync above has left the previous build's in
# place beside the new `.po` files, until `compile_catalogs` removes and rewrites
# them. The old process keeps running on the code it imported and the catalogs it
# has already loaded (`i18n.load_translations` loads a language on first use); a
# page in a language it has not loaded yet reads whichever `.mo` is on disk then,
# and answers a bare 500 if a failed compile left none.
( cd /opt/qiita/control-plane && .venv/bin/python -m qiita_control_plane.pages.compile_catalogs )

# Upsert YAML-authoritative action columns into qiita.action. Runs as
# qiita-api so DATABASE_URL is sourced from the CP env file the user
# already reads. Idempotent: re-runs converge to the YAML state without
# touching operational columns (enabled / first_seen_at / disabled_*).
# Skipped on first deploy when /etc/qiita/control-plane.env doesn't yet
# exist — same gate as the systemd restarts below.
if [ -r /etc/qiita/control-plane.env ]; then
    sudo -u qiita-api bash -c '
        set -euo pipefail
        set -a
        # shellcheck disable=SC1091
        source /etc/qiita/control-plane.env
        set +a
        /opt/qiita/control-plane/.venv/bin/qiita-admin \
            actions sync --workflows-dir /opt/qiita/workflows
    '
else
    echo "skipping qiita-admin actions sync — /etc/qiita/control-plane.env not present" >&2
fi

# Fail loud if uv put Python somewhere a service user can't read it.
for venv in /opt/qiita/control-plane/.venv /opt/qiita/compute-orchestrator/.venv; do
    target=$(readlink -f "$venv/bin/python")
    case "$target" in
        "$UV_PYTHON_INSTALL_DIR"/*) ;;
        *) echo "ERROR: $venv/bin/python resolves to $target — expected under $UV_PYTHON_INSTALL_DIR. Service users will not be able to execute it." >&2; exit 1 ;;
    esac
done

install -d -o root -g root -m 0755 /opt/qiita/data-plane
install -m 0755 "$INCOMING/qiita-data-plane" /opt/qiita/data-plane/qiita-data-plane
# The full deployed commit for the data planes (QIITA_DATA_PLANE_BUILD_ENV in
# _common.sh); empty when QIITA_BUILD_SHA is unset, and verify.sh then skips the
# commit check.
if [ -n "$DP_BUILD_COMMIT" ]; then
    printf 'BUILD_COMMIT=%s\n' "$DP_BUILD_COMMIT" > "$QIITA_DATA_PLANE_BUILD_ENV"
else
    : > "$QIITA_DATA_PLANE_BUILD_ENV"
fi
chmod 0644 "$QIITA_DATA_PLANE_BUILD_ENV"

# Build/verify container-workflow SIFs before the restarts (a SLURM step depends
# on its image being present and current). Runs as root and chowns each produced
# SIF to qiita-orch. Idempotent: unchanged images cost only a fast verify. Absent
# prerequisites (no apptainer, no PATH_DERIVED, unstaged licensed source) degrade
# to a clean skip; a genuine build failure exits non-zero and aborts the deploy
# here, before any service restarts onto a broken image. See build-sifs.sh.
"$(dirname "${BASH_SOURCE[0]}")/build-sifs.sh"

# Tested before any service restarts, so anything nginx rejects (a peer it cannot
# resolve, a malformed address) fails the deploy with the running services and the
# deployed nginx config untouched. Without the TLS files `nginx -t` cannot run, so
# the config is only rendered; the reload below is skipped then too.
if qiita_nginx_tls_present; then
    qiita_render_and_test_nginx_conf "$INCOMING/deploy/nginx/qiita.conf" "$QIITA_NGINX_CONF" \
        "$QIITA_HOSTNAME" "$DP_BIND_HOST" "$DP_PORTS" "$DP_PEERS"
else
    qiita_render_nginx_conf "$INCOMING/deploy/nginx/qiita.conf" "$QIITA_NGINX_CONF" \
        "$QIITA_HOSTNAME" "$DP_BIND_HOST" "$DP_PORTS" "$DP_PEERS"
fi
cp "$INCOMING/deploy/systemd/"*.service /etc/systemd/system/
# Install systemd dropin directories. Each dropin lives under
# deploy/systemd/<unit>.service.d/*.conf and is materialized at
# /etc/systemd/system/<unit>.service.d/. Loop over every present dropin
# tree so new dropins drop in without editing this script.
for dropin_src in "$INCOMING/deploy/systemd/"*.service.d; do
    [ -d "$dropin_src" ] || continue
    unit_dropin_name=$(basename "$dropin_src")
    install -d -o root -g root -m 0755 "/etc/systemd/system/$unit_dropin_name"
    for conf in "$dropin_src"/*.conf; do
        [ -e "$conf" ] || continue
        install -m 0644 -o root -g root "$conf" "/etc/systemd/system/$unit_dropin_name/"
    done
done
# Per-instance drop-ins, loaded by the daemon-reload below so the restart applies
# them.
qiita_write_data_plane_dropins "$DP_PORTS" "$DP_MEMORY_MAX"
systemctl daemon-reload

# Wait for the data plane to have nothing in flight before any service restarts:
# restarting the control plane or orchestrator ends the data-plane calls they have
# open, and restarting the data plane refuses new requests for as long as its drain
# runs. Every local instance is waited on, then all are restarted together below.
# See wait_for_data_plane_idle (deploy/_common.sh).
read -r -a dp_units <<< "$(qiita_data_plane_units "$DP_PORTS")"
read -r -a dp_disable_units <<< "$DP_DISABLE_UNITS"
wait_for_data_plane_idle "$DP_ENV" "${dp_units[@]}" "${dp_disable_units[@]}"

# Skip restart when env file is absent (first deploy; operator writes envs in runbook steps 1/8b/9a).
restart_if_env_present() {
    if [ -r "$2" ]; then
        systemctl restart "$1"
    else
        echo "skipping restart $1 — $2 not present" >&2
    fi
}
restart_if_env_present qiita-control-plane         /etc/qiita/control-plane.env
restart_if_env_present qiita-compute-orchestrator  /etc/qiita/compute-orchestrator.env
# One unit per port in the list that rendered the upstream above. `enable` so an
# instance added to QIITA_DATA_PLANE_PORTS also starts at boot. One `systemctl
# restart` for all of them, so they all stop accepting new requests at the same
# moment and their drains run at the same time. A removed instance's stop is queued
# first (--no-block) so its drain overlaps theirs; the `stop` after the nginx reload
# waits for it (systemd 257: 5.2 s for two 5 s drains, 10.2 s one after the other).
if [ -r "$DP_ENV" ]; then
    if [ "${#dp_disable_units[@]}" -gt 0 ]; then
        systemctl disable "${dp_disable_units[@]}" >/dev/null
        systemctl stop --no-block "${dp_disable_units[@]}"
    fi
    systemctl enable "${dp_units[@]}" >/dev/null
    systemctl restart "${dp_units[@]}"
else
    echo "skipping restart ${dp_units[*]} and stop ${dp_disable_units[*]} — $DP_ENV not present" >&2
    dp_disable_units=()
fi

# Load the config tested above.
if qiita_nginx_tls_present; then
    systemctl reload nginx
else
    echo "skipping nginx reload — $QIITA_NGINX_TLS_CERT / $QIITA_NGINX_TLS_KEY not present" >&2
fi
# After the reload, so nginx stops routing to a removed instance without waiting for
# its drain. `systemctl stop` returns 0 when the unit is killed at TimeoutStopSec
# (systemd 257), so a slow drain does not fail the deploy here.
if [ "${#dp_disable_units[@]}" -gt 0 ]; then
    systemctl stop "${dp_disable_units[@]}"
fi

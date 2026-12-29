#!/usr/bin/env bash
# Consolidated post-deploy verification for an established qiita-miint host.
#
# Runs the generic post-deploy checks — health aggregate, workflow actions
# list, compute-readiness, CP miint LOAD — each with the account + env file it
# actually needs baked in, so neither operators nor PR authors hand-copy the
# individual invocations. (Hand-copying is how the compute-readiness run-as bug
# recurred across deploys. The correct run-as is qiita-orch sourcing
# compute-orchestrator.env, NOT qiita-api/control-plane.env.)
# Also re-prints the config/secret fingerprint summary (deploy/preflight.sh).
#
# Run as root (it sudo's to the right service account per check and reads the
# 0440 env files):  sudo deploy/verify.sh   (or: make verify-deploy)
#
# Read-only. Exit non-zero iff any ATTEMPTED check failed. A row that reads an
# env file directly skips when it cannot, saying whether the file is absent,
# cannot be read, or sits behind a directory the caller cannot search
# (skip_env_file in _common.sh) — except ena-reachability, which asks a question
# the env file is optional to and runs either way (see below).
#
# Hatches, one per row: SKIP_HEALTH, SKIP_ACTIONS, SKIP_COMPUTE_READINESS,
# SKIP_SLURM_PROBE, SKIP_CP_MIINT, SKIP_DP_POOL, SKIP_DP_UNITS,
# SKIP_DP_MEMORY_MAX, SKIP_CATALOG_CONNECTIONS, SKIP_ENA_REACHABILITY,
# SKIP_TERMS, SKIP_ABOUT, SKIP_ES_MX, SKIP_NGINX_HEADERS, SKIP_PREFLIGHT (the last
# passes through to preflight.sh). SKIP_NGINX_HEADERS skips nginx-static,
# page-headers and hsts.
# SKIP_ENA_REACHABILITY skips the CONTROL-PLANE row only; its compute-node
# counterpart (probe/ena-from-compute) rides the SLURM probe job and goes with
# SKIP_SLURM_PROBE, which also drops sra-from-compute, native-import, the miint
# probes and shared-fs. See docs/runbooks/redeploy.md.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/_common.sh
source "$HERE/_common.sh"  # require_root, CP_ENV/CO_ENV, QIITA_API_USER/QIITA_ORCH_USER, QIITA_CP_LOCAL_URL, pass/fail/skip

require_root "deploy/verify.sh must be run as root (sudo) — it sudo's per service account and reads the 0440 env files."

# The deployed orchestrator venv. The module-direct form below is PATH-independent
# and is exactly what `qiita-admin compute-readiness` subprocesses into.
ORCHESTRATOR_VENV="${ORCHESTRATOR_VENV:-/opt/qiita/compute-orchestrator/.venv}"
# The deployed CP venv (NOT the /home/qiita build checkout local-deploy.sh rsyncs from).
CONTROL_PLANE_VENV="${CONTROL_PLANE_VENV:-/opt/qiita/control-plane/.venv}"

n_pass=0 n_fail=0 n_skip=0

echo "verify-deploy: post-deploy checks"

# --- 1. Health -------------------------------------------------------------
if [ -n "${SKIP_HEALTH:-}" ]; then
    skip "health" "SKIP_HEALTH=1"
elif [ -n "${QIITA_HOSTNAME:-}" ] && curl -fsS -m 15 "https://${QIITA_HOSTNAME}/health" >/dev/null 2>&1; then
    pass "health" "https://${QIITA_HOSTNAME}/health → 200 (CP+CO+DP aggregate)"
else
    # Fallback: the localhost component checks `make verify-health` does. Used
    # when QIITA_HOSTNAME is unset or TLS isn't up yet (first deploy).
    [ -n "${QIITA_HOSTNAME:-}" ] && note=" (https aggregate unreachable — localhost fallback)" || note=" (QIITA_HOSTNAME unset — localhost fallback)"
    if curl -fsS -m 10 "${QIITA_CP_LOCAL_URL}/health" >/dev/null 2>&1; then
        pass "health/control-plane" "${QIITA_CP_LOCAL_URL}/health → 200${note}"
    else
        fail "health/control-plane" "${QIITA_CP_LOCAL_URL}/health unreachable${note}"
    fi
    if curl -fsS -m 10 http://localhost:8081/health >/dev/null 2>&1; then
        pass "health/compute-orchestrator" "localhost:8081/health → 200"
    else
        fail "health/compute-orchestrator" "localhost:8081/health unreachable"
    fi
fi

# --- 1b. Data-plane upstream members ----------------------------------------
# Outside the branch above. The aggregate `https://<host>/health` reaches whichever
# one member nginx balanced it to, so it stays green with every other instance
# down; each member is checked here directly.
if [ -n "${SKIP_HEALTH:-}" ]; then
    skip "health/data-plane-upstream" "SKIP_HEALTH=1"
elif command -v grpcurl >/dev/null 2>&1; then
    # Assigned before use, not iterated as `for x in $(f)`: that form swallows f's
    # failure, so a malformed list would iterate zero times and verify could exit 0
    # having checked nothing. The assignment trips errexit.
    dp_bind_host=$(qiita_data_plane_bind_host)
    # This host's deployed commit; each member must report the same one.
    dp_build_commit=""
    [ -r "$QIITA_DATA_PLANE_BUILD_ENV" ] \
        && dp_build_commit=$(read_env_file_var "$QIITA_DATA_PLANE_BUILD_ENV" BUILD_COMMIT)
    # Members from the rendered nginx config; see qiita_data_plane_rendered_members
    # for why, and for its three return codes.
    dp_members=$(qiita_data_plane_rendered_members) && dp_rc=0 || dp_rc=$?
    if [ "$dp_rc" -eq 1 ]; then
        # No config rendered yet (first deploy): the $DP_ENV lists are the only source.
        dp_ports=$(qiita_data_plane_ports)
        dp_peers=$(qiita_data_plane_peers)
        dp_members=""
        for dp_port in $dp_ports; do dp_members+="${dp_bind_host}:${dp_port}"$'\n'; done
        for dp_peer in $dp_peers; do dp_members+="${dp_peer}"$'\n'; done
        echo "  data-plane members from $DP_ENV (no rendered nginx upstream yet)"
    elif [ "$dp_rc" -ne 0 ]; then
        fail "health/data-plane-upstream" "could not read upstream members from $QIITA_NGINX_CONF"
        dp_members=""
    else
        echo "  data-plane members from the rendered nginx upstream"
    fi
    while IFS= read -r dp_member; do
        [ -n "$dp_member" ] || continue
        dp_label=$(qiita_data_plane_member_label "$dp_member" "$dp_bind_host")
        # </dev/null: the loop body inherits the here-string as stdin, so a command
        # here that reads stdin would consume the remaining members.
        if grpcurl -plaintext "$dp_member" grpc.health.v1.Health/Check </dev/null >/dev/null 2>&1; then
            pass "$dp_label" "gRPC $dp_member Health/Check OK"
        else
            fail "$dp_label" "gRPC $dp_member Health/Check failed"
            continue
        fi
        dp_commit_label="commit/${dp_label#health/}"
        if [ -z "$dp_build_commit" ]; then
            skip "$dp_commit_label" "no BUILD_COMMIT in $QIITA_DATA_PLANE_BUILD_ENV"
        elif grpcurl -plaintext -d "{\"service\":\"$(qiita_data_plane_build_service "$dp_build_commit")\"}" \
                "$dp_member" grpc.health.v1.Health/Check </dev/null >/dev/null 2>&1; then
            pass "$dp_commit_label" "$dp_member runs ${dp_build_commit:0:7}"
        else
            fail "$dp_commit_label" "$dp_member does not report ${dp_build_commit:0:7}; its journal names the commit it runs"
        fi
    done <<<"$dp_members"
    # nginx's loopback listener in front of the same upstream. Skipped without the
    # TLS files: activate.sh then skips the nginx reload, so the listener is not up.
    lb="${QIITA_DATA_PLANE_LB_HOST}:${QIITA_DATA_PLANE_LB_PORT}"
    if ! qiita_nginx_tls_present; then
        skip "health/data-plane-lb" "$lb not checked — nginx not reloaded (no TLS material)"
    elif grpcurl -plaintext "$lb" grpc.health.v1.Health/Check >/dev/null 2>&1; then
        pass "health/data-plane-lb" "gRPC $lb (nginx → upstream) Health/Check OK"
    else
        fail "health/data-plane-lb" "gRPC $lb (nginx → upstream) Health/Check failed"
    fi
else
    skip "health/data-plane-upstream" "grpcurl not on PATH (run 'make verify-health' to auto-fetch it)"
fi

# --- 1c. Data-plane units outside QIITA_DATA_PLANE_PORTS --------------------
# See docs/runbooks/data-plane-scaling.md, "Fewer instances on this host".
if [ -n "${SKIP_DP_UNITS:-}" ]; then
    skip "data-plane-units" "SKIP_DP_UNITS=1"
elif ! command -v systemctl >/dev/null 2>&1; then
    skip "data-plane-units" "systemctl not on PATH"
else
    dp_ports=$(qiita_data_plane_ports)
    dp_strays=$(qiita_data_plane_stray_units "$dp_ports") && dp_rc=0 || dp_rc=$?
    if [ "$dp_rc" -ne 0 ]; then
        fail "data-plane-units" "could not list the qiita-data-plane@ units"
    elif [ -n "$dp_strays" ]; then
        while read -r dp_unit dp_state; do
            fail "data-plane-units/$dp_unit" "$dp_state, port not in QIITA_DATA_PLANE_PORTS ($dp_ports); see docs/runbooks/data-plane-scaling.md, \"Fewer instances on this host\""
        done <<<"$dp_strays"
    else
        pass "data-plane-units" "no qiita-data-plane@ unit outside QIITA_DATA_PLANE_PORTS ($dp_ports) is running or enabled"
    fi
fi

# --- 1d. Per-instance MemoryMax ---------------------------------------------
# What systemd applied to each local instance against
# QIITA_DATA_PLANE_INSTANCE_MEMORY_MAX (see "Per-instance limits" in _common.sh).
# A mismatch means the drop-in was not written or not loaded.
if [ -n "${SKIP_DP_MEMORY_MAX:-}" ]; then
    skip "dp-memory-max" "SKIP_DP_MEMORY_MAX=1"
elif [ ! -r "$DP_ENV" ]; then
    skip_env_file "dp-memory-max" "$DP_ENV"
elif ! command -v systemctl >/dev/null 2>&1; then
    skip "dp-memory-max" "systemctl not on PATH"
else
    dp_ports=$(qiita_data_plane_ports)
    dp_memory_max=$(qiita_data_plane_instance_memory_max)
    if [ -z "$dp_memory_max" ]; then
        skip "dp-memory-max" "QIITA_DATA_PLANE_INSTANCE_MEMORY_MAX unset in $DP_ENV"
    else
        dp_memory_max_bytes=$(qiita_size_bytes "$dp_memory_max")
        for dp_port in $dp_ports; do
            dp_applied=$(systemctl show -p MemoryMax --value "qiita-data-plane@${dp_port}" 2>/dev/null) || dp_applied=""
            if [ "$dp_applied" = "$dp_memory_max_bytes" ]; then
                pass "dp-memory-max/qiita-data-plane@${dp_port}" "MemoryMax=$dp_memory_max ($dp_applied bytes)"
            else
                fail "dp-memory-max/qiita-data-plane@${dp_port}" "MemoryMax is '${dp_applied:-unreadable}', configured $dp_memory_max ($dp_memory_max_bytes bytes)"
            fi
        done
    fi
fi

# --- 2. Workflow actions list (as qiita-api, control-plane.env) -------------
if [ -n "${SKIP_ACTIONS:-}" ]; then
    skip "actions" "SKIP_ACTIONS=1"
elif [ -r "$CP_ENV" ]; then
    if out=$(sudo -u "$QIITA_API_USER" bash -c '
        set -a
        # shellcheck disable=SC1091
        source /etc/qiita/control-plane.env  # nounset off: env values may interpolate
        set +a
        set -eo pipefail
        psql "$DATABASE_URL" -Atc "SELECT action_id, version, enabled FROM qiita.action ORDER BY action_id;"
    ' 2>&1); then
        n=$(printf '%s\n' "$out" | grep -c . || true)
        pass "actions" "qiita.action queryable ($n row(s) registered)"
    else
        fail "actions" "failed to query qiita.action: ${out}"
    fi
else
    skip_env_file "actions" "$CP_ENV"
fi

# --- 3. compute-readiness (as qiita-orch, compute-orchestrator.env) ---------
if [ -n "${SKIP_COMPUTE_READINESS:-}" ]; then
    skip "compute-readiness" "SKIP_COMPUTE_READINESS=1"
elif [ -r "$CO_ENV" ]; then
    probe_flag=""
    [ -n "${SKIP_SLURM_PROBE:-}" ] && probe_flag="--no-slurm-probe"
    # Correct run-as: qiita-orch sourcing compute-orchestrator.env. Module-direct
    # form is PATH-independent (== what `qiita-admin compute-readiness` execs).
    if sudo -u "$QIITA_ORCH_USER" bash -c "
        set -a
        # shellcheck disable=SC1091
        source /etc/qiita/compute-orchestrator.env; set +a
        exec '${ORCHESTRATOR_VENV}/bin/python' -m qiita_compute_orchestrator.cli.compute_readiness ${probe_flag}
    "; then
        pass "compute-readiness" "all checks passed (run as $QIITA_ORCH_USER)"
    else
        fail "compute-readiness" "reported failures (see rows above); re-run as shown in docs/runbooks/redeploy.md §7"
    fi
else
    skip_env_file "compute-readiness" "$CO_ENV"
fi

# --- 4. CP miint LOAD (as qiita-api, control-plane.env) ---------------------
# The CP runner LOADs miint in-process to stream a sample's masked reads (the
# long-read-assembly input binding). Service-side miint is LOAD-only from the
# deploy-staged MIINT_EXTENSION_DIRECTORY: with it unset DuckDB falls back to
# $HOME/.duckdb/extensions and qiita-api's home is /dev/null, so the whole
# workflow dies at submission. Nothing else fails when it is missing — the CP
# boots and serves every other route — so without this check the gap is
# invisible until someone submits an assembly.
#
# This also covers httpfs: `miint_load_sql` LOADs it with miint, so a staged
# directory missing it fails here rather than at the first ENA import. LOAD never
# downloads, so there is no fallback — fail the deploy instead, same reasoning as
# the miint-gpl-boundary probe.
if [ -n "${SKIP_CP_MIINT:-}" ]; then
    skip "cp-miint" "SKIP_CP_MIINT=1"
elif [ -r "$CP_ENV" ]; then
    if out=$(sudo -u "$QIITA_API_USER" bash -c "
        set -a
        # shellcheck disable=SC1091
        source /etc/qiita/control-plane.env; set +a
        exec '${CONTROL_PLANE_VENV}/bin/python' -c 'from qiita_control_plane.miint import connect_with_miint_staged; connect_with_miint_staged().close()'
    " 2>&1); then
        pass "cp-miint" "control plane can LOAD miint + httpfs (run as $QIITA_API_USER)"
    else
        fail "cp-miint" "control plane cannot LOAD miint/httpfs — long-read-assembly fails at submission, ENA import at resolve: ${out}"
    fi
else
    skip_env_file "cp-miint" "$CP_ENV"
fi

# --- 4a. Data-plane pool, per running instance ------------------------------
# Each data plane logs one line at boot naming the pool it built, the memory
# ceiling it divided and which detector answered. Two things are worth a row,
# and they read different spans of the journal: the pool line is the last one
# this boot (the running process's, after any restart within the boot), while the
# discard count covers every process that ran this boot.
#
# `fallback default` means no cgroup and no /proc/meminfo answered, so the pool
# sized itself against 8 GiB — on this host that is a misdetection, and at the
# default pool size every connection gets the 512 MiB floor instead of a share of
# what the host has.
#
# `discarding a pooled DuckLake connection` means a connection failed its reset
# on the way back and was rebuilt, which fails the row at any count: the reset is
# a ROLLBACK that already tolerates having nothing to roll back, so a failure is
# not a shape the pool expects. What it costs is a fresh attach per request
# (measured at 84-107 ms and ~16 catalog transactions against 3.0-3.4 ms reused),
# which otherwise shows up only as slowness.
if [ -n "${SKIP_DP_POOL:-}" ]; then
    skip "dp-pool" "SKIP_DP_POOL=1"
elif ! command -v journalctl >/dev/null 2>&1; then
    skip "dp-pool" "journalctl not on PATH"
else
    dp_units=$(systemctl list-units --no-legend --plain 'qiita-data-plane@*.service' 2>/dev/null \
        | awk '{print $1}')
    if [ -z "$dp_units" ]; then
        skip "dp-pool" "systemctl lists no running qiita-data-plane@ instance"
    else
        for unit in $dp_units; do
            # -b: this boot only, so a previous boot's lines are not read as this
            # deploy's. The unit may have restarted within the boot; the LAST
            # pool line is the running process's.
            pool_line=$(journalctl -u "$unit" -b --no-pager 2>/dev/null \
                | grep 'qiita-data-plane pool:' | tail -1)
            if [ -z "$pool_line" ]; then
                fail "dp-pool/$unit" "no 'qiita-data-plane pool:' line this boot — binary predates the pool, or the unit has not started"
            elif grep -q 'fallback default' <<<"$pool_line"; then
                fail "dp-pool/$unit" "pool sized from the fallback ceiling, not this host: ${pool_line#*pool: }"
            else
                pass "dp-pool/$unit" "${pool_line#*pool: }"
            fi
            discards=$(journalctl -u "$unit" -b --no-pager 2>/dev/null \
                | grep -c 'discarding a pooled DuckLake connection' || true)
            if [ "${discards:-0}" -gt 0 ]; then
                fail "dp-pool/$unit/reset" "$discards connection(s) failed their reset and were rebuilt this boot — every request may be paying a fresh attach"
            else
                pass "dp-pool/$unit/reset" "no connection failed its reset this boot"
            fi
        done
    fi
fi

# --- 4b. Catalog connection budget ------------------------------------------
# Every data-plane instance's pool, on every host, against the catalog server's
# max_connections. What it counts and why: qiita_catalog_connection_budget in
# _common.sh. Runs here as root with the data plane's catalog role, the way
# activate.sh's idle wait does.
if [ -n "${SKIP_CATALOG_CONNECTIONS:-}" ]; then
    skip "catalog-connections" "SKIP_CATALOG_CONNECTIONS=1"
elif [ ! -r "$DP_ENV" ]; then
    skip_env_file "catalog-connections" "$DP_ENV"
elif ! command -v psql >/dev/null 2>&1; then
    skip "catalog-connections" "psql not on PATH"
else
    qiita_check_catalog_connection_budget "$DP_ENV"
fi

# --- 4c. ENA reachability from the control plane (as qiita-api) -----------
# The control-plane half of the deploy's ENA egress check; the compute-node half
# is the compute-readiness probe row `ena-from-compute`. Why the deploy asks at
# all, and what a green row does and does not prove, is stated once on
# qiita_compute_orchestrator.egress_reachability_check.
#
# HEAD the archive as the service user, with the unit's own environment sourced
# so a proxy set there applies. No CP_ENV gate — a first deploy is the likeliest
# host to be blocked, and the env file is optional to this question, so this row
# does not degrade to a skip the way the ones above it do. -f, so a blocking
# gateway's 403 block page reads as unreachable rather than as an answer; both
# archive roots serve a HEAD 200 with no redirect. Capture curl's own message
# into the row (as cp-miint does), or DNS, timeout, TLS and proxy failures all
# read identically.
if [ -n "${SKIP_ENA_REACHABILITY:-}" ]; then
    skip "ena-reachability" "SKIP_ENA_REACHABILITY=1"
elif sudo -u "$QIITA_API_USER" bash -c 'command -v curl >/dev/null 2>&1'; then
    if out=$(sudo -u "$QIITA_API_USER" bash -c "
        if [ -r '$CP_ENV' ]; then
            set -a
            # shellcheck disable=SC1091
            . '$CP_ENV'; set +a
        fi
        curl -fsS -m 15 -o /dev/null -I https://www.ebi.ac.uk
    " 2>&1); then
        pass "ena-reachability" "control plane can HEAD www.ebi.ac.uk (run as $QIITA_API_USER)"
    else
        fail "ena-reachability" "control plane cannot reach www.ebi.ac.uk over HTTPS — ENA import fails at resolve (run as $QIITA_API_USER): ${out}"
    fi
else
    skip "ena-reachability" "curl not available to $QIITA_API_USER"
fi

# --- 4d. Terms of use, as the running control plane serves them ------------
# GET /api/v1/terms answers 200 only when the control plane loaded a usable terms
# file at startup and QIITA_ENDPOINT_URL is set, and 503 otherwise; what each
# costs is in qiita_control_plane.terms and in QIITA_ENDPOINT_URL's entry under
# "Configuration" in docs/auth.md. The row fails on anything but a 200 with a
# version (qiita_verify_terms_row in _common.sh judges the answer).
if [ -n "${SKIP_TERMS:-}" ]; then
    skip "terms" "SKIP_TERMS=1"
elif ! resp=$(curl -sS -m 10 -w '\n%{http_code}' "${QIITA_CP_LOCAL_URL}/api/v1/terms" 2>&1); then
    fail "terms" "${QIITA_CP_LOCAL_URL}/api/v1/terms unreachable: ${resp%$'\n'*}"
else
    qiita_verify_terms_row "${CONTROL_PLANE_VENV}/bin/python" "$resp"
fi

# --- 4e. The About page's design references --------------------------------
# The control plane renders docs/web-ui-bibliography.md at startup from
# /opt/qiita/docs/ (qiita_control_plane.bibliography); a file it could not read
# leaves the About page without them, and the control plane's log names the cause.
# The row fails unless GET /about answers 200 with the references rendered
# (qiita_verify_about_row in _common.sh judges the answer).
if [ -n "${SKIP_ABOUT:-}" ]; then
    skip "about" "SKIP_ABOUT=1"
elif ! resp=$(curl -sS -m 10 -w '\n%{http_code}' "${QIITA_CP_LOCAL_URL}${VERIFY_PAGE}" 2>&1); then
    fail "about" "${QIITA_CP_LOCAL_URL}${VERIFY_PAGE} unreachable: ${resp%$'\n'*}"
else
    qiita_verify_about_row "$resp"
fi

# --- 4f. A page in es-MX ----------------------------------------------------
# The same page in the other language, read from the catalog activate.sh compiled
# (qiita_verify_es_mx_row in _common.sh judges the answer).
if [ -n "${SKIP_ES_MX:-}" ]; then
    skip "es-mx" "SKIP_ES_MX=1"
elif ! resp=$(curl -sS -m 10 -H 'Accept-Language: es-MX' -w '\n%{http_code}' "${QIITA_CP_LOCAL_URL}${VERIFY_PAGE}" 2>&1); then
    fail "es-mx" "${QIITA_CP_LOCAL_URL}${VERIFY_PAGE} unreachable: ${resp%$'\n'*}"
else
    qiita_verify_es_mx_row "$resp"
fi

# --- 4g. nginx: static files, the pages' headers, HSTS ----------------------
# Through https://$QIITA_HOSTNAME, so through the nginx config activate.sh rendered:
# a static file served from disk, a page with the control plane's security headers
# once each, and HSTS on both (the qiita_verify_*_row functions in _common.sh).
if [ -n "${SKIP_NGINX_HEADERS:-}" ]; then
    for row in nginx-static page-headers hsts; do skip "$row" "SKIP_NGINX_HEADERS=1"; done
elif [ -z "${QIITA_HOSTNAME:-}" ]; then
    for row in nginx-static page-headers hsts; do skip "$row" "QIITA_HOSTNAME unset: nothing to reach nginx at"; done
elif ! static_headers=$(curl -sS -m 10 -o /dev/null -D - "https://${QIITA_HOSTNAME}${VERIFY_STATIC_FILE}" 2>&1); then
    for row in nginx-static page-headers hsts; do fail "$row" "https://${QIITA_HOSTNAME}${VERIFY_STATIC_FILE} unreachable: ${static_headers}"; done
elif ! page_headers=$(curl -sS -m 10 -o /dev/null -D - "https://${QIITA_HOSTNAME}${VERIFY_PAGE}" 2>&1); then
    qiita_verify_static_row "$static_headers"
    for row in page-headers hsts; do fail "$row" "https://${QIITA_HOSTNAME}${VERIFY_PAGE} unreachable: ${page_headers}"; done
else
    qiita_verify_static_row "$static_headers"
    qiita_verify_page_headers_row "$page_headers"
    qiita_verify_hsts_row "$page_headers" "$static_headers"
fi

# --- 5. Config/secret fingerprint summary (preflight) -----------------------
echo "verify-deploy: config/secret fingerprints —"
if "$HERE/preflight.sh"; then
    pass "preflight" "config/secret consistency OK"
else
    fail "preflight" "config/secret inconsistency (see preflight rows above)"
fi

echo "verify-deploy: ${n_pass} pass, ${n_fail} fail, ${n_skip} skip"
[ "$n_fail" -eq 0 ]

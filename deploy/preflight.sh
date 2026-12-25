#!/usr/bin/env bash
# Read-only config/secret preflight for an established qiita-miint host.
#
# Validates cross-file consistency that otherwise fails silently at runtime
# (PATH_SCRATCH drift, Flight signing keypair mismatch (CP seed vs DP public key), missing /
# mis-permed token files) and prints NON-SECRET fingerprints so an operator can
# confirm matches without reading the 0440/0400 files. Run BEFORE a restart so
# a bad config aborts the deploy instead of 500ing (or silently mis-staging)
# afterwards. Read-only: never writes, never connects — safe to re-run.
#
# Run as root for the FULL picture (token fingerprints need to read the 0400/0440
# token files):
#   sudo deploy/preflight.sh
# Or run as the OPERATOR account that holds the config-read ACL on the .env files
# (first-deploy.md §0.1): the .env consistency checks (PATH_SCRATCH, HMAC,
# connection-string shape) all run; token owner/mode is still verified via stat,
# but the token fingerprints degrade to "n/a" since the operator can't read the
# token contents. No sudo needed for that path.
#
# Exit: non-zero iff any ATTEMPTED check failed. Unreadable env files (first
# deploy, or an unprivileged caller without the ACL) degrade to skip rows, exit
# 0. SKIP_PREFLIGHT=1 bypasses entirely (logged). See docs/runbooks/redeploy.md.

set -euo pipefail

[ -n "${SKIP_PREFLIGHT:-}" ] && { echo "preflight: skipped via SKIP_PREFLIGHT=1" >&2; exit 0; }
# Deliberately NOT root-gated — an operator with the .env config-read ACL can run
# the env-consistency checks without sudo. When non-root, token fingerprints
# degrade gracefully (owner/mode still checked); run with sudo for the full set.
if [ "$EUID" -ne 0 ]; then
    echo "preflight: running as $(id -un) (non-root) — token fingerprints need root; .env checks need the operator config-read ACL (first-deploy.md §0.1)." >&2
fi

# shellcheck source=deploy/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"  # CP_ENV/DP_ENV/CO_ENV, read_env_var, pass/fail/skip

n_pass=0 n_fail=0 n_skip=0

# Non-secret fingerprint: 12 hex chars of SHA-256 over the value. Trim
# surrounding whitespace first so env-file formatting differences don't make
# identical secrets fingerprint differently (a false mismatch). 12 hex chars
# (48 bits) over a high-entropy secret is not reversible — safe to print; for a
# leftover placeholder it just confirms the placeholder was never replaced.
fingerprint() {
    local value="$1"
    value="${value#"${value%%[![:space:]]*}"}"   # ltrim
    value="${value%"${value##*[![:space:]]}"}"    # rtrim
    [ -n "$value" ] || { printf '(empty)'; return; }
    printf '%s' "$value" | sha256sum | head -c 12
}

# The control-plane interpreter, for the checks that need its packages: an explicit
# CP_PY, else the operator's checkout venv (this script lives in <checkout>/deploy/,
# reachable as the operator who runs `make preflight`), else the deployed service
# venv. Prints nothing when none is executable; a check that then cannot run says so
# with a skip, never a pass.
PREFLIGHT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
find_cp_python() {
    local cand
    for cand in \
        "${CP_PY:-}" \
        "$PREFLIGHT_DIR/../qiita-control-plane/.venv/bin/python" \
        "/opt/qiita/control-plane/.venv/bin/python"; do
        if [ -n "$cand" ] && [ -x "$cand" ]; then printf '%s' "$cand"; return; fi
    done
}

# The skip row of a check whose env file ($2) this caller cannot read. It reports
# the file absent (a first deploy) only when the nearest directory above it that
# exists is searchable by the caller, so that `[ -e ]` saying no means the file is
# not there. A file that exists but is unreadable, and one behind a directory the
# caller cannot search, are named as such, with the account. All of these skip, as
# the header says unreadable env files do.
skip_env_file() {
    local label="$1" ef="$2" dir
    if [ -e "$ef" ]; then
        skip "$label" "$(basename "$ef") exists but is not readable as $(id -un) — run as root, or as the operator with the config-read ACL"
        return
    fi
    dir=$(dirname "$ef")
    while [ ! -e "$dir" ] && [ "$dir" != / ] && [ "$dir" != . ]; do
        dir=$(dirname "$dir")
    done
    if [ -d "$dir" ] && [ -x "$dir" ]; then
        skip "$label" "$(basename "$ef") absent (first deploy)"
    else
        skip "$label" "$(basename "$ef") cannot be checked: $dir is not searchable as $(id -un) — run as root, or as the operator with the config-read ACL"
    fi
}

echo "preflight: config/secret consistency"

# --- Vars that must be byte-identical across the three env files -------------
# Both PATH_SCRATCH and MIINT_EXTENSION_DIRECTORY name a shared filesystem path
# every component must resolve the SAME way (derived subdirs on one; the staged
# extension all three LOAD on the other), so a per-file typo is a silent
# divergence rather than an error. Same comparison for both — a helper, so the
# next such var is one call, not another copy of the loop.
check_identical_across_envs() {
    local var="$1" label="$2"
    local present_envs=()
    local ef v first="" mismatch="" details="" n_set=0
    for ef in "$CP_ENV" "$DP_ENV" "$CO_ENV"; do
        [ -r "$ef" ] && present_envs+=("$ef")
    done
    if [ "${#present_envs[@]}" -eq 0 ]; then
        skip "$label" "no env files present (first deploy)"
        return
    fi
    # A var may legitimately be unset in some files (CO's PATH_SCRATCH defaults in
    # dev; MIINT_EXTENSION_DIRECTORY is optional-at-boot for the CP), so compare
    # only the files that actually set it. A set value MUST match the others.
    for ef in "${present_envs[@]}"; do
        v=$(read_env_var "$ef" "$var")
        details+="$(basename "$ef")=${v:-<unset>} "
        [ -n "$v" ] || continue
        n_set=$((n_set + 1))
        if [ -z "$first" ]; then first="$v"; elif [ "$v" != "$first" ]; then mismatch="yes"; fi
    done
    if [ -z "$first" ]; then
        skip "$label" "$var not set in any present env file"
    elif [ -n "$mismatch" ]; then
        fail "$label" "values differ across env files: ${details}(must be byte-identical)"
    elif [ "$n_set" -lt "${#present_envs[@]}" ]; then
        # Agreeing-but-incomplete. NOT a fail (a var can be legitimately unset in
        # some files), but the pass message must show WHICH file is missing it —
        # printing only "identical" reads as green for exactly the misconfiguration
        # bucket 1 exists to prevent (CP unset, CO+DP agreeing).
        pass "$label" "$first (identical across $n_set of ${#present_envs[@]} env file(s)) — ${details}"
    else
        pass "$label" "$first (identical across $n_set env file(s) that set it)"
    fi
}

check_identical_across_envs PATH_SCRATCH path-scratch
# The CP joined the LOAD-only miint consumers, so a CP/CO divergence here means
# one of them reads an extension directory the deploy never staged.
check_identical_across_envs MIINT_EXTENSION_DIRECTORY miint-extension-dir

# --- Flight ticket signing keypair (CP signs w/ private seed, DP verifies w/ public key) ---
if [ -r "$CP_ENV" ] && [ -r "$DP_ENV" ]; then
    cp_seed=$(read_env_var "$CP_ENV" FLIGHT_TICKET_SIGNING_KEY)
    dp_pub=$(read_env_var "$DP_ENV" FLIGHT_TICKET_PUBLIC_KEY)
    cp_fp=$(fingerprint "$cp_seed")
    dp_fp=$(fingerprint "$dp_pub")
    seed_len=$(printf '%s' "$cp_seed" | base64 -d 2>/dev/null | wc -c | tr -d ' ')
    pub_len=$(printf '%s' "$dp_pub" | base64 -d 2>/dev/null | wc -c | tr -d ' ')
    if [ -z "$cp_seed" ] || [ -z "$dp_pub" ]; then
        fail "flight-keypair" "FLIGHT_TICKET_SIGNING_KEY (CP=${cp_fp}) / FLIGHT_TICKET_PUBLIC_KEY (DP=${dp_fp}) — both required"
    elif [ "$seed_len" != "32" ] || [ "$pub_len" != "32" ]; then
        fail "flight-keypair" "keys must decode to 32 bytes (Ed25519); CP seed=${seed_len}B, DP pub=${pub_len}B"
    else
        # Derive the public key from the CP seed and confirm it matches the DP's
        # public key. This needs `cryptography`, which ships in the CP venv — so
        # invoke that interpreter explicitly (find_cp_python) rather than a bare
        # `python3` that may lack it (a bare-python3 ImportError previously degraded
        # this to a green `pass`; a check that cannot run must say so — skip, never
        # pass). The checkout venv matches key-rotation.md's Prerequisites. The DP
        # only checks the public key's curve-validity at boot (it never sees the CP
        # seed), so the bucket-5 live DoGet remains the definitive gate.
        cp_py=$(find_cp_python)
        derived=""
        if [ -n "$cp_py" ]; then
            derived=$(printf '%s' "$cp_seed" | "$cp_py" -c '
import sys, base64
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
seed = base64.b64decode(sys.stdin.read())
print(base64.b64encode(Ed25519PrivateKey.from_private_bytes(seed).public_key().public_bytes_raw()).decode())
' 2>/dev/null) || derived=""
        fi
        if [ -n "$derived" ] && [ "$derived" = "$dp_pub" ]; then
            pass "flight-keypair" "DP public key matches CP signing seed (pub sha256:${dp_fp})"
        elif [ -n "$derived" ]; then
            fail "flight-keypair" "DP FLIGHT_TICKET_PUBLIC_KEY is not the public key of CP FLIGHT_TICKET_SIGNING_KEY — Flight tickets will fail to verify"
        else
            skip "flight-keypair" "correspondence NOT verified — no CP venv with cryptography found (tried CP_PY, <checkout>/qiita-control-plane/.venv, /opt/qiita/control-plane/.venv; set CP_PY to override). Both keys present + 32B each (CP sha256:${cp_fp}, DP sha256:${dp_fp}); the bucket-5 live DoGet is the real gate."
        fi
    fi
else
    skip "flight-keypair" "control-plane.env and/or data-plane.env absent (first deploy)"
fi

# --- Login cookie key present on CP + distinct from the Flight signing key ---
if [ -r "$CP_ENV" ]; then
    cookie=$(read_env_var "$CP_ENV" LOGIN_COOKIE_SECRET_KEY)
    signing=$(read_env_var "$CP_ENV" FLIGHT_TICKET_SIGNING_KEY)
    if [ -z "$cookie" ]; then
        fail "login-cookie-key" "LOGIN_COOKIE_SECRET_KEY missing on CP — control plane will not boot"
    elif [ "$cookie" = "$signing" ]; then
        fail "login-cookie-key" "LOGIN_COOKIE_SECRET_KEY equals the Flight signing key — must be a distinct secret"
    else
        pass "login-cookie-key" "present and distinct from the Flight signing key (sha256:$(fingerprint "$cookie"))"
    fi
else
    skip_env_file "login-cookie-key" "$CP_ENV"
fi

# --- Terms-of-use file ships with a version line ----------------------------
# The control plane reads its packaged terms file once at startup; one that is
# missing, unreadable, has no version line or lacks a section keeps the CP up, and
# every route the terms gate covers refuses every human until it is fixed
# (qiita_control_plane.terms). This checks the checkout's copy, the one the deploy
# ships, with the CP's own loader. The check exits 3 when the interpreter's package
# has no qiita_control_plane.terms (the deployed venv, found when there is no
# checkout venv, holding a package older than the terms); the row then skips.
# `sudo make preflight` runs this as root in the operator's checkout;
# PYTHONDONTWRITEBYTECODE=1 keeps the loader's imports from writing a root-owned
# __pycache__ there.
terms_file="$PREFLIGHT_DIR/../qiita-control-plane/src/qiita_control_plane/terms/terms-of-use.md"
cp_py=$(find_cp_python)
if [ -z "$cp_py" ]; then
    skip "terms-file" "no CP venv found (tried CP_PY, <checkout>/qiita-control-plane/.venv, /opt/qiita/control-plane/.venv; set CP_PY to override)"
elif out=$(PYTHONDONTWRITEBYTECODE=1 "$cp_py" -c '
import sys
try:
    from qiita_control_plane.terms.__main__ import main
except ModuleNotFoundError as exc:
    if exc.name not in ("qiita_control_plane", "qiita_control_plane.terms"):
        raise
    print(exc)
    sys.exit(3)
sys.exit(main(sys.argv[1:]))
' "$terms_file" 2>&1); then
    pass "terms-file" "$out"
else
    rc=$?
    if [ "$rc" -eq 3 ]; then
        skip "terms-file" "$cp_py cannot load the terms ($out); set CP_PY to a venv built from this checkout"
    else
        fail "terms-file" "$out"
    fi
fi

# --- QIITA_ENDPOINT_URL set on CP -------------------------------------------
# What fails without it: its entry under "Configuration" in docs/auth.md.
if [ -r "$CP_ENV" ]; then
    endpoint=$(read_env_file_var "$CP_ENV" QIITA_ENDPOINT_URL)
    if [ -z "$endpoint" ]; then
        fail "endpoint-url" "QIITA_ENDPOINT_URL missing on CP — GET /api/v1/terms answers 503 without it (docs/auth.md, Configuration)"
    else
        pass "endpoint-url" "QIITA_ENDPOINT_URL=$endpoint"
    fi
else
    skip_env_file "endpoint-url" "$CP_ENV"
fi

# --- Token files present + correctly permed ---------------------------------
# Each token's documented (owner group mode) — first-deploy.md / slurm-backend-setup.md.
# Format: "path|owner|group|mode|gate" where gate is "always" or "slurm".
check_token() {
    local path="$1" owner="$2" group="$3" mode="$4" name="$5"
    if [ ! -e "$path" ]; then
        fail "token/$name" "$path missing"
        return
    fi
    local actual fp
    actual=$(stat -c '%U %G %a' "$path" 2>/dev/null) || { fail "token/$name" "stat failed on $path (can the caller traverse /etc/qiita?)"; return; }
    # Owner/mode is verified via stat (no read needed). The fingerprint needs to
    # read the contents — available to root, but an unprivileged operator (the
    # .env ACL deliberately does NOT cover tokens) can't, so degrade to n/a
    # rather than printing a misleading "(empty)".
    if [ -r "$path" ]; then
        fp="sha256:$(fingerprint "$(cat "$path")")"
    else
        fp="fingerprint n/a — not readable as $(id -un); run as root"
    fi
    if [ "$actual" = "$owner $group $mode" ]; then
        pass "token/$name" "$path ($actual, ${fp})"
    else
        fail "token/$name" "$path is '$actual', expected '$owner $group $mode' (${fp})"
    fi
}

# COMPUTE_BACKEND decides whether the SLURM JWT is expected at all.
co_backend=""
[ -r "$CO_ENV" ] && co_backend=$(read_env_var "$CO_ENV" COMPUTE_BACKEND)
if [ -r "$CO_ENV" ]; then
    check_token /etc/qiita/cp-to-co.token root qiita-services 440 cp-to-co
    check_token /etc/qiita/co-to-cp.token qiita-orch qiita-orch 400 co-to-cp
    if [ "$co_backend" = "slurm" ]; then
        check_token /etc/qiita/slurmrestd.jwt qiita-job qiita-orch 640 slurmrestd-jwt
    else
        skip "token/slurmrestd-jwt" "COMPUTE_BACKEND=${co_backend:-<unset>} — JWT only required on the slurm backend"
    fi
else
    skip "token/cp-to-co" "compute-orchestrator.env absent (first deploy)"
    skip "token/co-to-cp" "compute-orchestrator.env absent (first deploy)"
fi

# --- Connection-string shape (no connect) -----------------------------------
if [ -r "$CP_ENV" ]; then
    db_url=$(read_env_var "$CP_ENV" DATABASE_URL)
    if [[ "$db_url" =~ ^postgres(ql)?://[^/[:space:]]+/[^[:space:]]+ ]]; then
        pass "connstr/database-url" "postgresql://…/<db> shape OK"
    else
        fail "connstr/database-url" "DATABASE_URL is not a postgresql://host/db URL: '${db_url:0:24}…'"
    fi
else
    skip "connstr/database-url" "control-plane.env absent (first deploy)"
fi
if [ -r "$DP_ENV" ]; then
    connstr=$(read_env_var "$DP_ENV" DUCKLAKE_CATALOG_CONNSTR)
    if [[ "$connstr" == *application_name* ]]; then
        # The data plane refuses to boot on it (tag_catalog_connstr in
        # qiita-data-plane/src/ducklake.rs).
        fail "connstr/ducklake" "DUCKLAKE_CATALOG_CONNSTR sets application_name; remove it, the data plane names its catalog sessions itself"
    elif [[ "$connstr" == *dbname=* && "$connstr" == *host=* ]]; then
        pass "connstr/ducklake" "libpq dbname=/host= keywords present"
    else
        fail "connstr/ducklake" "DUCKLAKE_CATALOG_CONNSTR missing libpq dbname=/host= keywords"
    fi
else
    skip "connstr/ducklake" "data-plane.env absent or unreadable"
fi

# Per-instance MemoryMax (see "Per-instance limits" in _common.sh): the configured
# value, and the same checks activate.sh makes before installing anything.
if [ -r "$DP_ENV" ]; then
    dp_ports=$(qiita_data_plane_ports 2>&1) && dp_rc=0 || dp_rc=$?
    if [ "$dp_rc" -ne 0 ]; then
        fail "dp-memory-max" "$dp_ports"
    elif ! dp_memory_max=$(qiita_data_plane_instance_memory_max 2>&1); then
        fail "dp-memory-max" "$dp_memory_max"
    elif ! dp_err=$(qiita_dp_env_omits_local_instances 2>&1); then
        fail "dp-memory-max" "$dp_err"
    elif [ -z "$dp_memory_max" ]; then
        skip "dp-memory-max" "QIITA_DATA_PLANE_INSTANCE_MEMORY_MAX unset — no per-instance limit"
    elif ! dp_err=$(qiita_assert_pool_memory_fits "$dp_memory_max" 2>&1); then
        fail "dp-memory-max" "$dp_err"
    elif ! dp_err=$(qiita_assert_instance_memory_fits "$dp_ports" "$dp_memory_max" 2>&1); then
        fail "dp-memory-max" "$dp_err"
    else
        pass "dp-memory-max" "QIITA_DATA_PLANE_INSTANCE_MEMORY_MAX=$dp_memory_max for each of: $dp_ports"
    fi
else
    skip "dp-memory-max" "data-plane.env absent or unreadable"
fi

echo "preflight: ${n_pass} pass, ${n_fail} fail, ${n_skip} skip"
[ "$n_fail" -eq 0 ]

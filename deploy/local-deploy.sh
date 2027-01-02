#!/usr/bin/env bash
# Single-command manual deploy: pull + build (as $QIITA_USER) → stage → activate.
# This is the deploy path — there is no CI/tag-triggered deploy. It does the
# build + rsync into /opt/qiita/incoming/ from a git clone on the deploy host,
# then exec's activate.sh (the install half, which operates on whatever is staged
# in $INCOMING). See docs/runbooks/first-deploy.md for the surrounding flow.
#
# Usage:
#   sudo QIITA_HOSTNAME=qiita.example.org /home/qiita/qiita-miint/deploy/local-deploy.sh
#
# Env: QIITA_HOSTNAME (required), QIITA_USER (default: qiita),
#      QIITA_CLONE (default: this script's parent), SKIP_PULL=1, SKIP_BUILD=1,
#      QIITA_DP_DISABLE_REMOVED=1 (activate.sh: stop and disable data-plane units
#      outside QIITA_DATA_PLANE_PORTS instead of refusing to deploy).

set -euo pipefail

# shellcheck source=deploy/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"  # require_root, qiita_resolve_user_clone, RSYNC_EXCLUDES

require_root "run as root (sudo)."

: "${QIITA_HOSTNAME:?QIITA_HOSTNAME must be set (e.g. qiita.example.org)}"
# Sets + validates QIITA_USER (default qiita) and QIITA_CLONE — the git clone
# where `git pull` + `make build-data-plane` run, NOT the deployed /opt/qiita copy.
qiita_resolve_user_clone

[ -z "${SKIP_PULL:-}" ]  && sudo -u "$QIITA_USER" git -C "$QIITA_CLONE" pull --ff-only
[ -z "${SKIP_BUILD:-}" ] && sudo -u "$QIITA_USER" make -C "$QIITA_CLONE" build-data-plane

# Stamp the deployed commit for the CP landing page and the data planes.
# Captured here (the only stage with a git clone — /opt/qiita has no .git)
# and handed to activate.sh via the environment; activate.sh writes it into
# each deploy-owned build.env its systemd units read: truncated for the CP
# footer (activate.sh owns that single truncation site), and in full for the
# data planes' commit check. An unset SHA is non-fatal: the footer stays
# version-only and verify skips the commit check. A SHA that is not a full
# commit aborts activate.sh (qiita_data_plane_build_commit in _common.sh).
QIITA_BUILD_SHA="$(sudo -u "$QIITA_USER" git -C "$QIITA_CLONE" rev-parse HEAD 2>/dev/null || true)"
export QIITA_BUILD_SHA

# Calver derived from the deployed commit's date — always current, no manual
# bumping. Falls back to empty when no git clone is available (non-fatal: the
# landing footer then renders the static package version).
QIITA_BUILD_VERSION="$(sudo -u "$QIITA_USER" git -C "$QIITA_CLONE" log -1 --format=%cd --date=format:'%Y.%-m.%-d' 2>/dev/null || true)"
export QIITA_BUILD_VERSION

DP_BINARY="$QIITA_CLONE/qiita-data-plane/target/release/qiita-data-plane"
[ -x "$DP_BINARY" ] || { echo "ERROR: data-plane binary missing at $DP_BINARY" >&2; exit 1; }

INCOMING=/opt/qiita/incoming
install -d -o root -g root -m 0755 "$INCOMING"

rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/qiita-common/"              "$INCOMING/qiita-common/"
rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/qiita-control-plane/"       "$INCOMING/qiita-control-plane/"
rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/qiita-compute-orchestrator/" "$INCOMING/qiita-compute-orchestrator/"
rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/workflows/"                 "$INCOMING/workflows/"
rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/deploy/"                    "$INCOMING/deploy/"
# scripts/ carries build-sif.sh, which activate.sh's SIF auto-build (build-sifs.sh)
# invokes. On this path activate.sh runs from $QIITA_CLONE (which has it); staging
# scripts/ here keeps $INCOMING a self-contained tree, so an activate.sh invoked
# straight from $INCOMING (a separate stage-then-activate) still finds it too (else
# SIF auto-build cleanly skips). Cheap.
rsync -a --delete --chown=root:root "${RSYNC_EXCLUDES[@]}" "$QIITA_CLONE/scripts/"                   "$INCOMING/scripts/"
# The About page's design references, one file of docs/; activate.sh copies it to
# /opt/qiita/docs/, where the control plane reads it at startup
# (qiita_control_plane.pages.bibliography.BIBLIOGRAPHY_PATH).
install -d -o root -g root -m 0755 "$INCOMING/docs"
rsync -a --chown=root:root --chmod=F0644 "$QIITA_CLONE/docs/web-ui-bibliography.md" "$INCOMING/docs/web-ui-bibliography.md"
install -m 0755 -o root -g root "$DP_BINARY" "$INCOMING/qiita-data-plane"

# Explicit export so QIITA_HOSTNAME crosses the exec boundary into
# activate.sh regardless of how the invoker provided it (`VAR=val script`
# already exports for the script's lifetime, but explicit is defensive).
export QIITA_HOSTNAME
exec "$QIITA_CLONE/deploy/activate.sh"

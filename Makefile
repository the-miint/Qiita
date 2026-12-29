.PHONY: build test test-python test-rust test-integration test-integration-python test-integration-rust test-workflows test-browser browser-screenshots demo demo-docker lint lint-python lint-rust deploy migrate sync-actions clean verify-health verify-deploy preflight redeploy lake-shell dev-setup install-hooks
.PHONY: build-common build-control-plane build-data-plane build-data-plane-debug build-compute-orchestrator build-integration build-workflows
.PHONY: test-common test-control-plane-without-db test-control-plane-with-db test-data-plane test-compute-orchestrator
.PHONY: lint-common lint-control-plane lint-data-plane lint-compute-orchestrator lint-repo-python

UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)

LOCAL_BIN       := $(HOME)/.local/bin
GRPCURL_VERSION := 1.9.3

ifeq ($(UNAME_S),Linux)
  ifeq ($(UNAME_M),aarch64)
    DBMATE_ARCH  := linux-arm64
    GRPCURL_ARCH := linux_arm64
  else
    DBMATE_ARCH  := linux-amd64
    GRPCURL_ARCH := linux_x86_64
  endif
else ifeq ($(UNAME_S),Darwin)
  ifeq ($(UNAME_M),arm64)
    DBMATE_ARCH  := macos-arm64
    GRPCURL_ARCH := osx_arm64
  else
    DBMATE_ARCH  := macos-amd64
    GRPCURL_ARCH := osx_x86_64
  endif
endif

DBMATE_BIN  := $(LOCAL_BIN)/dbmate
GRPCURL_BIN := $(LOCAL_BIN)/grpcurl

# Build all components
build: build-common build-control-plane build-data-plane build-compute-orchestrator build-integration build-workflows

build-common:
	cd qiita-common && uv sync

# --reinstall-package qiita-common forces uv to rebuild the path-installed
# copy of qiita-common. Plain `uv sync` short-circuits when the dep's version
# string is unchanged, leaving a stale copy in .venv/.../site-packages/ that
# produces confusing ImportErrors for newly-added symbols.
# `compile_catalogs` writes the pages' `.mo` catalogs, which are not committed; the
# `test-control-plane-*` targets and `build-integration` depend on this one, so they
# compile first.
build-control-plane:
	cd qiita-control-plane && uv sync --reinstall-package qiita-common
	cd qiita-control-plane && uv run --no-sync python -m qiita_control_plane.pages.compile_catalogs

build-data-plane:
	cd qiita-data-plane && cargo build --release --features duckdb/bundled

# Debug binary used by Python integration tests (fast to build; dynamically
# links libduckdb from target/duckdb-download via DUCKDB_DOWNLOAD_LIB).
build-data-plane-debug:
	cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo build

build-compute-orchestrator:
	cd qiita-compute-orchestrator && uv sync --reinstall-package qiita-common

# tests/integration has its own venv that path-installs all three Python
# packages, so all three need --reinstall-package to avoid the same stale-
# source short-circuit described above.
build-integration: build-control-plane
	cd tests/integration && uv sync \
	  --reinstall-package qiita-common \
	  --reinstall-package qiita-control-plane \
	  --reinstall-package qiita-compute-orchestrator

build-workflows:
	@if ! command -v apptainer > /dev/null 2>&1; then \
		echo "apptainer not found — skipping workflow container builds"; \
		exit 0; \
	fi; \
	for dir in workflows/*/; do \
		if [ -f "$$dir/Apptainer.def" ]; then \
			apptainer build "$$dir/$$(basename $$dir).sif" "$$dir/Apptainer.def"; \
		fi \
	done

# Postgres bring-up / tear-down macros (shared by test-control-plane-with-db
# and test-integration). On macOS CI, set QIITA_USE_HOST_POSTGRES=1 to use a
# host-provisioned Postgres instead of Docker (Docker is not available on
# macos-latest).
ifeq ($(QIITA_USE_HOST_POSTGRES),1)
PG_BRINGUP  := true
PG_TEARDOWN := true
# Host mode reads PGHOST/PGPORT/PGUSER/PGPASSWORD from the environment.
PG_PSQL     := psql
else
PG_BRINGUP  := docker compose up -d --wait
PG_TEARDOWN := docker compose down
PG_PSQL     := docker compose exec -T postgres psql -U qiita
endif

PG_COMPOSE_DIR := qiita-control-plane/tests/_postgres

# Run unit tests (no infrastructure required)
test: test-python test-rust

test-python: test-common test-control-plane-without-db test-compute-orchestrator

test-rust: test-data-plane

test-common: build-common
	cd qiita-common && uv run pytest

# Run only the control-plane tests that do not need a database. The DB-bound
# tests carry the `db` marker (set at module level via
# `pytestmark = pytest.mark.db`) and are excluded here; run them via
# `make test-control-plane-with-db`.
test-control-plane-without-db: build-control-plane
	cd qiita-control-plane && uv run pytest -n auto --dist worksteal -m 'not db'

# Run the full control-plane suite, including DB-bound tests. Brings up
# Postgres + applies dbmate migrations; tears down on exit. Set
# QIITA_USE_HOST_POSTGRES=1 to skip Docker bring-up and use a host Postgres.
# `-n auto` fans the suite across xdist workers; each worker provisions its own
# `qiita_test_<worker>` database (see testing/postgres.py) so they don't share
# catalog state. `--dist worksteal` lets an idle worker pull queued tests from a
# busy one, avoiding an end-of-run straggler where the default `load` scheduler
# strands a block of slow DB tests on a single worker.
#
# CP_WITH_DB_ARGS is passed to pytest. CI sets it to `-m db`, because its
# test-python job already runs the `not db` tests.
test-control-plane-with-db: build-control-plane $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd qiita-control-plane && uv run pytest -n auto --dist worksteal $(CP_WITH_DB_ARGS)); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

test-data-plane:
	cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo test

# The browser tier (tests/browser, docs/testing.md): the pages driven in Chromium,
# Firefox and WebKit by Playwright, from the control plane's venv with its `browser`
# dependency group. Brings up Postgres as the DB tier does (or uses a host Postgres
# with QIITA_USE_HOST_POSTGRES=1) and needs Playwright's browsers, which `make
# dev-setup` says how to install. Writes the es-MX report and the control plane's
# log to tests/browser/artifacts/, or to QIITA_BROWSER_ARTIFACTS. BROWSER_ARGS is
# passed to pytest (`--update-snapshots` rewrites the stored Tab orders and trees).
# BROWSER_TESTS, relative to qiita-control-plane/, picks the tests (default: all of
# them; a list of files runs those, in that order).
BROWSER_PYTEST := cd qiita-control-plane && uv run --group browser pytest -c ../tests/browser/pytest.ini
BROWSER_TESTS ?= ../tests/browser
test-browser: build-control-plane $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  (($(BROWSER_PYTEST) $(BROWSER_TESTS) $(BROWSER_ARGS)); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

# On demand, not in `make test-browser` or CI: the browser tier's screenshot page,
# one self-contained HTML file with every page in each view, language and light or
# dark scheme, written to tests/browser/artifacts/screenshots.html (or
# QIITA_BROWSER_ARTIFACTS).
browser-screenshots: build-control-plane $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  (($(BROWSER_PYTEST) --screenshots ../tests/browser/test_screenshots.py $(BROWSER_ARGS)); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

# The web pages on this machine with fake data, signed in as a seeded user, with a
# switcher for who the page is viewed as and its language
# (qiita_control_plane.testing.demo), over https with a self-signed certificate it
# keeps in ~/.cache/qiita-demo and reuses while valid. Refuses to start where a deployed control
# plane's settings are present. Brings Postgres up and down as the DB tier does;
# DEMO_ARGS is passed to the demo: `--port N` (default 8765), and `--bind-address` and
# `--allowed-hosts` to make it reachable from a local network (docs/testing.md).
demo: build-control-plane $(DBMATE_BIN)
	cd qiita-control-plane && uv run --no-sync python -m qiita_control_plane.testing.demo --check-environment
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd qiita-control-plane && uv run --no-sync python -m qiita_control_plane.testing.demo $(DEMO_ARGS)); EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$EC)

# The demo in a container with a Postgres of its own (qiita-control-plane/tests/_demo/),
# published on port QIITA_DEMO_PORT (default 8765) of QIITA_DEMO_PUBLISH_ADDRESS
# (default 127.0.0.1; this machine's address on a local network lets that network
# reach it, with QIITA_DEMO_ALLOWED_HOSTS naming the host names or addresses used).
# Every visitor is signed in as a seeded user. The same refusal as `make demo` runs
# here first, then again inside the container.
DEMO_COMPOSE_DIR := qiita-control-plane/tests/_demo
demo-docker: build-control-plane
	cd qiita-control-plane && uv run --no-sync python -m qiita_control_plane.testing.demo --check-environment
	(cd $(DEMO_COMPOSE_DIR) && docker compose up --build --exit-code-from demo); EC=$$?; \
	  (cd $(DEMO_COMPOSE_DIR) && docker compose down); \
	  exit $$EC

test-compute-orchestrator: build-compute-orchestrator
	cd qiita-compute-orchestrator && uv run pytest -n auto --dist worksteal

# Smoke-test workflow containers (requires apptainer; skips gracefully if absent)
# The apptainer guard and everything it guards are ONE recipe line: `exit 0` ends
# only the line it is on, so a guard on its own line skips nothing — make moves to
# the next line and runs apptainer anyway. The guarded recipe reaches apptainer
# through scripts/build-sif.sh. Comments stay out here at the make level, because
# make joins the continuations into a single shell line and a `#` there would
# swallow the rest of the recipe.
#
# One recipe line means one `@`, so `set -x` restores the per-command trace make
# used to print by echoing each line — CI reads it to see which command failed.
# It is set after the guard so the skip path stays quiet.
#
# The smoke exercises scripts/build-sif.sh end-to-end against real apptainer via
# the _sif-build-smoke sentinel (no licensed artifact). Uses a throwaway
# PATH_DERIVED so the built SIF lands in a temp images/ dir. The trap removes it on
# success, failure, OR signal; set -e propagates a build failure as the recipe's
# exit status (no trailing `exit` tripwire).
test-workflows:
	@if ! command -v apptainer > /dev/null 2>&1; then \
		echo "apptainer not found — skipping workflow smoke tests"; \
		exit 0; \
	fi; \
	set -ex; \
	smoke_derived=$$(mktemp -d); trap 'rm -rf "$$smoke_derived"' EXIT; \
	mkdir -p "$$smoke_derived/images"; \
	PATH_DERIVED="$$smoke_derived" bash scripts/build-sif.sh _sif-build-smoke

# Run integration tests (requires Docker for Postgres, OR set
# QIITA_USE_HOST_POSTGRES=1 to use a Postgres provisioned outside this Makefile
# — useful on macOS where Docker isn't available; CI uses this on macos-latest).
# Runs the Python integration tests, then the Rust DuckLake tests (which need
# Postgres). The Rust half runs even when the Python half fails; the exit status
# is the worse of the two. System tests (real GG2 data) are excluded — use
# make test-system.
#
# Each half brings Postgres up and tears it down itself, so CI runs them as
# separate jobs and shards each one:
#   QIITA_INTEGRATION_SHARD=<i>/<n>  the i-th of n slices of the Python test
#                                    modules (tests/integration/conftest.py).
#   RUST_INTEGRATION_ARGS=<args>     passed to `cargo test --features
#                                    integration`: a test-name filter, or
#                                    `-- --skip <filter>`.
#
# Set QIITA_DP_START_TIMEOUT_S to widen the data-plane gRPC-startup wait (default
# 30s) on a slow/loaded runner — the poll returns the instant the port opens, so
# raising it is free on success.
test-integration:
	$(MAKE) test-integration-python; PY_EC=$$?; \
	  $(MAKE) test-integration-rust; RS_EC=$$?; \
	  exit $$(( PY_EC > RS_EC ? PY_EC : RS_EC ))

# Builds the data plane debug binary first so the Python tests can spawn it
# without shelling out to cargo.
test-integration-python: build-data-plane-debug build-integration $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd tests/integration && uv run pytest -m 'not system'); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

# The qiita_ducklake catalog is dropped/recreated first because DuckLake pins
# DATA_PATH into the catalog: a host-mode Postgres keeps the catalog that the
# Python half left, whose DATA_PATH is a pytest tmp_path_factory dir, while Rust
# defaults to /tmp/qiita-integration-ducklake-data. Mirrors the Python
# reset_ducklake_catalog() helper in tests/integration/conftest.py.
test-integration-rust:
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd $(PG_COMPOSE_DIR) && $(PG_PSQL) -d postgres \
	     -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'qiita_ducklake' AND pid != pg_backend_pid()" \
	     -c "DROP DATABASE IF EXISTS qiita_ducklake" \
	     -c "CREATE DATABASE qiita_ducklake OWNER qiita") && \
	   (cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo test --features integration $(RUST_INTEGRATION_ARGS)); RS_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$RS_EC)

# Run system tests with real GG2 backbone data. Intended to be invoked
# manually before cutting a release candidate — not part of the default
# CI matrix. Requires Docker + data in localdocs/scratch/, or
# QIITA_USE_HOST_POSTGRES=1 with a host-provisioned Postgres.
#
# Auto-skips when the GG2 dataset is absent: the test's
# pytest.mark.skipif gate yields a "1 skipped" pytest summary and exit 0
# rather than an error, so running this target on a machine without the
# data is harmless. See tests/integration/test_system_gg2_backbone.py
# for the expected file paths under localdocs/scratch/.
#
# Slow (~60 min on a 30 GiB host): hashes 331K sequences (≈25 min for
# the bin-pack-batched aggregate over 12 GB compressed staging), mints
# features, writes chunked Parquet (reference_load chunks-write is
# another bin-pack-batched JOIN+sort over the same 30+ GB of decoded
# chunk_data; ~20-30 min). Pytest timeout matches the test's internal
# 90-minute watch — the work itself fits comfortably under that on this
# host once the OOM walls are out of the way.
test-system: build-data-plane-debug build-integration
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd tests/integration && uv run pytest -m system -x --timeout=5400); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

# Lint all components
lint: lint-python lint-rust

lint-python: lint-common lint-control-plane lint-compute-orchestrator lint-repo-python

lint-rust: lint-data-plane

lint-common:
	cd qiita-common && uv run ruff check . && uv run ruff format --check .

lint-control-plane:
	cd qiita-control-plane && uv run ruff check . && uv run ruff format --check .

lint-data-plane:
	cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo clippy -- -D warnings && cargo fmt --check

lint-compute-orchestrator:
	cd qiita-compute-orchestrator && uv run ruff check . && uv run ruff format --check .

# Python outside the three packages, with the ruff qiita-common's venv installs;
# the settings come from ruff.toml. workflows/ is not here; see workflows/ruff.toml.
lint-repo-python:
	cd qiita-common && uv run ruff check ../tests/integration ../tests/browser ../scripts && uv run ruff format --check ../tests/integration ../tests/browser ../scripts

$(DBMATE_BIN):
	mkdir -p $(LOCAL_BIN)
	curl -fsSL -o $@ https://github.com/amacneil/dbmate/releases/latest/download/dbmate-$(DBMATE_ARCH)
	chmod +x $@

$(GRPCURL_BIN):
	mkdir -p $(LOCAL_BIN)
	curl -fsSL https://github.com/fullstorydev/grpcurl/releases/download/v$(GRPCURL_VERSION)/grpcurl_$(GRPCURL_VERSION)_$(GRPCURL_ARCH).tar.gz \
	  | tar -xz -C $(LOCAL_BIN) grpcurl

# Run database migrations
migrate: $(DBMATE_BIN)
	cd qiita-control-plane && $(DBMATE_BIN) --migrations-table public.schema_migrations --no-dump-schema up

# Sync action YAMLs from workflows/ into qiita.action.
# Idempotent: only writes YAML-authoritative columns; operational columns
# (enabled, first_seen_at, disabled_*) are preserved across runs. CI runs
# this on deploy after `make migrate`; operators can re-run by hand for
# manual recovery (e.g., to push a hotfixed YAML without redeploying).
# Reads DATABASE_URL from env, same as `make migrate`.
sync-actions:
	cd qiita-control-plane && uv run qiita-admin actions sync --workflows-dir ../workflows

# Build and print deploy instructions (no sudo)
deploy: build
	@echo "=== Build complete. Install as admin: ==="
	@echo ""
	@echo "  First deploy:     sudo QIITA_HOSTNAME=<fqdn> deploy/local-deploy.sh   (docs/runbooks/first-deploy.md)"
	@echo "  Established host: sudo make redeploy QIITA_HOSTNAME=<fqdn>           (docs/runbooks/redeploy.md)"
	@echo ""
	@echo "Both render /etc/nginx/conf.d/qiita.conf and restart one data-plane unit per"
	@echo "port, from /etc/qiita/data-plane.env. deploy/nginx/qiita.conf is a template:"
	@echo "copied as is, it fails 'nginx -t'."
	@echo ""
	@echo "Then verify: make verify-health"

# Verify all services are healthy after deploy
verify-health: $(GRPCURL_BIN)
	@echo "Checking control plane..."
	@curl -sf http://localhost:8080/health || (echo "FAIL: control plane" && exit 1)
	@echo " OK"
	@echo "Checking compute orchestrator..."
	@curl -sf http://localhost:8081/health || (echo "FAIL: compute orchestrator" && exit 1)
	@echo " OK"
	@echo "Checking data plane (instance 50051 only; verify-deploy checks every member)..."
	@$(GRPCURL_BIN) -plaintext localhost:50051 grpc.health.v1.Health/Check || (echo "FAIL: data plane" && exit 1)
	@echo " OK"
	@echo "All services healthy."

# Read-only config/secret preflight on an established host. Run as root
# (`sudo make preflight`) for the full picture, or as the operator account that
# holds the .env config-read ACL (no sudo) — env-consistency checks run and token
# owner/mode is still verified, but token fingerprints degrade to n/a.
# Validates PATH_SCRATCH byte-identity, HMAC CP==DP, token-file perms, and
# connection-string shape; prints non-secret fingerprints. See deploy/preflight.sh.
preflight:
	bash deploy/preflight.sh

# One-command post-deploy verification on an established host (run as root):
#   sudo make verify-deploy QIITA_HOSTNAME=qiita-miint.ucsd.edu
# Runs health aggregate + qiita.action list + compute-readiness + the CP miint
# LOAD + ENA reachability from the control plane, each with the correct service
# account/env baked in, then the preflight fingerprint summary.
# Use this instead of hand-copying verify lines (see docs/runbooks/redeploy.md §7).
verify-deploy:
	QIITA_HOSTNAME="$(QIITA_HOSTNAME)" bash deploy/verify.sh

# All-in-one guided incremental redeploy. Run as ROOT from the admin account —
# it sudo -u's into the operator (qiita) for pull/migrate and into the service
# accounts (qiita-api/qiita-orch) for verify, so the no-sudo operator never logs
# in:  sudo make redeploy QIITA_HOSTNAME=qiita-miint.ucsd.edu
# Codifies redeploy.md's skeleton (pull -> preflight -> migration gate ->
# local-deploy.sh -> stage -> verify); migrations stay out-of-band.
redeploy:
	QIITA_HOSTNAME="$(QIITA_HOSTNAME)" bash deploy/redeploy.sh

# ADMIN DEBUGGING ONLY. Read-only DuckDB shell over the lake (qiita_lake) and the
# control-plane database (qiita_cp), for an operator diagnosing the live system.
# It bypasses every authorization check the API enforces — it sees all studies —
# so read-only is not permission: handle what you see as confidential. Not an
# export path and not a user-facing query interface. Needs no root, only the
# group-reads the operator already grants. `bash scripts/lake-shell.sh --help`.
lake-shell:
	@bash scripts/lake-shell.sh

# Check developer tool prerequisites and print install instructions only for missing ones
dev-setup:
	@echo "=== Qiita developer setup ==="
	@echo ""
	@if command -v uv > /dev/null 2>&1; then \
		echo "  uv         ✓  $$(uv --version)"; \
	else \
		echo "--- uv: NOT installed (required) ---"; \
		echo "  curl -LsSf https://astral.sh/uv/install.sh | sh"; \
		echo ""; \
	fi
	@if command -v cargo > /dev/null 2>&1; then \
		echo "  Rust/cargo ✓  $$(cargo --version)"; \
	else \
		echo "--- Rust/cargo: NOT installed (required) ---"; \
		echo "  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh"; \
		echo ""; \
	fi
	@if command -v psql > /dev/null 2>&1; then \
		echo "  PostgreSQL ✓  $$(psql --version)"; \
	else \
		echo "--- PostgreSQL: NOT installed (required) ---"; \
		echo "  NOTE: Postgres serves two roles: the control-plane app DB and the"; \
		echo "        DuckLake catalog for the data plane."; \
		echo "  Debian/Ubuntu:"; \
		echo "    sudo apt-get install -y postgresql && sudo systemctl enable --now postgresql"; \
		echo "  RHEL/CentOS/Fedora:"; \
		echo "    sudo dnf install -y postgresql-server postgresql-contrib"; \
		echo "    sudo postgresql-setup --initdb && sudo systemctl enable --now postgresql"; \
		echo "  macOS:"; \
		echo "    brew install postgresql@17 && brew services start postgresql@17"; \
		echo ""; \
	fi
	@if command -v apptainer > /dev/null 2>&1; then \
		echo "  apptainer  ✓  $$(apptainer --version)"; \
	else \
		echo "--- apptainer: NOT installed (optional; workflow containers are built in CI if absent) ---"; \
		echo "  macOS: not natively supported — 'make build' and 'make test' skip gracefully."; \
		echo "    Use Lima for a Linux VM if needed: brew install lima"; \
		echo "  Debian/Ubuntu amd64:"; \
		echo "    APPTAINER_VERSION=1.4.5"; \
		echo "    sudo apt-get install -y fuse2fs uidmap"; \
		echo "    wget https://github.com/apptainer/apptainer/releases/download/v\$${APPTAINER_VERSION}/apptainer_\$${APPTAINER_VERSION}_amd64.deb"; \
		echo "    sudo dpkg -i apptainer_\$${APPTAINER_VERSION}_amd64.deb && rm apptainer_\$${APPTAINER_VERSION}_amd64.deb"; \
		echo "  RHEL/CentOS/Fedora amd64:"; \
		echo "    APPTAINER_VERSION=1.4.5"; \
		echo "    wget https://github.com/apptainer/apptainer/releases/download/v\$${APPTAINER_VERSION}/apptainer-\$${APPTAINER_VERSION}-1.x86_64.rpm"; \
		echo "    sudo dnf install -y ./apptainer-\$${APPTAINER_VERSION}-1.x86_64.rpm && rm apptainer-\$${APPTAINER_VERSION}-1.x86_64.rpm"; \
		echo ""; \
	fi
	@browsers="$${PLAYWRIGHT_BROWSERS_PATH:-$$( [ "$$(uname -s)" = Darwin ] && echo $$HOME/Library/Caches/ms-playwright || echo $$HOME/.cache/ms-playwright )}"; \
	if ls -d "$$browsers"/chromium-* "$$browsers"/firefox-* "$$browsers"/webkit-* > /dev/null 2>&1; then \
		echo "  Playwright browsers ✓  $$browsers"; \
	else \
		echo "--- Playwright browsers: NOT installed (optional; needed by 'make test-browser') ---"; \
		echo "  cd qiita-control-plane && uv run --group browser playwright install chromium firefox webkit"; \
		echo "  Debian/Ubuntu also need the browsers' system libraries (sudo):"; \
		echo "    cd qiita-control-plane && uv run --group browser playwright install-deps chromium firefox webkit"; \
		echo ""; \
	fi
	@echo ""
	@echo "NOTE: dbmate and grpcurl are fetched automatically by 'make migrate' and"
	@echo "      'make verify-health' — no manual install needed."
	@echo ""
	@echo "After setup: make install-hooks && make build && make test && make lint"

# Install and activate pre-commit hooks (run once after cloning)
install-hooks:
	uv tool install pre-commit
	pre-commit install

clean:
	cd qiita-common && rm -rf .venv __pycache__ .pytest_cache .ruff_cache
	cd qiita-control-plane && rm -rf .venv __pycache__ .pytest_cache .ruff_cache
	cd qiita-data-plane && cargo clean
	cd qiita-compute-orchestrator && rm -rf .venv __pycache__ .pytest_cache .ruff_cache

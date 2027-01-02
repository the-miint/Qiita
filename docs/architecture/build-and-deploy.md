# Build, Layout and CI

## Deployment

On-premise Linux, systemd services. Local dev on macOS.

The `make deploy` target builds all components and prints the admin command that installs them: `deploy/local-deploy.sh` on a first deploy, `make redeploy` on an established host. An admin runs it.

The data plane is deployed as systemd instances of the `qiita-data-plane@.service` template. The instance specifier is the listen port and `QIITA_DATA_PLANE_BIND_HOST` the address (default `127.0.0.1`), so `qiita-data-plane@50051` listens on `127.0.0.1:50051`. The nginx upstream `qiita_data_plane` (in `deploy/nginx/qiita.conf`) balances gRPC across the members. `deploy/activate.sh` renders that upstream on every deploy from three keys in `/etc/qiita/data-plane.env` — this host's ports, data planes on other hosts, and the bind host — and enables and restarts one unit per port, writing each a drop-in with the local instance count and, when `QIITA_DATA_PLANE_INSTANCE_MEMORY_MAX` is set, its `MemoryMax=` ("Per-instance limits" in `deploy/_common.sh`). nginx also serves the same upstream on a loopback listener, `127.0.0.1:50050`, for on-host clients, and `deploy/verify.sh` health-checks each member and that listener. The keys, defaults and validation are under "Data-plane topology" in `deploy/_common.sh`; the procedure is [`docs/runbooks/data-plane-scaling.md`](../runbooks/data-plane-scaling.md).

## Monorepo Structure

```
qiita/
├── Makefile                        # unified entry point: build, test, lint, deploy, migrate
├── .github/
│   ├── pull_request_template.md    # PR description skeleton, incl. the Reviewer loop block
│   └── workflows/
│       ├── ci.yml                  # lint + unit/integration tests across components (no CI deploy)
│       └── review-loop-check.yml   # the PR description carries the Reviewer loop block
├── qiita-common/
│   ├── pyproject.toml              # shared Pydantic models, config, client utilities
│   └── src/
│       └── qiita_common/
│           ├── __init__.py
│           ├── models/                     # work-ticket / API schemas, principal + action types (domain submodules re-exported via models/__init__.py)
│           ├── api_paths.py                # canonical REST path constants (shared CP↔CO)
│           ├── page_paths.py               # web page path constants, outside /api/v1
│           ├── auth_constants.py           # scope names, token prefixes
│           ├── config.py                   # env-var loading helpers
│           ├── log.py                      # structured-logging setup
│           ├── client.py                   # base async REST client for service-to-service
│           ├── compute_backend_client.py   # CP → orchestrator /step/* client (submit/status/result/find-by-name)
│           ├── backend_failure.py          # typed BackendFailure model + JSON round-trip
│           ├── actions.py                  # action YAML schema + loader
│           └── parquet.py                  # parquet column/sort helpers
├── qiita-control-plane/
│   ├── pyproject.toml              # uv-managed, depends on qiita-common
│   ├── uv.lock
│   ├── db/
│   │   └── migrations/             # dbmate SQL migration files
│   ├── src/
│   │   └── qiita_control_plane/
│   │       ├── __init__.py
│   │       ├── main.py             # FastAPI app entry point + /health endpoint
│   │       ├── config.py           # settings (DB URL, Flight signing seed, cookie secret, AuthRocket JWKS URL)
│   │       ├── db.py               # asyncpg connection pool setup
│   │       ├── deps.py             # FastAPI dependency-injection helpers (sessions, scopes)
│   │       ├── dispatch.py         # dispatch + reconcile_inflight_tickets (restart re-attach)
│   │       ├── runner/             # per-ticket workflow runner package (walks action steps; drives submit→poll→result)
│   │       ├── step_progress.py    # qiita.work_ticket_step writers/readers (restart-recovery spine)
│   │       ├── auth/               # JWT verification, Ed25519 ticket signing, AuthRocket integration
│   │       ├── actions/            # action library + sync from workflows/
│   │       ├── cli/                # qiita-admin CLI surface
│   │       ├── repositories/       # asyncpg query layer per resource (biosample, study, user, ...)
│   │       ├── testing/            # shared test fixtures (postgres, sessions, JWKS harness), the demo and its seed data
│   │       ├── pages/              # the web pages: routes, languages, session, CSRF, security headers (docs/web-ui.md)
│   │       ├── templates/          # Jinja templates: pages/ and email/
│   │       ├── locale/             # the pages' gettext catalogs (en_US, es_MX); the .mo files are compiled, not committed
│   │       ├── static/             # the pages' stylesheets, scripts and images, and the API docs' vendored bundles (THIRD_PARTY_NOTICES.md)
│   │       └── routes/
│   │           ├── _helpers.py              # response shaping shared by sibling route modules
│   │           ├── admin.py                 # admin endpoints (service-account mint, role grants, ...)
│   │           ├── alignment.py             # sharded-alignment config identity (alignment_idx minting)
│   │           ├── assembly.py              # per-run contig DoGet ticket minting
│   │           ├── auth.py                  # login flow + PAT mint + handoff
│   │           ├── biosample.py             # biosample import + study-scoped metadata / field routes
│   │           ├── host_filter_profile.py   # host-filter profile catalog and its audited repoint
│   │           ├── prep_protocol.py         # prep-protocol discovery for the bcl-convert flow
│   │           ├── prep_sample.py           # prep-sample reads, retirement, study-local field CRUD
│   │           ├── read.py                  # block-read DoGet ticket minting
│   │           ├── read_masked.py           # mask_idx minting, mask reads, the service's masked-read DoGet ticket
│   │           ├── read_masked_export.py    # the masked-read export a person drives (roster + ticket)
│   │           ├── reference.py             # reference CRUD, membership, genome/feature minting
│   │           ├── sequence_range.py        # contiguous sequence-range allocation per prep_sample
│   │           ├── sequenced_sample.py      # sequenced-sample import + study-scoped reads / metadata
│   │           ├── sequencing_run.py        # sequencing-run + sequenced-pool mint routes
│   │           ├── study.py
│   │           ├── upload.py                # generic Arrow-data staging slots + DoPut ticket
│   │           ├── user.py
│   │           └── work_ticket.py           # work-ticket CRUD + Flight ticket issuance
│   └── tests/
│       ├── conftest.py
│       ├── _postgres/              # docker-compose.yml + initdb for Postgres harness (shared with tests/integration)
│       ├── _demo/                  # make demo's Dockerfile and docker-compose.yml
│       ├── auth/
│       ├── cli/
│       ├── pages/
│       ├── repositories/
│       └── routes/
├── qiita-data-plane/
│   ├── Cargo.toml                  # deps: arrow-flight, tonic, duckdb, ed25519-dalek, sha2
│   └── src/
│       ├── main.rs                 # tonic server entry, Flight service + gRPC health check registration
│       ├── config.rs               # settings (DuckLake catalog DB URL, Flight public key)
│       ├── flight_service/         # impl FlightService trait (do_get, do_put, do_action)
│       ├── auth.rs                 # Ed25519 Flight-ticket verification (public key)
│       └── ducklake.rs             # DuckDB/DuckLake connection management, ducklake_add_data_files
├── qiita-compute-orchestrator/
│   ├── pyproject.toml              # uv-managed, depends on qiita-common
│   ├── uv.lock
│   ├── src/
│   │   └── qiita_compute_orchestrator/
│   │       ├── __init__.py
│   │       ├── main.py             # service entry point + /health; lifespan runs jobs/ boot scan
│   │       ├── config.py           # settings (compute backend, shared FS root, CP↔CO token, SLURM creds)
│   │       ├── backend.py          # ComputeBackend abstract base (submit/status/result/find-by-name + aclose)
│   │       ├── step.py             # /api/v1/step/{submit,status,result,find-by-name} routes + submit-time prefix check
│   │       ├── backends/
│   │       │   ├── local.py        # LocalBackend (DuckDB + miint in-process; dev / test)
│   │       │   └── slurm.py        # SlurmBackend (slurmrestd dispatch + polling)
│   │       ├── jobs/
│   │       │   ├── __init__.py     # run_native_job framework dispatcher + boot-time scan
│   │       │   ├── __main__.py     # `python -m` SLURM launcher (params.json → run_native_job)
│   │       │   └── fastq_to_parquet.py  # native job: FASTQ → Parquet via DuckDB + miint
│   │       │                            # (per-sample, sequenced_sample-scoped)
│   │       ├── miint.py            # shared miint install + DuckDB-conn helpers; re-exports the Parquet option sets
│   │       └── slurm/
│   │           ├── client.py       # slurmrestd REST client
│   │           ├── contract.py     # shared constants + JobParams: EXPECTED_FILE_MODE,
│   │           │                   # MANIFEST_FILENAME, JOB_PARAMS_FILENAME, JobParams (params.json shape)
│   │           ├── payload.py      # JSON job-submit payload builder (container + native scripts)
│   │           └── verify.py       # post-job output verification (mode 440, identifier sort)
│   └── tests/
│       └── conftest.py
├── tests/
│   ├── browser/                    # make test-browser: the web pages in Chromium, Firefox and WebKit (docs/testing.md)
│   └── integration/
│       ├── conftest.py             # cross-component fixtures: postgres, services, dataplane binary
│       ├── _pg_env.py              # postgres connection helpers (Docker vs host mode)
│       ├── _runner_helpers.py      # workflow-runner test helpers
│       ├── test_smoke.py
│       ├── test_doget.py           # CP-signed ticket → DP DoGet round-trip
│       ├── test_step_dispatch.py   # CP → orchestrator /step/submit flow
│       ├── test_action_library.py
│       ├── test_action_sync.py
│       ├── test_reference_add_smoke.py
│       ├── test_e2e_reference.py
│       └── test_system_gg2_backbone.py  # @pytest.mark.system; real GG2 backbone
├── workflows/
│   ├── amplicon/
│   │   ├── 1.0.0.yaml              # versioned amplicon denoise workflow
│   │   └── 1.1.0.yaml              # minimal Rapid 16S: drops primer-orient, adds the per-sample gate
│   ├── golay-demux/
│   │   └── 1.0.0.yaml              # versioned bcl-convert + Golay demux workflow
│   └── reference-add/
│       └── 1.0.0.yaml              # versioned reference-ingest workflow
├── deploy/
│   ├── systemd/
│   │   ├── qiita-control-plane.service
│   │   ├── qiita-data-plane@.service       # template unit; instance = listen port (e.g. @50051)
│   │   └── qiita-compute-orchestrator.service
│   └── nginx/
│       └── qiita.conf              # REST and gRPC routing, TLS termination, HTTP/2
└── .gitignore
```

## Build System (Makefile)

The unified build entry point lives in [`Makefile`](../../Makefile). The recipes below mirror the public-API targets verbatim; the test in [`qiita-common/tests/test_makefile_doc_sync.py`](../../qiita-common/tests/test_makefile_doc_sync.py) asserts they stay in sync and is part of `make test`. Internal helpers (`$(DBMATE_BIN)` / `$(GRPCURL_BIN)` auto-fetch, the `UNAME_S/UNAME_M` arch detection, the verbose `dev-setup` install hints) live in `Makefile` only, as do the make-level comments — the sync test compares recipe bodies, so read `Makefile` for why a recipe is shaped the way it is (`test-workflows`' single-line apptainer guard and its `_sif-build-smoke` half are the ones that need it).

<!-- KEEP IN SYNC WITH ../Makefile; qiita-common/tests/test_makefile_doc_sync.py enforces this -->
```makefile
# Build
build: build-common build-control-plane build-data-plane build-compute-orchestrator build-integration build-workflows

build-common:
	cd qiita-common && uv sync

build-control-plane:
	cd qiita-control-plane && uv sync --reinstall-package qiita-common
	cd qiita-control-plane && uv run --no-sync python -m qiita_control_plane.pages.compile_catalogs

build-data-plane:
	cd qiita-data-plane && cargo build --release --features duckdb/bundled

build-data-plane-debug:
	cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo build

build-compute-orchestrator:
	cd qiita-compute-orchestrator && uv sync --reinstall-package qiita-common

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

# Test (layered by infrastructure cost)
test: test-python test-rust

test-python: test-common test-control-plane-without-db test-compute-orchestrator

test-rust: test-data-plane

test-common: build-common
	cd qiita-common && uv run pytest

test-control-plane-without-db: build-control-plane
	cd qiita-control-plane && uv run pytest -n auto --dist worksteal -m 'not db'

test-control-plane-with-db: build-control-plane $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd qiita-control-plane && uv run pytest -n auto --dist worksteal $(CP_WITH_DB_ARGS)); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

test-data-plane:
	cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo test

test-compute-orchestrator: build-compute-orchestrator
	cd qiita-compute-orchestrator && uv run pytest -n auto --dist worksteal

test-workflows:
	@if ! command -v apptainer > /dev/null 2>&1; then \
		echo "apptainer not found — skipping workflow smoke tests"; \
		exit 0; \
	fi; \
	set -ex; \
	smoke_derived=$$(mktemp -d); trap 'rm -rf "$$smoke_derived"' EXIT; \
	mkdir -p "$$smoke_derived/images"; \
	PATH_DERIVED="$$smoke_derived" bash scripts/build-sif.sh _sif-build-smoke

test-integration:
	$(MAKE) test-integration-python; PY_EC=$$?; \
	  $(MAKE) test-integration-rust; RS_EC=$$?; \
	  exit $$(( PY_EC > RS_EC ? PY_EC : RS_EC ))

test-integration-python: build-data-plane-debug build-integration $(DBMATE_BIN)
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd tests/integration && uv run pytest -m 'not system'); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

test-integration-rust:
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd $(PG_COMPOSE_DIR) && $(PG_PSQL) -d postgres \
	     -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'qiita_ducklake' AND pid != pg_backend_pid()" \
	     -c "DROP DATABASE IF EXISTS qiita_ducklake" \
	     -c "CREATE DATABASE qiita_ducklake OWNER qiita") && \
	   (cd qiita-data-plane && DUCKDB_DOWNLOAD_LIB=1 cargo test --features integration $(RUST_INTEGRATION_ARGS)); RS_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$RS_EC)

test-system: build-data-plane-debug build-integration
	(cd $(PG_COMPOSE_DIR) && $(PG_BRINGUP)) && \
	  ((cd tests/integration && uv run pytest -m system -x --timeout=5400); PY_EC=$$?; \
	   (cd $(PG_COMPOSE_DIR) && $(PG_TEARDOWN)); \
	   exit $$PY_EC)

# Lint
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

lint-repo-python:
	cd qiita-common && uv run ruff check ../tests/integration ../tests/browser ../scripts && uv run ruff format --check ../tests/integration ../tests/browser ../scripts

# DB / actions
migrate: $(DBMATE_BIN)
	cd qiita-control-plane && $(DBMATE_BIN) --migrations-table public.schema_migrations --no-dump-schema up

sync-actions:
	cd qiita-control-plane && uv run qiita-admin actions sync --workflows-dir ../workflows

# Deploy / health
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

# Setup / hooks
install-hooks:
	uv tool install pre-commit
	pre-commit install

# Cleanup
clean:
	cd qiita-common && rm -rf .venv __pycache__ .pytest_cache .ruff_cache
	cd qiita-control-plane && rm -rf .venv __pycache__ .pytest_cache .ruff_cache
	cd qiita-data-plane && cargo clean
	cd qiita-compute-orchestrator && rm -rf .venv __pycache__ .pytest_cache .ruff_cache
```

## CI (GitHub Actions)

CI is two workflows. [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml) lints, builds and tests. [`.github/workflows/review-loop-check.yml`](../../.github/workflows/review-loop-check.yml) checks the pull request description. Where a workflow's comments give the reason for a job or step, that comment is the one place it is written, so this section does not copy it. What the files cannot say about themselves:

- **Jobs.** In `ci.yml`, the `config` job runs first and picks the OS list and the Rust integration shards. `test-python`, `test-control-plane-with-db`, `test-integration-python` (two shards) and `test-integration-rust` (two shards on Ubuntu, one on macOS) each need only `config`; `lint-python`, `rust`, `test-workflows`, `test-browser`, `deploy-note-check` and `changelog-check` need nothing. No test job waits on a lint job or on another test job. `deploy-note-check` and `changelog-check` run on pull requests only. `review-loop-check.yml` has the one job of that name, also on pull requests only. It requires the `## Reviewer loop` block in the description (see "Reviewing a branch" in `CLAUDE.md`).
- **OS matrix.** A pull request runs the matrix jobs on Ubuntu only. A push to `main` runs them on Ubuntu and macOS. `lint-python`, `rust`, `test-workflows` and `test-browser` are always Ubuntu-only; on macOS, `make lint-rust test-rust` runs in the second `test-integration-python` shard, which keeps the macOS side to five jobs (the `config` job's comment says why).
- **Labels.** `ci-macos` adds macOS to a pull request's matrix. `no-deploy-note` skips `deploy-note-check`, `no-changelog` skips `changelog-check`, and `no-agent-review` skips `review-loop-check`.

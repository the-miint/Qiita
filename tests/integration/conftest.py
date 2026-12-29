"""Integration test fixtures for cross-component flows.

Postgres must be running on :5433 (via docker compose up -d --wait).
The qiita-data-plane debug binary must be pre-built before running any test
that uses the `data_plane` fixture (see `make build-data-plane-debug`).

Postgres / session / JWKS / FASTA fixtures are extracted into the
qiita_control_plane.testing subpackage and re-exported here so that both
the control-plane and integration suites resolve the same fixture by name.
"""

import asyncio
import base64
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

# Set token env vars BEFORE any qiita_compute_orchestrator import so
# Settings.from_env() — eagerly called by `make_cp_client` in the
# fastq_to_parquet pipeline — finds the env-var fallback. Same pattern
# used by qiita-compute-orchestrator/tests/conftest.py for its
# in-package tests.
os.environ.setdefault("QIITA_ALLOW_TOKEN_ENV", "true")
os.environ.setdefault("CP_TO_CO_TOKEN", "test-cp-to-co-token")
os.environ.setdefault("CO_TO_CP_TOKEN", "test-co-to-cp-token")

import asyncpg  # noqa: E402
import httpx  # noqa: E402
import pytest  # noqa: E402
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.duckdb_miint import setup_miint_test_env  # noqa: E402
from qiita_control_plane.testing.db_teardown import (
    resolve_ena_study_idxs,
    teardown_ena_study_graph,
)
from qiita_control_plane.testing.jwks import jwks_harness  # noqa: F401
from qiita_control_plane.testing.postgres import (  # noqa: F401
    _run_db_migrations,
    postgres_pool,
    postgres_url,
    resolve_postgres_url,
)
from qiita_control_plane.testing.sessions import (  # noqa: F401
    compute_worker_service_account,
    human_admin_session,
    regular_user_session,
)

from _pg_env import (
    DUCKLAKE_VERSION,
    LIB_PATH_ENV,
    ducklake_catalog_connstr,
    find_duckdb_lib_dir,
)

# Integration tests run native orchestrator jobs (hash_sequences,
# stage_local_fasta, reference_load) in-process via LocalBackend, which LOAD the
# pre-staged miint extension (open_miint_conn — LOAD-only, like production).
# Point the install at the team mirror and a per-suite private extension
# directory — same as the control-plane and orchestrator conftests — then stage
# once into it (`_stage_miint_extension` below), mirroring the deploy. Set at
# module load (before any test/fixture connects); the env is read at DuckDB
# connect() time, so placement after the import block is correct.
setup_miint_test_env("integration")


def _parse_shard(spec: str) -> tuple[int, int]:
    """Parse QIITA_INTEGRATION_SHARD's `<index>/<total>` (1-based)."""
    index_text, sep, total_text = spec.partition("/")
    try:
        index, total = int(index_text), int(total_text)
    except ValueError:
        index = total = 0
    if not sep or total < 1 or not 1 <= index <= total:
        raise pytest.UsageError(
            f"QIITA_INTEGRATION_SHARD={spec!r}: expected <index>/<total> with "
            f"1 <= index <= total, e.g. 1/2"
        )
    return index, total


def pytest_collection_modifyitems(config, items):
    """Keep only this shard's test modules when QIITA_INTEGRATION_SHARD is set.

    Modules are dealt round-robin in sorted order, so every module lands in
    exactly one shard and a new module needs no assignment. A whole module goes
    to one shard because the `data_plane` fixture is module-scoped. Each shard
    runs against its own Postgres (CI gives each its own job).
    """
    spec = os.environ.get("QIITA_INTEGRATION_SHARD")
    if not spec:
        return
    index, total = _parse_shard(spec)
    modules = sorted({item.nodeid.split("::", 1)[0] for item in items})
    mine = set(modules[index - 1 :: total])
    kept = [item for item in items if item.nodeid.split("::", 1)[0] in mine]
    dropped = [item for item in items if item.nodeid.split("::", 1)[0] not in mine]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
    items[:] = kept


@pytest.fixture(scope="session", autouse=True)
def _stage_miint_extension():
    """Stage miint once into the per-suite extension dir so the LOAD-only job
    paths (`open_miint_conn`) work — the integration mirror of the deploy stage.
    Plain INSTALL (not the deploy's FORCE) so the stable temp dir caches across
    runs. Also installs the GPL-boundary tool host once, mirroring the deploy's
    `stage_miint_extension` (bowtie2 alignment runs behind it), so the sharded-
    alignment smoke finds it pre-installed as a native job does. Kept in step with
    qiita-compute-orchestrator/tests/conftest.py's identical fixture."""
    import os

    import duckdb
    from qiita_common.duckdb_miint import (
        gpl_boundary_is_outdated,
        miint_connect_config,
        miint_install_sql,
        miint_load_sql,
    )

    with duckdb.connect(":memory:", config=miint_connect_config()) as conn:
        conn.execute(miint_install_sql())
        conn.execute(miint_load_sql())
        row = conn.execute("SELECT install_gpl_boundary()").fetchone()
        # install_gpl_boundary() keeps a cached binary of any version; replace one
        # older than the miint functions under test accept.
        if row and row[0] and gpl_boundary_is_outdated(row[0]["version"]):
            row = conn.execute("SELECT install_gpl_boundary(true)").fetchone()

    # miint is a CORE dependency: miint_job_env() now REQUIRES MIINT_GPL_BOUNDARY_PATH
    # (native jobs get an ephemeral HOME, so the boundary must be pointed at
    # explicitly). install_gpl_boundary() reports where it installed the binary;
    # point the var there so the sharded-alignment / bowtie2 smokes and any submit
    # path resolve the same boundary a real job would. setdefault → an explicit
    # override still wins. Kept in step with the CO conftest's identical fixture.
    boundary_path = row[0].get("path") if row and row[0] else None
    if boundary_path:
        os.environ.setdefault("MIINT_GPL_BOUNDARY_PATH", boundary_path)


POSTGRES_URL = resolve_postgres_url()
REPO_ROOT = Path(__file__).parent.parent.parent
DATA_PLANE_DIR = REPO_ROOT / "qiita-data-plane"
DATA_PLANE_BINARY = DATA_PLANE_DIR / "target" / "debug" / "qiita-data-plane"
DUCKDB_LIB_DIR = find_duckdb_lib_dir(DATA_PLANE_DIR)
DUCKLAKE_CATALOG_CONNSTR = ducklake_catalog_connstr()

# Cold-start ceiling (seconds) for the data-plane gRPC port to open. The FIRST
# module to use the module-scoped `data_plane` fixture pays the coldest start:
# right after `reset_ducklake_catalog()` drops/recreates the catalog DB, the
# binary must boot, load DuckDB + the miint extension, connect to the catalog,
# and create the DuckLake tables before its first TCP accept — which on a loaded
# CI runner can exceed a tight ceiling (later modules reuse warm caches and come
# up well under it). The poll returns the instant the port opens, so a generous
# ceiling costs nothing on success and only lengthens the wait on a genuine hang.
# Override via QIITA_DP_START_TIMEOUT_S (e.g. CI can set it higher than a local
# box); a malformed value fails loudly here at import rather than mid-run.
DATA_PLANE_START_TIMEOUT_S = float(os.environ.get("QIITA_DP_START_TIMEOUT_S", "30"))


@pytest.fixture(scope="session")
def migrations_dir() -> Path:
    """Path to qiita-control-plane/db/migrations from the integration conftest.

    Resolved from `__file__` because conftest is loaded directly from disk by
    pytest, never copied into site-packages."""
    return REPO_ROOT / "qiita-control-plane" / "db" / "migrations"


TEST_SEQUENCES = {
    "seq1": "ATCGATCGATCG",
    "seq2": "GCTAGCTAGCTA",
    "seq3": "AAATTTTCCCGGG",
    "seq4": "TTTTAAAACCCC",
    "seq5": "GGGGCCCCAAAA",
}


@pytest.fixture
def fasta_file(tmp_path):
    """Create a 5-sequence FASTA file. Used by the hash/mint pipeline test."""
    path = tmp_path / "test.fasta"
    with open(path, "w") as f:
        for name, seq in TEST_SEQUENCES.items():
            f.write(f">{name}\n{seq}\n")
    return path, TEST_SEQUENCES


@pytest.fixture(scope="session")
def control_plane_url() -> str:
    return "http://localhost:8080"


@pytest.fixture(scope="session")
def compute_orchestrator_url() -> str:
    return "http://localhost:8081"


@pytest.fixture(scope="session")
def data_plane_location() -> str:
    return "grpc://localhost:50051"


# ---------------------------------------------------------------------------
# Data plane fixture (shared by any test that needs a live data plane process)
# ---------------------------------------------------------------------------


def reset_ducklake_catalog() -> None:
    """Drop and recreate the DuckLake catalog database for a clean run."""

    async def _do():
        conn = await asyncpg.connect(POSTGRES_URL)
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = 'qiita_ducklake' AND pid != pg_backend_pid()"
        )
        await conn.execute("DROP DATABASE IF EXISTS qiita_ducklake")
        await conn.execute("CREATE DATABASE qiita_ducklake OWNER qiita")
        await conn.close()

    asyncio.run(_do())


def wait_for_grpc(host: str, port: int, timeout: float = DATA_PLANE_START_TIMEOUT_S) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except OSError:
            time.sleep(0.2)
    return False


def data_plane_env(
    signing_key: bytes, scratch_base: Path, persistent_base: Path, port: int
) -> dict[str, str]:
    """The environment the data-plane binary boots with in these tests: listening on
    `port`, verifying tickets signed with `signing_key`, against the test catalog."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    lib_path = os.environ.get(LIB_PATH_ENV, "")
    if DUCKDB_LIB_DIR is not None and DUCKDB_LIB_DIR.is_dir():
        lib_path = f"{DUCKDB_LIB_DIR}:{lib_path}" if lib_path else str(DUCKDB_LIB_DIR)
    return {
        **os.environ,
        "LISTEN_ADDR": f"{LOOPBACK_HOST}:{port}",
        # The data plane verifies with the PUBLIC key derived from the signing seed.
        "FLIGHT_TICKET_PUBLIC_KEY": base64.b64encode(
            Ed25519PrivateKey.from_private_bytes(signing_key).public_key().public_bytes_raw()
        ).decode(),
        "DUCKLAKE_CATALOG_CONNSTR": DUCKLAKE_CATALOG_CONNSTR,
        "PATH_PERSISTENT": str(persistent_base),
        "PATH_SCRATCH": str(scratch_base),
        # Pinned so the data plane's boot does not depend on the memory of the
        # machine running the suite.
        "DUCKDB_MEMORY_LIMIT": "1GiB",
        LIB_PATH_ENV: lib_path,
    }


def alloc_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((LOOPBACK_HOST, 0))
        return s.getsockname()[1]


async def sync_feature_genome_mirror(pool, data_plane) -> int:
    """Replace the live data plane's `feature_genome` mirror with the test Postgres's
    `qiita.feature_genome`, through the control plane's own sync, as a reference load's
    last step does: the reference genome map is served from the mirror, and its ticket
    route's pair count is read from Postgres. Returns the rows the mirror loaded."""
    from qiita_control_plane.actions.library import sync_feature_genome_data

    return await sync_feature_genome_data(
        pool=pool,
        dest=Path(data_plane["upload_staging_root"]) / "feature_genome" / "feature_genome.parquet",
        signing_key=data_plane["secret"],
        data_plane_url=f"grpc://{LOOPBACK_HOST}:{data_plane['port']}",
    )


def ducklake_connect(data_path: str):
    """Open a short-lived Python DuckDB connection attached to DuckLake at data_path.

    The caller is responsible for closing it. Use for seeding or inspecting test
    data — the data plane owns schema creation on startup.
    """
    import duckdb

    conn = duckdb.connect(":memory:")
    conn.execute("LOAD ducklake; LOAD postgres;")
    conn.execute(
        f"ATTACH 'ducklake:postgres:{DUCKLAKE_CATALOG_CONNSTR}' AS qiita_lake"
        f" (DATA_PATH '{data_path}', DUCKLAKE_VERSION '{DUCKLAKE_VERSION}');"
    )
    return conn


async def cleanup_ena_study(pool, study_accession: str) -> None:
    """Tear down the study an ENA import registered, and its whole sample graph.

    `study_accession` is the bioproject accession the study was registered
    under; nothing happens when no study carries it.
    """
    study_idxs = await resolve_ena_study_idxs(pool, [study_accession])
    await teardown_ena_study_graph(pool, study_idxs=study_idxs, run_accessions=[study_accession])


@pytest.fixture(scope="module")
def signing_key() -> bytes:
    """Ed25519 PRIVATE seed (32 bytes) the signing clients / control plane use to
    sign Flight tickets. The data plane under test gets the matching PUBLIC key
    (see the `data_plane` fixture)."""
    return secrets.token_bytes(32)


@pytest.fixture(scope="module")
def data_plane(signing_key, tmp_path_factory):
    """Start the qiita-data-plane binary for the duration of a test module.

    Yields a dict with: process, secret, port, data_path, ducklake_connstr.

    The binary must already be built (see Makefile: build-data-plane-debug).
    DuckLake tables are created by the data plane itself on startup — tests
    must not duplicate the DDL. Tests that need to seed rows should do so via
    `ducklake_connect(data_plane["data_path"])` after the fixture yields.
    """
    if not DATA_PLANE_BINARY.exists():
        pytest.fail(
            f"data plane binary not found at {DATA_PLANE_BINARY}. "
            f"Run 'make build-data-plane-debug' (or 'make test-integration', "
            f"which builds it first)."
        )

    reset_ducklake_catalog()

    # Two base roots; the data plane derives PATH_SCRATCH/staging and
    # PATH_PERSISTENT/ducklake from them (matching production). The CP
    # runner's per-ticket workspace is the sibling PATH_SCRATCH/ticket.
    # mkdir the derived leaves since the DP/DuckLake expect them to exist.
    scratch_base = tmp_path_factory.mktemp("scratch")
    persistent_base = tmp_path_factory.mktemp("persistent")
    data_path = str(persistent_base / "ducklake")
    staging_root = str(scratch_base / "staging")
    workspace_root = str(scratch_base / "ticket")
    os.makedirs(data_path, exist_ok=True)
    os.makedirs(staging_root, exist_ok=True)
    os.makedirs(workspace_root, exist_ok=True)
    port = alloc_free_port()

    env = data_plane_env(signing_key, scratch_base, persistent_base, port)

    proc = subprocess.Popen(
        [str(DATA_PLANE_BINARY)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    time.sleep(1)
    rc = proc.poll()
    if rc is not None:
        stdout, stderr = proc.communicate(timeout=5)
        pytest.fail(
            f"data plane exited with code {rc}.\n"
            f"stdout: {stdout.decode()[:1000]}\nstderr: {stderr.decode()[:1000]}"
        )

    if not wait_for_grpc(LOOPBACK_HOST, port):
        rc = proc.poll()
        if rc is not None:
            stdout, stderr = proc.communicate(timeout=5)
            pytest.fail(
                f"data plane exited during startup with code {rc}.\n"
                f"stdout: {stdout.decode()[:1000]}\nstderr: {stderr.decode()[:1000]}"
            )
        # The process is still alive (rc is None) but never opened the port
        # within the window — a slow cold start that exceeded the ceiling, or a
        # genuine hang. Say which, explicitly: name the pid and the port that
        # never accepted (communicate() yields little here precisely because the
        # process did NOT crash), and point at the override knob so a slow runner
        # is a config bump, not a code change.
        pid = proc.pid
        proc.kill()
        stdout, stderr = proc.communicate(timeout=5)
        pytest.fail(
            f"data plane (pid {pid}) is alive but did not accept a connection on "
            f"{LOOPBACK_HOST}:{port} within {DATA_PLANE_START_TIMEOUT_S:g}s "
            f"(raise QIITA_DP_START_TIMEOUT_S if this is a slow cold start, not a hang).\n"
            f"stdout: {stdout.decode()[:1000]}\nstderr: {stderr.decode()[:1000]}"
        )

    yield {
        "process": proc,
        "secret": signing_key,
        "port": port,
        "data_path": data_path,
        "ducklake_connstr": DUCKLAKE_CATALOG_CONNSTR,
        "upload_staging_root": staging_root,
        "workspace_root": workspace_root,
    }

    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


@pytest.fixture
def flight_client(data_plane):
    """A Flight client on the module's data plane."""
    import pyarrow.flight as flight

    client = flight.FlightClient(f"grpc://{LOOPBACK_HOST}:{data_plane['port']}")
    yield client
    client.close()


@pytest.fixture
async def cli_cp_client(postgres_pool, signing_key, human_admin_session, data_plane):  # noqa: F811
    """The control plane over ASGI, wired to the module's data plane and dispatching
    work tickets to an in-process LocalBackend, with the system admin's PAT. Drains
    any dispatch still running afterwards, so a flaky workflow cannot leak across
    tests."""
    from qiita_control_plane.config import Settings as CPSettings
    from qiita_control_plane.dispatch import build_dispatch_semaphore
    from qiita_control_plane.main import app as cp_app
    from qiita_control_plane.testing.dispatch import opened_data_plane_gate

    from _runner_helpers import LocalComputeBackendClient

    cp_app.state.pool = postgres_pool
    cp_app.state.settings = CPSettings(
        database_url="unused-in-test",
        flight_signing_key=signing_key,
        data_plane_url=f"grpc://{LOOPBACK_HOST}:{data_plane['port']}",
        path_scratch_staging=Path(data_plane["upload_staging_root"]),
        path_scratch_ticket=Path(data_plane["workspace_root"]),
    )
    cp_app.state.compute_backend_client = LocalComputeBackendClient()
    cp_app.state.running_dispatches = set()
    cp_app.state.dispatch_semaphore = build_dispatch_semaphore()
    cp_app.state.data_plane_gate = opened_data_plane_gate()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=cp_app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    ) as client:
        yield client
    pending = list(cp_app.state.running_dispatches)
    if pending:
        _, leftover = await asyncio.wait(pending, timeout=5)
        for task in leftover:
            task.cancel()


@pytest.fixture
def cp_server(tmp_path, signing_key):
    """Spawn the control-plane app under uvicorn against the test
    Postgres; yield its base URL.

    `COMPUTE_ORCHESTRATOR_URL` points at a dead port so the
    work-ticket POST's compute-backend guard passes (it only checks the
    client is non-None) while the background dispatch simply fails —
    irrelevant to what this test pins. The CP→CO token file must exist
    on disk because `ComputeBackendClient.__init__` reads it eagerly,
    so the fixture writes a dummy one.
    """
    port = alloc_free_port()
    token_file = tmp_path / "cp-to-co.token"
    token_file.write_text("unused-dispatch-token")
    # Settings.from_env() requires PATH_SCRATCH, CONTACT_EMAIL, PATH_INGEST_ROOTS,
    # and (since the cookie split) LOGIN_COOKIE_SECRET_KEY — the CP would fail to
    # boot without them. PATH_SCRATCH/ticket and PATH_SCRATCH/staging are derived
    # but don't need to exist for this smoke (the dispatch points at a dead
    # orchestrator port, so the runner never reaches mkdir); the value just needs
    # to be an absolute path so the boot-time validation passes. PATH_INGEST_ROOTS
    # is tmp_path so a test can name a host path it created itself.
    env = {
        **os.environ,
        "DATABASE_URL": resolve_postgres_url(),
        # CP signs Flight tickets with the Ed25519 private seed; the cookie key
        # is a distinct required secret (from_env fails without it).
        "FLIGHT_TICKET_SIGNING_KEY": base64.b64encode(signing_key).decode(),
        "LOGIN_COOKIE_SECRET_KEY": base64.b64encode(b"\x02" * 32).decode(),
        "COMPUTE_ORCHESTRATOR_URL": "http://127.0.0.1:1",
        "CP_TO_CO_TOKEN_PATH": str(token_file),
        "PATH_SCRATCH": str(tmp_path / "scratch"),
        "PATH_INGEST_ROOTS": str(tmp_path),
        "CONTACT_EMAIL": "qiita-test@example.org",
        # GET /api/v1/terms builds its link from it, and the exports that write the
        # data-user notice read that route.
        "QIITA_ENDPOINT_URL": f"http://127.0.0.1:{port}",
    }
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "qiita_control_plane.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    base_url = f"http://127.0.0.1:{port}"

    def _fail(reason: str) -> None:
        proc.terminate()
        out, err = proc.communicate(timeout=5)
        pytest.fail(f"{reason}\nstdout: {out.decode()[:2000]}\nstderr: {err.decode()[:2000]}")

    deadline = time.monotonic() + 20.0
    healthy = False
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            _fail(f"cp server exited during startup (rc={proc.returncode})")
        try:
            resp = httpx.get(f"{base_url}/health", timeout=1.0)
            if resp.status_code == 200:
                # The CP's aggregated /health probes the CO and DP
                # too, but this fixture intentionally configures a
                # dead CO (see COMPUTE_ORCHESTRATOR_URL above) and
                # doesn't spawn a DP — so the aggregate top-level
                # status will be `degraded`. Check the cp sub-
                # service instead, since that's the only piece this
                # test cares about being up. Fall back to top-level
                # status for legacy /health responses that omit the
                # services dict.
                body = resp.json()
                services = body.get("services") or {}
                cp_status = services.get("cp", body.get("status"))
                if cp_status == "ok":
                    healthy = True
                    break
        except httpx.HTTPError:
            pass
        time.sleep(0.25)
    if not healthy:
        _fail("cp server did not become healthy within 20s")

    yield base_url

    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()

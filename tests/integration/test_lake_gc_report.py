"""`scripts/lake-gc.sh`'s report against a real DuckLake catalog.

The script tests in `qiita-compute-orchestrator/tests/test_deploy_scripts.py` stub
`duckdb`, so they pin the SQL the script writes but not that DuckDB accepts it. A
report attaches the catalog READ_ONLY, over a data path the account cannot write, as
an operator in the owning group runs it. This runs that report with the real CLI the
script requires (`qiita_resolve_duckdb_bin` in `deploy/_common.sh`), so a DuckDB or
DuckLake change that stops the maintenance calls from running read-only fails here
rather than on the deploy host.

Needs a `duckdb` CLI (`QIITA_DUCKDB_BIN`, else `duckdb` on PATH): skipped without one
locally, failed without one in CI.
"""

from __future__ import annotations

import asyncio
import os
import re
import shutil
import subprocess
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import duckdb
import pytest

from _pg_env import DUCKLAKE_VERSION
from conftest import DUCKLAKE_CATALOG_CONNSTR, POSTGRES_URL, REPO_ROOT

_LAKE_GC = REPO_ROOT / "scripts" / "lake-gc.sh"
# A catalog database of its own, so the data path it records is this test's and the
# shared `qiita_ducklake` the data-plane fixtures reset is not touched.
_CATALOG_DB = "qiita_lake_gc_report"

pytestmark = pytest.mark.skipif(os.geteuid() == 0, reason="root writes through any permission bits")


def _duckdb_cli() -> str:
    cli = os.environ.get("QIITA_DUCKDB_BIN") or shutil.which("duckdb")
    if cli is None:
        # CI installs the CLI (setup-libduckdb `cli: "true"`), so a missing one there is a
        # broken install, not a machine without it.
        if os.environ.get("CI"):
            pytest.fail("QIITA_DUCKDB_BIN is unset and no duckdb CLI is on PATH in CI")
        pytest.skip("no duckdb CLI installed (QIITA_DUCKDB_BIN or duckdb on PATH)")
    return cli


def _admin(sql: str) -> None:
    async def _run() -> None:
        conn = await asyncpg.connect(POSTGRES_URL)
        try:
            await conn.execute(sql)
        finally:
            await conn.close()

    asyncio.run(_run())


def _snapshot_count() -> int:
    async def _run() -> int:
        conn = await asyncpg.connect(
            urlunsplit(urlsplit(POSTGRES_URL)._replace(path=f"/{_CATALOG_DB}"))
        )
        try:
            return await conn.fetchval("SELECT count(*) FROM ducklake_snapshot")
        finally:
            await conn.close()

    return asyncio.run(_run())


@pytest.fixture
def catalog(tmp_path: Path):
    """A DuckLake catalog in its own database, holding one table, with its data
    path made unwritable. Yields the data-plane env file the script reads."""
    _admin(f"DROP DATABASE IF EXISTS {_CATALOG_DB}")
    _admin(f"CREATE DATABASE {_CATALOG_DB}")
    connstr = re.sub(r"dbname=\S+", f"dbname={_CATALOG_DB}", DUCKLAKE_CATALOG_CONNSTR)
    persistent = tmp_path / "persistent"
    data_path = persistent / "ducklake"
    data_path.mkdir(parents=True)
    with duckdb.connect(":memory:") as conn:
        conn.execute("INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;")
        conn.execute(
            f"ATTACH 'ducklake:postgres:{connstr}' AS lake"
            f" (DATA_PATH '{data_path}/', DUCKLAKE_VERSION '{DUCKLAKE_VERSION}')"
        )
        conn.execute("CREATE TABLE lake.t AS SELECT range AS n FROM range(10)")
        conn.execute("DETACH lake")
    dp_env = tmp_path / "data-plane.env"
    dp_env.write_text(f"DUCKLAKE_CATALOG_CONNSTR='{connstr}'\nPATH_PERSISTENT={persistent}\n")
    data_path.chmod(0o500)
    try:
        yield dp_env
    finally:
        data_path.chmod(0o700)
        _admin(f"DROP DATABASE IF EXISTS {_CATALOG_DB} WITH (FORCE)")


def test_report_runs_read_only_over_an_unwritable_data_path(catalog, tmp_path) -> None:
    """Tests the case where an operator who can read but not write the data path runs
    the default report: every maintenance call runs on the READ_ONLY attach, and the
    catalog gains no snapshot."""
    before = _snapshot_count()
    result = subprocess.run(
        ["bash", str(_LAKE_GC)],
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "DP_ENV": str(catalog),
            "QIITA_DUCKDB_BIN": _duckdb_cli(),
            "TMPDIR": str(tmp_path),
            "QIITA_LAKE_MEMORY_LIMIT": "1GB",
        },
        timeout=300,
    )
    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"
    assert "report only" in result.stdout
    assert "Nothing was removed" in result.stdout
    assert _snapshot_count() == before

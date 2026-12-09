"""Tests for the bcl_convert_prep native job module.

Four layers, none requiring the ``run_preflight`` dep at collection time (the last
imports it inside the test):

- Discovery: the shipped module is importable and passes the native-job
  contract scan. This is the regression guard for the import chain
  (bcl_convert_prep → sequence_range); an import-time error in either
  silently drops the module from the discovered set.
- ``Inputs`` contract: the typed input model accepts the framework-injected
  shape and rejects missing/ill-typed fields.
- ``execute`` fail-fast: with ``run_preflight`` stubbed in, the up-front
  absolute/exists/is-dir guards raise ValueError before any CP round-trip.
- ``execute`` on the metagenomic path, with the CP fetch stubbed and a real
  pre-flight built by ``run_preflight``.
"""

from __future__ import annotations

import contextlib
import csv
import sqlite3
import sys
import types
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError

from qiita_compute_orchestrator.jobs import scan_native_jobs
from qiita_compute_orchestrator.jobs.bcl_convert_prep import Inputs, execute

_MODULE = "qiita_compute_orchestrator.jobs.bcl_convert_prep"


def test_module_passes_native_job_scan():
    """The shipped bcl_convert_prep module imports cleanly and satisfies
    the Inputs+execute contract — so it appears in the boot-time scan.

    Importing it pulls in qiita_compute_orchestrator.sequence_range; this
    is the regression guard against an import-time error in either."""
    assert _MODULE in scan_native_jobs()


def test_inputs_accepts_framework_injected_shape():
    """The four scalars the launcher supplies (action_context path +
    SEQUENCED_POOL scope scalars + work_ticket_idx) validate."""
    inputs = Inputs(
        bcl_input_dir="/data/runs/250101_M00001_0001_000000000-ABCDE",
        sequenced_pool_idx=3,
        sequencing_run_idx=7,
        work_ticket_idx=99,
    )
    assert inputs.bcl_input_dir.name == "250101_M00001_0001_000000000-ABCDE"
    assert inputs.sequenced_pool_idx == 3
    assert inputs.sequencing_run_idx == 7
    assert inputs.work_ticket_idx == 99


def test_inputs_rejects_missing_scope_scalar():
    """A missing framework-injected scalar (sequencing_run_idx here) is a
    contract violation, not a silent default."""
    with pytest.raises(ValidationError):
        Inputs(
            bcl_input_dir="/data/runs/x",
            sequenced_pool_idx=3,
            work_ticket_idx=99,
        )


def test_inputs_rejects_non_int_idx():
    with pytest.raises(ValidationError):
        Inputs(
            bcl_input_dir="/data/runs/x",
            sequenced_pool_idx="not-an-int",
            sequencing_run_idx=7,
            work_ticket_idx=99,
        )


@pytest.fixture
def _stub_run_preflight(monkeypatch):
    """Install a stub ``run_preflight.save_bclconvert_v1_csv`` so
    execute()'s deferred import succeeds without the real dep, letting the
    up-front fail-fast guards run. The stub raises if actually called —
    the fail-fast tests must error out before reaching it."""

    def _save_bclconvert_v1_csv(conn, path):  # pragma: no cover - must not be reached
        raise AssertionError("save_bclconvert_v1_csv should not be called on a fail-fast path")

    root = types.ModuleType("run_preflight")
    root.save_bclconvert_v1_csv = _save_bclconvert_v1_csv
    monkeypatch.setitem(sys.modules, "run_preflight", root)


async def test_execute_rejects_relative_bcl_input_dir(_stub_run_preflight, tmp_path):
    """A non-absolute bcl_input_dir fails fast with a clear message
    before any CP fetch."""
    inputs = Inputs(
        bcl_input_dir="relative/run-folder",
        sequenced_pool_idx=3,
        sequencing_run_idx=7,
        work_ticket_idx=99,
    )
    with pytest.raises(ValueError, match="must be absolute"):
        await execute(inputs, tmp_path)


async def test_execute_rejects_missing_bcl_input_dir(_stub_run_preflight, tmp_path):
    """An absolute path that doesn't exist (or isn't a directory) fails
    fast before any CP fetch."""
    inputs = Inputs(
        bcl_input_dir=str(tmp_path / "does-not-exist"),
        sequenced_pool_idx=3,
        sequencing_run_idx=7,
        work_ticket_idx=99,
    )
    with pytest.raises(ValueError, match="not found or not a directory"):
        await execute(inputs, tmp_path)


_METAGENOMIC_CSV = (
    Path(__file__).resolve().parents[2]
    / "qiita-control-plane"
    / "tests"
    / "cli"
    / "data"
    / "good_standard_metagv100.csv"
)


def _data_rows(text: str, columns: tuple[str, ...]) -> list[tuple[str, ...]]:
    """`columns` of each row in a sample sheet's [Data] section, in order."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("[Data]")) + 1
    section = []
    for line in lines[start:]:
        if line.startswith("[") or not line.strip(","):
            break
        section.append(line)
    return [tuple(row[c] for c in columns) for row in csv.DictReader(section)]


async def test_execute_metagenomic_loads_the_preflight_in_memory(monkeypatch, tmp_path):
    """Tests the metagenomic path against a real pre-flight built from a standard
    metagenomic sheet.

    The samplesheet is byte-identical to what the same writer produces from the
    pre-flight file opened with a bare `sqlite3.connect`, it carries the source
    sheet's lanes, indexes and projects, and the workspace holds no copy of the
    pre-flight."""
    from run_preflight import save_bclconvert_v1_csv
    from run_preflight.legacy.api import migrate_legacy_csv_to_db_file

    from qiita_compute_orchestrator.jobs import bcl_convert_prep

    db = tmp_path / "preflight-source.db"
    migrate_legacy_csv_to_db_file(str(_METAGENOMIC_CSV), str(db))
    blob = db.read_bytes()

    expected_sheet = tmp_path / "expected.csv"
    with contextlib.closing(sqlite3.connect(str(db))) as conn:
        save_bclconvert_v1_csv(conn, str(expected_sheet))

    run_folder = tmp_path / "run"
    run_folder.mkdir()
    (run_folder / "RunInfo.xml").write_text(
        '<?xml version="1.0"?>\n<RunInfo>\n'
        '  <Run Id="220913_FS10001793_28_BRD91222" Number="28">\n'
        "    <Instrument>FS10001773</Instrument>\n"
        "  </Run>\n</RunInfo>\n",
        encoding="utf-8",
    )

    async def _fetch(**_kwargs):
        return types.SimpleNamespace(run_preflight_blob=blob)

    monkeypatch.setattr(bcl_convert_prep, "make_cp_client", lambda: httpx.AsyncClient())
    monkeypatch.setattr(bcl_convert_prep, "fetch_sequenced_pool_preflight", _fetch)

    workspace = tmp_path / "workspace"
    outputs = await execute(
        Inputs(
            bcl_input_dir=str(run_folder),
            sequenced_pool_idx=3,
            sequencing_run_idx=7,
            work_ticket_idx=99,
        ),
        workspace,
    )

    assert outputs["samplesheet"].read_bytes() == expected_sheet.read_bytes()
    columns = ("Lane", "index", "index2", "Sample_Project")
    source_rows = _data_rows(_METAGENOMIC_CSV.read_text(), columns)
    assert len(source_rows) == 3
    assert _data_rows(outputs["samplesheet"].read_text(), columns) == source_rows
    assert sorted(p.name for p in workspace.iterdir()) == [
        "instrument_model.txt",
        "samplesheet.csv",
    ]
